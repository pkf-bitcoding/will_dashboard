import json
from datetime import UTC, datetime, timedelta

import redis
from django.conf import settings
from django.http import JsonResponse
from django.shortcuts import render

from app.db.redis import PUBLIC_BREAKDOWN_KEY, OPEN_POSITIONS_KEY, PNL_PERIODS_KEY
from app.logger import get_logger, log_success, log_error
from dashboard.models import PublicTrade

logger = get_logger(__name__)


def _get_sync_redis():
    return redis.from_url(settings.REDIS_URL, encoding="utf-8", decode_responses=True)


def _get_open_positions_sync() -> dict:
    """Fetch open positions from Redis (sync)."""
    r = _get_sync_redis()
    raw = r.get(OPEN_POSITIONS_KEY)
    if raw:
        return json.loads(raw)
    return {}


def _is_winning_outcome(resolved_outcome, token_outcome, market_outcomes):
    """Determine if a token won based on the resolved outcome.

    Standard binary mappings: Up/Over/Yes -> Yes wins, Down/Under/No -> No wins.
    For team/player names: use market.outcomes list where index 0 = Yes, index 1 = No.
    """
    POSITIVE_OUTCOMES = {"Up", "Over", "Yes"}
    NEGATIVE_OUTCOMES = {"Down", "Under", "No"}

    if resolved_outcome in POSITIVE_OUTCOMES:
        return token_outcome == "Yes"
    if resolved_outcome in NEGATIVE_OUTCOMES:
        return token_outcome == "No"

    # Team/player outcomes: outcomes[0] corresponds to Yes token
    if market_outcomes and len(market_outcomes) >= 2:
        if resolved_outcome == market_outcomes[0]:
            return token_outcome == "Yes"
        if resolved_outcome == market_outcomes[1]:
            return token_outcome == "No"

    return False


def _compute_resolved_token_pnl(
    resolved_outcome, token_outcome, buy_cost, sell_proceeds,
    net_shares, market_outcomes,
):
    """
    PnL for a resolved (settled) token.
    Winning tokens pay $1/share on remaining net_shares.
    Fees are excluded to match Polymarket PNL API (shown separately as rebate).
    """
    is_winning = _is_winning_outcome(resolved_outcome, token_outcome, market_outcomes)
    if is_winning:
        return (net_shares * 1.0) + sell_proceeds - buy_cost
    return sell_proceeds - buy_cost


def _compute_open_token_pnl(tid, open_pos, net_shares, buy_cost, sell_proceeds):
    """
    PnL for an open (unsettled) token.
    Uses cashPnl from open positions API for accuracy.
    """
    if tid in open_pos:
        return open_pos[tid]["cashPnl"]
    elif abs(net_shares) < 0.001:
        return sell_proceeds - buy_cost
    return 0.0


def _compute_token_pnl(trades, open_pos):
    """
    Group trades by token_id, compute token-level PnL, distribute to trades.

    For resolved markets: PnL based on outcome (win=$1/share, lose=$0)
    For open markets: PnL from cashPnl in open positions

    Token PnL is distributed to individual trades proportionally by volume.
    """
    token_groups = {}

    for t in trades:
        tid = t["token_id"]
        if tid not in token_groups:
            token_groups[tid] = {
                "trades": [],
                "token_outcome": t["token_outcome"],
                "market_id": t["market_id"],
                "resolved_outcome": t["resolved_outcome"],
                "market_outcomes": t["market_outcomes"],
                "symbol": t["symbol"],
                "slug": t["slug"],
                "condition_id": t["condition_id"],
                "buy_cost": 0.0,
                "sell_proceeds": 0.0,
                "net_shares": 0.0,
                "total_volume": 0.0,
            }

        g = token_groups[tid]
        vol = t["filled_size"]
        raw_price = t["filled_size"] * t["filled_price"]
        fee = t["fee_amount"]

        if t["side"] == "BUY":
            g["buy_cost"] += raw_price
            g["net_shares"] += t["filled_size"]
        elif t["side"] == "SELL":
            g["sell_proceeds"] += raw_price
            g["net_shares"] -= t["filled_size"]

        g["total_volume"] += vol

        g["trades"].append({
            "trade_id": t["trade_id"],
            "volume": vol,
            "fee": fee,
            "filled_at": t["filled_at"],
            "symbol": t["symbol"] or t["slug"],
            "market_id": t["market_id"],
            "side": t["side"],
            "condition_id": t["condition_id"],
            "is_financial": t["is_financial"],
        })

    # Compute token-level PnL and distribute to trades
    result_trades = []
    for tid, g in token_groups.items():
        if g["resolved_outcome"]:
            # Resolved market
            token_pnl = _compute_resolved_token_pnl(
                resolved_outcome=g["resolved_outcome"],
                token_outcome=g["token_outcome"],
                buy_cost=g["buy_cost"],
                sell_proceeds=g["sell_proceeds"],
                net_shares=g["net_shares"],
                market_outcomes=g["market_outcomes"],
            )
        else:
            # Open market — use cashPnl from positions API
            token_pnl = _compute_open_token_pnl(
                tid=tid,
                open_pos=open_pos,
                net_shares=g["net_shares"],
                buy_cost=g["buy_cost"],
                sell_proceeds=g["sell_proceeds"],
            )

        is_open = not g["resolved_outcome"] and (tid in open_pos)
        tv = g["total_volume"]

        for t in g["trades"]:
            t["pnl"] = round(token_pnl * (t["volume"] / tv), 6) if tv > 0 else 0.0
            t["is_open_position"] = is_open
            result_trades.append(t)

    return result_trades


def _get_trades_with_market():
    """Fetch all trades with market data joined."""
    qs = (
        PublicTrade.objects
        .select_related("market")
        .values_list(
            "trade_id",
            "token_amount",         # filled_size
            "price",                # filled_price
            "fee",                  # fee_amount
            "timestamp",            # filled_at
            "side",                 # order_type
            "token_id",
            "outcome_label",        # token_outcome
            "resolved_outcome",
            "symbol",
            "condition_id",
            "is_financial",
            "market__market_id",
            "market__slug",
            "market__outcomes",
        )
        .order_by("timestamp")
    )

    trades = []
    for row in qs.iterator(chunk_size=2000):
        trades.append({
            "trade_id": row[0],
            "filled_size": float(row[1]) if row[1] else 0.0,
            "filled_price": float(row[2]) if row[2] else 0.0,
            "fee_amount": float(row[3]) if row[3] else 0.0,
            "filled_at": row[4].replace(tzinfo=None) if row[4] else None,
            "side": row[5],
            "token_id": row[6],
            "token_outcome": row[7],
            "resolved_outcome": row[8],
            "symbol": row[9],
            "condition_id": row[10],
            "is_financial": row[11],
            "market_id": row[12],
            "slug": row[13],
            "market_outcomes": row[14],
        })
    return trades


# ---------------------------------------------------------------------------
# Period definitions & metrics
# ---------------------------------------------------------------------------

PERIOD_LABELS = [
    "Today", "3 Days", "7 Days", "MtD",
    "30 Days", "3 months", "QtD", "Inception",
]


def _get_period_start(label):
    now = datetime.now(UTC).replace(tzinfo=None)
    if label == "Today":
        return now.replace(hour=0, minute=0, second=0, microsecond=0)
    elif label == "3 Days":
        return now - timedelta(days=3)
    elif label == "7 Days":
        return now - timedelta(days=7)
    elif label == "MtD":
        return now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    elif label == "30 Days":
        return now - timedelta(days=30)
    elif label == "3 months":
        return now - timedelta(days=90)
    elif label == "QtD":
        quarter_month = ((now.month - 1) // 3) * 3 + 1
        return now.replace(month=quarter_month, day=1, hour=0, minute=0, second=0, microsecond=0)
    return None  # Inception


def _filter_metrics(trades, start_date, total_pnl):
    """Filter trades by period and compute metrics.

    PnL breakdown:
      total_pnl      = from Polymarket PNL API (per period)
      unrealized_pnl  = from open positions placed within this period
      realized_pnl    = total_pnl - unrealized_pnl
    """
    if start_date:
        in_period = [t for t in trades if t["filled_at"] >= start_date]
    else:
        in_period = trades

    closed = [t for t in in_period if not t.get("is_open_position")]
    open_in_period = [t for t in in_period if t.get("is_open_position")]

    unrealized_pnl = round(sum(t["pnl"] for t in open_in_period), 2)
    realized_pnl = round(total_pnl - unrealized_pnl, 2)

    all_in_period = closed + open_in_period

    return {
        "pnl": total_pnl,
        "realized_pnl": realized_pnl,
        "unrealized_pnl": unrealized_pnl,
        "volume": round(sum(t["volume"] for t in all_in_period), 2),
        "realized_volume": round(sum(t["volume"] for t in closed), 2),
        "unrealized_volume": round(sum(t["volume"] for t in open_in_period), 2),
        "rebate": round(-sum(t["fee"] for t in closed), 2),
        "num_bets": len(all_in_period),
        "num_markets": len({t["market_id"] for t in all_in_period}),
    }


def _filter_fin_non_fin(trades, start_date, total_pnl):
    """Filter trades by period and compute financial/non-financial PnL & volume.

    financial_pnl is computed from trades, non_financial_pnl = total_pnl - financial_pnl.
    """
    if start_date:
        in_period = [t for t in trades if t["filled_at"] >= start_date]
    else:
        in_period = trades

    fin_trades = [t for t in in_period if t.get("is_financial")]
    non_fin_trades = [t for t in in_period if not t.get("is_financial")]

    financial_pnl = round(sum(t["pnl"] for t in fin_trades), 2)
    non_financial_pnl = round(total_pnl - financial_pnl, 2)

    return {
        "financial_pnl": financial_pnl,
        "non_financial_pnl": non_financial_pnl,
        "financial_volume": round(sum(t["volume"] for t in fin_trades), 2),
        "non_financial_volume": round(sum(t["volume"] for t in non_fin_trades), 2),
        "volume": round(sum(t["volume"] for t in in_period), 2),
        "pnl": total_pnl,
    }


# ---------------------------------------------------------------------------
# API Views
# ---------------------------------------------------------------------------

def health(request):
    log_success(logger, "GET /health")
    return JsonResponse({"status": "ok"})


def dashboard_page(request):
    return render(request, "dashboard/index.html")


def summary(request):
    try:
        r = _get_sync_redis()
        raw = r.get(PUBLIC_BREAKDOWN_KEY)
        if raw:
            data = json.loads(raw)
            log_success(logger, "GET /summary — data returned")
            return JsonResponse({"status": "ok", "data": data})
        log_success(logger, "GET /summary — no data yet")
        return JsonResponse({"status": "ok", "data": None, "message": "No data yet. Sync may not have run."})
    except Exception:
        log_error(logger, "GET /summary — failed")
        return JsonResponse({"status": "error", "message": "Internal error"}, status=500)


def open_positions(request):
    try:
        r = _get_sync_redis()
        raw = r.get(OPEN_POSITIONS_KEY)
        if raw:
            data = json.loads(raw)
            log_success(logger, "GET /open-positions — %d positions", len(data))
            return JsonResponse({"status": "ok", "data": data})
        log_success(logger, "GET /open-positions — no data yet")
        return JsonResponse({"status": "ok", "data": None, "message": "No position data yet. Sync may not have run."})
    except Exception:
        log_error(logger, "GET /open-positions — failed")
        return JsonResponse({"status": "error", "message": "Internal error"}, status=500)


def _fetch_pnl_live() -> dict:
    """Fetch PNL directly from Polymarket API for real-time accuracy."""
    import asyncio
    from app.services.pnl_service import PnlService

    wallet = settings.POLYMARKET_WALLET_ADDRESS
    service = PnlService(wallet=wallet)
    try:
        loop = asyncio.new_event_loop()
        data = loop.run_until_complete(service.fetch_all_periods())
        return data
    finally:
        loop.close()


def pnl(request):
    try:
        data = _fetch_pnl_live()
        log_success(logger, "GET /pnl — live data returned")
        return JsonResponse({"status": "ok", "data": data})
    except Exception:
        # Fallback to cached Redis data if live fetch fails
        try:
            r = _get_sync_redis()
            raw = r.get(PNL_PERIODS_KEY)
            if raw:
                data = json.loads(raw)
                log_success(logger, "GET /pnl — fallback to cached data")
                return JsonResponse({"status": "ok", "data": data})
        except Exception:
            pass
        log_error(logger, "GET /pnl — failed")
        return JsonResponse({"status": "error", "message": "Internal error"}, status=500)


def pnl_vol_summary(request):
    try:
        raw_trades = _get_trades_with_market()
        open_pos = _get_open_positions_sync()
        trades_with_pnl = _compute_token_pnl(raw_trades, open_pos)

        # Total PnL per period — live from Polymarket API
        try:
            pnl_by_period = _fetch_pnl_live()
        except Exception:
            # Fallback to cached Redis data
            r = _get_sync_redis()
            raw_pnl = r.get(PNL_PERIODS_KEY)
            pnl_by_period = json.loads(raw_pnl) if raw_pnl else {}

        periods = {}
        fin_non_fin = {}
        for label in PERIOD_LABELS:
            start_date = _get_period_start(label)
            total_pnl = pnl_by_period.get(label, 0.0)
            periods[label] = _filter_metrics(trades_with_pnl, start_date, total_pnl)
            fin_non_fin[label] = _filter_fin_non_fin(trades_with_pnl, start_date, total_pnl)

        log_success(logger, "GET /pnl-vol-summary — %d trades, %d periods", len(trades_with_pnl), len(periods))
        return JsonResponse({
            "status": "ok",
            "total_trades": len(trades_with_pnl),
            "periods": periods,
            "fin_non_fin": fin_non_fin,
        })
    except Exception:
        log_error(logger, "GET /pnl-vol-summary — failed")
        return JsonResponse({"status": "error", "message": "Internal error"}, status=500)


def trades(request):
    try:
        return _trades_inner(request)
    except Exception:
        log_error(logger, "GET /trades — failed")
        return JsonResponse({"status": "error", "message": "Internal error"}, status=500)


def _trades_inner(request):
    page = int(request.GET.get("page", 1))
    page_size = min(int(request.GET.get("page_size", 50)), 200)
    side = request.GET.get("side")
    is_financial = request.GET.get("is_financial")

    qs = PublicTrade.objects.select_related("market").order_by("-timestamp")

    if side:
        qs = qs.filter(side=side.upper())
    if is_financial is not None:
        qs = qs.filter(is_financial=is_financial.lower() == "true")

    total = qs.count()
    offset = (page - 1) * page_size
    trades_qs = qs[offset:offset + page_size]

    results = []
    for t in trades_qs:
        trade_data = {
            "trade_id": t.trade_id,
            "event_id": t.event_id,
            "transaction_hash": t.transaction_hash,
            "condition_id": t.condition_id,
            "timestamp": t.timestamp.isoformat() if t.timestamp else None,
            "side": t.side,
            "token_id": t.token_id,
            "usdc_amount": float(t.usdc_amount) if t.usdc_amount else None,
            "token_amount": float(t.token_amount) if t.token_amount else None,
            "price": float(t.price) if t.price else None,
            "fee": float(t.fee) if t.fee else None,
            "is_financial": t.is_financial,
            "outcome_label": t.outcome_label,
            "market": None,
        }
        if t.market:
            trade_data["market"] = {
                "market_id": t.market.market_id,
                "question": t.market.question,
                "slug": t.market.slug,
                "outcomes": t.market.outcomes,
                "is_financial": t.market.is_financial,
                "image": t.market.image,
                "end_date": t.market.end_date.isoformat() if t.market.end_date else None,
            }
        results.append(trade_data)

    log_success(logger, "GET /trades — page %d, %d results (total %d)", page, len(results), total)
    return JsonResponse({
        "status": "ok",
        "page": page,
        "page_size": page_size,
        "total": total,
        "data": results,
    })
