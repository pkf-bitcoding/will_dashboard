"""
Public Data Service — Goldsky + Gamma pipeline.

Single background job that:
1. Fetches on-chain maker-only trades from Goldsky subgraph
2. Fetches market metadata + event tags from Gamma API (4-layer classification)
3. Bulk inserts into public_trades / public_markets
4. Computes aggregations (PnL, Volume, Trades, Markets) per period x category
5. Stores aggregation JSON in Redis for instant serving
"""

import asyncio
import json
import logging
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from urllib.parse import urlparse

import httpx
from django.conf import settings
from sqlalchemy import case, func, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import AccountStat, PublicMarket, PublicTrade
from app.db.redis import get_open_positions, set_public_breakdown

logger = logging.getLogger(__name__)


FINANCIAL_PARENT_TAG_IDS = {120, 21}  # Finance, Crypto
_financial_tag_ids_cache: set[int] | None = None  # Module-level cache, initialized once

FINANCIAL_SLUGS = {
    "crypto", "bitcoin", "btc", "ethereum", "eth", "solana", "sol",
    "xrp", "doge", "memecoin", "defi", "nft", "token-price",
    "finance", "stock", "stocks", "forex", "gold-price", "oil-price",
    "fed", "interest-rate", "inflation", "gdp", "cpi", "treasury",
    "nasdaq", "s-p-500", "dow-jones", "earnings", "ipo", "crypto-prices",
    "commodity", "commodities", "futures", "yield", "bonds",
    "market-cap", "stock-market",
}

FINANCIAL_RESOLUTION_DOMAINS = {
    "binance.com", "coinbase.com", "coingecko.com", "coinmarketcap.com",
    "bloomberg.com", "tradingeconomics.com", "fred.stlouisfed.org",
    "kraken.com", "bybit.com", "okx.com", "kucoin.com",
}

PERIOD_DEFS = [
    "Today", "3 Days", "7 Days", "MtD", "30 Days", "3 months", "QtD", "Inception",
]

GOLDSKY_QUERY = """
query($maker: String!, $timestamp_gt: Int!, $first: Int!, $skip: Int!) {
  orderFilledEvents(
    where: { maker: $maker, timestamp_gt: $timestamp_gt }
    orderBy: timestamp
    orderDirection: asc
    first: $first
    skip: $skip
  ) {
    id
    transactionHash
    timestamp
    maker
    taker
    makerAssetId
    takerAssetId
    makerAmountFilled
    takerAmountFilled
    fee
  }
}
"""


def _get_period_start(label: str) -> datetime | None:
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


def _extract_domain(url: str | None) -> str | None:
    if not url:
        return None
    try:
        parsed = urlparse(url if "://" in url else f"https://{url}")
        domain = parsed.hostname or ""
        if domain.startswith("www."):
            domain = domain[4:]
        return domain
    except Exception:
        return None


class PublicDataService:
    """Orchestrates the Goldsky -> Gamma -> DB -> Redis pipeline."""

    def __init__(self, db: AsyncSession):
        self.db = db
        self.wallet = settings.POLYMARKET_WALLET_ADDRESS.lower()
        self._http: httpx.AsyncClient | None = None
        self._token_to_market: dict[str, dict] = {}
        self._event_tags: dict[str, list[dict]] = {}

    @property
    def http(self) -> httpx.AsyncClient:
        if self._http is None or self._http.is_closed:
            self._http = httpx.AsyncClient(timeout=30.0)
        return self._http

    async def close(self):
        if self._http and not self._http.is_closed:
            await self._http.aclose()

    @property
    def financial_tag_ids(self) -> set[int]:
        global _financial_tag_ids_cache
        if _financial_tag_ids_cache is None:
            return set(FINANCIAL_PARENT_TAG_IDS)
        return _financial_tag_ids_cache

    async def initialize(self):
        """Discover financial sub-tags from Gamma (Layer 0). Call once at startup."""
        global _financial_tag_ids_cache
        if _financial_tag_ids_cache is not None:
            logger.info("Financial tag IDs already cached: %d total", len(_financial_tag_ids_cache))
            return

        tag_ids = set(FINANCIAL_PARENT_TAG_IDS)
        base = settings.GAMMA_API_BASE_URL
        for parent_id in FINANCIAL_PARENT_TAG_IDS:
            try:
                resp = await self.http.get(
                    f"{base}/tags/{parent_id}/related-tags/tags",
                    timeout=15.0,
                )
                if resp.status_code == 200:
                    data = resp.json()
                    if isinstance(data, list):
                        for tag in data:
                            tid = tag.get("id")
                            if tid:
                                tag_ids.add(int(tid))
                    logger.info(
                        "Discovered %d sub-tags for parent %d",
                        len(data) if isinstance(data, list) else 0,
                        parent_id,
                    )
            except Exception:
                logger.warning("Failed to fetch sub-tags for parent %d", parent_id, exc_info=True)

        _financial_tag_ids_cache = tag_ids
        logger.info("Financial tag IDs: %d total", len(_financial_tag_ids_cache))

    async def sync_and_compute(self) -> dict:
        """Full pipeline: fetch -> enrich -> insert -> aggregate -> cache."""
        try:
            last_ts = await self._get_cursor("last_synced_ts_public", "0")
            last_ts_int = int(float(last_ts))

            raw_events = await self._fetch_goldsky_events(last_ts_int)
            if not raw_events:
                await self._compute_and_cache_aggregations()
                return {"new_events": 0, "status": "no_new_data"}

            new_token_ids = set()
            for ev in raw_events:
                maker_asset = ev.get("makerAssetId", "")
                taker_asset = ev.get("takerAssetId", "")
                if maker_asset and maker_asset != "0":
                    new_token_ids.add(maker_asset)
                if taker_asset and taker_asset != "0":
                    new_token_ids.add(taker_asset)

            known_tokens = await self._get_known_token_ids(new_token_ids)
            tokens_to_fetch = new_token_ids - known_tokens

            if tokens_to_fetch:
                await self._fetch_markets_parallel(tokens_to_fetch)

            event_ids_to_fetch = set()
            for market_data in self._token_to_market.values():
                eid = market_data.get("event_id")
                if eid and eid not in self._event_tags:
                    event_ids_to_fetch.add(eid)

            if event_ids_to_fetch:
                await self._fetch_event_tags_parallel(event_ids_to_fetch)

            market_rows = self._build_market_rows()
            trade_rows = self._enrich_trades(raw_events)

            inserted_markets = 0
            inserted_trades = 0
            if market_rows:
                inserted_markets = await self._bulk_insert_markets(market_rows)
            if trade_rows:
                inserted_trades = await self._bulk_insert_trades(trade_rows)

            await self.db.commit()

            await self._compute_and_cache_aggregations()

            last_event = raw_events[-1]
            await self._set_cursor("last_synced_ts_public", str(last_event.get("timestamp", "0")))
            total_synced = int(float(await self._get_cursor("total_events_synced_public", "0")))
            await self._set_cursor("total_events_synced_public", str(total_synced + len(raw_events)))
            await self.db.commit()

            logger.info(
                "Public sync: %d events, %d markets inserted, %d trades inserted",
                len(raw_events), inserted_markets, inserted_trades,
            )
            return {
                "new_events": len(raw_events),
                "markets_inserted": inserted_markets,
                "trades_inserted": inserted_trades,
                "status": "ok",
            }
        finally:
            await self.close()

    async def _fetch_goldsky_events(self, timestamp_gt: int) -> list[dict]:
        """Fetch all new OrderFilledEvents from Goldsky subgraph."""
        all_events: list[dict] = []
        page_size = 1000
        skip = 0

        while True:
            fetched = False
            for attempt in range(5):
                try:
                    resp = await self.http.post(
                        settings.GOLDSKY_SUBGRAPH_URL,
                        json={
                            "query": GOLDSKY_QUERY,
                            "variables": {
                                "maker": self.wallet,
                                "timestamp_gt": timestamp_gt,
                                "first": page_size,
                                "skip": skip,
                            },
                        },
                        timeout=30.0,
                    )
                    resp.raise_for_status()
                    data = resp.json()
                    events = data.get("data", {}).get("orderFilledEvents", [])
                    fetched = True
                    break
                except Exception:
                    if attempt < 4:
                        logger.warning("Goldsky fetch retry %d/5 at skip=%d", attempt + 1, skip)
                        await asyncio.sleep(2)
                    else:
                        logger.error("Goldsky fetch failed at skip=%d after 5 retries", skip, exc_info=True)

            if not fetched:
                break

            if not events:
                break

            all_events.extend(events)

            if len(events) < page_size:
                break

            skip += page_size
            await asyncio.sleep(0.3)

        logger.info("Fetched %d events from Goldsky (after filtering)", len(all_events))
        return all_events

    async def _fetch_markets_parallel(self, token_ids: set[str]):
        """Fetch market metadata for each token_id from Gamma, 10 concurrent."""
        sem = asyncio.Semaphore(10)

        async def fetch_one(token_id: str):
            async with sem:
                await self._fetch_market_by_token(token_id)

        await asyncio.gather(*[fetch_one(tid) for tid in token_ids])

    async def _fetch_market_by_token(self, token_id: str):
        """GET /markets?clob_token_ids={token_id} from Gamma."""
        if token_id in self._token_to_market:
            return

        base = settings.GAMMA_API_BASE_URL
        for attempt in range(5):
            try:
                resp = await self.http.get(
                    f"{base}/markets",
                    params={"clob_token_ids": token_id},
                    timeout=15.0,
                )
                if resp.status_code == 200:
                    markets = resp.json()
                    if markets and isinstance(markets, list) and len(markets) > 0:
                        m = markets[0]
                        tokens = json.loads(m.get("clobTokenIds", "[]")) if isinstance(m.get("clobTokenIds"), str) else m.get("clobTokenIds", [])
                        outcomes = json.loads(m.get("outcomes", "[]")) if isinstance(m.get("outcomes"), str) else m.get("outcomes", [])
                        condition_id = m.get("conditionId", "")

                        # Derive resolved_outcome from outcomePrices
                        resolved_outcome = None
                        if m.get("umaResolutionStatus") == "resolved":
                            outcome_prices = json.loads(m.get("outcomePrices", "[]")) if isinstance(m.get("outcomePrices"), str) else m.get("outcomePrices", [])
                            for o, p in zip(outcomes, outcome_prices):
                                if p == "1":
                                    resolved_outcome = o
                                    break

                        # Derive symbol from event series slug
                        symbol = None
                        events_list = m.get("events", [])
                        if events_list:
                            series_list = events_list[0].get("series", [])
                            if series_list:
                                symbol = series_list[0].get("slug")

                        market_data = {
                            "market_id": m.get("id", condition_id),
                            "condition_id": condition_id,
                            "question": m.get("question"),
                            "slug": m.get("slug"),
                            "symbol": symbol,
                            "resolved_outcome": resolved_outcome,
                            "event_id": (events_list[0].get("id") if events_list else None),
                            "outcomes": outcomes,
                            "neg_risk": m.get("negRisk", False),
                            "end_date": m.get("endDate"),
                            "resolution_source": m.get("resolutionSource"),
                            "image": m.get("image"),
                            "yes_token_id": tokens[0] if len(tokens) > 0 else None,
                            "no_token_id": tokens[1] if len(tokens) > 1 else None,
                        }

                        for tid in tokens:
                            self._token_to_market[tid] = market_data
                        self._token_to_market[token_id] = market_data
                    return
                elif resp.status_code == 429:
                    await asyncio.sleep(2)
                    continue
                else:
                    logger.warning("Gamma market fetch %s: HTTP %d", token_id[:16], resp.status_code)
                    return
            except Exception:
                if attempt < 4:
                    logger.warning("Gamma market fetch retry %d/5 for %s", attempt + 1, token_id[:16])
                    await asyncio.sleep(2)
                else:
                    logger.warning("Gamma market fetch failed for %s after 5 retries", token_id[:16], exc_info=True)

    async def _fetch_event_tags_parallel(self, event_ids: set[str]):
        """Fetch event tags from Gamma for classification, 10 concurrent."""
        sem = asyncio.Semaphore(10)

        async def fetch_one(event_id: str):
            async with sem:
                await self._fetch_event_tags(event_id)

        await asyncio.gather(*[fetch_one(eid) for eid in event_ids])

    async def _fetch_event_tags(self, event_id: str):
        """GET /events/{id}?related_tags=true from Gamma."""
        if event_id in self._event_tags:
            return

        base = settings.GAMMA_API_BASE_URL
        for attempt in range(5):
            try:
                resp = await self.http.get(
                    f"{base}/events/{event_id}",
                    params={"related_tags": "true"},
                    timeout=15.0,
                )
                if resp.status_code == 200:
                    data = resp.json()
                    tags = data.get("tags", [])
                    self._event_tags[event_id] = tags if isinstance(tags, list) else []
                    return
                elif resp.status_code == 429:
                    await asyncio.sleep(2)
                    continue
                else:
                    self._event_tags[event_id] = []
                    return
            except Exception:
                if attempt < 4:
                    logger.warning("Gamma event tags retry %d/5 for %s", attempt + 1, event_id)
                    await asyncio.sleep(2)
                else:
                    self._event_tags[event_id] = []
                    logger.warning("Gamma event tags failed for %s after 5 retries", event_id, exc_info=True)

    def _classify_market(self, market_data: dict) -> bool:
        """Returns True if market is Financial, using 4-layer detection."""
        event_id = market_data.get("event_id")
        tags = self._event_tags.get(event_id, []) if event_id else []

        for tag in tags:
            tid = tag.get("id")
            if tid and int(tid) in self.financial_tag_ids:
                return True

        for tag in tags:
            slug = (tag.get("slug") or "").lower()
            if slug in FINANCIAL_SLUGS:
                return True

        domain = _extract_domain(market_data.get("resolution_source"))
        if domain and domain in FINANCIAL_RESOLUTION_DOMAINS:
            return True

        return False

    def _build_market_rows(self) -> list[dict]:
        """Build deduplicated market rows with classification."""
        seen_conditions: set[str] = set()
        rows: list[dict] = []

        for market_data in self._token_to_market.values():
            cid = market_data.get("condition_id")
            if not cid or cid in seen_conditions:
                continue
            seen_conditions.add(cid)

            is_fin = self._classify_market(market_data)
            event_id = market_data.get("event_id")
            tags = self._event_tags.get(event_id, []) if event_id else []

            end_date = None
            if market_data.get("end_date"):
                try:
                    end_date = datetime.fromisoformat(
                        str(market_data["end_date"]).replace("Z", "+00:00")
                    ).replace(tzinfo=None)
                except (ValueError, TypeError):
                    pass

            rows.append({
                "market_id": market_data.get("market_id", cid),
                "condition_id": cid,
                "question": market_data.get("question"),
                "slug": market_data.get("slug"),
                "event_id": event_id,
                "yes_token_id": market_data.get("yes_token_id"),
                "no_token_id": market_data.get("no_token_id"),
                "outcomes": market_data.get("outcomes"),
                "is_financial": is_fin,
                "neg_risk": market_data.get("neg_risk", False),
                "end_date": end_date,
                "resolution_source": market_data.get("resolution_source"),
                "image": market_data.get("image"),
                "tags_raw": tags,
                "created_at": datetime.now(UTC).replace(tzinfo=None),
                "updated_at": datetime.now(UTC).replace(tzinfo=None),
            })

        return rows

    def _enrich_trades(self, raw_events: list[dict]) -> list[dict]:
        """Enrich raw Goldsky events into trade rows."""
        rows: list[dict] = []

        for ev in raw_events:
            maker_asset = ev.get("makerAssetId", "0")
            taker_asset = ev.get("takerAssetId", "0")
            maker_amount = int(ev.get("makerAmountFilled", "0"))
            taker_amount = int(ev.get("takerAmountFilled", "0"))

            if maker_asset == "0":
                usdc = maker_amount / 1e6
                tokens = taker_amount / 1e6
                side = "BUY"
                token_id = taker_asset
            else:
                usdc = taker_amount / 1e6
                tokens = maker_amount / 1e6
                side = "SELL"
                token_id = maker_asset

            price = usdc / tokens if tokens > 0 else 0.0
            fee_val = int(ev.get("fee", "0")) / 1e6

            market_data = self._token_to_market.get(token_id, {})
            condition_id = market_data.get("condition_id")
            is_fin = self._classify_market(market_data) if market_data else False
            market_id = market_data.get("market_id") if market_data else None

            outcome_label = None
            if market_data:
                yes_tid = market_data.get("yes_token_id")
                no_tid = market_data.get("no_token_id")
                if token_id == yes_tid:
                    outcome_label = "Yes"
                elif token_id == no_tid:
                    outcome_label = "No"

            ts = int(ev.get("timestamp", 0))

            rows.append({
                "event_id": ev.get("id", ""),
                "transaction_hash": ev.get("transactionHash"),
                "market_id": market_id,
                "condition_id": condition_id,
                "timestamp": datetime.fromtimestamp(ts, tz=UTC).replace(tzinfo=None) if ts else None,
                "maker": ev.get("maker"),
                "taker": ev.get("taker"),
                "wallet_address": self.wallet,
                "side": side,
                "token_id": token_id,
                "usdc_amount": Decimal(str(round(usdc, 6))),
                "token_amount": Decimal(str(round(tokens, 6))),
                "price": Decimal(str(round(price, 6))),
                "fee": Decimal(str(round(fee_val, 6))),
                "is_financial": is_fin,
                "outcome_label": outcome_label,
                "resolved_outcome": market_data.get("resolved_outcome") if market_data else None,
                "symbol": market_data.get("symbol") if market_data else None,
                "raw_maker_asset_id": maker_asset if maker_asset != "0" else None,
                "raw_taker_asset_id": taker_asset if taker_asset != "0" else None,
                "raw_maker_amount": str(maker_amount),
                "raw_taker_amount": str(taker_amount),
                "created_at": datetime.now(UTC).replace(tzinfo=None),
            })

        return rows

    BATCH_SIZE = 500

    async def _bulk_insert_markets(self, rows: list[dict]) -> int:
        if not rows:
            return 0
        total = 0
        for i in range(0, len(rows), self.BATCH_SIZE):
            batch = rows[i : i + self.BATCH_SIZE]
            stmt = insert(PublicMarket).values(batch).on_conflict_do_nothing(
                index_elements=["condition_id"]
            )
            result = await self.db.execute(stmt)
            total += result.rowcount
        return total

    async def _bulk_insert_trades(self, rows: list[dict]) -> int:
        if not rows:
            return 0
        total = 0
        for i in range(0, len(rows), self.BATCH_SIZE):
            batch = rows[i : i + self.BATCH_SIZE]
            stmt = insert(PublicTrade).values(batch).on_conflict_do_nothing(
                index_elements=["event_id"]
            )
            result = await self.db.execute(stmt)
            total += result.rowcount
        return total

    async def _compute_and_cache_aggregations(self):
        """Compute period x category aggregations using SQL GROUP BY."""
        # Fetch open position condition_ids for realized/unrealized split
        open_positions = await get_open_positions()
        open_condition_ids = set(open_positions.keys()) if open_positions else set()

        periods = []
        unified_periods = []
        for label in PERIOD_DEFS:
            start_date = _get_period_start(label)
            fin_agg = await self._sql_aggregate(is_financial=True, start_date=start_date)
            nonfin_agg = await self._sql_aggregate(is_financial=False, start_date=start_date)
            realization = await self._sql_aggregate_by_realization(
                start_date=start_date, open_condition_ids=open_condition_ids,
            )

            periods.append({
                "period": label,
                "financial": fin_agg,
                "non_financial": nonfin_agg,
                "total_pnl": round(fin_agg["pnl"] + nonfin_agg["pnl"], 2),
            })
            unified_periods.append({
                "period": label,
                "realized_volume": realization["realized_volume"],
                "unrealized_volume": realization["unrealized_volume"],
                "total_volume": round(realization["realized_volume"] + realization["unrealized_volume"], 2),
                "realized_pnl": realization["realized_pnl"],
                "unrealized_pnl": realization["unrealized_pnl"],
                "total_pnl": round(realization["realized_pnl"] + realization["unrealized_pnl"], 2),
            })

        await set_public_breakdown({
            "periods": periods,
            "unified": {"periods": unified_periods},
        })
        logger.info("Public breakdown cached to Redis (%d periods)", len(periods))

    async def _sql_aggregate(self, is_financial: bool, start_date: datetime | None) -> dict:
        """Single SQL query for aggregation."""
        pnl_expr = func.round(
            func.coalesce(
                func.sum(
                    case(
                        (PublicTrade.side == "SELL", PublicTrade.usdc_amount),
                        else_=-PublicTrade.usdc_amount,
                    )
                ), 0
            ), 2
        )
        volume_expr = func.round(func.coalesce(func.sum(PublicTrade.token_amount), 0), 2)
        trades_expr = func.count()
        markets_expr = func.count(func.distinct(PublicTrade.condition_id))

        stmt = select(pnl_expr, volume_expr, trades_expr, markets_expr).where(
            PublicTrade.is_financial == is_financial
        )
        if start_date:
            stmt = stmt.where(PublicTrade.timestamp >= start_date)

        result = await self.db.execute(stmt)
        row = result.one()
        return {
            "pnl": float(row[0]),
            "volume": float(row[1]),
            "trades": int(row[2]),
            "markets": int(row[3]),
        }

    async def _sql_aggregate_by_realization(
        self, start_date: datetime | None, open_condition_ids: set[str],
    ) -> dict:
        """Split total volume and PnL into realized and unrealized based on open positions."""
        vol_expr = func.round(func.coalesce(func.sum(PublicTrade.token_amount), 0), 2)
        pnl_expr = func.round(
            func.coalesce(
                func.sum(
                    case(
                        (PublicTrade.side == "SELL", PublicTrade.usdc_amount),
                        else_=-PublicTrade.usdc_amount,
                    )
                ), 0
            ), 2
        )

        if not open_condition_ids:
            stmt = select(vol_expr, pnl_expr)
            if start_date:
                stmt = stmt.where(PublicTrade.timestamp >= start_date)
            result = await self.db.execute(stmt)
            row = result.one()
            return {
                "realized_volume": float(row[0]),
                "unrealized_volume": 0.0,
                "realized_pnl": float(row[1]),
                "unrealized_pnl": 0.0,
            }

        open_ids_list = list(open_condition_ids)

        # Realized: trades on closed positions (or NULL condition_id)
        stmt_realized = select(vol_expr, pnl_expr).where(
            or_(
                PublicTrade.condition_id.notin_(open_ids_list),
                PublicTrade.condition_id.is_(None),
            )
        )
        if start_date:
            stmt_realized = stmt_realized.where(PublicTrade.timestamp >= start_date)

        # Unrealized: trades on still-open positions
        stmt_unrealized = select(vol_expr, pnl_expr).where(
            PublicTrade.condition_id.in_(open_ids_list)
        )
        if start_date:
            stmt_unrealized = stmt_unrealized.where(PublicTrade.timestamp >= start_date)

        result_realized = await self.db.execute(stmt_realized)
        result_unrealized = await self.db.execute(stmt_unrealized)
        r = result_realized.one()
        u = result_unrealized.one()

        return {
            "realized_volume": float(r[0]),
            "unrealized_volume": float(u[0]),
            "realized_pnl": float(r[1]),
            "unrealized_pnl": float(u[1]),
        }

    async def _get_known_token_ids(self, token_ids: set[str]) -> set[str]:
        """Check which token_ids already have a market in public_markets."""
        if not token_ids:
            return set()
        token_list = list(token_ids)
        known = set()
        batch_size = 100
        for i in range(0, len(token_list), batch_size):
            batch = token_list[i : i + batch_size]
            stmt = select(PublicMarket.yes_token_id, PublicMarket.no_token_id).where(
                (PublicMarket.yes_token_id.in_(batch))
                | (PublicMarket.no_token_id.in_(batch))
            )
            result = await self.db.execute(stmt)
            for row in result.all():
                if row.yes_token_id:
                    known.add(row.yes_token_id)
                if row.no_token_id:
                    known.add(row.no_token_id)
        return known & token_ids

    async def _get_cursor(self, key: str, default: str = "0") -> str:
        stmt = select(AccountStat.stat_value).where(
            AccountStat.stat_name == key,
        )
        result = await self.db.execute(stmt)
        val = result.scalar()
        return str(val) if val is not None else default

    async def _set_cursor(self, key: str, value: str):
        try:
            float_value = float(value)
        except (ValueError, TypeError):
            logger.debug("Skipping non-numeric cursor %s=%s", key, value)
            return

        stmt = select(AccountStat).where(
            AccountStat.stat_name == key,
        )
        result = await self.db.execute(stmt)
        existing = result.scalar_one_or_none()
        if existing:
            existing.stat_value = float_value
            existing.updated_at = datetime.now(UTC).replace(tzinfo=None)
        else:
            self.db.add(AccountStat(
                stat_name=key,
                stat_value=float_value,
            ))
