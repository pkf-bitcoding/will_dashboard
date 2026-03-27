"""
Fetch trades from Goldsky and market metadata from Gamma API.

Outputs two JSON files:
  - trades.json  : all on-chain OrderFilledEvents for the wallet (with is_financial)
  - markets.json : enriched market metadata from Gamma (with is_financial classification)

Classification uses the same 4-layer detection as the main app:
  Layer 1: Gamma tag IDs (Finance=120, Crypto=21 + their sub-tags)
  Layer 2: Gamma tag slugs (crypto, bitcoin, stock, etc.)
  Layer 3: Resolution source domain (binance.com, coinbase.com, etc.)
  Layer 4: Event series slug keywords
"""

import asyncio
import json
from datetime import UTC, datetime
from urllib.parse import urlparse

import httpx

# ── Config ──────────────────────────────────────────────────────────────
WALLET = "0xbd0f6c867e2a852807ef8fcdd76d696053da48fd"

GOLDSKY_URL = (
    "https://api.goldsky.com/api/public/project_cl6mb8i9h0003e201j6li0diw"
    "/subgraphs/orderbook-subgraph/0.0.1/gn"
)
GAMMA_URL = "https://gamma-api.polymarket.com"

# ── Financial classification constants ──────────────────────────────────
FINANCIAL_PARENT_TAG_IDS = {120, 21}  # Finance, Crypto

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

GOLDSKY_TRADES_FILE = "scripts/goldsky_trades.json"
GAMMA_MARKETS_FILE = "scripts/gamma_markets.json"


# ── Financial classification ────────────────────────────────────────────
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


def classify_market(market: dict, tags: list[dict], financial_tag_ids: set[int]) -> bool:
    """4-layer financial classification matching the main app logic."""
    # Layer 1: tag IDs
    for tag in tags:
        tid = tag.get("id")
        if tid and int(tid) in financial_tag_ids:
            return True

    # Layer 2: tag slugs
    for tag in tags:
        slug = (tag.get("slug") or "").lower()
        if slug in FINANCIAL_SLUGS:
            return True

    # Layer 3: resolution source domain
    domain = _extract_domain(market.get("resolution_source"))
    if domain and domain in FINANCIAL_RESOLUTION_DOMAINS:
        return True

    return False


async def fetch_financial_tag_ids(client: httpx.AsyncClient) -> set[int]:
    """Discover all financial sub-tag IDs from Gamma (parent tags + children)."""
    tag_ids = set(FINANCIAL_PARENT_TAG_IDS)
    for parent_id in FINANCIAL_PARENT_TAG_IDS:
        try:
            resp = await client.get(
                f"{GAMMA_URL}/tags/{parent_id}/related-tags/tags",
                timeout=15.0,
            )
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, list):
                    for tag in data:
                        tid = tag.get("id")
                        if tid:
                            tag_ids.add(int(tid))
        except Exception:
            pass
    return tag_ids


async def fetch_event_tags(
    client: httpx.AsyncClient, event_id: str, sem: asyncio.Semaphore
) -> tuple[str, list[dict]]:
    """Fetch tags for a single event from Gamma."""
    async with sem:
        for attempt in range(5):
            try:
                resp = await client.get(
                    f"{GAMMA_URL}/events/{event_id}",
                    params={"related_tags": "true"},
                    timeout=15.0,
                )
                if resp.status_code == 200:
                    data = resp.json()
                    tags = data.get("tags", [])
                    return event_id, tags if isinstance(tags, list) else []
                elif resp.status_code == 429:
                    await asyncio.sleep(2)
                    continue
                else:
                    return event_id, []
            except Exception:
                if attempt < 4:
                    await asyncio.sleep(2)
                else:
                    return event_id, []
    return event_id, []


async def fetch_all_event_tags(
    client: httpx.AsyncClient, event_ids: set[str]
) -> dict[str, list[dict]]:
    """Fetch tags for all events. Returns {event_id: [tags]}."""
    sem = asyncio.Semaphore(25)
    total = len(event_ids)
    fetched = 0

    async def fetch_with_progress(eid):
        nonlocal fetched
        result = await fetch_event_tags(client, eid, sem)
        fetched += 1
        if fetched % 100 == 0 or fetched == total:
            print(f"  Event tags: {fetched}/{total} fetched...", flush=True)
        return result

    tasks = [fetch_with_progress(eid) for eid in event_ids]
    results = await asyncio.gather(*tasks)
    return {eid: tags for eid, tags in results}


# ── Goldsky: fetch trades ───────────────────────────────────────────────
async def fetch_goldsky_trades(client: httpx.AsyncClient) -> list[dict]:
    """Paginate through all OrderFilledEvents from Goldsky using cursor-based pagination."""
    all_events = []
    page_size = 1000
    timestamp_gt = 0

    while True:
        skip = 0
        cursor_advanced = False

        while True:
            for attempt in range(5):
                try:
                    resp = await client.post(
                        GOLDSKY_URL,
                        json={
                            "query": GOLDSKY_QUERY,
                            "variables": {
                                "maker": WALLET,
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
                    break
                except Exception as e:
                    if attempt < 4:
                        print(f"  Goldsky retry {attempt + 1}/5 at skip={skip}: {e}")
                        await asyncio.sleep(2)
                    else:
                        print(f"  Goldsky failed at skip={skip} after 5 retries")
                        return all_events

            if not events:
                return all_events

            all_events.extend(events)
            print(f"  Fetched {len(all_events)} trades so far...")

            if len(events) < page_size:
                return all_events

            # If approaching skip limit (5000), advance cursor instead
            skip += page_size
            if skip >= 5000:
                timestamp_gt = int(events[-1].get("timestamp", 0))
                cursor_advanced = True
                break

            await asyncio.sleep(0.3)

        if not cursor_advanced:
            return all_events

        await asyncio.sleep(0.3)


# ── Enrich trades ───────────────────────────────────────────────────────
def enrich_trades(raw_events: list[dict]) -> tuple[list[dict], set[str]]:
    """Parse raw Goldsky events into structured trades. Returns (trades, token_ids)."""
    trades = []
    token_ids = set()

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

        price = round(usdc / tokens, 6) if tokens > 0 else 0.0
        fee = int(ev.get("fee", "0")) / 1e6
        ts = int(ev.get("timestamp", 0))

        token_ids.add(token_id)

        trades.append({
            "event_id": ev.get("id", ""),
            "transaction_hash": ev.get("transactionHash"),
            "timestamp": datetime.fromtimestamp(ts, tz=UTC).isoformat() if ts else None,
            "timestamp_unix": ts,
            "maker": ev.get("maker"),
            "taker": ev.get("taker"),
            "side": side,
            "token_id": token_id,
            "usdc_amount": round(usdc, 6),
            "token_amount": round(tokens, 6),
            "price": price,
            "fee": round(fee, 6),
        })

    return trades, token_ids


# ── Gamma: fetch market metadata ───────────────────────────────────────
async def fetch_market_by_token(
    client: httpx.AsyncClient, token_id: str, sem: asyncio.Semaphore
) -> dict | None:
    """Fetch market metadata for a single token_id from Gamma."""
    async with sem:
        for attempt in range(5):
            try:
                resp = await client.get(
                    f"{GAMMA_URL}/markets",
                    params={"clob_token_ids": token_id},
                    timeout=15.0,
                )
                if resp.status_code == 429:
                    await asyncio.sleep(2)
                    continue
                if resp.status_code != 200:
                    return None

                markets = resp.json()
                if not markets or not isinstance(markets, list) or len(markets) == 0:
                    return None

                m = markets[0]
                clob_tokens = (
                    json.loads(m.get("clobTokenIds", "[]"))
                    if isinstance(m.get("clobTokenIds"), str)
                    else m.get("clobTokenIds", [])
                )
                outcomes = (
                    json.loads(m.get("outcomes", "[]"))
                    if isinstance(m.get("outcomes"), str)
                    else m.get("outcomes", [])
                )

                resolved_outcome = None
                if m.get("umaResolutionStatus") == "resolved":
                    outcome_prices = (
                        json.loads(m.get("outcomePrices", "[]"))
                        if isinstance(m.get("outcomePrices"), str)
                        else m.get("outcomePrices", [])
                    )
                    for o, p in zip(outcomes, outcome_prices):
                        if p == "1":
                            resolved_outcome = o
                            break

                symbol = None
                events_list = m.get("events", [])
                if events_list:
                    series_list = events_list[0].get("series", [])
                    if series_list:
                        symbol = series_list[0].get("slug")

                return {
                    "market_id": m.get("id", m.get("conditionId", "")),
                    "condition_id": m.get("conditionId", ""),
                    "question": m.get("question"),
                    "slug": m.get("slug"),
                    "symbol": symbol,
                    "event_id": events_list[0].get("id") if events_list else None,
                    "outcomes": outcomes,
                    "clob_token_ids": clob_tokens,
                    "yes_token_id": clob_tokens[0] if len(clob_tokens) > 0 else None,
                    "no_token_id": clob_tokens[1] if len(clob_tokens) > 1 else None,
                    "resolved_outcome": resolved_outcome,
                    "resolution_source": m.get("resolutionSource"),
                    "neg_risk": m.get("negRisk", False),
                    "end_date": m.get("endDate"),
                    "image": m.get("image"),
                    "active": m.get("active", False),
                    "closed": m.get("closed", False),
                }

            except Exception as e:
                if attempt < 4:
                    await asyncio.sleep(2)
                else:
                    print(f"  Gamma fetch failed for {token_id[:20]}...: {e}")
                    return None
    return None


async def fetch_all_markets(
    client: httpx.AsyncClient, token_ids: set[str]
) -> dict[str, dict]:
    """Fetch market metadata for all token_ids. Returns {condition_id: market}."""
    sem = asyncio.Semaphore(10)
    total = len(token_ids)
    fetched = 0

    async def fetch_with_progress(tid):
        nonlocal fetched
        result = await fetch_market_by_token(client, tid, sem)
        fetched += 1
        if fetched % 100 == 0 or fetched == total:
            print(f"  Gamma: {fetched}/{total} tokens fetched...", flush=True)
        return result

    tasks = [fetch_with_progress(tid) for tid in token_ids]
    results = await asyncio.gather(*tasks)

    markets = {}
    token_to_market = {}
    for market in results:
        if market is None:
            continue
        cid = market["condition_id"]
        if cid and cid not in markets:
            markets[cid] = market
        for tid in market.get("clob_token_ids", []):
            token_to_market[tid] = cid

    return markets, token_to_market


# ── Main ────────────────────────────────────────────────────────────────
async def main():
    async with httpx.AsyncClient() as client:
        # Step 1: Fetch trades from Goldsky
        print("[1/5] Fetching trades from Goldsky...")
        raw_events = await fetch_goldsky_trades(client)
        print(f"  Total raw events: {len(raw_events)}")

        if not raw_events:
            print("No trades found. Exiting.")
            return

        # Step 2: Enrich trades
        print("[2/5] Enriching trades and fetching markets from Gamma...")
        trades, token_ids = enrich_trades(raw_events)
        print(f"  Unique token IDs: {len(token_ids)}")

        # Step 3: Fetch market metadata from Gamma
        markets, token_to_market = await fetch_all_markets(client, token_ids)
        print(f"  Markets fetched: {len(markets)}")

        # Step 4: Financial classification
        print("[3/5] Fetching financial tag IDs...")
        financial_tag_ids = await fetch_financial_tag_ids(client)
        print(f"  Financial tag IDs: {len(financial_tag_ids)}")

        event_ids = {m["event_id"] for m in markets.values() if m.get("event_id")}
        print(f"[4/5] Fetching event tags for {len(event_ids)} events...")
        event_tags = await fetch_all_event_tags(client, event_ids)
        print(f"  Event tags fetched: {len(event_tags)}")

        for cid, market in markets.items():
            eid = market.get("event_id")
            tags = event_tags.get(eid, []) if eid else []
            market["is_financial"] = classify_market(market, tags, financial_tag_ids)
            market["tags"] = tags

        fin_count = sum(1 for m in markets.values() if m["is_financial"])
        print(f"  Financial: {fin_count}, Non-financial: {len(markets) - fin_count}")

        # Step 5: Link trades to markets
        for trade in trades:
            cid = token_to_market.get(trade["token_id"])
            if cid and cid in markets:
                m = markets[cid]
                trade["condition_id"] = cid
                trade["market_id"] = m["market_id"]
                trade["symbol"] = m.get("symbol")
                trade["question"] = m.get("question")
                trade["resolved_outcome"] = m.get("resolved_outcome")
                trade["is_financial"] = m.get("is_financial", False)
                trade["outcome_label"] = (
                    "Yes" if trade["token_id"] == m.get("yes_token_id")
                    else "No" if trade["token_id"] == m.get("no_token_id")
                    else None
                )
            else:
                trade["is_financial"] = False

    # Save to JSON files
    print("[5/5] Saving JSON files...")

    with open(GOLDSKY_TRADES_FILE, "w") as f:
        json.dump(trades, f, indent=2, default=str)
    print(f"  Saved {len(trades)} trades -> {GOLDSKY_TRADES_FILE}")

    markets_list = list(markets.values())
    with open(GAMMA_MARKETS_FILE, "w") as f:
        json.dump(markets_list, f, indent=2, default=str)
    print(f"  Saved {len(markets_list)} markets -> {GAMMA_MARKETS_FILE}")

    fin_trades = sum(1 for t in trades if t.get("is_financial"))
    print(f"\nDone! Trades: {len(trades)} ({fin_trades} financial, {len(trades) - fin_trades} non-financial)")


if __name__ == "__main__":
    asyncio.run(main())
