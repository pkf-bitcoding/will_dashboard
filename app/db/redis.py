import json
import logging

import redis.asyncio as aioredis
from django.conf import settings

logger = logging.getLogger(__name__)

_redis_client: aioredis.Redis | None = None

PUBLIC_BREAKDOWN_KEY = "public:breakdown"
OPEN_POSITIONS_KEY = "dashboard:local_open_positions"
PNL_PERIODS_KEY = "dashboard:pnl_periods"


async def get_redis() -> aioredis.Redis:
    global _redis_client
    if _redis_client is None:
        _redis_client = aioredis.from_url(
            settings.REDIS_URL,
            encoding="utf-8",
            decode_responses=True,
        )
    return _redis_client


async def set_public_breakdown(data: dict):
    r = await get_redis()
    await r.set(PUBLIC_BREAKDOWN_KEY, json.dumps(data))
    logger.debug("Public breakdown cached to Redis")


async def get_public_breakdown() -> dict | None:
    r = await get_redis()
    raw = await r.get(PUBLIC_BREAKDOWN_KEY)
    if raw:
        return json.loads(raw)
    return None


async def set_open_positions(data: dict):
    r = await get_redis()
    await r.set(OPEN_POSITIONS_KEY, json.dumps(data))
    logger.debug("Open positions cached to Redis")


async def get_open_positions() -> dict | None:
    r = await get_redis()
    raw = await r.get(OPEN_POSITIONS_KEY)
    if raw:
        return json.loads(raw)
    return None


async def set_pnl_periods(data: dict):
    r = await get_redis()
    await r.set(PNL_PERIODS_KEY, json.dumps(data))
    logger.debug("PNL periods cached to Redis")


async def get_pnl_periods() -> dict | None:
    r = await get_redis()
    raw = await r.get(PNL_PERIODS_KEY)
    if raw:
        return json.loads(raw)
    return None
