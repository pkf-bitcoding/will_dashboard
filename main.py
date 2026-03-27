import asyncio
import logging
import threading
from datetime import datetime, timedelta

from django.conf import settings
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.interval import IntervalTrigger

from app.db.session import get_async_session_factory
from app.services.public_data import PublicDataService
from app.services.open_position import OpenPositionService
from app.db.redis import set_open_positions, set_pnl_periods
from app.services.pnl_service import PnlService

logger = logging.getLogger(__name__)

_scheduler: BackgroundScheduler | None = None

# Persistent event loop running in a dedicated thread
_loop: asyncio.AbstractEventLoop | None = None
_loop_lock = threading.Lock()

# Async locks — one per job, prevents overlapping runs
_public_sync_lock = asyncio.Lock()
_position_sync_lock = asyncio.Lock()
_pnl_sync_lock = asyncio.Lock()


def _get_event_loop() -> asyncio.AbstractEventLoop:
    """Get or create a persistent event loop running in a background thread."""
    global _loop
    if _loop is not None and _loop.is_running():
        return _loop
    with _loop_lock:
        if _loop is not None and _loop.is_running():
            return _loop
        _loop = asyncio.new_event_loop()
        thread = threading.Thread(target=_loop.run_forever, daemon=True)
        thread.start()
        return _loop


def run_public_data_sync():
    """Background job: submit async work to the persistent event loop."""
    loop = _get_event_loop()
    future = asyncio.run_coroutine_threadsafe(_async_public_data_sync(), loop)
    try:
        future.result(timeout=600)  # 10 min max
    except Exception:
        logger.error("Public data sync job failed", exc_info=True)

def run_position_sync():
    """Background job: submit async work to the persistent event loop."""
    loop = _get_event_loop()
    future = asyncio.run_coroutine_threadsafe(_async_position_sync(), loop)
    try:
        future.result(timeout=600)  # 10 min max
    except Exception:
        logger.error("Public data sync job failed", exc_info=True)


async def _async_public_data_sync():
    if _public_sync_lock.locked():
        logger.warning("Skipping public data sync — previous run still in progress")
        return
    async with _public_sync_lock:
        session_factory = get_async_session_factory()
        try:
            async with session_factory() as db:
                service = PublicDataService(db)
                await service.initialize()
                await service.sync_and_compute()
                logger.info("Public data sync completed")
        except Exception:
            logger.error("Public data sync failed", exc_info=True)


async def _async_position_sync():
    if _position_sync_lock.locked():
        logger.warning("Skipping position sync — previous run still in progress")
        return
    async with _position_sync_lock:
        try:
            service = OpenPositionService()
            positions = await service.fetch_all_open_positions()

            open_pos_map = {}
            for p in positions:
                asset = p.get("asset")
                if asset:
                    open_pos_map[asset] = {
                        "currentValue": float(p.get("currentValue", 0)),
                        "curPrice": float(p.get("curPrice", 0)),
                        "avgPrice": float(p.get("avgPrice", 0)),
                        "size": float(p.get("size", 0)),
                        "cashPnl": float(p.get("cashPnl", 0)),
                        "conditionId": p.get("conditionId", ""),
                    }
            await set_open_positions(open_pos_map)
            logger.info("Position sync completed — %d positions", len(open_pos_map))
        except Exception:
            logger.error("Position sync failed", exc_info=True)

def run_pnl_sync():
    """Background job: fetch PNL from Polymarket API and cache in Redis."""
    loop = _get_event_loop()
    future = asyncio.run_coroutine_threadsafe(_async_pnl_sync(), loop)
    try:
        future.result(timeout=60)
    except Exception:
        logger.error("PNL sync job failed", exc_info=True)


async def _async_pnl_sync():
    if _pnl_sync_lock.locked():
        logger.warning("Skipping PNL sync — previous run still in progress")
        return
    async with _pnl_sync_lock:
        try:
            service = PnlService(wallet=settings.POLYMARKET_WALLET_ADDRESS)
            data = await service.fetch_all_periods()
            await set_pnl_periods(data)
        except Exception:
            logger.error("PNL sync failed", exc_info=True)


def start_scheduler():
    global _scheduler
    if _scheduler is not None:
        return _scheduler

    # Ensure the persistent event loop is ready
    _get_event_loop()

    _scheduler = BackgroundScheduler()

    _scheduler.add_job(
        run_public_data_sync,
        trigger=IntervalTrigger(seconds=settings.GOLDSKY_SYNC_INTERVAL_SECONDS),
        id="public_data_sync",
        name="Public Data Sync (Goldsky + Gamma)",
        replace_existing=True,
        next_run_time=datetime.now() + timedelta(seconds=15),
    )

    _scheduler.add_job(
        run_position_sync,
        trigger=IntervalTrigger(seconds=settings.POLYMARKET_POSITION_SYNC_INTERVAL_SECONDS),
        id="position_sync",
        name="position_sync",
        replace_existing=True,
        next_run_time=datetime.now() + timedelta(seconds=15),
    )

    _scheduler.add_job(
        run_pnl_sync,
        trigger=IntervalTrigger(seconds=settings.PNL_SYNC_INTERVAL_SECONDS),
        id="pnl_sync",
        name="PNL Sync (Polymarket API)",
        replace_existing=True,
        next_run_time=datetime.now() + timedelta(seconds=5),
    )

    _scheduler.start()
    logger.info(
        "Scheduler started — Public data sync every %ds, PNL sync every %ds",
        settings.GOLDSKY_SYNC_INTERVAL_SECONDS,
        settings.PNL_SYNC_INTERVAL_SECONDS,
    )
    return _scheduler
