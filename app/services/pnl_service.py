"""
PNL Service — Fetches period-wise PNL from Polymarket PNL API.

Matches Polymarket dashboard calculation:
  - Direct API: Today (1d/1h), 7 Days (1w/1h), 30 Days (1m/1d)
  - Inception: interval=all, fidelity=1d → last.p
  - Calculated: 3 Days, MtD, 3 months, QtD from all-time daily baselines
"""

import logging
from datetime import UTC, datetime, timedelta

import httpx

logger = logging.getLogger(__name__)

PNL_BASE_URL = "https://user-pnl-api.polymarket.com"

DIRECT_PERIODS = {
    "Today": ("1d", "1h"),
    "7 Days": ("1w", "1h"),
    "30 Days": ("1m", "1d"),
}

CALCULATED_PERIODS = ["3 Days", "MtD", "3 months", "QtD"]


def _get_period_start(label: str) -> datetime | None:
    now = datetime.now(UTC).replace(tzinfo=None)
    if label == "3 Days":
        return now - timedelta(days=3)
    elif label == "MtD":
        return now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    elif label == "3 months":
        return now - timedelta(days=90)
    elif label == "QtD":
        quarter_month = ((now.month - 1) // 3) * 3 + 1
        return now.replace(month=quarter_month, day=1, hour=0, minute=0, second=0, microsecond=0)
    return None


def _parse_timestamp(t) -> datetime:
    if isinstance(t, (int, float)):
        return datetime.fromtimestamp(t, tz=UTC).replace(tzinfo=None)
    t = str(t).replace("+00:00", "").replace("Z", "").strip()
    if t.isdigit():
        v = int(t)
        if v > 1e12:
            v = v / 1000
        return datetime.fromtimestamp(v, tz=UTC).replace(tzinfo=None)
    return datetime.fromisoformat(t)


def _find_baseline(snapshots: list[tuple], period_start: datetime) -> float:
    baseline = 0.0
    for ts, pnl in snapshots:
        if ts <= period_start:
            baseline = pnl
        else:
            break
    return baseline


class PnlService:
    def __init__(self, wallet: str):
        self.wallet = wallet
        self._http: httpx.AsyncClient | None = None

    @property
    def http(self) -> httpx.AsyncClient:
        if self._http is None or self._http.is_closed:
            self._http = httpx.AsyncClient(timeout=15.0)
        return self._http

    async def close(self):
        if self._http and not self._http.is_closed:
            await self._http.aclose()

    async def _fetch_pnl(self, interval: str, fidelity: str) -> list[dict]:
        resp = await self.http.get(
            f"{PNL_BASE_URL}/user-pnl",
            params={
                "user_address": self.wallet,
                "interval": interval,
                "fidelity": fidelity,
            },
        )
        resp.raise_for_status()
        return resp.json()

    async def fetch_all_periods(self) -> dict:
        """Fetch PNL for all 8 periods. Returns {period_label: pnl_value}."""
        results = {}

        try:
            # Direct API periods: Today, 7 Days, 30 Days
            for label, (interval, fidelity) in DIRECT_PERIODS.items():
                try:
                    data = await self._fetch_pnl(interval, fidelity)
                    if data and len(data) > 1:
                        results[label] = round(float(data[-1]["p"]) - float(data[0]["p"]), 2)
                    else:
                        results[label] = 0.0
                except Exception:
                    logger.warning("PNL fetch failed for %s", label, exc_info=True)
                    results[label] = 0.0

            # All-time daily: Inception + baselines for calculated periods
            try:
                all_data = await self._fetch_pnl("all", "1h")
            except Exception:
                logger.warning("PNL fetch failed for all-time", exc_info=True)
                all_data = []

            if all_data:
                inception_pnl = round(float(all_data[-1].get("p", 0)), 2)
                results["Inception"] = inception_pnl

                # Parse daily snapshots for baseline lookups
                daily_snapshots = []
                for s in all_data:
                    try:
                        ts = _parse_timestamp(s["t"])
                        pnl = float(s["p"])
                        daily_snapshots.append((ts, pnl))
                    except (ValueError, TypeError, KeyError):
                        continue
                daily_snapshots.sort(key=lambda x: x[0])

                # Calculated periods
                for label in CALCULATED_PERIODS:
                    period_start = _get_period_start(label)
                    if period_start:
                        baseline = _find_baseline(daily_snapshots, period_start)
                        results[label] = round(inception_pnl - baseline, 2)
                    else:
                        results[label] = 0.0
            else:
                results["Inception"] = 0.0
                for label in CALCULATED_PERIODS:
                    results[label] = 0.0

            logger.info(
                "PNL sync: Today=%.2f, 7D=%.2f, 30D=%.2f, Inception=%.2f",
                results.get("Today", 0), results.get("7 Days", 0),
                results.get("30 Days", 0), results.get("Inception", 0),
            )
        finally:
            await self.close()

        # Return in fixed display order
        period_order = ["Today", "3 Days", "7 Days", "MtD", "30 Days", "3 months", "QtD", "Inception"]
        return {label: results.get(label, 0.0) for label in period_order}
