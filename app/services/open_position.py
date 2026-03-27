import logging

import httpx
from django.conf import settings

logger = logging.getLogger(__name__)


class OpenPositionService:
    def __init__(self):
        self.base_url = "https://data-api.polymarket.com"
        self.wallet = settings.POLYMARKET_WALLET_ADDRESS.lower()
        self._http: httpx.AsyncClient | None = None

    @property
    def http(self) -> httpx.AsyncClient:
        if self._http is None or self._http.is_closed:
            self._http = httpx.AsyncClient(timeout=30.0)
        return self._http

    async def close(self):
        if self._http and not self._http.is_closed:
            await self._http.aclose()

    async def _fetch_json(self, url: str) -> list[dict]:
        resp = await self.http.get(url)
        resp.raise_for_status()
        return resp.json()

    async def fetch_all_open_positions(self) -> list[dict]:
        """Paginate through all open positions."""
        all_positions: list[dict] = []
        offset = 0
        limit = 500
        try:
            while True:
                url = (
                    f"{self.base_url}/positions"
                    f"?user={self.wallet}&sortBy=CURRENT&sortDirection=DESC"
                    f"&sizeThreshold=0&limit={limit}&offset={offset}"
                )
                try:
                    data = await self._fetch_json(url)
                except httpx.HTTPStatusError:
                    logger.warning("Position fetch failed at offset=%d", offset)
                    break
                if not data:
                    break
                all_positions.extend(data)
                if len(data) < limit:
                    break
                offset += limit
        finally:
            await self.close()

        logger.info("Fetched %d open positions", len(all_positions))
        return all_positions
