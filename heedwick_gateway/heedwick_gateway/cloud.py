"""Облачная сторона: обычные HTTPS-запросы, всегда исходящие. Хаб знает только этот адрес."""
from __future__ import annotations

import logging
from typing import Any

import aiohttp

log = logging.getLogger("heedwick.cloud")


class CloudError(Exception):
    pass


class CloudUnauthorized(CloudError):
    """Облако не знает ключ этого хаба: хаб ещё не привязан или отозван."""


class Cloud:
    def __init__(self, base_url: str, hub_key: str) -> None:
        self._base = base_url.rstrip("/")
        self._headers = {"Authorization": f"Bearer {hub_key}"}
        self._session: aiohttp.ClientSession | None = None

    async def open(self) -> None:
        self._session = aiohttp.ClientSession(trust_env=True, headers=self._headers)

    async def close(self) -> None:
        if self._session:
            await self._session.close()

    async def _request(self, method: str, path: str, body: Any = None, timeout: float = 30) -> dict:
        assert self._session
        async with self._session.request(
            method, self._base + path, json=body, timeout=aiohttp.ClientTimeout(total=timeout),
        ) as response:
            if response.status == 401:
                raise CloudUnauthorized("cloud rejected the hub key")
            if response.status >= 400:
                raise CloudError(f"{method} {path}: HTTP {response.status}")
            return await response.json()

    async def hello(self, agent_version: str, ha_version: str, install_type: str) -> dict:
        return await self._request("POST", "/hello", {
            "agent_version": agent_version, "ha_version": ha_version, "install_type": install_type,
        })

    async def put_entities(self, entities: list[dict]) -> dict:
        return await self._request("PUT", "/entities", {"entities": entities}, timeout=60)

    async def post_events(self, events: list[dict]) -> dict:
        return await self._request("POST", "/events", {"events": events})

    async def post_states(self, states: list[dict]) -> dict:
        return await self._request("POST", "/states", {"states": states})

    async def post_stats(self, stats: list[dict]) -> dict:
        return await self._request("POST", "/stats", {"stats": stats}, timeout=60)

    async def get_commands(self, wait: int = 20) -> list[dict]:
        data = await self._request("GET", f"/commands?wait={wait}", timeout=wait + 20)
        return data.get("commands", [])

    async def post_result(self, command_id: str, status: str, result: dict | None = None) -> None:
        await self._request("POST", "/commands/result", {"id": command_id, "status": status, "result": result})
