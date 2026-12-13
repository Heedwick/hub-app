"""Соединение с Home Assistant по его WebSocket API. Одно соединение, запросы с номерами, подписки на события."""
from __future__ import annotations

import asyncio
import logging
from typing import Any, Awaitable, Callable

import aiohttp

log = logging.getLogger("heedwick.ha")


class HAError(Exception):
    pass


class HomeAssistant:
    def __init__(self, url: str, token: str) -> None:
        self._url = url
        self._token = token
        self._session: aiohttp.ClientSession | None = None
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._next_id = 1
        self._pending: dict[int, asyncio.Future] = {}
        self._handlers: dict[int, Callable[[dict], Awaitable[None] | None]] = {}
        self._reader: asyncio.Task | None = None
        self.version = "unknown"

    async def connect(self) -> None:
        # Хаб в локальной сети: системный прокси для него не нужен.
        self._session = aiohttp.ClientSession(trust_env=False)
        self._ws = await self._session.ws_connect(self._url, max_msg_size=0, heartbeat=30)
        first = await self._ws.receive_json()
        if first.get("type") != "auth_required":
            raise HAError(f"unexpected greeting: {first.get('type')}")
        await self._ws.send_json({"type": "auth", "access_token": self._token})
        reply = await self._ws.receive_json()
        if reply.get("type") != "auth_ok":
            raise HAError("Home Assistant rejected the token")
        self.version = reply.get("ha_version", "unknown")
        self._reader = asyncio.create_task(self._read())

    async def close(self) -> None:
        if self._reader:
            self._reader.cancel()
        if self._ws:
            await self._ws.close()
        if self._session:
            await self._session.close()
        for future in self._pending.values():
            if not future.done():
                future.set_exception(HAError("connection closed"))
        self._pending.clear()
        self._handlers.clear()

    async def wait_closed(self) -> None:
        if self._reader:
            await asyncio.wait([self._reader])

    async def _read(self) -> None:
        assert self._ws
        async for msg in self._ws:
            if msg.type != aiohttp.WSMsgType.TEXT:
                continue
            data = msg.json()
            kind, ident = data.get("type"), data.get("id")
            if kind == "result":
                future = self._pending.pop(ident, None)
                if future and not future.done():
                    if data.get("success"):
                        future.set_result(data.get("result"))
                    else:
                        future.set_exception(HAError((data.get("error") or {}).get("message", "error")))
            elif kind == "event":
                handler = self._handlers.get(ident)
                if handler:
                    try:
                        result = handler(data["event"])
                        if asyncio.iscoroutine(result):
                            await result
                    except Exception:  # обработчик не должен рвать соединение
                        log.exception("event handler failed")

    async def call(self, kind: str, timeout: float = 30, **fields: Any) -> Any:
        if not self._ws or self._ws.closed:
            raise HAError("not connected")
        ident = self._next_id
        self._next_id += 1
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[ident] = future
        await self._ws.send_json({"id": ident, "type": kind, **fields})
        try:
            return await asyncio.wait_for(future, timeout)
        finally:
            self._pending.pop(ident, None)

    async def subscribe(self, event_type: str, handler: Callable[[dict], Awaitable[None] | None]) -> None:
        ident = self._next_id  # номер подписки совпадает с номером запроса
        self._handlers[ident] = handler
        await self.call("subscribe_events", event_type=event_type)

    async def call_service(self, domain: str, service: str, entity_id: str, data: dict | None = None) -> None:
        await self.call(
            "call_service", domain=domain, service=service,
            service_data=data or {}, target={"entity_id": entity_id},
        )
