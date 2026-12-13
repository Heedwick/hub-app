"""Главная логика шлюза.

Четыре потока работы, все соединения исходящие:
1. сверка: полный список сущностей с комнатами и состояниями уходит в облако;
2. события: изменения в доме идут в облако — дискретные в журнал, показания только как текущее состояние;
3. команды: шлюз забирает очередь, проверяет по локальному списку разрешённого и исполняет в Home Assistant;
4. буфер: если облако недоступно, события ждут в памяти и уходят после восстановления связи.
"""
from __future__ import annotations

import asyncio
import fnmatch
import hashlib
import json
import logging
import os
import secrets
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from . import __version__
from .cloud import Cloud, CloudError, CloudUnauthorized
from .ha import HAError, HomeAssistant

log = logging.getLogger("heedwick.gateway")

# Что вообще уходит в облако. Местоположение людей и камеры не уходят никогда.
SYNC_DOMAINS = {
    "light", "switch", "climate", "cover", "fan", "scene", "script", "valve", "water_heater",
    "humidifier", "input_boolean", "sensor", "binary_sensor", "lock", "alarm_control_panel",
    "vacuum", "media_player", "button", "number", "select", "siren",
}
# Чем шлюз согласен управлять. Должно совпадать с облаком, но решает шлюз.
CONTROL_DOMAINS = {
    "light", "switch", "climate", "cover", "fan", "scene", "script", "valve", "water_heater",
    "humidifier", "input_boolean",
}
# К этому шлюз не прикасается, что бы ни прислало облако.
NEVER_DOMAINS = {"lock", "alarm_control_panel"}
# Смена состояния этих сущностей — событие для журнала. Остальное идёт как текущее состояние.
EVENT_DOMAINS = {
    "light", "switch", "climate", "cover", "fan", "valve", "water_heater", "humidifier",
    "input_boolean", "lock", "alarm_control_panel", "binary_sensor", "vacuum", "siren",
}
# Чистый шум без пользы для дома. Всё остальное отдаём: что оставить на хабе, решает список exclude в правилах хаба.
SKIP_PLATFORMS = {"sun"}
# Сведения о сети, которым в облаке делать нечего, даже если правила хаба о них молчат.
ALWAYS_EXCLUDE = ["sensor.*external_ip*", "sensor.*_ip_address", "sensor.*public_ip*"]
NOISY_CLASSES = {"motion", "occupancy", "presence", "moving", "sound", "vibration"}
DROP_ATTRIBUTES = {"friendly_name", "icon", "entity_picture", "entity_picture_local", "access_token"}
MAX_ATTRIBUTES_BYTES = 2000
SENSOR_INTERVAL = 60.0       # показание датчика уходит не чаще раза в минуту
EVENT_INTERVAL = 5.0         # событие одной сущности не чаще раза в 5 секунд
NOISY_EVENT_INTERVAL = 60.0  # движение и присутствие — не чаще раза в минуту
BUFFER_SIZE = 5000
RESYNC_EVERY = 6 * 3600
STATS_EVERY = 600           # почасовые сводки забираем раз в десять минут
STATS_BACKFILL_HOURS = 48   # при старте досылаем двое суток
POLICY_EVERY = 300          # правила хаба перечитываются каждые пять минут

LIGHT_PARAMS = {"brightness_pct", "color_temp_kelvin", "rgb_color"}


@dataclass
class Config:
    hub_key: str
    cloud_url: str
    ha_url: str
    ha_token: str
    install_type: str


DATA_DIR = "/data"  # постоянная папка приложения Home Assistant; вне его ключ задаётся переменной


def _options() -> dict:
    try:
        with open(os.path.join(DATA_DIR, "options.json"), encoding="utf-8") as file:
            return json.load(file)
    except (OSError, ValueError):
        return {}


def _own_key() -> str:
    """Ключ, который хаб создал сам при первом запуске. Наружу он не выходит: облако знает только его отпечаток."""
    path = os.path.join(DATA_DIR, "hub_key")
    try:
        with open(path, encoding="utf-8") as file:
            key = file.read().strip()
        if len(key) >= 32:
            return key
    except OSError:
        pass
    key = secrets.token_urlsafe(48)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as file:
        file.write(key)
    return key


def pairing_code(hub_key: str) -> str:
    return hashlib.sha256(hub_key.encode()).hexdigest()


def load_config() -> Config:
    options = _options()
    supervisor_token = os.environ.get("SUPERVISOR_TOKEN")
    hub_key = (os.environ.get("HEEDWICK_HUB_KEY") or options.get("hub_key") or "").strip()
    if not hub_key and os.path.isdir(DATA_DIR):
        hub_key = _own_key()
    ha_token = os.environ.get("HA_TOKEN", "").strip() or (supervisor_token or "")
    if not hub_key or not ha_token:
        raise SystemExit("Нужны HEEDWICK_HUB_KEY и HA_TOKEN (в приложении Home Assistant оба появляются сами).")
    return Config(
        hub_key=hub_key,
        cloud_url=(os.environ.get("HEEDWICK_CLOUD_URL") or options.get("cloud_url")
                   or "https://flpxpapcumrjtixgbczp.supabase.co/functions/v1/hub"),
        ha_url=os.environ.get("HA_URL") or (
            "ws://supervisor/core/websocket" if supervisor_token else "ws://homeassistant.local:8123/api/websocket"),
        ha_token=ha_token,
        install_type=os.environ.get("HEEDWICK_INSTALL_TYPE", "haos" if supervisor_token else "container"),
    )


def utc(value: str | None = None) -> str:
    if value:
        return value
    return datetime.now(timezone.utc).isoformat()


def clean_attributes(attributes: dict) -> dict:
    kept = {k: v for k, v in attributes.items() if k not in DROP_ATTRIBUTES}
    if len(json.dumps(kept, default=str)) > MAX_ATTRIBUTES_BYTES:
        kept = {k: v for k, v in kept.items() if isinstance(v, (int, float, bool)) or (isinstance(v, str) and len(v) < 60)}
    return kept


class Gateway:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.cloud = Cloud(config.cloud_url, config.hub_key)
        self.ha: HomeAssistant | None = None
        self.policy_never: list[str] = []
        self.policy_exclude: list[str] = []         # что этот дом в облако не отдаёт совсем
        self.ignored: set[str] = set()              # сущности, намеренно оставленные на хабе
        self.known: dict[str, dict] = {}            # сущности, которые ушли в облако: класс и т. п.
        self.events: deque[dict] = deque(maxlen=BUFFER_SIZE)
        self.states: dict[str, dict] = {}           # последнее неотправленное состояние по сущности
        self.last_state_sent: dict[str, float] = {}
        self.last_event_sent: dict[str, float] = {}
        self.resync_requested = asyncio.Event()
        self.first_sync_done = False

    # ---------- запуск и переподключение ----------

    async def run(self) -> None:
        log.info("Шлюз Heedwick %s. Код привязки хаба: %s", __version__, pairing_code(self.config.hub_key))
        await self.cloud.open()
        try:
            await asyncio.gather(self.ha_loop(), self.flush_loop(), self.command_loop(), self.policy_loop(),
                                 self.stats_loop())
        finally:
            await self.cloud.close()

    async def ha_loop(self) -> None:
        delay = 2
        while True:
            self.ha = HomeAssistant(self.config.ha_url, self.config.ha_token)
            resync: asyncio.Task | None = None
            try:
                await self.ha.connect()
                log.info("Home Assistant %s на связи", self.ha.version)
                await self.say_hello()
                await self.sync_entities()
                await self.ha.subscribe("state_changed", self.on_state_changed)
                for registry in ("entity", "device", "area", "floor"):
                    await self.ha.subscribe(f"{registry}_registry_updated", lambda _e: self.resync_requested.set())
                resync = asyncio.create_task(self.resync_loop())
                delay = 2
                await self.ha.wait_closed()
                log.warning("Соединение с Home Assistant закрылось")
            except CloudUnauthorized:
                log.warning("Облако не знает этот хаб. Передайте инженеру код привязки: %s",
                            pairing_code(self.config.hub_key))
                delay = 30
            except (HAError, OSError, asyncio.TimeoutError, CloudError) as error:
                log.warning("Home Assistant или облако недоступны: %s", error)
            except Exception:
                log.exception("Сбой в работе с Home Assistant")
            finally:
                if resync:
                    resync.cancel()
                await self.ha.close()
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)

    async def say_hello(self) -> None:
        assert self.ha
        reply = await self.cloud.hello(__version__, self.ha.version, self.config.install_type)
        allowed = (reply.get("policy") or {}).get("allowed") or {}
        self.policy_never = [str(p) for p in allowed.get("never", [])]
        self.policy_exclude = [str(p) for p in allowed.get("exclude", [])]
        log.info("Облако на связи, хаб %s, список разрешённого v%s",
                 reply.get("hub_id"), (reply.get("policy") or {}).get("version"))

    async def stats_loop(self) -> None:
        """Сырые показания остаются на хабе. В облако уходят готовые часовые сводки из статистики Home Assistant."""
        cursor = datetime.now(timezone.utc) - timedelta(hours=STATS_BACKFILL_HOURS)
        await asyncio.sleep(20)  # даём пройти первой сверке
        while True:
            try:
                cursor = await self.send_stats(cursor)
            except (HAError, CloudError, OSError, asyncio.TimeoutError) as error:
                log.warning("Сводки не отправлены: %s", error)
            await asyncio.sleep(STATS_EVERY)

    async def send_stats(self, cursor: datetime) -> datetime:
        if not self.ha or not self.known:
            return cursor
        listed = await self.ha.call("recorder/list_statistic_ids")
        ids = [item["statistic_id"] for item in listed if item["statistic_id"] in self.known]
        if not ids:
            return cursor
        now = datetime.now(timezone.utc)
        start = cursor.replace(minute=0, second=0, microsecond=0)
        result = await self.ha.call(
            "recorder/statistics_during_period", timeout=60,
            start_time=start.isoformat(), end_time=now.isoformat(),
            statistic_ids=ids, period="hour", types=["mean", "min", "max", "change", "state"],
        )
        rows, latest = [], cursor
        for entity_id, points in (result or {}).items():
            for point in points:
                raw = point["start"]
                begin = (datetime.fromtimestamp(raw / 1000, timezone.utc) if isinstance(raw, (int, float))
                         else datetime.fromisoformat(str(raw).replace("Z", "+00:00")))
                if begin + timedelta(hours=1) > now:
                    continue  # час ещё не закончился
                rows.append({
                    "ha_entity_id": entity_id, "start": begin.isoformat(),
                    "mean": point.get("mean"), "min": point.get("min"), "max": point.get("max"),
                    "change": point.get("change"), "state": point.get("state"),
                })
                latest = max(latest, begin)
        for index in range(0, len(rows), 500):
            await self.cloud.post_stats(rows[index:index + 500])
        if rows:
            log.info("Сводки: отправлено %d часовых значений по %d показателям", len(rows), len(ids))
        return latest  # последний отправленный час при следующем заходе перешлём ещё раз, это безвредно

    async def policy_loop(self) -> None:
        """Правила меняет инженер в облаке. Без этого цикла хаб жил бы по старым до переподключения."""
        while True:
            await asyncio.sleep(POLICY_EVERY)
            if not self.ha or self.ha.version == "unknown":
                continue
            before = (self.policy_never, self.policy_exclude)
            try:
                await self.say_hello()
            except (CloudError, OSError, asyncio.TimeoutError):
                continue
            if before[1] != self.policy_exclude:
                self.resync_requested.set()  # изменилось, что отдаём: пересверяем список

    async def resync_loop(self) -> None:
        while True:
            try:
                await asyncio.wait_for(self.resync_requested.wait(), RESYNC_EVERY)
                await asyncio.sleep(5)  # изменения реестра идут пачкой, ждём, пока улягутся
            except asyncio.TimeoutError:
                pass
            self.resync_requested.clear()
            try:
                await self.sync_entities()
            except (HAError, CloudError, OSError, asyncio.TimeoutError) as error:
                log.warning("Сверка не удалась: %s", error)

    # ---------- сверка ----------

    async def sync_entities(self) -> None:
        assert self.ha
        states, registry, devices, areas, floors = await asyncio.gather(
            self.ha.call("get_states"),
            self.ha.call("config/entity_registry/list"),
            self.ha.call("config/device_registry/list"),
            self.ha.call("config/area_registry/list"),
            self.ha.call("config/floor_registry/list"),
        )
        reg = {e["entity_id"]: e for e in registry}
        dev = {d["id"]: d for d in devices}
        area = {a["area_id"]: a for a in areas}
        floor = {f["floor_id"]: f for f in floors}

        items, known, ignored = [], {}, set()
        for state in states:
            entity_id = state["entity_id"]
            domain = entity_id.split(".", 1)[0]
            if domain not in SYNC_DOMAINS:
                continue
            entry = reg.get(entity_id, {})
            if entry.get("platform") in SKIP_PLATFORMS or any(
                    fnmatch.fnmatch(entity_id, pattern) for pattern in ALWAYS_EXCLUDE + self.policy_exclude):
                ignored.add(entity_id)
                continue
            device = dev.get(entry.get("device_id") or "", {})
            area_id = entry.get("area_id") or device.get("area_id")
            room = area.get(area_id or "", {})
            level = floor.get(room.get("floor_id") or "", {})
            attributes = state.get("attributes", {})
            category = entry.get("entity_category")
            meta = {
                "device_class": attributes.get("device_class") or entry.get("original_device_class"),
                "unit": attributes.get("unit_of_measurement"),
                "icon": entry.get("icon") or attributes.get("icon") or entry.get("original_icon"),
                "entity_category": category,
                "supported_features": attributes.get("supported_features"),
                "area": room.get("name"),
                "floor": level.get("name"),
                "device": {
                    "name": device.get("name_by_user") or device.get("name"),
                    "manufacturer": device.get("manufacturer"),
                    "model": device.get("model"),
                } if device else None,
            }
            meta = {k: v for k, v in meta.items() if v is not None}
            known[entity_id] = {"domain": domain, "device_class": meta.get("device_class")}
            items.append({
                "ha_entity_id": entity_id,
                "name": attributes.get("friendly_name") or entry.get("name") or entry.get("original_name") or entity_id,
                "area_id": area_id,
                "area": room.get("name"),
                "floor": level.get("name"),
                "floor_level": level.get("level"),
                "hidden": bool(entry.get("hidden_by")) or category in ("config", "diagnostic"),
                "meta": meta,
                "state": state.get("state"),
                "attributes": clean_attributes(attributes),
                "changed_at": state.get("last_changed"),
            })

        added = 0
        for start in range(0, len(items), 500):
            reply = await self.cloud.put_entities(items[start:start + 500])
            added += int(reply.get("added", 0))
        self.known = known
        self.ignored = ignored
        log.info("Сверка: %d сущностей, новых %d, комнат %d, оставлено на хабе %d",
                 len(items), added, len(area), len(ignored))
        if added and self.first_sync_done:
            self.queue_event({"kind": "entities_added", "payload": {"count": added}, "occurred_at": utc()})
        self.first_sync_done = True

    # ---------- события из дома ----------

    def on_state_changed(self, event: dict) -> None:
        data = event.get("data", {})
        entity_id = data.get("entity_id", "")
        new, old = data.get("new_state"), data.get("old_state")
        if new is None:
            return
        info = self.known.get(entity_id)
        if info is None:
            if entity_id not in self.ignored and entity_id.split(".", 1)[0] in SYNC_DOMAINS:
                self.resync_requested.set()  # появилась новая сущность
            return
        attributes = clean_attributes(new.get("attributes", {}))
        changed_at = new.get("last_updated") or event.get("time_fired")
        self.states[entity_id] = {
            "ha_entity_id": entity_id, "state": new.get("state"),
            "attributes": attributes, "changed_at": changed_at,
        }
        state_changed = old is None or old.get("state") != new.get("state")
        if state_changed and info["domain"] in EVENT_DOMAINS:
            now = time.monotonic()
            interval = NOISY_EVENT_INTERVAL if info.get("device_class") in NOISY_CLASSES else EVENT_INTERVAL
            if now - self.last_event_sent.get(entity_id, 0) >= interval:
                self.last_event_sent[entity_id] = now
                self.states.pop(entity_id, None)  # событие само обновит состояние
                self.queue_event({
                    "ha_entity_id": entity_id, "kind": "state_changed", "state": new.get("state"),
                    "attributes": attributes, "occurred_at": changed_at,
                    "payload": {"from": old.get("state") if old else None},
                })

    def queue_event(self, event: dict) -> None:
        if len(self.events) == self.events.maxlen:
            log.warning("Буфер событий полон, самое старое событие потеряно")
        self.events.append(event)

    async def flush_loop(self) -> None:
        delay = 1.5
        while True:
            await asyncio.sleep(delay)
            try:
                await self.flush()
                delay = 1.5
            except (CloudError, OSError, asyncio.TimeoutError) as error:
                delay = min(delay * 2, 60)
                log.warning("Облако недоступно (%s), в буфере %d событий", error, len(self.events))

    async def flush(self) -> None:
        while self.events:
            batch = [self.events[i] for i in range(min(200, len(self.events)))]
            await self.cloud.post_events(batch)
            for _ in batch:  # убираем только после успешной отправки
                self.events.popleft()
        now = time.monotonic()
        due = []
        for entity_id, state in list(self.states.items()):
            is_sensor = self.known.get(entity_id, {}).get("domain") == "sensor"
            if is_sensor and now - self.last_state_sent.get(entity_id, 0) < SENSOR_INTERVAL:
                continue
            due.append(entity_id)
        for start in range(0, len(due), 500):
            chunk = due[start:start + 500]
            await self.cloud.post_states([self.states[e] for e in chunk])
            for entity_id in chunk:
                self.states.pop(entity_id, None)
                self.last_state_sent[entity_id] = now

    # ---------- команды из облака ----------

    async def command_loop(self) -> None:
        delay = 2
        while True:
            try:
                commands = await self.cloud.get_commands(wait=20)
                delay = 2
            except (CloudError, OSError, asyncio.TimeoutError) as error:
                log.warning("Очередь команд недоступна: %s", error)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 60)
                continue
            for command in commands:
                status, result = await self.execute(command)
                log.info("Команда %s %s → %s", command.get("action"), command.get("ha_entity_id"), status)
                try:
                    await self.cloud.post_result(command["id"], status, result)
                except (CloudError, OSError, asyncio.TimeoutError) as error:
                    log.warning("Не удалось сообщить итог команды: %s", error)

    def refuse_reason(self, entity_id: str, domain: str, expires_at: str | None) -> str | None:
        if domain in NEVER_DOMAINS or any(fnmatch.fnmatch(entity_id, pattern) for pattern in self.policy_never):
            return "never_allowed"
        if domain not in CONTROL_DOMAINS:
            return "domain_not_controllable"
        if entity_id not in self.known:
            return "unknown_entity"
        if expires_at:
            try:
                if datetime.fromisoformat(expires_at.replace("Z", "+00:00")) < datetime.now(timezone.utc):
                    return "expired"
            except ValueError:
                return "bad_expiry"
        return None

    @staticmethod
    def to_service(domain: str, action: str, params: dict) -> tuple[str, str, dict] | None:
        if action in ("turn_on", "turn_off", "toggle"):
            data = {k: v for k, v in params.items() if k in LIGHT_PARAMS} if (domain, action) == ("light", "turn_on") else {}
            if (domain, action) == ("fan", "turn_on") and "percentage" in params:
                data = {"percentage": params["percentage"]}
            return "homeassistant" if not data else domain, action, data
        if action == "set_temperature" and domain in ("climate", "water_heater") and "temperature" in params:
            return domain, "set_temperature", {"temperature": params["temperature"]}
        if action in ("open", "close", "stop") and domain in ("cover", "valve"):
            return domain, f"{action}_{domain}", {}
        if action == "activate" and domain in ("scene", "script"):
            return domain, "turn_on", {}
        return None

    async def execute(self, command: dict) -> tuple[str, dict]:
        entity_id = command.get("ha_entity_id") or ""
        domain = entity_id.split(".", 1)[0]
        reason = self.refuse_reason(entity_id, domain, command.get("expires_at"))
        if reason:
            return "rejected", {"reason": reason}
        service = self.to_service(domain, command.get("action", ""), command.get("params") or {})
        if service is None:
            return "rejected", {"reason": "unknown_action"}
        if not self.ha:
            return "failed", {"error": "home_assistant_offline"}
        try:
            await self.ha.call_service(service[0], service[1], entity_id, service[2])
            return "done", {"service": f"{service[0]}.{service[1]}"}
        except (HAError, OSError, asyncio.TimeoutError) as error:
            return "failed", {"error": str(error)[:300]}
