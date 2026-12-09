"""사용자 키별 NH 시세 연결을 공유한다. 브라우저 수와 증권사 연결 수는 독립적이다."""

import asyncio
import json
import logging
import math
import os
import random
import re
import ssl
import time
from contextlib import asynccontextmanager
from datetime import datetime

import aiosqlite
import truststore
import websockets

from core.cache import MemoryTTLCache
from domain import stock_orders as order_rules
from domain.timeutil import KST as _KST
from repositories import account_holdings, brokers
from repositories.broker_secrets import BrokerError
from services.brokers import namuh, namuh_ws, notifications, overseas_realtime, stock_orders
from services.brokers.sync import sync_account
from services.portfolio.quotes import should_accept_quote_snapshot

_quotes = MemoryTTLCache("namuh.realtime", 90)
_status: dict[object, dict] = {}
_coverage: dict[object, set[str]] = {}
logger = logging.getLogger(__name__)
_send_locks = namuh_ws._send_locks
_subscribe = namuh_ws.subscribe
# 주문 창의 실시간 호가(KRX ob · NXT nb · 통합 mb). 국내 시세 소켓의 등록 한도 중 한 칸을 비워 둔다.
BOOK_CHANNEL = order_rules.VENUE_BOOK_CHANNEL["KRX"]
BOOK_VENUE = {channel: venue for venue, channel in order_rules.VENUE_BOOK_CHANNEL.items()}
BOOK_SLOTS = 1
# 체결통보: 국내주식·주간 국내파생(d2), 야간 국내파생(dv).
FILL_CHANNELS = frozenset({"d2", "dv"})


def _hub():
    from services.realtime.hub import get_hub
    return get_hub()


@asynccontextmanager
async def _book_feed(ws, cid, access, user, enabled):
    """주문 창을 연 브라우저가 요청한 종목·시장의 호가를 연결을 끊지 않고 등록·해제한다.

    books["current"]·["rejected"]는 (채널, 종목코드) 묶음이다. 같은 종목도 시장이 바뀌면 채널을 바꿔 다시 등록한다.
    """
    books = {"current": set(), "pending": None, "rejected": set()}
    if not enabled:
        yield None
        return

    async def sync():
        try:
            while True:
                requested = {(order_rules.VENUE_BOOK_CHANNEL.get(venue, BOOK_CHANNEL), code) for code, venue in _hub().book_codes(cid)}
                wanted = set(sorted(requested - books["rejected"])[:BOOK_SLOTS])
                for channel, code in books["current"] - wanted:
                    await namuh_ws._send(ws, cid, access, channel, code, "2")
                    books["current"].discard((channel, code))
                for channel, code in wanted - books["current"]:
                    # 보낸 뒤 대기 중 취소돼도 종료 때 반납하도록 먼저 기록한다.
                    books["pending"] = (channel, code)
                    books["current"].add((channel, code))
                    await _subscribe(ws, cid, access, channel, code)
                await asyncio.sleep(.5)
        except websockets.exceptions.ConnectionClosed:
            pass

    task = asyncio.create_task(sync())
    try:
        yield books
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        try:
            async with asyncio.timeout(3):
                for channel, code in tuple(books["current"]):
                    await namuh_ws._send(ws, cid, access, channel, code, "2")
        except (OSError, websockets.exceptions.WebSocketException, TimeoutError):
            pass


async def _publish_fill(user: str, aid: str, environment: str, body) -> None:
    if not isinstance(body, dict):
        return
    try:
        event = await stock_orders.fill_event(user, aid, environment, body)
    except (BrokerError, aiosqlite.Error, ValueError) as exc:
        logger.warning("NH 체결 알림 생성 보류: %s", type(exc).__name__)
        return
    if event:
        _hub().notify(user, event)


@asynccontextmanager
async def _register(ws, cid, access, registrations, notice_channels, changed):
    async def register():
        try:
            for channel in notice_channels:
                await _subscribe(ws, cid, access, channel, "")
            if changed:
                changed(None)
            for channel, key in dict.fromkeys(registrations.values()):
                await _subscribe(ws, cid, access, channel, key)
        except websockets.exceptions.ConnectionClosed:
            # 서버가 등록 중 닫아도 이미 받은 거절 ACK는 수신 루프가 처리한다.
            pass

    pairs = [(channel, "") for channel in notice_channels] + list(registrations.values())
    async with namuh_ws.registrations(ws, cid, access, pairs):
        sender = asyncio.create_task(register())
        try:
            yield
        finally:
            sender.cancel()
            await asyncio.gather(sender, return_exceptions=True)


def subscription(code: str) -> tuple[str, str] | None:
    if code == "KRX_GOLD":
        return "g4", "M04020000"
    if re.fullmatch(r"[0-9][0-9A-Z]{5}", code):
        return "mc", code
    info = overseas_realtime.instrument(code)
    if info:
        return "RC", info["symbol"]
    return None


def select_codes(rows: list[dict], limit: int, *, foreign: bool = False) -> list[str]:
    # 금현물도 동일한 등록 한도를 사용하되 국내 주식에 밀려 제외되지 않게 한다.
    codes = {row["stock_code"] for row in rows if (pair := subscription(row["stock_code"])) and (pair[0] == "RC") == foreign}
    selected, registrations = [], set()
    for code in sorted(codes, key=lambda code: (code != "KRX_GOLD", code)):
        pair = subscription(code)
        if pair in registrations or len(registrations) < limit:
            selected.append(code)
            registrations.add(pair)
    return selected


def normalize(message: dict, now: datetime | None = None) -> dict | None:
    head = message.get("header", {})
    if not isinstance(head, dict):
        return None
    channel = head.get("tr_cd")
    if channel not in ("mc", "g4") or "rsp_cd" in head or "tr_type" in head:
        return None
    body = message.get("body")
    if not isinstance(body, dict):
        return None
    gold = channel == "g4"
    key = str(body.get("shcode" if gold else "code", ""))
    code = "KRX_GOLD" if gold and key == "M04020000" else key
    if subscription(code) != (channel, key):
        return None
    if head.get("tr_key") not in (None, key):
        return None
    now = now or datetime.now(_KST)
    raw_time = str(body.get("time", "")).replace(":", "")
    try:
        at = datetime.strptime(raw_time, "%H%M%S").replace(year=now.year, month=now.month, day=now.day, tzinfo=_KST)
        price = float(body["cheprice" if gold else "price"])
        change = abs(float(body["change"])) * (-1 if str(body.get("sign")) in {"4", "5"} else 1)
        previous = price - change
        if not 0 < price < 1e12 or not math.isfinite(previous) or previous <= 0 or not 0 <= (now - at).total_seconds() < 90:
            return None
        value = float(body.get("totvalue" if gold else "value_won") or 0)
        if not math.isfinite(value) or value < 0:
            return None
        return {"type": "quote", "code": code, "price": price, "previous_close": previous, "change": change,
                "change_pct": change / previous * 100, "source": "namuh_ws", "market": "KRX" if gold else "UN", "currency": "KRW",
                "date": at.date().isoformat(), "as_of": at.isoformat(), "ts": now.timestamp(),
                "received_at": now.isoformat(), "trade_value": value}
    except (KeyError, ValueError, TypeError, OverflowError):
        return None


def quote(user: str, code: str) -> dict | None:
    result = _quotes.get((user, code))
    now = datetime.now(_KST)
    if result and 0 <= (now - datetime.fromisoformat(result["as_of"])).total_seconds() < 90:
        return dict(result)
    return None


def status(user: str) -> dict:
    parts = {}
    for name, key in (("domestic", user), ("foreign", (user, "foreign"))):
        if key not in _status:
            continue
        part = dict(_status[key])
        if part.get("state") == "live" and not 0 <= (datetime.now(_KST) - datetime.fromisoformat(part["last_tick_at"])).total_seconds() < 90:
            part["state"] = "subscribed"
        parts[name] = part
    if not parts:
        return {"state": "waiting", "message": "NH 시세 연결 대기"}
    state = next((state for state in ("live", "subscribed", "connecting", "degraded")
                  if any(part.get("state") == state for part in parts.values())), "waiting")
    return {"state": state, "subscribed": sum(p.get("subscribed", 0) for p in parts.values()),
            "requested": sum(p.get("requested", 0) for p in parts.values()), **parts}


def approved_codes(user: str) -> set[str]:
    return set().union(*(_coverage.get(key, set()) for key in (user, (user, "foreign"))))


async def stream(user: str, cid: str, codes: list[str], environment: str, *, foreign: bool = False,
                 notice_channels: tuple[str, ...] = (), changed=None):
    registrations = {code: subscription(code) for code in codes if subscription(code)}
    if not registrations and not notice_channels:
        return
    delay = 2
    endpoint = "wss://moapi.nhplug.com:17070/websocket" if environment == "mock" else f"wss://api.nhplug.com:{7080 if foreign else 7070}/websocket"
    state_key = (user, "foreign") if foreign else user
    if not registrations:
        state_key = (user, cid, "notices")
    infos = {code: overseas_realtime.instrument(code) for code in codes} if foreign else {}
    context = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    while True:
        reason = "connection_closed"
        response_code = None
        response_codes = set()
        failed_generation = namuh_ws.generation(cid)
        try:
            _coverage[state_key] = set()
            _status[state_key] = {"state": "connecting", "subscribed": 0, "requested": len(set(registrations.values()))}
            if notice_channels:
                notifications._states[(user, cid)] = {"state": "connecting", "approved": set(), "rejected": set()}
            access = await namuh.token(user, cid)
            async with namuh_ws.connect(cid, "foreign" if foreign else "domestic", endpoint, ssl=context, ping_interval=30, ping_timeout=15, open_timeout=15, close_timeout=3, max_size=2**20) as ws, _register(ws, cid, access, registrations, notice_channels, changed), _book_feed(ws, cid, access, user, not foreign and bool(notice_channels)) as books:
                failed_generation = namuh_ws.generation(cid)
                approved = set()
                rejected = set()
                receiving = False
                async for raw in ws:
                    try:
                        message = json.loads(raw)
                    except (json.JSONDecodeError, UnicodeError):
                        continue
                    if not isinstance(message, dict):
                        continue
                    head = message.get("header") or {}
                    if not isinstance(head, dict):
                        continue
                    if "rsp_cd" in head:
                        body = message.get("body") or {}
                        channel = head.get("tr_cd") or (body.get("tr_cd") if isinstance(body, dict) else None)
                        if channel in BOOK_VENUE:
                            # 호가 등록 결과는 시세 연결 상태와 별개다. 거절된 종목·시장은 이 연결에서 다시 요청하지 않는다.
                            pending = books["pending"] if books else None
                            if pending and pending[0] == channel:
                                status = {"type": "orderbook_status", "code": pending[1], "venue": BOOK_VENUE[channel]}
                                if str(head["rsp_cd"]) != "00000":
                                    books["rejected"].add(pending)
                                    books["current"].discard(pending)
                                    _hub().notify(user, {**status, "state": "unavailable"})
                                else:
                                    _hub().notify(user, {**status, "state": "live"})
                            continue
                        ack_code = str(head["rsp_cd"])
                        if ack_code != "00000":
                            # 응답 원문에는 인증정보가 섞일 수 있어 코드·채널만 기록한다.
                            safe_code = ack_code if re.fullmatch(r"[A-Z0-9]{1,20}", ack_code) else "unknown"
                            response_code = safe_code
                            response_codes.add(safe_code)
                            reason = "subscription_rejected"
                            safe_channel = channel if channel in notice_channels or channel in {p[0] for p in registrations.values()} else "unknown"
                            logger.warning("NH WebSocket subscription rejected: channel=%s code=%s", safe_channel, safe_code)
                            if safe_code == "WSS10015":
                                break
                        if channel in notice_channels:
                            state = notifications._states[(user, cid)]
                            if str(head["rsp_cd"]) == "00000":
                                state["approved"].add(channel)
                                if len(state["approved"]) == len(notice_channels) and not state["rejected"]:
                                    state["state"] = "subscribed"
                            else:
                                state["rejected"].add(channel)
                                state["state"] = "degraded"
                            continue
                        keys = body.get("tr_key", head.get("tr_key", [])) if isinstance(body, dict) else []
                        keys = keys if isinstance(keys, list) else [keys]
                        if str(head["rsp_cd"]) != "00000":
                            rejected.update(keys or [pair[1] for pair in registrations.values() if pair not in approved])
                            _status[state_key] = {"state": "degraded", "reason": reason, "response_code": response_code, "subscribed": len(approved),
                                                  "response_codes": sorted(response_codes),
                                                  "requested": len(set(registrations.values())), "rejected": len(rejected),
                                                  "message": "해외 실시간 시세 권한·구독 한도 확인 필요" if foreign else "NH 시세 구독 권한·한도 확인 필요"}
                            continue
                        approved.update(pair for code, pair in registrations.items()
                                        if channel in (None, pair[0]) and
                                        (pair[1] in keys or (foreign and infos.get(code) and infos[code]["gic"] in keys)))
                        _coverage[state_key] = {code for code, pair in registrations.items() if pair in approved}
                        if approved and len(approved) == len(set(registrations.values())):
                            logger.info("NH WebSocket subscribed: market=%s approved=%s requested=%s",
                                        "foreign" if foreign else "domestic", len(approved), len(set(registrations.values())))
                        _status[state_key] = {"state": "subscribed" if approved else "connecting", "subscribed": len(approved), "requested": len(set(registrations.values())), "rejected": len(rejected),
                                              "response_code": response_code, "response_codes": sorted(response_codes), "reason": reason if response_code else None}
                        continue
                    if head.get("tr_cd") in notice_channels:
                        aid = await notifications.account_for_message(user, cid, environment, message)
                        if aid and changed:
                            notice = notifications._states[(user, cid)]
                            notice.update(state="degraded" if notice["rejected"] else "received", last_event_at=datetime.now(_KST).isoformat())
                            changed(aid)
                        if aid and head.get("tr_cd") in FILL_CHANNELS:
                            await _publish_fill(user, aid, environment, message.get("body"))
                        continue
                    if head.get("tr_cd") in BOOK_VENUE:
                        body = message.get("body")
                        tick = order_rules.book_from_ws(body) if isinstance(body, dict) and books else None
                        if tick and (head["tr_cd"], tick["code"]) in books["current"]:
                            _hub().notify(user, {"type": "orderbook", "venue": BOOK_VENUE[head["tr_cd"]], **tick})
                        continue
                    if foreign:
                        body = message.get("body")
                        gic = str(body.get("gicz15") or "").strip() if isinstance(body, dict) else None
                        ticks = []
                        for code, info in infos.items():
                            if info and info["gic"] == gic:
                                tick = overseas_realtime.normalize(message, code, info, datetime.now(_KST))
                                if tick:
                                    tick = await overseas_realtime.to_won(tick)
                                    if tick:
                                        ticks.append(tick)
                    else:
                        ticks = [normalize(message)]
                    for tick in ticks:
                        if tick and tick["code"] in registrations and should_accept_quote_snapshot(quote(user, tick["code"]), tick):
                            if not receiving:
                                logger.info("NH WebSocket receiving: market=%s", "foreign" if foreign else "domestic")
                                receiving = True
                            _quotes.set((user, tick["code"]), tick)
                            _hub().publish(tick, user)
                            _status[state_key] = {"state": "live", "subscribed": len(approved), "requested": len(set(registrations.values())),
                                                  "rejected": len(rejected), "last_tick_at": tick["as_of"],
                                                  "response_code": response_code, "response_codes": sorted(response_codes), "reason": reason if response_code else None}
                            delay = 2
                logger.warning("NH WebSocket closed: market=%s code=%s", "foreign" if foreign else "domestic", getattr(ws, "close_code", None))
        except (BrokerError, OSError, websockets.exceptions.WebSocketException, TimeoutError) as exc:
            if reason != "subscription_rejected":
                reason = "tls_error" if isinstance(exc, ssl.SSLError) else "authentication_error" if isinstance(exc, BrokerError) else "connection_closed" if isinstance(exc, websockets.exceptions.ConnectionClosedOK) else "connection_error"
            logger.warning("NH WebSocket disconnected: market=%s reason=%s error=%s",
                           "foreign" if foreign else "domestic", reason, type(exc).__name__)
        # 정상 close(1000)도 실제 연결 종료다. ACK·live 상태를 재시도 동안 남기지 않는다.
        if notice_channels:
            notifications._states[(user, cid)] = {"state": "degraded", "approved": set()}
        _status[state_key] = {"state": "degraded", "reason": reason, "subscribed": 0,
                              "response_code": response_code,
                              "response_codes": sorted(response_codes),
                              "requested": len(set(registrations.values())),
                              "message": "NH 시세 연결 재시도 중 · 기존 시세 경로 사용"}
        _coverage[state_key] = set()
        for code in codes:
            _quotes.delete((user, code))
        if response_code == "WSS10015" and await namuh_ws.recover(user, cid, failed_generation):
            delay = 2
        await asyncio.sleep(delay + random.random())
        delay = min(delay * 2, 60)


async def run(stop: asyncio.Event):
    jobs, sync_jobs, sync_times, followups = {}, {}, {}, {}
    pending = set()
    wake = asyncio.Event()
    try:
        limit = max(1, min(30, int(os.environ.get("NAMUH_WS_MAX_REGISTRATIONS", "30"))))
    except ValueError:
        limit = 30

    async def refresh(user, aid):
        try:
            await sync_account(user, aid, include_activity=True)
        except (BrokerError, aiosqlite.Error, ValueError) as exc:
            logger.warning("NH 계좌 동기화 보류: %s", type(exc).__name__)
        finally:
            wake.set()

    def invalidate(aid, account_ids):
        for target in ([aid] if aid else account_ids):
            pending.add(target)
            followups[target] = time.monotonic() + 12
        wake.set()

    try:
        while not stop.is_set():
            wake.clear()
            try:
                links = [row for row in await brokers.list_links() if row.get("provider", "namuh") == "namuh"]
                scanner_keys = {link["credential_id"] for link in links if namuh_ws.requested(link["credential_id"], "scanner")}
                desired, users, credentials, reserved = {}, set(), set(), {}
                ordered = sorted(links, key=lambda row: (row["google_sub"], row["environment"] != "live", row["credential_id"]))
                for link in ordered:
                    user, cid, env = link["google_sub"], link["credential_id"], link["environment"]
                    if cid not in credentials:
                        credentials.add(cid)
                        linked = [r for r in links if r["credential_id"] == cid and r["environment"] == env and r["google_sub"] == user]
                        notices = notifications.channels(linked)
                        codes = []
                        if user not in users:
                            users.add(user)
                            rows = await account_holdings.list_positions(user)
                            if any(not re.fullmatch(r"[0-9][0-9A-Z]{5}", r["stock_code"]) and not r["stock_code"].startswith(("CASH_", "CRYPTO_", "FUTURES_", "CMA_", "KRX_")) for r in rows):
                                await overseas_realtime.ensure_master()
                            # 통보 등록과 주문 창 호가 한 칸을 먼저 비워 둔다.
                            codes = select_codes(rows, max(0, limit - len(notices) - (BOOK_SLOTS if notices else 0)))
                            foreign_codes = select_codes(rows, limit, foreign=True)
                            if foreign_codes:
                                if cid in scanner_keys:
                                    # 국내 시세·통보 1개 + 현선물 감시 1개. 세 번째 소켓은 만들지 않는다.
                                    reserved[(user, "foreign")] = {"state": "waiting", "reason": "scanner_reserved", "subscribed": 0,
                                                                 "requested": len({subscription(code) for code in foreign_codes})}
                                else:
                                    desired[(cid, True)] = (user, tuple(foreign_codes), env, (), ())
                        # 같은 키의 국내 시세와 모든 통보를 한 소켓에 합쳐 연결 2개 한도를 지킨다.
                        if codes or notices:
                            desired[(cid, False)] = (user, tuple(codes), env, notices, tuple(r["account_id"] for r in linked))
                    aid = link["account_id"]
                    now = time.monotonic()
                    due = now - sync_times.get(aid, -1000) >= 60 or aid in pending or now >= followups.get(aid, float("inf"))
                    if due and now - sync_times.get(aid, -1000) >= 2 and (aid not in sync_jobs or sync_jobs[aid].done()):
                        pending.discard(aid)
                        if now >= followups.get(aid, float("inf")):
                            followups.pop(aid, None)
                        sync_times[aid] = now
                        sync_jobs[aid] = asyncio.create_task(refresh(user, aid))
                active_accounts = {link["account_id"] for link in links}
                pending.intersection_update(active_accounts)
                for aid in list(sync_jobs):
                    if aid not in active_accounts:
                        sync_jobs[aid].cancel()
                        await asyncio.gather(sync_jobs.pop(aid), return_exceptions=True)
                        sync_times.pop(aid, None)
                        followups.pop(aid, None)
                for key, (signature, task) in list(jobs.items()):
                    if desired.get(key) != signature or task.done():
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)
                        jobs.pop(key)
                        old_user, old_codes, _, _, _ = signature
                        for code in old_codes:
                            _quotes.delete((old_user, code))
                        _status.pop((old_user, "foreign") if key[1] else old_user if old_codes else (old_user, key[0], "notices"), None)
                        _coverage.pop((old_user, "foreign") if key[1] else old_user if old_codes else (old_user, key[0], "notices"), None)
                        if not key[1]:
                            notifications._states.pop((old_user, key[0]), None)
                for state_key in list(_status):
                    if _status[state_key].get("reason") == "scanner_reserved" and state_key not in reserved:
                        _status.pop(state_key)
                _status.update(reserved)
                for key, signature in desired.items():
                    if key not in jobs:
                        user, codes, env, notices, aids = signature
                        options = {"foreign": True} if key[1] else {
                            "notice_channels": notices,
                            "changed": lambda aid, targets=aids: invalidate(aid, targets),
                        }
                        jobs[key] = (signature, asyncio.create_task(stream(user, key[0], list(codes), env, **options)))
            except (aiosqlite.Error, BrokerError, ValueError) as exc:
                logger.warning("NH 연결 목록 재확인 예정: %s", type(exc).__name__)
            try:
                await asyncio.wait_for(wake.wait(), timeout=1)
            except TimeoutError:
                pass
    finally:
        for _, task in jobs.values():
            task.cancel()
        for task in sync_jobs.values():
            task.cancel()
        await asyncio.gather(*(task for _, task in jobs.values()), *sync_jobs.values(), return_exceptions=True)
        _status.clear()
        _quotes.clear()
        _coverage.clear()
        _send_locks.clear()
        notifications._states.clear()
