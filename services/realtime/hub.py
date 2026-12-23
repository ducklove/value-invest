"""Single-process market-data owner: demand, allocation, cache and browser delivery.

NH/KIS account workers own user credentials and private price/notice sockets.
Only Toss connections and prices are shared across users.
"""

from __future__ import annotations

import asyncio
import fcntl
import logging
import math
import os
import time
from dataclasses import dataclass, field
from pathlib import Path

import aiosqlite
import httpx

from domain.portfolio_codes import is_korean_stock
from repositories.db import get_db
from services.market.quote_policy import trade_timestamp
from services.market.sources import kis_keys as kis_key_manager
from services.portfolio.quotes import should_accept_quote_snapshot
from services.realtime.allocation import PRIORITIES, allocate, fair_codes, sanitize
from services.realtime.fx import CODES as FX_CODES
from services.realtime.fx import FxStream
from services.realtime.indices import IndexStream
from services.realtime.kis import KisSource
from services.realtime.references import DailyReferences
from services.realtime.toss import Token, TossSource

logger = logging.getLogger(__name__)
FRESH_SECONDS = 90
TRADE_VALUE_SECONDS = 15


@dataclass(eq=False)
class Client:
    user: str | None
    requested: dict = field(default_factory=dict)
    wanted: set[str] = field(default_factory=set)
    pending: dict = field(default_factory=dict)
    wake: asyncio.Event = field(default_factory=asyncio.Event)
    plan: dict = field(default_factory=dict)
    book: tuple[str, str, str] | None = None  # (NH credential id, stock code, venue) while an order window is open

    def put(self, message):
        # Prices and order books coalesce per symbol. Fills never coalesce: each one is a separate event.
        # A slow browser never blocks the upstream socket.
        kind = message.get("type")
        key = ((kind, message["code"]) if kind in {"quote", "orderbook"} else
               ("fill", message["id"]) if kind == "fill" else kind)
        if key == "market_indicators" and key in self.pending:
            message = {**message, "data": {**self.pending[key]["data"], **message["data"]}}
        self.pending[key] = message
        if len(self.pending) > 1004:
            self.pending.pop(next(iter(self.pending)))
        self.wake.set()

    async def next(self):
        while not self.pending:
            self.wake.clear()
            await self.wake.wait()
        key = next(iter(self.pending))
        return self.pending.pop(key)


class QuoteHub:
    def __init__(self):
        self.sources = []
        self.clients: set[Client] = set()
        self.holdings = {}
        self.assignments = {}
        self.account_assignments = {}
        self.cache = {}
        self.running = False
        self.reason = "starting"
        self._lock_file = None
        self._wake = asyncio.Event()
        self._logged_states = {}
        self._next_kis_id = 0
        self.indices = None
        self.fx = None
        self.references = None

    def attach(self, user):
        client = Client(user)
        self.clients.add(client)
        if data := self.index_quotes(("KOSPI", "KOSDAQ", *FX_CODES)):
            client.put({"type": "market_indicators", "data": data})
        return client

    def publish_indices(self, data):
        for client in self.clients:
            client.put({"type": "market_indicators", "data": data})

    def index_quotes(self, codes):
        return {**(self.indices.quotes(codes) if self.indices else {}), **(self.fx.quotes(codes) if self.fx else {})}

    def detach(self, client):
        self.clients.discard(client)
        self._wake.set()

    def subscribe(self, client, requested):
        client.requested = sanitize(requested)
        wanted = {code for codes in client.requested.values() for code in codes}
        client.wanted = wanted
        for key in list(client.pending):
            if isinstance(key, tuple) and key[0] == "quote" and key[1] not in wanted:
                client.pending.pop(key)
        self._wake.set()
        for code in wanted:
            quote = self.quote(client.user, code)
            if quote:
                client.put(quote)

    def notify(self, user, message):
        """Deliver a private account event (fill, order book) to every browser of that user only."""
        if not user:
            return
        for client in self.clients:
            if client.user != user:
                continue
            if message.get("type") == "orderbook" and (not client.book or client.book[1:] != (message.get("code"), message.get("venue", "KRX"))):
                continue
            client.put(message)

    def watch_book(self, client, cid, code, venue="KRX"):
        """One order book per browser and venue (SOR·KRX·NXT). The NH socket of that key subscribes while any browser watches."""
        previous = client.book
        client.book = (cid, code, venue or "KRX") if cid and code else None
        if previous and previous != client.book:
            client.pending.pop(("orderbook", previous[1]), None)

    def book_codes(self, cid):
        """{(code, venue)} watched through this NH key."""
        return {client.book[1:] for client in self.clients if client.book and client.book[0] == cid}

    def quote(self, user, code):
        candidates = [self.cache.get((None, code)), self.cache.get((user, code))]
        current = None
        for tick in candidates:
            at = trade_timestamp((tick or {}).get("as_of"))
            if tick and at is not None and 0 <= time.time() - at < FRESH_SECONDS:
                if should_accept_quote_snapshot(current, tick):
                    current = tick
        if not current:
            return None
        from services import stock_quotes
        return stock_quotes.fill_trade_value(code, dict(current))

    def publish(self, quote, user=None):
        if user is None and quote.get("source") != "toss_ws":
            return  # Personal providers can never enter the public cache, even if a caller omits its owner.
        code = quote.get("code")
        at = trade_timestamp(quote.get("as_of"))
        try:
            price = float(quote.get("price"))
        except (ValueError, TypeError):
            return
        if not code or not math.isfinite(price) or price <= 0 or at is None or not 0 <= time.time() - at < FRESH_SECONDS:
            return
        # Preserve the REST base-price metadata absent from Toss's trade protocol.
        from services import stock_quotes
        current = stock_quotes.get_stock_cached(code)
        tick = {"type": "quote", **quote}
        if user is None and self.references is not None:
            tick = self.references.enrich(tick)
        elif tick.get("previous_close") is None and current and current.previous_close:
            tick["previous_close"] = current.previous_close
            tick["change"] = price - current.previous_close
            tick["change_pct"] = tick["change"] / current.previous_close * 100
        key = (user, code)
        if not should_accept_quote_snapshot(self.cache.get(key), tick):
            return
        self.cache[key] = tick
        if user is None:
            stock_quotes.remember_quote(code, tick)
        for client in self.clients:
            if user is not None and client.user != user:
                continue
            if code in client.wanted:
                accepted = self.quote(client.user, code)
                if accepted:
                    client.put(accepted)

    def _reference_ready(self, code):
        # Hydrate the latest tick, not the price that initiated the slow lookup.
        # Its source/trade time stay intact, and quiet symbols update immediately.
        if tick := self.cache.get((None, code)):
            self.publish(tick)

    async def refresh_trade_values(self):
        """Toss trades carry no cumulative turnover, so poll it for the domestic symbols on screen."""
        from services import stock_quotes
        wanted = {code for client in self.clients for code in client.wanted if is_korean_stock(code)}
        codes = sorted(code for code in wanted
                       if (tick := self.quote(None, code)) and tick.get("source") == "toss_ws")
        if not codes:
            return
        await stock_quotes.get_bulk_quote_snapshots(codes)
        for client in self.clients:
            for code in client.wanted.intersection(codes):
                if quote := self.quote(client.user, code):
                    client.put(quote)

    async def _run_trade_values(self, stop):
        while not stop.is_set():
            try:
                await self.refresh_trade_values()
            except (httpx.HTTPError, OSError, ValueError, TypeError) as exc:
                logger.warning("Trade value refresh deferred: error=%s", type(exc).__name__)
            await asyncio.sleep(TRADE_VALUE_SECONDS)

    def _demands(self):
        demands = {user: {group: list(codes) for group, codes in requested.items()}
                   for user, requested in self.holdings.items()}
        for client in self.clients:
            target = demands.setdefault(client.user, {})
            for group, codes in client.requested.items():
                target[group] = list(dict.fromkeys(target.get(group, []) + codes))
        # One symbol may occur in multiple groups/tabs; its highest priority wins.
        return {user: sanitize(requested) for user, requested in demands.items()}

    @staticmethod
    def _nh_coverage(user):
        if user is None:
            return set()
        from services.brokers import realtime
        return realtime.approved_codes(user)

    def _sources_for(self, user):
        return [source for source in self.sources if getattr(source, "user", None) in (None, user)]

    def _approved_for(self, user):
        return self._nh_coverage(user) | {code for source in self._sources_for(user) for code in source.approved}

    async def reconcile(self):
        demands = self._demands()
        shared = {}
        account_assignments = {}
        for user, requested in demands.items():
            covered = self._nh_coverage(user)
            private = [source for source in self.sources if user is not None and getattr(source, "user", None) == user]
            remaining = {group: [code for code in codes if code not in covered] for group, codes in requested.items()}
            account_assignments[user] = allocate(fair_codes({user: remaining}), private, self.account_assignments.get(user, {}))
            shared[user] = {group: [code for code in codes if code not in account_assignments[user]]
                            for group, codes in remaining.items()}
        self.account_assignments = account_assignments
        public = [source for source in self.sources if getattr(source, "user", None) is None]
        self.assignments = allocate(fair_codes(shared), public, self.assignments)
        for source in list(self.sources):
            assignments = self.account_assignments.get(source.user, {}) if getattr(source, "user", None) is not None else self.assignments
            codes = [code for code, owner in assignments.items() if owner == source.id]
            try:
                await source.set_codes(codes)
            except (OSError, TimeoutError, ValueError) as exc:
                logger.warning("Realtime subscription update deferred: source=%s error=%s", source.id, type(exc).__name__)
            snapshot = source.snapshot()
            signature = tuple(snapshot.get(key) for key in ("state", "requested", "subscribed", "rejected", "reason"))
            if self._logged_states.get(source.id) != signature:
                self._logged_states[source.id] = signature
                logger.info("Realtime source: id=%s state=%s requested=%s subscribed=%s rejected=%s reason=%s",
                            source.id, *signature)
        for client in self.clients:
            wanted = list(dict.fromkeys(code for group in PRIORITIES for code in client.requested.get(group, [])))
            live = self._approved_for(client.user)
            assigned = set(self.assignments) | set(self.account_assignments.get(client.user, {}))
            plan = {"type": "subscriptions", "ws": [code for code in wanted if code in live],
                    "rest": [code for code in wanted if code not in live],
                    "pending": [code for code in wanted if code in assigned and code not in live], "shared": True}
            if plan != client.plan:
                client.plan = plan
                client.put(plan)
            client.put(self.status(client))
        wanted = set(self.assignments) | {code for request in demands.values() for codes in request.values() for code in codes}
        now = time.time()
        for key, tick in list(self.cache.items()):
            at = trade_timestamp(tick.get("as_of"))
            if key[1] not in wanted or at is None or now - at >= FRESH_SECONDS:
                self.cache.pop(key)
            elif key[0] is None and self.references is not None:
                self.references.enrich(tick)  # Retry missing bases even without another trade.

    def status(self, client=None):
        visible = self.sources if client is None else self._sources_for(client.user)
        sources = [{**source.snapshot(), "scope": "account" if getattr(source, "user", None) is not None else "shared"}
                   for source in visible]
        from services.brokers import realtime
        demands = self._demands() if client is None else {client.user: client.requested}
        for index, user in enumerate(sorted(demands, key=lambda user: user or "")):
            if user is None:
                continue
            nh = realtime.status(user)
            for name in ("domestic", "foreign"):
                if name in nh:
                    sources.append({"id": f"namuh:{index}:{name}", "provider": "namuh", "scope": "account", **nh[name]})
        active = [row for row in sources if row.get("requested") or row.get("reserved")]
        connected = sum(row["state"] in {"connected", "subscribed", "live"} for row in active)
        wanted = list(dict.fromkeys(code for request in demands.values() for codes in request.values() for code in codes))
        approved = self._approved_for(client.user) if client else set().union(*(self._approved_for(user) for user in demands))
        if client:
            fresh = sum(self.quote(client.user, code) is not None for code in wanted)
        else:
            recent = {tick["code"] for tick in self.cache.values() if (at := trade_timestamp(tick.get("as_of")))
                      and 0 <= time.time() - at < FRESH_SECONDS}
            fresh = len(set(wanted) & recent)
        return {"type": "stream_status", "shared": True, "active": bool(client), "can_takeover": False,
                "stream_state": "connected" if approved else "connecting" if active and self.running else "offline",
                "slots_active": len(active), "slots_connected": connected, "slots_total": len(sources),
                "requested": len(wanted), "subscribed": len(set(wanted) & approved), "receiving": fresh,
                "fallback": len(set(wanted) - approved), "sources": sources,
                "disconnected_codes": [code for code in wanted if code not in approved],
                "reason": self.reason, "indices": self.indices.snapshot() if self.indices else None,
                "fx": self.fx.snapshot() if self.fx else None,
                "daily_references": self.references.snapshot() if self.references else None}

    async def _load_holdings(self):
        db = await get_db()
        rows = await (await db.execute("SELECT google_sub,stock_code,benchmark_code,pair_long_code FROM user_portfolio ORDER BY google_sub,stock_code")).fetchall()
        demands = {}
        for row in rows:
            request = demands.setdefault(row["google_sub"], {"portfolio": [], "benchmark": []})
            request["portfolio"].append(row["stock_code"])
            if row["pair_long_code"]:
                request["portfolio"].append(row["pair_long_code"])
            if row["benchmark_code"]:
                request["benchmark"].append(row["benchmark_code"])
        self.holdings = {user: sanitize(requested) for user, requested in demands.items()}

    async def run(self, stop):
        from repositories.db import DB_PATH
        lock_path = Path(DB_PATH).parent / "data" / "realtime-owner.lock"
        lock_path.parent.mkdir(exist_ok=True)
        self._lock_file = lock_path.open("a")
        try:
            fcntl.flock(self._lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self.reason = "owner_conflict"
            self._lock_file.close()
            self._lock_file = None
            logger.error("Realtime connections already owned by another process")
            return
        # Server KIS environment keys are never offered as a public price pool.
        self.sources = []
        token = None
        if os.environ.get("TOSS_CLIENT_ID") and os.environ.get("TOSS_CLIENT_SECRET"):
            token = Token()
            self.sources += [TossSource(index, token, self.publish) for index in range(2)]
        self.running, self.reason = True, None
        self.references = DailyReferences(self._reference_ready)
        self.indices = IndexStream(token, self.publish_indices)
        index_task = asyncio.create_task(self.indices.run(stop, lambda: bool(self.clients)), name="realtime-indices")
        self.fx = FxStream(self.publish_indices)
        fx_task = asyncio.create_task(self.fx.run(stop, lambda: bool(self.clients)), name="realtime-fx")
        trade_value_task = asyncio.create_task(self._run_trade_values(stop), name="realtime-trade-values")
        last_holdings = 0.0
        try:
            while not stop.is_set():
                self._wake.clear()
                try:
                    if time.monotonic() - last_holdings >= 15:
                        await self._load_holdings()
                        last_holdings = time.monotonic()
                    await self.reconcile()
                except (aiosqlite.Error, OSError, ValueError) as exc:
                    logger.warning("Realtime reconciliation deferred: error=%s", type(exc).__name__)
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout=1)
                except TimeoutError:
                    pass
        finally:
            self.running = False
            references, self.references = self.references, None
            await references.close()
            index_task.cancel()
            fx_task.cancel()
            trade_value_task.cancel()
            await asyncio.gather(index_task, fx_task, trade_value_task, return_exceptions=True)
            self.indices = None
            self.fx = None
            await asyncio.gather(*(source.close() for source in self.sources), return_exceptions=True)
            self.sources.clear()
            self.assignments.clear()
            self.account_assignments.clear()
            self.cache.clear()
            self._lock_file.close()
            self._lock_file = None

    async def watch_kis_account(self, user, cid, credential, changed):
        if not self.running:
            return False
        from repositories.broker_secrets import BrokerError
        from services.brokers.kis import BASE
        if credential.get("google_sub") != user or credential.get("credential_id") != cid or credential.get("provider") != "kis":
            raise BrokerError("로그인 사용자와 한국투자증권 앱키가 일치하지 않습니다.")
        if credential.get("environment") != "live":
            return False
        if any(getattr(source, "credential_id", None) == cid for source in self.sources):
            raise BrokerError("한국투자증권 연결은 이미 관리 중입니다.")
        slot = kis_key_manager.KeySlot(self._next_kis_id, credential["app_key"], credential["app_secret"], BASE["live"])
        self._next_kis_id += 1
        source = KisSource(slot, self.publish, user=user, credential_id=cid)
        self.sources.append(source)
        self._wake.set()
        try:
            await source.watch_account(user, cid, credential.get("hts_id", ""), changed)
            return True
        finally:
            if source in self.sources:
                self.sources.remove(source)
            self._logged_states.pop(source.id, None)
            assignments = self.account_assignments.get(user, {})
            self.account_assignments[user] = {code: owner for code, owner in assignments.items() if owner != source.id}
            for key, tick in list(self.cache.items()):
                if key[0] == user and tick.get("source") == "kis_ws":
                    self.cache.pop(key)
            self._wake.set()
            await source.close()


_hub = QuoteHub()


def get_hub():
    return _hub
