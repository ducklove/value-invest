// jsdom behavior tests for the quote snapshot merge logic in static/js/utils.js:
// quoteSourceRank / shouldAcceptQuoteSnapshot / mergeQuoteSnapshot /
// mergeQuoteSupplementalFields / quoteIsUsable. The Python structure test only
// asserts these names exist as strings — here we execute the real source and
// pin down the merge semantics (source rank ordering, _stale handling,
// price-null rejection, previous-close preservation, identical-tick no-op).
// Run with `npm test` (node --test).

import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { JSDOM } from "jsdom";

const __dirname = dirname(fileURLToPath(import.meta.url));
const UTILS_SRC = readFileSync(
  join(__dirname, "..", "..", "static", "js", "utils.js"),
  "utf8",
);

// Load utils.js as a real <script> so its top-level function declarations
// attach to the window, exactly like the browser.
function loadUtils() {
  const dom = new JSDOM("<!doctype html><html><body></body></html>", {
    runScripts: "dangerously",
    url: "https://app.example.com/",
  });
  const { window } = dom;
  const script = window.document.createElement("script");
  script.textContent = UTILS_SRC;
  window.document.body.appendChild(script);
  return window;
}

// The functions are pure — one shared window for the whole file.
const w = loadUtils();

test('기준가 보완과 새 거래일 전환을 현재가가 같아도 화면에 반영한다', () => {
  const q={price:100,previous_close:99,change:1,change_pct:1.01,source:'toss_ws',reference_session:'2026-10-22',reference_date:'2026-10-21'};
  assert.equal(w.quoteSnapshotDisplayChanged(q,{...q,reference_date:'2026-10-22',reference_session:'2026-10-23'}),true);
  const pending=w.mergeQuoteSnapshot(q,{price:100,source:'toss_ws',reference_session:'2026-10-23',reference_date:null,
    previous_close:null,change:null,change_pct:null});
  assert.equal(pending.previous_close,null);
  assert.equal(pending.change_pct,undefined);
  assert.equal(pending.reference_date,null);
});

test('해외 실시간 시세의 기준가가 대기 중이면 거부된 조회 응답에서 가져오지 않는다', () => {
  const pending = {
    price: 398005.315, original_price: 299.59, original_currency: 'USD',
    source: 'toss_ws', date: '2026-12-02', reference_session: '2026-12-01', reference_date: null,
    previous_close: null, change: null, change_pct: null,
  };
  const prior = {
    price: 391800, previous_close: 365284, change: 26516, change_pct: 7.26,
    source: 'stock_service', date: '2026-12-01', reference_session: '2026-11-30',
  };
  assert.deepEqual({...w.mergeQuoteSnapshot(pending, prior)}, pending);
  const hydrated = {...pending, previous_close: 392120.06, change: 5885.255,
    change_pct: 1.50088, reference_date: '2026-11-30'};
  assert.equal(w.mergeQuoteSnapshot(pending, hydrated).change_pct, 1.50088);

  const fresh = {price: 398100, source: 'stock_service', date: '2026-12-03'};
  assert.deepEqual({...w.mergeQuoteSnapshot(hydrated, fresh)}, fresh);
});

test('금현물 NH 체결가를 우선 반영하고 수신이 끊기면 기존 조회 시세로 갱신한다', () => {
  const now = Date.now();
  const date = new Date(now).toISOString().slice(0, 10);
  const fallback = {code:'KRX_GOLD',price:198000,source:'stock_service',date,fetched_at:new Date(now).toISOString()};
  const live = {code:'KRX_GOLD',price:199480,source:'namuh_ws',date,ts:now/1000,
    as_of:new Date(now).toISOString(),previous_close:197810};
  const current = w.mergeQuoteSnapshot(fallback, live);
  assert.equal(current.price,199480);
  assert.equal(w.mergeQuoteSnapshot(current, fallback).price,199480);
  const expired = {...current,ts:(now-91000)/1000,as_of:new Date(now-91000).toISOString()};
  const recovered = w.mergeQuoteSnapshot(expired, fallback);
  assert.equal(recovered.price,198000);
  assert.equal(recovered.source,'stock_service');
});

// Merge results are created inside the jsdom realm, whose Object.prototype is
// not ours — deepEqual (strict) compares prototypes, so re-spread the flat
// snapshot objects into this realm before comparing.
const plain = (o) => ({ ...o });

test("실제 체결 시각이 오래된 다른 거래소 시세로 가격을 되돌리지 않는다", () => {
  const latest = { price: 102, source: 'naver', as_of: '2026-09-14T19:59:00+09:00' };
  const oldWs = { price: 100, source: 'ws', as_of: '2026-09-14T17:00:00+09:00', ts: Date.now() };
  assert.equal(w.shouldAcceptQuoteSnapshot(latest, oldWs), false);
  assert.equal(w.shouldAcceptQuoteSnapshot(oldWs, latest), true);
});

test('NH 체결을 KIS보다 우선하고 90초 만료·지연 시세는 보조 경로로 넘긴다', () => {
  const now = Date.now();
  const nh = {price:100, source:'namuh_ws', as_of:new Date(now-2000).toISOString(), ts:now/1000};
  const kis = {price:101, source:'kis_ws', as_of:new Date(now).toISOString(), ts:now/1000};
  assert.equal(w.quoteSourceRank(nh), 5);
  assert.equal(w.shouldAcceptQuoteSnapshot(nh, kis), false);
  assert.equal(w.shouldAcceptQuoteSnapshot(kis, nh), true);
  assert.equal(w.shouldAcceptQuoteSnapshot({...nh,as_of:new Date(now-91_000).toISOString()}, kis), true);
  assert.equal(w.shouldAcceptQuoteSnapshot({...nh,_stale:true}, kis), true);
  const old = {...nh, as_of:new Date(now-91_000).toISOString(),original_price:1,original_currency:'USD',fx_rate:100};
  const fallback = w.mergeQuoteSnapshot(old, {price:102,source:'rest',fetched_at:new Date(now).toISOString()});
  assert.equal(fallback.price,102);
  assert.equal(fallback.original_price,undefined);
  assert.equal(fallback.as_of,undefined);
  assert.equal(fallback.ts,undefined);
});

test("quoteSourceRank — ws > rest/quote > unknown > history > stale/null", () => {
  assert.equal(w.quoteSourceRank({ source: "ws" }), 4);
  assert.equal(w.quoteSourceRank({ source: "kis-ws" }), 4);
  assert.equal(w.quoteSourceRank({ source: "rest" }), 3);
  assert.equal(w.quoteSourceRank({ source: "naver-quote" }), 3);
  assert.equal(w.quoteSourceRank({ source: "something-else" }), 2);
  assert.equal(w.quoteSourceRank({}), 2); // no source field at all
  assert.equal(w.quoteSourceRank({ source: "history" }), 1);
  assert.equal(w.quoteSourceRank({ source: "ws", _stale: true }), 0); // stale beats any source
  assert.equal(w.quoteSourceRank(null), 0);
});

test("quoteIsUsable — null/priceless/stale are unusable, price 0 is usable", () => {
  assert.equal(w.quoteIsUsable(null), false);
  assert.equal(w.quoteIsUsable({}), false);
  assert.equal(w.quoteIsUsable({ price: null }), false);
  assert.equal(w.quoteIsUsable({ price: undefined }), false);
  assert.equal(w.quoteIsUsable({ price: 100, _stale: true }), false);
  assert.equal(w.quoteIsUsable({ price: 100 }), true);
  // 0 is a real price value (e.g. suspended issue) — currently accepted.
  assert.equal(w.quoteIsUsable({ price: 0 }), true);
});

test("shouldAcceptQuoteSnapshot — incoming without a price is always rejected", () => {
  const current = { price: 100, source: "history" };
  assert.equal(w.shouldAcceptQuoteSnapshot(current, null), false);
  assert.equal(w.shouldAcceptQuoteSnapshot(current, {}), false);
  assert.equal(w.shouldAcceptQuoteSnapshot(current, { price: null, source: "ws" }), false);
  assert.equal(w.shouldAcceptQuoteSnapshot(current, { price: undefined, source: "ws" }), false);
  // price 0 passes the null/undefined check — documented current behavior.
  assert.equal(w.shouldAcceptQuoteSnapshot(null, { price: 0, source: "ws" }), true);
});

test("shouldAcceptQuoteSnapshot — _stale incoming loses to a usable current, but seeds an empty slot", () => {
  const usable = { price: 100, source: "rest" };
  assert.equal(w.shouldAcceptQuoteSnapshot(usable, { price: 99, _stale: true }), false);
  // No current at all → a stale-but-priced snapshot is better than nothing
  // (both rank 0, time tiebreak passes).
  assert.equal(w.shouldAcceptQuoteSnapshot(null, { price: 99, _stale: true }), true);
  // QUIRK: a priceless current *object* still gets the default source rank 2
  // (quoteSourceRank ignores price), so it beats the stale incoming (rank 0)
  // and the slot keeps showing nothing — documented current behavior.
  assert.equal(
    w.shouldAcceptQuoteSnapshot({ price: null }, { price: 99, _stale: true }),
    false,
  );
});

test("shouldAcceptQuoteSnapshot — snapshot date dominates source rank (YYYYMMDD parsing)", () => {
  // Newer date wins even from a weaker source...
  assert.equal(
    w.shouldAcceptQuoteSnapshot(
      { price: 100, date: "20260609", source: "ws" },
      { price: 101, date: "20260610", source: "history" },
    ),
    true,
  );
  // ...and an older date is rejected even from a stronger source.
  assert.equal(
    w.shouldAcceptQuoteSnapshot(
      { price: 100, date: "20260610", source: "history" },
      { price: 101, date: "20260609", source: "ws" },
    ),
    false,
  );
});

test("shouldAcceptQuoteSnapshot — same date: rank downgrade rejected, upgrade accepted", () => {
  const d = "20260610";
  assert.equal(
    w.shouldAcceptQuoteSnapshot(
      { price: 100, date: d, source: "ws" },
      { price: 101, date: d, source: "history" },
    ),
    false,
  );
  assert.equal(
    w.shouldAcceptQuoteSnapshot(
      { price: 100, date: d, source: "history" },
      { price: 101, date: d, source: "ws" },
    ),
    true,
  );
});

test("shouldAcceptQuoteSnapshot — rank protection expires after QUOTE_RANK_PROTECT_MS", () => {
  const d = "20260611";
  const nowSec = Date.now() / 1000;
  const restIncoming = { price: 101, date: d, source: "rest", ts: nowSec };

  // 보호 시간 안의 ws 시세는 낮은 랭크 갱신을 거부 (레이스 방지).
  assert.equal(
    w.shouldAcceptQuoteSnapshot({ price: 100, date: d, source: "ws", ts: nowSec - 5 }, restIncoming),
    false,
  );
  // 보호 시간이 지나면 시각 비교로 더 새로운 폴링 시세를 받아들인다 —
  // WS 틱이 끊긴 종목이 같은 날짜 안에서 동결되지 않는다.
  const agedWs = { price: 100, date: d, source: "ws", ts: nowSec - 60 };
  assert.equal(w.shouldAcceptQuoteSnapshot(agedWs, restIncoming), true);
  // 보호가 끝났어도 더 오래된 시세는 여전히 거부.
  assert.equal(
    w.shouldAcceptQuoteSnapshot(agedWs, { price: 99, date: d, source: "rest", ts: nowSec - 120 }),
    false,
  );
  // 시각 정보가 없는 현재 시세는 보수적으로 보호 유지.
  assert.equal(
    w.shouldAcceptQuoteSnapshot({ price: 100, date: d, source: "ws" }, restIncoming),
    false,
  );
});

test("shouldAcceptQuoteSnapshot — equal rank falls back to ts (sec vs ms normalized)", () => {
  // current ts in epoch seconds, incoming in epoch ms — 1s older → rejected.
  assert.equal(
    w.shouldAcceptQuoteSnapshot(
      { price: 100, source: "rest", ts: 1_749_500_000 },
      { price: 101, source: "rest", ts: 1_749_499_999_000 },
    ),
    false,
  );
  // 1s newer (still in seconds) → accepted.
  assert.equal(
    w.shouldAcceptQuoteSnapshot(
      { price: 100, source: "rest", ts: 1_749_500_000 },
      { price: 101, source: "rest", ts: 1_749_500_001 },
    ),
    true,
  );
  // Equal ts, or no ts at all → accepted (same-rank ticks flow through).
  assert.equal(
    w.shouldAcceptQuoteSnapshot(
      { price: 100, source: "rest", ts: 1_749_500_000 },
      { price: 101, source: "rest", ts: 1_749_500_000 },
    ),
    true,
  );
  assert.equal(
    w.shouldAcceptQuoteSnapshot({ price: 100, source: "rest" }, { price: 101, source: "rest" }),
    true,
  );
});

test("mergeQuoteSnapshot — accepted incoming overrides, keeps current-only fields, clears _stale", () => {
  const current = {
    price: 100, previous_close: 95, trade_value: 1_000_000,
    date: "20260610", source: "history", _stale: true, name: "삼성전자",
  };
  const incoming = { price: 102, date: "20260610", source: "ws", ts: 1_749_500_000 };
  const merged = w.mergeQuoteSnapshot(current, incoming);
  assert.deepEqual(plain(merged), {
    price: 102, previous_close: 95, trade_value: 1_000_000,
    date: "20260610", source: "ws", ts: 1_749_500_000, name: "삼성전자",
  });
  assert.ok(!("_stale" in merged), "fresh incoming must clear the _stale flag");
  // Inputs are not mutated.
  assert.equal(current.price, 100);
  assert.equal(current._stale, true);
});

test("mergeQuoteSnapshot — stale incoming over empty state keeps the _stale flag", () => {
  const merged = w.mergeQuoteSnapshot(null, { price: 99, _stale: true, source: "rest" });
  assert.deepEqual(plain(merged), { price: 99, _stale: true, source: "rest" });
  assert.equal(w.quoteIsUsable(merged), false); // still flagged for retry
});

test("mergeQuoteSnapshot — rejected incoming still donates previous_close and derives change", () => {
  // ws current without previous_close; weaker history snapshot is rejected for
  // price but must fill the supplemental fields (previous-close preservation).
  const current = { price: 110, date: "20260610", source: "ws" };
  const incoming = {
    price: 100, previous_close: 100, trade_value: 5_000_000,
    date: "20260610", source: "history",
  };
  assert.equal(w.shouldAcceptQuoteSnapshot(current, incoming), false);
  const merged = w.mergeQuoteSnapshot(current, incoming);
  assert.deepEqual(plain(merged), {
    price: 110, date: "20260610", source: "ws",
    previous_close: 100, trade_value: 5_000_000,
    change: 10, change_pct: 10, // recomputed from current price vs donated close
  });
});

test("mergeQuoteSupplementalFields — copies incoming change fields only when close is unusable", () => {
  // previous_close stays missing → cannot derive, so incoming change/_pct are copied.
  const merged = w.mergeQuoteSupplementalFields(
    { price: 110, source: "ws" },
    { price: 100, change: -2, change_pct: -1.8, source: "history" },
  );
  assert.deepEqual(plain(merged), { price: 110, source: "ws", change: -2, change_pct: -1.8 });
  // Existing change values are never overwritten.
  const keep = w.mergeQuoteSupplementalFields(
    { price: 110, change: 5, change_pct: 4.76, source: "ws" },
    { price: 100, change: -2, change_pct: -1.8, source: "history" },
  );
  assert.equal(keep.change, 5);
  assert.equal(keep.change_pct, 4.76);
});

test("mergeQuoteSnapshot — rejected _stale incoming changes nothing", () => {
  const current = { price: 100, previous_close: 95, source: "rest" };
  const merged = w.mergeQuoteSnapshot(current, {
    price: 90, previous_close: 80, trade_value: 7, _stale: true, source: "rest",
  });
  assert.deepEqual(plain(merged), plain(current)); // stale snapshots may not even donate fields
});

test("mergeQuoteSnapshot — identical tick is a no-op (no display regression)", () => {
  const q = {
    price: 100, previous_close: 99, change: 1, change_pct: 1.01,
    date: "20260610", source: "ws", ts: 1_749_550_000,
  };
  const merged = w.mergeQuoteSnapshot(q, { ...q });
  assert.deepEqual(plain(merged), q);
  assert.equal(w.quoteSnapshotDisplayChanged(q, merged), false);
});

test("mergeQuoteSnapshot — native price changes are visible and tied to the accepted quote", () => {
  const initial = { price: 100, original_price: 10, original_currency: 'USD' };
  const updated = w.mergeQuoteSnapshot(initial, { ...initial, original_price: 10.01 });
  assert.equal(w.quoteSnapshotDisplayChanged(initial, updated), true);
  const withoutNative = w.mergeQuoteSnapshot(updated, { price: 101 });
  assert.deepEqual(plain(withoutNative), { price: 101 });
});

test("QUIRK: accepted incoming with an explicitly-undefined field clobbers the current value", () => {
  // mergeQuoteSnapshot uses a plain spread for the accepted path, so a fresher
  // tick that *carries* previous_close: undefined (the sidebar handler in
  // app-main.js always materializes the key from the raw tick) erases the
  // previous_close the current snapshot already had. Documents current
  // behavior — fix would require quoteValuePresent-style filtering.
  const current = { price: 100, previous_close: 95, source: "ws", ts: 1_749_500_000 };
  const carriesUndefined = {
    price: 101, previous_close: undefined, source: "ws", ts: 1_749_500_001,
  };
  const clobbered = w.mergeQuoteSnapshot(current, carriesUndefined);
  assert.equal(clobbered.previous_close, undefined);
  assert.ok("previous_close" in clobbered);
  // Whereas a tick that simply lacks the key preserves it.
  const lacksKey = { price: 101, source: "ws", ts: 1_749_500_001 };
  assert.equal(w.mergeQuoteSnapshot(current, lacksKey).previous_close, 95);
});

test("mergeQuoteSnapshot — a tick without turnover keeps the same day's value and drops yesterday's", () => {
  const current = { price: 100, trade_value: 5_000, date: "2026-12-23", source: "toss_ws", ts: 1_798_000_000 };
  const tick = { price: 101, date: "2026-12-23", source: "toss_ws", ts: 1_798_000_001 };
  assert.equal(w.mergeQuoteSnapshot(current, tick).trade_value, 5_000);
  assert.equal(w.mergeQuoteSnapshot(current, { ...tick, trade_value: null }).trade_value, 5_000);
  assert.equal(w.mergeQuoteSnapshot(current, { ...tick, trade_value: 6_000 }).trade_value, 6_000);
  assert.equal(w.mergeQuoteSnapshot(current, { ...tick, date: "2026-12-24" }).trade_value, undefined);
});
