// NH 주식선물 롤오버 창: 포지션 선택 → 호가 비교 → 확인 → 한 번만 전송, 부족분·대기 주문 조치.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { JSDOM } from 'jsdom';

const source = readFileSync(new URL('../../static/index.html', import.meta.url), 'utf8');
const html = source.match(/<dialog id="pfRolloverDialog"[\s\S]*?<\/dialog>/)[0];
const utilsScript = readFileSync(new URL('../../static/js/utils.js', import.meta.url), 'utf8');
const rolloverScript = readFileSync(new URL('../../static/js/portfolio-rollover.js', import.meta.url), 'utf8');
const BASE = '/api/portfolio/accounts/acc-1/namuh/rollover';

const plan = (rollovers = []) => ({
  account_id: 'acc-1', account_mask: '•••••••8901', environment: 'live', as_of: '2026-12-08T10:00:00+09:00', session_error: null,
  positions: [
    { code: 'KAC96C000', name: '한화 F 202612', side: 'short', quantity: 50, liquidatable: 50, supported: true, expiry_date: '2026-12-10',
      multiplier: 10, targets: [{ code: 'KAC971000', name: '한화 F 202701', month: '202701', spread_code: 'KDC96C71S', held_quantity: -100 },
        { code: 'KAC972000', name: '한화 F 202702', month: '202702', spread_code: null, held_quantity: 0 }] },
    { code: 'K1016C000', name: '코스피200 F 202612', side: 'long', quantity: 1, liquidatable: 1, supported: false,
      reason: '주식선물이 아닌 계약은 롤오버 대상이 아닙니다.', targets: [] },
  ],
  rollovers,
});
const book = (code, name, price, bid, ask) => ({ code, name, price, bid, ask, bid_size: 10, ask_size: 20, upper: price * 1.3, lower: price * 0.7, continuous: true });
const quotes = {
  near: book('KAC96C000', '한화 F 202612', 92200, 92000, 92300), far: book('KAC971000', '한화 F 202701', 91900, 92100, 92400),
  spread: book('KDC96C71S', '한화 SP 2612-2701', 300, -2800, 300), spread_code: 'KDC96C71S', multiplier: 10,
  suggestions: { legs: { close_price: 92300, open_price: 92100, spread: -200, depth: 10 }, spread: { price: -2800, depth: 10 }, implied_spread: 100, better: 'legs' },
};
const result = { rollover_id: 7, status: 'done', status_label: '완료', requested_qty: 50, rolled_qty: 50, deficit_qty: 0, working_qty: 0, orders: [] };

function setup(handler) {
  const dom = new JSDOM(`<body>${html}</body>`, { url: 'https://example.test/portfolio', runScripts: 'outside-only' });
  const w = dom.window;
  w.eval(utilsScript);
  const calls = [];
  w.apiFetchJson = async (path, options = {}) => {
    calls.push({ path, options });
    const custom = handler?.(path, options, calls);
    if (custom !== undefined) return typeof custom === 'function' ? custom() : custom;
    if (path === BASE && !options.method) return plan();
    if (path.startsWith(`${BASE}/quotes?`)) return quotes;
    if (path.endsWith('/namuh/sync')) return {};
    return result;
  };
  w.loadPortfolio = async () => {};
  const dialog = w.document.getElementById('pfRolloverDialog');
  dialog.showModal = () => { dialog.open = true; };
  dialog.close = () => { dialog.open = false; };
  w.eval(rolloverScript);
  const el = id => w.document.getElementById(`pfRollover${id}`);
  const posts = () => calls.filter(call => call.options.method === 'POST' && call.path.startsWith(BASE));
  return { dom, w, calls, el, posts };
}

const flush = w => new Promise(resolve => w.setTimeout(resolve, 0));

test('포지션을 고르면 호가를 비교해 유리한 방식과 가격을 채우고, 확인 후 한 번만 전송한다', async () => {
  const s = setup();
  try {
    await s.w.pfOpenRollover({ account_id: 'acc-1', name: 'NH 선물' });
    assert.match(s.el('Account').textContent, /실계좌/);
    assert.equal(s.el('Positions').querySelectorAll('[data-roll-code]').length, 1);
    assert.match(s.el('Positions').textContent, /D-2/);
    assert.match(s.el('Positions').textContent, /주식선물이 아닌 계약/);
    await s.w.pfSelectRolloverPosition('KAC96C000');
    const quoteCall = s.calls.find(call => call.path.includes('/quotes?'));
    assert.match(quoteCall.path, /near=KAC96C000&far=KAC971000&side=short/);
    assert.equal(s.el('Quantity').value, '50');
    assert.equal(s.w.document.querySelector('input[name="pfRolloverMode"]:checked').value, 'legs');
    assert.equal(s.el('ClosePrice').value, '92300');
    assert.equal(s.el('OpenPrice').value, '92100');
    assert.match(s.el('Quotes').textContent, /개별 주문이 유리/);
    assert.equal(s.el('Submit').hidden, true);

    s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
    assert.equal(s.el('Submit').hidden, false);
    assert.match(s.el('Confirm').textContent, /① 한화 F 202612 매수 50계약 @ 92,300 · IOC/);
    assert.match(s.el('Confirm').textContent, /-200 × 거래승수 10 × 50계약 = -100,000원/);
    // 확인 뒤 값을 바꾸면 다시 확인해야 한다.
    s.el('Quantity').value = '40';
    s.el('Fields').dispatchEvent(new s.w.Event('input', { bubbles: true }));
    assert.equal(s.el('Submit').hidden, true);
    s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
    s.el('Submit').click();
    s.el('Submit').click();
    for (let i = 0; i < 5; i++) await flush(s.w);
    const posts = s.posts();
    assert.equal(posts.length, 1);
    assert.deepEqual(JSON.parse(posts[0].options.body), { mode: 'legs', near_code: 'KAC96C000', far_code: 'KAC971000', side: 'short',
      quantity: 40, environment: 'live', condition: 'ioc', close_price: 92300, open_price: 92100 });
    assert.match(s.el('Status').textContent, /완료 · 롤오버 50\/50계약/);
    assert.equal(s.el('Form').hidden, true);
    assert.ok(s.calls.some(call => call.path === '/api/portfolio/accounts/acc-1/namuh/sync'));
  } finally { s.dom.window.close(); }
});

test('스프레드 방식은 스프레드 가격과 주문 조건을 보내고, 수량 초과는 막는다', async () => {
  const s = setup();
  try {
    await s.w.pfOpenRollover({ account_id: 'acc-1', name: 'NH 선물' });
    await s.w.pfSelectRolloverPosition('KAC96C000');
    const spread = s.w.document.querySelector('input[name="pfRolloverMode"][value="spread"]');
    spread.checked = true;
    s.el('Modes').dispatchEvent(new s.w.Event('change', { bubbles: true }));
    assert.equal(s.el('SpreadPrice').closest('label').hidden, false);
    assert.equal(s.el('ClosePrice').closest('label').hidden, true);
    assert.equal(s.el('SpreadPrice').value, '-2800');
    s.el('SpreadPrice').value = '100';
    s.el('Condition').value = 'day';
    s.el('Quantity').value = '51';
    s.w.pfReviewRollover();
    assert.match(s.el('Status').textContent, /1~50계약/);
    assert.equal(s.el('Submit').hidden, true);
    s.el('Quantity').value = '50';
    s.w.pfReviewRollover();
    assert.match(s.el('Confirm').textContent, /스프레드 KDC96C71S 매도 50계약 @ \+100 · 일반/);
    await s.w.pfSubmitRollover();
    assert.deepEqual(JSON.parse(s.posts()[0].options.body), { mode: 'spread', near_code: 'KAC96C000', far_code: 'KAC971000', side: 'short',
      quantity: 50, environment: 'live', condition: 'day', spread_price: 100 });
  } finally { s.dom.window.close(); }
});

test('전송 실패는 다시 보내지 않고 기록 확인을 안내한다', async () => {
  const s = setup((path, options) => {
    if (path === BASE && options.method === 'POST') return () => { throw new Error('요청 시간이 초과되었습니다.'); };
    return undefined;
  });
  try {
    await s.w.pfOpenRollover({ account_id: 'acc-1', name: 'NH 선물' });
    await s.w.pfSelectRolloverPosition('KAC96C000');
    s.w.pfReviewRollover();
    await s.w.pfSubmitRollover();
    await s.w.pfSubmitRollover();
    assert.equal(s.posts().length, 1);
    assert.match(s.el('Status').textContent, /다시 보내기 전에 아래 기록과 NH 체결내역을 확인/);
  } finally { s.dom.window.close(); }
});

test('기록의 원월물 부족분·대기 주문은 확인을 거쳐 조치한다', async () => {
  const records = [
    { rollover_id: 3, status: 'imbalanced', status_label: '차월물 부족', mode: 'legs', underlying_name: '한화', near_month: '202612', far_month: '202701',
      requested_qty: 50, rolled_qty: 20, deficit_qty: 10, working_qty: 0, created_at: '2026-12-08T01:00:00+00:00', environment: 'live',
      orders: [{ leg: 'close', contract: 'KAC96C000', side: 'buy', quantity: 50, price: 92300, condition: 'ioc', filled_qty: 30, fill_price: 92300, state: 'final' },
        { leg: 'open', contract: 'KAC971000', side: 'sell', quantity: 30, price: 92100, condition: 'ioc', filled_qty: 20, fill_price: 92100, state: 'final' }] },
    { rollover_id: 4, status: 'working', status_label: '체결 대기', mode: 'spread', underlying_name: '두산', near_month: '202612', far_month: '202701',
      requested_qty: 10, rolled_qty: 4, deficit_qty: 0, working_qty: 6, created_at: '2026-12-08T01:05:00+00:00', environment: 'live',
      orders: [{ leg: 'spread', contract: 'KDGT6C71S', side: 'sell', quantity: 10, price: 2000, condition: 'day', filled_qty: 4, fill_price: 2000, state: 'pending' }] },
  ];
  const s = setup(path => (path === BASE ? plan(records) : undefined));
  try {
    const asked = [];
    s.w.confirm = message => { asked.push(message); return true; };
    await s.w.pfOpenRollover({ account_id: 'acc-1', name: 'NH 선물' });
    assert.match(s.el('History').textContent, /원월물 부족 10계약/);
    assert.match(s.el('History').textContent, /체결 20@92,100/);
    const imbalanced = s.el('History').querySelector('[data-rollover-id="3"]');
    imbalanced.querySelector('[data-roll-action="fill"]').click();
    await flush(s.w);
    assert.match(s.el('Status').textContent, /원월물 가격을 입력/);
    imbalanced.querySelector('[data-roll-open-price]').value = '92000';
    await s.w.pfRolloverRecordAction(imbalanced.querySelector('[data-roll-action="fill"]'));
    const fill = s.posts().find(call => call.path === `${BASE}/3/continue`);
    assert.deepEqual(JSON.parse(fill.options.body), { open_price: 92000 });
    assert.match(asked[0], /실계좌에 원월물 부족분을 92,000에 IOC/);
    const working = s.el('History').querySelector('[data-rollover-id="4"]');
    await s.w.pfRolloverRecordAction(working.querySelector('[data-roll-action="cancel"]'));
    assert.ok(s.posts().some(call => call.path === `${BASE}/4/cancel`));
    await s.w.pfRolloverRecordAction(s.el('History').querySelector('[data-rollover-id="4"] [data-roll-action="check"]'));
    assert.deepEqual(JSON.parse(s.posts().find(call => call.path === `${BASE}/4/continue`).options.body), {});
  } finally { s.dom.window.close(); }
});
