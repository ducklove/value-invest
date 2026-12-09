// NH 국내주식 분할 주문 화면: 모드 전환, 옵션/한도가 재계산, 밴드, 확인→POST 계약, 현황/상태/액션/이력, 10초 폴링.
import test, { afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { JSDOM } from 'jsdom';

const source = readFileSync(new URL('../../static/index.html', import.meta.url), 'utf8');
const html = source.match(/<dialog id="pfOrderDialog"[\s\S]*?<\/dialog>/)[0] + source.match(/<dialog id="pfOrderKeysDialog"[\s\S]*?<\/dialog>/)[0];
const utilsScript = readFileSync(new URL('../../static/js/utils.js', import.meta.url), 'utf8');
const orderScript = readFileSync(new URL('../../static/js/portfolio-broker-order.js', import.meta.url), 'utf8');
const algoScript = readFileSync(new URL('../../static/js/portfolio-algo-order.js', import.meta.url), 'utf8');

const ACCOUNTS = [
  { account_id: 'acc-1', name: 'NH 주식', environment: 'live', account_mask: '•••••••8901' },
  { account_id: 'acc-2', name: 'NH 모의', environment: 'mock', account_mask: '•••••••0002' },
];

const TRADING_DAYS = [
  '20261209', '20261210', '20261211', '20261214', '20261215',
  '20261216', '20261217', '20261218', '20261221', '20261222',
];

function book(price = 174100, { code = '005935', name = '삼성전자우', etf = false } = {}) {
  return {
    code, name, price, previous_close: price - 500, upper: Math.round(price * 1.3), lower: Math.round(price * 0.7),
    asks: [[price + 100, 10]], bids: [[price, 20]], total_ask: 100, total_bid: 200,
    etf, book_time: '10:00:00', source: 'rest', tick: 100,
  };
}

function makeOptions({ side = 'buy', code = '005935', name = '삼성전자우', kinds, defaults, capacity, etf } = {}) {
  const defaultKinds = kinds || [
    {
      kind: 'fixed', label: '고정 가격', param_label: '가격(원)', default_param: 174100,
      reference: null, limit_price: 174100, band: null, available: true, error: null,
    },
    {
      kind: 'pref_spread', label: '우선주 괴리율',
      param_label: side === 'sell' ? '괴리율(%) 이하일 때 매도' : '괴리율(%) 이상일 때 매수',
      default_param: side === 'sell' ? 19.8 : 24.1,
      reference: { value: 225000, label: '삼성전자 현재가', live: true, pair_role: 'common' },
      limit_price: side === 'sell' ? 180500 : 170700,
      band: {
        metric: '괴리율', unit: '%', low: 17.2, p20: 19.8, p50: 21.9, p80: 24.1, high: 27.5,
        current: 22.6, current_pct: 61, days: 250,
      },
      available: true, error: null,
    },
    {
      kind: 'holding_nav', label: '지주사 지분가치', param_label: '지분가치 대비(%)', default_param: null,
      reference: null, limit_price: null, band: null, available: false, error: '지주사 쌍이 아닙니다',
    },
  ];
  return {
    code, name, side, price: 174100,
    ...(typeof etf === 'boolean' ? { etf } : {}),
    kinds: defaultKinds,
    defaults: { days: 5, speed: 'patient', max_participation_pct: 5, vwap_guard: true, dry_run: true, ...defaults },
    capacity: capacity ?? { quantity: 1200 },
    trading_days: TRADING_DAYS,
  };
}

function makeAlgo(overrides = {}) {
  return {
    algo_id: 7, account_id: 'acc-1', stock_code: '005935', stock_name: '삼성전자우', side: 'buy',
    target_quantity: 1000, filled_quantity: 240, avg_fill_price: 170550, progress_pct: 24.0,
    start_date: '20261209', end_date: '20261215', limit_kind: 'pref_spread', limit_param: 24.1,
    limit_price: 170700, reference_value: 225000, speed: 'patient', max_participation_pct: 5,
    vwap_guard: true, max_amount: null, dry_run: false, state: 'active', pause_reason: null,
    working: { order_no: '12345', price: 170500, quantity: 20, remaining: 20 },
    last_decision: { action: 'wait', reason: 'VWAP보다 비쌉니다', at: '2026-12-09T10:31:05+09:00' },
    source: 'hub', created_at: '2026-12-09T09:15:00+09:00', updated_at: '2026-12-09T10:31:05+09:00',
    ...overrides,
  };
}

const cleanups = [];
afterEach(() => {
  while (cleanups.length) {
    try { cleanups.pop()(); } catch (_) { /* ignore cleanup error */ }
  }
});

function setup(handler, { accounts = ACCOUNTS, spyTimers = false } = {}) {
  const dom = new JSDOM(`<body>${html}</body>`, { url: 'https://example.test/portfolio', runScripts: 'outside-only' });
  const w = dom.window;
  const intervals = [];
  if (spyTimers) {
    let nextId = 1;
    w.setInterval = (fn, ms) => {
      const entry = { id: nextId++, fn, ms, cleared: false };
      intervals.push(entry);
      return entry.id;
    };
    w.clearInterval = id => {
      const entry = intervals.find(e => e.id === id);
      if (entry) entry.cleared = true;
    };
  }
  cleanups.push(() => {
    const dialog = w.document.getElementById('pfOrderDialog');
    if (dialog?.open) dialog.close();
    if (typeof w.cancelPoll === 'function') w.cancelPoll('pfAlgoOrders');
    w.close();
  });
  w.eval(utilsScript);
  const realApiFetchJson = w.apiFetchJson;
  const calls = [];
  const confirms = [];
  let confirmResult = true;
  w.confirm = msg => { confirms.push(msg); return confirmResult; };
  w.apiFetchJson = async (path, options = {}) => {
    calls.push({ path, options });
    const custom = handler?.(path, options, calls);
    if (custom !== undefined) return typeof custom === 'function' ? custom() : custom;
    if (path === '/api/orders/accounts') return accounts;
    if (path.startsWith('/api/orders/book?')) return book();
    if (path.startsWith('/api/orders?')) return { account_id: 'acc-1', environment: 'live', order_date: '20261209', orders: [], unconfirmed: [] };
    if (path.startsWith('/api/orders/algo/options?')) {
      const params = new URLSearchParams(path.split('?')[1]);
      return makeOptions({ side: params.get('side') || 'buy', code: params.get('code') || '005935' });
    }
    if (path === '/api/orders/algo' && options.method === 'POST') {
      const body = JSON.parse(options.body);
      return makeAlgo({ algo_id: 42, ...body, stock_code: body.code, target_quantity: body.quantity, filled_quantity: 0, progress_pct: 0, avg_fill_price: null, working: null });
    }
    if (path.startsWith('/api/orders/algo?')) return { algos: [] };
    if (/^\/api\/orders\/algo\/\d+$/.test(path)) return { ...makeAlgo(), events: [] };
    if (/^\/api\/orders\/algo\/\d+\/(pause|resume|stop|go-live)$/.test(path)) return makeAlgo();
    return {};
  };
  w.QuoteManager = { watchOrderbook: () => true };
  w.PfStore = { accountId: '', items: [{ stock_code: '005935', stock_name: '삼성전자우', quote: { price: 174100 } }] };
  for (const id of ['pfOrderDialog', 'pfOrderKeysDialog']) {
    const dialog = w.document.getElementById(id);
    dialog.showModal = () => { dialog.open = true; };
    dialog.close = () => { if (!dialog.open) return; dialog.open = false; dialog.dispatchEvent(new w.Event('close')); };
  }
  w.eval(`${orderScript}\n${algoScript}\nwindow.__pfOrderState = PfOrder;\nwindow.__pfAlgoState = PfAlgoOrder;`);
  const el = id => w.document.getElementById(`pfOrder${id}`);
  const flush = () => new Promise(resolve => setImmediate(resolve));
  const input = (id, value) => { el(id).value = String(value); el(id).dispatchEvent(new w.Event('input', { bubbles: true })); };
  const setConfirm = val => { confirmResult = val; };
  return { w, calls, confirms, intervals, el, flush, input, setConfirm, realApiFetchJson };
}

test('모드 전환이 일반/분할 컨트롤을 정확히 보이고 숨기며, 분할 전환 시 옵션과 현황을 불러온다', async () => {
  const s = setup();
  await s.w.pfOpenBrokerOrder('005935');
  assert.equal(s.el('Modes').hidden, false);
  assert.equal(s.el('NormalFields').hidden, false);
  assert.equal(s.el('AlgoFields').hidden, true);
  assert.equal(s.el('Today').hidden, false);
  assert.equal(s.el('AlgoList').hidden, true);
  assert.equal(s.calls.filter(c => c.path.startsWith('/api/orders/algo')).length, 0);

  s.el('Modes').querySelector('[data-order-mode="algo"]').click();
  await s.flush();
  await s.flush();
  assert.equal(s.el('NormalFields').hidden, true);
  assert.equal(s.el('AlgoFields').hidden, false);
  assert.equal(s.el('Today').hidden, true);
  assert.equal(s.el('AlgoList').hidden, false);
  assert.equal(s.el('Modes').querySelector('[data-order-mode="algo"]').getAttribute('aria-pressed'), 'true');
  assert.equal(s.el('Modes').querySelector('[data-order-mode="normal"]').getAttribute('aria-pressed'), 'false');
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/options?account_id=acc-1&code=005935&side=buy'));
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo?account_id=acc-1&code=005935'));
  // 연습 모드 기본값은 options.defaults.dry_run(true)
  assert.equal(s.el('AlgoDryRun').checked, true);
  assert.equal(s.el('AlgoAdvanced').open, false);

  // 일반 주문으로 돌아오면 분할 컨트롤이 다시 숨겨진다.
  s.el('Modes').querySelector('[data-order-mode="normal"]').click();
  assert.equal(s.el('NormalFields').hidden, false);
  assert.equal(s.el('AlgoFields').hidden, true);
  assert.equal(s.el('Today').hidden, false);
  assert.equal(s.el('AlgoList').hidden, true);
});

test('매수/매도 전환 시 옵션을 다시 불러오고, 사용 불가 한도 종류는 비활성·사유를 표시한다', async () => {
  const s = setup();
  await s.w.pfOpenBrokerOrder('005935');
  s.el('Modes').querySelector('[data-order-mode="algo"]').click();
  await s.flush();
  await s.flush();

  const holdingInput = s.el('AlgoKinds').querySelector('input[value="holding_nav"]');
  assert.equal(holdingInput.disabled, true);
  assert.match(holdingInput.closest('.pf-algo-kind-item').textContent, /지주사 쌍이 아닙니다/);

  // pref_spread 선택 후 밴드 문구 및 기본 파라미터 확인
  const prefInput = s.el('AlgoKinds').querySelector('input[value="pref_spread"]');
  prefInput.checked = true;
  prefInput.dispatchEvent(new s.w.Event('change', { bubbles: true }));
  assert.equal(s.el('AlgoParam').value, '24.1');
  assert.match(s.el('AlgoRef').textContent, /삼성전자 현재가: 225,000원/);
  assert.match(s.el('AlgoLimit').textContent, /170,700원 이하/);
  assert.equal(s.el('AlgoBand').hidden, false);
  assert.equal(
    s.el('AlgoBand').querySelector('.pf-algo-band-text').textContent,
    '최근 1년 17.2~27.5%, 지금 22.6% (상위 39%)',
  );
  for (const mark of ['p20', 'p50', 'p80', 'current']) {
    assert.ok(s.el('AlgoBand').querySelector(`[data-band-mark="${mark}"]`), `band mark ${mark}`);
  }

  // 매도로 전환하면 side=sell로 옵션을 재조회하고 같은 kind(pref_spread)를 유지하며 기본값을 갱신한다.
  s.el('Sides').querySelector('[data-order-side="sell"]').click();
  await s.flush();
  await s.flush();
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/options?account_id=acc-1&code=005935&side=sell'));
  assert.equal(s.el('AlgoKinds').querySelector('input[value="pref_spread"]').checked, true);
  assert.equal(s.el('AlgoParam').value, '19.8');
  assert.match(s.el('AlgoLimit').textContent, /180,500원 이상/);
});

test('파라미터 변경 시 5종 가격 한도와 KRX 호가단위(매수 내림·매도 올림·ETF 5원)로 재계산한다', async () => {
  const s = setup();
  await s.w.pfOpenBrokerOrder('005935');
  const compute = s.w.pfAlgoComputeLimit;

  // 1) fixed: 매수 내림, 매도 올림
  const fixed = { kind: 'fixed', reference: null, limit_price: 174100 };
  assert.equal(compute(fixed, 174150, 'buy').price, 174100);
  assert.equal(compute(fixed, 174150, 'sell').price, 174200);
  assert.equal(compute(fixed, 1999.7, 'buy').price, 1999);
  assert.equal(compute(fixed, 1999.7, 'sell').price, 2000);
  assert.equal(compute(fixed, 4997, 'buy').price, 4995);
  assert.equal(compute(fixed, 4997, 'sell').price, 5000);
  assert.equal(compute(fixed, 500200, 'buy').price, 500000);
  assert.equal(compute(fixed, 500200, 'sell').price, 501000);

  // 2) pref_spread 우선주 거래 (reference.pair_role === 'common'): V * (1 - s/100)
  // 225000 * (1 - 24.1/100) = 170775 -> buy 170700, sell 170800
  const prefTraded = { kind: 'pref_spread', reference: { value: 225000, pair_role: 'common' }, limit_price: 170700 };
  assert.equal(compute(prefTraded, 24.1, 'buy').price, 170700);
  assert.equal(compute(prefTraded, 24.1, 'sell').price, 170800);

  // 3) pref_spread 본주 거래 (reference.pair_role === 'preferred'): V / (1 - s/100)
  // 170000 / (1 - 20/100) = 212500 -> tick 500 -> exact 212500; s=21 -> 170000/0.79 = 215189.87 -> buy 215000, sell 215500
  const commonTraded = { kind: 'pref_spread', reference: { value: 170000, pair_role: 'preferred' }, limit_price: 212500 };
  assert.equal(compute(commonTraded, 20, 'buy').price, 212500);
  assert.equal(compute(commonTraded, 21, 'buy').price, 215000);
  assert.equal(compute(commonTraded, 21, 'sell').price, 215500);

  // 3b) pref_spread pair_role 미제공 시 서버 limit_price + 안내 문구
  const ambiguous = { kind: 'pref_spread', reference: { value: 225000 }, limit_price: 170700 };
  const ambRes = compute(ambiguous, 20, 'buy');
  assert.equal(ambRes.price, 170700);
  assert.equal(ambRes.ambiguous, true);
  assert.match(ambRes.note, /서버 계산 한도가/);

  // 4) holding_nav: V * p / 100
  // 120000 * 45.5 / 100 = 54600 (tick 100), 120000 * 45.55 / 100 = 54660 -> buy 54600, sell 54700
  const holding = { kind: 'holding_nav', reference: { value: 120000 }, limit_price: 54600 };
  assert.equal(compute(holding, 45.55, 'buy').price, 54600);
  assert.equal(compute(holding, 45.55, 'sell').price, 54700);

  // 5) spac_liquidation: V * p / 100 (2150 * 99.2 / 100 = 2132.8 -> tick 5 -> buy 2130, sell 2135)
  const spac = { kind: 'spac_liquidation', reference: { value: 2150 }, limit_price: 2130 };
  assert.equal(compute(spac, 99.2, 'buy').price, 2130);
  assert.equal(compute(spac, 99.2, 'sell').price, 2135);

  // 6) etf_nav: V * (1 + q/100), 2,000원 이상 호가단위 5원
  // 35123 * (1 + 0.1/100) = 35158.123 -> buy 35155, sell 35160
  const etfNav = { kind: 'etf_nav', reference: { value: 35123 }, limit_price: 35155 };
  assert.equal(compute(etfNav, 0.1, 'buy').price, 35155);
  assert.equal(compute(etfNav, 0.1, 'sell').price, 35160);
  assert.equal(compute(etfNav, -0.2, 'buy').price, 35050);

  // UI에서 파라미터를 직접 바꿀 때도 즉시 반영되는지 확인
  s.el('Modes').querySelector('[data-order-mode="algo"]').click();
  await s.flush();
  await s.flush();
  const prefInput = s.el('AlgoKinds').querySelector('input[value="pref_spread"]');
  prefInput.checked = true;
  prefInput.dispatchEvent(new s.w.Event('change', { bubbles: true }));
  s.input('AlgoParam', '25');
  // 225000 * 0.75 = 168750 -> buy tick 100 -> 168700
  assert.match(s.el('AlgoLimit').textContent, /168,700원 이하/);
});

test('확인 요약 후 명시적 클릭으로만 POST /api/orders/algo를 보내고 본문이 계약과 정확히 일치한다', async () => {
  const s = setup();
  await s.w.pfOpenBrokerOrder('005935');
  s.el('Modes').querySelector('[data-order-mode="algo"]').click();
  await s.flush();
  await s.flush();

  s.input('AlgoQty', 1000);
  s.el('AlgoDays').querySelector('[data-algo-days="5"]').click();
  const prefInput = s.el('AlgoKinds').querySelector('input[value="pref_spread"]');
  prefInput.checked = true;
  prefInput.dispatchEvent(new s.w.Event('change', { bubbles: true }));
  s.input('AlgoParam', '24.1');

  // 폼 submit(Enter 포함)은 요약만 보여 주고 POST는 보내지 않는다.
  s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
  assert.equal(s.calls.filter(c => c.options.method === 'POST').length, 0);
  assert.equal(s.el('AlgoConfirm').hidden, false);
  assert.equal(s.el('AlgoSubmit').hidden, false);
  const confirmText = s.el('AlgoConfirm').textContent;
  assert.match(confirmText, /삼성전자우 분할 매수 1,000주/);
  assert.match(confirmText, /1주 \(5거래일 · 2026-12-09 ~ 2026-12-15\)/);
  assert.match(confirmText, /우선주 괴리율 24\.1%/);
  assert.match(confirmText, /170,700원 이하/);
  assert.match(confirmText, /느긋/);
  assert.match(confirmText, /거래량 참여 상한 5%/);
  assert.match(confirmText, /VWAP 가드 켬/);
  assert.match(confirmText, /연습 모드/);
  assert.match(s.el('AlgoSubmit').textContent, /연습 분할 매수 시작/);

  // 실주문으로 변경하면 이전 확인이 초기화되고, 다시 확인 후 명시적 클릭 시에만 전송된다.
  s.el('AlgoDryRun').checked = false;
  s.el('AlgoDryRun').dispatchEvent(new s.w.Event('change', { bubbles: true }));
  assert.equal(s.el('AlgoSubmit').hidden, true);
  s.input('AlgoMaxAmount', '50000000');
  const normalSpeed = s.el('AlgoSpeeds').querySelector('input[value="normal"]');
  normalSpeed.checked = true;
  normalSpeed.dispatchEvent(new s.w.Event('change', { bubbles: true }));

  s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
  assert.equal(s.calls.filter(c => c.options.method === 'POST').length, 0);
  assert.match(s.el('AlgoConfirm').textContent, /실주문/);
  assert.match(s.el('AlgoConfirm').textContent, /총 금액 상한 50,000,000원/);
  assert.match(s.el('AlgoSubmit').textContent, /실계좌 분할 매수 실주문 시작/);

  // 중복 클릭해도 한 번만 전송
  s.el('AlgoSubmit').click();
  s.el('AlgoSubmit').click();
  await s.flush();
  await s.flush();

  const posts = s.calls.filter(c => c.path === '/api/orders/algo' && c.options.method === 'POST');
  assert.equal(posts.length, 1);
  assert.deepEqual(JSON.parse(posts[0].options.body), {
    account_id: 'acc-1',
    code: '005935',
    side: 'buy',
    quantity: 1000,
    days: 5,
    limit_kind: 'pref_spread',
    limit_param: 24.1,
    speed: 'normal',
    max_participation_pct: 5,
    vwap_guard: true,
    max_amount: 50000000,
    dry_run: false,
    environment: 'live',
    client_order_id: null,
  });
  assert.match(s.el('Status').textContent, /분할 매수 주문을 등록했습니다 \(#42\)/);
});

test('분할 주문 현황은 상태별 배지·진행률·대기주문·최근 판단을 렌더하고, 이력 펼침과 제어 액션을 실행한다', async () => {
  const algos = [
    makeAlgo({ algo_id: 1, state: 'active', dry_run: true, filled_quantity: 240, target_quantity: 1000, progress_pct: 24.0 }),
    makeAlgo({ algo_id: 2, state: 'paused', dry_run: false, pause_reason: '연속 오류', working: null, filled_quantity: 50, target_quantity: 100, progress_pct: 50.0 }),
    makeAlgo({ algo_id: 3, state: 'completed', dry_run: false, working: null, filled_quantity: 100, target_quantity: 100, progress_pct: 100.0 }),
    makeAlgo({ algo_id: 4, state: 'expired', dry_run: false, working: null, filled_quantity: 30, target_quantity: 100, progress_pct: 30.0 }),
    makeAlgo({ algo_id: 5, state: 'stopped', dry_run: false, working: null, filled_quantity: 10, target_quantity: 100, progress_pct: 10.0 }),
  ];
  const events = [
    { at: '2026-12-09T10:31:05+09:00', kind: 'placed', message: '170,500원 20주 매수 주문', price: 170500, quantity: 20 },
    { at: '2026-12-09T10:25:00+09:00', kind: 'skip', message: 'VWAP보다 비쌉니다', price: null, quantity: null },
  ];
  const s = setup(path => {
    if (path.startsWith('/api/orders/algo?')) return { algos };
    if (path === '/api/orders/algo/1') return { ...algos[0], events };
    return undefined;
  });
  await s.w.pfOpenBrokerOrder('005935');
  s.el('Modes').querySelector('[data-order-mode="algo"]').click();
  await s.flush();
  await s.flush();

  const text = s.el('AlgoList').textContent;
  for (const label of ['진행 중', '일시정지', '완료', '기간 종료', '중단', '연습']) {
    assert.ok(text.includes(label), `state badge ${label}`);
  }
  const card1 = s.el('AlgoList').querySelector('[data-algo-id="1"]');
  assert.match(card1.textContent, /240\/1,000주 \(24%\)/);
  assert.match(card1.textContent, /170,550원/);
  assert.match(card1.textContent, /170,700원/);
  assert.match(card1.textContent, /2026-12-09 ~ 2026-12-15/);
  assert.match(card1.textContent, /대기 주문: 170,500원 × 20주/);
  assert.match(card1.textContent, /최근 판단: VWAP보다 비쌉니다/);
  assert.ok(card1.querySelector('[data-algo-action="pause"]'));
  assert.ok(card1.querySelector('[data-algo-action="stop"]'));
  assert.ok(card1.querySelector('[data-algo-action="go-live"]'));

  const card2 = s.el('AlgoList').querySelector('[data-algo-id="2"]');
  assert.ok(card2.querySelector('[data-algo-action="resume"]'));
  assert.ok(card2.querySelector('[data-algo-action="stop"]'));
  assert.equal(card2.querySelector('[data-algo-action="go-live"]'), null);
  assert.match(card2.textContent, /연속 오류/);

  // 종료된 상태에는 제어 버튼이 없다.
  for (const id of ['3', '4', '5']) {
    const card = s.el('AlgoList').querySelector(`[data-algo-id="${id}"]`);
    assert.equal(card.querySelectorAll('[data-algo-action]').length, 0);
  }

  // 이력 펼침 → GET /api/orders/algo/1 호출 후 최신순 표시
  card1.querySelector('[data-algo-toggle="1"]').click();
  await s.flush();
  await s.flush();
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/1'));
  const items = [...s.el('AlgoList').querySelectorAll('[data-algo-events="1"] li')];
  assert.equal(items.length, 2);
  assert.match(items[0].textContent, /170,500원 20주 매수 주문/);
  assert.match(items[1].textContent, /VWAP보다 비쌉니다/);

  // pause (확인 없이 즉시 호출)
  s.el('AlgoList').querySelector('[data-algo-id="1"] [data-algo-action="pause"]').click();
  await s.flush();
  await s.flush();
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/1/pause' && c.options.method === 'POST'));
  assert.equal(s.confirms.length, 0);

  // resume (확인 없이 즉시 호출)
  s.el('AlgoList').querySelector('[data-algo-id="2"] [data-algo-action="resume"]').click();
  await s.flush();
  await s.flush();
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/2/resume' && c.options.method === 'POST'));

  // stop: confirm 취소 시 호출하지 않고, 확인 시 호출한다.
  s.setConfirm(false);
  s.el('AlgoList').querySelector('[data-algo-id="1"] [data-algo-action="stop"]').click();
  await s.flush();
  assert.equal(s.calls.some(c => c.path === '/api/orders/algo/1/stop'), false);
  assert.equal(s.confirms.length, 1);
  assert.match(s.confirms[0], /대기 주문도 함께 취소/);

  s.setConfirm(true);
  s.el('AlgoList').querySelector('[data-algo-id="1"] [data-algo-action="stop"]').click();
  await s.flush();
  await s.flush();
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/1/stop' && c.options.method === 'POST'));

  // go-live: confirm 후 호출
  s.el('AlgoList').querySelector('[data-algo-id="1"] [data-algo-action="go-live"]').click();
  await s.flush();
  await s.flush();
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/1/go-live' && c.options.method === 'POST'));
  assert.match(s.confirms.at(-1), /실제 주문으로 전환/);
});

test('진행 중·일시정지 분할 주문이 있으면 10초 폴링을 시작하고, 모드 전환·창 닫기 시 멈춘다', async () => {
  let currentAlgos = [makeAlgo({ algo_id: 1, state: 'active' })];
  const s = setup(path => (path.startsWith('/api/orders/algo?') ? { algos: currentAlgos } : undefined), { spyTimers: true });

  await s.w.pfOpenBrokerOrder('005935');
  s.el('Modes').querySelector('[data-order-mode="algo"]').click();
  await s.flush();
  await s.flush();

  const activePolls = () => s.intervals.filter(i => i.ms === 10000 && !i.cleared);
  assert.equal(activePolls().length, 1);

  // 폴링 틱 실행 → 목록 재조회
  const before = s.calls.filter(c => c.path.startsWith('/api/orders/algo?')).length;
  activePolls()[0].fn();
  await s.flush();
  await s.flush();
  assert.equal(s.calls.filter(c => c.path.startsWith('/api/orders/algo?')).length, before + 1);

  // 일반 주문 모드로 전환하면 타이머 정지
  s.el('Modes').querySelector('[data-order-mode="normal"]').click();
  assert.equal(activePolls().length, 0);

  // 다시 분할 모드로 전환 → paused 상태에서도 폴링 시작
  currentAlgos = [makeAlgo({ algo_id: 2, state: 'paused' })];
  s.el('Modes').querySelector('[data-order-mode="algo"]').click();
  await s.flush();
  await s.flush();
  assert.equal(activePolls().length, 1);

  // 창 닫기 시 타이머 정지
  s.el('Close').click();
  assert.equal(activePolls().length, 0);

  // 종료된 주문만 있을 때는 폴링을 시작하지 않는다.
  currentAlgos = [makeAlgo({ algo_id: 3, state: 'completed' })];
  await s.w.pfOpenBrokerOrder('005935');
  s.el('Modes').querySelector('[data-order-mode="algo"]').click();
  await s.flush();
  await s.flush();
  assert.equal(activePolls().length, 0);
});

test('API 오류(detail)는 #pfOrderStatus에 표시하고, 계좌 변경 시 분할 모드를 유지하며 재조회한다', async () => {
  const s = setup((path, options) => {
    if (path === '/api/orders/algo' && options.method === 'POST') {
      const err = new Error('주문 가능 수량이 부족합니다.');
      err.status = 400;
      throw err;
    }
    return undefined;
  });
  await s.w.pfOpenBrokerOrder('005935');
  s.el('Modes').querySelector('[data-order-mode="algo"]').click();
  await s.flush();
  await s.flush();

  s.input('AlgoQty', 100);
  s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
  s.el('AlgoSubmit').click();
  await s.flush();
  await s.flush();
  assert.equal(s.el('Status').textContent, '주문 가능 수량이 부족합니다.');

  // 계좌 변경 시 분할 모드 유지 + 새 계좌로 옵션·현황 재조회
  s.el('Account').value = 'acc-2';
  await s.w.pfOrderAccountChanged();
  await s.flush();
  await s.flush();
  assert.equal(s.w.__pfOrderState.mode, 'algo');
  assert.equal(s.el('AlgoFields').hidden, false);
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/options?account_id=acc-2&code=005935&side=buy'));
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo?account_id=acc-2&code=005935'));
});

test('분할 주문 스크립트가 로드된 상태에서도 일반 주문과 호가 클릭, fetch detail 오류 처리가 정상 동작한다', async () => {
  const s = setup();
  // 일반 주문 모드: 확인 후 /api/orders 전송이 그대로 동작해야 한다.
  await s.w.pfOpenBrokerOrder('005935', { quantity: 2 });
  assert.equal(s.w.__pfOrderState.mode, 'normal');
  s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
  assert.equal(s.el('Submit').hidden, false);
  assert.equal(s.el('AlgoSubmit').hidden, true);
  s.el('Submit').click();
  await s.flush();
  assert.ok(s.calls.some(c => c.path === '/api/orders' && c.options.method === 'POST'));

  // 분할 주문 모드: fixed에서는 호가 클릭이 가격 한도에 반영되고, pref_spread에서는 % 파라미터를 덮어쓰지 않는다.
  s.el('Modes').querySelector('[data-order-mode="algo"]').click();
  await s.flush();
  await s.flush();
  assert.equal(s.el('AlgoKinds').querySelector('input[value="fixed"]').checked, true);
  s.el('Book').querySelector('[data-order-price="174100"]').click();
  assert.equal(s.el('AlgoParam').value, '174100');

  const prefInput = s.el('AlgoKinds').querySelector('input[value="pref_spread"]');
  prefInput.checked = true;
  prefInput.dispatchEvent(new s.w.Event('change', { bubbles: true }));
  assert.equal(s.el('AlgoParam').value, '24.1');
  s.el('Book').querySelector('[data-order-price="174100"]').click();
  assert.equal(s.el('AlgoParam').value, '24.1');

  // 실제 apiFetchJson 경로로 HTTP 422 { detail } 응답을 받아 #pfOrderStatus에 표시되는지 확인
  s.w.apiFetchJson = s.realApiFetchJson;
  s.w.fetch = async () => ({
    ok: false,
    status: 422,
    statusText: 'Unprocessable Entity',
    json: async () => ({ detail: '기간은 1·3·5·10거래일 중 하나여야 합니다.' }),
  });
  s.input('AlgoQty', 50);
  s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
  s.el('AlgoSubmit').click();
  await s.flush();
  await s.flush();
  assert.equal(s.el('Status').textContent, '기간은 1·3·5·10거래일 중 하나여야 합니다.');
});
