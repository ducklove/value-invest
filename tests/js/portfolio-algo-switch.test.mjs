// NH 국내주식 교체 매매 화면: 모드 전환, 짝 후보/매도가능수량, 본주↔우선주·지주사↔자회사 한도 및 특수 경우,
// 매수 추정 수량, 자회사 비중 안내, 확인→POST 계약, 두 다리 현황·제어·이력, 10초 폴링 종료.
import test, { afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { JSDOM } from 'jsdom';

const source = readFileSync(new URL('../../static/index.html', import.meta.url), 'utf8');
const html = source.match(/<dialog id="pfOrderDialog"[\s\S]*?<\/dialog>/)[0]
  + source.match(/<dialog id="pfOrderKeysDialog"[\s\S]*?<\/dialog>/)[0];
const utilsScript = readFileSync(new URL('../../static/js/utils.js', import.meta.url), 'utf8');
const orderScript = readFileSync(new URL('../../static/js/portfolio-broker-order.js', import.meta.url), 'utf8');
const algoScript = readFileSync(new URL('../../static/js/portfolio-algo-order.js', import.meta.url), 'utf8');
const switchScript = readFileSync(new URL('../../static/js/portfolio-algo-switch.js', import.meta.url), 'utf8');

const ACCOUNTS = [
  { account_id: 'acc-1', name: 'NH 주식', environment: 'live', account_mask: '•••••••8901' },
  { account_id: 'acc-2', name: 'NH 모의', environment: 'mock', account_mask: '•••••••0002' },
];

const DAY_CHOICES = { '1': '20261209', '3': '20261211', '5': '20261215', '10': '20261222' };

function book(price = 90000, { code = '005930', name = '삼성전자' } = {}) {
  return {
    code, name, price, previous_close: price - 500, upper: Math.round(price * 1.3), lower: Math.round(price * 0.7),
    asks: [[price + 100, 10]], bids: [[price, 20]], total_ask: 100, total_bid: 200,
    etf: false, book_time: '10:00:00', source: 'rest', tick: 100,
  };
}

function makePrefCandidate(overrides = {}) {
  return {
    pair_kind: 'pref_spread',
    pair_id: 'samsung',
    sell_role: 'common',
    buy_role: 'preferred',
    sell: { code: '005930', name: '삼성전자', price: 90000 },
    buy: { code: '005935', name: '삼성전자우', price: 70000 },
    label: '삼성전자 팔고 삼성전자우 사기',
    param_label: '괴리율(%) 이상일 때 교체',
    metric_label: '괴리율',
    metric: 22.22,
    band: {
      metric: '괴리율', unit: '%', low: 17.2, p20: 19.8, p50: 21.9, p80: 24.1, high: 27.5,
      current: 22.2, current_pct: 61, days: 250, default_param: 24.1,
    },
    default_param: 24.1,
    limits: { sell: 92300, buy: 68300 },
    inputs: { common_price: 90000.0, preferred_price: 70000.0 },
    weight_pct: null,
    available: true,
    error: null,
    ...overrides,
  };
}

function makePrefReverseCandidate(overrides = {}) {
  return {
    pair_kind: 'pref_spread',
    pair_id: 'samsung',
    sell_role: 'preferred',
    buy_role: 'common',
    sell: { code: '005935', name: '삼성전자우', price: 70000 },
    buy: { code: '005930', name: '삼성전자', price: 90000 },
    label: '삼성전자우 팔고 삼성전자 사기',
    param_label: '괴리율(%) 이하일 때 교체',
    metric_label: '괴리율',
    metric: 22.22,
    band: {
      metric: '괴리율', unit: '%', low: 17.2, p20: 19.8, p50: 21.9, p80: 24.1, high: 27.5,
      current: 22.2, current_pct: 61, days: 250, default_param: 19.8,
    },
    default_param: 19.8,
    limits: { sell: 72200, buy: 87200 },
    inputs: { common_price: 90000.0, preferred_price: 70000.0 },
    weight_pct: null,
    available: true,
    error: null,
    ...overrides,
  };
}

function makeHoldingCandidate(overrides = {}) {
  // Hand-computed fixture:
  // H = 80,000, x = 200,000, k = 10,000,000, O = 1,000,000,000,000, N = 20,000,000
  // NAV(x) = (1e12 + 2e12) / 2e7 = 150,000; weight_pct = 2e12 / 3e12 * 100 = 66.7
  return {
    pair_kind: 'holding_nav',
    pair_id: 'sk',
    sell_role: 'holding',
    buy_role: 'subsidiary',
    sell: { code: '034730', name: 'SK', price: 80000 },
    buy: { code: '000660', name: 'SK하이닉스', price: 200000 },
    label: 'SK 팔고 SK하이닉스 사기',
    param_label: '지분가치 대비(%) 이상일 때 교체',
    metric_label: '지분가치 대비',
    metric: 53.33,
    band: {
      metric: '지분가치 대비', unit: '%', low: 40.0, p20: 45.0, p50: 52.0, p80: 60.0, high: 70.0,
      current: 53.3, current_pct: 55, days: 250, default_param: 60.0,
    },
    default_param: 60.0,
    limits: { sell: 90000, buy: 166600 },
    inputs: {
      holding_price: 80000.0,
      sub_price: 200000.0,
      sub_shares: 10000000.0,
      others_value: 1000000000000.0,
      float_shares: 20000000.0,
    },
    weight_pct: 66.7,
    available: true,
    error: null,
    ...overrides,
  };
}

function makeOptions({ code = '005930', name = '삼성전자', candidates, defaults } = {}) {
  return {
    code,
    name,
    candidates: candidates ?? [makePrefCandidate(), makePrefReverseCandidate()],
    defaults: { days: 5, speed: 'patient', dry_run: true, sell_cost_rate: 0.003, ...defaults },
    start_date: '20261209',
    day_choices: DAY_CHOICES,
  };
}

function makeSwitch(overrides = {}) {
  return {
    switch_id: 3,
    account_id: 'acc-1',
    environment: 'live',
    source: 'hub',
    client_order_id: null,
    pair_kind: 'pref_spread',
    pair_id: 'samsung',
    sell_role: 'common',
    buy_role: 'preferred',
    param: 24.1,
    label: '삼성전자 → 삼성전자우',
    condition_label: '괴리율 24.1% 이상일 때 교체',
    state: 'active',
    pause_reason: null,
    dry_run: true,
    speed: 'patient',
    start_date: '20261209',
    end_date: '20261215',
    sell: {
      algo_id: 11, stock_code: '005930', stock_name: '삼성전자', side: 'sell',
      target_quantity: 100, filled_quantity: 50, avg_fill_price: 90000, progress_pct: 50.0,
      limit_price: 92300, working: { order_no: '9001', price: 92300, quantity: 10, remaining: 10 },
      last_decision: { action: 'wait', code: 'switch_gap', reason: '매수 쪽이 따라올 때까지 쉽니다.', at: '2026-12-09T10:30:00+09:00' },
    },
    buy: {
      algo_id: 12, stock_code: '005935', stock_name: '삼성전자우', side: 'buy',
      target_quantity: 128, filled_quantity: 64, avg_fill_price: 68900, progress_pct: 50.0,
      limit_price: 68300, working: { order_no: '9002', price: 68300, quantity: 12, remaining: 12 },
      last_decision: { action: 'place', code: 'passive', reason: '한도 안에서 지정가 주문을 냅니다.', at: '2026-12-09T10:30:05+09:00' },
    },
    sold_amount: 4500000.0,
    bought_amount: 4409600.0,
    unmatched_amount: 46500.0,
    realized_metric: 23.4,
    live_metric: 22.2,
    last_decision: {
      sell: { action: 'wait', code: 'switch_gap', reason: '매수 쪽이 따라올 때까지 쉽니다.', at: '2026-12-09T10:30:00+09:00' },
      buy: { action: 'place', code: 'passive', reason: '한도 안에서 지정가 주문을 냅니다.', at: '2026-12-09T10:30:05+09:00' },
    },
    created_at: '2026-12-09T09:15:00+09:00',
    updated_at: '2026-12-09T10:30:05+09:00',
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
    if (typeof w.cancelPoll === 'function') {
      w.cancelPoll('pfAlgoOrders');
      w.cancelPoll('pfAlgoSwitches');
    }
    w.close();
  });
  w.eval(utilsScript);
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
    if (path.startsWith('/api/orders/capacity?')) {
      const params = new URLSearchParams(path.split('?')[1]);
      const code = params.get('code');
      return { side: 'sell', quantity: code === '005935' ? 240 : 120, held: code === '005935' ? 250 : 130 };
    }
    if (path.startsWith('/api/orders/algo/switch/options?')) return makeOptions();
    if (path === '/api/orders/algo/switch' && options.method === 'POST') {
      const body = JSON.parse(options.body);
      return makeSwitch({ switch_id: 99, ...body });
    }
    if (path.startsWith('/api/orders/algo/switch?')) return { switches: [] };
    if (/^\/api\/orders\/algo\/switch\/\d+$/.test(path)) return { ...makeSwitch(), events: [] };
    if (/^\/api\/orders\/algo\/switch\/\d+\/(pause|resume|stop|go-live)$/.test(path)) return makeSwitch();
    return {};
  };
  w.QuoteManager = { watchOrderbook: () => true };
  w.PfStore = { accountId: '', items: [{ stock_code: '005930', stock_name: '삼성전자', quote: { price: 90000 } }] };
  for (const id of ['pfOrderDialog', 'pfOrderKeysDialog']) {
    const dialog = w.document.getElementById(id);
    dialog.showModal = () => { dialog.open = true; };
    dialog.close = () => { if (!dialog.open) return; dialog.open = false; dialog.dispatchEvent(new w.Event('close')); };
  }
  w.eval(`${orderScript}\n${algoScript}\n${switchScript}\nwindow.__pfOrderState = PfOrder;\nwindow.__pfSwitchState = PfAlgoSwitch;`);
  const el = id => w.document.getElementById(`pfOrder${id}`);
  const flush = () => new Promise(resolve => setImmediate(resolve));
  const input = (id, value) => { el(id).value = String(value); el(id).dispatchEvent(new w.Event('input', { bubbles: true })); };
  const setConfirm = val => { confirmResult = val; };
  return { w, calls, confirms, intervals, el, flush, input, setConfirm };
}

test('교체 매매 모드가 표시되고 선택 시 옵션과 현황을 불러오며 밴드와 기본 한도를 렌더한다', async () => {
  const s = setup();
  await s.w.pfOpenBrokerOrder('005930');
  const switchBtn = s.el('Modes').querySelector('[data-order-mode="switch"]');
  assert.equal(switchBtn.hidden, false);
  assert.equal(switchBtn.textContent, '교체 매매');
  assert.equal(s.el('SwitchFields').hidden, true);
  assert.equal(s.el('SwitchList').hidden, true);

  switchBtn.click();
  await s.flush();
  await s.flush();

  assert.equal(s.w.__pfOrderState.mode, 'switch');
  assert.equal(switchBtn.getAttribute('aria-pressed'), 'true');
  assert.equal(s.el('Sides').hidden, true);
  assert.equal(s.el('NormalFields').hidden, true);
  assert.equal(s.el('AlgoFields').hidden, true);
  assert.equal(s.el('SwitchFields').hidden, false);
  assert.equal(s.el('SwitchList').hidden, false);
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/switch/options?account_id=acc-1&code=005930'));
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/switch?account_id=acc-1&code=005930'));
  assert.equal(s.el('SwitchDryRun').checked, true);
  assert.equal(s.el('SwitchParam').value, '24.1');
  assert.match(s.el('SwitchLimits').textContent, /매도 92,300원 이상 · 매수 68,300원 이하/);
  assert.equal(s.el('SwitchBand').hidden, false);
  assert.match(s.el('SwitchBand').querySelector('.pf-algo-band-text').textContent, /괴리율 · 최근 1년 17\.2~27\.5%, 지금 22\.2% \(상위 39%\)/);
  assert.match(s.el('SwitchPeriodNote').textContent, /1주 \(5거래일 · 2026-12-09 ~ 2026-12-15\)/);
});

test('후보가 없으면 안내 문구를 표시하고, 사용 불가 후보는 오류를 표시하며 제출할 수 없다', async () => {
  const sEmpty = setup(path => {
    if (path.startsWith('/api/orders/algo/switch/options?')) return makeOptions({ candidates: [] });
    return undefined;
  });
  await sEmpty.w.pfOpenBrokerOrder('005930');
  sEmpty.el('Modes').querySelector('[data-order-mode="switch"]').click();
  await sEmpty.flush();
  await sEmpty.flush();

  assert.match(sEmpty.el('SwitchCandidates').textContent, /이 종목은 교체할 짝이 없습니다\./);
  assert.equal(sEmpty.el('SwitchBody').hidden, true);

  // 사용 불가 후보만 있는 경우: 사유 표시 + 비활성 + 제출 불가
  const unavailable = makePrefCandidate({ available: false, error: '장중 시세를 불러오지 못했습니다.' });
  const sUnavail = setup(path => {
    if (path.startsWith('/api/orders/algo/switch/options?')) return makeOptions({ candidates: [unavailable] });
    return undefined;
  });
  await sUnavail.w.pfOpenBrokerOrder('005930');
  sUnavail.el('Modes').querySelector('[data-order-mode="switch"]').click();
  await sUnavail.flush();
  await sUnavail.flush();

  const radio = sUnavail.el('SwitchCandidates').querySelector('input[type="radio"]');
  assert.equal(radio.disabled, true);
  assert.match(sUnavail.el('SwitchCandidates').textContent, /장중 시세를 불러오지 못했습니다\./);
  assert.equal(sUnavail.el('SwitchBody').hidden, true);
  sUnavail.el('Form').dispatchEvent(new sUnavail.w.Event('submit', { cancelable: true }));
  assert.equal(sUnavail.el('SwitchSubmit').hidden, true);
  assert.match(sUnavail.el('Status').textContent, /선택할 수 있는 교체 짝이 없습니다/);
});

test('후보 선택 시 매도 종목의 매도가능수량을 조회하고 최대 버튼으로 수량을 채운다', async () => {
  const s = setup();
  await s.w.pfOpenBrokerOrder('005930');
  s.el('Modes').querySelector('[data-order-mode="switch"]').click();
  await s.flush();
  await s.flush();

  // 첫 후보(005930 매도) 자동 선택 → capacity 조회
  const cap1 = s.calls.find(c => c.path.startsWith('/api/orders/capacity?'));
  assert.ok(cap1);
  const cap1Params = new URLSearchParams(cap1.path.split('?')[1]);
  assert.equal(cap1Params.get('code'), '005930');
  assert.equal(cap1Params.get('side'), 'sell');
  assert.equal(cap1Params.get('account_id'), 'acc-1');
  assert.equal(s.el('SwitchCapacity').textContent, '팔 수 있는 수량 120주');

  s.el('SwitchMax').click();
  assert.equal(s.el('SwitchQty').value, '120');

  // 두 번째 후보(005935 매도) 선택 → 005935로 capacity 재조회
  const radios = s.el('SwitchCandidates').querySelectorAll('input[name="pfOrderSwitchCandidate"]');
  radios[1].checked = true;
  radios[1].dispatchEvent(new s.w.Event('change', { bubbles: true }));
  await s.flush();
  await s.flush();

  const capCalls = s.calls.filter(c => c.path.startsWith('/api/orders/capacity?'));
  assert.equal(capCalls.length, 2);
  const cap2Params = new URLSearchParams(capCalls[1].path.split('?')[1]);
  assert.equal(cap2Params.get('code'), '005935');
  assert.equal(cap2Params.get('side'), 'sell');
  assert.equal(cap2Params.get('account_id'), 'acc-1');
  assert.equal(s.el('SwitchCapacity').textContent, '팔 수 있는 수량 240주');

  s.el('SwitchMax').click();
  assert.equal(s.el('SwitchQty').value, '240');
});

test('파라미터 변경 시 본주↔우선주 및 지주사↔자회사 양쪽 한도와 특수 경우를 정확히 재계산한다', async () => {
  const s = setup();
  await s.w.pfOpenBrokerOrder('005930');
  const compute = s.w.pfAlgoSwitchComputeLimits;

  // 1) 본주 매도(common): 계약 예시 param=24.1, C=90000, P=70000 -> sell 92300, buy 68300
  const prefCommon = makePrefCandidate();
  const r1 = compute(prefCommon, 24.1);
  assert.equal(r1.valid, true);
  assert.equal(r1.sell, 92300);
  assert.equal(r1.buy, 68300);

  // param=20 -> sell ceil(70000/0.8=87500)=87500, buy floor(90000*0.8=72000)=72000
  const r2 = compute(prefCommon, 20);
  assert.equal(r2.sell, 87500);
  assert.equal(r2.buy, 72000);

  // 2) 우선주 매도(preferred): param=20, C=90000, P=70000 -> sell 72000, buy 87500
  const prefRev = makePrefReverseCandidate();
  const r3 = compute(prefRev, 20);
  assert.equal(r3.sell, 72000);
  assert.equal(r3.buy, 87500);

  // 3) 지주사 매도(holding): H=80000, x=200000, k=1e7, O=1e12, N=2e7 -> NAV=150000
  // param=60 -> sell ceil(150000*0.6)=90000; buy floor(((80000*100/60)*2e7 - 1e12)/1e7 = 166666.666) = 166600
  const holdingSell = makeHoldingCandidate();
  const h1 = compute(holdingSell, 60);
  assert.equal(h1.sell, 90000);
  assert.equal(h1.buy, 166600);
  assert.equal(h1.buyImpossible, false);

  // 특수 경우(지주사 매도, impliedSub <= 0): param=200 -> impliedSub = -20000 -> buy null ("지금은 살 수 없음")
  const h2 = compute(holdingSell, 200);
  assert.equal(h2.valid, true);
  assert.equal(h2.sell, 300000);
  assert.equal(h2.buy, null);
  assert.equal(h2.buyImpossible, true);

  // 4) 자회사 매도(subsidiary): param=52 -> impliedSub = ((80000*100/52)*2e7 - 1e12)/1e7 = 207692.307 -> ceil(tick 500) = 208000
  // buy = floor(150000 * 0.52 = 78000) = 78000
  const subSell = makeHoldingCandidate({
    sell_role: 'subsidiary', buy_role: 'holding',
    sell: { code: '000660', name: 'SK하이닉스', price: 200000 },
    buy: { code: '034730', name: 'SK', price: 80000 },
    label: 'SK하이닉스 팔고 SK 사기',
  });
  const h3 = compute(subSell, 52);
  assert.equal(h3.sell, 208000);
  assert.equal(h3.sellNoBound, false);
  assert.equal(h3.buy, 78000);

  // 특수 경우(자회사 매도, impliedSub <= 0): param=200 -> sell 1 ("짝 조건과 무관(VWAP 가드)"), buy 300000
  const h4 = compute(subSell, 200);
  assert.equal(h4.valid, true);
  assert.equal(h4.sell, 1);
  assert.equal(h4.sellNoBound, true);
  assert.equal(h4.buy, 300000);

  // UI에서 특수 경우 문구가 표시되는지 확인
  const sHold = setup(path => {
    if (path.startsWith('/api/orders/algo/switch/options?')) {
      return makeOptions({ code: '034730', name: 'SK', candidates: [holdingSell, subSell] });
    }
    return undefined;
  });
  await sHold.w.pfOpenBrokerOrder('034730');
  sHold.el('Modes').querySelector('[data-order-mode="switch"]').click();
  await sHold.flush();
  await sHold.flush();

  assert.match(sHold.el('SwitchLimits').textContent, /매도 90,000원 이상 · 매수 166,600원 이하/);
  sHold.input('SwitchParam', '200');
  assert.match(sHold.el('SwitchLimits').textContent, /매도 300,000원 이상 · 매수 지금은 살 수 없음/);

  // 자회사 매도 후보 선택 후 param=200 입력 → 1원 특수 문구
  const holdRadios = sHold.el('SwitchCandidates').querySelectorAll('input[name="pfOrderSwitchCandidate"]');
  holdRadios[1].checked = true;
  holdRadios[1].dispatchEvent(new sHold.w.Event('change', { bubbles: true }));
  await sHold.flush();
  sHold.input('SwitchParam', '200');
  assert.match(sHold.el('SwitchLimits').textContent, /매도 짝 조건과 무관\(VWAP 가드\) · 매수 300,000원 이하/);
});

test('매수 추정 수량과 지주사 자회사 비중(20% 미만 경고 포함)을 정확히 표시한다', async () => {
  const highWeight = makeHoldingCandidate({ weight_pct: 61.3 });
  const lowWeight = makeHoldingCandidate({
    pair_id: 'small-sub',
    sell: { code: '034730', name: 'SK', price: 90000 },
    buy: { code: '000660', name: 'SK하이닉스', price: 70000 },
    label: 'SK 팔고 소형자회사 사기',
    weight_pct: 12.4,
  });
  const s = setup(path => {
    if (path.startsWith('/api/orders/algo/switch/options?')) {
      return makeOptions({ code: '034730', name: 'SK', candidates: [highWeight, lowWeight] });
    }
    return undefined;
  });
  await s.w.pfOpenBrokerOrder('034730');
  s.el('Modes').querySelector('[data-order-mode="switch"]').click();
  await s.flush();
  await s.flush();

  // 비중 61.3% → 표시되지만 20% 미만 경고는 없음
  assert.equal(s.el('SwitchWeight').hidden, false);
  assert.match(s.el('SwitchWeight').textContent, /자회사 비중 61\.3%/);
  assert.doesNotMatch(s.el('SwitchWeight').textContent, /거의 영향을 주지 않습니다/);

  // 비중 12.4% 후보로 전환 → 경고 표시 + 매수 추정 수량 계산 확인
  // qty=100, sell=90000, buy=70000, cost=0.003 -> floor(100*90000*0.997/70000) = 128
  const radios = s.el('SwitchCandidates').querySelectorAll('input[name="pfOrderSwitchCandidate"]');
  radios[1].checked = true;
  radios[1].dispatchEvent(new s.w.Event('change', { bubbles: true }));
  await s.flush();

  assert.match(s.el('SwitchWeight').textContent, /자회사 비중 12\.4%/);
  assert.match(s.el('SwitchWeight').textContent, /자회사 가격이 조건에 거의 영향을 주지 않습니다\./);

  s.input('SwitchQty', '100');
  assert.match(s.el('SwitchEstimate').textContent, /약 128주/);
});

test('확인 요약 후 명시적 클릭으로만 POST /api/orders/algo/switch를 보내고 본문이 계약과 정확히 일치한다', async () => {
  const s = setup();
  await s.w.pfOpenBrokerOrder('005930');
  s.el('Modes').querySelector('[data-order-mode="switch"]').click();
  await s.flush();
  await s.flush();

  s.input('SwitchQty', '100');
  s.el('SwitchDays').querySelector('[data-switch-days="10"]').click();
  s.input('SwitchParam', '24.1');
  const normalSpeed = s.el('SwitchSpeeds').querySelector('input[value="normal"]');
  normalSpeed.checked = true;
  normalSpeed.dispatchEvent(new s.w.Event('change', { bubbles: true }));

  // 폼 submit은 확인 블록만 표시하고 POST하지 않는다.
  s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
  assert.equal(s.calls.filter(c => c.options.method === 'POST').length, 0);
  assert.equal(s.el('SwitchConfirm').hidden, false);
  assert.equal(s.el('SwitchSubmit').hidden, false);
  assert.match(s.el('SwitchConfirm').textContent, /실계좌/);
  assert.match(s.el('SwitchConfirm').textContent, /연습 모드/);
  assert.match(s.el('SwitchConfirm').textContent, /삼성전자 팔고 삼성전자우 사기/);
  assert.match(s.el('SwitchConfirm').textContent, /매도 100주/);
  assert.match(s.el('SwitchConfirm').textContent, /약 128주/);
  assert.match(s.el('SwitchConfirm').textContent, /매도 92,300원 이상 · 매수 68,300원 이하/);
  assert.match(s.el('SwitchSubmit').textContent, /연습 교체 매매 시작/);

  // 연습 모드 해제 시 확인 초기화 → 다시 확인 후 중복 클릭해도 1회만 전송
  s.el('SwitchDryRun').checked = false;
  s.el('SwitchDryRun').dispatchEvent(new s.w.Event('change', { bubbles: true }));
  assert.equal(s.el('SwitchSubmit').hidden, true);
  assert.equal(s.el('SwitchModeTag').textContent, '실주문');

  s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
  assert.match(s.el('SwitchSubmit').textContent, /실계좌 교체 매매 실주문 시작/);
  s.el('SwitchSubmit').click();
  s.el('SwitchSubmit').click();
  await s.flush();
  await s.flush();

  const posts = s.calls.filter(c => c.path === '/api/orders/algo/switch' && c.options.method === 'POST');
  assert.equal(posts.length, 1);
  assert.deepEqual(JSON.parse(posts[0].options.body), {
    account_id: 'acc-1',
    environment: 'live',
    pair_kind: 'pref_spread',
    sell_code: '005930',
    buy_code: '005935',
    quantity: 100,
    days: 10,
    param: 24.1,
    speed: 'normal',
    dry_run: false,
    client_order_id: null,
  });
  assert.match(s.el('Status').textContent, /교체 매매를 등록했습니다 \(#99\)/);
});

test('교체 매매 현황은 양쪽 다리 진행·평균가·지표·미매칭·판단을 렌더하고 모든 제어와 이력을 호출한다', async () => {
  const switches = [
    makeSwitch({ switch_id: 3, state: 'active', dry_run: true }),
    makeSwitch({
      switch_id: 4, state: 'paused', dry_run: false, pause_reason: '잔고 부족',
      label: 'SK → SK하이닉스', pair_kind: 'holding_nav', realized_metric: null, live_metric: 57.1,
      sell: { algo_id: 21, target_quantity: 50, filled_quantity: 10, avg_fill_price: 80000, progress_pct: 20.0, working: null },
      buy: { algo_id: 22, target_quantity: 4, filled_quantity: 2, avg_fill_price: 200000, progress_pct: 50.0, working: null },
      last_decision: {
        sell: { action: 'wait', code: 'paused', reason: '일시정지 상태', at: '2026-12-09T11:00:00+09:00' },
        buy: { action: 'wait', code: 'funding', reason: '매도 체결을 기다립니다.', at: '2026-12-09T11:00:01+09:00' },
      },
    }),
    makeSwitch({ switch_id: 5, state: 'completed', dry_run: false }),
  ];
  const events = [
    { at: '2026-12-09T10:30:05+09:00', leg: 'buy', kind: 'placed', message: '68,300원 12주 매수 주문', price: 68300, quantity: 12 },
    { at: '2026-12-09T10:30:00+09:00', leg: 'sell', kind: 'filled', message: '90,000원 50주 매도 체결', price: 90000, quantity: 50 },
  ];
  const s = setup(path => {
    if (path.startsWith('/api/orders/algo/switch?')) return { switches };
    if (path === '/api/orders/algo/switch/3') return { ...switches[0], events };
    return undefined;
  });

  await s.w.pfOpenBrokerOrder('005930');
  s.el('Modes').querySelector('[data-order-mode="switch"]').click();
  await s.flush();
  await s.flush();

  const card3 = s.el('SwitchList').querySelector('[data-switch-id="3"]');
  assert.match(card3.textContent, /삼성전자 → 삼성전자우/);
  assert.match(card3.textContent, /괴리율 24\.1% 이상일 때 교체/);
  assert.match(card3.textContent, /진행 중/);
  assert.match(card3.textContent, /연습/);
  const sellRow = card3.querySelector('[data-switch-leg="sell"]');
  const buyRow = card3.querySelector('[data-switch-leg="buy"]');
  assert.match(sellRow.textContent, /매도/);
  assert.match(sellRow.textContent, /50\/100주 \(50%\)/);
  assert.match(sellRow.textContent, /평균 90,000원/);
  assert.match(buyRow.textContent, /매수/);
  assert.match(buyRow.textContent, /64주/);
  assert.match(buyRow.textContent, /평균 68,900원/);
  assert.match(card3.textContent, /23\.4%/);
  assert.match(card3.textContent, /46,500원/);
  assert.match(card3.textContent, /매수 쪽이 따라올 때까지 쉽니다\./);
  assert.match(card3.textContent, /한도 안에서 지정가 주문을 냅니다\./);

  // 상태별 버튼 확인
  assert.ok(card3.querySelector('[data-switch-action="pause"]'));
  assert.ok(card3.querySelector('[data-switch-action="stop"]'));
  assert.ok(card3.querySelector('[data-switch-action="go-live"]'));

  const card4 = s.el('SwitchList').querySelector('[data-switch-id="4"]');
  assert.ok(card4.querySelector('[data-switch-action="resume"]'));
  assert.ok(card4.querySelector('[data-switch-action="stop"]'));
  assert.equal(card4.querySelector('[data-switch-action="go-live"]'), null);
  assert.match(card4.textContent, /잔고 부족/);

  const card5 = s.el('SwitchList').querySelector('[data-switch-id="5"]');
  assert.equal(card5.querySelectorAll('[data-switch-action]').length, 0);

  // 이력 펼침 → GET /api/orders/algo/switch/3, 매도/매수 태그 표시
  card3.querySelector('[data-switch-toggle="3"]').click();
  await s.flush();
  await s.flush();
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/switch/3'));
  const evItems = [...s.el('SwitchList').querySelectorAll('[data-switch-events="3"] li')];
  assert.equal(evItems.length, 2);
  assert.equal(evItems[0].querySelector('.pf-switch-event-leg').textContent, '매수');
  assert.match(evItems[0].textContent, /68,300원 12주 매수 주문/);
  assert.equal(evItems[1].querySelector('.pf-switch-event-leg').textContent, '매도');
  assert.match(evItems[1].textContent, /90,000원 50주 매도 체결/);

  // pause (확인 없이 호출)
  s.el('SwitchList').querySelector('[data-switch-id="3"] [data-switch-action="pause"]').click();
  await s.flush();
  await s.flush();
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/switch/3/pause' && c.options.method === 'POST'));
  assert.equal(s.confirms.length, 0);

  // resume (확인 없이 호출)
  s.el('SwitchList').querySelector('[data-switch-id="4"] [data-switch-action="resume"]').click();
  await s.flush();
  await s.flush();
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/switch/4/resume' && c.options.method === 'POST'));

  // stop (confirm 취소 시 미호출, 확인 시 호출)
  s.setConfirm(false);
  s.el('SwitchList').querySelector('[data-switch-id="3"] [data-switch-action="stop"]').click();
  await s.flush();
  assert.equal(s.calls.some(c => c.path === '/api/orders/algo/switch/3/stop'), false);
  assert.equal(s.confirms.length, 1);

  s.setConfirm(true);
  s.el('SwitchList').querySelector('[data-switch-id="3"] [data-switch-action="stop"]').click();
  await s.flush();
  await s.flush();
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/switch/3/stop' && c.options.method === 'POST'));

  // go-live (confirm 후 호출)
  s.el('SwitchList').querySelector('[data-switch-id="3"] [data-switch-action="go-live"]').click();
  await s.flush();
  await s.flush();
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/switch/3/go-live' && c.options.method === 'POST'));
});

test('교체 매매 목록 10초 폴링은 모드 전환과 창 닫기 시 멈춘다', async () => {
  let currentSwitches = [makeSwitch({ switch_id: 3, state: 'active' })];
  const s = setup(path => (path.startsWith('/api/orders/algo/switch?') ? { switches: currentSwitches } : undefined), { spyTimers: true });

  await s.w.pfOpenBrokerOrder('005930');
  s.el('Modes').querySelector('[data-order-mode="switch"]').click();
  await s.flush();
  await s.flush();

  const activePolls = () => s.intervals.filter(i => i.ms === 10000 && !i.cleared);
  assert.equal(activePolls().length, 1);

  const before = s.calls.filter(c => c.path.startsWith('/api/orders/algo/switch?')).length;
  activePolls()[0].fn();
  await s.flush();
  await s.flush();
  assert.equal(s.calls.filter(c => c.path.startsWith('/api/orders/algo/switch?')).length, before + 1);

  // 다른 모드로 전환하면 폴링 중지
  s.el('Modes').querySelector('[data-order-mode="normal"]').click();
  assert.equal(activePolls().length, 0);

  // 다시 교체 매매 모드로 복귀 → 폴링 재개, 창 닫으면 중지
  currentSwitches = [makeSwitch({ switch_id: 4, state: 'paused' })];
  s.el('Modes').querySelector('[data-order-mode="switch"]').click();
  await s.flush();
  await s.flush();
  assert.equal(activePolls().length, 1);

  s.el('Close').click();
  assert.equal(activePolls().length, 0);
});

test('서버 문자열은 escapeHtml로 이스케이프되고 계좌 변경 시 교체 매매 모드를 유지한다', async () => {
  const xssCand = makePrefCandidate({ label: '<img src=x onerror=alert(1)>삼성', error: null });
  const xssSwitch = makeSwitch({
    switch_id: 7,
    label: '<script>bad()</script>교체',
    condition_label: '<b>조건</b>',
    pause_reason: '<img src=x>사유',
  });
  const s = setup(path => {
    if (path.startsWith('/api/orders/algo/switch/options?')) return makeOptions({ candidates: [xssCand] });
    if (path.startsWith('/api/orders/algo/switch?')) return { switches: [xssSwitch] };
    return undefined;
  });

  await s.w.pfOpenBrokerOrder('005930');
  s.el('Modes').querySelector('[data-order-mode="switch"]').click();
  await s.flush();
  await s.flush();

  assert.equal(s.el('SwitchCandidates').querySelector('img'), null);
  assert.equal(s.el('SwitchList').querySelector('script'), null);
  assert.equal(s.el('SwitchList').querySelector('img'), null);
  assert.match(s.el('SwitchList').textContent, /<script>bad\(\)<\/script>교체/);

  // 계좌 변경 시 switch 모드 유지 + 새 계좌로 재조회
  s.el('Account').value = 'acc-2';
  await s.w.pfOrderAccountChanged();
  await s.flush();
  await s.flush();
  assert.equal(s.w.__pfOrderState.mode, 'switch');
  assert.equal(s.el('SwitchFields').hidden, false);
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/switch/options?account_id=acc-2&code=005930'));
  assert.ok(s.calls.some(c => c.path === '/api/orders/algo/switch?account_id=acc-2&code=005930'));
});

test('딥링크 옵션 mode=algo / mode=switch 로 주문 창을 해당 모드로 바로 열고, 미지정 시 일반 주문으로 연다', async () => {
  const sAlgo = setup(path => {
    if (path.startsWith('/api/orders/algo/options?')) {
      return {
        code: '005930', name: '삼성전자', side: 'buy', price: 90000,
        kinds: [{ kind: 'fixed', label: '고정 가격', param_label: '가격(원)', default_param: 90000, reference: null, limit_price: 90000, band: null, available: true, error: null }],
        defaults: { days: 5, speed: 'patient', max_participation_pct: 5, vwap_guard: true, dry_run: true },
        capacity: { quantity: 100 }, trading_days: ['20261209', '20261210', '20261211', '20261214', '20261215'],
      };
    }
    if (path.startsWith('/api/orders/algo?')) return { algos: [] };
    return undefined;
  });
  await sAlgo.w.pfOpenBrokerOrder('005930', { accountId: 'acc-2', mode: 'algo' });
  await sAlgo.flush();
  await sAlgo.flush();
  assert.equal(sAlgo.w.__pfOrderState.mode, 'algo');
  assert.equal(sAlgo.w.__pfOrderState.accountId, 'acc-2');
  assert.equal(sAlgo.el('AlgoFields').hidden, false);
  assert.equal(sAlgo.el('NormalFields').hidden, true);
  assert.equal(sAlgo.el('SwitchFields').hidden, true);
  assert.ok(sAlgo.calls.some(c => c.path === '/api/orders/algo/options?account_id=acc-2&code=005930&side=buy'));
  assert.ok(sAlgo.calls.some(c => c.path === '/api/orders/algo?account_id=acc-2&code=005930'));

  const sSwitch = setup();
  await sSwitch.w.pfOpenBrokerOrder('005930', { accountId: 'acc-2', mode: 'switch' });
  await sSwitch.flush();
  await sSwitch.flush();
  assert.equal(sSwitch.w.__pfOrderState.mode, 'switch');
  assert.equal(sSwitch.w.__pfOrderState.accountId, 'acc-2');
  assert.equal(sSwitch.el('SwitchFields').hidden, false);
  assert.equal(sSwitch.el('NormalFields').hidden, true);
  assert.equal(sSwitch.el('AlgoFields').hidden, true);
  assert.equal(sSwitch.el('Sides').hidden, true);
  assert.ok(sSwitch.calls.some(c => c.path === '/api/orders/algo/switch/options?account_id=acc-2&code=005930'));
  assert.ok(sSwitch.calls.some(c => c.path === '/api/orders/algo/switch?account_id=acc-2&code=005930'));

  const sNormal = setup();
  await sNormal.w.pfOpenBrokerOrder('005930', { accountId: 'acc-2' });
  await sNormal.flush();
  assert.equal(sNormal.w.__pfOrderState.mode, 'normal');
  assert.equal(sNormal.el('NormalFields').hidden, false);
  assert.equal(sNormal.el('AlgoFields').hidden, true);
  assert.equal(sNormal.el('SwitchFields').hidden, true);
});
