// NH 국내주식 주문 창: 호가 표시·가격 선택 → 확인 → 한 번만 전송, 실시간 호가와 조회 대체, 오늘 주문·취소, 주문 API 키.
import test, { afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { JSDOM } from 'jsdom';

const source = readFileSync(new URL('../../static/index.html', import.meta.url), 'utf8');
const html = source.match(/<dialog id="pfOrderDialog"[\s\S]*?<\/dialog>/)[0] + source.match(/<dialog id="pfOrderKeysDialog"[\s\S]*?<\/dialog>/)[0];
const utilsScript = readFileSync(new URL('../../static/js/utils.js', import.meta.url), 'utf8');
const orderScript = readFileSync(new URL('../../static/js/portfolio-broker-order.js', import.meta.url), 'utf8');

const ACCOUNTS = [
  { account_id: 'acc-1', name: 'NH 주식', environment: 'live', account_mask: '•••••••8901' },
  { account_id: 'acc-2', name: 'NH 모의', environment: 'mock', account_mask: '•••••••0002' },
];

function book(price = 70000) {
  const asks = [], bids = [];
  for (let i = 1; i <= 10; i += 1) { asks.push([price + i * 100, i * 10]); bids.push([price - (i - 1) * 100, i * 20]); }
  return { code: '005930', name: '삼성전자', price, previous_close: 69000, upper: 89700, lower: 48300, asks, bids, total_ask: 550, total_bid: 1100,
    etf: false, book_time: '10:00:00', source: 'rest', tick: 100 };
}

// 열린 창의 조회 타이머가 테스트 프로세스를 붙잡지 않게 매번 창을 닫는다.
const windows = [];
afterEach(() => { while (windows.length) windows.pop().close(); });

const today = (orders = []) => ({ account_id: 'acc-1', environment: 'live', order_date: '20261209', orders, unconfirmed: [] });

function setup(handler, { accounts = ACCOUNTS } = {}) {
  const dom = new JSDOM(`<body>${html}</body>`, { url: 'https://example.test/portfolio', runScripts: 'outside-only' });
  const w = dom.window;
  windows.push(w);
  w.eval(utilsScript);
  const calls = [];
  const watched = [];
  w.apiFetchJson = async (path, options = {}) => {
    calls.push({ path, options });
    const custom = handler?.(path, options, calls);
    if (custom !== undefined) return typeof custom === 'function' ? custom() : custom;
    if (path === '/api/orders/accounts') return accounts;
    if (path.startsWith('/api/orders/book?')) return book();
    if (path.startsWith('/api/orders/capacity?')) return path.includes('side=sell') ? { side: 'sell', quantity: 7, held: 10 } : { side: 'buy', quantity: 12, cash: 840000 };
    if (path.startsWith('/api/orders?')) return today();
    if (path === '/api/orders' && options.method === 'POST') {
      const body = JSON.parse(options.body);
      return { order_id: 1, ...body, stock_code: body.code, state: 'accepted', broker_order_no: '5001', source: 'hub' };
    }
    if (path === '/api/orders/keys' && !options.method) return [];
    return {};
  };
  w.QuoteManager = { watchOrderbook: (accountId, code) => { watched.push([accountId, code]); return true; } };
  w.PfStore = { accountId: '', items: [{ stock_code: '005930', stock_name: '삼성전자', quote: { price: 70000 } }] };
  w.confirm = () => true;
  for (const id of ['pfOrderDialog', 'pfOrderKeysDialog']) {
    const dialog = w.document.getElementById(id);
    dialog.showModal = () => { dialog.open = true; };
    dialog.close = () => { if (!dialog.open) return; dialog.open = false; dialog.dispatchEvent(new w.Event('close')); };
  }
  // eval 안의 최상위 const는 밖에서 보이지 않으므로 상태 객체만 꺼내 둔다.
  w.eval(`${orderScript}\nwindow.__pfOrderState = PfOrder;`);
  const el = id => w.document.getElementById(`pfOrder${id}`);
  const posts = () => calls.filter(call => call.options.method === 'POST');
  const flush = () => new Promise(resolve => setImmediate(resolve));
  const input = (id, value) => { el(id).value = String(value); el(id).dispatchEvent(new w.Event('input', { bubbles: true })); };
  return { w, calls, watched, el, posts, flush, input };
}

test('호가를 위아래로 보여 주고, 가격을 누르면 넣고, 확인 뒤 한 번만 전송한다', async () => {
  const s = setup();
  await s.w.pfOpenBrokerOrder('005930');
  assert.equal(s.el('Title').textContent, '삼성전자 주문');
  assert.match(s.el('Env').textContent, /실계좌/);
  assert.deepEqual(s.watched.at(-1), ['acc-1', '005930']);
  const rows = [...s.el('Book').querySelectorAll('tr')];
  assert.equal(rows.length, 20);
  assert.equal(rows[0].querySelector('[data-order-price]').dataset.orderPrice, '71000');  // 가장 높은 매도호가가 맨 위
  assert.equal(rows[9].querySelector('[data-order-price]').dataset.orderPrice, '70100');
  assert.equal(rows[10].querySelector('[data-order-price]').dataset.orderPrice, '70000');
  assert.ok(rows[0].querySelector('.pf-order-level').classList.contains('is-up'));
  assert.equal(s.el('Price').value, '70100');  // 매수는 매도 1호가로 채운다.
  assert.equal(s.el('Fields').disabled, false);

  s.el('Dialog').querySelector('[data-order-side="sell"]').click();
  assert.equal(s.el('Price').value, '70000');  // 매도는 매수 1호가
  assert.ok(s.el('Dialog').classList.contains('is-sell'));
  s.el('Book').querySelector('[data-order-price="69800"]').click();
  assert.equal(s.el('Price').value, '69800');
  s.el('Max').click();
  await s.flush();
  assert.equal(s.el('Quantity').value, '7');
  assert.match(s.el('Capacity').textContent, /매도 가능 7주 \(보유 10주\)/);
  assert.match(s.el('Amount').textContent, /488,600원/);

  s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
  assert.equal(s.el('Submit').hidden, false);
  assert.match(s.el('Submit').textContent, /실계좌 매도 주문 전송/);
  assert.match(s.el('Confirm').textContent, /삼성전자 매도 7주 · 지정가 69,800원/);
  // 확인 뒤 값을 바꾸면 다시 확인해야 한다.
  s.input('Quantity', 6);
  assert.equal(s.el('Submit').hidden, true);
  s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
  s.el('Submit').click();
  s.el('Submit').click();
  await s.flush();
  await s.flush();
  const sent = s.posts().filter(call => call.path === '/api/orders');
  assert.equal(sent.length, 1);
  const body = JSON.parse(sent[0].options.body);
  assert.deepEqual({ ...body, client_order_id: undefined }, { account_id: 'acc-1', code: '005930', side: 'sell', order_type: 'limit', quantity: 6,
    price: 69800, environment: 'live', client_order_id: undefined });
  assert.match(body.client_order_id, /^hub-[a-z0-9]+-[a-z0-9]+$/);
  assert.match(s.el('Status').textContent, /매도 주문이 접수되었습니다 · 주문번호 5001/);
  assert.ok(s.calls.some(call => call.path.startsWith('/api/orders?') && call.path.includes('refresh=true')));
});

test('호가단위·가격제한폭을 화면에서 먼저 막고, 시장가는 가격 없이 보낸다', async () => {
  const s = setup();
  await s.w.pfOpenBrokerOrder('005930', { quantity: 3 });
  s.input('Price', 70150);
  s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
  assert.match(s.el('Status').textContent, /호가단위\(100원\)/);
  s.input('Price', 90000);
  s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
  assert.match(s.el('Status').textContent, /상한가 89,700원/);
  assert.equal(s.el('Submit').hidden, true);
  const market = s.el('Form').querySelector('input[value="market"]');
  market.checked = true;
  market.dispatchEvent(new s.w.Event('change', { bubbles: true }));
  assert.equal(s.el('Price').disabled, true);
  assert.match(s.el('Amount').textContent, /최대 269,100원 \(상한가 기준\)/);
  s.el('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
  s.el('Submit').click();
  await s.flush();
  const body = JSON.parse(s.posts().find(call => call.path === '/api/orders').options.body);
  assert.equal(body.order_type, 'market');
  assert.equal(body.price, null);
});

test('호가 단계 버튼은 가격대별 호가단위를 따른다', async () => {
  const s = setup();
  await s.w.pfOpenBrokerOrder('005930');
  const step = (price, direction) => { s.el('Price').value = String(price); s.w.pfOrderStep(direction); return Number(s.el('Price').value); };
  const order = s.w.__pfOrderState;
  const limited = order.book;
  order.book = { ...limited, upper: null, lower: null };  // 가격대 경계만 본다.
  assert.equal(step(1999, 1), 2000);
  assert.equal(step(2000, -1), 1999);
  assert.equal(step(5000, -1), 4995);
  assert.equal(step(20000, 1), 20050);
  assert.equal(step(70150, 1), 70200);
  assert.equal(step(70150, -1), 70100);
  order.book = limited;
  assert.equal(step(89700, 1), 89700);  // 상한가에서 멈춘다.
  assert.equal(s.w.pfOrderTick(10000, true), 5);
});

test('실시간 호가가 오면 잔량을 바꾸고, 안 되면 조회로 대체하며, 닫으면 구독을 반납한다', async () => {
  const s = setup();
  await s.w.pfOpenBrokerOrder('005930');
  assert.equal(s.el('Feed').dataset.state, 'connecting');
  s.w.dispatchEvent(new s.w.CustomEvent('vi:orderbook_status', { detail: { type: 'orderbook_status', code: '005930', state: 'live' } }));
  s.w.dispatchEvent(new s.w.CustomEvent('vi:orderbook', { detail: { type: 'orderbook', code: '005930', asks: [[70200, 3]], bids: [[70100, 4]], book_time: '10:00:05' } }));
  assert.equal(s.el('Feed').dataset.state, 'live');
  assert.equal(s.el('Book').querySelectorAll('tr').length, 2);
  assert.match(s.el('Totals').textContent, /10:00:05/);
  // 다른 종목의 호가는 무시한다.
  s.w.dispatchEvent(new s.w.CustomEvent('vi:orderbook', { detail: { type: 'orderbook', code: '000660', asks: [], bids: [] } }));
  assert.equal(s.el('Book').querySelectorAll('tr').length, 2);
  s.w.dispatchEvent(new s.w.CustomEvent('vi:orderbook_status', { detail: { type: 'orderbook_status', code: '005930', state: 'unavailable' } }));
  assert.equal(s.el('Feed').dataset.state, 'polling');
  assert.match(s.el('Feed').textContent, /3초마다 조회/);
  s.el('Close').click();
  assert.deepEqual(s.watched.at(-1), [null, null]);
  assert.equal(s.el('Dialog').open, false);
});

test('오늘 주문은 출처를 표시하고 미체결 잔량만 취소한다. 체결 알림이 오면 다시 불러온다', async () => {
  const orders = [
    { order_no: '5001', original_no: null, code: '005930', side: 'buy', side_label: '현금매수', quantity: 10, price: 70100, filled: 4, avg_price: 70100, remaining: 6, source: 'hub' },
    { order_no: '4100', original_no: null, code: '005930', side: 'sell', side_label: '현금매도', quantity: 5, price: 71000, filled: 5, avg_price: 71000, remaining: 0, source: 'external', media: 'MTS' },
    { order_no: '4200', original_no: null, code: '005930', side: 'buy', side_label: '현금매수', quantity: 1, price: 70000, filled: 0, remaining: 1, source: 'api:k1' },
  ];
  const s = setup(path => (path.startsWith('/api/orders?') ? today(orders) : undefined));
  await s.w.pfOpenBrokerOrder('005930');
  await s.flush();
  const text = s.el('Today').textContent;
  assert.match(text, /이 화면/);
  assert.match(text, /외부 · MTS/);
  assert.match(text, /API/);
  assert.deepEqual([...s.el('Today').querySelectorAll('[data-order-cancel]')].map(button => button.dataset.orderCancel), ['5001', '4200']);
  s.el('Today').querySelector('[data-order-cancel="5001"]').click();
  await s.flush();
  await s.flush();
  const cancel = s.posts().find(call => call.path === '/api/orders/5001/cancel');
  assert.deepEqual(JSON.parse(cancel.options.body), { account_id: 'acc-1' });
  assert.match(s.el('Status').textContent, /5001의 잔량 취소를 보냈습니다/);
  const before = s.calls.filter(call => call.path.startsWith('/api/orders?')).length;
  s.w.dispatchEvent(new s.w.CustomEvent('vi:fill', { detail: { type: 'fill', code: '005930', account_id: 'acc-1' } }));
  await new Promise(resolve => setTimeout(resolve, 900));
  assert.equal(s.calls.filter(call => call.path.startsWith('/api/orders?')).length, before + 1);
  s.el('Close').click();
});

test('연결된 NH 주식 계좌가 없으면 안내만 하고, 딥링크 값은 채우되 보내지 않는다', async () => {
  const empty = setup(undefined, { accounts: [] });
  await empty.w.pfOpenBrokerOrder('005930');
  assert.match(empty.el('Status').textContent, /NH 국내주식 계좌를 연결하면/);
  assert.equal(empty.el('Fields').disabled, true);

  const s = setup();
  await s.w.pfOpenBrokerOrder('005930', { side: 'sell', quantity: '3', price: '70500', accountId: 'acc-2' });
  assert.equal(s.el('Account').value, 'acc-2');
  assert.match(s.el('Env').textContent, /모의계좌/);
  assert.equal(s.el('Price').value, '70500');
  assert.equal(s.el('Quantity').value, '3');
  assert.ok(s.el('Dialog').classList.contains('is-sell'));
  assert.equal(s.posts().length, 0);
  await s.w.pfOpenBrokerOrder('KRX_GOLD');
  assert.match(s.el('Status').textContent, /6자리 코드/);
});

test('계좌를 바꾸면 확인과 수량이 초기화되고 이전 계좌의 늦은 최대수량 응답을 버린다', async () => {
  let finishCapacity;
  const s = setup(path => {
    if (path.startsWith('/api/orders/capacity?')) return new Promise(resolve => { finishCapacity = resolve; });
  });
  await s.w.pfOpenBrokerOrder('0205H0');
  s.input('Quantity', 2);
  s.el('Review').click();
  s.el('Max').click();
  s.el('Account').value = 'acc-2';
  await s.w.pfOrderAccountChanged();
  finishCapacity({ side: 'buy', quantity: 120, cash: 10000000 });
  await s.flush();
  assert.equal(s.el('Account').value, 'acc-2');
  assert.equal(s.el('Quantity').value, '');
  assert.equal(s.el('Submit').hidden, true);
  assert.deepEqual(s.watched.at(-1), ['acc-2', '0205H0']);
  assert.deepEqual(s.posts(), []);
});

test('주문 API 키는 만들 때 한 번만 보여 주고, 이 계좌의 키만 나열하며 폐기할 수 있다', async () => {
  let keys = [{ key_id: 'k1', account_id: 'acc-1', name: '봇', key_hint: 'vio_abcd…', max_order_amount: 1000000, daily_order_limit: 50, created_at: '2026-12-09T10:00:00+09:00', last_used_at: null, revoked_at: null },
    { key_id: 'k2', account_id: 'acc-2', name: '다른 계좌', key_hint: 'vio_zzzz…', max_order_amount: 1000, daily_order_limit: 1, created_at: '2026-12-09T10:00:00+09:00', last_used_at: null, revoked_at: null }];
  const s = setup((path, options) => {
    if (path === '/api/orders/keys' && !options.method) return keys;
    if (path === '/api/orders/keys' && options.method === 'POST') {
      keys = [{ ...keys[0], key_id: 'k3', name: JSON.parse(options.body).name }, ...keys];
      return { key_id: 'k3', key: 'vio_secret-value' };
    }
    if (path === '/api/orders/keys/k1' && options.method === 'DELETE') { keys = keys.map(row => (row.key_id === 'k1' ? { ...row, revoked_at: 'now' } : row)); return { revoked: 'k1' }; }
    return undefined;
  });
  const key = id => s.w.document.getElementById(`pfOrderKeys${id}`);
  await s.w.pfOpenOrderKeys({ account_id: 'acc-1', name: 'NH 주식' });
  assert.equal(key('List').querySelectorAll('li').length, 1);
  assert.match(key('Example').textContent, /https:\/\/example\.test\/api\/orders/);
  key('Name').value = '리밸런싱';
  key('Form').dispatchEvent(new s.w.Event('submit', { cancelable: true }));
  await s.flush();
  await s.flush();
  const created = s.calls.find(call => call.path === '/api/orders/keys' && call.options.method === 'POST');
  assert.deepEqual(JSON.parse(created.options.body), { account_id: 'acc-1', name: '리밸런싱', max_order_amount: 1000000, daily_order_limit: 50 });
  assert.equal(key('Value').value, 'vio_secret-value');
  assert.equal(key('Created').hidden, false);
  assert.ok(!key('List').textContent.includes('vio_secret-value'));
  key('List').querySelector('[data-key-revoke="k1"]').click();
  await s.flush();
  await s.flush();
  assert.match(key('List').textContent, /폐기됨/);
  key('Close').click();
  assert.equal(key('Value').value, '');  // 닫으면 원문 키를 지운다.
});
