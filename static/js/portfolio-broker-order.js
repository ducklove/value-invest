// NH 국내주식 주문 창 (지연 로드 그룹 'order'). 보유종목 행의 '주문' 버튼과 ?order= 딥링크에서 연다.
// 호가는 서버 공용 소켓의 실시간 호가(quote-manager.js → 'vi:orderbook')를 쓰고, 안 되면 3초마다 조회한다.
// 주문은 '주문 확인' 뒤 전송 버튼을 누른 경우에만 한 번 보낸다. 실패해도 자동으로 다시 보내지 않는다.
// 서버가 전송 직전에 장 시간·가격제한폭·호가단위를 다시 확인한다(services/brokers/stock_orders.py).
// 주문 시장은 통합(SOR)·KRX·NXT. 고르지 않으면 서버가 정한 지금의 기본 시장을 따른다(NXT 프리·애프터 → NXT,
// 정규장 → SOR, 동시호가 → KRX). 호가창과 실시간 호가도 고른 시장 기준이다.
// 같은 파일에 다른 프로젝트용 '주문 API 키' 관리 창이 있다(계좌 관리의 NH 주식 계좌 카드에서 연다).
// 전역 의존(utils.js): apiFetchJson, escapeHtml. 선택 의존: PfStore, QuoteManager.
const PF_ORDER_POLL_MS = 3000;
const PF_ORDER_LIVE_CHECK_MS = 10000;
const PF_ORDER_STALE_MS = 60000;
const PF_ORDER_WS_GRACE_MS = 4000;
const PF_ORDER_SIDE = { buy: '매수', sell: '매도' };
const PF_ORDER_STATE = { sending: '전송 중', accepted: '접수', rejected: '거절', unknown: '접수 여부 미확인', cancelled: '취소' };
const PF_ORDER_FEED = { live: '실시간 호가', connecting: '실시간 연결 중', polling: '3초마다 조회', idle: '' };
const PF_ORDER_CODE = /^[0-9][0-9A-Z]{5}$/;
const PF_ORDER_VENUES = ['SOR', 'KRX', 'NXT'];
const PF_ORDER_VENUE_HELP = { SOR: 'KRX·NXT 중 유리한 시장으로 자동 주문', KRX: '한국거래소', NXT: '넥스트레이드' };

const PfOrder = {
  code: null, name: null, accounts: null, accountId: null, book: null, side: 'buy', mode: 'normal', capacity: null,
  venue: null, venueChosen: false, venues: null,
  pending: null, busy: false, generation: 0, feed: 'idle', wsAt: 0, restAt: 0, pollTimer: null, todayTimer: null, priceTouched: false,
};
const PfOrderKeys = { account: null, busy: false };
const _pfOrdEl = id => document.getElementById(`pfOrder${id}`);

function _pfOrdNum(value, digits = 0) {
  const number = Number(value);
  return value === null || value === undefined || value === '' || !Number.isFinite(number) ? '—' : number.toLocaleString('ko-KR', { maximumFractionDigits: digits });
}

function _pfOrdStatus(text) { _pfOrdEl('Status').textContent = text || ''; }

// KRX 호가단위(2023년 개편). ETF·ETN은 2,000원 이상이면 5원.
function pfOrderTick(price, etf = false) {
  const p = Number(price) || 0;
  if (p < 2000) return 1;
  if (etf) return 5;
  if (p < 5000) return 5;
  if (p < 20000) return 10;
  if (p < 50000) return 50;
  if (p < 200000) return 100;
  if (p < 500000) return 500;
  return 1000;
}

function _pfOrdAccount() { return (PfOrder.accounts || []).find(row => row.account_id === PfOrder.accountId) || null; }

function _pfOrdType() { return _pfOrdEl('Form').querySelector('input[name="pfOrderType"]:checked')?.value || 'limit'; }

function _pfOrdCurrentPrice() {
  const item = typeof PfStore !== 'undefined' ? PfStore.items.find(row => row.stock_code === PfOrder.code) : null;
  const live = Number(item?.quote?.price);
  return Number.isFinite(live) && live > 0 && !item.quote._stale ? live : Number(PfOrder.book?.price) || null;
}

function _pfOrdClearConfirm() {
  PfOrder.pending = null;
  _pfOrdEl('Confirm').innerHTML = '';
  _pfOrdEl('Submit').hidden = true;
}

function _pfOrdBest(side) {
  // 매수는 매도 1호가, 매도는 매수 1호가에 바로 체결된다.
  const levels = side === 'buy' ? PfOrder.book?.asks : PfOrder.book?.bids;
  return levels?.length ? Number(levels[0][0]) : _pfOrdCurrentPrice();
}

async function pfOpenBrokerOrder(code, options = {}) {
  PfOrder.generation += 1;
  const generation = PfOrder.generation;
  PfOrder.code = String(code || '').trim().toUpperCase();
  const item = typeof PfStore !== 'undefined' ? PfStore.items.find(row => row.stock_code === PfOrder.code) : null;
  PfOrder.name = options.name || item?.stock_name || PfOrder.code;
  PfOrder.book = PfOrder.capacity = PfOrder.venues = null;
  PfOrder.venueChosen = PF_ORDER_VENUES.includes(options.venue);
  PfOrder.venue = PfOrder.venueChosen ? options.venue : null;
  PfOrder.feed = 'idle';
  PfOrder.wsAt = PfOrder.restAt = 0;
  PfOrder.priceTouched = Number(options.price) > 0;
  _pfOrdClearConfirm();
  _pfOrdEl('Title').textContent = `${PfOrder.name} 주문`;
  _pfOrdEl('Code').textContent = PfOrder.code;
  _pfOrdEl('Book').innerHTML = '';
  _pfOrdEl('Quote').textContent = '';
  _pfOrdEl('Totals').textContent = '';
  _pfOrdEl('Today').innerHTML = '';
  _pfOrdEl('Capacity').textContent = '';
  _pfOrdEl('Venues').innerHTML = '';
  _pfOrdEl('VenueNote').textContent = '';
  _pfOrdEl('Quantity').value = Number.isInteger(Number(options.quantity)) && Number(options.quantity) > 0 ? String(Number(options.quantity)) : '';
  _pfOrdEl('Price').value = PfOrder.priceTouched ? String(Number(options.price)) : '';
  _pfOrdEl('Form').querySelector('input[name="pfOrderType"][value="limit"]').checked = true;
  _pfOrdEl('Form').querySelector('input[name="pfOrderType"][value="market"]').disabled = false;
  pfOrderSetMode(options.mode === 'algo' ? 'algo' : options.mode === 'switch' ? 'switch' : 'normal', { silent: true });
  pfOrderSetSide(options.side === 'sell' ? 'sell' : 'buy', { keepPrice: true, silent: true });
  pfOrderTypeChanged();
  _pfOrdEl('Fields').disabled = true;
  pfOrderRenderFeed();
  const dialog = _pfOrdEl('Dialog');
  if (!dialog.open) dialog.showModal();
  if (!PF_ORDER_CODE.test(PfOrder.code)) { _pfOrdStatus('국내 상장 종목(6자리 코드)만 주문할 수 있습니다.'); return; }
  _pfOrdStatus('주문 가능한 NH 계좌와 호가를 불러오고 있습니다…');
  try {
    const accounts = await apiFetchJson('/api/orders/accounts', { errorMessage: '주문 가능한 계좌를 불러오지 못했습니다.' });
    if (generation !== PfOrder.generation) return;
    PfOrder.accounts = accounts;
    if (!PfOrder.accounts.length) {
      PfOrder.accounts = null;
      _pfOrdStatus('NH 국내주식 계좌를 연결하면 주문할 수 있습니다. 계좌 관리에서 NH 계좌를 연동하세요.');
      return;
    }
    PfOrder.accountId = pfOrderPickAccount(options.accountId);
    pfOrderRenderAccounts();
    await pfOrderLoadBook();
    if (generation !== PfOrder.generation) return;
    _pfOrdEl('Fields').disabled = false;
    _pfOrdStatus('');
    pfOrderStartFeed();
    pfOrderLoadToday();
    if (typeof pfAlgoOrderOnOpen === 'function') pfAlgoOrderOnOpen();
    if (typeof pfAlgoSwitchOnOpen === 'function') pfAlgoSwitchOnOpen();
  } catch (error) {
    if (generation === PfOrder.generation) _pfOrdStatus(error.message);
  }
}

function pfOrderPickAccount(preferred) {
  const ids = (PfOrder.accounts || []).map(row => row.account_id);
  if (preferred && ids.includes(preferred)) return preferred;
  if (PfOrder.accountId && ids.includes(PfOrder.accountId)) return PfOrder.accountId;
  const store = typeof PfStore !== 'undefined' ? PfStore : null;
  if (store?.accountId && ids.includes(store.accountId)) return store.accountId;
  // 합산 화면에서는 이 종목을 가진 계좌를 먼저 고른다.
  const item = store?.items.find(row => row.stock_code === PfOrder.code);
  const held = item?.account_positions?.find(position => ids.includes(position.account_id) && Number(position.quantity) > 0);
  return held?.account_id || ids[0] || null;
}

function pfOrderRenderAccounts() {
  const select = _pfOrdEl('Account');
  select.innerHTML = (PfOrder.accounts || []).map(row => `<option value="${escapeHtml(row.account_id)}">${escapeHtml(row.name)} · ${escapeHtml(row.account_mask || '')}${row.environment === 'mock' ? ' · 모의' : ''}</option>`).join('');
  select.value = PfOrder.accountId || '';
  const account = _pfOrdAccount();
  const live = account?.environment === 'live';
  _pfOrdEl('Env').innerHTML = account ? `<span class="pf-order-env${live ? ' is-live' : ''}">${live ? '실계좌' : '모의계좌'}</span>` : '';
}

async function pfOrderAccountChanged() {
  const select = _pfOrdEl('Account');
  if (PfOrder.busy) {
    select.value = PfOrder.accountId;
    return;
  }
  const accountId = select.value;
  pfOrderStopFeed();
  if (typeof QuoteManager !== 'undefined') QuoteManager.watchOrderbook(null, null);
  await pfOpenBrokerOrder(PfOrder.code, { accountId, name: PfOrder.name, side: PfOrder.side, mode: PfOrder.mode,
    venue: PfOrder.venueChosen ? PfOrder.venue : undefined });
}

async function pfOrderLoadBook() {
  const generation = PfOrder.generation;
  const params = new URLSearchParams({ account_id: PfOrder.accountId, code: PfOrder.code });
  const requested = PfOrder.venueChosen ? PfOrder.venue : null;
  if (requested) params.set('venue', requested);
  const data = await apiFetchJson(`/api/orders/book?${params}`, { errorMessage: '호가를 불러오지 못했습니다.' });
  // 응답을 기다리는 사이 다른 시장을 골랐으면 버린다.
  if (generation !== PfOrder.generation || (PfOrder.venueChosen ? PfOrder.venue : null) !== requested) return;
  PfOrder.restAt = Date.now();
  // 기본 시장을 따르는 중 시간대가 바뀌면(예: 15:20 SOR → KRX 동시호가) 호가와 실시간 구독을 그 시장으로 옮긴다.
  const venueChanged = !!PfOrder.venue && data.venue !== PfOrder.venue;
  PfOrder.venue = data.venue || 'KRX';
  PfOrder.venues = data.venues || null;
  pfOrderRenderVenues();
  if (venueChanged && PfOrder.feed !== 'idle') pfOrderStartFeed();
  // 실시간 호가를 받는 중이면 잔량은 소켓 값을 유지하고 가격 범위·현재가만 갱신한다.
  const keepLive = !venueChanged && PfOrder.feed === 'live' && PfOrder.book && PfOrder.wsAt > PfOrder.restAt - PF_ORDER_STALE_MS;
  PfOrder.book = keepLive ? { ...data, asks: PfOrder.book.asks, bids: PfOrder.book.bids, total_ask: PfOrder.book.total_ask,
    total_bid: PfOrder.book.total_bid, book_time: PfOrder.book.book_time } : data;
  if (data.name && PfOrder.name === PfOrder.code) {
    PfOrder.name = data.name;
    _pfOrdEl('Title').textContent = `${data.name} 주문`;
  }
  if (!PfOrder.priceTouched && !_pfOrdEl('Price').value) {
    const best = _pfOrdBest(PfOrder.side);
    if (best) _pfOrdEl('Price').value = String(best);
  }
  pfOrderRenderBook();
  pfOrderRenderAmount();
}

function _pfOrdVenueInfo(venue = PfOrder.venue) { return PfOrder.venues?.venues?.[venue] || null; }

function pfOrderRenderVenues() {
  const plan = PfOrder.venues;
  const host = _pfOrdEl('Venues');
  if (!plan?.venues) { host.innerHTML = ''; _pfOrdEl('VenueNote').textContent = ''; return; }
  host.innerHTML = PF_ORDER_VENUES.map(venue => {
    const info = plan.venues[venue] || {};
    const selected = venue === PfOrder.venue;
    const reason = !info.listed ? 'NXT에서 거래하지 않는 종목' : !info.open ? `접수 시간 ${info.hours}` : PF_ORDER_VENUE_HELP[venue];
    return `<button type="button" data-order-venue="${venue}" aria-pressed="${selected}"${!selected && (!info.listed || !info.open) ? ' disabled' : ''}`
      + ` title="${escapeHtml(reason)}">${escapeHtml(info.label || venue)}</button>`;
  }).join('');
  const info = _pfOrdVenueInfo();
  const note = !plan.default && !info?.open ? '지금은 주문 접수 시간이 아닙니다.'
    : info && !info.open ? `${info.label} 접수 시간(${info.hours})이 아닙니다.`
    : info ? [info.label, info.session, info.limit_only ? '지정가만' : PF_ORDER_VENUE_HELP[PfOrder.venue]].filter(Boolean).join(' · ') : '';
  _pfOrdEl('VenueNote').textContent = note + (!plan.nxt_listed ? ' · NXT 미거래 종목' : '');
  pfOrderApplyVenueLimits();
}

// NXT 프리·애프터마켓은 지정가만 받는다.
function pfOrderApplyVenueLimits() {
  const market = _pfOrdEl('Form').querySelector('input[name="pfOrderType"][value="market"]');
  const limitOnly = !!_pfOrdVenueInfo()?.limit_only;
  market.disabled = limitOnly;
  if (limitOnly && market.checked) {
    _pfOrdEl('Form').querySelector('input[name="pfOrderType"][value="limit"]').checked = true;
    pfOrderTypeChanged();
  }
}

async function pfOrderSetVenue(venue) {
  if (!PF_ORDER_VENUES.includes(venue) || PfOrder.busy || venue === PfOrder.venue) return;
  PfOrder.venue = venue;
  PfOrder.venueChosen = true;
  // 이전 시장의 잔량을 새 시장 호가로 착각하지 않게 비운다.
  PfOrder.book = null;
  PfOrder.wsAt = 0;
  _pfOrdClearConfirm();
  pfOrderRenderVenues();
  _pfOrdStatus(`${_pfOrdVenueInfo()?.label || venue} 호가를 불러오고 있습니다…`);
  try {
    await pfOrderLoadBook();
    _pfOrdStatus('');
    pfOrderStartFeed();
  } catch (error) {
    _pfOrdStatus(error.message);
  }
}

function _pfOrdDirection(price) {
  const previous = Number(PfOrder.book?.previous_close);
  if (!previous || !price) return '';
  return price > previous ? ' is-up' : price < previous ? ' is-down' : '';
}

function _pfOrdChange(price) {
  const previous = Number(PfOrder.book?.previous_close);
  if (!previous || !price) return '';
  const pct = (price / previous - 1) * 100;
  return `${pct > 0 ? '+' : ''}${pct.toFixed(2)}%`;
}

function pfOrderRenderBook() {
  const book = PfOrder.book;
  if (!book) return;
  const asks = (book.asks || []).slice(0, 10);
  const bids = (book.bids || []).slice(0, 10);
  const max = Math.max(1, ...asks.map(level => Number(level[1]) || 0), ...bids.map(level => Number(level[1]) || 0));
  const current = _pfOrdCurrentPrice();
  const size = (quantity, kind) => `<td class="pf-order-size is-${kind}"><span class="pf-order-bar" style="width:${Math.round((Number(quantity) || 0) / max * 100)}%"></span><span class="pf-order-size-num">${_pfOrdNum(quantity)}</span></td>`;
  const price = value => `<td class="pf-order-level${_pfOrdDirection(value)}${Number(value) === current ? ' is-current' : ''}"><button type="button" data-order-price="${Number(value)}">${_pfOrdNum(value)}<small>${_pfOrdChange(value)}</small></button></td>`;
  const askRows = asks.slice().reverse().map(([value, quantity]) => `<tr class="is-ask">${size(quantity, 'ask')}${price(value)}<td></td></tr>`);
  const bidRows = bids.map(([value, quantity]) => `<tr class="is-bid"><td></td>${price(value)}${size(quantity, 'bid')}</tr>`);
  _pfOrdEl('Book').innerHTML = askRows.length || bidRows.length ? askRows.concat(bidRows).join('')
    : '<tr><td colspan="3" class="pf-trade-help">호가가 없습니다. 장 시작 전이거나 거래가 정지된 종목일 수 있습니다.</td></tr>';
  _pfOrdEl('Quote').innerHTML = `현재가 <strong class="${_pfOrdDirection(current).trim()}">${_pfOrdNum(current)}</strong> ${escapeHtml(_pfOrdChange(current))}`
    + ` · 상한 ${_pfOrdNum(book.upper)} · 하한 ${_pfOrdNum(book.lower)}${book.etf ? ' · ETF·ETN' : ''}`;
  _pfOrdEl('Totals').textContent = `매도잔량 ${_pfOrdNum(book.total_ask)} · 매수잔량 ${_pfOrdNum(book.total_bid)}${book.book_time ? ' · ' + book.book_time : ''}`;
}

function pfOrderRenderFeed() {
  const el = _pfOrdEl('Feed');
  el.textContent = PF_ORDER_FEED[PfOrder.feed] || '';
  el.dataset.state = PfOrder.feed;
}

function pfOrderStopFeed() {
  clearTimeout(PfOrder.pollTimer);
  PfOrder.pollTimer = null;
}

function pfOrderStartFeed() {
  pfOrderStopFeed();
  const requested = typeof QuoteManager !== 'undefined' && QuoteManager.watchOrderbook(PfOrder.accountId, PfOrder.code, PfOrder.venue || 'KRX');
  PfOrder.feed = requested ? 'connecting' : 'polling';
  pfOrderRenderFeed();
  _pfOrdSchedule(requested ? PF_ORDER_WS_GRACE_MS : PF_ORDER_POLL_MS);
}

function _pfOrdSchedule(ms) {
  clearTimeout(PfOrder.pollTimer);
  PfOrder.pollTimer = setTimeout(pfOrderPoll, ms);
}

async function pfOrderPoll() {
  PfOrder.pollTimer = null;
  const generation = PfOrder.generation;
  if (!_pfOrdEl('Dialog').open) return;
  if (PfOrder.feed === 'connecting') { PfOrder.feed = 'polling'; pfOrderRenderFeed(); }
  const quiet = Date.now() - Math.max(PfOrder.wsAt, PfOrder.restAt);
  // 실시간 호가는 바뀔 때만 오므로 조용한 종목은 1분에 한 번만 조회로 확인한다.
  const due = PfOrder.feed === 'live' ? quiet >= PF_ORDER_STALE_MS : true;
  if (due && document.visibilityState !== 'hidden' && !PfOrder.busy) {
    try { await pfOrderLoadBook(); } catch (_) { /* 다음 주기에 다시 조회 */ }
  }
  if (generation === PfOrder.generation && _pfOrdEl('Dialog').open) {
    _pfOrdSchedule(PfOrder.feed === 'live' ? PF_ORDER_LIVE_CHECK_MS : PF_ORDER_POLL_MS);
  }
}

function pfOrderOnBook(tick) {
  if (!tick || !_pfOrdEl('Dialog').open || tick.code !== PfOrder.code || !PfOrder.book) return;
  if ((tick.venue || 'KRX') !== (PfOrder.venue || 'KRX')) return;
  PfOrder.wsAt = Date.now();
  if (PfOrder.feed !== 'live') { PfOrder.feed = 'live'; pfOrderRenderFeed(); }
  PfOrder.book = { ...PfOrder.book, asks: tick.asks || [], bids: tick.bids || [], total_ask: tick.total_ask ?? PfOrder.book.total_ask,
    total_bid: tick.total_bid ?? PfOrder.book.total_bid, book_time: tick.book_time || PfOrder.book.book_time, source: 'ws' };
  pfOrderRenderBook();
}

function pfOrderOnBookStatus(status) {
  if (!status || !_pfOrdEl('Dialog').open || status.code !== PfOrder.code) return;
  if (status.venue && status.venue !== (PfOrder.venue || 'KRX')) return;
  if (status.state === 'live') {
    PfOrder.feed = 'live';
    PfOrder.wsAt = Math.max(PfOrder.wsAt, PfOrder.restAt);
  } else if (status.state === 'unavailable') {
    PfOrder.feed = 'polling';
    _pfOrdSchedule(PF_ORDER_POLL_MS);
  }
  pfOrderRenderFeed();
}

function pfOrderOnFill(fill) {
  if (!fill || !_pfOrdEl('Dialog').open || fill.code !== PfOrder.code) return;
  if (fill.account_id && fill.account_id !== PfOrder.accountId) return;
  PfOrder.capacity = null;
  clearTimeout(PfOrder.todayTimer);
  PfOrder.todayTimer = setTimeout(() => pfOrderLoadToday(true), 800);
}

function pfOrderSetMode(mode, { silent = false } = {}) {
  const algoAvailable = typeof pfAlgoOrderSetMode === 'function';
  const switchAvailable = typeof pfAlgoSwitchSetMode === 'function';
  PfOrder.mode = mode === 'algo' && algoAvailable ? 'algo'
    : mode === 'switch' && switchAvailable ? 'switch'
    : 'normal';
  const modes = _pfOrdEl('Modes');
  if (modes) {
    for (const button of modes.querySelectorAll('[data-order-mode]')) {
      button.setAttribute('aria-pressed', String(button.dataset.orderMode === PfOrder.mode));
    }
  }
  const isNormal = PfOrder.mode === 'normal';
  const isAlgo = PfOrder.mode === 'algo';
  const isSwitch = PfOrder.mode === 'switch';
  if (_pfOrdEl('Sides')) _pfOrdEl('Sides').hidden = isSwitch;
  if (_pfOrdEl('NormalFields')) _pfOrdEl('NormalFields').hidden = !isNormal;
  if (_pfOrdEl('AlgoFields')) _pfOrdEl('AlgoFields').hidden = !isAlgo;
  if (_pfOrdEl('SwitchFields')) _pfOrdEl('SwitchFields').hidden = !isSwitch;
  if (_pfOrdEl('Today')) _pfOrdEl('Today').hidden = !isNormal;
  if (_pfOrdEl('AlgoList')) _pfOrdEl('AlgoList').hidden = !isAlgo;
  if (_pfOrdEl('SwitchList')) _pfOrdEl('SwitchList').hidden = !isSwitch;
  if (!isAlgo && _pfOrdEl('AlgoConfirm')) { _pfOrdEl('AlgoConfirm').innerHTML = ''; _pfOrdEl('AlgoConfirm').hidden = true; }
  if (!isAlgo && _pfOrdEl('AlgoSubmit')) _pfOrdEl('AlgoSubmit').hidden = true;
  if (!isSwitch && _pfOrdEl('SwitchConfirm')) { _pfOrdEl('SwitchConfirm').innerHTML = ''; _pfOrdEl('SwitchConfirm').hidden = true; }
  if (!isSwitch && _pfOrdEl('SwitchSubmit')) _pfOrdEl('SwitchSubmit').hidden = true;
  if (!isNormal) _pfOrdClearConfirm();
  if (!silent) {
    _pfOrdStatus('');
    if (algoAvailable) pfAlgoOrderSetMode(PfOrder.mode);
    if (switchAvailable) pfAlgoSwitchSetMode(PfOrder.mode);
  }
}

function pfOrderSetSide(side, { keepPrice = false, silent = false } = {}) {
  PfOrder.side = side === 'sell' ? 'sell' : 'buy';
  for (const button of _pfOrdEl('Sides').querySelectorAll('[data-order-side]')) {
    button.setAttribute('aria-pressed', String(button.dataset.orderSide === PfOrder.side));
  }
  const dialog = _pfOrdEl('Dialog');
  dialog.classList.toggle('is-buy', PfOrder.side === 'buy');
  dialog.classList.toggle('is-sell', PfOrder.side === 'sell');
  _pfOrdEl('Review').textContent = `${PF_ORDER_SIDE[PfOrder.side]} 주문 확인`;
  PfOrder.capacity = null;
  _pfOrdEl('Capacity').textContent = '';
  if (!keepPrice && !PfOrder.priceTouched) {
    const best = _pfOrdBest(PfOrder.side);
    if (best) _pfOrdEl('Price').value = String(best);
  }
  _pfOrdClearConfirm();
  pfOrderRenderAmount();
  if (!silent && typeof pfAlgoOrderOnSideChange === 'function') pfAlgoOrderOnSideChange(PfOrder.side);
}

function pfOrderTypeChanged() {
  const market = _pfOrdType() === 'market';
  for (const el of [_pfOrdEl('Price'), ..._pfOrdEl('Form').querySelectorAll('[data-order-step]')]) el.disabled = market;
  _pfOrdEl('PriceLabel').classList.toggle('is-disabled', market);
  _pfOrdClearConfirm();
  pfOrderRenderAmount();
}

function pfOrderStep(direction) {
  const book = PfOrder.book || {};
  let price = Number(_pfOrdEl('Price').value) || _pfOrdBest(PfOrder.side) || 0;
  if (!price) return;
  if (direction > 0) {
    const tick = pfOrderTick(price, book.etf);
    price = price % tick ? Math.ceil(price / tick) * tick : price + tick;
  } else {
    const tick = pfOrderTick(Math.max(1, price - 1), book.etf);
    price = price % tick ? Math.floor(price / tick) * tick : price - tick;
  }
  if (book.upper) price = Math.min(price, Number(book.upper));
  if (book.lower) price = Math.max(price, Number(book.lower));
  if (price <= 0) return;
  PfOrder.priceTouched = true;
  _pfOrdEl('Price').value = String(price);
  _pfOrdClearConfirm();
  pfOrderRenderAmount();
}

function pfOrderPickPrice(price) {
  if (!Number.isFinite(price) || price <= 0) return;
  if (PfOrder.mode === 'algo') {
    if (typeof pfAlgoOrderPickPrice === 'function') pfAlgoOrderPickPrice(price);
    return;
  }
  if (PfOrder.mode === 'switch') return;
  _pfOrdEl('Form').querySelector('input[name="pfOrderType"][value="limit"]').checked = true;
  pfOrderTypeChanged();
  PfOrder.priceTouched = true;
  _pfOrdEl('Price').value = String(price);
  pfOrderRenderAmount();
}

function _pfOrdAmount(quantity, price) {
  const book = PfOrder.book || {};
  if (!Number.isFinite(quantity) || quantity <= 0) return null;
  if (price) return quantity * price;
  // 시장가 매수는 상한가까지 체결될 수 있어 상한가로 잡는다.
  const reference = PfOrder.side === 'buy' ? Number(book.upper) : _pfOrdCurrentPrice();
  return reference ? quantity * reference : null;
}

function pfOrderRenderAmount() {
  const quantity = Number(_pfOrdEl('Quantity').value);
  const market = _pfOrdType() === 'market';
  const amount = _pfOrdAmount(quantity, market ? null : Number(_pfOrdEl('Price').value));
  _pfOrdEl('Amount').textContent = amount === null ? '' : market && PfOrder.side === 'buy'
    ? `최대 ${_pfOrdNum(amount)}원 (상한가 기준)` : `${market ? '약 ' : ''}${_pfOrdNum(amount)}원`;
}

async function pfOrderLoadCapacity() {
  const generation = PfOrder.generation;
  const market = _pfOrdType() === 'market';
  const params = new URLSearchParams({ account_id: PfOrder.accountId, code: PfOrder.code, side: PfOrder.side });
  const price = Number(_pfOrdEl('Price').value);
  if (PfOrder.side === 'buy' && !market && price > 0) params.set('price', String(price));
  _pfOrdEl('Capacity').textContent = '주문 가능 수량을 조회하고 있습니다…';
  try {
    const capacity = await apiFetchJson(`/api/orders/capacity?${params}`, { errorMessage: '주문 가능 수량을 조회하지 못했습니다.' });
    if (generation !== PfOrder.generation) return;
    PfOrder.capacity = capacity;
    _pfOrdEl('Capacity').textContent = capacity.side === 'sell'
      ? `매도 가능 ${_pfOrdNum(capacity.quantity)}주 (보유 ${_pfOrdNum(capacity.held)}주)`
      : `매수 가능 ${_pfOrdNum(capacity.quantity)}주 · 주문 가능 현금 ${_pfOrdNum(capacity.cash)}원`;
    if (capacity.quantity > 0) {
      _pfOrdEl('Quantity').value = String(capacity.quantity);
      _pfOrdClearConfirm();
      pfOrderRenderAmount();
    }
  } catch (error) {
    if (generation === PfOrder.generation) _pfOrdEl('Capacity').textContent = error.message;
  }
}

function pfOrderRequest() {
  const account = _pfOrdAccount();
  if (!account) throw new Error('주문할 계좌를 선택해 주세요.');
  const quantity = Number(_pfOrdEl('Quantity').value);
  if (!Number.isInteger(quantity) || quantity < 1 || quantity > 1000000) throw new Error('수량은 1주 이상의 정수로 입력해 주세요.');
  const orderType = _pfOrdType();
  const venue = PfOrder.venue || 'KRX';
  const info = _pfOrdVenueInfo(venue);
  if (info && !info.open) throw new Error(`${info.label} 주문 접수 시간(${info.hours})이 아닙니다.`);
  if (info?.limit_only && orderType === 'market') throw new Error(`${info.label} ${info.session || ''}에서는 지정가만 주문할 수 있습니다.`);
  let price = null;
  if (orderType === 'limit') {
    price = Number(_pfOrdEl('Price').value);
    if (!Number.isFinite(price) || price <= 0) throw new Error('주문 가격을 입력해 주세요.');
    const book = PfOrder.book || {};
    if (book.upper && price > Number(book.upper)) throw new Error(`상한가 ${_pfOrdNum(book.upper)}원보다 높게 주문할 수 없습니다.`);
    if (book.lower && price < Number(book.lower)) throw new Error(`하한가 ${_pfOrdNum(book.lower)}원보다 낮게 주문할 수 없습니다.`);
    const tick = pfOrderTick(price, book.etf);
    if (price % tick) throw new Error(`호가단위(${_pfOrdNum(tick)}원)에 맞는 가격을 입력해 주세요.`);
  }
  const nonce = `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
  return { account_id: account.account_id, code: PfOrder.code, side: PfOrder.side, order_type: orderType, quantity, price,
    venue, environment: account.environment, client_order_id: `hub-${nonce}` };
}

function pfOrderReview(event) {
  event?.preventDefault();
  if (PfOrder.mode === 'algo') {
    if (typeof pfAlgoOrderReview === 'function') pfAlgoOrderReview();
    return;
  }
  if (PfOrder.mode === 'switch') {
    if (typeof pfAlgoSwitchReview === 'function') pfAlgoSwitchReview();
    return;
  }
  try {
    const request = pfOrderRequest();
    const account = _pfOrdAccount();
    const live = account.environment === 'live';
    const side = PF_ORDER_SIDE[request.side];
    const amount = _pfOrdAmount(request.quantity, request.price);
    const capacity = PfOrder.capacity?.side === request.side ? PfOrder.capacity : null;
    const venueInfo = _pfOrdVenueInfo(request.venue);
    const venueText = [venueInfo?.label || request.venue, venueInfo?.session].filter(Boolean).join(' ');
    const warning = capacity && request.quantity > capacity.quantity
      ? `<p class="pf-order-warning">조회한 ${side} 가능 수량(${_pfOrdNum(capacity.quantity)}주)보다 많습니다. NH가 거절할 수 있습니다.</p>` : '';
    PfOrder.pending = request;
    _pfOrdEl('Confirm').innerHTML = `<p><span class="pf-order-env${live ? ' is-live' : ''}">${live ? '실계좌' : '모의계좌'}</span> ${escapeHtml(account.name)} · ${escapeHtml(account.account_mask || '')}</p>`
      + `<p class="pf-order-confirm-line is-${request.side}"><strong>${escapeHtml(PfOrder.name)} ${side}</strong> ${_pfOrdNum(request.quantity)}주 · `
      + `${request.order_type === 'market' ? '시장가' : `지정가 ${_pfOrdNum(request.price)}원`}</p>`
      + `<p class="pf-trade-help">주문 시장 <strong>${escapeHtml(venueText)}</strong> · ${request.order_type === 'market' && request.side === 'buy' ? '최대 ' : '예상 '}금액 ${_pfOrdNum(amount)}원 · 수수료·세금 별도 · 당일 주문</p>${warning}`;
    const submit = _pfOrdEl('Submit');
    submit.hidden = false;
    submit.className = `pf-add-btn pf-order-submit is-${request.side}`;
    submit.textContent = `${live ? '실계좌' : '모의계좌'} ${side} 주문 전송`;
    submit.scrollIntoView?.({ block: 'nearest' });
    _pfOrdStatus('');
  } catch (error) {
    _pfOrdClearConfirm();
    _pfOrdStatus(error.message);
  }
}

function _pfOrdResultText(result) {
  const side = PF_ORDER_SIDE[result.side] || '';
  if (result.state === 'accepted') return `${side} 주문이 접수되었습니다 · 주문번호 ${result.broker_order_no}${result.replayed ? ' (이미 보낸 주문)' : ''}`;
  if (result.state === 'unknown') return 'NH 응답을 받지 못해 접수 여부를 확인하지 못했습니다. 다시 보내기 전에 아래 오늘 주문과 NH 주문내역을 확인하세요.';
  return result.message || PF_ORDER_STATE[result.state] || result.state;
}

async function pfOrderSubmit() {
  const request = PfOrder.pending;
  if (!request || PfOrder.busy) return;
  PfOrder.busy = true;
  PfOrder.pending = null;
  const button = _pfOrdEl('Submit');
  button.disabled = true;
  _pfOrdStatus('주문을 보내고 있습니다…');
  try {
    const result = await apiFetchJson('/api/orders', { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(request), timeoutMs: 30000, errorMessage: '주문을 보내지 못했습니다.' });
    _pfOrdClearConfirm();
    _pfOrdStatus(_pfOrdResultText(result));
  } catch (error) {
    _pfOrdClearConfirm();
    const unsure = !error.status || error.status >= 500;
    _pfOrdStatus(unsure ? `${error.message} 같은 주문을 다시 보내기 전에 아래 오늘 주문을 확인하세요.` : error.message);
  } finally {
    PfOrder.busy = false;
    button.disabled = false;
    PfOrder.capacity = null;
    _pfOrdEl('Capacity').textContent = '';
  }
  await pfOrderLoadToday(true);
}

function _pfOrdSource(row) {
  if (row.source === 'hub') return '이 화면';
  if (String(row.source || '').startsWith('api:')) return 'API';
  return `외부${row.media ? ' · ' + escapeHtml(row.media) : ''}`;
}

async function pfOrderLoadToday(refresh = false) {
  const generation = PfOrder.generation;
  if (!PfOrder.accountId || !PfOrder.code) return;
  const params = new URLSearchParams({ account_id: PfOrder.accountId, code: PfOrder.code });
  if (refresh) params.set('refresh', 'true');
  try {
    const data = await apiFetchJson(`/api/orders?${params}`, { timeoutMs: 30000, errorMessage: '오늘 주문을 불러오지 못했습니다.' });
    if (generation === PfOrder.generation) pfOrderRenderToday(data);
  } catch (error) {
    if (generation === PfOrder.generation) _pfOrdEl('Today').innerHTML = `<h3>오늘 주문</h3><p class="pf-trade-help">${escapeHtml(error.message)}</p>`;
  }
}

function pfOrderRenderToday(data) {
  const orders = data.orders || [];
  const unconfirmed = data.unconfirmed || [];
  if (!orders.length && !unconfirmed.length) {
    _pfOrdEl('Today').innerHTML = '<h3>오늘 주문</h3><p class="pf-trade-help">이 종목의 오늘 주문이 없습니다. MTS·HTS 주문도 여기에 함께 보입니다.</p>';
    return;
  }
  const rows = orders.map(row => {
    const side = PF_ORDER_SIDE[row.side] || escapeHtml(row.side_label || '');
    const note = row.rejected ? `거부 · ${escapeHtml(row.rejected)}` : row.original_no ? `정정·취소 · 원주문 ${escapeHtml(row.original_no)}` : '';
    const cancel = row.remaining > 0 && !row.original_no && !row.rejected
      ? `<button type="button" data-order-cancel="${escapeHtml(row.order_no)}">잔량 취소</button>` : '';
    return `<tr><td class="${row.side ? 'is-' + escapeHtml(row.side) : ''}">${side}</td><td>${escapeHtml(row.market || '')}</td><td>${_pfOrdNum(row.quantity)}주</td>`
      + `<td>${row.price ? _pfOrdNum(row.price) : escapeHtml(row.price_type || '시장가')}</td>`
      + `<td>${_pfOrdNum(row.filled)}주${row.avg_price ? '@' + _pfOrdNum(row.avg_price, 2) : ''}</td><td>${_pfOrdNum(row.remaining)}주</td>`
      + `<td><span class="pf-order-source">${_pfOrdSource(row)}</span>${note ? `<small>${note}</small>` : ''}</td><td>${escapeHtml(row.order_no)}</td><td>${cancel}</td></tr>`;
  }).join('');
  const pending = unconfirmed.map(row => `<li>${PF_ORDER_SIDE[row.side] || ''}${row.venue ? ' ' + escapeHtml(row.venue) : ''} ${_pfOrdNum(row.quantity)}주 ${row.price ? _pfOrdNum(row.price) + '원' : '시장가'}`
    + ` · <strong>${escapeHtml(PF_ORDER_STATE[row.state] || row.state)}</strong>${row.message ? ' · ' + escapeHtml(row.message) : ''}</li>`).join('');
  _pfOrdEl('Today').innerHTML = '<h3>오늘 주문</h3>'
    + (rows ? `<div class="pf-derivative-table-wrap"><table class="pf-order-today-table"><thead><tr><th>구분</th><th>시장</th><th>주문</th><th>가격</th><th>체결</th><th>미체결</th><th>출처</th><th>주문번호</th><th></th></tr></thead><tbody>${rows}</tbody></table></div>` : '')
    + (pending ? `<p class="pf-trade-help">증권사 주문번호가 없는 주문</p><ul class="pf-order-unconfirmed">${pending}</ul>` : '');
}

async function pfOrderCancel(orderNo, button) {
  if (PfOrder.busy) return;
  if (!confirm(`주문번호 ${orderNo}의 미체결 잔량을 모두 취소할까요?`)) return;
  PfOrder.busy = true;
  button.disabled = true;
  _pfOrdStatus('취소 주문을 보내고 있습니다…');
  try {
    await apiFetchJson(`/api/orders/${encodeURIComponent(orderNo)}/cancel`, { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ account_id: PfOrder.accountId }), timeoutMs: 30000, errorMessage: '취소 주문을 보내지 못했습니다.' });
    _pfOrdStatus(`주문번호 ${orderNo}의 잔량 취소를 보냈습니다.`);
  } catch (error) {
    _pfOrdStatus(error.message);
  } finally {
    PfOrder.busy = false;
    button.disabled = false;
  }
  await pfOrderLoadToday(true);
}

function pfOrderCleanup() {
  PfOrder.generation += 1;
  pfOrderStopFeed();
  clearTimeout(PfOrder.todayTimer);
  PfOrder.feed = 'idle';
  if (typeof QuoteManager !== 'undefined') QuoteManager.watchOrderbook(null, null);
  if (typeof pfAlgoOrderCleanup === 'function') pfAlgoOrderCleanup();
  if (typeof pfAlgoSwitchCleanup === 'function') pfAlgoSwitchCleanup();
}

function pfCloseBrokerOrder() {
  pfOrderCleanup();
  const dialog = _pfOrdEl('Dialog');
  if (dialog.open) dialog.close();
}

// ---- 주문 API 키 (다른 프로젝트용) ------------------------------------------------

const _pfKeyEl = id => document.getElementById(`pfOrderKeys${id}`);

async function pfOpenOrderKeys(account) {
  PfOrderKeys.account = account;
  _pfKeyEl('Title').textContent = `${account.name} · 주문 API 키`;
  _pfKeyEl('Created').hidden = true;
  _pfKeyEl('Value').value = '';
  _pfKeyEl('Status').textContent = '';
  _pfKeyEl('Example').textContent = `curl -X POST ${location.origin}/api/orders \\\n  -H "Authorization: Bearer <키>" -H "Content-Type: application/json" \\\n`
    + '  -d \'{"code":"005930","side":"buy","order_type":"limit","quantity":1,"price":70000,"client_order_id":"my-bot-0001"}\'';
  const dialog = _pfKeyEl('Dialog');
  if (!dialog.open) dialog.showModal();
  await pfOrderKeysLoad();
}

async function pfOrderKeysLoad() {
  try {
    const rows = (await apiFetchJson('/api/orders/keys', { errorMessage: '주문 API 키를 불러오지 못했습니다.' }))
      .filter(row => row.account_id === PfOrderKeys.account?.account_id);
    _pfKeyEl('List').innerHTML = rows.length ? `<ul>${rows.map(row => {
      const used = row.last_used_at ? `최근 사용 ${escapeHtml(new Date(row.last_used_at).toLocaleString('ko-KR'))}` : '사용 기록 없음';
      return `<li class="${row.revoked_at ? 'is-revoked' : ''}"><strong>${escapeHtml(row.name)}</strong> <code>${escapeHtml(row.key_hint)}</code>`
        + `<small>주문당 ${_pfOrdNum(row.max_order_amount)}원 · 하루 ${_pfOrdNum(row.daily_order_limit)}건 · ${used}${row.revoked_at ? ' · 폐기됨' : ''}</small>`
        + `${row.revoked_at ? '' : `<button type="button" data-key-revoke="${escapeHtml(row.key_id)}">폐기</button>`}</li>`;
    }).join('')}</ul>` : '<p class="pf-trade-help">이 계좌의 주문 API 키가 없습니다.</p>';
  } catch (error) {
    _pfKeyEl('Status').textContent = error.message;
  }
}

async function pfOrderKeysCreate(event) {
  event.preventDefault();
  if (PfOrderKeys.busy || !PfOrderKeys.account) return;
  const body = { account_id: PfOrderKeys.account.account_id, name: _pfKeyEl('Name').value.trim(),
    max_order_amount: Math.round(Number(_pfKeyEl('MaxAmount').value)), daily_order_limit: Math.round(Number(_pfKeyEl('DailyLimit').value)) };
  PfOrderKeys.busy = true;
  _pfKeyEl('Create').disabled = true;
  try {
    const created = await apiFetchJson('/api/orders/keys', { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body), errorMessage: '주문 API 키를 만들지 못했습니다.' });
    _pfKeyEl('Value').value = created.key;
    _pfKeyEl('Created').hidden = false;
    _pfKeyEl('Status').textContent = '키는 지금 한 번만 보여 줍니다. 안전한 곳에 복사해 두세요.';
    _pfKeyEl('Name').value = '';
    await pfOrderKeysLoad();
  } catch (error) {
    _pfKeyEl('Status').textContent = error.message;
  } finally {
    PfOrderKeys.busy = false;
    _pfKeyEl('Create').disabled = false;
  }
}

async function pfOrderKeysRevoke(keyId, button) {
  if (PfOrderKeys.busy || !confirm('이 키를 폐기할까요? 이 키를 쓰는 프로그램은 더 이상 주문할 수 없습니다.')) return;
  PfOrderKeys.busy = true;
  button.disabled = true;
  try {
    await apiFetchJson(`/api/orders/keys/${encodeURIComponent(keyId)}`, { method: 'DELETE', errorMessage: '키를 폐기하지 못했습니다.' });
    _pfKeyEl('Status').textContent = '키를 폐기했습니다.';
    await pfOrderKeysLoad();
  } catch (error) {
    _pfKeyEl('Status').textContent = error.message;
  } finally {
    PfOrderKeys.busy = false;
  }
}

async function pfOrderKeysCopy() {
  const value = _pfKeyEl('Value').value;
  if (!value) return;
  try {
    await navigator.clipboard.writeText(value);
    _pfKeyEl('Status').textContent = '키를 복사했습니다.';
  } catch (_) {
    _pfKeyEl('Value').select();
    _pfKeyEl('Status').textContent = '자동 복사가 막혀 있습니다. 선택된 키를 직접 복사하세요.';
  }
}

// ---- 이벤트 연결 (지연 로드 시 한 번) ----------------------------------------------

_pfOrdEl('Close').addEventListener('click', pfCloseBrokerOrder);
_pfOrdEl('Dialog').addEventListener('close', pfOrderCleanup);
_pfOrdEl('Account').addEventListener('change', pfOrderAccountChanged);
_pfOrdEl('Form').addEventListener('submit', pfOrderReview);
_pfOrdEl('Form').addEventListener('change', event => { if (event.target.name === 'pfOrderType') pfOrderTypeChanged(); });
_pfOrdEl('Form').addEventListener('input', event => {
  if (PfOrder.mode === 'algo' || PfOrder.mode === 'switch') return;
  if (event.target.id === 'pfOrderPrice') PfOrder.priceTouched = true;
  _pfOrdClearConfirm();
  pfOrderRenderAmount();
});
_pfOrdEl('Max').addEventListener('click', pfOrderLoadCapacity);
_pfOrdEl('Submit').addEventListener('click', pfOrderSubmit);
_pfOrdEl('Dialog').addEventListener('click', event => {
  const jump = event.target.closest('[data-order-jump]');
  if (jump) {
    const dialog = _pfOrdEl('Dialog');
    const section = jump.dataset.orderJump;
    if (section === 'account') dialog.scrollTop = 0;
    else {
      const target = section === 'form' ? _pfOrdEl('Form') : dialog.querySelector('.pf-order-today:not([hidden])');
      target?.scrollIntoView({ block: 'start' });
    }
    return;
  }
  const mode = event.target.closest('[data-order-mode]');
  if (mode) { pfOrderSetMode(mode.dataset.orderMode); return; }
  const side = event.target.closest('[data-order-side]');
  if (side) { pfOrderSetSide(side.dataset.orderSide); return; }
  const venue = event.target.closest('[data-order-venue]');
  if (venue) { pfOrderSetVenue(venue.dataset.orderVenue); return; }
  const step = event.target.closest('[data-order-step]');
  if (step) { pfOrderStep(Number(step.dataset.orderStep)); return; }
  const level = event.target.closest('[data-order-price]');
  if (level) { pfOrderPickPrice(Number(level.dataset.orderPrice)); return; }
  const cancel = event.target.closest('[data-order-cancel]');
  if (cancel) pfOrderCancel(cancel.dataset.orderCancel, cancel);
});
window.addEventListener('vi:orderbook', event => pfOrderOnBook(event.detail));
window.addEventListener('vi:orderbook_status', event => pfOrderOnBookStatus(event.detail));
window.addEventListener('vi:fill', event => pfOrderOnFill(event.detail));

if (_pfKeyEl('Dialog')) {
  _pfKeyEl('Close').addEventListener('click', () => _pfKeyEl('Dialog').close());
  _pfKeyEl('Form').addEventListener('submit', pfOrderKeysCreate);
  _pfKeyEl('Copy').addEventListener('click', pfOrderKeysCopy);
  _pfKeyEl('Dialog').addEventListener('close', () => { _pfKeyEl('Value').value = ''; _pfKeyEl('Created').hidden = true; });
  _pfKeyEl('List').addEventListener('click', event => {
    const revoke = event.target.closest('[data-key-revoke]');
    if (revoke) pfOrderKeysRevoke(revoke.dataset.keyRevoke, revoke);
  });
}
