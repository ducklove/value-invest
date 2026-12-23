import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {JSDOM} from 'jsdom';

const read = path => readFileSync(new URL(`../../static/${path}`, import.meta.url), 'utf8');
const NH = {account_id:'nh', name:'NH 위탁', broker:'namuh'}, MANUAL = {account_id:'kb', name:'KB <수동>', broker:null};
const trade = (extra = {}) => ({date:'2026-12-22', date_basis:'trade', account_id:'nh', account_name:'NH 위탁', source:'broker', side:'buy',
  stock_code:'005930', stock_name:'삼성전자', currency:'KRW', quantity:40, price:1750, amount:70000, fills:2, ...extra});

function setup(responses, rows = [NH, MANUAL]) {
  const dom = new JSDOM(read('index.html'), {url:'https://example.test/portfolio', runScripts:'outside-only'});
  const w = dom.window, calls = [], opened = [];
  w.PfStore = {accountId:'', items:[], edit:{}, manualOrder:{}};
  w.HTMLDialogElement.prototype.showModal = function() { this.open = true; };
  w.HTMLDialogElement.prototype.close = function() { this.open = false; this.dispatchEvent(new w.Event('close')); };
  w.QuoteManager = {};
  w.eval(read('js/utils.js'));
  w.eval(read('js/portfolio-accounts.js') + '\nwindow.PfAccounts = PfAccounts;');
  w.eval(read('js/portfolio-account-overview.js'));
  w.apiFetchJson = async (path, options = {}) => { calls.push([options.method || 'GET', path]); const value = responses[path]; if (value instanceof Error) throw value; return value; };
  w.loadFeatureScripts = async () => {};
  w.pfOpenAccountManager = code => opened.push(['manager', code]);
  w.pfSelectAccount = async id => { w.PfStore.accountId = id; };
  w.pfOpenTrade = () => opened.push(['trade', w.PfStore.accountId]);
  w.pfOpenCashflow = () => opened.push(['cashflow', w.PfStore.accountId]);
  w.pfOpenDistribution = () => opened.push(['distribution', w.PfStore.accountId]);
  w.PfAccounts.rows = rows;
  w.document.dispatchEvent(new w.Event('DOMContentLoaded'));
  const el = id => w.document.getElementById(id);
  const settle = async () => { for (let i = 0; i < 5; i++) await new Promise(resolve => setImmediate(resolve)); };
  const click = async selector => { w.document.querySelector(selector).dispatchEvent(new w.MouseEvent('click', {bubbles:true, cancelable:true})); await settle(); };
  return {w, el, calls, opened, click, settle};
}

test('합산 화면의 매매 기록은 저장된 체결을 보여 준 뒤 최신 체결로 갱신한다', async () => {
  const accounts = [{account_id:'nh', name:'NH 위탁', supported:true}, {account_id:'f', name:'NH-선물', supported:false}];
  const s = setup({'/api/portfolio/overview/trades': {items:[trade()], accounts},
    '/api/portfolio/overview/trades/refresh': {items:[trade({date:'2026-12-23', side:'sell', stock_name:'<b>', fills:1}), trade(),
      trade({side:'exchange', source:'manual', stock_name:'KRW → USD', quantity:null, price:null, amount:1400000, to_currency:'USD', received_amount:1000}),
      trade({date:'2026-12-16', date_basis:'settlement', stock_name:'', stock_code:'GOOGL', currency:'USD', amount:13383.5, price:267.67, quantity:50})],
      accounts, errors:[{account_id:'nh', message:'한도 초과'}]}});
  try {
    await s.click('.js-pf-trade');
    assert.deepEqual(s.calls, [['GET','/api/portfolio/overview/trades'], ['POST','/api/portfolio/overview/trades/refresh']]);
    assert.deepEqual(s.opened, []);
    assert.equal(s.el('pfOverviewDialog').open, true);
    assert.equal(s.el('pfOverviewTitle').textContent, '최근 매매 기록');
    const text = s.el('pfOverviewContent').textContent.replace(/\s+/g, ' ');
    assert.match(text, /매도/); assert.match(text, /40주 × 1,750/); assert.match(text, /주문 2건 합계/);
    assert.match(text, /→ 1,000 USD/); assert.match(text, /GOOGL/); assert.match(text, /결제일 기준/); assert.match(text, /13,383\.5 USD/);
    assert.match(text, /가져오지 않는 연동 계좌: NH-선물/);
    assert.equal(s.el('pfOverviewContent').querySelector('b'), null);
    assert.match(s.el('pfOverviewStatus').textContent, /한도 초과/);
  } finally { s.w.close(); }
});

test('자금 입출금은 계좌별 예수금을, 분배금 출금은 배당 수령을 보여 준다', async () => {
  const s = setup({
    '/api/portfolio/overview/cash': {total_krw:19000, missing_rates:['EUR'], totals:[{currency:'KRW', amount:5000, amount_krw:5000}],
      accounts:[{account_id:'nh', name:'NH 위탁', total_krw:19000, balances:[{currency:'KRW', amount:5000, amount_krw:5000}, {currency:'USD', amount:10.5, amount_krw:14000}, {currency:'EUR', amount:3, amount_krw:null}],
        detail:{today:4000, d2:5000}, sync_error:null}, {account_id:'kb', name:'KB <수동>', total_krw:0, balances:[], detail:null, sync_error:null}]},
    '/api/portfolio/overview/dividends': {as_of:'2026-12-23', has_more:false, month:{net_krw:846, count:2, unconverted:1}, year:{net_krw:1646, count:3, unconverted:0},
      items:[{date:'2026-12-10', account_name:'NH 위탁', source:'broker', stock_code:'AAPL', stock_name:'애플', currency:'USD', gross_amount:10, net_amount:8.5, net_krw:11500, verification:'nh_confirmed'},
        {date:'2026-12-01', account_name:'NH 위탁', source:'broker', stock_code:'005930', stock_name:'삼성전자', currency:'KRW', gross_amount:null, net_amount:null, net_krw:null, verification:'needs_review'}]}});
  try {
    await s.click('.js-pf-cashflow');
    let text = s.el('pfOverviewContent').textContent.replace(/\s+/g, ' ');
    assert.equal(s.el('pfOverviewTitle').textContent, '계좌별 예수금 현황');
    assert.match(text, /합계 19,000원/); assert.match(text, /10\.5 USD14,000원/); assert.match(text, /환율 확인 불가/);
    assert.match(text, /오늘 예수금 4,000원 · D\+2 5,000원/); assert.match(text, /잔액이 없는 계좌: KB <수동>/);
    await s.click('.js-pf-distribution');
    text = s.el('pfOverviewContent').textContent.replace(/\s+/g, ' ');
    assert.equal(s.el('pfOverviewTitle').textContent, '최근 배당금 수령');
    assert.match(text, /12월 세후846원2건 · 원화 미확인 1건 제외/); assert.match(text, /11,500원8\.5 USD/); assert.match(text, /금액 확인 필요/);
    assert.deepEqual(s.calls.map(call => call[0]), ['GET', 'GET']);
  } finally { s.w.close(); }
});

test('직접 기록은 수동 계좌를 고른 뒤 기존 입력 창으로 이어진다', async () => {
  const s = setup({'/api/portfolio/overview/cash': {total_krw:0, missing_rates:[], totals:[], accounts:[]}});
  try {
    await s.click('.js-pf-cashflow');
    assert.deepEqual([...s.el('pfOverviewAccount').options].map(option => option.value), ['kb']);
    s.el('pfOverviewRecordForm').dispatchEvent(new s.w.Event('submit', {bubbles:true, cancelable:true}));
    await s.settle();
    assert.equal(s.el('pfOverviewDialog').open, false);
    assert.deepEqual(s.opened, [['cashflow', 'kb']]);
    // 수동 계좌를 선택한 뒤에는 상단 버튼이 바로 입력 창을 연다.
    assert.ok(!s.w.pfAccountNeedsSelection());
  } finally { s.w.close(); }
});

test('연동 계좌를 선택하면 그 계좌만 보고, 수동 계좌가 없으면 기록 영역을 숨긴다', async () => {
  const s = setup({'/api/portfolio/overview/dividends?account_id=nh': new Error('조회 실패')}, [NH]);
  try {
    s.w.PfStore.accountId = 'nh';
    await s.click('.js-pf-distribution');
    assert.equal(s.el('pfOverviewTitle').textContent, 'NH 위탁 · 최근 배당금 수령');
    assert.equal(s.el('pfOverviewStatus').textContent, '조회 실패');
    assert.equal(s.el('pfOverviewRecord').hidden, true);
  } finally { s.w.close(); }
});

test('닫자마자 다시 열면 늦게 온 close 이벤트가 새 내용을 지우지 않는다', async () => {
  const s = setup({'/api/portfolio/overview/cash': {total_krw:0, missing_rates:[], totals:[], accounts:[]}});
  try {
    await s.click('.js-pf-cashflow');
    s.el('pfOverviewDialog').dispatchEvent(new s.w.Event('close'));
    assert.match(s.el('pfOverviewContent').textContent, /예수금이 있는 계좌가 없습니다/);
  } finally { s.w.close(); }
});

test('닫은 뒤 도착한 응답은 버리고, 종목 추가 버튼은 계속 계좌 관리를 연다', async () => {
  let resolve;
  const s = setup({'/api/portfolio/overview/cash': new Promise(done => { resolve = done; })});
  try {
    await s.click('.js-pf-cashflow');
    s.el('pfOverviewClose').click();
    resolve({total_krw:1, missing_rates:[], totals:[], accounts:[]});
    await s.settle();
    assert.equal(s.el('pfOverviewContent').textContent, '');
    await s.click('#pfAddToggle');
    assert.deepEqual(s.opened, [['manager', undefined]]);
  } finally { s.w.close(); }
});
