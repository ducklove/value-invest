// 주문 진입점 — NH 주식 주문 계좌가 있으면 보유 행에 [주문]이 보여야 한다.
//
// 증권사 연동 계좌·합산 보기(pfAccountNeedsSelection)는 행 버튼이 "계좌별 보기"로
// 바뀌는 메타데이터 모드인데, NH 주문 계좌를 가진 사용자는 항상 이 모드라
// [주문]이 그 분기 밖에 있어야 실제로 보인다 (2026-12-09 "주문 버튼이 안 보인다").

import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { JSDOM, VirtualConsole } from 'jsdom';

const source = name => readFileSync(new URL(`../../static/js/${name}.js`, import.meta.url), 'utf8');
const SCRIPTS = ['portfolio-store', 'portfolio-data', 'portfolio-order', 'portfolio-heat', 'portfolio-render',
  'portfolio-actions', 'portfolio-memo', 'portfolio-pair', 'portfolio-insights', 'portfolio-groups-market'];

function renderRows(t, { needsSelection, hasOrderAccount }) {
  const dom = new JSDOM('<div id="pfSummary"></div><table id="pfTable"><tbody id="pfBody"></tbody><tfoot id="pfFoot"></tfoot></table><div id="pfEmpty"></div><dialog id="pfTradeDialog"></dialog>', {
    runScripts: 'dangerously', url: 'https://app.example.com', pretendToBeVisual: true,
    // portfolio-actions 의 DOMContentLoaded 초기화는 이 하니스에 없는 화면 모듈을 부른다 — 렌더와 무관하므로 조용히.
    virtualConsole: new VirtualConsole(),
  });
  const w = dom.window;
  t.after(() => w.close());
  const errors = [];
  w.addEventListener('error', e => errors.push(e.message));
  const load = name => {
    const script = w.document.createElement('script');
    script.textContent = source(name);
    w.document.body.appendChild(script);
  };
  load('utils');
  w.fmtKrw = n => Math.round(n).toLocaleString('ko-KR');
  w.fmtSignedKrw = n => `${n > 0 ? '+' : ''}${w.fmtKrw(n)}`;
  w._pfRenderColToggles = () => {};
  w._renderSummarySparklines = () => {};
  for (const name of SCRIPTS) load(name);
  w.QuoteManager = { isLive: () => false, isRealtime: () => false, get: () => null };
  w.pfAccountNeedsSelection = () => needsSelection;
  if (hasOrderAccount !== undefined) w.pfHasOrderAccount = () => hasOrderAccount;
  w.PfStore.items = [
    { stock_code: '005930', stock_name: '삼성전자', quantity: 10, avg_price: 900, quote: { price: 1200 } },
    { stock_code: 'AAPL', stock_name: 'Apple', quantity: 1, avg_price: 100, currency: 'USD', quote: { price: 120 } },
    { stock_code: 'CASH_KRW', stock_name: '원화', quantity: 1000, avg_price: 1, currency: 'KRW', quote: { price: 1 } },
  ];
  w.renderPortfolio();
  assert.deepEqual(errors, []);
  const actions = code => w.document.querySelector(`#pfBody tr[data-code="${code}"] .pf-row-actions`);
  return { w, actions };
}

test('NH 연동 계좌·합산 보기(메타데이터 모드)에서도 국내 종목 행에 [주문]이 보인다', t => {
  const { actions } = renderRows(t, { needsSelection: true, hasOrderAccount: true });
  const kr = actions('005930');
  assert.ok(kr.querySelector('.js-pf-order'), '국내 종목은 주문 버튼');
  assert.ok(kr.querySelector('.js-pf-account-detail'), '메타데이터 모드 버튼은 그대로');
  assert.equal(kr.querySelector('.js-pf-trade'), null, '연동 계좌의 수동 매매 기록은 여전히 숨김');
  assert.equal(actions('AAPL').querySelector('.js-pf-order'), null, '해외 종목은 NH 국내 주문 대상이 아니다');
  assert.equal(actions('CASH_KRW').querySelector('.js-pf-order'), null, '현금 행에는 없다');
});

test('수동 계좌 보기에서도 [주문]과 [매매]가 함께 보인다', t => {
  const { actions } = renderRows(t, { needsSelection: false, hasOrderAccount: true });
  const kr = actions('005930');
  assert.ok(kr.querySelector('.js-pf-order'));
  assert.ok(kr.querySelector('.js-pf-trade'));
});

test('NH 주식 주문 계좌가 없으면 [주문]을 그리지 않는다', t => {
  for (const hasOrderAccount of [false, undefined]) {
    const { actions } = renderRows(t, { needsSelection: true, hasOrderAccount });
    assert.equal(actions('005930').querySelector('.js-pf-order'), null);
  }
});
