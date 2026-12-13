// Mobile vertical movement belongs to the document. Only a sideways panning
// table needs its real thead moved to the viewport's sticky tab boundary.
import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { JSDOM } from "jsdom";

const __dirname = dirname(fileURLToPath(import.meta.url));
const root = join(__dirname, "..", "..");
const read = (...parts) => readFileSync(join(root, ...parts), "utf8");

const UTILS_SRC = read("static", "js", "utils.js");
const STORE_SRC = read("static", "js", "portfolio-store.js");
const SHELL_SRC = read("static", "js", "portfolio-shell.js");

function appendScript(w, source) {
  const script = w.document.createElement("script");
  script.textContent = source;
  w.document.body.appendChild(script);
}


function phoneWindow() {
  const { window: w } = new JSDOM(`<!doctype html><body>
    <div id="portfolioView">
      <div class="pf-account-toolbar"><i id="pfRolloverOpen"></i></div>
      <div class="pf-tab-bar" style="position:sticky">
        <div id="pfQuickActions"><button>매매 기록</button></div>
        <button id="pfFindToggle"></button><button id="pfToolsToggle"></button>
        <div id="pfPhoneTools"><button id="pfOptionsToggle"></button></div>
      </div>
      <div id="pfHoldingsTab"><div id="pfSearchBar"><input id="pfSearchInput"></div>
        <div id="pfTableWrap"><table id="pfTable"><thead><tr><th>종목명</th></tr></thead></table></div>
      </div>
    </div>
  </body>`, { runScripts:'dangerously', url:'https://app.example.com/portfolio' });
  w.matchMedia = () => ({matches:true});
  for (const source of [UTILS_SRC, STORE_SRC, SHELL_SRC]) appendScript(w, source);
  const wrap = w.document.getElementById('pfTableWrap');
  const head = wrap.querySelector('thead');
  const tabs = w.document.querySelector('.pf-tab-bar');
  Object.defineProperty(tabs, 'offsetHeight', {value:44});
  Object.defineProperty(head, 'offsetHeight', {value:32});
  Object.defineProperty(wrap, 'clientWidth', {value:390, configurable:true});
  Object.defineProperty(wrap, 'scrollWidth', {value:390, configurable:true});
  wrap.getBoundingClientRect = () => ({top:-300, height:1500});
  w._pfApplySimpleMode(true);
  return {w, wrap, head, tabs};
}

test('기본 간편 표는 문서에 붙는 머리행을 쓰고 인라인 높이나 이동을 지정하지 않는다', () => {
  const {w,wrap,head} = phoneWindow();
  w.pfSyncTableHeader();
  assert.equal(wrap.style.maxHeight, '');
  assert.equal(wrap.classList.contains('pf-pan-x'), false);
  assert.equal(head.style.transform, '');
  w.close();
});

test('추가 열을 켜면 세로 위치를 보정하고 가로 폰은 탭 높이를 제외한다', () => {
  const {w,wrap,head,tabs} = phoneWindow();
  Object.defineProperty(wrap, 'scrollWidth', {value:560});
  w.pfSyncTableHeader();
  assert.ok(wrap.classList.contains('pf-pan-x'));
  assert.equal(head.style.transform,'translateY(344px)');
  tabs.style.position='relative';
  w.pfSyncTableHeader();
  assert.equal(head.style.transform,'translateY(300px)');
  wrap.getBoundingClientRect = () => ({top:130, height:1500});
  w.pfSyncTableHeader();
  assert.equal(head.style.transform,'');
  w.close();
});

test('일반 표 하단에서 머리행이 표 경계를 벗어나지 않고 숨은 탭에는 변환이 남지 않는다', () => {
  const {w,wrap,head} = phoneWindow();
  w._pfApplySimpleMode(false);
  Object.defineProperty(wrap, 'scrollWidth', {value:700});
  wrap.getBoundingClientRect = () => ({top:-900,height:740});
  w.pfSyncTableHeader();
  assert.equal(head.style.transform,'translateY(708px)');
  Object.defineProperty(wrap, 'clientWidth', {value:0});
  w.pfSyncTableHeader();
  assert.equal(head.style.transform,'');
  assert.equal(wrap.classList.contains('pf-pan-x'),false);
  w.close();
});

test('회전으로 탭을 잃거나 매매 버튼이 복제되지 않는다', () => {
  const {w,tabs} = phoneWindow();
  const button = w.document.querySelector('#pfQuickActions button');
  w.pfActiveTab = 'performance';
  w.pfSwitchTab = () => assert.fail('회전으로 활성 탭이 변경됨');
  w.pfSyncSimpleModeForViewport();
  assert.ok(w.document.querySelector('.pf-account-toolbar').contains(button));
  w.matchMedia = () => ({matches:false});
  w.pfSyncSimpleModeForViewport();
  assert.ok(tabs.contains(button));
  assert.equal(w.document.querySelectorAll('#pfQuickActions').length,1);
  w.close();
});

test('검색을 닫으면 보이지 않는 검색 조건도 지운다', () => {
  const {w} = phoneWindow();
  const field=w.document.getElementById('pfSearchInput');
  w.document.getElementById('pfSearchBar').getBoundingClientRect = () => ({top:200});
  let query='삼성';
  field.value=query;
  field.addEventListener('input', () => {query=field.value;});
  w.pfPhoneSearch(true);
  assert.equal(w.document.activeElement,field);
  w.pfPhoneSearch(false);
  assert.equal(query,'');
  assert.equal(w.document.querySelector('#pfFindToggle').getAttribute('aria-expanded'),'false');
  w.close();
});
