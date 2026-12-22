// jsdom behavior test for static/js/portfolio-alerts.js.
//
// 조건 알림 모달의 순수 렌더링/매핑 로직(폼 생성, 채널 행 렌더, 규칙 목록 라벨,
// 카테고리→{alert_type,scope} 매핑)을 실제 소스를 브라우저와 같은 순서로 올려
// 검증한다. fetch 가 필요한 비동기 로딩은 백엔드 통합 테스트가 담당한다.

import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { JSDOM } from "jsdom";

const __dirname = dirname(fileURLToPath(import.meta.url));
const root = join(__dirname, "..", "..");
const read = (...parts) => readFileSync(join(root, ...parts), "utf8");

const SOURCES = [
  read("static", "app-config.js"),
  read("static", "js", "utils.js"),
  read("static", "js", "portfolio-store.js"),
  read("static", "js", "portfolio-alerts.js"),
];

const MODAL_HTML = `
  <div class="pf-modal-overlay" id="pfAlertsModal" style="display:none;">
    <div class="pf-modal-body">
      <button class="pf-alert-help-toggle" onclick="pfAlertsToggleHelp()" aria-expanded="false">연결 방법 ▾</button>
      <div class="pf-alert-help" id="pfAlertHelp" hidden></div>
      <div class="pf-alert-channels" id="pfAlertChannels"></div>
      <div class="pf-alert-form" id="pfAlertForm"></div>
      <div class="pf-alert-list" id="pfAlertList"></div>
    </div>
  </div>`;

// pfAlertCalendarSummary/econCalSection are omitted from MODAL_HTML above so the
// existing pfOpenAlerts() test keeps its no-fetch DOM untouched (the function
// no-ops when the element is missing). The calendar-summary tests below build
// their own DOM that includes both.
const MODAL_HTML_WITH_CALENDAR = `
  ${MODAL_HTML}
  <div id="pfAlertCalendarSummary"></div>
  <section id="econCalSection"></section>`;

function loadAlertsWithCalendar(items = []) {
  const dom = new JSDOM(`<!doctype html><html><body>${MODAL_HTML_WITH_CALENDAR}</body></html>`, {
    runScripts: "dangerously",
    url: "https://app.example.com/",
  });
  const { window } = dom;
  window.fetch = () => Promise.reject(new Error("no fetch in test"));
  for (const src of SOURCES) {
    const script = window.document.createElement("script");
    script.textContent = src;
    window.document.body.appendChild(script);
  }
  window.PfStore.items = items;
  return window;
}

function loadAlerts(items = []) {
  const dom = new JSDOM(`<!doctype html><html><body>${MODAL_HTML}</body></html>`, {
    runScripts: "dangerously",
    url: "https://app.example.com/",
  });
  const { window } = dom;
  window.fetch = () => Promise.reject(new Error("no fetch in test"));
  for (const src of SOURCES) {
    const script = window.document.createElement("script");
    script.textContent = src;
    window.document.body.appendChild(script);
  }
  window.PfStore.items = items;
  return window;
}

const SAMSUNG = { stock_code: "005930", stock_name: "삼성전자", quote: { price: 72000 } };

test("pfFmtNum 은 utils.js fmtNum 에 위임하고 빈 값/비수치는 '-' 가드한다", () => {
  const w = loadAlerts();
  assert.equal(w.pfFmtNum(70000), "70,000");
  assert.equal(w.pfFmtNum(2.5), "2.5");
  assert.equal(w.pfFmtNum(0), "0");
  assert.equal(w.pfFmtNum("72000"), "72,000");
  // fmtNum 을 그대로 쓰면 ''->'0', 'abc'->'NaN' 이 되므로 가드가 '-' 를 유지한다.
  assert.equal(w.pfFmtNum(null), "-");
  assert.equal(w.pfFmtNum(undefined), "-");
  assert.equal(w.pfFmtNum(""), "-");
  assert.equal(w.pfFmtNum("abc"), "-");
  // 위임 계약: 유효 숫자는 공용 fmtNum 과 결과가 항상 같다.
  assert.equal(w.pfFmtNum(1234567.5), w.fmtNum(1234567.5));
});

test("카테고리 -> {alert_type} 매핑", () => {
  const w = loadAlerts();
  // {...} 로 현재 realm 객체로 복사해 cross-realm prototype 차이 회피.
  assert.deepEqual({ ...w.pfAlertsBuildType("price", "above") }, { alert_type: "price_above" });
  assert.deepEqual({ ...w.pfAlertsBuildType("target", "above") }, { alert_type: "target_reached" });
  assert.deepEqual({ ...w.pfAlertsBuildType("limit", "above") }, { alert_type: "limit_reached" });
  assert.deepEqual({ ...w.pfAlertsBuildType("dailyAbs", "above") }, { alert_type: "daily_change_abs" });
  assert.deepEqual({ ...w.pfAlertsBuildType("disclosureAll", "above") }, { alert_type: "disclosure_new_all" });
  assert.deepEqual({ ...w.pfAlertsBuildType("reportAll", "above") }, { alert_type: "report_new_all" });
  assert.deepEqual({ ...w.pfAlertsBuildType("nav", "above") }, { alert_type: "nav_above" });
  assert.deepEqual({ ...w.pfAlertsBuildType("daily", "below") }, { alert_type: "daily_change_below" });
});

test("포트폴리오 모달 카테고리에 '종목 지정가' 생성 옵션이 없다 (종목 분석 화면으로 이동)", () => {
  const w = loadAlerts([SAMSUNG]);
  w.pfAlertsSetCategory("target");
  const html = w.document.getElementById("pfAlertForm").innerHTML;
  assert.ok(!html.includes(">종목 지정가</option>"), "지정가 생성 옵션 제거됨");
});

test("폼에 중요 알림 체크박스가 있다", () => {
  const w = loadAlerts([SAMSUNG]);
  w.pfAlertsSetCategory("price");
  const html = w.document.getElementById("pfAlertForm").innerHTML;
  assert.ok(html.includes('id="pfAlertImportant"'), "중요 체크박스 존재");
});

test("목표가 도달(전체) 폼: 종목 선택·임계값 모두 없음", () => {
  const w = loadAlerts([SAMSUNG]);
  w.pfAlertsSetCategory("target");
  const html = w.document.getElementById("pfAlertForm").innerHTML;
  assert.ok(!html.includes('id="pfAlertStock"'), "전체 대상이라 종목 선택 없음");
  assert.ok(!html.includes('id="pfAlertThreshold"'), "임계값 입력 없음");
  assert.match(html, /목표가/);
});

test("종목 일간 등락률(전체) 폼: 종목 없이 ±% 입력만", () => {
  const w = loadAlerts([SAMSUNG]);
  w.pfAlertsSetCategory("dailyAbs");
  const html = w.document.getElementById("pfAlertForm").innerHTML;
  assert.ok(!html.includes('id="pfAlertStock"'), "전체 대상이라 종목 선택 없음");
  assert.ok(html.includes('id="pfAlertThreshold"'));
});

test("상하한가 도달(전체) 폼: 종목 선택·임계값 모두 없음", () => {
  const w = loadAlerts([SAMSUNG]);
  w.pfAlertsSetCategory("limit");
  const html = w.document.getElementById("pfAlertForm").innerHTML;
  assert.ok(!html.includes('id="pfAlertStock"'), "전체 대상이라 종목 선택 없음");
  assert.ok(!html.includes('id="pfAlertThreshold"'), "임계값 입력 없음");
  assert.match(html, /상한가/);
});

test("총평가액 폼: 종목 선택 없음", () => {
  const w = loadAlerts([SAMSUNG]);
  w.pfAlertsSetCategory("nav");
  const html = w.document.getElementById("pfAlertForm").innerHTML;
  assert.ok(!html.includes('id="pfAlertStock"'));
  assert.ok(html.includes('id="pfAlertThreshold"'));
});

test("채널: 텔레그램 연결됨 행 + 카카오 등록 폼", () => {
  const w = loadAlerts();
  w.PfAlerts.channels = {
    telegram: { connected: true, enabled: true, username: "mybot" },
    kakao: { connected: false, redirect_uri: "https://x.test/api/notifications/kakao/callback" },
    daily_briefing: {
      enabled: true,
      custom_instructions: "환율 영향부터",
      max_custom_instructions_chars: 1200,
      briefings: [
        {
          kind: "morning",
          name: "모닝 브리핑",
          schedule_label: "월~토 07:30",
          description: "개장 전",
          enabled: true,
          custom_instructions: "환율 영향부터",
          max_custom_instructions_chars: 1200,
        },
        {
          kind: "market_close",
          name: "클로징 브리핑",
          schedule_label: "평일 15:35",
          description: "장마감",
          enabled: false,
          custom_instructions: "",
          max_custom_instructions_chars: 1200,
        },
        {
          kind: "night",
          name: "나이트 브리핑",
          schedule_label: "평일 20:40",
          description: "밤",
          enabled: false,
          custom_instructions: "",
          max_custom_instructions_chars: 1200,
        },
      ],
    },
  };
  w.pfAlertsRenderChannels();
  const html = w.document.getElementById("pfAlertChannels").innerHTML;
  assert.match(html, /텔레그램/);
  assert.match(html, /테스트/);                 // 텔레그램 연결됨 -> 테스트 버튼
  assert.ok(html.includes('id="pfKkKey"'));     // 카카오 미연결 -> REST 키 입력
  assert.match(html, /kakao\/callback/);        // Redirect URI 안내
  assert.match(html, /모닝 브리핑/);
  assert.match(html, /클로징 브리핑/);
  assert.match(html, /나이트 브리핑/);
  assert.match(html, /테스트 발송/);
  assert.equal(w.document.getElementById("pfBriefingInstructions").value, "환율 영향부터");
  assert.ok(w.document.getElementById("pfBriefingInstructions_market_close"));
  assert.ok(w.document.getElementById("pfBriefingInstructions_night"));
});

test("텔레그램 미연결 행은 봇 토큰 등록 폼을 보인다", () => {
  const w = loadAlerts();
  w.PfAlerts.channels = {
    telegram: { connected: false },
    kakao: { connected: false, redirect_uri: "https://x.test/cb" },
  };
  w.pfAlertsRenderChannels();
  const html = w.document.getElementById("pfAlertChannels").innerHTML;
  assert.ok(html.includes('id="pfTgToken"'), "봇 토큰 입력");
  assert.ok(html.includes('id="pfTgChat"'), "chat_id 입력");
});

test("규칙 목록: 블랭킷/포트폴리오 라벨", () => {
  const w = loadAlerts([SAMSUNG]);
  w.PfAlerts.alerts = [
    { id: 1, alert_type: "target_reached", scope: "all_stocks", threshold: 0, enabled: 1, armed: 1, note: "" },
    { id: 2, alert_type: "daily_change_abs", scope: "all_stocks", threshold: 5, enabled: 1, armed: 1, note: "" },
    { id: 3, alert_type: "daily_change_above", scope: "portfolio", threshold: 3, enabled: 1, armed: 0, note: "" },
    { id: 4, alert_type: "limit_reached", scope: "all_stocks", threshold: 0, enabled: 1, armed: 1, note: "" },
  ];
  w.pfAlertsRenderList();
  const html = w.document.getElementById("pfAlertList").innerHTML;
  assert.match(html, /보유 전 종목 — 목표가 도달 시/);
  assert.match(html, /보유 전 종목 — 일간 등락률 ±5% 이상/);
  assert.match(html, /포트폴리오 일간 등락률/);
  assert.match(html, /보유 전 종목 — 상한가·하한가 도달 시/);
});

test("규칙 목록: 총평가액 라벨에는 원 suffix가 없다", () => {
  const w = loadAlerts([SAMSUNG]);
  w.PfAlerts.alerts = [
    { id: 9, alert_type: "nav_above", scope: "portfolio", threshold: 100000000, enabled: 1, armed: 1, note: "" },
  ];
  w.pfAlertsRenderList();
  const html = w.document.getElementById("pfAlertList").innerHTML;
  assert.match(html, /총평가액 100,000,000 이상/);
  assert.doesNotMatch(html, /100,000,000원/);
});

test("카테고리에 신규 공시/리포트(전체) 옵션 + 목록 라벨", () => {
  const w = loadAlerts([SAMSUNG]);
  w.pfAlertsSetCategory("target");
  const formHtml = w.document.getElementById("pfAlertForm").innerHTML;
  assert.match(formHtml, /신규 공시 \(전체\)/);
  assert.match(formHtml, /신규 리포트 \(전체\)/);
  w.PfAlerts.alerts = [
    { id: 5, alert_type: "disclosure_new_all", scope: "all_stocks", threshold: 0, enabled: 1, armed: 1, note: "" },
    { id: 6, alert_type: "report_new_all", scope: "all_stocks", threshold: 0, enabled: 1, armed: 1, note: "" },
  ];
  w.pfAlertsRenderList();
  const listHtml = w.document.getElementById("pfAlertList").innerHTML;
  assert.match(listHtml, /보유 전 종목 — 신규 공시 시/);
  assert.match(listHtml, /보유 전 종목 — 신규 리포트 시/);
});

test("규칙 목록: 중요 규칙은 배지·강조 카드·별 토글을 보인다", () => {
  const w = loadAlerts([SAMSUNG]);
  w.PfAlerts.alerts = [
    { id: 1, alert_type: "price_above", scope: "stock", stock_code: "005930", threshold: 72000, enabled: 1, armed: 1, note: "", important: 1 },
    { id: 2, alert_type: "nav_above", scope: "portfolio", threshold: 1000, enabled: 1, armed: 1, note: "", important: 0 },
  ];
  w.pfAlertsRenderList();
  const html = w.document.getElementById("pfAlertList").innerHTML;
  assert.match(html, /🚨 중요/);                                // 중요 배지
  assert.match(html, /class="pf-alert-rule\s+important"/);      // 카드 강조 클래스
  assert.match(html, /pfAlertsToggleImportant\(1, false\)/);    // 중요 → 해제 토글
  assert.match(html, /pfAlertsToggleImportant\(2, true\)/);     // 일반 → 중요 토글
});

test("pfOpenAlerts 는 모달을 표시한다", () => {
  const w = loadAlerts();
  w.pfOpenAlerts();
  assert.equal(w.document.getElementById("pfAlertsModal").style.display, "flex");
});

test("연결 방법 안내는 토글로 열고 닫힌다", () => {
  const w = loadAlerts();
  const help = w.document.getElementById("pfAlertHelp");
  const btn = w.document.querySelector(".pf-alert-help-toggle");
  assert.ok(help.hasAttribute("hidden"), "초기엔 숨김");
  w.pfAlertsToggleHelp();
  assert.ok(!help.hasAttribute("hidden"), "토글 후 표시");
  assert.equal(btn.getAttribute("aria-expanded"), "true");
  w.pfAlertsToggleHelp();
  assert.ok(help.hasAttribute("hidden"), "다시 토글하면 숨김");
});

// 경제캘린더 결과 알림 (UX 감사 P2⑧) — 서버가 event_id만 저장해 제목/일자를
// 여기서 나열할 수 없으므로, 구독 수 요약 + 캘린더 섹션으로 바로가기만 제공한다.

test("경제캘린더 구독이 있으면 건수와 바로가기 버튼을 보여준다", async () => {
  const w = loadAlertsWithCalendar();
  w.apiFetch = async (path) => {
    assert.equal(path, "/api/notifications/calendar");
    return { ok: true, json: async () => ({ event_ids: ["us-cpi-2026-08", "kr-bok-rate-2026-08"] }) };
  };
  await w.pfAlertsLoadCalendarSummary();
  const html = w.document.getElementById("pfAlertCalendarSummary").innerHTML;
  assert.match(html, /<strong>2<\/strong>건/);
  assert.match(html, /경제 캘린더에서 확인/);
});

test("경제캘린더 구독이 없으면 안내 문구를 보여준다", async () => {
  const w = loadAlertsWithCalendar();
  w.apiFetch = async () => ({ ok: true, json: async () => ({ event_ids: [] }) });
  await w.pfAlertsLoadCalendarSummary();
  const html = w.document.getElementById("pfAlertCalendarSummary").innerHTML;
  assert.match(html, /구독 중인 경제지표 결과 알림이 없습니다/);
});

test('경제캘린더 자동 조건도 알림 설정 요약에 표시한다', async () => {
  const w = loadAlertsWithCalendar();
  w.apiFetch = async () => ({ ok: true, json: async () => ({ event_ids: ['manual'], automatic_event_ids: ['auto'], rules: [{country: 'us'}] }) });
  await w.pfAlertsLoadCalendarSummary();
  const html = w.document.getElementById('pfAlertCalendarSummary').innerHTML;
  assert.match(html, /국가별 조건 <strong>1<\/strong>개/);
  assert.match(html, /대기 <strong>2<\/strong>건/);
});

test("경제캘린더 구독 조회 실패 시 오류 문구로 대체된다 (throw 하지 않음)", async () => {
  const w = loadAlertsWithCalendar();
  w.apiFetch = async () => { throw new Error("network down"); };
  await assert.doesNotReject(w.pfAlertsLoadCalendarSummary());
  assert.match(w.document.getElementById("pfAlertCalendarSummary").textContent, /불러오지 못했습니다/);
});

test("pfAlertsGoToCalendar 는 알림 모달을 닫고 투자정보 탭의 캘린더 섹션으로 스크롤한다", () => {
  const w = loadAlertsWithCalendar();
  w.document.getElementById("pfAlertsModal").style.display = "flex";
  const switchViewCalls = [];
  w.switchView = (view) => switchViewCalls.push(view);
  let scrolledInto = false;
  w.document.getElementById("econCalSection").scrollIntoView = () => { scrolledInto = true; };
  // jsdom doesn't implement requestAnimationFrame by default; run callbacks immediately.
  const rafCallbacks = [];
  w.requestAnimationFrame = (cb) => rafCallbacks.push(cb);

  w.pfAlertsGoToCalendar();

  assert.equal(w.document.getElementById("pfAlertsModal").style.display, "none");
  assert.deepEqual(switchViewCalls, ["investing"]);
  assert.equal(rafCallbacks.length, 1);
  rafCallbacks[0]();
  assert.ok(scrolledInto, "econCalSection.scrollIntoView should have been called");
});

test("pfOpenAlerts 는 경제캘린더 구독 요약도 함께 불러온다", async () => {
  const w = loadAlertsWithCalendar();
  let called = false;
  w.apiFetch = async (path) => {
    if (path === "/api/notifications/calendar") called = true;
    return { ok: true, json: async () => ({ event_ids: [] }) };
  };
  w.pfOpenAlerts();
  await new Promise((r) => setTimeout(r, 0));
  assert.equal(called, true);
});

function quietHoursForm(settings = { enabled: true, start: '21:00', end: '08:00', mode: 'skip' }) {
  const w = loadAlerts();
  const container = w.document.createElement('div');
  container.id = 'pfAlertQuietHours';
  w.document.body.appendChild(container);
  w.pfAlertsRenderQuietHours(settings);
  return w;
}

test('알림 시간 설정을 읽고 제한 해제 시 시간 입력을 비활성화한다', async () => {
  const w = quietHoursForm();
  w.apiFetchJson = async (path) => {
    assert.equal(path, '/api/notifications/quiet-hours');
    return { enabled: true, start: '23:15', end: '07:30', mode: 'defer' };
  };
  await w.pfAlertsLoadQuietHours();
  assert.equal(w.document.getElementById('pfQuietStart').value, '23:15');
  assert.equal(w.document.getElementById('pfQuietEnd').value, '07:30');
  assert.equal(w.document.getElementById('pfQuietMode').value, 'defer');
  w.document.getElementById('pfQuietEnabled').checked = false;
  w.pfAlertsToggleQuietHours();
  assert.equal(w.document.getElementById('pfQuietFields').disabled, true);
});

test('선택한 시간·처리 방법과 제한 해제 상태를 저장한다', async () => {
  const w = quietHoursForm();
  w.document.getElementById('pfQuietStart').value = '22:45';
  w.document.getElementById('pfQuietMode').value = 'defer';
  w.document.getElementById('pfQuietEnabled').checked = false;
  let requests = 0;
  w.apiFetchJson = async (path, options) => {
    requests += 1;
    assert.equal(path, '/api/notifications/quiet-hours');
    assert.equal(options.method, 'PUT');
    assert.deepEqual(JSON.parse(options.body), { enabled: false, start: '22:45', end: '08:00', mode: 'defer' });
    return JSON.parse(options.body);
  };
  await w.pfAlertsSaveQuietHours();
  assert.equal(requests, 1);
  assert.equal(w.document.getElementById('pfQuietStatus').textContent, '저장했습니다.');
  assert.equal(w.document.getElementById('pfQuietSave').disabled, false);
});

test('시작·종료가 같으면 요청하지 않고 안내한다', async () => {
  const w = quietHoursForm();
  w.document.getElementById('pfQuietEnd').value = '21:00';
  w.apiFetchJson = async () => assert.fail('invalid settings must not be saved');
  await w.pfAlertsSaveQuietHours();
  assert.match(w.document.getElementById('pfQuietStatus').textContent, /다르게/);
});

test('저장 실패 시 입력을 보존하고 다시 저장할 수 있다', async () => {
  const w = quietHoursForm();
  w.document.getElementById('pfQuietMode').value = 'defer';
  w.apiFetchJson = async () => { throw new Error('저장 실패'); };
  await w.pfAlertsSaveQuietHours();
  assert.equal(w.document.getElementById('pfQuietStatus').textContent, '저장 실패');
  assert.equal(w.document.getElementById('pfQuietMode').value, 'defer');
  assert.equal(w.document.getElementById('pfQuietSave').disabled, false);
});

test('조회 실패 시 기본값으로 덮어쓰는 대신 재시도 버튼을 보여준다', async () => {
  const w = quietHoursForm();
  w.apiFetchJson = async () => { throw new Error('network'); };
  await w.pfAlertsLoadQuietHours();
  assert.equal(w.document.getElementById('pfQuietSave'), null);
  assert.match(w.document.getElementById('pfAlertQuietHours').textContent, /다시 시도/);
});

test("AI 분석 옵션은 가격 변동 알림 폼에만 나오고 payload 에 실린다", async () => {
  const w = loadAlerts();
  for (const cat of ["target", "limit", "dailyAbs", "nav", "daily"]) {
    w.pfAlertsSetCategory(cat);
    assert.ok(w.document.getElementById("pfAlertAi"), cat);
  }
  for (const cat of ["disclosureAll", "reportAll"]) {
    w.pfAlertsSetCategory(cat);
    assert.equal(w.document.getElementById("pfAlertAi"), null, cat);
  }
  const bodies = [];
  w.apiNotificationsFetchJson = async (_path, options = {}) => {
    if (options.body) bodies.push(JSON.parse(options.body));
    return [];
  };
  w.pfAlertsSetCategory("dailyAbs");
  w.document.getElementById("pfAlertThreshold").value = "5";
  w.document.getElementById("pfAlertAi").checked = true;
  await w.pfAlertsSubmit();
  assert.equal(bodies[0].alert_type, "daily_change_abs");
  assert.equal(bodies[0].ai_analysis, true);
  assert.equal(w.document.getElementById("pfAlertAi").checked, false);
});

test("규칙 목록에서 AI 분석을 켜고 끄며, 지원하지 않는 유형에는 버튼이 없다", async () => {
  const w = loadAlerts();
  const requests = [];
  w.pfAlertsApi = async (path, options = {}) => { requests.push([path, JSON.parse(options.body)]); };
  w.apiNotificationsFetchJson = async () => [
    { id: 2, alert_type: "daily_change_abs", threshold: 5, enabled: 1, armed: 1, ai_analysis: 0 },
    { id: 9, alert_type: "limit_reached", threshold: 0, enabled: 1, armed: 1, ai_analysis: 1 },
    { id: 14, alert_type: "disclosure_new_all", threshold: 0, enabled: 1, armed: 1, ai_analysis: 0 },
  ];
  await w.pfAlertsLoadList();
  const buttons = [...w.document.querySelectorAll(".pf-alert-ai")];
  assert.deepEqual(buttons.map((b) => b.getAttribute("aria-pressed")), ["false", "true"]);
  await w.pfAlertsToggleAi(2, true);
  assert.deepEqual(requests, [["/alerts/2", { ai_analysis: true }]]);
});
