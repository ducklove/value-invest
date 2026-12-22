// Portfolio condition alerts: notification channels (텔레그램 + 카카오톡) + rules.
//
// 포트폴리오 🔔 알림 버튼과 프로필 모달의 '내 알림' 양쪽에서 연다(UX 감사 P2⑧) —
// pfAlertsLoadList()가 stock_code 필터 없이 /api/notifications/alerts 를 불러오므로
// 종목 알림(stock-alerts.js 가 등록한 price_*/stock_daily_abs/disclosure_new/
// report_new)까지 이미 같은 목록에 섞여 나온다. 별도 "내 알림" 렌더러를 새로 만들
// 필요 없이 이 모달 하나가 전체 규칙의 단일 진입점이다.
// 채널: 텔레그램(봇 딥링크 + getUpdates 폴링) / 카카오톡(OAuth "나에게 보내기").
// 규칙: 종목 지정가 / 종목 목표가 달성 / 종목 일간등락률 /
//       포트폴리오 총평가액 / 포트폴리오 일간등락률. 엣지 트리거(서버측).

const PfAlerts = {
  channels: null,
  alerts: [],
  pollTimer: null,
  pollDeadline: 0,
  pollKind: null, // 'telegram' | 'kakao'
  category: 'target', // target | limit | dailyAbs | nav | daily (종목 지정가는 종목 분석 화면으로 이동)
};

if (typeof window !== 'undefined') window.PfAlerts = PfAlerts;

function pfAlertsApi(path, options = {}) {
  return apiNotificationsFetch(path, options);
}

// 숫자 표기 — utils.js 공용 fmtNum 위임(중복 구현 제거). 알림 임계값은
// ''/비수치 문자열이 올 수 있어 '-' 가드만 여기 남긴다
// (fmtNum('')==='0', fmtNum('abc')==='NaN' 이라 그대로 쓰면 표기가 깨진다).
function pfFmtNum(value) {
  const n = toFiniteNumber(value);
  return n === null ? '-' : fmtNum(n);
}

// --- Modal open/close -------------------------------------------------------

function pfOpenAlerts() {
  const modal = document.getElementById('pfAlertsModal');
  if (!modal) return;
  pfAlertsRenderForm();
  openManagedModal(modal, {
    initialFocus: '#pfAlertCat',
    onEscape: pfCloseAlerts,
  });
  pfAlertsLoadChannels();
  pfAlertsLoadList();
  pfAlertsLoadCalendarSummary();
  pfAlertsLoadQuietHours();
  pfAlertsLoadTradeToasts();
}

// 체결 알림 팝업 설정(trade-toasts.js). 메신저 알림과 별개로 열린 화면에만 뜬다.
async function pfAlertsLoadTradeToasts() {
  const el = document.getElementById('pfAlertTradeToasts');
  if (!el || typeof tradeToastSettings !== 'function') return;
  el.textContent = '설정 확인 중…';
  const settings = await tradeToastSettings(true);
  const box = (key, label) => `<label><input type="checkbox" data-trade-toast="${key}" ${settings[key] ? 'checked' : ''}> ${label}</label>`;
  el.innerHTML = '<p class="pf-alert-hint">NH 계좌에서 주문이 체결되면 열려 있는 화면 오른쪽 아래에 잠깐 표시합니다. 포커스를 가져가지 않습니다.</p>'
    + box('popup', '체결 팝업 표시')
    + box('sound', '체결 소리')
    + box('external', 'MTS·HTS 등 외부에서 낸 주문의 체결도 알리기')
    + box('suggest', '분할 주문·교체 매매 제안 (텔레그램)')
    + '<p class="pf-alert-hint" id="pfAlertTradeToastStatus" role="status"></p>';
  if (!el.dataset.bound) {
    el.dataset.bound = '1';
    el.addEventListener('change', event => {
      const input = event.target.closest('[data-trade-toast]');
      if (input) pfAlertsSaveTradeToast(input);
    });
  }
}

async function pfAlertsSaveTradeToast(input) {
  const status = document.getElementById('pfAlertTradeToastStatus');
  input.disabled = true;
  try {
    await tradeToastSaveSettings({ [input.dataset.tradeToast]: input.checked });
    if (status) status.textContent = '저장했습니다.';
  } catch (error) {
    input.checked = !input.checked;
    if (status) status.textContent = error.message;
  } finally {
    input.disabled = false;
  }
}

async function pfAlertsLoadQuietHours() {
  const el = document.getElementById('pfAlertQuietHours');
  if (!el) return;
  el.textContent = '설정 확인 중…';
  try {
    const settings = await apiNotificationsFetchJson('/quiet-hours', { errorMessage: '시간 설정을 불러오지 못했습니다.' });
    pfAlertsRenderQuietHours(settings);
  } catch (e) {
    el.innerHTML = '<p role="alert">시간 설정을 불러오지 못했습니다.</p><button class="pf-alert-btn" type="button" onclick="pfAlertsLoadQuietHours()">다시 시도</button>';
  }
}

function pfAlertsRenderQuietHours(settings) {
  const el = document.getElementById('pfAlertQuietHours');
  if (!el) return;
  el.innerHTML = `<form class="pf-alert-quiet-form" onsubmit="event.preventDefault(); pfAlertsSaveQuietHours();">
    <label><input id="pfQuietEnabled" type="checkbox" ${settings.enabled ? 'checked' : ''} onchange="pfAlertsToggleQuietHours()"> 지정한 시간에는 알림 보내지 않기</label>
    <fieldset id="pfQuietFields" ${settings.enabled ? '' : 'disabled'}>
      <legend>매일 · 한국 시간 (KST)</legend>
      <div class="pf-alert-quiet-times">
        <label>시작 <input id="pfQuietStart" type="time" required value="${escapeHtml(settings.start)}"></label>
        <span aria-hidden="true">~</span>
        <label>종료 <input id="pfQuietEnd" type="time" required value="${escapeHtml(settings.end)}"></label>
      </div>
      <label>제한 시간에 발생한 알림
        <select id="pfQuietMode">
          <option value="skip" ${settings.mode === 'skip' ? 'selected' : ''}>보내지 않기</option>
          <option value="defer" ${settings.mode === 'defer' ? 'selected' : ''}>모아두었다가 보내기</option>
        </select>
      </label>
    </fieldset>
    <p class="pf-alert-hint">조건 알림과 개별 종목 알림에 적용됩니다. 시간 제한을 끄면 밤에도 받을 수 있습니다. 브리핑과 경제지표 결과 알림은 각자의 일정대로 발송됩니다.</p>
    <p class="pf-alert-hint">‘보내지 않기’는 해당 시간에 발생한 알림을 생략합니다. ‘모아두었다가 보내기’는 종료 후 첫 확인 때(최대 약 5분 뒤) 발생 시각과 함께 순서대로 보냅니다. 이미 모아둔 알림은 설정을 바꿔도 발송하며, 규칙을 수정·끄기·삭제하면 해당 대기 알림은 취소됩니다.</p>
    <button id="pfQuietSave" class="pf-alert-btn" type="submit">시간 설정 저장</button>
    <span id="pfQuietStatus" role="status" aria-live="polite"></span>
  </form>`;
}

function pfAlertsToggleQuietHours() {
  document.getElementById('pfQuietFields').disabled = !document.getElementById('pfQuietEnabled').checked;
}

async function pfAlertsSaveQuietHours() {
  const button = document.getElementById('pfQuietSave');
  const status = document.getElementById('pfQuietStatus');
  if (!button || button.disabled) return;
  const payload = {
    enabled: document.getElementById('pfQuietEnabled').checked,
    start: document.getElementById('pfQuietStart').value,
    end: document.getElementById('pfQuietEnd').value,
    mode: document.getElementById('pfQuietMode').value,
  };
  if (!payload.start || !payload.end || payload.start === payload.end) {
    status.textContent = '시작과 종료 시간을 서로 다르게 입력하세요.';
    return;
  }
  button.disabled = true;
  status.textContent = '저장 중…';
  try {
    await apiNotificationsFetchJson('/quiet-hours', {
      method: 'PUT', body: JSON.stringify(payload), errorMessage: '시간 설정을 저장하지 못했습니다.',
    });
    status.textContent = '저장했습니다.';
  } catch (e) {
    status.textContent = e.message || '시간 설정을 저장하지 못했습니다. 다시 시도하세요.';
  } finally {
    button.disabled = false;
  }
}

// 경제캘린더 결과 알림 구독 요약 — 서버가 event_id만 저장하고 제목/일자는 저장하지
// 않으므로(경제캘린더 조회 시 최신 데이터와 대조하는 설계) 여기서 개별 항목을 나열하는
// 대신 구독 수만 보여주고, 실제 확인·해지는 체크박스 UI가 있는 캘린더 섹션으로 보낸다.
async function pfAlertsLoadCalendarSummary() {
  const el = document.getElementById('pfAlertCalendarSummary');
  if (!el) return;
  el.textContent = '확인 중…';
  try {
    const resp = await pfAlertsApi('/calendar');
    const data = await resp.json();
    const count = (data.event_ids || []).length + (data.automatic_event_ids || []).length;
    const ruleCount = (data.rules || []).length;
    const label = ruleCount > 0
      ? `국가별 조건 <strong>${ruleCount}</strong>개로 새 일정을 자동 구독합니다. 현재 발표 대기 <strong>${count}</strong>건.`
      : count > 0
      ? `발표 대기 중인 경제지표 <strong>${count}</strong>건의 결과 알림을 구독하고 있습니다.`
      : '구독 중인 경제지표 결과 알림이 없습니다.';
    el.innerHTML = `<span>${label}</span><button class="pf-alert-btn" type="button" onclick="pfAlertsGoToCalendar()">경제 캘린더에서 확인</button>`;
  } catch (e) {
    el.textContent = '불러오지 못했습니다.';
  }
}

function pfAlertsGoToCalendar() {
  pfCloseAlerts();
  switchView('investing');
  requestAnimationFrame(() => {
    const section = document.getElementById('econCalSection');
    if (section) section.scrollIntoView({ behavior: 'smooth', block: 'start' });
  });
}

function pfCloseAlerts() {
  const modal = document.getElementById('pfAlertsModal');
  if (modal) closeManagedModal(modal);
  pfAlertsStopPoll();
}

function pfAlertsToggleHelp() {
  const help = document.getElementById('pfAlertHelp');
  const btn = document.querySelector('.pf-alert-help-toggle');
  if (!help) return;
  const show = help.hasAttribute('hidden');
  if (show) help.removeAttribute('hidden');
  else help.setAttribute('hidden', '');
  if (btn) {
    btn.setAttribute('aria-expanded', show ? 'true' : 'false');
    btn.textContent = show ? '연결 방법 ▴' : '연결 방법 ▾';
  }
}

// --- Channels (telegram + kakao) -------------------------------------------

async function pfAlertsLoadChannels() {
  const el = document.getElementById('pfAlertChannels');
  if (!el) return;
  try {
    PfAlerts.channels = await apiNotificationsFetchJson('/channels', { errorMessage: 'load failed' });
  } catch (e) {
    el.textContent = '채널 정보를 불러오지 못했습니다.';
    return;
  }
  pfAlertsRenderChannels();
}

function pfAlertsChannelActions(key, enabled) {
  return `<span class="pf-alert-channel-actions">
    <button class="pf-alert-btn" type="button" onclick="pfAlertsTest('${key}')">테스트</button>
    <button class="pf-alert-btn" type="button" onclick="pfAlertsToggleChannel('${key}', ${enabled ? 'false' : 'true'})">${enabled ? '끄기' : '켜기'}</button>
    <button class="pf-alert-btn danger" type="button" onclick="pfAlertsUnlink('${key}')">해제</button>
  </span>`;
}

function pfAlertsConnectedRow(name, enabled, who) {
  const onoff = enabled
    ? '<span class="pf-alert-badge on">알림 켜짐</span>'
    : '<span class="pf-alert-badge off">알림 꺼짐</span>';
  const whoHtml = who ? `<span class="pf-alert-who">${who}</span>` : '';
  const key = name === '카카오톡' ? 'kakao' : 'telegram';
  return `<div class="pf-alert-channel">
    <span class="pf-alert-channel-name">${name}</span>${onoff}${whoHtml}
    ${pfAlertsChannelActions(key, enabled)}
  </div>`;
}

function pfAlertsTelegramBlock(tg) {
  if (tg.connected) {
    const who = tg.username ? `@${escapeHtml(tg.username)}` : (tg.chat_id ? `chat ${escapeHtml(String(tg.chat_id))}` : '');
    return pfAlertsConnectedRow('텔레그램', tg.enabled, who);
  }
  return `<div class="pf-alert-channel-reg">
    <div class="pf-alert-channel-reg-head"><span class="pf-alert-channel-name">텔레그램</span><span class="pf-alert-badge off">연결 안 됨</span></div>
    <div class="pf-alert-reg-form">
      <input class="pf-modal-input" id="pfTgToken" type="text" placeholder="봇 토큰 (BotFather에서 발급)" autocomplete="off">
      <input class="pf-modal-input" id="pfTgChat" type="text" placeholder="chat_id (선택 · 비우면 자동 감지)" autocomplete="off">
      <button class="pf-alert-btn primary" type="button" onclick="pfAlertsTelegramRegister()">연결</button>
    </div>
    <div class="pf-alert-hint" id="pfTgHint"></div>
  </div>`;
}

function pfAlertsKakaoBlock(kk) {
  if (kk.connected) {
    const who = kk.nickname ? escapeHtml(kk.nickname) : '';
    return pfAlertsConnectedRow('카카오톡', kk.enabled, who);
  }
  const redirect = kk.redirect_uri || '';
  const redirectHtml = redirect
    ? `<div class="pf-alert-hint">카카오 앱의 <b>Redirect URI</b>에 아래 주소를 등록하세요:<br><code class="pf-alert-redirect">${escapeHtml(redirect)}</code></div>`
    : '<div class="pf-alert-hint">서버 주소를 확인할 수 없어 Redirect URI를 표시하지 못했습니다.</div>';
  return `<div class="pf-alert-channel-reg">
    <div class="pf-alert-channel-reg-head"><span class="pf-alert-channel-name">카카오톡</span><span class="pf-alert-badge off">연결 안 됨</span></div>
    <div class="pf-alert-reg-form">
      <input class="pf-modal-input" id="pfKkKey" type="text" placeholder="카카오 REST API 키" autocomplete="off">
      <button class="pf-alert-btn primary" type="button" onclick="pfAlertsKakaoConnect()">카카오 연결</button>
    </div>
    ${redirectHtml}
    <div class="pf-alert-hint" id="pfKkHint"></div>
  </div>`;
}

// AI 브리핑 슬롯 옵트인 — 채널과 같은 모달에서 켜고 끈다.
// 서버 기본값 OFF. 발송은 연결된 채널(텔레그램/카카오)을 그대로 탄다.
function pfAlertsBriefingItems(br) {
  const maxLen = Number((br && br.max_custom_instructions_chars) || 1200);
  if (br && Array.isArray(br.briefings) && br.briefings.length) return br.briefings;
  return [{
    kind: 'morning',
    name: '모닝 브리핑',
    schedule_label: '월~토 07:30',
    description: '개장 전, 전일 결산과 오늘 확인할 이벤트를 정리합니다.',
    enabled: !!(br && br.enabled),
    custom_instructions: (br && br.custom_instructions) || '',
    max_custom_instructions_chars: maxLen,
  }];
}

function pfBriefingInputId(kind) {
  return kind === 'morning' ? 'pfBriefingInstructions' : `pfBriefingInstructions_${kind}`;
}

function pfBriefingHintId(kind) {
  return kind === 'morning' ? 'pfBriefingHint' : `pfBriefingHint_${kind}`;
}

function pfAlertsBriefingBlock(br) {
  const cards = pfAlertsBriefingItems(br).map((item) => {
    const kind = item.kind || 'morning';
    const enabled = !!item.enabled;
    const instructions = item.custom_instructions || '';
    const maxLen = Number(item.max_custom_instructions_chars || (br && br.max_custom_instructions_chars) || 1200);
    const onoff = enabled
      ? '<span class="pf-alert-badge on">켜짐</span>'
      : '<span class="pf-alert-badge off">꺼짐</span>';
    return `<div class="pf-alert-channel pf-alert-briefing-card" title="${escapeHtml(item.description || '')}">
      <div class="pf-alert-briefing-head">
        <span class="pf-alert-channel-name">${escapeHtml(item.name || '브리핑')}</span>${onoff}
        <span class="pf-alert-who">${escapeHtml(item.schedule_label || '')} 발송</span>
        <span class="pf-alert-channel-actions">
          <button class="pf-alert-btn" type="button" onclick="pfAlertsSaveBriefingInstructions('${kind}')">저장</button>
          <button class="pf-alert-btn" type="button" onclick="pfAlertsTestBriefing('${kind}')">테스트 발송</button>
          <button class="pf-alert-btn" type="button" onclick="pfAlertsToggleBriefing('${kind}', ${enabled ? 'false' : 'true'})">${enabled ? '끄기' : '켜기'}</button>
        </span>
      </div>
      <textarea class="pf-modal-input pf-alert-briefing-input" id="${pfBriefingInputId(kind)}" maxlength="${isFinite(maxLen) ? maxLen : 1200}" placeholder="추가 지시: 배당·환율·반도체 비중 중심으로, 숫자는 보수적으로">${escapeHtml(instructions)}</textarea>
      <div class="pf-alert-hint" id="${pfBriefingHintId(kind)}"></div>
    </div>`;
  });
  return `<div class="pf-alert-briefing-list">${cards.join('')}</div>`;
}

async function pfAlertsToggleBriefing(kind = 'morning', enabled) {
  if (typeof kind === 'boolean' && enabled === undefined) {
    enabled = kind;
    kind = 'morning';
  }
  try {
    const instructionsEl = document.getElementById(pfBriefingInputId(kind));
    const custom_instructions = instructionsEl ? instructionsEl.value : undefined;
    await apiNotificationsFetchJson('/briefing', {
      method: 'PUT',
      body: JSON.stringify({ kind, enabled, custom_instructions }),
      errorMessage: '브리핑 설정에 실패했습니다.',
    });
  } catch (e) {
    reportApiError(e, '브리핑 설정');
  } finally {
    pfAlertsLoadChannels();
  }
}

async function pfAlertsSaveBriefingInstructions(kind = 'morning', options = {}) {
  if (kind && typeof kind === 'object') {
    options = kind;
    kind = 'morning';
  }
  const hint = document.getElementById(pfBriefingHintId(kind));
  const custom_instructions = ((document.getElementById(pfBriefingInputId(kind)) || {}).value || '');
  if (hint) hint.textContent = '저장 중…';
  try {
    const data = await apiNotificationsFetchJson('/briefing', {
      method: 'PUT',
      body: JSON.stringify({ kind, custom_instructions }),
      errorMessage: '브리핑 지시 저장에 실패했습니다.',
    });
    if (hint) hint.textContent = '저장했습니다.';
    PfAlerts.channels = { ...(PfAlerts.channels || {}), daily_briefing: data };
  } catch (e) {
    if (hint) hint.textContent = '';
    reportApiError(e, '브리핑 지시 저장');
    if (options.rethrow) throw e;
  }
}

async function pfAlertsTestBriefing(kind = 'morning') {
  const hint = document.getElementById(pfBriefingHintId(kind));
  try {
    await pfAlertsSaveBriefingInstructions(kind, { rethrow: true });
    if (hint) hint.textContent = '브리핑 생성 및 발송 중…';
    const data = await apiNotificationsFetchJson('/briefing/test', {
      method: 'POST',
      body: JSON.stringify({ kind }),
      errorMessage: '브리핑 테스트 발송에 실패했습니다.',
    });
    const source = data.source === 'ai' ? 'AI' : '템플릿';
    if (hint) hint.textContent = `테스트 브리핑을 보냈습니다. (${source}, ${data.sent || 0}개 채널)`;
  } catch (e) {
    reportApiError(e, '브리핑 테스트 발송');
  }
}

function pfAlertsRenderChannels() {
  const el = document.getElementById('pfAlertChannels');
  const data = PfAlerts.channels || {};
  el.innerHTML =
    pfAlertsTelegramBlock(data.telegram || {})
    + pfAlertsKakaoBlock(data.kakao || {})
    + pfAlertsBriefingBlock(data.daily_briefing || {});
}

async function pfAlertsTelegramRegister() {
  const hint = document.getElementById('pfTgHint');
  const token = ((document.getElementById('pfTgToken') || {}).value || '').trim();
  const chat = ((document.getElementById('pfTgChat') || {}).value || '').trim();
  if (!token) { if (hint) hint.textContent = '봇 토큰을 입력하세요.'; return; }
  if (hint) hint.textContent = '확인 중…';
  try {
    const data = await apiNotificationsFetchJson('/telegram/register', {
      method: 'POST',
      body: JSON.stringify({ bot_token: token, chat_id: chat }),
      errorMessage: '연결 실패',
    });
    if (data.connected) pfAlertsLoadChannels();
    else if (hint) hint.textContent = data.detail || '봇에게 메시지를 보낸 뒤 다시 [연결]을 누르세요.';
  } catch (e) {
    if (hint) hint.textContent = (e && e.message) || '연결에 실패했습니다.';
  }
}

async function pfAlertsKakaoConnect() {
  const hint = document.getElementById('pfKkHint');
  const key = ((document.getElementById('pfKkKey') || {}).value || '').trim();
  if (!key) { if (hint) hint.textContent = '카카오 REST API 키를 입력하세요.'; return; }
  try {
    const data = await apiNotificationsFetchJson('/kakao/connect', {
      method: 'POST',
      body: JSON.stringify({ rest_key: key }),
      errorMessage: '연결 실패',
    });
    window.open(data.authorize_url, '_blank', 'width=480,height=720');
    if (hint) hint.textContent = '카카오 로그인 후 동의하면 연결됩니다… (대기 중)';
    pfAlertsStartPoll('kakao', data.expires_in_minutes || 10);
  } catch (e) {
    if (hint) hint.textContent = (e && e.message) || '연결에 실패했습니다.';
  }
}

function pfAlertsStartPoll(kind, ttlMinutes) {
  pfAlertsStopPoll();
  PfAlerts.pollKind = kind;
  PfAlerts.pollDeadline = Date.now() + ttlMinutes * 60 * 1000;
  PfAlerts.pollTimer = setInterval(async () => {
    if (Date.now() > PfAlerts.pollDeadline) {
      pfAlertsStopPoll();
      const hint = document.getElementById(kind === 'kakao' ? 'pfKkHint' : 'pfTgHint');
      if (hint) hint.textContent = '연결 시간이 만료되었습니다. 다시 시도해주세요.';
      return;
    }
    try {
      const data = await apiNotificationsFetchJson('/channels');
      const ch = data[kind] || {};
      if (ch.connected) {
        PfAlerts.channels = data;
        pfAlertsStopPoll();
        pfAlertsRenderChannels();
      }
    } catch (e) { /* keep polling */ }
  }, 2500);
}

function pfAlertsStopPoll() {
  if (PfAlerts.pollTimer) {
    clearInterval(PfAlerts.pollTimer);
    PfAlerts.pollTimer = null;
  }
}

async function pfAlertsTest(key) {
  try {
    await apiNotificationsFetchJson(`/channels/${key}/test`, {
      method: 'POST',
      body: '{}',
      errorMessage: '테스트 전송에 실패했습니다.',
    });
    alert('테스트 메시지를 보냈습니다. 메신저를 확인하세요.');
  } catch (e) {
    reportApiError(e, '테스트 전송');
  }
}

async function pfAlertsToggleChannel(key, enabled) {
  try {
    await pfAlertsApi(`/channels/${key}`, { method: 'PUT', body: JSON.stringify({ enabled }) });
  } catch (e) {
    reportApiError(e, '채널 설정 변경');
  } finally {
    pfAlertsLoadChannels();
  }
}

async function pfAlertsUnlink(key) {
  const label = key === 'kakao' ? '카카오톡' : '텔레그램';
  if (!confirm(`${label} 연결을 해제할까요? 해당 채널로 알림이 전송되지 않습니다.`)) return;
  try {
    await pfAlertsApi(`/${key}`, { method: 'DELETE' });
  } catch (e) {
    reportApiError(e, '연결 해제');
  } finally {
    pfAlertsLoadChannels();
  }
}

// --- Rule form --------------------------------------------------------------

function pfAlertsDirSelect() {
  return `<select class="pf-modal-input pf-alert-dir" id="pfAlertDir">
    <option value="above">이상</option><option value="below">이하</option>
  </select>`;
}

// AI 분석을 붙일 수 있는 알림(가격이 움직인 알림). 서버 engine.AI_ANALYSIS_TYPES 와 같다.
const PF_ALERT_AI_CATEGORIES = ['target', 'limit', 'dailyAbs', 'nav', 'daily'];
const PF_ALERT_AI_TYPES = [
  'price_above', 'price_below', 'stock_daily_abs', 'target_reached', 'limit_reached', 'daily_change_abs',
  'nav_above', 'nav_below', 'daily_change_above', 'daily_change_below',
];

function pfAlertsRenderForm() {
  const form = document.getElementById('pfAlertForm');
  if (!form) return;
  const cat = PfAlerts.category;
  let valueField = '';
  if (cat === 'target') {
    valueField = '<span class="pf-alert-form-note">보유 전 종목의 목표가 도달 시 알림 (켜고 끄기만)</span>';
  } else if (cat === 'limit') {
    valueField = '<span class="pf-alert-form-note">보유 전 종목 중 상한가·하한가 도달 시 알림 (켜고 끄기만)</span>';
  } else if (cat === 'disclosureAll') {
    valueField = '<span class="pf-alert-form-note">보유 전 종목의 신규 공시 시 알림 (증권발행실적보고서 등 발행 공시 제외 · 켜고 끄기만)</span>';
  } else if (cat === 'reportAll') {
    valueField = '<span class="pf-alert-form-note">보유 전 종목의 신규 증권사 리포트 시 알림 (켜고 끄기만)</span>';
  } else if (cat === 'dailyAbs') {
    valueField = '<span class="pf-alert-form-note">전 종목, 하루</span>'
      + '<input class="pf-modal-input pf-alert-threshold" id="pfAlertThreshold" type="number" step="any" min="0" placeholder="±% (예: 5)">'
      + '<span class="pf-alert-form-note">이상 등락 시</span>';
  } else if (cat === 'nav') {
    valueField = pfAlertsDirSelect()
      + '<input class="pf-modal-input pf-alert-threshold" id="pfAlertThreshold" type="number" step="any" placeholder="총평가액">';
  } else { // daily (포트폴리오 전체)
    valueField = pfAlertsDirSelect()
      + '<input class="pf-modal-input pf-alert-threshold" id="pfAlertThreshold" type="number" step="any" placeholder="등락률(%)">';
  }

  form.innerHTML = `
    <div class="pf-alert-form-row">
      <select class="pf-modal-input pf-alert-cat" id="pfAlertCat" onchange="pfAlertsSetCategory(this.value)">
        <option value="target"${cat === 'target' ? ' selected' : ''}>목표가 도달 (전체)</option>
        <option value="limit"${cat === 'limit' ? ' selected' : ''}>상한가·하한가 도달 (전체)</option>
        <option value="dailyAbs"${cat === 'dailyAbs' ? ' selected' : ''}>종목 일간 등락률 (전체)</option>
        <option value="disclosureAll"${cat === 'disclosureAll' ? ' selected' : ''}>신규 공시 (전체)</option>
        <option value="reportAll"${cat === 'reportAll' ? ' selected' : ''}>신규 리포트 (전체)</option>
        <option value="nav"${cat === 'nav' ? ' selected' : ''}>포트폴리오 총평가액</option>
        <option value="daily"${cat === 'daily' ? ' selected' : ''}>포트폴리오 일간 등락률</option>
      </select>
      ${valueField}
    </div>
    <div class="pf-alert-form-row">
      <input class="pf-modal-input pf-alert-note" id="pfAlertNote" type="text" maxlength="200" placeholder="메모(선택)">
      <label class="pf-alert-important-check" title="발송 시 강조 헤더로 더 눈에 띄게 보냅니다">
        <input type="checkbox" id="pfAlertImportant"> 🚨 중요
      </label>
      ${PF_ALERT_AI_CATEGORIES.includes(cat) ? `<label class="pf-alert-important-check" title="알림 직후 AI가 종목·업종·시장 상황과 변동 원인을 분석해 이어서 보냅니다">
        <input type="checkbox" id="pfAlertAi"> 🤖 AI 분석
      </label>` : ''}
      <button class="pf-modal-add-btn" type="button" onclick="pfAlertsSubmit()">${cat === 'target' ? '목표가 알림 켜기' : cat === 'limit' ? '상하한가 알림 켜기' : cat === 'disclosureAll' ? '신규 공시 알림 켜기' : cat === 'reportAll' ? '신규 리포트 알림 켜기' : '규칙 추가'}</button>
    </div>`;
}

function pfAlertsSetCategory(cat) {
  PfAlerts.category = cat;
  pfAlertsRenderForm();
}

// 카테고리 -> {alert_type} 매핑. 서버가 alert_type 으로 scope 를 유추한다.
function pfAlertsBuildType(cat, dir) {
  if (cat === 'price') return { alert_type: dir === 'below' ? 'price_below' : 'price_above' };
  if (cat === 'target') return { alert_type: 'target_reached' };
  if (cat === 'limit') return { alert_type: 'limit_reached' };
  if (cat === 'dailyAbs') return { alert_type: 'daily_change_abs' };
  if (cat === 'disclosureAll') return { alert_type: 'disclosure_new_all' };
  if (cat === 'reportAll') return { alert_type: 'report_new_all' };
  if (cat === 'nav') return { alert_type: dir === 'below' ? 'nav_below' : 'nav_above' };
  return { alert_type: dir === 'below' ? 'daily_change_below' : 'daily_change_above' };
}

async function pfAlertsSubmit() {
  const cat = PfAlerts.category;
  const dir = (document.getElementById('pfAlertDir') || {}).value || 'above';
  const note = (document.getElementById('pfAlertNote') || {}).value || '';
  const important = !!((document.getElementById('pfAlertImportant') || {}).checked);
  const payload = { ...pfAlertsBuildType(cat, dir), note, important };
  const aiEl = document.getElementById('pfAlertAi');
  if (aiEl) payload.ai_analysis = aiEl.checked;

  if (!['target', 'limit', 'disclosureAll', 'reportAll'].includes(cat)) {
    const thresholdRaw = (document.getElementById('pfAlertThreshold') || {}).value;
    const threshold = Number(thresholdRaw);
    if (!isFinite(threshold) || thresholdRaw === '') { alert('임계값을 입력해주세요.'); return; }
    payload.threshold = threshold;
  }

  try {
    await apiNotificationsFetchJson('/alerts', {
      method: 'POST',
      body: JSON.stringify(payload),
      errorMessage: '알림 규칙 추가에 실패했습니다.',
    });
    const noteEl = document.getElementById('pfAlertNote');
    const thrEl = document.getElementById('pfAlertThreshold');
    const impEl = document.getElementById('pfAlertImportant');
    if (noteEl) noteEl.value = '';
    if (thrEl) thrEl.value = '';
    if (impEl) impEl.checked = false;
    if (aiEl) aiEl.checked = false;
    pfAlertsLoadList();
  } catch (e) {
    reportApiError(e, '알림 규칙 추가');
  }
}

// --- Rule list --------------------------------------------------------------

async function pfAlertsLoadList() {
  const listEl = document.getElementById('pfAlertList');
  if (!listEl) return;
  try {
    PfAlerts.alerts = await apiNotificationsFetchJson('/alerts', { errorMessage: '규칙을 불러오지 못했습니다.' });
  } catch (e) {
    listEl.innerHTML = '<div class="pf-alert-empty">규칙을 불러오지 못했습니다.</div>';
    return;
  }
  pfAlertsRenderList();
}

function pfAlertsStockName(code) {
  const held = (window.PfStore && PfStore.items) || [];
  const item = held.find((it) => it.stock_code === code);
  return item ? (item.stock_name || code) : code;
}

function pfAlertsLabel(rule) {
  const t = rule.alert_type;
  const dir = t.endsWith('above') ? '이상' : '이하';
  if (t === 'target_reached') {
    return '보유 전 종목 — 목표가 도달 시';
  }
  if (t === 'limit_reached') {
    return '보유 전 종목 — 상한가·하한가 도달 시';
  }
  if (t === 'disclosure_new_all') {
    return '보유 전 종목 — 신규 공시 시';
  }
  if (t === 'report_new_all') {
    return '보유 전 종목 — 신규 리포트 시';
  }
  if (t === 'daily_change_abs') {
    return `보유 전 종목 — 일간 등락률 ±${pfFmtNum(rule.threshold)}% 이상`;
  }
  if (t === 'rebalance_drift') {
    // 임계값 없음 — 목표별 허용 오차(리밸런싱 카드에서 설정)가 기준.
    return '리밸런싱 — 목표 비중 이탈 시';
  }
  if (t === 'price_above' || t === 'price_below') {
    return `${escapeHtml(pfAlertsStockName(rule.stock_code))} 현재가 ${pfFmtNum(rule.threshold)} ${dir}`;
  }
  if (t === 'nav_above' || t === 'nav_below') {
    return `총평가액 ${pfFmtNum(rule.threshold)} ${dir}`;
  }
  // daily_change_above / below (포트폴리오 전체)
  return `포트폴리오 일간 등락률 ${Number(rule.threshold).toFixed(2)}% ${dir}`;
}

function pfAlertsRenderList() {
  const listEl = document.getElementById('pfAlertList');
  const rules = PfAlerts.alerts || [];
  if (!rules.length) {
    listEl.innerHTML = '<div class="pf-alert-empty">등록된 알림 규칙이 없습니다.</div>';
    return;
  }
  listEl.innerHTML = rules.map((rule) => {
    const armed = rule.armed
      ? '<span class="pf-alert-state armed" title="조건 충족 시 발송 대기">대기</span>'
      : '<span class="pf-alert-state fired" title="이미 발송됨. 조건이 풀리면 다시 무장">발송됨</span>';
    const note = (rule.note || '').trim();
    const noteHtml = note ? `<span class="pf-alert-rule-note">📝 ${escapeHtml(note)}</span>` : '';
    const important = !!rule.important;
    const flagHtml = important ? '<span class="pf-alert-flag" title="중요 알림 — 강조해서 발송">🚨 중요</span>' : '';
    const starBtn = `<button class="pf-alert-btn pf-alert-star${important ? ' on' : ''}" type="button" title="${important ? '중요 표시 해제' : '중요 알림으로 표시'}" onclick="pfAlertsToggleImportant(${rule.id}, ${important ? 'false' : 'true'})">${important ? '★' : '☆'}</button>`;
    const ai = !!rule.ai_analysis;
    const aiBtn = PF_ALERT_AI_TYPES.includes(rule.alert_type)
      ? `<button class="pf-alert-btn pf-alert-ai${ai ? ' on' : ''}" type="button" aria-pressed="${ai}" title="${ai ? 'AI 분석 끄기' : '알림 직후 AI 원인 분석도 받기'}" onclick="pfAlertsToggleAi(${rule.id}, ${ai ? 'false' : 'true'})">🤖 AI 분석</button>`
      : '';
    return `
      <div class="pf-alert-rule ${rule.enabled ? '' : 'disabled'}${important ? ' important' : ''}">
        <div class="pf-alert-rule-main">
          <span class="pf-alert-rule-label">${flagHtml}${pfAlertsLabel(rule)}</span>
          ${noteHtml}
        </div>
        <div class="pf-alert-rule-actions">
          ${rule.enabled ? armed : '<span class="pf-alert-state off">꺼짐</span>'}
          ${aiBtn}
          ${starBtn}
          <button class="pf-alert-btn" type="button" onclick="pfAlertsToggle(${rule.id}, ${rule.enabled ? 'false' : 'true'})">${rule.enabled ? '끄기' : '켜기'}</button>
          <button class="pf-alert-btn danger" type="button" onclick="pfAlertsDelete(${rule.id})">삭제</button>
        </div>
      </div>`;
  }).join('');
}

async function pfAlertsToggle(id, enabled) {
  try {
    await pfAlertsApi(`/alerts/${id}`, { method: 'PUT', body: JSON.stringify({ enabled }) });
  } catch (e) {
    reportApiError(e, '알림 규칙 변경');
  } finally {
    pfAlertsLoadList();
  }
}

async function pfAlertsToggleImportant(id, important) {
  try {
    await pfAlertsApi(`/alerts/${id}`, { method: 'PUT', body: JSON.stringify({ important }) });
  } catch (e) {
    reportApiError(e, '중요 표시 변경');
  } finally {
    pfAlertsLoadList();
  }
}

async function pfAlertsToggleAi(id, aiAnalysis) {
  try {
    await pfAlertsApi(`/alerts/${id}`, { method: 'PUT', body: JSON.stringify({ ai_analysis: aiAnalysis }) });
  } catch (e) {
    reportApiError(e, 'AI 분석 설정 변경');
  } finally {
    pfAlertsLoadList();
  }
}

async function pfAlertsDelete(id) {
  if (!confirm('이 알림 규칙을 삭제할까요?')) return;
  try {
    await pfAlertsApi(`/alerts/${id}`, { method: 'DELETE' });
  } catch (e) {
    reportApiError(e, '알림 규칙 삭제');
  } finally {
    pfAlertsLoadList();
  }
}

if (typeof window !== 'undefined') {
  Object.assign(window, {
    pfOpenAlerts, pfCloseAlerts, pfAlertsToggleHelp,
    pfAlertsTelegramRegister, pfAlertsKakaoConnect,
    pfAlertsTest, pfAlertsToggleChannel, pfAlertsUnlink, pfAlertsToggleBriefing,
    pfAlertsSaveBriefingInstructions, pfAlertsTestBriefing,
    pfAlertsSetCategory, pfAlertsSubmit, pfAlertsToggle, pfAlertsToggleImportant, pfAlertsToggleAi, pfAlertsDelete,
  });
}
