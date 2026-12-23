// ROE 는 PBR 바로 다음, 주당배당금(주당배당액)은 배당수익률 바로 앞에 배치.
const ANNUAL_CHART_KEYS = [
  '주가 (원)', '시가총액', 'PER', 'PBR', 'ROE (%)', 'EPS (원)',
  '부채비율 (%)', '영업이익률 (%)', '주당배당금 (원)', '배당수익률 (%)'
];

const WEEKLY_CHART_KEYS = [
  '주가', 'PER', 'PBR', 'ROE (%)', '시가총액', 'EPS (원)',
  '부채비율 (%)', '영업이익률 (%)', '주당배당금 (원)', '배당수익률 (%)'
];

const CHART_COLORS = [
  '#e11d48','#2563eb','#7c3aed','#059669','#d97706',
  '#dc2626','#0891b2','#4f46e5','#c026d3'
];
const PER_DISPLAY_MAX = 100;

const GUEST_RECENT_KEY = 'guest_recent';
const GUEST_RECENT_MAX = 20;

// Render markdown to sanitized HTML. Uses DOMPurify when loaded; falls
// back to escaped plain text if either lib is missing. Callers must use
// this instead of `marked.parse(...)` directly because AI / user inputs
// can inject raw HTML otherwise.
function _renderSafeMarkdown(mdText) {
  if (typeof marked === 'undefined') return '';
  const html = marked.parse(mdText);
  if (typeof DOMPurify !== 'undefined') return DOMPurify.sanitize(html);
  // DOMPurify failed to load (offline?) — strip all tags as the safe
  // fallback; users see plain text instead of rendered markdown.
  const tmp = document.createElement('div');
  tmp.innerHTML = html;
  return (tmp.textContent || '').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

function getGuestRecent() {
  try { return JSON.parse(safeStorageGet(GUEST_RECENT_KEY)) || []; } catch { return []; }
}

function saveGuestRecent(stockCode, corpName) {
  const list = getGuestRecent().filter(i => i.stock_code !== stockCode);
  list.unshift({ stock_code: stockCode, corp_name: corpName });
  if (list.length > GUEST_RECENT_MAX) list.length = GUEST_RECENT_MAX;
  safeStorageSet(GUEST_RECENT_KEY, JSON.stringify(list));
}

function removeGuestRecent(stockCode) {
  const list = getGuestRecent().filter(i => i.stock_code !== stockCode);
  safeStorageSet(GUEST_RECENT_KEY, JSON.stringify(list));
}

function quoteIsUsable(q) {
  return !!q && q.price !== null && q.price !== undefined && q._stale !== true;
}

function quotePriceOrNull(q) {
  return q && q.price !== null && q.price !== undefined ? q.price : null;
}

function quoteSnapshotDateValue(q) {
  const raw = q && q.date;
  if (!raw) return null;
  const text = String(raw);
  let parsed = NaN;
  if (/^\d{8}$/.test(text)) {
    parsed = Date.UTC(Number(text.slice(0, 4)), Number(text.slice(4, 6)) - 1, Number(text.slice(6, 8)));
  } else {
    parsed = Date.parse(text);
  }
  return Number.isFinite(parsed) ? parsed : null;
}

function quoteSnapshotTimeValue(q) {
  if (!q) return null;
  const rawTs = q.ts ?? q.fetched_at ?? q.fetchedAt ?? q._receivedAt;
  if (rawTs === null || rawTs === undefined || rawTs === '') return null;
  if (typeof rawTs === 'number' || /^\d+(\.\d+)?$/.test(String(rawTs))) {
    const numeric = Number(rawTs);
    if (!Number.isFinite(numeric)) return null;
    return numeric < 10_000_000_000 ? numeric * 1000 : numeric;
  }
  const parsed = Date.parse(String(rawTs));
  return Number.isFinite(parsed) ? parsed : null;
}

function quoteSourceRank(q) {
  if (!q || q._stale === true) return 0;
  const source = String(q.source || q._source || '').toLowerCase();
  if (source === 'namuh_ws') return isNamuhLiveQuote(q) ? 5 : 1;
  if (source.includes('ws')) return 4;
  if (source.includes('rest') || source.includes('quote')) return 3;
  if (source.includes('history')) return 1;
  return 2;
}

function isNamuhLiveQuote(q) {
  if (!q || q.source !== 'namuh_ws' || q._stale === true) return false;
  const at = Date.parse(q.as_of || '');
  const age = Date.now() - at;
  return Number.isFinite(at) && age >= 0 && age < 90_000;
}

// 랭크 강등 보호 시간 — 서버(services/portfolio/quotes.py의
// QUOTE_RANK_PROTECT_SECONDS)와 같은 값·같은 이유. 늦게 도착한 REST 응답이
// 더 새로운 WS 틱을 되돌리는 레이스만 막고, 보호가 끝나면 시각 비교로
// 넘어가 WS 틱이 끊긴 종목도 폴링 시세로 계속 갱신되게 한다.
const QUOTE_RANK_PROTECT_MS = 20_000;

function quoteSnapshotIsRecent(q) {
  const ts = quoteSnapshotTimeValue(q);
  if (ts === null) return true; // 시각을 모르면 보수적으로 보호 유지
  return Date.now() - ts < QUOTE_RANK_PROTECT_MS;
}

function shouldAcceptQuoteSnapshot(current, incoming) {
  if (!incoming || incoming.price === null || incoming.price === undefined) return false;
  if (incoming._stale === true && quoteIsUsable(current)) return false;
  const currentNh = isNamuhLiveQuote(current), incomingNh = isNamuhLiveQuote(incoming);
  if (currentNh !== incomingNh) return incomingNh;
  const currentDate = quoteSnapshotDateValue(current);
  const incomingDate = quoteSnapshotDateValue(incoming);
  if (currentDate !== null && incomingDate !== null) {
    if (incomingDate < currentDate) return false;
    if (incomingDate > currentDate) return true;
  }
  const currentTrade = Date.parse(current?.as_of || '');
  const incomingTrade = Date.parse(incoming?.as_of || '');
  if (Number.isFinite(currentTrade) && Number.isFinite(incomingTrade) && currentTrade !== incomingTrade) {
    return incomingTrade > currentTrade;
  }
  const currentRank = quoteSourceRank(current);
  const incomingRank = quoteSourceRank(incoming);
  if (incomingRank > currentRank) return true;
  // 랭크 강등은 현재 시세가 보호 시간 안에 있을 때만 거부.
  if (incomingRank < currentRank && quoteSnapshotIsRecent(current)) return false;

  const currentTime = quoteSnapshotTimeValue(current);
  const incomingTime = quoteSnapshotTimeValue(incoming);
  if (currentTime !== null && incomingTime !== null) {
    if (incomingTime < currentTime) return false;
    if (incomingTime > currentTime) return true;
  }
  return true;
}

function quoteValuePresent(value) {
  return value !== null && value !== undefined && value !== '';
}

function mergeQuoteSupplementalFields(current, incoming) {
  const next = { ...(current || {}) };
  if (!incoming || incoming._stale === true) return next;
  if (!quoteValuePresent(next.trade_value) && quoteValuePresent(incoming.trade_value)) {
    next.trade_value = incoming.trade_value;
  }
  // The live foreign quote owns its session's daily reference, including when pending.
  if (next.reference_session && next.original_currency && next.original_currency !== 'KRW') return next;
  if (!quoteValuePresent(next.previous_close) && quoteValuePresent(incoming.previous_close)) {
    next.previous_close = incoming.previous_close;
  }
  const price = Number(next.price);
  const previousClose = Number(next.previous_close);
  if (Number.isFinite(price) && Number.isFinite(previousClose) && previousClose !== 0) {
    if (!quoteValuePresent(next.change)) {
      next.change = price - previousClose;
    }
    if (!quoteValuePresent(next.change_pct)) {
      next.change_pct = (price - previousClose) / previousClose * 100;
    }
  } else {
    ['change', 'change_pct'].forEach(field => {
      if (!quoteValuePresent(next[field]) && quoteValuePresent(incoming[field])) {
        next[field] = incoming[field];
      }
    });
  }
  return next;
}

function mergeQuoteSnapshot(current, incoming) {
  if (!shouldAcceptQuoteSnapshot(current, incoming)) return mergeQuoteSupplementalFields(current, incoming);
  const next = { ...(current || {}), ...(incoming || {}) };
  // 거래대금은 하루 누적값이다. 값이 없는 시세는 같은 날의 값을 지우지 않고, 날이 바뀌면 전날 값을 버린다.
  if (!quoteValuePresent(incoming.trade_value) && quoteValuePresent(current?.trade_value)) {
    const before = quoteSnapshotDateValue(current), after = quoteSnapshotDateValue(incoming);
    if (before !== null && after !== null && before !== after) delete next.trade_value;
    else next.trade_value = current.trade_value;
  }
  // Native price and currency belong to the accepted price snapshot.
  if (!quoteValuePresent(incoming.original_price) || !quoteValuePresent(incoming.original_currency)) {
    delete next.original_price;
    delete next.original_currency;
  }
  if (current?.reference_session || incoming.reference_session) {
    for (const key of ['reference_session', 'reference_date', 'reference_source', 'original_previous_close',
      'previous_close', 'change', 'change_pct']) {
      if (!(key in incoming)) delete next[key];
    }
  }
  if (current?.source === 'namuh_ws' && incoming?.source !== 'namuh_ws') {
    for (const key of ['fx_rate', 'market_date', 'as_of', 'received_at', 'ts']) {
      if (!quoteValuePresent(incoming?.[key])) delete next[key];
    }
  }
  if (!incoming || incoming._stale !== true) delete next._stale;
  // Trade-only streams (Toss) carry a new price without daily change fields.
  // Recalculate against the retained base instead of retaining an older change.
  if (incoming?.source === 'toss_ws') {
    const price = Number(next.price);
    const base = Number(next.previous_close);
    if (Number.isFinite(price) && Number.isFinite(base) && base > 0) {
      if (!quoteValuePresent(incoming.change)) next.change = price - base;
      if (!quoteValuePresent(incoming.change_pct)) next.change_pct = (price - base) / base * 100;
    } else {
      if (!quoteValuePresent(incoming.change)) delete next.change;
      if (!quoteValuePresent(incoming.change_pct)) delete next.change_pct;
    }
  }
  return next;
}

function quoteSnapshotDisplayChanged(before, after) {
  const fields = ['date', 'price', 'original_price', 'original_currency', 'previous_close', 'change', 'change_pct', 'trade_value', '_stale', 'reference_session', 'reference_date'];
  return fields.some(field => (before || {})[field] !== (after || {})[field]);
}

function mergeMarketIndicatorMap(current, incoming) {
  const merged = {...(current || {})};
  for (const [code, row] of Object.entries(incoming || {})) {
    const old = merged[code];
    if (!row || row.value == null || String(row.value).trim() === '') {
      merged[code] = {...(old || row), _stale:true};
      continue;
    }
    const at = Date.parse(row.as_of || '') || 0;
    const before = Date.parse(old?.as_of || '') || 0;
    if (old && (at < before || (at === before && old.update_mode === 'polling' && row.update_mode !== 'polling'))) continue;
    merged[code] = {...row};
  }
  return merged;
}

function marketIndicatorTitle(row) {
  const at = row?.as_of || row?.fetched_at;
  const parsed = at ? new Date(at) : null;
  return [row?._stale ? '갱신 지연 · 이전 값 표시 중' : row?._degraded ? '주 공급원 장애 · Yahoo 대체 시세 사용' : '',
    row?.update_mode === 'polling' ? `${row.refresh_seconds}초 갱신` : '',
    parsed && Number.isFinite(parsed.getTime()) ? `${row?.as_of ? '시세 기준' : '마지막 수집'}: ${parsed.toLocaleString('ko-KR', {timeZone:'Asia/Seoul'})} KST` : '',
    Number(row?.delay_minutes) > 0 ? `제공 시세 ${Number(row.delay_minutes)}분 지연` : ''].filter(Boolean).join(' · ');
}

function flashEl(el) {
  if (!el) return;
  el.classList.remove('flash-update');
  void el.offsetWidth;
  el.classList.add('flash-update');
}

let charts = {};
let searchTimeout = null;
let selectedIdx = -1;
let currentAbortController = null;
let recentListLoading = false;
let recentListItems = [];
let activeStockCode = null;
let activeIndicators = {};
let activeQuoteSnapshot = {};
let authConfig = null;
let currentUser = null;
let googleButtonRetryTimer = null;
let googleAuthInitialized = false;
let googleButtonRetryCount = 0;
let currentUserPreference = null;
let preferenceSaving = false;
let activeTab = 'recent';
const APP_CONFIG_DATA = window.APP_CONFIG || {};
const API_BASE_URL = (APP_CONFIG_DATA.apiBaseUrl || '').replace(/\/$/, '');
const APP_INTEGRATIONS = APP_CONFIG_DATA.integrations || {};
const IS_GITHUB_PAGES_SITE = window.location.hostname.endsWith('github.io');
const REPORT_LOCAL_CACHE_TTL_MS = 6 * 60 * 60 * 1000;

function buildApiUrl(path) {
  return `${API_BASE_URL}${path}`;
}

function getIntegrationConfig(key) {
  return APP_INTEGRATIONS[key] || {};
}

function getIntegrationEndpoint(key, endpointKey, pathFallback = '') {
  const config = getIntegrationConfig(key);
  if (config[endpointKey]) return config[endpointKey];
  return pathFallback ? buildIntegrationUrl(key, pathFallback) : '';
}

function buildIntegrationUrl(key, path = '', query = {}) {
  const baseUrl = getIntegrationConfig(key).baseUrl || '';
  if (!baseUrl) return '';
  try {
    const url = new URL(baseUrl.endsWith('/') ? baseUrl : `${baseUrl}/`);
    const cleanPath = String(path || '').replace(/^\/+/, '');
    if (cleanPath) {
      url.pathname = `${url.pathname.replace(/\/+$/, '')}/${cleanPath}`;
    }
    Object.entries(query || {}).forEach(([name, value]) => {
      if (value !== undefined && value !== null && value !== '') {
        url.searchParams.set(name, value);
      }
    });
    return url.toString();
  } catch (e) {
    console.warn(e);
    return '';
  }
}

// Visit the hub in the new tab first so even browsers blocking third-party
// cookies can pass a fresh holdings snapshot to linked dashboards.
// 허용 목록은 생태계 레지스트리(config/ecosystem.json → APP_CONFIG.ecosystem)의
// handoff:true 항목에서 파생한다. 구버전 app-config(ecosystem 없음)는 기존 5개로 폴백.
const PORTFOLIO_HANDOFF_FALLBACK_KEYS = ['holdingValue', 'preferredSpread', 'spacHunter', 'buybacks', 'eiayn'];
function portfolioHandoffKeys() {
  const tools = (APP_CONFIG_DATA.ecosystem || {}).tools;
  if (!Array.isArray(tools)) return PORTFOLIO_HANDOFF_FALLBACK_KEYS;
  return tools.filter(tool => tool && tool.handoff === true && tool.integrationKey).map(tool => tool.integrationKey);
}

function portfolioIntegrationHref(href) {
  try {
    const target = new URL(href);
    for (const key of portfolioHandoffKeys()) {
      const base = getIntegrationConfig(key).baseUrl;
      if (!base) continue;
      const expected = new URL(base);
      if (target.origin !== expected.origin || target.pathname.replace(/\/$/, '') !== expected.pathname.replace(/\/$/, '')) continue;
      const query = new URLSearchParams();
      for (const name of ['code', 'theme', 'stock']) {
        if (target.searchParams.has(name)) query.set(name, target.searchParams.get(name));
      }
      return buildApiUrl(`/api/portfolio/open/${key}?${query}`);
    }
  } catch (_) { /* Leave non-integration links untouched. */ }
  return href;
}

function openIntegration(key, path = '', query = {}) {
  // 새 탭으로 열리는 연결 대시보드가 현재 앱 테마(라이트/다크)로 뜨도록 전달.
  const theme = currentTheme();
  const url = buildIntegrationUrl(key, path, { theme, ...query });
  if (!url) {
    showToast('Integration URL is not configured.', 'warning');
    return;
  }
  window.open(portfolioIntegrationHref(url), '_blank', 'noopener');
}

// apiFetch 기본 타임아웃. 일반 JSON API 는 20초가 지나면 AbortController 로
// 중단한다. 호출별로 { timeoutMs: n } 으로 조정(0/null 이면 비활성).
const API_FETCH_TIMEOUT_MS = 20000;

function _apiTimeoutError(timeoutMs) {
  const seconds = Math.round(Number(timeoutMs || 0) / 1000);
  const message = seconds > 0
    ? `요청 시간이 ${seconds}초를 초과했습니다.`
    : '요청 시간이 초과되었습니다.';
  if (typeof DOMException === 'function') {
    return new DOMException(message, 'TimeoutError');
  }
  const err = new Error(message);
  err.name = 'TimeoutError';
  return err;
}

function apiFetch(path, options = {}) {
  const { stream = false, timeoutMs = API_FETCH_TIMEOUT_MS, ...fetchOptions } = options;
  const method = String(fetchOptions.method || 'GET').toUpperCase();
  const isMutation = ['POST', 'PUT', 'PATCH', 'DELETE'].includes(method);
  const isAdminMutation = String(path || '').startsWith('/api/admin/')
    && isMutation;
  const init = {
    credentials: 'include',
    ...fetchOptions,
  };
  if (fetchOptions.headers || isMutation) {
    init.headers = {
      ...(isAdminMutation ? { 'Content-Type': 'application/json' } : {}),
      ...(fetchOptions.headers || {}),
      ...(isMutation ? { 'X-Requested-With': 'fetch' } : {}),
    };
  }
  // SSE/스트리밍 응답({ stream: true } — AI 분석, 위키 Q&A 등)은 20초보다
  // 오래 열려 있어야 하므로 타임아웃을 걸지 않는다. 호출자가 직접 signal 을
  // 넘긴 경우(분석 취소 등)도 호출자의 수명 관리를 그대로 따른다.
  if (stream || fetchOptions.signal || !timeoutMs) {
    return fetch(buildApiUrl(path), init);
  }
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(_apiTimeoutError(timeoutMs)), timeoutMs);
  init.signal = controller.signal;
  return fetch(buildApiUrl(path), init).finally(() => clearTimeout(timer));
}

function _stringifyApiErrorDetail(value) {
  if (typeof value === 'string') return value;
  if (Array.isArray(value)) {
    return value.map(item => {
      if (typeof item === 'string') return item;
      if (item && typeof item === 'object') {
        return item.msg || item.message || item.detail || '';
      }
      return '';
    }).filter(Boolean).join('; ');
  }
  if (value && typeof value === 'object') {
    return value.msg || value.message || JSON.stringify(value);
  }
  return '';
}

function _apiErrorMessageFromBody(body) {
  if (!body || typeof body !== 'object') return '';
  return _stringifyApiErrorDetail(body.detail ?? body.message ?? body.error);
}

async function apiFetchJson(path, options = {}) {
  // aggregate: true — 합산(전체 계좌) 기준 호출. 계좌 헤더를 붙이지 않는다.
  const aggregate = !!(options && options.aggregate);
  if (aggregate) { const { aggregate: _drop, ...rest } = options; options = rest; }
  if (!aggregate && typeof PfStore !== 'undefined' && PfStore.accountId && path.startsWith('/api/portfolio/') && !['GET', 'HEAD'].includes((options.method || 'GET').toUpperCase())) {
    options = { ...options, headers: { ...(options.headers || {}), 'X-Portfolio-Account': PfStore.accountId } };
    if (/^\/api\/portfolio\/(trades|distributions)(\/|$)/.test(path) && options.body) {
      const body = JSON.parse(options.body);
      // 응답 유실 재시도에는 최초 요청의 계좌를 유지한다.
      if (!body.account_id) body.account_id = PfStore.accountId;
      options.body = JSON.stringify(body);
    }
  }
  const hasFallback = options && Object.prototype.hasOwnProperty.call(options, 'fallback');
  const { errorMessage = '', fallback = null, ...fetchOptions } = options || {};
  const resp = await apiFetch(path, fetchOptions);
  let data = null;
  try {
    data = await resp.json();
  } catch (_) {
    data = null;
  }
  if (!resp.ok) {
    if (hasFallback) return fallback;
    const message = _apiErrorMessageFromBody(data) || errorMessage || resp.statusText || `HTTP ${resp.status}`;
    const error = new Error(message);
    error.status = resp.status;
    error.payload = data;
    error.response = resp;
    throw error;
  }
  return data;
}

function _withJsonContentType(options = {}) {
  if (options.body === undefined) return options;
  return { ...options, headers: { 'Content-Type': 'application/json', ...(options.headers || {}) } };
}

function apiNotificationsFetch(path, options = {}) {
  return apiFetch(`/api/notifications${path}`, _withJsonContentType(options));
}

function apiNotificationsFetchJson(path, options = {}) {
  return apiFetchJson(`/api/notifications${path}`, _withJsonContentType(options));
}

const MANAGED_MODAL_FOCUSABLE_SELECTOR = [
  'a[href]',
  'button:not([disabled])',
  'input:not([disabled]):not([type="hidden"])',
  'select:not([disabled])',
  'textarea:not([disabled])',
  '[tabindex]:not([tabindex="-1"])',
].join(',');
const _managedModalStack = [];
let _managedModalBodyOverflow = null;

function _managedModalElement(modalOrId) {
  if (!modalOrId) return null;
  if (typeof modalOrId === 'string') return document.getElementById(modalOrId);
  return modalOrId;
}

function _managedModalFocusable(modal) {
  return [...modal.querySelectorAll(MANAGED_MODAL_FOCUSABLE_SELECTOR)]
    .filter(el => {
      if (!el || typeof el.focus !== 'function') return false;
      const style = window.getComputedStyle ? window.getComputedStyle(el) : null;
      return !style || (style.visibility !== 'hidden' && style.display !== 'none');
    });
}

function _managedModalResolveFocus(modal, target) {
  if (typeof target === 'string') return modal.querySelector(target) || document.querySelector(target);
  if (target && typeof target.focus === 'function') return target;
  return _managedModalFocusable(modal)[0] || modal;
}

function _managedModalFocus(entry) {
  const target = _managedModalResolveFocus(entry.modal, entry.initialFocus);
  if (!target || typeof target.focus !== 'function') return;
  if (target === entry.modal && !target.hasAttribute('tabindex')) target.setAttribute('tabindex', '-1');
  try {
    target.focus({ preventScroll: true });
  } catch (_) {
    target.focus();
  }
}

function _managedModalKeydown(event) {
  const entry = _managedModalStack[_managedModalStack.length - 1];
  if (!entry) return;
  if (event.key === 'Escape') {
    event.preventDefault();
    if (typeof entry.onEscape === 'function') entry.onEscape(event);
    else closeManagedModal(entry.modal);
    return;
  }
  if (event.key !== 'Tab') return;
  const focusable = _managedModalFocusable(entry.modal);
  if (!focusable.length) {
    event.preventDefault();
    _managedModalFocus(entry);
    return;
  }
  const first = focusable[0];
  const last = focusable[focusable.length - 1];
  const active = document.activeElement;
  if (event.shiftKey && (!entry.modal.contains(active) || active === first)) {
    event.preventDefault();
    last.focus();
  } else if (!event.shiftKey && active === last) {
    event.preventDefault();
    first.focus();
  }
}

function openManagedModal(modalOrId, options = {}) {
  const modal = _managedModalElement(modalOrId);
  if (!modal) return null;
  const existingIndex = _managedModalStack.findIndex(entry => entry.modal === modal);
  // 이미 열려 있는 모달을 다시 여는 경우(같은 모달 재사용 — 예: 차트 카드를 바꿔가며
  // 확대) 는 "첫 모달" 취급을 하면 안 된다. 아래에서 스택에서 빼는 순간 길이가 0 이
  // 되므로, 그 상태로 body.style.overflow 를 다시 저장하면 이미 잠긴 'hidden' 이
  // "원래 값" 으로 굳어 닫아도 스크롤이 살아나지 않는다.
  const wasAlreadyOpen = existingIndex >= 0;
  if (wasAlreadyOpen) _managedModalStack.splice(existingIndex, 1);
  if (!_managedModalStack.length && !wasAlreadyOpen) {
    document.addEventListener('keydown', _managedModalKeydown);
    _managedModalBodyOverflow = document.body.style.overflow || '';
    if (options.lockScroll !== false) document.body.style.overflow = 'hidden';
  }
  const entry = {
    modal,
    previousFocus: document.activeElement,
    initialFocus: options.initialFocus || null,
    onEscape: options.onEscape || null,
    onClose: options.onClose || null,
  };
  _managedModalStack.push(entry);
  modal.style.display = options.display || 'flex';
  modal.dataset.managedModalOpen = 'true';
  _managedModalFocus(entry);
  return modal;
}

function closeManagedModal(modalOrId, options = {}) {
  const modal = _managedModalElement(modalOrId);
  if (!modal) return;
  const index = _managedModalStack.findIndex(entry => entry.modal === modal);
  const [entry] = index >= 0 ? _managedModalStack.splice(index, 1) : [{ modal, previousFocus: null }];
  if (!options.remove) modal.style.display = 'none';
  modal.removeAttribute('data-managed-modal-open');
  if (!_managedModalStack.length) {
    document.removeEventListener('keydown', _managedModalKeydown);
    if (_managedModalBodyOverflow !== null) document.body.style.overflow = _managedModalBodyOverflow;
    _managedModalBodyOverflow = null;
  }
  if (options.remove) modal.remove();
  entry.onClose?.();
  if (options.restoreFocus !== false && entry.previousFocus && typeof entry.previousFocus.focus === 'function' && document.contains(entry.previousFocus)) {
    try {
      entry.previousFocus.focus({ preventScroll: true });
    } catch (_) {
      entry.previousFocus.focus();
    }
  }
}

// 열려 있는 모달을 전부 닫는다 — 화면(뷰) 자체가 바뀔 때 쓴다.
//
// 모달 마크업은 대부분 자기 화면 컨테이너 안에 있어(예: #pfAssetInsightModal 은
// #portfolioView 안), 화면을 전환하면 조상이 display:none 이 되며 눈앞에서는
// 사라진다. 하지만 openManagedModal 이 걸어둔 body.style.overflow='hidden' 과
// 스택/키다운 핸들러는 그대로 남는다 — 결과적으로 새 화면에서 휠도 스크롤바도
// 죽는다(모달 안의 "분석 화면" 버튼 → 종목분석 이동이 실제 재현 경로였다).
// 화면 전환은 사용자가 모달을 떠난다는 뜻이므로 포커스는 되돌리지 않는다.
function closeAllManagedModals() {
  // closeManagedModal 이 스택을 못 줄이는 상황(예: 이미 제거된 모달)에서도
  // 무한 루프에 빠지지 않도록 길이가 줄지 않으면 중단한다.
  while (_managedModalStack.length) {
    const before = _managedModalStack.length;
    closeManagedModal(_managedModalStack[before - 1].modal, { restoreFocus: false });
    if (_managedModalStack.length >= before) {
      _managedModalStack.length = 0;
      document.removeEventListener('keydown', _managedModalKeydown);
      if (_managedModalBodyOverflow !== null) document.body.style.overflow = _managedModalBodyOverflow;
      _managedModalBodyOverflow = null;
      break;
    }
  }
}

// 공용 확인 모달 — 네이티브 confirm() 을 대체한다. Promise<boolean> 을 돌려주고,
// 확인=true, 취소·배경 클릭·Escape=false 로 resolve 한다. openManagedModal 을
// 재사용하므로 Escape/포커스 트랩/스크롤 잠금은 관리 모달 스택이 처리한다.
// 스타일은 자체 포함(inline + CSS 변수 폴백)이라 별도 CSS 로드에 의존하지 않는다.
function confirmModal(message, options = {}) {
  return new Promise((resolve) => {
    if (typeof document === 'undefined') { resolve(false); return; }
    const overlay = document.createElement('div');
    overlay.className = 'confirm-modal';
    overlay.style.cssText = 'position:fixed;inset:0;z-index:11000;align-items:center;justify-content:center;padding:20px;background:rgba(15,23,42,0.55);';
    const box = document.createElement('div');
    box.className = 'confirm-modal-box';
    box.setAttribute('role', 'alertdialog');
    box.setAttribute('aria-modal', 'true');
    box.style.cssText = 'max-width:360px;width:100%;background:var(--surface,#fff);color:var(--text,#111);border:1px solid var(--border,#e5e7eb);border-radius:12px;padding:20px;box-shadow:0 12px 40px rgba(0,0,0,0.3);';
    box.innerHTML =
      (options.title ? `<div class="confirm-modal-title" style="font-weight:700;font-size:15px;margin-bottom:8px;">${escapeHtml(options.title)}</div>` : '')
      + `<div class="confirm-modal-msg" style="font-size:14px;line-height:1.6;">${escapeHtml(String(message ?? ''))}</div>`
      + '<div class="confirm-modal-actions" style="display:flex;justify-content:flex-end;gap:8px;margin-top:18px;">'
      + `<button type="button" class="confirm-modal-cancel" style="padding:7px 14px;border-radius:8px;border:1px solid var(--border,#d1d5db);background:transparent;color:var(--text,#111);font-size:13px;font-weight:600;cursor:pointer;">${escapeHtml(options.cancelText || '취소')}</button>`
      + `<button type="button" class="confirm-modal-ok" style="padding:7px 14px;border-radius:8px;border:1px solid var(--primary,#2563eb);background:var(--primary,#2563eb);color:#fff;font-size:13px;font-weight:700;cursor:pointer;">${escapeHtml(options.confirmText || '확인')}</button>`
      + '</div>';
    overlay.appendChild(box);
    document.body.appendChild(overlay);
    let settled = false;
    const finish = (result) => {
      if (settled) return;
      settled = true;
      closeManagedModal(overlay, { remove: true });
      resolve(result);
    };
    box.querySelector('.confirm-modal-ok').addEventListener('click', () => finish(true));
    box.querySelector('.confirm-modal-cancel').addEventListener('click', () => finish(false));
    overlay.addEventListener('mousedown', (event) => { if (event.target === overlay) finish(false); });
    openManagedModal(overlay, { initialFocus: '.confirm-modal-ok', onEscape: () => finish(false) });
  });
}

function _isAbortError(error) {
  return !!error && (error.name === 'AbortError' || error.name === 'TimeoutError');
}

// API 오류 공통 처리 — 콘솔에는 항상 컨텍스트와 함께 남긴다.
// 사용자가 직접 누른 동작(기본)은 토스트로 알리고('저장 실패: ...' 톤),
// 백그라운드 갱신/선택적 보강은 { silent: true } 로 로그만 남긴다.
function reportApiError(error, context, options = {}) {
  const label = context || '요청';
  console.warn(`[api] ${label} 실패`, error);
  if (options.silent) return;
  const detail = _isAbortError(error)
    ? '요청 시간이 초과되었습니다.'
    : (error && error.message) || '네트워크 오류';
  showToast(`${label} 실패: ${detail}`);
}

// --- 공용 숫자 포맷터 ---------------------------------------------------
// 화면 전반(포트폴리오·대시보드·도구)이 공유하는 표준 표기. 원화는 억/조
// 스케일링, 퍼센트는 소수 2자리가 생태계 규약이다. 화면 전용 파생 포맷터
// (예: fmtTradingValueKrw, pfFmtPortfolioValue)는 각 화면 파일에 남는다.
// 2026-07-11 portfolio-render.js 에서 승격 — 동작 불변.
// options.maxDecimals(정수)를 주면 소수 자릿수를 그 값으로 상한한다(하위호환:
// 미지정이면 기존 toLocaleString 기본 동작). 종목 알림 임계값처럼 소수 2자리로
// 잘라야 하는 화면 포맷터가 이 옵션으로 흡수된다.
function toFiniteNumber(value) {
  if (value === null || value === undefined || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function formatLocalYmd(date = new Date()) {
  const d = date instanceof Date ? date : new Date(date);
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
}

function kstTodayYmd(date = new Date()) {
  const d = date instanceof Date ? date : new Date(date);
  try {
    return d.toLocaleDateString('sv-SE', { timeZone: 'Asia/Seoul' });
  } catch (_) {
    return new Date(d.getTime() + 9 * 3600000).toISOString().slice(0, 10);
  }
}

function fmtNum(n, options = {}) {
  if (n === null || n === undefined) return '-';
  const maxDecimals = options && options.maxDecimals;
  if (Number.isFinite(maxDecimals)) {
    return Number(n).toLocaleString(undefined, { maximumFractionDigits: Math.max(0, maxDecimals) });
  }
  return Number(n).toLocaleString();
}
function fmtKrw(n, maxDecimals = null) {
  if (n === null || n === undefined) return '-';
  const a = Math.abs(n);
  const clampDigits = d => Number.isFinite(maxDecimals) ? Math.min(d, Math.max(0, maxDecimals)) : d;
  if (a >= 1e12) { const v = n / 1e12; const d = clampDigits(a >= 1e15 ? 0 : a >= 1e14 ? 1 : a >= 1e13 ? 2 : 3); return v.toFixed(d) + '조'; }
  if (a >= 1e8)  { const v = n / 1e8;  const d = clampDigits(a >= 1e11 ? 0 : a >= 1e10 ? 1 : a >= 1e9 ? 2 : 3);  return v.toFixed(d) + '억'; }
  return Number(Math.round(n)).toLocaleString();
}
function fmtSignedKrw(n) {
  if (n === null) return '-';
  return (n > 0 ? '+' : '') + fmtKrw(n);
}
// signed=false 면 양수에 '+' 를 붙이지 않는다. 달성률·배당수익률·비중
// 같은 '절대 퍼센트' 는 +가 어색하고, 수익률·변동률 같은 '변화 퍼센트'
// 만 +를 보여준다. 기본값은 true(기존 동작) — 호출부에서 명시.
// decimals 로 소수 자릿수를 조정한다(기본 2 = 기존 동작; 대시보드 도구 요약의
// 1자리 퍼센트 같은 화면 규칙을 이 옵션으로 흡수).
function fmtPct(n, signed = true, decimals = 2) {
  if (n === null || n === undefined) return '-';
  const prefix = signed && n > 0 ? '+' : '';
  return prefix + n.toFixed(decimals) + '%';
}

// 형제 도구 신호의 수치 — 기회 보드(opportunity-board.js)·종목 360°(analysis-360.js) 공용.
// 서버(services/ecosystem/signals.py metric)가 {label, value, unit} 로 준다. 모르는 값은 서버가 뺀다.
function fmtSignalMetric(item) {
  if (!item) return '-';
  if (item.unit === 'text') return String(item.value ?? '-');
  const n = Number(item.value);
  if (item.value === null || item.value === undefined || !Number.isFinite(n)) return '-';
  if (item.unit === '%') return fmtPct(n, false, n !== 0 && Math.abs(n) < 1 ? 3 : 2);
  if (item.unit === '%p') return `${n > 0 ? '+' : ''}${n.toFixed(2)}%p`;
  if (item.unit === 'pctile') return String(Math.round(n));
  if (item.unit === '원') return `${fmtKrw(n)}원`;
  return `${n.toLocaleString('ko-KR', { maximumFractionDigits: 1 })}${item.unit || ''}`;
}

// 후보의 거래대금 문구. 값을 모르면 0이 아니라 미확인으로 표시한다.
function fmtSignalLiquidity(liquidity) {
  const value = liquidity ? liquidity.value : null;
  if (value === null || value === undefined || !Number.isFinite(Number(value))) return '거래대금 미확인';
  const basis = liquidity.basis === 'avg20d' ? '20일 평균' : '당일 누적';
  return `${basis} ${fmtKrw(Number(value))}원`;
}

// 도구 딥링크. 레지스트리(ecosystem-links.js)가 이 코드를 받으면 지금 테마·보유 경유 링크를 만들고,
// data-vc-* 는 테마 전환 때 ecoRefreshLinks 가 href 를 다시 계산하는 표식이다. 아니면 서버가 준 URL 을 쓴다.
function signalToolLink(toolId, code, fallbackUrl) {
  const href = code && toolId && typeof ecoLinkHref === 'function' && typeof ecoStockPath === 'function'
    && ecoStockPath(toolId, code) ? ecoLinkHref('tool', toolId, { code }) : null;
  if (href) {
    return {
      href,
      attrs: ` data-vc-tool="${escapeHtml(toolId)}" data-vc-link="tool" data-vc-code="${escapeHtml(code)}"`,
    };
  }
  const url = String(fallbackUrl || '');
  return { href: /^https?:\/\//.test(url) ? portfolioIntegrationHref(url) : '#', attrs: '' };
}

function escapeHtml(value) {
  return String(value ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function safeExternalUrl(value) {
  if (!value) return '';
  try {
    const url = new URL(value, window.location.href);
    return ['http:', 'https:'].includes(url.protocol) ? url.href : '';
  } catch {
    return '';
  }
}

function buildReportPdfUrl(pdfUrl) {
  if (!pdfUrl) return '';
  return buildApiUrl(`/api/report-pdf?url=${encodeURIComponent(pdfUrl)}`);
}

function getReportCacheKey(stockCode) {
  return `report_cache:${stockCode}`;
}

function loadReportCache(stockCode) {
  try {
    const raw = safeStorageGet(getReportCacheKey(stockCode));
    if (!raw) return null;
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== 'object') return null;
    if (!parsed.savedAt || (Date.now() - parsed.savedAt) > REPORT_LOCAL_CACHE_TTL_MS) return null;
    return parsed;
  } catch {
    return null;
  }
}

function saveReportCache(stockCode, payload) {
  safeStorageSet(getReportCacheKey(stockCode), JSON.stringify({
    ...payload,
    savedAt: Date.now(),
  }));
}

function sameReport(a, b) {
  if (!a || !b) return false;
  return a.date === b.date && a.title === b.title && a.firm === b.firm && a.pdf_url === b.pdf_url;
}

function hasApiConfiguration() {
  return !IS_GITHUB_PAGES_SITE || Boolean(API_BASE_URL);
}

function requireApiConfiguration() {
  if (!hasApiConfiguration()) {
    throw new Error('GitHub Pages에서는 app-config.js의 apiBaseUrl에 FastAPI 서버 주소를 설정해야 합니다.');
  }
}

function focusMainContent() {
  const mainContent = document.getElementById('mainContent');
  if (!mainContent) return;
  try {
    mainContent.focus({ preventScroll: true });
  } catch (_) {
    mainContent.focus();
  }
  mainContent.scrollIntoView({ block: 'start' });
  if (window.history?.replaceState) {
    window.history.replaceState(null, '', '#mainContent');
  } else {
    window.location.hash = 'mainContent';
  }
}

function initSkipLink() {
  const skipLink = document.querySelector('.skip-link');
  if (!skipLink) return;
  skipLink.addEventListener('click', (event) => {
    event.preventDefault();
    focusMainContent();
  });
  skipLink.addEventListener('keydown', (event) => {
    if (event.key !== 'Enter' && event.key !== ' ') return;
    event.preventDefault();
    focusMainContent();
  });
}

document.addEventListener('DOMContentLoaded', initSkipLink);

// --- Toast notification system ---
function showToast(message, type = 'error', duration = 4000) {
  let container = document.getElementById('toastContainer');
  if (!container) {
    container = document.createElement('div');
    container.id = 'toastContainer';
    container.setAttribute('aria-live', 'polite');
    container.setAttribute('aria-atomic', 'false');
    container.style.cssText = 'position:fixed;top:16px;right:16px;z-index:10000;display:flex;flex-direction:column;gap:8px;pointer-events:none;';
    document.body.appendChild(container);
  }
  const toast = document.createElement('div');
  const colors = { error: '#dc2626', success: '#059669', warning: '#d97706', info: '#2563eb' };
  const liveType = type === 'error' || type === 'warning' ? 'alert' : 'status';
  toast.setAttribute('role', liveType);
  toast.setAttribute('aria-live', liveType === 'alert' ? 'assertive' : 'polite');
  toast.style.cssText = `background:${colors[type] || colors.error};color:white;padding:10px 16px;border-radius:8px;font-size:13px;max-width:360px;box-shadow:0 4px 12px rgba(0,0,0,0.15);pointer-events:auto;cursor:pointer;opacity:0;transition:opacity 0.2s;`;
  toast.textContent = message;
  toast.addEventListener('click', () => { toast.style.opacity = '0'; setTimeout(() => toast.remove(), 200); });
  container.appendChild(toast);
  requestAnimationFrame(() => { toast.style.opacity = '1'; });
  setTimeout(() => { toast.style.opacity = '0'; setTimeout(() => toast.remove(), 200); }, duration);
}

// --- Chart library lazy loader (ECharts for tablet+, uPlot for mobile) ---
const USE_UPLOT = window.innerWidth < 768;
let _chartLibLoaded = false;
let _chartLibLoading = null;
const CHART_LIB_TIMEOUT_MS = 12000;

function _showChartLoading() {
  document.querySelectorAll('.chart-canvas-wrap, .pf-nav-chart-container').forEach(el => {
    if (el.querySelector('.chart-loading')) return;
    const loader = document.createElement('div');
    loader.className = 'chart-loading';
    loader.innerHTML = '<div class="chart-loading-dot"></div><div class="chart-loading-dot"></div><div class="chart-loading-dot"></div>';
    el.appendChild(loader);
  });
}
function _hideChartLoading() {
  document.querySelectorAll('.chart-loading').forEach(el => el.remove());
}

const ECHARTS_CDN_URLS = [
  'https://cdn.jsdelivr.net/npm/echarts@5.6.0/dist/echarts.min.js',
  'https://cdnjs.cloudflare.com/ajax/libs/echarts/5.6.0/echarts.min.js',
  'https://unpkg.com/echarts@5.6.0/dist/echarts.min.js',
];

function _loadAssetWithFallback(urls, buildEl, { globalName = null, rejectOnExhaust = false } = {}) {
  return new Promise((resolve, reject) => {
    let index = 0;
    const tryNext = () => {
      if (globalName && window[globalName]) {
        resolve();
        return;
      }
      if (index >= urls.length) {
        if (rejectOnExhaust) reject(new Error(`Chart lib load failed: ${globalName || urls[0]}`));
        else resolve();
        return;
      }
      const el = buildEl(urls[index]);
      let settled = false;
      const cleanup = () => {
        settled = true;
        clearTimeout(timer);
      };
      const fail = () => {
        if (settled) return;
        cleanup();
        el.remove();
        index += 1;
        tryNext();
      };
      const timer = setTimeout(fail, CHART_LIB_TIMEOUT_MS);
      el.onload = () => {
        if (settled) return;
        cleanup();
        resolve();
      };
      el.onerror = fail;
      document.head.appendChild(el);
    };
    tryNext();
  });
}

function _loadScriptWithFallback(urls, globalName) {
  return _loadAssetWithFallback(
    urls,
    (url) => {
      const script = document.createElement('script');
      script.src = url;
      script.async = true;
      return script;
    },
    { globalName, rejectOnExhaust: true },
  );
}

function _loadStylesheetWithFallback(urls) {
  return _loadAssetWithFallback(urls, (url) => {
    const link = document.createElement('link');
    link.rel = 'stylesheet';
    link.href = url;
    return link;
  });
}

function loadChartLib(options = {}) {
  const silent = !!options.silent;
  const globalName = USE_UPLOT ? 'uPlot' : 'echarts';
  if (_chartLibLoaded || window[globalName]) {
    _chartLibLoaded = true;
    if (!silent) _hideChartLoading();
    return Promise.resolve();
  }
  if (_chartLibLoading) {
    if (!silent) _showChartLoading();
    return _chartLibLoading.finally(() => {
      if (!silent) _hideChartLoading();
    });
  }
  if (!silent) _showChartLoading();
  const scriptUrls = USE_UPLOT
    ? [
        'https://cdn.jsdelivr.net/npm/uplot@1.6.31/dist/uPlot.iife.min.js',
        'https://unpkg.com/uplot@1.6.31/dist/uPlot.iife.min.js',
      ]
    : ECHARTS_CDN_URLS;
  const promises = [_loadScriptWithFallback(scriptUrls, globalName)];
  if (USE_UPLOT) {
    promises.push(_loadStylesheetWithFallback([
      'https://cdn.jsdelivr.net/npm/uplot@1.6.31/dist/uPlot.min.css',
      'https://unpkg.com/uplot@1.6.31/dist/uPlot.min.css',
    ]));
  }
  _chartLibLoading = Promise.all(promises)
    .then(() => {
      if (!window[globalName]) throw new Error(`Chart lib loaded without ${globalName}`);
      _chartLibLoaded = true;
    })
    .catch(err => {
      _chartLibLoading = null;
      throw err;
    })
    .finally(() => {
      if (!silent) _hideChartLoading();
    });
  return _chartLibLoading;
}
// echarts 전용 로더. 모바일(USE_UPLOT)에서 밸류에이션 차트는 uPlot 을 쓰지만,
// 증권사 목표가 차트는 echarts API(scatter+legend+tooltip+클릭)에 의존하므로
// loadChartLib 와 별개로 echarts 를 보장 로드한다.
let _echartsLoading = null;
function loadEcharts() {
  if (typeof window !== 'undefined' && window.echarts) return Promise.resolve();
  if (_echartsLoading) return _echartsLoading;
  _echartsLoading = _loadScriptWithFallback(ECHARTS_CDN_URLS, 'echarts')
    .then(() => { if (!window.echarts) throw new Error('echarts load failed'); })
    .catch(err => { _echartsLoading = null; throw err; });
  return _echartsLoading;
}

/**
 * Map a return % to a blue-red color.
 * Negative → blue (#2563eb), zero → gray (#9ca3af), positive → red (#dc2626)
 * Clamped to [-range, +range] for full saturation.
 */
function returnToColor(pct, range = 20) {
  if (pct == null) return '#9ca3af';
  const t = Math.max(-1, Math.min(1, pct / range)); // -1 ~ +1
  const abs = Math.abs(t);
  // gray(156,163,175) → blue(37,99,235) or red(220,38,38)
  const gray = [156, 163, 175];
  const blue = [37, 99, 235];
  const red = [220, 38, 38];
  const target = t < 0 ? blue : red;
  const r = Math.round(gray[0] + (target[0] - gray[0]) * abs);
  const g = Math.round(gray[1] + (target[1] - gray[1]) * abs);
  const b = Math.round(gray[2] + (target[2] - gray[2]) * abs);
  return `#${r.toString(16).padStart(2,'0')}${g.toString(16).padStart(2,'0')}${b.toString(16).padStart(2,'0')}`;
}

function _hexToRgba(hex, alpha) {
  const r = parseInt(hex.slice(1,3), 16), g = parseInt(hex.slice(3,5), 16), b = parseInt(hex.slice(5,7), 16);
  return `rgba(${r},${g},${b},${alpha})`;
}

/**
 * Unified chart creation — ECharts on tablet+, uPlot on mobile.
 * Returns an object with .dispose() and .resize() methods.
 * @param {HTMLElement} container - div element
 * @param {Object} opts - { labels, values, color, smooth, fill, yMin, tooltipPrefix, yFormatter, connectNulls }
 */
// echarts 폭0 자가복구 — grid 가 display:none→grid 로 막 바뀐 직후처럼 레이아웃
// reflow 전에 init 되면 캔버스가 0 크기로 굳어 차트가 안 보인다(다른 종목을 갔다
// 와야 보이던 증상). 컨테이너가 실제 크기를 가지는 순간 한 번 resize 해서 그린다.
function _autoResizeOnLayout(ec, container) {
  if (container.clientWidth && container.clientHeight) return;  // 이미 정상
  let done = false, ro = null;
  const fix = () => {
    if (done) return;
    if (container.clientWidth && container.clientHeight) {
      done = true;
      try { ec.resize(); } catch (e) {}
      if (ro) ro.disconnect();
    }
  };
  if (typeof ResizeObserver !== 'undefined') {
    ro = new ResizeObserver(fix);
    ro.observe(container);
  }
  requestAnimationFrame(fix);  // ResizeObserver 미지원/누락 대비 폴백 한 프레임
}

function createLineChart(container, opts) {
  const { labels, values, color = '#3b82f6', smooth = 0.3, fill = true,
          yMin, tooltipPrefix = '', yFormatter, connectNulls = false, dataZoom = false } = opts;

  if (USE_UPLOT) {
    return _createUPlotChart(container, opts);
  } else {
    return _createEChartsChart(container, opts);
  }
}

function _createEChartsChart(container, opts) {
  const { labels, values, color = '#3b82f6', smooth = 0.3, fill = true,
          yMin, tooltipPrefix = '', yFormatter, tooltipFormatter, connectNulls = false, dataZoom = false } = opts;
  const textColor = cssToken('--text-secondary', '#888');
  const gridColor = cssToken('--border', '#333');

  const ec = echarts.init(container);
  const zoomComponents = dataZoom ? [
    { type: 'slider', height: 22, bottom: 4, borderColor: gridColor, fillerColor: _hexToRgba(color, 0.12),
      handleStyle: { color }, textStyle: { color: textColor, fontSize: 10 },
      labelFormatter: (_, val) => labels[Math.round(val)] || '' },
    // Wheel-zoom disabled — page scroll kept getting hijacked when the
    // cursor happened to be over the chart. Slider drag + click-drag pan
    // still work.
    { type: 'inside', zoomOnMouseWheel: false, moveOnMouseWheel: false },
  ] : [];
  const bottomPad = dataZoom ? 56 : 24;
  ec.setOption({
    grid: { left: yFormatter ? 65 : 50, right: 12, top: 10, bottom: bottomPad },
    dataZoom: zoomComponents,
    xAxis: {
      type: 'category',
      data: labels,
      axisLine: { lineStyle: { color: gridColor } },
      axisLabel: { color: textColor, fontSize: 10 },
      splitLine: { show: false },
    },
    yAxis: {
      type: 'value',
      min: yMin,
      axisLine: { show: false },
      axisLabel: { color: textColor, fontSize: 10, formatter: yFormatter },
      splitLine: { lineStyle: { color: gridColor, width: 0.5 } },
    },
    tooltip: {
      trigger: 'axis',
      formatter(params) {
        const p = params[0];
        const val = p.value == null || p.value === '-' ? 'N/A' : (tooltipPrefix + (tooltipFormatter ? tooltipFormatter(p.value) : Number(p.value).toLocaleString()));
        return `${labels[p.dataIndex]}<br/>${val}`;
      },
    },
    series: [{
      type: 'line',
      data: values.map(v => v === null ? '-' : v),
      smooth,
      symbol: values.length > 30 ? 'none' : 'circle',
      symbolSize: values.length > 60 ? 0 : 4,
      lineStyle: { color, width: 2 },
      itemStyle: { color },
      areaStyle: fill ? {
        color: new echarts.graphic.LinearGradient(0, 0, 0, 1, [
          { offset: 0, color: _hexToRgba(color, 0.25) },
          { offset: 1, color: _hexToRgba(color, 0.0) },
        ]),
      } : undefined,
      connectNulls,
    }],
  });
  _autoResizeOnLayout(ec, container);
  return ec;
}

function _createUPlotChart(container, opts) {
  const { labels, values, color = '#3b82f6', fill = true, yMin, yFormatter } = opts;
  container.innerHTML = '';
  const w = container.clientWidth;
  const h = container.clientHeight || 220;

  // uPlot needs numeric x-axis — use index
  const xData = labels.map((_, i) => i);
  const yData = values.map(v => v === null ? null : v);
  const data = [xData, yData];

  const textColor = cssToken('--text-secondary', '#888');
  const gridColor = cssToken('--border', '#e0e0e0');

  const uOpts = {
    width: w,
    height: h,
    cursor: { show: true, drag: { x: false, y: false } },
    select: { show: false },
    legend: { show: false },
    axes: [
      {
        stroke: textColor,
        grid: { stroke: gridColor, width: 0.5 },
        values: (_, splits) => splits.map(i => labels[Math.round(i)] || ''),
        font: '10px sans-serif',
        ticks: { stroke: gridColor, width: 0.5 },
      },
      {
        stroke: textColor,
        grid: { stroke: gridColor, width: 0.5 },
        values: yFormatter ? (_, splits) => splits.map(v => yFormatter(v)) : undefined,
        font: '10px sans-serif',
        ticks: { stroke: gridColor, width: 0.5 },
      },
    ],
    scales: {
      y: { min: yMin },
    },
    series: [
      {},
      {
        stroke: color,
        width: 2,
        fill: fill ? _hexToRgba(color, 0.12) : undefined,
        points: { show: values.length <= 30, size: 4, stroke: color, fill: color },
      },
    ],
  };

  const chart = new uPlot(uOpts, data, container);

  // 컨테이너가 아직 레이아웃되지 않아(예: 뷰가 display:none 인 상태로 렌더) 폭이 0이면
  // uPlot 이 0 폭으로 굳어 빈 차트가 된다. ResizeObserver 로 컨테이너가 실제 폭을 갖는
  // 순간(뷰가 보일 때·회전·창 크기 변경) 자동으로 다시 사이즈를 맞춰 자가 치유한다.
  let _ro = null;
  if (typeof ResizeObserver !== 'undefined') {
    _ro = new ResizeObserver(() => {
      const cw = container.clientWidth;
      if (cw <= 0) return;
      const ch = container.clientHeight || h;
      // 폭이 바뀌면 다시 맞춘다. 그리고 0폭으로 생성됐다가 뷰가 보이며 폭이 생긴
      // 경우 setSize 만으로는 시리즈(선)가 다시 그려지지 않을 때가 있어 redraw 로
      // 강제 재그리기한다(크기 동일해도 1회 페인트 보정).
      if (cw !== chart.width || ch !== chart.height) chart.setSize({ width: cw, height: ch });
      chart.redraw();
    });
    _ro.observe(container);
  }

  // Return ECharts-compatible interface
  return {
    dispose() { if (_ro) { _ro.disconnect(); _ro = null; } chart.destroy(); },
    resize() {
      const cw = container.clientWidth;
      if (cw <= 0) return;
      chart.setSize({ width: cw, height: container.clientHeight || h });
      chart.redraw();
    },
    _uplot: chart,
  };
}

function updateAnalyticsAuthState() {
  if (IS_LOCALHOST || typeof gtag !== 'function') return;
  gtag('set', 'user_properties', {
    login_state: currentUser ? 'logged_in' : 'guest',
  });
}

// ── 접근성: 차트 대체 텍스트 (ST-05) ─────────────────────────────────
// echarts 는 canvas 로 렌더링하므로 스크린 리더가 내용을 읽지 못한다.
// describeChart() 는 차트 컨테이너에 role="img" + aria-label(요약 문구)을
// 붙이고, 선택적으로 핵심 데이터를 숨김 표(.sr-only-chart-table)로 제공해
// 보조기기가 수치까지 읽을 수 있게 한다. 텍스트/표는 이미 차트가 그려진
// 컨테이너의 자식으로 들어가므로 시각적 렌더링에 영향을 주지 않는다(sr-only).
const CHART_A11Y_TABLE_CLASS = 'sr-only-chart-table';

function describeChart(container, label, options) {
  if (!container) return;
  // canvas 자체는 보조기기가 무시하도록 aria-hidden. 대체 텍스트는 컨테이너에.
  const canvas = container.querySelector('canvas, svg');
  if (canvas) canvas.setAttribute('aria-hidden', 'true');
  container.setAttribute('role', 'img');
  if (label) container.setAttribute('aria-label', label);

  // 핵심 데이터를 숨김 표로 제공(옵션). 이미 있으면 갱신.
  const rows = (options && options.rows) || null;
  let table = container.querySelector('.' + CHART_A11Y_TABLE_CLASS);
  if (!rows) {
    if (table) table.remove();
    return;
  }
  if (!table) {
    table = document.createElement('table');
    table.className = CHART_A11Y_TABLE_CLASS;
    container.appendChild(table);
  }
  // 헤더 + 본문을 안전하게 구성(모든 값을 텍스트 노드로).
  table.replaceChildren();
  if (options && options.caption) {
    const cap = document.createElement('caption');
    cap.textContent = options.caption;
    table.appendChild(cap);
  }
  if (options && options.headers && options.headers.length) {
    const thead = document.createElement('thead');
    const tr = document.createElement('tr');
    for (const h of options.headers) {
      const th = document.createElement('th');
      th.textContent = String(h ?? '');
      tr.appendChild(th);
    }
    thead.appendChild(tr);
    table.appendChild(thead);
  }
  const tbody = document.createElement('tbody');
  for (const row of rows) {
    const tr = document.createElement('tr');
    for (const cell of row) {
      const td = document.createElement('td');
      td.textContent = String(cell ?? '');
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
  table.appendChild(tbody);
}

// ── 안전한 Web Storage 접근 (R12-F7) ─────────────────────────────────
// 사파리 사설 모드·쿠키 차단·저장소 용량 초과에서는 localStorage/sessionStorage
// 의 *접근 자체*(getter)나 setItem 이 예외를 던진다. 그 예외가 최상위 스크립트에서
// 새면 그 파일 나머지(초기화·이벤트 배선)가 통째로 죽으므로, 저장소는 항상 이
// 헬퍼를 거친다. 저장은 부가 기능이다 — 실패하면 기본값으로 계속 동작한다.
function _vcStorageArea(area) {
  return area === 'session' ? window.sessionStorage : window.localStorage;
}

function safeStorageGet(key, fallback = null, area = 'local') {
  try {
    const value = _vcStorageArea(area).getItem(key);
    return value == null ? fallback : value;
  } catch (_) {
    return fallback;
  }
}

function safeStorageSet(key, value, area = 'local') {
  try {
    _vcStorageArea(area).setItem(key, String(value));
    return true;
  } catch (_) {
    return false;
  }
}

function safeStorageRemove(key, area = 'local') {
  try {
    _vcStorageArea(area).removeItem(key);
    return true;
  } catch (_) {
    return false;
  }
}

// ── CSS 토큰·테마 (D-07) ─────────────────────────────────────────────
// 차트는 렌더 시점의 CSS 변수 값을 옵션에 굽는다. 토큰이 비어 있으면(jsdom·CSS
// 미로드) 폴백을 쓴다 — 폴백은 각 토큰의 라이트 정의와 같게 넘길 것.
function cssToken(name, fallback = '') {
  try {
    const value = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
    return value || fallback;
  } catch (_) {
    return fallback;
  }
}

// 허브 CSS 는 [data-theme="dark"] 만 다크로 칠한다(속성 없음 = 라이트) —
// 판정도 그와 똑같이 속성만 본다.
function isDarkTheme() {
  return document.documentElement.getAttribute('data-theme') === 'dark';
}

function currentTheme() {
  return isDarkTheme() ? 'dark' : 'light';
}

// ── 가시성 인지 폴링 (F1-F3) ─────────────────────────────────────────
// schedulePoll(name, fn, ms, {when, freshMs, refreshOnVisible, runNow})
// - 같은 name 으로 다시 부르면 이전 타이머를 먼저 해제한다(중복 타이머 없음).
// - 탭이 숨으면(visibilitychange → hidden) 인터벌을 멈추고, 다시 보이면 마지막
//   실행이 freshMs(기본 = ms)보다 오래됐을 때만 즉시 한 번 실행한 뒤 재개한다.
// - 틱 시점에 숨어 있거나 when() 이 false 면 건너뛴다. 이전 실행(Promise)이
//   아직 안 끝났으면 겹쳐 쏘지 않는다(단, 주기 x3 넘게 걸려 있으면 멈춤으로 보고 재실행).
// 숨김 판정은 visibilityState === 'hidden' 만 본다(jsdom 기본값 'prerender' 는
// 보이는 것으로 취급 — 테스트 하니스가 타이머를 그대로 돌릴 수 있게).
const _vcPolls = new Map();
let _vcPollVisibilityWired = false;

function _vcPageHidden() {
  return typeof document !== 'undefined' && document.visibilityState === 'hidden';
}

function _vcPollArm(poll) {
  if (poll.timer != null || poll.cancelled) return;
  poll.timer = setInterval(() => _vcPollRun(poll), poll.intervalMs);
}

function _vcPollDisarm(poll) {
  if (poll.timer == null) return;
  clearInterval(poll.timer);
  poll.timer = null;
}

// 이전 실행이 이 배수 x 주기보다 오래 안 끝나면(응답 없는 요청) 멈춘 것으로 보고
// 다시 쏜다 — 한 번 걸린 요청 때문에 폴링이 영영 끊기지 않게.
const _VC_POLL_STUCK_FACTOR = 3;

function _vcPollRun(poll) {
  if (poll.cancelled || _vcPageHidden()) return false;
  if (poll.running && Date.now() - poll.lastRunAt < poll.intervalMs * _VC_POLL_STUCK_FACTOR) return false;
  if (poll.when) {
    let allowed = false;
    try { allowed = !!poll.when(); } catch (_) { allowed = false; }
    if (!allowed) return false;
  }
  poll.lastRunAt = Date.now();
  const run = (poll.runId || 0) + 1;
  poll.runId = run;
  poll.running = true;
  let result;
  try {
    result = poll.fn();
  } catch (e) {
    poll.running = false;
    console.warn(`poll ${poll.name} failed`, e);
    return true;
  }
  if (result && typeof result.then === 'function') {
    Promise.resolve(result)
      .catch((e) => console.warn(`poll ${poll.name} failed`, e))
      // 멈춤으로 간주돼 새 실행이 시작됐다면, 늦게 끝난 옛 실행이 플래그를 풀지 않는다.
      .then(() => { if (poll.runId === run) poll.running = false; });
  } else {
    poll.running = false;
  }
  return true;
}

function _vcPollHandleVisibility() {
  const hidden = _vcPageHidden();
  for (const poll of [..._vcPolls.values()]) {
    if (hidden) {
      _vcPollDisarm(poll);
      continue;
    }
    if (poll.refreshOnVisible && Date.now() - poll.lastRunAt >= poll.freshMs) _vcPollRun(poll);
    _vcPollArm(poll);
  }
}

function cancelPoll(name) {
  const poll = _vcPolls.get(name);
  if (!poll) return false;
  poll.cancelled = true;
  _vcPollDisarm(poll);
  _vcPolls.delete(name);
  return true;
}

function schedulePoll(name, fn, intervalMs, options = {}) {
  cancelPoll(name);
  const poll = {
    name,
    fn,
    intervalMs,
    freshMs: options.freshMs != null ? options.freshMs : intervalMs,
    when: typeof options.when === 'function' ? options.when : null,
    refreshOnVisible: options.refreshOnVisible !== false,
    // 호출부가 보통 직전에 한 번 직접 불러 두므로 '방금 실행됨'으로 시작한다.
    lastRunAt: options.runNow ? 0 : Date.now(),
    timer: null,
    running: false,
    runId: 0,
    cancelled: false,
  };
  _vcPolls.set(name, poll);
  if (!_vcPollVisibilityWired && typeof document !== 'undefined') {
    document.addEventListener('visibilitychange', _vcPollHandleVisibility);
    _vcPollVisibilityWired = true;
  }
  // 숨은 채 시작한 탭이라도 인터벌은 건다(틱이 알아서 건너뛴다) — 첫
  // visibilitychange 부터는 위 핸들러가 멈춤/재개를 맡는다.
  _vcPollArm(poll);
  if (options.runNow) _vcPollRun(poll);
  return {
    name,
    cancel: () => (_vcPolls.get(name) === poll ? cancelPoll(name) : false),
    runNow: () => _vcPollRun(poll),
    markFresh: () => { poll.lastRunAt = Date.now(); },
    isActive: () => !poll.cancelled,
  };
}

// --- 공통 종목 링크 -------------------------------------------------------
// 심층 분석 카드·팝오버·스크리너 등 어디서든 종목명을 누르면 같은 SPA 안에서
// 종목분석으로 이동한다. 진짜 <a href="/analysis?code="> 라서 새 탭(⌘/가운데
// 클릭)·주소 복사도 그대로 되고, 일반 클릭만 아래 위임 핸들러가 가로챈다.
const VC_STOCK_LINK_CODE_RE = /^[0-9][0-9A-Z]{5}$/;

function stockLinkHtml(code, innerHtml, title = '종목 분석 열기') {
  const c = String(code || '').trim().toUpperCase();
  if (!VC_STOCK_LINK_CODE_RE.test(c)) return innerHtml;
  return `<a href="/analysis?code=${encodeURIComponent(c)}" class="vc-stock-link" data-candle-code="${c}" title="${escapeHtml(title)}">${innerHtml}</a>`;
}

function vcStockCodeFromAnalysisHref(href) {
  try {
    const url = new URL(href, window.location.origin);
    if (url.origin !== window.location.origin || url.pathname !== '/analysis') return null;
    const code = String(url.searchParams.get('code') || '').trim().toUpperCase();
    return VC_STOCK_LINK_CODE_RE.test(code) ? code : null;
  } catch (e) {
    return null;
  }
}

(function initVcStockLinks() {
  if (typeof document === 'undefined') return;
  document.addEventListener('click', (e) => {
    if (e.defaultPrevented || e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
    const link = e.target.closest?.('a[href^="/analysis?"]');
    if (!link || link.target === '_blank') return;
    const code = vcStockCodeFromAnalysisHref(link.getAttribute('href'));
    if (!code || typeof switchView !== 'function' || typeof analyzeStock !== 'function') return;
    e.preventDefault();
    if (typeof pfCloseSummaryContributors === 'function') pfCloseSummaryContributors();
    switchView('analysis');
    analyzeStock(code);
  });
})();
