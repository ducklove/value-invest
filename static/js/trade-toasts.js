// 체결 알림 팝업. NH 체결통보(이 화면·주문 API·MTS/HTS 등 외부 주문 모두)를 화면 오른쪽 아래에
// 잠깐 띄운다. 포커스를 가져가지 않고, 마우스를 올리면 사라지기를 멈춘다.
// 메시지는 서버 공용 소켓(quote-manager.js → window 'vi:fill')으로 온다.
// 설정(팝업·소리·외부 체결 포함)은 /api/orders/notify-settings, 화면은 포트폴리오 🔔 알림 창.
// 전역 의존(utils.js): apiFetchJson, safeStorageGet, safeStorageSet.
const TRADE_TOAST_MS = 5000;
const TRADE_TOAST_HOVER_MS = 2000;
const TRADE_TOAST_MAX = 4;
const TRADE_TOAST_SOUND_KEY = 'vi_trade_toast_sound';
const TRADE_TOAST_ORIGIN = { hub: '이 화면 주문', api: 'API 주문', algo: '분할 주문', external: '외부 주문' };
const TRADE_TOAST_SIDE = { buy: '매수', sell: '매도' };

const TradeToasts = {
  settings: null,
  loading: null,
  audio: null,
  tab: Math.random().toString(36).slice(2),
  seen: [],
};

function tradeToastDefaults() { return { popup: true, sound: true, external: true, suggest: true }; }

async function tradeToastSettings(force = false) {
  if (TradeToasts.settings && !force) return TradeToasts.settings;
  if (!TradeToasts.loading || force) {
    TradeToasts.loading = (async () => {
      let data = null;
      try { data = await apiFetchJson('/api/orders/notify-settings', { fallback: null }); } catch (_) { data = null; }
      TradeToasts.settings = { ...tradeToastDefaults(), ...(data || {}) };
      return TradeToasts.settings;
    })().finally(() => { TradeToasts.loading = null; });
  }
  return TradeToasts.loading;
}

async function tradeToastSaveSettings(patch) {
  const data = await apiFetchJson('/api/orders/notify-settings', {
    method: 'PUT', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(patch),
    errorMessage: '체결 알림 설정을 저장하지 못했습니다.',
  });
  TradeToasts.settings = { ...tradeToastDefaults(), ...(data || {}) };
  return TradeToasts.settings;
}

function _tradeToastNum(value, digits = 0) {
  const number = Number(value);
  return Number.isFinite(number) ? number.toLocaleString('ko-KR', { maximumFractionDigits: digits }) : '—';
}

function _tradeToastContainer() {
  let box = document.getElementById('tradeToasts');
  if (!box) {
    box = document.createElement('div');
    box.id = 'tradeToasts';
    box.className = 'trade-toasts';
    // 알림만 읽어 주고 포커스는 옮기지 않는다.
    box.setAttribute('role', 'status');
    box.setAttribute('aria-live', 'polite');
    box.setAttribute('aria-atomic', 'false');
    document.body.appendChild(box);
  }
  return box;
}

// 모달 대화상자(주문 창 등)는 브라우저 최상위 층(top layer)에 떠서 z-index 와 상관없이 본문과
// 이 팝업을 어두운 배경 아래로 덮는다. 열린 모달이 있으면 팝업 상자를 그 안으로 옮겨 위에 보이게 하고,
// 모달이 닫히면 본문으로 돌린다. 상자는 position:fixed 라 어느 부모 아래서도 화면 구석에 붙는다.
function _tradeToastIsModal(dialog) {
  try { return dialog.matches(':modal'); } catch (_) { return false; }
}

function _tradeToastHost() {
  const modals = [...document.querySelectorAll('dialog[open]')].filter(_tradeToastIsModal);
  return modals[modals.length - 1] || document.body;
}

function _tradeToastPlace(box) {
  const host = _tradeToastHost();
  if (box.parentElement !== host) host.appendChild(box);
}

document.addEventListener('close', event => {
  const box = document.getElementById('tradeToasts');
  if (box && event.target instanceof Element && event.target !== box && event.target.contains(box)) _tradeToastPlace(box);
}, true);

function _tradeToastDismiss(toast) {
  if (!toast.isConnected || toast.dataset.leaving) return;
  toast.dataset.leaving = '1';
  clearTimeout(toast._timer);
  toast.classList.remove('is-visible');
  setTimeout(() => toast.remove(), 200);
}

function _tradeToastArm(toast, ms) {
  clearTimeout(toast._timer);
  toast._timer = setTimeout(() => _tradeToastDismiss(toast), ms);
}

function tradeToastShow(fill) {
  const box = _tradeToastContainer();
  _tradeToastPlace(box);
  const side = TRADE_TOAST_SIDE[fill.side] || '';
  const toast = document.createElement('div');
  toast.className = `trade-toast${fill.side ? ` is-${fill.side}` : ''}`;
  toast.dataset.fillId = fill.id || '';
  const title = document.createElement('strong');
  title.className = 'trade-toast-title';
  title.textContent = `${side ? side + ' ' : ''}체결 · ${fill.name || fill.code || ''}`;
  const amount = document.createElement('span');
  amount.className = 'trade-toast-amount';
  amount.textContent = `${_tradeToastNum(fill.quantity)}주 @ ${_tradeToastNum(fill.price, 2)}원`;
  const meta = document.createElement('small');
  meta.className = 'trade-toast-meta';
  meta.textContent = [fill.account_name || 'NH', TRADE_TOAST_ORIGIN[fill.origin] || '', fill.market || '', fill.time || '',
    fill.environment === 'mock' ? '모의' : ''].filter(Boolean).join(' · ');
  toast.append(title, amount, meta);
  // 클릭은 닫기만 한다. 버튼이 아니므로 탭 이동이나 포커스를 받지 않는다.
  toast.addEventListener('click', () => _tradeToastDismiss(toast));
  toast.addEventListener('mouseenter', () => clearTimeout(toast._timer));
  toast.addEventListener('mouseleave', () => _tradeToastArm(toast, TRADE_TOAST_HOVER_MS));
  box.appendChild(toast);
  while (box.children.length > TRADE_TOAST_MAX) box.firstElementChild.remove();
  requestAnimationFrame(() => toast.classList.add('is-visible'));
  _tradeToastArm(toast, TRADE_TOAST_MS);
  return toast;
}

// 브라우저는 사용자 조작 전에는 소리를 막으므로 첫 조작에서 오디오를 준비한다.
function _tradeToastUnlockAudio() {
  const Context = window.AudioContext || window.webkitAudioContext;
  if (!Context) return;
  try {
    TradeToasts.audio = TradeToasts.audio || new Context();
    if (TradeToasts.audio.state === 'suspended') TradeToasts.audio.resume().catch(() => {});
  } catch (_) {
    TradeToasts.audio = null;
  }
}

function _tradeToastPlay(fill) {
  const audio = TradeToasts.audio;
  if (!audio || audio.state !== 'running') return false;
  // 매수는 올라가는 두 음, 매도는 내려가는 두 음. 짧고 작게.
  const notes = fill.side === 'sell' ? [784, 587] : [659, 988];
  const start = audio.currentTime + 0.01;
  notes.forEach((frequency, index) => {
    const osc = audio.createOscillator();
    const gain = audio.createGain();
    const at = start + index * 0.13;
    osc.type = 'sine';
    osc.frequency.value = frequency;
    gain.gain.setValueAtTime(0.0001, at);
    gain.gain.exponentialRampToValueAtTime(0.08, at + 0.015);
    gain.gain.exponentialRampToValueAtTime(0.0001, at + 0.12);
    osc.connect(gain).connect(audio.destination);
    osc.start(at);
    osc.stop(at + 0.13);
  });
  return true;
}

// 같은 체결을 열린 탭마다 받는다. 소리는 한 탭만 낸다(보이는 탭이 먼저 차지한다).
function _tradeToastClaimSound(id) {
  const read = () => { try { return JSON.parse(safeStorageGet(TRADE_TOAST_SOUND_KEY, 'null')); } catch (_) { return null; } };
  const delay = document.visibilityState === 'visible' ? 0 : 150;
  return new Promise(resolve => {
    setTimeout(() => {
      const current = read();
      if (current?.id === id && current.tab !== TradeToasts.tab) { resolve(false); return; }
      if (!safeStorageSet(TRADE_TOAST_SOUND_KEY, JSON.stringify({ id, tab: TradeToasts.tab, at: Date.now() }))) { resolve(true); return; }
      setTimeout(() => { const after = read(); resolve(!after || after.id !== id || after.tab === TradeToasts.tab); }, 60);
    }, delay);
  });
}

async function tradeToastHandle(fill) {
  if (!fill || fill.type !== 'fill') return;
  if (fill.id) {
    if (TradeToasts.seen.includes(fill.id)) return;
    TradeToasts.seen.push(fill.id);
    if (TradeToasts.seen.length > 200) TradeToasts.seen.shift();
  }
  const settings = await tradeToastSettings();
  if (fill.origin === 'external' && !settings.external) return;
  if (settings.popup) tradeToastShow(fill);
  if (settings.sound && TradeToasts.audio?.state === 'running' && await _tradeToastClaimSound(fill.id || String(Date.now()))) {
    _tradeToastPlay(fill);
  }
}

window.addEventListener('vi:fill', event => { tradeToastHandle(event.detail); });
for (const type of ['pointerdown', 'keydown']) {
  window.addEventListener(type, _tradeToastUnlockAudio, { capture: true, passive: true });
}
