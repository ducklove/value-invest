// 체결 알림 팝업(static/js/trade-toasts.js): 구석에 잠깐 떴다 사라지고, 포커스를 가져가지 않으며,
// 설정(팝업·소리·외부 체결)을 따르고, 같은 체결은 한 번만·소리는 한 탭만 낸다.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { JSDOM } from 'jsdom';

const utilsScript = readFileSync(new URL('../../static/js/utils.js', import.meta.url), 'utf8');
const toastScript = readFileSync(new URL('../../static/js/trade-toasts.js', import.meta.url), 'utf8');

function installFakeTimers(w) {
  const timers = new Map();
  let nextId = 1;
  let now = 0;
  w.setTimeout = (fn, ms = 0) => { const id = nextId++; timers.set(id, { fn, at: now + ms }); return id; };
  w.clearTimeout = id => timers.delete(id);
  w.requestAnimationFrame = fn => w.setTimeout(fn, 0);
  async function tick(ms) {
    const end = now + ms;
    for (;;) {
      let due = null;
      for (const [id, timer] of timers) if (timer.at <= end && (!due || timer.at < due[1].at)) due = [id, timer];
      if (!due) break;
      timers.delete(due[0]);
      now = due[1].at;
      due[1].fn();
      await new Promise(resolve => setImmediate(resolve));
    }
    now = end;
    await new Promise(resolve => setImmediate(resolve));
  }
  return { tick };
}

function setup({ settings = { popup: true, sound: true, external: true } } = {}) {
  const dom = new JSDOM('<body><input id="typing"></body>', { url: 'https://example.test/portfolio', runScripts: 'outside-only', pretendToBeVisual: true });
  const w = dom.window;
  const clock = installFakeTimers(w);
  const tones = [];
  class FakeAudio {
    constructor() { this.state = 'suspended'; this.currentTime = 0; this.destination = {}; }
    resume() { this.state = 'running'; return Promise.resolve(); }
    createOscillator() { const osc = { frequency: {}, connect: node => node, start() {}, stop() {} }; tones.push(osc); return osc; }
    createGain() { return { gain: { setValueAtTime() {}, exponentialRampToValueAtTime() {} }, connect: node => node }; }
  }
  w.AudioContext = FakeAudio;
  w.eval(utilsScript);
  const calls = [];
  w.apiFetchJson = async (path, options = {}) => {
    calls.push({ path, options });
    if (options.method === 'PUT') { settings = { ...settings, ...JSON.parse(options.body) }; return settings; }
    return settings;
  };
  w.eval(toastScript);
  const fill = (changes = {}) => ({ type: 'fill', id: `f-${Math.random()}`, account_id: 'acc-1', account_name: 'NH 주식', environment: 'live',
    origin: 'hub', code: '005930', name: '삼성전자', side: 'buy', quantity: 3, price: 70100, time: '10:05:12', order_no: '5001', ...changes });
  const emit = async detail => { w.dispatchEvent(new w.CustomEvent('vi:fill', { detail })); await clock.tick(0); await clock.tick(0); };
  const toasts = () => [...w.document.querySelectorAll('#tradeToasts .trade-toast')];
  return { w, clock, calls, tones, fill, emit, toasts };
}

test('체결은 오른쪽 아래 상태 영역에 뜨고 포커스를 옮기지 않으며 5초 뒤 사라진다', async () => {
  const s = setup();
  const input = s.w.document.getElementById('typing');
  input.focus();
  await s.emit(s.fill());
  const box = s.w.document.getElementById('tradeToasts');
  assert.equal(box.getAttribute('role'), 'status');
  assert.equal(box.getAttribute('aria-live'), 'polite');
  assert.equal(s.toasts().length, 1);
  assert.match(s.toasts()[0].textContent, /매수 체결 · 삼성전자/);
  assert.match(s.toasts()[0].textContent, /3주 @ 70,100원/);
  assert.match(s.toasts()[0].textContent, /NH 주식 · 이 화면 주문 · 10:05:12/);
  assert.ok(s.toasts()[0].classList.contains('is-buy'));
  assert.equal(s.w.document.activeElement, input);
  assert.equal(s.toasts()[0].querySelector('button,a,[tabindex]'), null);
  await s.clock.tick(4900);
  assert.equal(s.toasts().length, 1);
  await s.clock.tick(400);
  assert.equal(s.toasts().length, 0);
});

test('마우스를 올리면 사라지지 않고, 내리면 잠시 뒤 사라진다. 같은 체결은 한 번만 뜬다', async () => {
  const s = setup();
  const fill = s.fill({ side: 'sell', origin: 'external', environment: 'mock' });
  await s.emit(fill);
  await s.emit(fill);
  assert.equal(s.toasts().length, 1);
  assert.match(s.toasts()[0].textContent, /매도 체결/);
  assert.match(s.toasts()[0].textContent, /외부 주문 · 10:05:12 · 모의/);
  s.toasts()[0].dispatchEvent(new s.w.Event('mouseenter'));
  await s.clock.tick(20000);
  assert.equal(s.toasts().length, 1);
  s.toasts()[0].dispatchEvent(new s.w.Event('mouseleave'));
  await s.clock.tick(2300);
  assert.equal(s.toasts().length, 0);
});

test('설정을 따른다: 팝업 끄기, 외부 체결 제외', async () => {
  const s = setup({ settings: { popup: true, sound: false, external: false } });
  await s.emit(s.fill({ origin: 'external' }));
  assert.equal(s.toasts().length, 0);
  await s.emit(s.fill({ origin: 'api' }));
  assert.equal(s.toasts().length, 1);
  assert.match(s.toasts()[0].textContent, /API 주문/);
  await s.w.tradeToastSaveSettings({ popup: false });
  assert.deepEqual(JSON.parse(s.calls.at(-1).options.body), { popup: false });
  await s.emit(s.fill());
  assert.equal(s.toasts().length, 1);
});

test('한꺼번에 많이 와도 최근 4개만 보인다', async () => {
  const s = setup();
  for (let i = 0; i < 6; i += 1) await s.emit(s.fill({ quantity: i + 1 }));
  assert.equal(s.toasts().length, 4);
  assert.match(s.toasts()[0].textContent, /3주/);
});

test('소리는 첫 조작 뒤에만, 같은 체결은 한 탭만 낸다', async () => {
  const s = setup();
  await s.emit(s.fill());
  assert.equal(s.tones.length, 0);  // 사용자 조작 전에는 오디오가 잠겨 있다.
  s.w.dispatchEvent(new s.w.Event('pointerdown'));
  await s.clock.tick(0);
  await s.emit(s.fill({ id: 'mine' }));
  await s.clock.tick(300);
  assert.equal(s.tones.length, 2);
  // 다른 탭이 이미 소리를 낸 체결은 건너뛴다.
  s.w.localStorage.setItem('vi_trade_toast_sound', JSON.stringify({ id: 'other-tab-fill', tab: 'other', at: Date.now() }));
  await s.emit(s.fill({ id: 'other-tab-fill' }));
  await s.clock.tick(300);
  assert.equal(s.tones.length, 2);
  assert.equal(s.toasts().length, 3);  // 팝업은 탭마다 뜬다.
});

test('🔔 알림 창의 체결 알림 설정은 현재 값을 보여 주고 바꾸면 바로 저장한다', async () => {
  const alertsScript = readFileSync(new URL('../../static/js/portfolio-alerts.js', import.meta.url), 'utf8');
  const s = setup({ settings: { popup: true, sound: true, external: false, suggest: true } });
  s.w.document.body.insertAdjacentHTML('beforeend', '<div id="pfAlertTradeToasts"></div>');
  s.w.eval(alertsScript);
  await s.w.pfAlertsLoadTradeToasts();
  const box = key => s.w.document.querySelector(`[data-trade-toast="${key}"]`);
  assert.deepEqual(['popup', 'sound', 'external', 'suggest'].map(key => box(key).checked), [true, true, false, true]);
  assert.match(box('suggest').closest('label').textContent, /분할 주문·교체 매매 제안 \(텔레그램\)/);
  box('sound').checked = false;
  box('sound').dispatchEvent(new s.w.Event('change', { bubbles: true }));
  await s.clock.tick(0);
  const put = s.calls.find(call => call.options.method === 'PUT');
  assert.deepEqual(JSON.parse(put.options.body), { sound: false });
  assert.equal(s.w.document.getElementById('pfAlertTradeToastStatus').textContent, '저장했습니다.');
  // 분할 주문·교체 매매 제안 토글도 같은 설정 API로 왕복 저장한다.
  box('suggest').checked = false;
  box('suggest').dispatchEvent(new s.w.Event('change', { bubbles: true }));
  await s.clock.tick(0);
  assert.deepEqual(JSON.parse(s.calls.at(-1).options.body), { suggest: false });
  // 저장한 값이 팝업 동작에 바로 반영된다.
  s.w.dispatchEvent(new s.w.Event('pointerdown'));
  await s.emit(s.fill({ id: 'after-save' }));
  await s.clock.tick(300);
  assert.equal(s.tones.length, 0);
});

test('주문 창 같은 모달이 열려 있으면 팝업을 그 안으로 옮겨 어두운 배경 위에 보이고, 닫히면 본문으로 돌아온다', async () => {
  const { w, emit, toasts } = setup();
  // jsdom 에는 showModal·:modal 이 없다 — 모달 여부만 흉내 낸다.
  const dialog = w.document.createElement('dialog');
  dialog.innerHTML = '<p>주문</p>';
  w.document.body.appendChild(dialog);
  const matches = w.Element.prototype.matches;
  w.Element.prototype.matches = function (selector) {
    return selector === ':modal' ? this === dialog && this.open : matches.call(this, selector);
  };
  dialog.open = true;
  await emit({ type: 'fill', id: 'm1', origin: 'hub', code: '005930', name: '삼성전자', side: 'sell', quantity: 15, price: 1889, time: '15:15:40', market: 'NXT' });
  assert.equal(toasts().length, 1);
  assert.match(toasts()[0].querySelector('.trade-toast-meta').textContent, /이 화면 주문 · NXT · 15:15:40/);
  assert.equal(w.document.getElementById('tradeToasts').parentElement, dialog, '열린 모달 안에 둔다');
  assert.match(toasts()[0].textContent, /매도 체결/);

  dialog.open = false;
  dialog.dispatchEvent(new w.Event('close'));
  assert.equal(w.document.getElementById('tradeToasts').parentElement, w.document.body, '모달이 닫히면 본문으로');
  assert.equal(toasts().length, 1, '떠 있던 팝업은 그대로 남는다');
});
