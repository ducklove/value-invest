// NH 국내주식 분할 주문 화면 (지연 로드 그룹 'order', portfolio-broker-order.js 다음 실행).
// 목표 수량을 여러 거래일에 걸쳐 가격 한도 안에서 작은 지정가 주문으로 나눠 낸다.
// 전역 의존(utils.js): apiFetchJson, escapeHtml, schedulePoll, cancelPoll.
// 전역 의존(portfolio-broker-order.js): PfOrder, PF_ORDER_SIDE, _pfOrdEl, _pfOrdNum, _pfOrdStatus, _pfOrdAccount.
const PF_ALGO_POLL_MS = 10000;
const PF_ALGO_POLL_NAME = 'pfAlgoOrders';
const PF_ALGO_DAYS = [1, 3, 5, 10];
const PF_ALGO_DAY_LABELS = { 1: '오늘', 3: '3일', 5: '1주', 10: '2주' };
const PF_ALGO_SPEED_LABELS = { patient: '느긋', normal: '보통' };
const PF_ALGO_STATE_LABELS = {
  active: '진행 중',
  paused: '일시정지',
  completed: '완료',
  expired: '기간 종료',
  stopped: '중단',
};
const PF_ALGO_KIND_LABELS = {
  fixed: '고정 가격',
  pref_spread: '우선주 괴리율',
  holding_nav: '지주사 지분가치',
  spac_liquidation: '스팩 해산가치',
  etf_nav: 'ETF NAV 괴리율',
};
const PF_ALGO_EVENT_LABELS = {
  placed: '주문',
  cancelled: '취소',
  filled: '체결',
  paused: '일시정지',
  resumed: '재개',
  dry_run: '연습',
  skip: '건너뜀',
  completed: '완료',
  expired: '기간 종료',
  stopped: '중단',
  error: '오류',
};

const PfAlgoOrder = {
  options: null,
  selectedKind: null,
  days: 5,
  algos: [],
  expandedIds: new Set(),
  eventsById: new Map(),
  pending: null,
  busy: false,
  optionsGen: 0,
  listGen: 0,
  contextKey: null,
  pollHandle: null,
};

// KRX 호가가격단위 (domain/stock_orders.py tick_size와 동일). ETF·ETN은 2,000원 이상 5원.
function pfAlgoTickSize(price, etf = false) {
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

// 매수 한도는 호가단위로 내림, 매도 한도는 올림.
function pfAlgoRoundToTick(rawPrice, side, etf = false) {
  const raw = Number(rawPrice);
  if (!Number.isFinite(raw) || raw <= 0) return null;
  const tick = pfAlgoTickSize(raw, etf);
  const rounded = side === 'sell'
    ? Math.ceil((raw - 1e-9) / tick) * tick
    : Math.floor((raw + 1e-9) / tick) * tick;
  return rounded > 0 ? rounded : null;
}

function _pfAlgoIsEtf(kindObj = null, options = PfAlgoOrder.options) {
  if (kindObj?.kind === 'etf_nav') return true;
  if (typeof options?.etf === 'boolean') return options.etf;
  if (typeof PfOrder !== 'undefined' && typeof PfOrder.book?.etf === 'boolean') return PfOrder.book.etf;
  return !!(options?.kinds || []).some(k => k.kind === 'etf_nav' && k.available);
}

// docs/algo-orders.md 가격 한도 공식으로 클라이언트 측 한도가를 재계산한다.
function pfAlgoComputeLimit(kindObj, paramValue, side, { etf = false } = {}) {
  if (!kindObj) return { price: null, ambiguous: false, note: null };
  const rawText = paramValue === null || paramValue === undefined ? '' : String(paramValue).trim();
  const param = rawText === '' ? NaN : Number(rawText);
  if (!Number.isFinite(param)) return { price: null, ambiguous: false, note: '파라미터 값을 입력해 주세요.' };
  const useEtf = kindObj.kind === 'etf_nav' ? true : !!etf;
  if (kindObj.kind === 'fixed') {
    if (param <= 0) return { price: null, ambiguous: false, note: '가격은 0보다 커야 합니다.' };
    return { price: pfAlgoRoundToTick(param, side, useEtf), ambiguous: false, note: null };
  }
  const ref = kindObj.reference;
  const refVal = Number(ref?.value);
  const serverLimit = Number.isFinite(Number(kindObj.limit_price)) ? Number(kindObj.limit_price) : null;
  if (kindObj.kind === 'pref_spread') {
    const role = ref?.pair_role || kindObj.pair_role || null;
    if (1 - param / 100 <= 0) return { price: null, ambiguous: false, missingRef: false, note: '괴리율은 100% 미만이어야 합니다.' };
    if (!Number.isFinite(refVal) || refVal <= 0) {
      return { price: serverLimit, ambiguous: false, missingRef: true, note: '장중 기준값이 없어 서버 계산 한도가를 표시합니다.' };
    }
    if (role === 'common') {
      return { price: pfAlgoRoundToTick(refVal * (1 - param / 100), side, useEtf), ambiguous: false, missingRef: false, note: null };
    }
    if (role === 'preferred') {
      return { price: pfAlgoRoundToTick(refVal / (1 - param / 100), side, useEtf), ambiguous: false, missingRef: false, note: null };
    }
    return { price: serverLimit, ambiguous: true, missingRef: false, note: '종목 역할 정보가 없어 서버 계산 한도가를 표시합니다.' };
  }
  if (kindObj.kind === 'holding_nav' || kindObj.kind === 'spac_liquidation') {
    if (param <= 0) return { price: null, ambiguous: false, missingRef: false, note: '비율은 0보다 커야 합니다.' };
    if (!Number.isFinite(refVal) || refVal <= 0) {
      return { price: serverLimit, ambiguous: false, missingRef: true, note: '장중 기준값이 없어 서버 계산 한도가를 표시합니다.' };
    }
    return { price: pfAlgoRoundToTick(refVal * (param / 100), side, useEtf), ambiguous: false, missingRef: false, note: null };
  }
  if (kindObj.kind === 'etf_nav') {
    if (1 + param / 100 <= 0) return { price: null, ambiguous: false, missingRef: false, note: '괴리율은 -100%보다 커야 합니다.' };
    if (!Number.isFinite(refVal) || refVal <= 0) {
      return { price: serverLimit, ambiguous: false, missingRef: true, note: '장중 기준값이 없어 서버 계산 한도가를 표시합니다.' };
    }
    return { price: pfAlgoRoundToTick(refVal * (1 + param / 100), side, true), ambiguous: false, missingRef: false, note: null };
  }
  return { price: serverLimit, ambiguous: true, missingRef: false, note: '서버 계산 한도가를 표시합니다.' };
}

function _pfAlgoFmtYmd(ymd) {
  const s = String(ymd || '').replace(/\D/g, '');
  return s.length === 8 ? `${s.slice(0, 4)}-${s.slice(4, 6)}-${s.slice(6, 8)}` : String(ymd || '');
}

function _pfAlgoFmtClock(iso) {
  if (!iso) return '';
  const match = String(iso).match(/(\d{2}:\d{2}:\d{2})/);
  return match ? match[1] : String(iso);
}

function _pfAlgoFmtEventAt(iso) {
  if (!iso) return '';
  const m = String(iso).match(/(\d{4})-(\d{2})-(\d{2})[T ](\d{2}:\d{2}:\d{2})/);
  return m ? `${m[2]}-${m[3]} ${m[4]}` : _pfAlgoFmtClock(iso);
}

function pfAlgoPeriodRange(days, tradingDays) {
  const label = PF_ALGO_DAY_LABELS[days] || `${days}일`;
  const list = Array.isArray(tradingDays) ? tradingDays : [];
  if (!list.length) return { start: null, end: null, range: '', text: `${label} (${days}거래일)` };
  const start = list[0];
  const end = list[Math.min(days, list.length) - 1];
  const range = start === end ? _pfAlgoFmtYmd(start) : `${_pfAlgoFmtYmd(start)} ~ ${_pfAlgoFmtYmd(end)}`;
  return { start, end, range, text: `${label} (${days}거래일 · ${range})` };
}

function pfAlgoBandText(band) {
  const unit = band.unit ?? '';
  const topPct = Math.max(0, Math.min(100, Math.round(100 - Number(band.current_pct))));
  return `최근 1년 ${band.low}~${band.high}${unit}, 지금 ${band.current}${unit} (상위 ${topPct}%)`;
}

function _pfAlgoSelectedKindObj() {
  const kinds = PfAlgoOrder.options?.kinds || [];
  return kinds.find(k => k.kind === PfAlgoOrder.selectedKind && k.available) || null;
}

function _pfAlgoSpeed() {
  return _pfOrdEl('AlgoSpeeds')?.querySelector('input[name="pfOrderAlgoSpeed"]:checked')?.value || 'patient';
}

function _pfAlgoClearConfirm() {
  PfAlgoOrder.pending = null;
  const box = _pfOrdEl('AlgoConfirm');
  if (box) { box.innerHTML = ''; box.hidden = true; }
  const submit = _pfOrdEl('AlgoSubmit');
  if (submit) submit.hidden = true;
}

function _pfAlgoStopPoll() {
  if (typeof cancelPoll === 'function') cancelPoll(PF_ALGO_POLL_NAME);
  PfAlgoOrder.pollHandle = null;
}

function _pfAlgoHasLiveAlgos(algos = PfAlgoOrder.algos) {
  return (algos || []).some(a => a.state === 'active' || a.state === 'paused');
}

function _pfAlgoSyncPoll() {
  const dialogOpen = !!_pfOrdEl('Dialog')?.open;
  const shouldPoll = dialogOpen && PfOrder.mode === 'algo' && !!PfOrder.accountId && !!PfOrder.code && _pfAlgoHasLiveAlgos();
  if (!shouldPoll) {
    _pfAlgoStopPoll();
    return;
  }
  if (PfAlgoOrder.pollHandle && PfAlgoOrder.pollHandle.isActive()) return;
  if (typeof schedulePoll === 'function') {
    PfAlgoOrder.pollHandle = schedulePoll(
      PF_ALGO_POLL_NAME,
      () => pfAlgoOrderLoadList({ silent: true }),
      PF_ALGO_POLL_MS,
      { when: () => !!_pfOrdEl('Dialog')?.open && PfOrder.mode === 'algo' && !PfAlgoOrder.busy },
    );
  }
}

function _pfAlgoUpdateModeTag() {
  const tag = _pfOrdEl('AlgoModeTag');
  const dryRun = !!_pfOrdEl('AlgoDryRun')?.checked;
  if (tag) {
    tag.textContent = dryRun ? '연습 모드' : '실주문';
    tag.classList.toggle('is-live', !dryRun);
    tag.classList.toggle('is-dry-run', dryRun);
  }
  const reviewBtn = _pfOrdEl('AlgoReview');
  if (reviewBtn) {
    reviewBtn.textContent = `분할 ${PF_ORDER_SIDE[PfOrder.side]} 확인`;
  }
}

function _pfAlgoRenderDays() {
  const host = _pfOrdEl('AlgoDays');
  if (host) {
    for (const btn of host.querySelectorAll('[data-algo-days]')) {
      btn.setAttribute('aria-pressed', String(Number(btn.dataset.algoDays) === PfAlgoOrder.days));
    }
  }
  const note = _pfOrdEl('AlgoPeriodNote');
  if (note) {
    note.textContent = pfAlgoPeriodRange(PfAlgoOrder.days, PfAlgoOrder.options?.trading_days).text;
  }
}

function _pfAlgoRenderCapacity() {
  const el = _pfOrdEl('AlgoCapacity');
  const cap = PfAlgoOrder.options?.capacity;
  if (!el) return;
  if (cap && cap.quantity !== null && cap.quantity !== undefined) {
    el.textContent = `${PF_ORDER_SIDE[PfOrder.side]} 가능 ${_pfOrdNum(cap.quantity)}주`;
  } else {
    el.textContent = '';
  }
}

function _pfAlgoBandPos(value, low, high) {
  const span = Number(high) - Number(low);
  if (!(span > 0)) return 50;
  return Math.max(0, Math.min(100, ((Number(value) - Number(low)) / span) * 100));
}

function pfAlgoRenderBandInto(host, band, { metricLabel = null } = {}) {
  if (!host) return;
  if (!band) {
    host.hidden = true;
    host.innerHTML = '';
    return;
  }
  const low = Number(band.low);
  const high = Number(band.high);
  const unit = band.unit ?? '';
  const p20Pos = _pfAlgoBandPos(band.p20, low, high);
  const p50Pos = _pfAlgoBandPos(band.p50, low, high);
  const p80Pos = _pfAlgoBandPos(band.p80, low, high);
  const curPos = _pfAlgoBandPos(band.current, low, high);
  const rangeLeft = Math.min(p20Pos, p80Pos);
  const rangeWidth = Math.abs(p80Pos - p20Pos);
  const prefix = metricLabel ? `<strong>${escapeHtml(metricLabel)}</strong> · ` : '';
  host.hidden = false;
  host.innerHTML = `<p class="pf-algo-band-text">${prefix}${escapeHtml(pfAlgoBandText(band))}</p>`
    + `<div class="pf-algo-band-bar" aria-hidden="true">`
    + `<span class="pf-algo-band-range" style="left:${rangeLeft.toFixed(1)}%;width:${rangeWidth.toFixed(1)}%"></span>`
    + `<span class="pf-algo-band-tick" data-band-mark="p20" style="left:${p20Pos.toFixed(1)}%" title="p20 ${escapeHtml(String(band.p20))}${escapeHtml(unit)}"></span>`
    + `<span class="pf-algo-band-tick is-mid" data-band-mark="p50" style="left:${p50Pos.toFixed(1)}%" title="p50 ${escapeHtml(String(band.p50))}${escapeHtml(unit)}"></span>`
    + `<span class="pf-algo-band-tick" data-band-mark="p80" style="left:${p80Pos.toFixed(1)}%" title="p80 ${escapeHtml(String(band.p80))}${escapeHtml(unit)}"></span>`
    + `<span class="pf-algo-band-current" data-band-mark="current" style="left:${curPos.toFixed(1)}%" title="현재 ${escapeHtml(String(band.current))}${escapeHtml(unit)}"></span>`
    + `</div>`
    + `<p class="pf-algo-band-legend">p20 ${escapeHtml(String(band.p20))}${escapeHtml(unit)} · p50 ${escapeHtml(String(band.p50))}${escapeHtml(unit)} · p80 ${escapeHtml(String(band.p80))}${escapeHtml(unit)}</p>`;
}

function _pfAlgoRenderBand(band) {
  pfAlgoRenderBandInto(_pfOrdEl('AlgoBand'), band);
}

function _pfAlgoUpdateLimitDisplay() {
  const limitEl = _pfOrdEl('AlgoLimit');
  if (!limitEl) return;
  const kindObj = _pfAlgoSelectedKindObj();
  if (!kindObj) {
    limitEl.innerHTML = '';
    return;
  }
  const res = pfAlgoComputeLimit(kindObj, _pfOrdEl('AlgoParam').value, PfOrder.side, { etf: _pfAlgoIsEtf(kindObj) });
  const dir = PfOrder.side === 'sell' ? '이상' : '이하';
  if (res.price !== null) {
    const note = res.note ? ` <small class="pf-algo-limit-note">${escapeHtml(res.note)}</small>` : '';
    limitEl.innerHTML = `계산 한도가 <strong>${_pfOrdNum(res.price)}원</strong> ${dir}${note}`;
  } else {
    limitEl.innerHTML = `<span class="pf-algo-limit-err">${escapeHtml(res.note || '한도가를 계산할 수 없습니다.')}</span>`;
  }
}

function _pfAlgoRenderKindDetail({ resetParam = false } = {}) {
  const detail = _pfOrdEl('AlgoKindDetail');
  const kindObj = _pfAlgoSelectedKindObj();
  if (!detail) return;
  if (!kindObj) {
    detail.hidden = true;
    _pfAlgoRenderBand(null);
    return;
  }
  detail.hidden = false;
  _pfOrdEl('AlgoParamLabel').textContent = kindObj.param_label || '파라미터';
  if (resetParam) {
    _pfOrdEl('AlgoParam').value = kindObj.default_param !== null && kindObj.default_param !== undefined ? String(kindObj.default_param) : '';
  }
  const refEl = _pfOrdEl('AlgoRef');
  if (kindObj.reference) {
    const ref = kindObj.reference;
    const liveNote = ref.live === false ? ' (장중 시세 아님)' : '';
    refEl.textContent = `${ref.label || '기준값'}: ${_pfOrdNum(ref.value)}원${liveNote}`;
  } else {
    refEl.textContent = '';
  }
  _pfAlgoUpdateLimitDisplay();
  _pfAlgoRenderBand(kindObj.band || null);
}

function _pfAlgoRenderKinds({ resetParam = false } = {}) {
  const host = _pfOrdEl('AlgoKinds');
  if (!host) return;
  const kinds = PfAlgoOrder.options?.kinds || [];
  if (!kinds.length) {
    host.innerHTML = '<p class="pf-trade-help">사용 가능한 가격 한도 옵션이 없습니다.</p>';
    _pfAlgoRenderKindDetail();
    return;
  }
  const currentOk = kinds.some(k => k.kind === PfAlgoOrder.selectedKind && k.available);
  if (!currentOk) {
    const first = kinds.find(k => k.available);
    PfAlgoOrder.selectedKind = first ? first.kind : null;
    resetParam = true;
  }
  host.innerHTML = kinds.map(k => {
    const checked = k.kind === PfAlgoOrder.selectedKind && k.available;
    const disabled = !k.available;
    const err = disabled && k.error ? `<small class="pf-algo-kind-error">${escapeHtml(k.error)}</small>` : '';
    return `<label class="pf-algo-kind-item${disabled ? ' is-disabled' : ''}${checked ? ' is-selected' : ''}">`
      + `<input type="radio" name="pfOrderAlgoKind" value="${escapeHtml(k.kind)}"${checked ? ' checked' : ''}${disabled ? ' disabled' : ''}>`
      + `<span class="pf-algo-kind-body"><strong>${escapeHtml(k.label || PF_ALGO_KIND_LABELS[k.kind] || k.kind)}</strong>${err}</span>`
      + `</label>`;
  }).join('');
  _pfAlgoRenderKindDetail({ resetParam });
}

function _pfAlgoApplyDefaults(defaults) {
  if (!defaults) return;
  if (PF_ALGO_DAYS.includes(Number(defaults.days))) PfAlgoOrder.days = Number(defaults.days);
  const speed = defaults.speed === 'normal' ? 'normal' : 'patient';
  const speedInput = _pfOrdEl('AlgoSpeeds')?.querySelector(`input[name="pfOrderAlgoSpeed"][value="${speed}"]`);
  if (speedInput) speedInput.checked = true;
  if (defaults.max_participation_pct !== undefined && defaults.max_participation_pct !== null) {
    _pfOrdEl('AlgoParticipation').value = String(defaults.max_participation_pct);
  }
  if (typeof defaults.vwap_guard === 'boolean') _pfOrdEl('AlgoVwap').checked = defaults.vwap_guard;
  if (typeof defaults.dry_run === 'boolean') _pfOrdEl('AlgoDryRun').checked = defaults.dry_run;
  _pfAlgoUpdateModeTag();
}

function _pfAlgoResetFormState() {
  PfAlgoOrder.options = null;
  PfAlgoOrder.selectedKind = null;
  PfAlgoOrder.days = 5;
  PfAlgoOrder.algos = [];
  PfAlgoOrder.expandedIds.clear();
  PfAlgoOrder.eventsById.clear();
  PfAlgoOrder.contextKey = null;
  _pfAlgoClearConfirm();
  if (_pfOrdEl('AlgoQty')) _pfOrdEl('AlgoQty').value = '';
  if (_pfOrdEl('AlgoMaxAmount')) _pfOrdEl('AlgoMaxAmount').value = '';
  if (_pfOrdEl('AlgoParticipation')) _pfOrdEl('AlgoParticipation').value = '5';
  if (_pfOrdEl('AlgoVwap')) _pfOrdEl('AlgoVwap').checked = true;
  if (_pfOrdEl('AlgoDryRun')) _pfOrdEl('AlgoDryRun').checked = true;
  if (_pfOrdEl('AlgoAdvanced')) _pfOrdEl('AlgoAdvanced').open = false;
  if (_pfOrdEl('AlgoKinds')) _pfOrdEl('AlgoKinds').innerHTML = '';
  if (_pfOrdEl('AlgoKindDetail')) _pfOrdEl('AlgoKindDetail').hidden = true;
  if (_pfOrdEl('AlgoList')) _pfOrdEl('AlgoList').innerHTML = '';
  if (_pfOrdEl('AlgoCapacity')) _pfOrdEl('AlgoCapacity').textContent = '';
  if (_pfOrdEl('AlgoPeriodNote')) _pfOrdEl('AlgoPeriodNote').textContent = '';
  _pfAlgoRenderDays();
  _pfAlgoUpdateModeTag();
}

async function pfAlgoOrderLoadOptions({ applyDefaults = false } = {}) {
  if (!PfOrder.accountId || !PfOrder.code) return;
  const orderGen = PfOrder.generation;
  const optGen = ++PfAlgoOrder.optionsGen;
  const params = new URLSearchParams({ account_id: PfOrder.accountId, code: PfOrder.code, side: PfOrder.side });
  try {
    const data = await apiFetchJson(`/api/orders/algo/options?${params}`, { errorMessage: '분할 주문 옵션을 불러오지 못했습니다.' });
    if (orderGen !== PfOrder.generation || optGen !== PfAlgoOrder.optionsGen) return;
    PfAlgoOrder.options = data;
    if (applyDefaults) _pfAlgoApplyDefaults(data.defaults);
    _pfAlgoRenderDays();
    _pfAlgoRenderCapacity();
    _pfAlgoRenderKinds({ resetParam: true });
    _pfAlgoUpdateModeTag();
    _pfAlgoClearConfirm();
  } catch (error) {
    if (orderGen === PfOrder.generation && optGen === PfAlgoOrder.optionsGen) {
      _pfOrdStatus(error.message);
    }
  }
}

async function pfAlgoOrderLoadList({ silent = false } = {}) {
  if (!PfOrder.accountId || !PfOrder.code) return;
  const orderGen = PfOrder.generation;
  const listGen = ++PfAlgoOrder.listGen;
  const params = new URLSearchParams({ account_id: PfOrder.accountId, code: PfOrder.code });
  try {
    const data = await apiFetchJson(`/api/orders/algo?${params}`, { errorMessage: '분할 주문 현황을 불러오지 못했습니다.' });
    if (orderGen !== PfOrder.generation || listGen !== PfAlgoOrder.listGen) return;
    PfAlgoOrder.algos = Array.isArray(data?.algos) ? data.algos : [];
    pfAlgoRenderList();
    _pfAlgoSyncPoll();
  } catch (error) {
    if (orderGen === PfOrder.generation && listGen === PfAlgoOrder.listGen && !silent) {
      _pfOrdStatus(error.message);
      if (_pfOrdEl('AlgoList')) {
        _pfOrdEl('AlgoList').innerHTML = `<h3>분할 주문 현황</h3><p class="pf-trade-help">${escapeHtml(error.message)}</p>`;
      }
    }
  }
}

function _pfAlgoLimitRuleText(kindObj, param, side, limitPrice) {
  const label = kindObj.label || PF_ALGO_KIND_LABELS[kindObj.kind] || kindObj.kind;
  const dir = side === 'sell' ? '이상' : '이하';
  if (kindObj.kind === 'fixed') {
    const shown = limitPrice ?? param;
    return `${label} ${_pfOrdNum(shown)}원 ${dir}`;
  }
  const unit = kindObj.band?.unit || '%';
  const limitPart = limitPrice !== null ? ` · 현재 한도가 ${_pfOrdNum(limitPrice)}원 ${dir}` : '';
  return `${label} ${param}${unit}${limitPart}`;
}

function pfAlgoOrderRequest() {
  const account = _pfOrdAccount();
  if (!account) throw new Error('주문할 계좌를 선택해 주세요.');
  const kindObj = _pfAlgoSelectedKindObj();
  if (!kindObj) throw new Error('사용 가능한 가격 한도를 선택해 주세요.');
  const quantity = Number(_pfOrdEl('AlgoQty').value);
  if (!Number.isInteger(quantity) || quantity < 1 || quantity > 1000000) {
    throw new Error('목표 수량은 1주 이상의 정수로 입력해 주세요.');
  }
  const days = Number(PfAlgoOrder.days);
  if (!PF_ALGO_DAYS.includes(days)) throw new Error('기간을 선택해 주세요.');
  const paramText = String(_pfOrdEl('AlgoParam').value || '').trim();
  const limitParam = paramText === '' ? NaN : Number(paramText);
  if (!Number.isFinite(limitParam)) throw new Error('가격 한도 값을 입력해 주세요.');
  const calc = pfAlgoComputeLimit(kindObj, limitParam, PfOrder.side, { etf: _pfAlgoIsEtf(kindObj) });
  if (calc.price === null && !calc.ambiguous && !calc.missingRef) {
    throw new Error(calc.note || '유효한 가격 한도를 입력해 주세요.');
  }
  const speed = _pfAlgoSpeed();
  const participation = Number(_pfOrdEl('AlgoParticipation').value);
  if (!Number.isFinite(participation) || participation <= 0 || participation > 100) {
    throw new Error('거래량 참여 상한은 0 초과 100 이하 숫자로 입력해 주세요.');
  }
  const vwapGuard = !!_pfOrdEl('AlgoVwap').checked;
  const maxAmountRaw = String(_pfOrdEl('AlgoMaxAmount').value || '').trim();
  let maxAmount = null;
  if (maxAmountRaw !== '') {
    maxAmount = Number(maxAmountRaw);
    if (!Number.isFinite(maxAmount) || maxAmount <= 0) {
      throw new Error('총 금액 상한은 0보다 큰 금액으로 입력해 주세요.');
    }
  }
  const dryRun = !!_pfOrdEl('AlgoDryRun').checked;
  return {
    account_id: account.account_id,
    code: PfOrder.code,
    side: PfOrder.side,
    quantity,
    days,
    limit_kind: kindObj.kind,
    limit_param: limitParam,
    speed,
    max_participation_pct: participation,
    vwap_guard: vwapGuard,
    max_amount: maxAmount,
    dry_run: dryRun,
    environment: account.environment,
    client_order_id: null,
  };
}

function pfAlgoOrderReview() {
  try {
    const request = pfAlgoOrderRequest();
    const account = _pfOrdAccount();
    const kindObj = _pfAlgoSelectedKindObj();
    const liveAccount = account.environment === 'live';
    const sideLabel = PF_ORDER_SIDE[request.side];
    const calc = pfAlgoComputeLimit(kindObj, request.limit_param, request.side, { etf: _pfAlgoIsEtf(kindObj) });
    const period = pfAlgoPeriodRange(request.days, PfAlgoOrder.options?.trading_days);
    const limitRule = _pfAlgoLimitRuleText(kindObj, request.limit_param, request.side, calc.price);
    const speedLabel = PF_ALGO_SPEED_LABELS[request.speed] || request.speed;
    const guards = [
      `거래량 참여 상한 ${request.max_participation_pct}%`,
      `VWAP 가드 ${request.vwap_guard ? '켬' : '끔'}`,
      request.max_amount !== null ? `총 금액 상한 ${_pfOrdNum(request.max_amount)}원` : null,
    ].filter(Boolean).join(' · ');
    const cap = PfAlgoOrder.options?.capacity;
    const warning = cap && cap.quantity !== null && cap.quantity !== undefined && request.quantity > Number(cap.quantity)
      ? `<p class="pf-order-warning">조회한 ${sideLabel} 가능 수량(${_pfOrdNum(cap.quantity)}주)보다 많습니다.</p>` : '';
    const modeBadge = request.dry_run
      ? '<span class="pf-algo-badge is-dry-run">연습 모드</span>'
      : '<span class="pf-order-env is-live">실주문</span>';
    const modeHelp = request.dry_run
      ? '<p class="pf-trade-help">연습 모드: 실제 주문을 전송하지 않고 실행 판단만 기록합니다.</p>'
      : '<p class="pf-order-warning">실주문: 아래 버튼을 누르면 분할 주문이 시작되며 장중 실제 주문이 전송됩니다.</p>';

    PfAlgoOrder.pending = request;
    const box = _pfOrdEl('AlgoConfirm');
    box.hidden = false;
    box.innerHTML = `<p><span class="pf-order-env${liveAccount ? ' is-live' : ''}">${liveAccount ? '실계좌' : '모의계좌'}</span> `
      + `${escapeHtml(account.name)} · ${escapeHtml(account.account_mask || '')} ${modeBadge}</p>`
      + `<p class="pf-order-confirm-line is-${request.side}"><strong>${escapeHtml(PfOrder.name)} 분할 ${sideLabel}</strong> ${_pfOrdNum(request.quantity)}주</p>`
      + `<p class="pf-trade-help">기간: <strong>${escapeHtml(period.text)}</strong></p>`
      + `<p class="pf-trade-help">가격 한도: <strong>${escapeHtml(limitRule)}</strong></p>`
      + `<p class="pf-trade-help">속도: <strong>${escapeHtml(speedLabel)}</strong> · ${escapeHtml(guards)}</p>`
      + `${modeHelp}${warning}`;

    const submit = _pfOrdEl('AlgoSubmit');
    submit.hidden = false;
    submit.className = `pf-add-btn pf-order-submit is-${request.side}`;
    submit.textContent = request.dry_run
      ? `연습 분할 ${sideLabel} 시작`
      : `${liveAccount ? '실계좌' : '모의계좌'} 분할 ${sideLabel} 실주문 시작`;
    submit.scrollIntoView?.({ block: 'nearest' });
    _pfOrdStatus('');
  } catch (error) {
    _pfAlgoClearConfirm();
    _pfOrdStatus(error.message);
  }
}

async function pfAlgoOrderSubmit() {
  const request = PfAlgoOrder.pending;
  if (!request || PfAlgoOrder.busy) return;
  PfAlgoOrder.busy = true;
  PfAlgoOrder.pending = null;
  const button = _pfOrdEl('AlgoSubmit');
  button.disabled = true;
  _pfOrdStatus('분할 주문을 등록하고 있습니다…');
  try {
    const created = await apiFetchJson('/api/orders/algo', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(request),
      timeoutMs: 30000,
      errorMessage: '분할 주문을 등록하지 못했습니다.',
    });
    _pfAlgoClearConfirm();
    const sideLabel = PF_ORDER_SIDE[created.side || request.side] || '';
    const prefix = created.dry_run ? '연습 분할' : '분할';
    _pfOrdStatus(`${prefix} ${sideLabel} 주문을 등록했습니다 (#${created.algo_id}).`);
  } catch (error) {
    _pfAlgoClearConfirm();
    _pfOrdStatus(error.message);
  } finally {
    PfAlgoOrder.busy = false;
    button.disabled = false;
  }
  await pfAlgoOrderLoadList();
}

function _pfAlgoRenderEventsHtml(algoId) {
  const entry = PfAlgoOrder.eventsById.get(String(algoId));
  if (!entry) return '<p class="pf-trade-help">이력을 불러오고 있습니다…</p>';
  if (entry.error) return `<p class="pf-trade-help">${escapeHtml(entry.error)}</p>`;
  const events = entry.events || [];
  if (!events.length) return '<p class="pf-trade-help">기록된 이벤트가 없습니다.</p>';
  return `<ul class="pf-algo-event-list">${events.map(ev => {
    const kindLabel = PF_ALGO_EVENT_LABELS[ev.kind] || ev.kind || '';
    const at = _pfAlgoFmtEventAt(ev.at);
    return `<li class="pf-algo-event is-${escapeHtml(ev.kind || 'info')}">`
      + `<span class="pf-algo-event-at">${escapeHtml(at)}</span>`
      + `<span class="pf-algo-event-kind">${escapeHtml(kindLabel)}</span>`
      + `<span class="pf-algo-event-msg">${escapeHtml(ev.message || '')}</span>`
      + `</li>`;
  }).join('')}</ul>`;
}

function pfAlgoRenderList() {
  const host = _pfOrdEl('AlgoList');
  if (!host) return;
  const algos = PfAlgoOrder.algos || [];
  if (!algos.length) {
    host.innerHTML = '<h3>분할 주문 현황</h3><p class="pf-trade-help">이 종목의 분할 주문이 없습니다.</p>';
    return;
  }
  const cards = algos.map(algo => {
    const id = algo.algo_id;
    const idKey = String(id);
    const state = algo.state || 'active';
    const stateLabel = PF_ALGO_STATE_LABELS[state] || state;
    const side = algo.side === 'sell' ? 'sell' : 'buy';
    const sideLabel = PF_ORDER_SIDE[side];
    const target = Number(algo.target_quantity) || 0;
    const filled = Number(algo.filled_quantity) || 0;
    const rawPct = algo.progress_pct !== null && algo.progress_pct !== undefined
      ? Number(algo.progress_pct)
      : (target > 0 ? (filled / target) * 100 : 0);
    const pct = Math.max(0, Math.min(100, Number.isFinite(rawPct) ? rawPct : 0));
    const pctText = pct.toFixed(1).replace(/\.0$/, '');
    const avgFill = Number(algo.avg_fill_price) > 0 ? `${_pfOrdNum(algo.avg_fill_price, 1)}원` : '—';
    const limitPrice = algo.limit_price !== null && algo.limit_price !== undefined ? `${_pfOrdNum(algo.limit_price)}원` : '—';
    const kindLabel = PF_ALGO_KIND_LABELS[algo.limit_kind] || algo.limit_kind || '';
    const startYmd = _pfAlgoFmtYmd(algo.start_date);
    const endYmd = _pfAlgoFmtYmd(algo.end_date);
    const periodText = startYmd && endYmd && startYmd !== endYmd ? `${startYmd} ~ ${endYmd}` : (startYmd || endYmd || '—');
    const working = algo.working
      ? `<p class="pf-algo-working">대기 주문: ${_pfOrdNum(algo.working.price)}원 × ${_pfOrdNum(algo.working.remaining)}주</p>`
      : '';
    const pauseReason = algo.pause_reason
      ? `<p class="pf-algo-pause-reason">중지 사유: ${escapeHtml(algo.pause_reason)}</p>`
      : '';
    const decision = algo.last_decision?.reason
      ? `<p class="pf-algo-decision">최근 판단: ${escapeHtml(algo.last_decision.reason)}${algo.last_decision.at ? ` <small>${escapeHtml(_pfAlgoFmtClock(algo.last_decision.at))}</small>` : ''}</p>`
      : '';
    const dryBadge = algo.dry_run ? '<span class="pf-algo-badge is-dry-run">연습</span>' : '';
    const actions = [];
    if (state === 'active') actions.push(`<button type="button" data-algo-action="pause" data-algo-id="${id}">일시정지</button>`);
    if (state === 'paused') actions.push(`<button type="button" data-algo-action="resume" data-algo-id="${id}">재개</button>`);
    if (state === 'active' || state === 'paused') {
      actions.push(`<button type="button" class="is-danger" data-algo-action="stop" data-algo-id="${id}">중단</button>`);
      if (algo.dry_run) actions.push(`<button type="button" class="is-primary" data-algo-action="go-live" data-algo-id="${id}">실주문으로 전환</button>`);
    }
    const expanded = PfAlgoOrder.expandedIds.has(idKey);
    actions.push(`<button type="button" data-algo-toggle="${escapeHtml(idKey)}" aria-expanded="${expanded}">${expanded ? '이력 닫기' : '이력'}</button>`);

    return `<article class="pf-algo-card is-${escapeHtml(state)}" data-algo-id="${escapeHtml(idKey)}">`
      + `<div class="pf-algo-card-head">`
      + `<span class="pf-algo-card-title"><strong class="is-${side}">${sideLabel}</strong> <span class="pf-algo-badge is-${escapeHtml(state)}">${escapeHtml(stateLabel)}</span>${dryBadge}</span>`
      + `<span class="pf-algo-card-id">#${escapeHtml(idKey)}</span>`
      + `</div>`
      + `<div class="pf-algo-progress-row">`
      + `<div class="pf-algo-progress"><span class="pf-algo-progress-fill" style="width:${pct.toFixed(1)}%"></span></div>`
      + `<span class="pf-algo-progress-text">${_pfOrdNum(filled)}/${_pfOrdNum(target)}주 (${pctText}%)</span>`
      + `</div>`
      + `<dl class="pf-algo-meta">`
      + `<div><dt>평균 체결</dt><dd>${avgFill}</dd></div>`
      + `<div><dt>한도가</dt><dd>${limitPrice} <small>${escapeHtml(kindLabel)}</small></dd></div>`
      + `<div><dt>기간</dt><dd>${escapeHtml(periodText)}</dd></div>`
      + `</dl>`
      + `${working}${pauseReason}${decision}`
      + `<div class="pf-algo-actions">${actions.join('')}</div>`
      + `<div class="pf-algo-events" data-algo-events="${escapeHtml(idKey)}"${expanded ? '' : ' hidden'}>${expanded ? _pfAlgoRenderEventsHtml(idKey) : ''}</div>`
      + `</article>`;
  }).join('');
  host.innerHTML = `<h3>분할 주문 현황</h3><div class="pf-algo-cards">${cards}</div>`;
}

async function pfAlgoOrderLoadEvents(algoId) {
  const idKey = String(algoId);
  const orderGen = PfOrder.generation;
  try {
    const data = await apiFetchJson(`/api/orders/algo/${encodeURIComponent(idKey)}`, { errorMessage: '분할 주문 이력을 불러오지 못했습니다.' });
    if (orderGen !== PfOrder.generation) return;
    PfAlgoOrder.eventsById.set(idKey, { events: Array.isArray(data?.events) ? data.events : [] });
  } catch (error) {
    if (orderGen !== PfOrder.generation) return;
    PfAlgoOrder.eventsById.set(idKey, { error: error.message });
    _pfOrdStatus(error.message);
  }
  const slot = _pfOrdEl('AlgoList')?.querySelector(`[data-algo-events="${idKey}"]`);
  if (slot && PfAlgoOrder.expandedIds.has(idKey)) {
    slot.innerHTML = _pfAlgoRenderEventsHtml(idKey);
  }
}

function pfAlgoOrderToggleEvents(algoId) {
  const idKey = String(algoId);
  if (PfAlgoOrder.expandedIds.has(idKey)) {
    PfAlgoOrder.expandedIds.delete(idKey);
    pfAlgoRenderList();
    return;
  }
  PfAlgoOrder.expandedIds.add(idKey);
  PfAlgoOrder.eventsById.delete(idKey);
  pfAlgoRenderList();
  pfAlgoOrderLoadEvents(idKey);
}

async function pfAlgoOrderAction(algoId, action, button) {
  const idKey = String(algoId);
  if (PfAlgoOrder.busy) return;
  if (action === 'stop' && !confirm('이 분할 주문을 중단할까요? 현재 걸려 있는 대기 주문도 함께 취소됩니다.')) return;
  if (action === 'go-live' && !confirm('연습 모드를 끝내고 실제 주문으로 전환할까요? 이후부터 실제 주문이 전송됩니다.')) return;
  const actionLabel = { pause: '일시정지', resume: '재개', stop: '중단', 'go-live': '실주문 전환' }[action] || action;
  PfAlgoOrder.busy = true;
  if (button) button.disabled = true;
  _pfOrdStatus(`분할 주문 #${idKey} ${actionLabel} 요청 중…`);
  try {
    await apiFetchJson(`/api/orders/algo/${encodeURIComponent(idKey)}/${action}`, {
      method: 'POST',
      timeoutMs: 30000,
      errorMessage: `분할 주문 ${actionLabel}에 실패했습니다.`,
    });
    _pfOrdStatus(`분할 주문 #${idKey} ${actionLabel} 완료.`);
  } catch (error) {
    _pfOrdStatus(error.message);
  } finally {
    PfAlgoOrder.busy = false;
    if (button) button.disabled = false;
  }
  await pfAlgoOrderLoadList();
  if (PfAlgoOrder.expandedIds.has(idKey)) await pfAlgoOrderLoadEvents(idKey);
}

// ---- portfolio-broker-order.js 연동 훅 ------------------------------------------

function pfAlgoOrderOnOpen() {
  const nextKey = `${PfOrder.accountId || ''}:${PfOrder.code || ''}`;
  _pfAlgoResetFormState();
  PfAlgoOrder.contextKey = nextKey;
  if (PfOrder.mode === 'algo') {
    pfAlgoOrderLoadOptions({ applyDefaults: true });
    pfAlgoOrderLoadList();
  }
}

function pfAlgoOrderSetMode(mode) {
  if (mode !== 'algo') {
    _pfAlgoClearConfirm();
    _pfAlgoStopPoll();
    return;
  }
  const nextKey = `${PfOrder.accountId || ''}:${PfOrder.code || ''}`;
  const fresh = PfAlgoOrder.contextKey !== nextKey || !PfAlgoOrder.options;
  if (PfAlgoOrder.contextKey !== nextKey) {
    _pfAlgoResetFormState();
    PfAlgoOrder.contextKey = nextKey;
  }
  _pfAlgoUpdateModeTag();
  pfAlgoOrderLoadOptions({ applyDefaults: fresh });
  pfAlgoOrderLoadList();
}

function pfAlgoOrderOnSideChange() {
  _pfAlgoClearConfirm();
  _pfAlgoUpdateModeTag();
  if (PfOrder.mode === 'algo' && PfOrder.accountId && PfOrder.code) {
    pfAlgoOrderLoadOptions({ applyDefaults: false });
  } else {
    PfAlgoOrder.options = null;
  }
}

function pfAlgoOrderPickPrice(price) {
  const kindObj = _pfAlgoSelectedKindObj();
  if (!kindObj || kindObj.kind !== 'fixed') return;
  _pfOrdEl('AlgoParam').value = String(price);
  _pfAlgoClearConfirm();
  _pfAlgoUpdateLimitDisplay();
}

function pfAlgoOrderCleanup() {
  PfAlgoOrder.optionsGen += 1;
  PfAlgoOrder.listGen += 1;
  _pfAlgoStopPoll();
  _pfAlgoClearConfirm();
}

// ---- 이벤트 연결 (지연 로드 시 한 번) ----------------------------------------------

if (_pfOrdEl('Modes')) _pfOrdEl('Modes').hidden = false;

if (_pfOrdEl('AlgoFields')) {
  _pfOrdEl('AlgoFields').addEventListener('click', event => {
    const dayBtn = event.target.closest('[data-algo-days]');
    if (dayBtn) {
      const days = Number(dayBtn.dataset.algoDays);
      if (PF_ALGO_DAYS.includes(days)) {
        PfAlgoOrder.days = days;
        _pfAlgoRenderDays();
        _pfAlgoClearConfirm();
      }
      return;
    }
    if (event.target.id === 'pfOrderAlgoMax') {
      const capQty = Number(PfAlgoOrder.options?.capacity?.quantity);
      if (Number.isFinite(capQty) && capQty > 0) {
        _pfOrdEl('AlgoQty').value = String(Math.floor(capQty));
        _pfAlgoClearConfirm();
      }
    }
  });

  _pfOrdEl('AlgoFields').addEventListener('change', event => {
    if (event.target.name === 'pfOrderAlgoKind') {
      PfAlgoOrder.selectedKind = event.target.value;
      _pfAlgoRenderKinds({ resetParam: true });
      _pfAlgoClearConfirm();
      return;
    }
    if (event.target.id === 'pfOrderAlgoDryRun') {
      _pfAlgoUpdateModeTag();
    }
    _pfAlgoClearConfirm();
  });

  _pfOrdEl('AlgoFields').addEventListener('input', event => {
    if (event.target.id === 'pfOrderAlgoParam') {
      _pfAlgoUpdateLimitDisplay();
    }
    _pfAlgoClearConfirm();
  });
}

if (_pfOrdEl('AlgoSubmit')) {
  _pfOrdEl('AlgoSubmit').addEventListener('click', pfAlgoOrderSubmit);
}

if (_pfOrdEl('AlgoList')) {
  _pfOrdEl('AlgoList').addEventListener('click', event => {
    const actionBtn = event.target.closest('[data-algo-action]');
    if (actionBtn) {
      pfAlgoOrderAction(actionBtn.dataset.algoId, actionBtn.dataset.algoAction, actionBtn);
      return;
    }
    const toggleBtn = event.target.closest('[data-algo-toggle]');
    if (toggleBtn) {
      pfAlgoOrderToggleEvents(toggleBtn.dataset.algoToggle);
    }
  });
}
