// NH 국내주식 교체 매매 화면 (지연 로드 그룹 'order', portfolio-algo-order.js 다음 실행).
// 본주↔우선주, 지주사↔자회사 사이에서 한 종목을 팔고 그 돈으로 짝 종목을 사는 두 다리 분할 주문.
// 전역 의존(utils.js): apiFetchJson, escapeHtml, schedulePoll, cancelPoll.
// 전역 의존(portfolio-broker-order.js): PfOrder, _pfOrdEl, _pfOrdNum, _pfOrdStatus, _pfOrdAccount.
// 전역 의존(portfolio-algo-order.js): PF_ALGO_POLL_MS, PF_ALGO_DAYS, PF_ALGO_DAY_LABELS,
//   PF_ALGO_SPEED_LABELS, PF_ALGO_STATE_LABELS, PF_ALGO_EVENT_LABELS,
//   pfAlgoRoundToTick, pfAlgoRenderBandInto, pfAlgoPeriodRange,
//   _pfAlgoFmtYmd, _pfAlgoFmtClock, _pfAlgoFmtEventAt.
const PF_SWITCH_POLL_NAME = 'pfAlgoSwitches';
const PF_SWITCH_DEFAULT_COST_RATE = 0.003;
const PF_SWITCH_HOLDING_WEIGHT_WARN_PCT = 20;

const PfAlgoSwitch = {
  options: null,
  selectedIndex: null,
  days: 5,
  capacity: null,
  switches: [],
  expandedIds: new Set(),
  eventsById: new Map(),
  pending: null,
  busy: false,
  optionsGen: 0,
  capacityGen: 0,
  listGen: 0,
  contextKey: null,
  pollHandle: null,
};

function _pfSwitchPositive(value) {
  const num = Number(value);
  return value !== null && value !== undefined && value !== '' && Number.isFinite(num) && num > 0 ? num : null;
}

function _pfSwitchNonNegative(value) {
  const num = Number(value);
  return value !== null && value !== undefined && value !== '' && Number.isFinite(num) && num >= 0 ? num : null;
}

// docs/algo-switch.md 공식으로 양쪽 다리 한도가를 계산한다 (매도 올림, 매수 내림).
function pfAlgoSwitchComputeLimits(candidate, paramValue) {
  if (!candidate) {
    return { sell: null, buy: null, sellNoBound: false, buyImpossible: false, valid: false, error: '교체 짝을 선택해 주세요.' };
  }
  const rawText = paramValue === null || paramValue === undefined ? '' : String(paramValue).trim();
  const param = rawText === '' ? NaN : Number(rawText);
  if (!Number.isFinite(param)) {
    return { sell: null, buy: null, sellNoBound: false, buyImpossible: false, valid: false, error: '조건 값을 입력해 주세요.' };
  }
  const kind = candidate.pair_kind;
  const sellRole = candidate.sell_role;
  const inputs = candidate.inputs || null;

  if (kind === 'pref_spread') {
    if (!(param > -50 && param < 100)) {
      return { sell: null, buy: null, sellNoBound: false, buyImpossible: false, valid: false, error: '괴리율은 -50% 초과 100% 미만이어야 합니다.' };
    }
    const common = _pfSwitchPositive(inputs?.common_price);
    const preferred = _pfSwitchPositive(inputs?.preferred_price);
    if (common === null || preferred === null) {
      if (candidate.limits && Number(candidate.default_param) === param) {
        const s = candidate.limits.sell ?? null;
        const b = candidate.limits.buy ?? null;
        return { sell: s, buy: b, sellNoBound: false, buyImpossible: b === null, valid: true, missingInputs: true, error: null };
      }
      return { sell: null, buy: null, sellNoBound: false, buyImpossible: false, valid: true, missingInputs: true, error: '장중 시세 입력값이 없습니다.' };
    }
    const factor = 1 - param / 100;
    let sell = null;
    let buy = null;
    if (sellRole === 'common') {
      sell = pfAlgoRoundToTick(preferred / factor, 'sell');
      buy = pfAlgoRoundToTick(common * factor, 'buy');
    } else if (sellRole === 'preferred') {
      sell = pfAlgoRoundToTick(common * factor, 'sell');
      buy = pfAlgoRoundToTick(preferred / factor, 'buy');
    } else {
      return { sell: null, buy: null, sellNoBound: false, buyImpossible: false, valid: false, error: '지원하지 않는 교체 방향입니다.' };
    }
    return { sell, buy, sellNoBound: false, buyImpossible: buy === null, valid: true, missingInputs: false, error: null };
  }

  if (kind === 'holding_nav') {
    if (!(param > 0 && param <= 300)) {
      return { sell: null, buy: null, sellNoBound: false, buyImpossible: false, valid: false, error: '지분가치 대비 비율은 0% 초과 300% 이하이어야 합니다.' };
    }
    const holdingPrice = _pfSwitchPositive(inputs?.holding_price);
    const subPrice = _pfSwitchPositive(inputs?.sub_price);
    const subShares = _pfSwitchPositive(inputs?.sub_shares);
    const othersValue = _pfSwitchNonNegative(inputs?.others_value);
    const floatShares = _pfSwitchPositive(inputs?.float_shares);
    if (holdingPrice === null || subPrice === null || subShares === null || othersValue === null || floatShares === null) {
      if (candidate.limits && Number(candidate.default_param) === param) {
        const s = candidate.limits.sell ?? null;
        const b = candidate.limits.buy ?? null;
        const sellNoBound = sellRole === 'subsidiary' && s === 1;
        return { sell: s, buy: b, sellNoBound, buyImpossible: b === null, valid: true, missingInputs: true, error: null };
      }
      return { sell: null, buy: null, sellNoBound: false, buyImpossible: false, valid: true, missingInputs: true, error: '지주사 지분가치 입력값이 없습니다.' };
    }
    const nav = (othersValue + subPrice * subShares) / floatShares;
    const impliedSub = ((holdingPrice * (100 / param)) * floatShares - othersValue) / subShares;
    if (sellRole === 'holding') {
      const sell = pfAlgoRoundToTick(nav * (param / 100), 'sell');
      const buy = impliedSub <= 0 ? null : pfAlgoRoundToTick(impliedSub, 'buy');
      return { sell, buy, sellNoBound: false, buyImpossible: buy === null, valid: true, missingInputs: false, error: null };
    }
    if (sellRole === 'subsidiary') {
      const sell = impliedSub <= 0 ? 1 : pfAlgoRoundToTick(impliedSub, 'sell');
      const sellNoBound = impliedSub <= 0 || sell === 1;
      const buy = pfAlgoRoundToTick(nav * (param / 100), 'buy');
      return { sell, buy, sellNoBound, buyImpossible: buy === null, valid: true, missingInputs: false, error: null };
    }
    return { sell: null, buy: null, sellNoBound: false, buyImpossible: false, valid: false, error: '지원하지 않는 교체 방향입니다.' };
  }

  return { sell: null, buy: null, sellNoBound: false, buyImpossible: false, valid: false, error: '지원하지 않는 교체 짝 종류입니다.' };
}

function pfAlgoSwitchEstimateBuyQty(quantity, sellPrice, buyPrice, sellCostRate = PF_SWITCH_DEFAULT_COST_RATE) {
  const qty = _pfSwitchPositive(quantity);
  const sp = _pfSwitchPositive(sellPrice);
  const bp = _pfSwitchPositive(buyPrice);
  const rate = _pfSwitchNonNegative(sellCostRate);
  if (qty === null || sp === null || bp === null) return null;
  const effectiveRate = rate !== null && rate < 1 ? rate : PF_SWITCH_DEFAULT_COST_RATE;
  return Math.floor((qty * sp * (1 - effectiveRate)) / bp);
}

function pfAlgoSwitchPeriodRange(days, options = PfAlgoSwitch.options) {
  const label = PF_ALGO_DAY_LABELS[days] || `${days}일`;
  const start = options?.start_date || null;
  const end = options?.day_choices?.[String(days)] || null;
  if (start && end) {
    const range = start === end ? _pfAlgoFmtYmd(start) : `${_pfAlgoFmtYmd(start)} ~ ${_pfAlgoFmtYmd(end)}`;
    return { start, end, range, text: `${label} (${days}거래일 · ${range})` };
  }
  if (Array.isArray(options?.trading_days) && options.trading_days.length) {
    return pfAlgoPeriodRange(days, options.trading_days);
  }
  return { start: null, end: null, range: '', text: `${label} (${days}거래일)` };
}

function _pfSwitchDayChoices(options = PfAlgoSwitch.options) {
  const map = options?.day_choices;
  if (map && typeof map === 'object') {
    const parsed = Object.keys(map).map(Number).filter(n => Number.isInteger(n) && n > 0).sort((a, b) => a - b);
    if (parsed.length) return parsed;
  }
  return PF_ALGO_DAYS;
}

function _pfSwitchCostRate(options = PfAlgoSwitch.options) {
  const rate = _pfSwitchNonNegative(options?.defaults?.sell_cost_rate);
  return rate !== null && rate < 1 ? rate : PF_SWITCH_DEFAULT_COST_RATE;
}

function _pfSwitchSelectedCandidate() {
  const list = PfAlgoSwitch.options?.candidates || [];
  const idx = PfAlgoSwitch.selectedIndex;
  if (idx === null || idx === undefined || idx < 0 || idx >= list.length) return null;
  const cand = list[idx];
  return cand && cand.available ? cand : null;
}

function _pfSwitchSpeed() {
  return _pfOrdEl('SwitchSpeeds')?.querySelector('input[name="pfOrderSwitchSpeed"]:checked')?.value || 'patient';
}

function _pfSwitchClearConfirm() {
  PfAlgoSwitch.pending = null;
  const box = _pfOrdEl('SwitchConfirm');
  if (box) { box.innerHTML = ''; box.hidden = true; }
  const submit = _pfOrdEl('SwitchSubmit');
  if (submit) submit.hidden = true;
}

function _pfSwitchStopPoll() {
  if (typeof cancelPoll === 'function') cancelPoll(PF_SWITCH_POLL_NAME);
  PfAlgoSwitch.pollHandle = null;
}

function _pfSwitchHasLive(list = PfAlgoSwitch.switches) {
  return (list || []).some(sw => sw.state === 'active' || sw.state === 'paused');
}

function _pfSwitchSyncPoll() {
  const dialogOpen = !!_pfOrdEl('Dialog')?.open;
  const shouldPoll = dialogOpen && PfOrder.mode === 'switch' && !!PfOrder.accountId && !!PfOrder.code && _pfSwitchHasLive();
  if (!shouldPoll) {
    _pfSwitchStopPoll();
    return;
  }
  if (PfAlgoSwitch.pollHandle && PfAlgoSwitch.pollHandle.isActive()) return;
  if (typeof schedulePoll === 'function') {
    PfAlgoSwitch.pollHandle = schedulePoll(
      PF_SWITCH_POLL_NAME,
      () => pfAlgoSwitchLoadList({ silent: true }),
      PF_ALGO_POLL_MS,
      { when: () => !!_pfOrdEl('Dialog')?.open && PfOrder.mode === 'switch' && !PfAlgoSwitch.busy },
    );
  }
}

function _pfSwitchUpdateModeTag() {
  const tag = _pfOrdEl('SwitchModeTag');
  const dryRun = !!_pfOrdEl('SwitchDryRun')?.checked;
  if (tag) {
    tag.textContent = dryRun ? '연습 모드' : '실주문';
    tag.classList.toggle('is-live', !dryRun);
    tag.classList.toggle('is-dry-run', dryRun);
  }
}

function _pfSwitchRenderDays() {
  const host = _pfOrdEl('SwitchDays');
  const choices = _pfSwitchDayChoices();
  if (!choices.includes(PfAlgoSwitch.days)) PfAlgoSwitch.days = choices[0] || 5;
  if (host) {
    host.innerHTML = choices.map(days => {
      const label = PF_ALGO_DAY_LABELS[days] || `${days}일`;
      const pressed = days === PfAlgoSwitch.days;
      return `<button type="button" data-switch-days="${days}" aria-pressed="${pressed}">${escapeHtml(label)}</button>`;
    }).join('');
  }
  const note = _pfOrdEl('SwitchPeriodNote');
  if (note) note.textContent = pfAlgoSwitchPeriodRange(PfAlgoSwitch.days).text;
}

function _pfSwitchRenderCapacity() {
  const el = _pfOrdEl('SwitchCapacity');
  if (!el) return;
  const cap = PfAlgoSwitch.capacity;
  if (cap && cap.loading) {
    el.textContent = '팔 수 있는 수량을 조회하고 있습니다…';
    return;
  }
  if (cap && cap.error) {
    el.textContent = cap.error;
    return;
  }
  if (cap && cap.quantity !== null && cap.quantity !== undefined) {
    el.textContent = `팔 수 있는 수량 ${_pfOrdNum(cap.quantity)}주`;
    return;
  }
  el.textContent = '';
}

function _pfSwitchFormatLimits(calc) {
  const sellText = calc.sellNoBound
    ? '매도 짝 조건과 무관(VWAP 가드)'
    : calc.sell !== null ? `매도 ${_pfOrdNum(calc.sell)}원 이상` : '매도 —';
  const buyText = calc.buy !== null ? `매수 ${_pfOrdNum(calc.buy)}원 이하` : '매수 지금은 살 수 없음';
  const sellHtml = calc.sellNoBound
    ? '매도 <strong>짝 조건과 무관(VWAP 가드)</strong>'
    : calc.sell !== null ? `매도 <strong>${_pfOrdNum(calc.sell)}원</strong> 이상` : '매도 <strong>—</strong>';
  const buyHtml = calc.buy !== null
    ? `매수 <strong>${_pfOrdNum(calc.buy)}원</strong> 이하`
    : '매수 <strong class="pf-algo-limit-err">지금은 살 수 없음</strong>';
  return { sellText, buyText, text: `${sellText} · ${buyText}`, html: `${sellHtml} · ${buyHtml}` };
}

function _pfSwitchUpdateLimitsDisplay() {
  const el = _pfOrdEl('SwitchLimits');
  if (!el) return;
  const cand = _pfSwitchSelectedCandidate();
  if (!cand) { el.innerHTML = ''; return; }
  const calc = pfAlgoSwitchComputeLimits(cand, _pfOrdEl('SwitchParam')?.value);
  if (!calc.valid) {
    el.innerHTML = `<span class="pf-algo-limit-err">${escapeHtml(calc.error || '한도가를 계산할 수 없습니다.')}</span>`;
    return;
  }
  if (calc.missingInputs && calc.sell === null && calc.buy === null) {
    el.innerHTML = `<span class="pf-algo-limit-err">${escapeHtml(calc.error || '한도가를 계산할 수 없습니다.')}</span>`;
    return;
  }
  el.innerHTML = _pfSwitchFormatLimits(calc).html;
}

function _pfSwitchUpdateEstimateDisplay() {
  const el = _pfOrdEl('SwitchEstimate');
  if (!el) return;
  const cand = _pfSwitchSelectedCandidate();
  if (!cand) { el.textContent = ''; return; }
  const qty = Number(_pfOrdEl('SwitchQty')?.value);
  if (!Number.isInteger(qty) || qty < 1) {
    el.textContent = '';
    return;
  }
  const est = pfAlgoSwitchEstimateBuyQty(qty, cand.sell?.price, cand.buy?.price, _pfSwitchCostRate());
  if (est === null) {
    el.textContent = '';
    return;
  }
  const buyName = cand.buy?.name || cand.buy?.code || '매수 종목';
  el.textContent = `매수 추정 수량: ${buyName} 약 ${_pfOrdNum(est)}주`;
}

function _pfSwitchRenderWeight(candidate) {
  const el = _pfOrdEl('SwitchWeight');
  if (!el) return;
  const raw = candidate?.weight_pct;
  const weight = raw !== null && raw !== undefined && raw !== '' ? Number(raw) : NaN;
  if (!Number.isFinite(weight)) {
    el.hidden = true;
    el.innerHTML = '';
    return;
  }
  const lowWarn = weight < PF_SWITCH_HOLDING_WEIGHT_WARN_PCT
    ? '<span class="pf-switch-weight-warn">자회사 가격이 조건에 거의 영향을 주지 않습니다.</span>'
    : '';
  el.hidden = false;
  el.innerHTML = `자회사 비중 <strong>${escapeHtml(_pfOrdNum(weight, 1))}%</strong>${lowWarn}`;
}

function _pfSwitchRenderDetail({ resetParam = false, fetchCapacity = false } = {}) {
  const body = _pfOrdEl('SwitchBody');
  const cand = _pfSwitchSelectedCandidate();
  if (!body) return;
  if (!cand) {
    body.hidden = true;
    pfAlgoRenderBandInto(_pfOrdEl('SwitchBand'), null);
    _pfSwitchRenderWeight(null);
    if (_pfOrdEl('SwitchLimits')) _pfOrdEl('SwitchLimits').innerHTML = '';
    if (_pfOrdEl('SwitchEstimate')) _pfOrdEl('SwitchEstimate').textContent = '';
    PfAlgoSwitch.capacity = null;
    _pfSwitchRenderCapacity();
    return;
  }
  body.hidden = false;
  if (_pfOrdEl('SwitchParamLabel')) _pfOrdEl('SwitchParamLabel').textContent = cand.param_label || '조건 값';
  if (resetParam && _pfOrdEl('SwitchParam')) {
    _pfOrdEl('SwitchParam').value = cand.default_param !== null && cand.default_param !== undefined ? String(cand.default_param) : '';
  }
  _pfSwitchRenderWeight(cand);
  _pfSwitchUpdateLimitsDisplay();
  _pfSwitchUpdateEstimateDisplay();
  pfAlgoRenderBandInto(_pfOrdEl('SwitchBand'), cand.band || null, {
    metricLabel: cand.metric_label || cand.band?.metric || null,
  });
  if (fetchCapacity) {
    pfAlgoSwitchLoadCapacity(cand);
  }
}

function _pfSwitchRenderCandidates({ resetParam = false, fetchCapacity = false } = {}) {
  const host = _pfOrdEl('SwitchCandidates');
  if (!host) return;
  const candidates = PfAlgoSwitch.options?.candidates || [];
  if (!candidates.length) {
    PfAlgoSwitch.selectedIndex = null;
    host.innerHTML = '<p class="pf-trade-help pf-switch-empty">이 종목은 교체할 짝이 없습니다.</p>';
    _pfSwitchRenderDetail();
    return;
  }
  const prevIdx = PfAlgoSwitch.selectedIndex;
  const currentOk = prevIdx !== null && prevIdx >= 0 && prevIdx < candidates.length && candidates[prevIdx].available;
  let selectionChanged = false;
  if (!currentOk) {
    const firstIdx = candidates.findIndex(c => c.available);
    PfAlgoSwitch.selectedIndex = firstIdx >= 0 ? firstIdx : null;
    selectionChanged = true;
    resetParam = true;
    fetchCapacity = PfAlgoSwitch.selectedIndex !== null;
  }
  host.innerHTML = candidates.map((c, idx) => {
    const checked = idx === PfAlgoSwitch.selectedIndex && c.available;
    const disabled = !c.available;
    const err = disabled && c.error ? `<small class="pf-algo-kind-error">${escapeHtml(c.error)}</small>` : '';
    return `<label class="pf-algo-kind-item${disabled ? ' is-disabled' : ''}${checked ? ' is-selected' : ''}">`
      + `<input type="radio" name="pfOrderSwitchCandidate" value="${idx}"${checked ? ' checked' : ''}${disabled ? ' disabled' : ''}>`
      + `<span class="pf-algo-kind-body"><strong>${escapeHtml(c.label || '')}</strong>${err}</span>`
      + `</label>`;
  }).join('');
  _pfSwitchRenderDetail({ resetParam, fetchCapacity: fetchCapacity || selectionChanged });
}

function _pfSwitchApplyDefaults(defaults) {
  if (!defaults) return;
  const choices = _pfSwitchDayChoices();
  if (choices.includes(Number(defaults.days))) PfAlgoSwitch.days = Number(defaults.days);
  const speed = defaults.speed === 'normal' ? 'normal' : 'patient';
  const speedInput = _pfOrdEl('SwitchSpeeds')?.querySelector(`input[name="pfOrderSwitchSpeed"][value="${speed}"]`);
  if (speedInput) speedInput.checked = true;
  if (typeof defaults.dry_run === 'boolean' && _pfOrdEl('SwitchDryRun')) {
    _pfOrdEl('SwitchDryRun').checked = defaults.dry_run;
  }
  _pfSwitchUpdateModeTag();
}

function _pfSwitchResetFormState() {
  PfAlgoSwitch.options = null;
  PfAlgoSwitch.selectedIndex = null;
  PfAlgoSwitch.days = 5;
  PfAlgoSwitch.capacity = null;
  PfAlgoSwitch.switches = [];
  PfAlgoSwitch.expandedIds.clear();
  PfAlgoSwitch.eventsById.clear();
  PfAlgoSwitch.contextKey = null;
  _pfSwitchClearConfirm();
  if (_pfOrdEl('SwitchQty')) _pfOrdEl('SwitchQty').value = '';
  if (_pfOrdEl('SwitchParam')) _pfOrdEl('SwitchParam').value = '';
  if (_pfOrdEl('SwitchDryRun')) _pfOrdEl('SwitchDryRun').checked = true;
  if (_pfOrdEl('SwitchCandidates')) _pfOrdEl('SwitchCandidates').innerHTML = '';
  if (_pfOrdEl('SwitchBody')) _pfOrdEl('SwitchBody').hidden = true;
  if (_pfOrdEl('SwitchList')) _pfOrdEl('SwitchList').innerHTML = '';
  if (_pfOrdEl('SwitchCapacity')) _pfOrdEl('SwitchCapacity').textContent = '';
  if (_pfOrdEl('SwitchPeriodNote')) _pfOrdEl('SwitchPeriodNote').textContent = '';
  if (_pfOrdEl('SwitchLimits')) _pfOrdEl('SwitchLimits').innerHTML = '';
  if (_pfOrdEl('SwitchEstimate')) _pfOrdEl('SwitchEstimate').textContent = '';
  _pfSwitchRenderWeight(null);
  pfAlgoRenderBandInto(_pfOrdEl('SwitchBand'), null);
  _pfSwitchRenderDays();
  _pfSwitchUpdateModeTag();
}

async function pfAlgoSwitchLoadCapacity(candidate, { fillMax = false } = {}) {
  if (!candidate?.sell?.code || !PfOrder.accountId) return;
  const orderGen = PfOrder.generation;
  const capGen = ++PfAlgoSwitch.capacityGen;
  PfAlgoSwitch.capacity = { loading: true, code: candidate.sell.code };
  _pfSwitchRenderCapacity();
  const params = new URLSearchParams({
    code: candidate.sell.code,
    side: 'sell',
    account_id: PfOrder.accountId,
  });
  try {
    const cap = await apiFetchJson(`/api/orders/capacity?${params}`, { errorMessage: '팔 수 있는 수량을 조회하지 못했습니다.' });
    if (orderGen !== PfOrder.generation || capGen !== PfAlgoSwitch.capacityGen) return;
    PfAlgoSwitch.capacity = { ...cap, code: candidate.sell.code };
    _pfSwitchRenderCapacity();
    if (fillMax && Number(cap.quantity) > 0 && _pfOrdEl('SwitchQty')) {
      _pfOrdEl('SwitchQty').value = String(Math.floor(Number(cap.quantity)));
      _pfSwitchUpdateEstimateDisplay();
      _pfSwitchClearConfirm();
    }
  } catch (error) {
    if (orderGen !== PfOrder.generation || capGen !== PfAlgoSwitch.capacityGen) return;
    PfAlgoSwitch.capacity = { error: error.message, code: candidate.sell.code };
    _pfSwitchRenderCapacity();
  }
}

async function pfAlgoSwitchLoadOptions({ applyDefaults = false } = {}) {
  if (!PfOrder.accountId || !PfOrder.code) return;
  const orderGen = PfOrder.generation;
  const optGen = ++PfAlgoSwitch.optionsGen;
  const params = new URLSearchParams({ account_id: PfOrder.accountId, code: PfOrder.code });
  try {
    const data = await apiFetchJson(`/api/orders/algo/switch/options?${params}`, { errorMessage: '교체 매매 옵션을 불러오지 못했습니다.' });
    if (orderGen !== PfOrder.generation || optGen !== PfAlgoSwitch.optionsGen) return;
    PfAlgoSwitch.options = data;
    if (applyDefaults) _pfSwitchApplyDefaults(data.defaults);
    _pfSwitchRenderDays();
    _pfSwitchRenderCandidates({ resetParam: true, fetchCapacity: true });
    _pfSwitchUpdateModeTag();
    _pfSwitchClearConfirm();
  } catch (error) {
    if (orderGen === PfOrder.generation && optGen === PfAlgoSwitch.optionsGen) {
      _pfOrdStatus(error.message);
    }
  }
}

async function pfAlgoSwitchLoadList({ silent = false } = {}) {
  if (!PfOrder.accountId || !PfOrder.code) return;
  const orderGen = PfOrder.generation;
  const listGen = ++PfAlgoSwitch.listGen;
  const params = new URLSearchParams({ account_id: PfOrder.accountId, code: PfOrder.code });
  try {
    const data = await apiFetchJson(`/api/orders/algo/switch?${params}`, { errorMessage: '교체 매매 현황을 불러오지 못했습니다.' });
    if (orderGen !== PfOrder.generation || listGen !== PfAlgoSwitch.listGen) return;
    PfAlgoSwitch.switches = Array.isArray(data?.switches) ? data.switches : [];
    pfAlgoSwitchRenderList();
    _pfSwitchSyncPoll();
  } catch (error) {
    if (orderGen === PfOrder.generation && listGen === PfAlgoSwitch.listGen && !silent) {
      _pfOrdStatus(error.message);
      if (_pfOrdEl('SwitchList')) {
        _pfOrdEl('SwitchList').innerHTML = `<h3>교체 매매 현황</h3><p class="pf-trade-help">${escapeHtml(error.message)}</p>`;
      }
    }
  }
}

function pfAlgoSwitchRequest() {
  const account = _pfOrdAccount();
  if (!account) throw new Error('주문할 계좌를 선택해 주세요.');
  const cand = _pfSwitchSelectedCandidate();
  if (!cand || !cand.available) throw new Error('선택할 수 있는 교체 짝이 없습니다.');
  const quantity = Number(_pfOrdEl('SwitchQty')?.value);
  if (!Number.isInteger(quantity) || quantity < 1 || quantity > 1000000) {
    throw new Error('매도 수량은 1주 이상의 정수로 입력해 주세요.');
  }
  const days = Number(PfAlgoSwitch.days);
  if (!_pfSwitchDayChoices().includes(days)) throw new Error('기간을 선택해 주세요.');
  const paramText = String(_pfOrdEl('SwitchParam')?.value || '').trim();
  const param = paramText === '' ? NaN : Number(paramText);
  const calc = pfAlgoSwitchComputeLimits(cand, paramText);
  if (!Number.isFinite(param) || !calc.valid) {
    throw new Error(calc.error || '유효한 조건 값을 입력해 주세요.');
  }
  const speed = _pfSwitchSpeed();
  const dryRun = !!_pfOrdEl('SwitchDryRun')?.checked;
  return {
    account_id: account.account_id,
    environment: account.environment,
    pair_kind: cand.pair_kind,
    sell_code: cand.sell.code,
    buy_code: cand.buy.code,
    quantity,
    days,
    param,
    speed,
    dry_run: dryRun,
    client_order_id: null,
  };
}

function pfAlgoSwitchReview() {
  try {
    const request = pfAlgoSwitchRequest();
    const account = _pfOrdAccount();
    const cand = _pfSwitchSelectedCandidate();
    const liveAccount = account.environment === 'live';
    const calc = pfAlgoSwitchComputeLimits(cand, request.param);
    const limitInfo = _pfSwitchFormatLimits(calc);
    const period = pfAlgoSwitchPeriodRange(request.days);
    const speedLabel = PF_ALGO_SPEED_LABELS[request.speed] || request.speed;
    const estBuy = pfAlgoSwitchEstimateBuyQty(request.quantity, cand.sell?.price, cand.buy?.price, _pfSwitchCostRate());
    const buyName = cand.buy?.name || cand.buy?.code || '';
    const estText = estBuy !== null ? ` · 매수 추정 ${escapeHtml(buyName)} 약 ${_pfOrdNum(estBuy)}주` : '';
    const metricLabel = cand.metric_label || cand.band?.metric || '조건';
    const unit = cand.band?.unit || '%';
    const cap = PfAlgoSwitch.capacity;
    const capWarn = cap && !cap.loading && !cap.error && cap.quantity !== null && cap.quantity !== undefined && request.quantity > Number(cap.quantity)
      ? `<p class="pf-order-warning">조회한 팔 수 있는 수량(${_pfOrdNum(cap.quantity)}주)보다 많습니다.</p>` : '';
    const weight = cand.weight_pct !== null && cand.weight_pct !== undefined && cand.weight_pct !== '' ? Number(cand.weight_pct) : NaN;
    const weightWarn = Number.isFinite(weight) && weight < PF_SWITCH_HOLDING_WEIGHT_WARN_PCT
      ? `<p class="pf-order-warning">자회사 비중 ${_pfOrdNum(weight, 1)}%: 자회사 가격이 조건에 거의 영향을 주지 않습니다.</p>` : '';
    const modeBadge = request.dry_run
      ? '<span class="pf-algo-badge is-dry-run">연습 모드</span>'
      : '<span class="pf-order-env is-live">실주문</span>';
    const modeHelp = request.dry_run
      ? '<p class="pf-trade-help">연습 모드: 실제 주문을 전송하지 않고 실행 판단만 기록합니다.</p>'
      : '<p class="pf-order-warning">실주문: 아래 버튼을 누르면 교체 매매가 시작되며 장중 실제 매도·매수 주문이 전송됩니다.</p>';

    PfAlgoSwitch.pending = request;
    const box = _pfOrdEl('SwitchConfirm');
    box.hidden = false;
    box.innerHTML = `<p><span class="pf-order-env${liveAccount ? ' is-live' : ''}">${liveAccount ? '실계좌' : '모의계좌'}</span> `
      + `${escapeHtml(account.name)} · ${escapeHtml(account.account_mask || '')} ${modeBadge}</p>`
      + `<p class="pf-order-confirm-line"><strong>${escapeHtml(cand.label || '')}</strong> · 매도 ${_pfOrdNum(request.quantity)}주${estText}</p>`
      + `<p class="pf-trade-help">기간: <strong>${escapeHtml(period.text)}</strong> · 속도: <strong>${escapeHtml(speedLabel)}</strong></p>`
      + `<p class="pf-trade-help">조건: <strong>${escapeHtml(metricLabel)} ${escapeHtml(String(request.param))}${escapeHtml(unit)}</strong> · ${limitInfo.html}</p>`
      + `${modeHelp}${weightWarn}${capWarn}`;

    const submit = _pfOrdEl('SwitchSubmit');
    submit.hidden = false;
    submit.className = 'pf-add-btn pf-order-submit';
    submit.textContent = request.dry_run
      ? '연습 교체 매매 시작'
      : `${liveAccount ? '실계좌' : '모의계좌'} 교체 매매 실주문 시작`;
    submit.scrollIntoView?.({ block: 'nearest' });
    _pfOrdStatus('');
  } catch (error) {
    _pfSwitchClearConfirm();
    _pfOrdStatus(error.message);
  }
}

async function pfAlgoSwitchSubmit() {
  const request = PfAlgoSwitch.pending;
  if (!request || PfAlgoSwitch.busy) return;
  PfAlgoSwitch.busy = true;
  PfAlgoSwitch.pending = null;
  const button = _pfOrdEl('SwitchSubmit');
  button.disabled = true;
  _pfOrdStatus('교체 매매를 등록하고 있습니다…');
  try {
    const created = await apiFetchJson('/api/orders/algo/switch', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(request),
      timeoutMs: 30000,
      errorMessage: '교체 매매를 등록하지 못했습니다.',
    });
    _pfSwitchClearConfirm();
    const prefix = created.dry_run ? '연습 교체 매매' : '교체 매매';
    _pfOrdStatus(`${prefix}를 등록했습니다 (#${created.switch_id}).`);
  } catch (error) {
    _pfSwitchClearConfirm();
    _pfOrdStatus(error.message);
  } finally {
    PfAlgoSwitch.busy = false;
    button.disabled = false;
  }
  await pfAlgoSwitchLoadList();
}

function _pfSwitchLegProgress(leg, { showTarget }) {
  const filled = Number(leg?.filled_quantity) || 0;
  const target = Number(leg?.target_quantity) || 0;
  const rawPct = leg?.progress_pct !== null && leg?.progress_pct !== undefined
    ? Number(leg.progress_pct)
    : (target > 0 ? (filled / target) * 100 : 0);
  const pct = Math.max(0, Math.min(100, Number.isFinite(rawPct) ? rawPct : 0));
  const pctText = pct.toFixed(1).replace(/\.0$/, '');
  const avg = Number(leg?.avg_fill_price) > 0 ? `${_pfOrdNum(leg.avg_fill_price, 1)}원` : '—';
  const countText = showTarget
    ? `${_pfOrdNum(filled)}/${_pfOrdNum(target)}주 (${pctText}%)`
    : `${_pfOrdNum(filled)}주`;
  return { pct, avg, countText };
}

function _pfSwitchRenderEventsHtml(switchId) {
  const entry = PfAlgoSwitch.eventsById.get(String(switchId));
  if (!entry) return '<p class="pf-trade-help">이력을 불러오고 있습니다…</p>';
  if (entry.error) return `<p class="pf-trade-help">${escapeHtml(entry.error)}</p>`;
  const events = entry.events || [];
  if (!events.length) return '<p class="pf-trade-help">기록된 이벤트가 없습니다.</p>';
  return `<ul class="pf-algo-event-list">${events.map(ev => {
    const leg = ev.leg === 'buy' ? 'buy' : ev.leg === 'sell' ? 'sell' : null;
    const legBadge = leg
      ? `<span class="pf-switch-event-leg is-${leg}">${leg === 'sell' ? '매도' : '매수'}</span>`
      : '';
    const kindLabel = PF_ALGO_EVENT_LABELS[ev.kind] || ev.kind || '';
    const at = _pfAlgoFmtEventAt(ev.at);
    return `<li class="pf-algo-event is-${escapeHtml(ev.kind || 'info')}">`
      + `<span class="pf-algo-event-at">${escapeHtml(at)}</span>`
      + `${legBadge}`
      + `<span class="pf-algo-event-kind">${escapeHtml(kindLabel)}</span>`
      + `<span class="pf-algo-event-msg">${escapeHtml(ev.message || '')}</span>`
      + `</li>`;
  }).join('')}</ul>`;
}

function pfAlgoSwitchRenderList() {
  const host = _pfOrdEl('SwitchList');
  if (!host) return;
  const list = PfAlgoSwitch.switches || [];
  if (!list.length) {
    host.innerHTML = '<h3>교체 매매 현황</h3><p class="pf-trade-help">이 종목의 교체 매매가 없습니다.</p>';
    return;
  }
  const cards = list.map(sw => {
    const id = sw.switch_id;
    const idKey = String(id);
    const state = sw.state || 'active';
    const stateLabel = PF_ALGO_STATE_LABELS[state] || state;
    const dryBadge = sw.dry_run ? '<span class="pf-algo-badge is-dry-run">연습</span>' : '';
    const sellProg = _pfSwitchLegProgress(sw.sell, { showTarget: true });
    const buyProg = _pfSwitchLegProgress(sw.buy, { showTarget: false });
    const realized = sw.realized_metric !== null && sw.realized_metric !== undefined
      ? `${_pfOrdNum(sw.realized_metric, 2)}%` : '—';
    const liveNote = sw.live_metric !== null && sw.live_metric !== undefined
      ? `<small>현재 ${_pfOrdNum(sw.live_metric, 2)}%</small>` : '';
    const unmatched = sw.unmatched_amount !== null && sw.unmatched_amount !== undefined
      ? `${_pfOrdNum(Math.round(Number(sw.unmatched_amount)))}원` : '—';
    const startYmd = _pfAlgoFmtYmd(sw.start_date);
    const endYmd = _pfAlgoFmtYmd(sw.end_date);
    const periodText = startYmd && endYmd && startYmd !== endYmd ? `${startYmd} ~ ${endYmd}` : (startYmd || endYmd || '—');
    const metricTitle = sw.pair_kind === 'pref_spread' ? '실현 괴리율' : '실현 지표';

    const workingParts = [];
    if (sw.sell?.working) workingParts.push(`매도 ${_pfOrdNum(sw.sell.working.price)}원 × ${_pfOrdNum(sw.sell.working.remaining)}주`);
    if (sw.buy?.working) workingParts.push(`매수 ${_pfOrdNum(sw.buy.working.price)}원 × ${_pfOrdNum(sw.buy.working.remaining)}주`);
    const workingHtml = workingParts.length
      ? `<p class="pf-algo-working">대기 주문: ${escapeHtml(workingParts.join(' · '))}</p>` : '';
    const pauseReason = sw.pause_reason
      ? `<p class="pf-algo-pause-reason">중지 사유: ${escapeHtml(sw.pause_reason)}</p>` : '';

    const sellDec = sw.last_decision?.sell || sw.sell?.last_decision || null;
    const buyDec = sw.last_decision?.buy || sw.buy?.last_decision || null;
    const decLines = [];
    if (sellDec?.reason) {
      decLines.push(`<p class="pf-algo-decision"><strong>매도 판단</strong>: ${escapeHtml(sellDec.reason)}${sellDec.at ? ` <small>${escapeHtml(_pfAlgoFmtClock(sellDec.at))}</small>` : ''}</p>`);
    }
    if (buyDec?.reason) {
      decLines.push(`<p class="pf-algo-decision"><strong>매수 판단</strong>: ${escapeHtml(buyDec.reason)}${buyDec.at ? ` <small>${escapeHtml(_pfAlgoFmtClock(buyDec.at))}</small>` : ''}</p>`);
    }
    const decisionsHtml = decLines.length ? `<div class="pf-switch-decisions">${decLines.join('')}</div>` : '';

    const actions = [];
    if (state === 'active') actions.push(`<button type="button" data-switch-action="pause" data-switch-id="${escapeHtml(idKey)}">일시정지</button>`);
    if (state === 'paused') actions.push(`<button type="button" data-switch-action="resume" data-switch-id="${escapeHtml(idKey)}">재개</button>`);
    if (state === 'active' || state === 'paused') {
      actions.push(`<button type="button" class="is-danger" data-switch-action="stop" data-switch-id="${escapeHtml(idKey)}">중단</button>`);
      if (sw.dry_run) actions.push(`<button type="button" class="is-primary" data-switch-action="go-live" data-switch-id="${escapeHtml(idKey)}">실주문 전환</button>`);
    }
    const expanded = PfAlgoSwitch.expandedIds.has(idKey);
    actions.push(`<button type="button" data-switch-toggle="${escapeHtml(idKey)}" aria-expanded="${expanded}">${expanded ? '이력 닫기' : '이력'}</button>`);

    return `<article class="pf-algo-card pf-switch-card is-${escapeHtml(state)}" data-switch-id="${escapeHtml(idKey)}">`
      + `<div class="pf-algo-card-head">`
      + `<span class="pf-algo-card-title"><strong>${escapeHtml(sw.label || '')}</strong> <span class="pf-algo-badge is-${escapeHtml(state)}">${escapeHtml(stateLabel)}</span>${dryBadge}</span>`
      + `<span class="pf-algo-card-id">#${escapeHtml(idKey)}</span>`
      + `</div>`
      + (sw.condition_label ? `<p class="pf-switch-card-sub">${escapeHtml(sw.condition_label)}</p>` : '')
      + `<div class="pf-switch-legs">`
      + `<div class="pf-switch-leg-row" data-switch-leg="sell">`
      + `<span class="pf-switch-leg-tag is-sell">매도</span>`
      + `<div class="pf-algo-progress"><span class="pf-algo-progress-fill pf-switch-leg-fill is-sell" style="width:${sellProg.pct.toFixed(1)}%"></span></div>`
      + `<span class="pf-switch-leg-text">${sellProg.countText} <span class="pf-switch-leg-avg">· 평균 ${sellProg.avg}</span></span>`
      + `</div>`
      + `<div class="pf-switch-leg-row" data-switch-leg="buy">`
      + `<span class="pf-switch-leg-tag is-buy">매수</span>`
      + `<div class="pf-algo-progress"><span class="pf-algo-progress-fill pf-switch-leg-fill is-buy" style="width:${buyProg.pct.toFixed(1)}%"></span></div>`
      + `<span class="pf-switch-leg-text">${buyProg.countText} <span class="pf-switch-leg-avg">· 평균 ${buyProg.avg}</span></span>`
      + `</div>`
      + `</div>`
      + `<dl class="pf-algo-meta">`
      + `<div><dt>${escapeHtml(metricTitle)}</dt><dd>${realized}${liveNote}</dd></div>`
      + `<div><dt>미매칭 금액</dt><dd>${unmatched}</dd></div>`
      + `<div><dt>기간</dt><dd>${escapeHtml(periodText)}</dd></div>`
      + `</dl>`
      + `${workingHtml}${pauseReason}${decisionsHtml}`
      + `<div class="pf-algo-actions">${actions.join('')}</div>`
      + `<div class="pf-algo-events" data-switch-events="${escapeHtml(idKey)}"${expanded ? '' : ' hidden'}>${expanded ? _pfSwitchRenderEventsHtml(idKey) : ''}</div>`
      + `</article>`;
  }).join('');
  host.innerHTML = `<h3>교체 매매 현황</h3><div class="pf-algo-cards">${cards}</div>`;
}

async function pfAlgoSwitchLoadEvents(switchId) {
  const idKey = String(switchId);
  const orderGen = PfOrder.generation;
  try {
    const data = await apiFetchJson(`/api/orders/algo/switch/${encodeURIComponent(idKey)}`, { errorMessage: '교체 매매 이력을 불러오지 못했습니다.' });
    if (orderGen !== PfOrder.generation) return;
    PfAlgoSwitch.eventsById.set(idKey, { events: Array.isArray(data?.events) ? data.events : [] });
  } catch (error) {
    if (orderGen !== PfOrder.generation) return;
    PfAlgoSwitch.eventsById.set(idKey, { error: error.message });
    _pfOrdStatus(error.message);
  }
  const slot = _pfOrdEl('SwitchList')?.querySelector(`[data-switch-events="${idKey}"]`);
  if (slot && PfAlgoSwitch.expandedIds.has(idKey)) {
    slot.innerHTML = _pfSwitchRenderEventsHtml(idKey);
  }
}

function pfAlgoSwitchToggleEvents(switchId) {
  const idKey = String(switchId);
  if (PfAlgoSwitch.expandedIds.has(idKey)) {
    PfAlgoSwitch.expandedIds.delete(idKey);
    pfAlgoSwitchRenderList();
    return;
  }
  PfAlgoSwitch.expandedIds.add(idKey);
  PfAlgoSwitch.eventsById.delete(idKey);
  pfAlgoSwitchRenderList();
  pfAlgoSwitchLoadEvents(idKey);
}

async function pfAlgoSwitchAction(switchId, action, button) {
  const idKey = String(switchId);
  if (PfAlgoSwitch.busy) return;
  if (action === 'stop' && !confirm('이 교체 매매를 중단할까요? 양쪽 대기 주문도 함께 취소됩니다.')) return;
  if (action === 'go-live' && !confirm('연습 모드를 끝내고 실제 주문으로 전환할까요? 이후부터 실제 주문이 전송됩니다.')) return;
  const actionLabel = { pause: '일시정지', resume: '재개', stop: '중단', 'go-live': '실주문 전환' }[action] || action;
  PfAlgoSwitch.busy = true;
  if (button) button.disabled = true;
  _pfOrdStatus(`교체 매매 #${idKey} ${actionLabel} 요청 중…`);
  try {
    await apiFetchJson(`/api/orders/algo/switch/${encodeURIComponent(idKey)}/${action}`, {
      method: 'POST',
      timeoutMs: 30000,
      errorMessage: `교체 매매 ${actionLabel}에 실패했습니다.`,
    });
    _pfOrdStatus(`교체 매매 #${idKey} ${actionLabel} 완료.`);
  } catch (error) {
    _pfOrdStatus(error.message);
  } finally {
    PfAlgoSwitch.busy = false;
    if (button) button.disabled = false;
  }
  await pfAlgoSwitchLoadList();
  if (PfAlgoSwitch.expandedIds.has(idKey)) await pfAlgoSwitchLoadEvents(idKey);
}

// ---- portfolio-broker-order.js 연동 훅 ------------------------------------------

function pfAlgoSwitchOnOpen() {
  const nextKey = `${PfOrder.accountId || ''}:${PfOrder.code || ''}`;
  _pfSwitchResetFormState();
  PfAlgoSwitch.contextKey = nextKey;
  if (PfOrder.mode === 'switch') {
    pfAlgoSwitchLoadOptions({ applyDefaults: true });
    pfAlgoSwitchLoadList();
  }
}

function pfAlgoSwitchSetMode(mode) {
  if (mode !== 'switch') {
    _pfSwitchClearConfirm();
    _pfSwitchStopPoll();
    return;
  }
  const nextKey = `${PfOrder.accountId || ''}:${PfOrder.code || ''}`;
  const fresh = PfAlgoSwitch.contextKey !== nextKey || !PfAlgoSwitch.options;
  if (PfAlgoSwitch.contextKey !== nextKey) {
    _pfSwitchResetFormState();
    PfAlgoSwitch.contextKey = nextKey;
  }
  _pfSwitchUpdateModeTag();
  pfAlgoSwitchLoadOptions({ applyDefaults: fresh });
  pfAlgoSwitchLoadList();
}

function pfAlgoSwitchCleanup() {
  PfAlgoSwitch.optionsGen += 1;
  PfAlgoSwitch.capacityGen += 1;
  PfAlgoSwitch.listGen += 1;
  _pfSwitchStopPoll();
  _pfSwitchClearConfirm();
}

// ---- 이벤트 연결 (지연 로드 시 한 번) ----------------------------------------------

if (_pfOrdEl('Modes')) {
  _pfOrdEl('Modes').hidden = false;
  const switchBtn = _pfOrdEl('Modes').querySelector('[data-order-mode="switch"]');
  if (switchBtn) switchBtn.hidden = false;
}

if (_pfOrdEl('SwitchFields')) {
  _pfOrdEl('SwitchFields').addEventListener('click', event => {
    const dayBtn = event.target.closest('[data-switch-days]');
    if (dayBtn) {
      const days = Number(dayBtn.dataset.switchDays);
      if (_pfSwitchDayChoices().includes(days)) {
        PfAlgoSwitch.days = days;
        _pfSwitchRenderDays();
        _pfSwitchClearConfirm();
      }
      return;
    }
    if (event.target.id === 'pfOrderSwitchMax') {
      const cand = _pfSwitchSelectedCandidate();
      if (!cand) return;
      const cap = PfAlgoSwitch.capacity;
      if (cap && !cap.loading && !cap.error && cap.code === cand.sell?.code && Number(cap.quantity) > 0) {
        _pfOrdEl('SwitchQty').value = String(Math.floor(Number(cap.quantity)));
        _pfSwitchUpdateEstimateDisplay();
        _pfSwitchClearConfirm();
      } else {
        pfAlgoSwitchLoadCapacity(cand, { fillMax: true });
      }
    }
  });

  _pfOrdEl('SwitchFields').addEventListener('change', event => {
    if (event.target.name === 'pfOrderSwitchCandidate') {
      const idx = Number(event.target.value);
      const list = PfAlgoSwitch.options?.candidates || [];
      if (Number.isInteger(idx) && idx >= 0 && idx < list.length && list[idx].available) {
        PfAlgoSwitch.selectedIndex = idx;
        _pfSwitchRenderCandidates({ resetParam: true, fetchCapacity: true });
        _pfSwitchClearConfirm();
      }
      return;
    }
    if (event.target.id === 'pfOrderSwitchDryRun') {
      _pfSwitchUpdateModeTag();
    }
    _pfSwitchClearConfirm();
  });

  _pfOrdEl('SwitchFields').addEventListener('input', event => {
    if (event.target.id === 'pfOrderSwitchParam') {
      _pfSwitchUpdateLimitsDisplay();
    } else if (event.target.id === 'pfOrderSwitchQty') {
      _pfSwitchUpdateEstimateDisplay();
    }
    _pfSwitchClearConfirm();
  });
}

if (_pfOrdEl('SwitchSubmit')) {
  _pfOrdEl('SwitchSubmit').addEventListener('click', pfAlgoSwitchSubmit);
}

if (_pfOrdEl('SwitchList')) {
  _pfOrdEl('SwitchList').addEventListener('click', event => {
    const actionBtn = event.target.closest('[data-switch-action]');
    if (actionBtn) {
      pfAlgoSwitchAction(actionBtn.dataset.switchId, actionBtn.dataset.switchAction, actionBtn);
      return;
    }
    const toggleBtn = event.target.closest('[data-switch-toggle]');
    if (toggleBtn) {
      pfAlgoSwitchToggleEvents(toggleBtn.dataset.switchToggle);
    }
  });
}
