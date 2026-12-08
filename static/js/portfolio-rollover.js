// NH 주식선물 롤오버 창 (지연 로드 그룹 'rollover'). 보유종목 계좌 도구줄과 계좌 관리의 NH 국내선물 카드에서 연다.
// 주문은 '실제 주문 전송'을 누른 경우에만 한 번 보낸다. 실패해도 자동으로 다시 보내지 않는다.
// 화면 가격은 제안값이며 서버가 잔고·호가·가격 범위를 다시 확인한다(services/brokers/futures_rollover.py).
// 전역 의존(utils.js): apiFetchJson, escapeHtml.
const PfRollover = { account: null, plan: null, position: null, quotes: null, pending: null, busy: false, generation: 0 };
const _pfRollEl = id => document.getElementById(`pfRollover${id}`);
const PF_ROLL_POSITION = { short: '매도', long: '매수' };
const PF_ROLL_SIDE = { buy: '매수', sell: '매도' };
const PF_ROLL_LEG = { spread: '스프레드', close: '근월물 청산', open: '원월물 진입' };
const PF_ROLL_STATE = { sending: '전송 중', pending: '체결 확인 중', final: '확정', rejected: '거절', unknown: '접수 여부 미확인' };

function _pfRollNum(value, digits = 0) {
  const number = Number(value);
  return value === null || value === undefined || value === '' || !Number.isFinite(number) ? '—' : number.toLocaleString('ko-KR', { maximumFractionDigits: digits });
}

function _pfRollSigned(value) {
  const number = Number(value);
  if (value === null || value === undefined || !Number.isFinite(number)) return '—';
  return (number > 0 ? '+' : '') + _pfRollNum(number);
}

function _pfRollBase() {
  return `/api/portfolio/accounts/${encodeURIComponent(PfRollover.account.account_id)}/namuh/rollover`;
}

function _pfRollStatus(text) { _pfRollEl('Status').textContent = text || ''; }

function _pfRollClearConfirm() {
  PfRollover.pending = null;
  _pfRollEl('Confirm').innerHTML = '';
  _pfRollEl('Submit').hidden = true;
}

function _pfRollResetForm() {
  // 주문 뒤에는 잔고가 바뀌므로 포지션을 다시 고르고 호가를 새로 받게 한다.
  PfRollover.position = PfRollover.quotes = null;
  _pfRollEl('Form').hidden = true;
}

function _pfRollDays(expiry) {
  const today = String(PfRollover.plan?.as_of || '').slice(0, 10);
  if (!expiry || !today) return '';
  const days = Math.round((Date.parse(expiry) - Date.parse(today)) / 86400000);
  return Number.isFinite(days) ? (days === 0 ? ' · 오늘 만기' : ` · D-${days}`) : '';
}

async function pfOpenRollover(account) {
  PfRollover.account = account;
  PfRollover.plan = PfRollover.position = PfRollover.quotes = null;
  PfRollover.generation += 1;
  _pfRollClearConfirm();
  _pfRollEl('Title').textContent = `${account.name} · 선물 롤오버`;
  _pfRollEl('Account').textContent = '';
  _pfRollEl('Positions').innerHTML = '';
  _pfRollEl('History').innerHTML = '';
  _pfRollEl('Form').hidden = true;
  const dialog = _pfRollEl('Dialog');
  if (!dialog.open) dialog.showModal();
  await pfLoadRolloverPlan();
}

async function pfLoadRolloverPlan() {
  const generation = PfRollover.generation;
  _pfRollStatus('NH 선물 잔고를 조회하고 있습니다…');
  try {
    const plan = await apiFetchJson(_pfRollBase(), { timeoutMs: 60000, errorMessage: '선물 잔고를 불러오지 못했습니다.' });
    if (generation !== PfRollover.generation) return;
    PfRollover.plan = plan;
    const live = plan.environment === 'live';
    _pfRollEl('Account').innerHTML = `<span class="pf-rollover-env${live ? ' is-live' : ''}">${live ? '실계좌' : '모의계좌'}</span> NH ${escapeHtml(plan.account_mask || '')} · 조회 ${escapeHtml(String(plan.as_of || '').slice(11, 16))}`
      + (plan.session_error ? ` · <strong>${escapeHtml(plan.session_error)}</strong>` : '');
    pfRenderRolloverPositions();
    pfRenderRolloverHistory(plan.rollovers || []);
    _pfRollStatus((plan.positions || []).length ? '' : '보유 중인 선물 계약이 없습니다.');
  } catch (error) {
    if (generation === PfRollover.generation) _pfRollStatus(error.message);
  }
}

function pfRenderRolloverPositions() {
  const positions = PfRollover.plan?.positions || [];
  if (!positions.length) { _pfRollEl('Positions').innerHTML = ''; return; }
  _pfRollEl('Positions').innerHTML = `<table class="pf-rollover-positions"><thead><tr><th>계약</th><th>포지션</th><th>청산가능</th><th>최종거래일</th><th>다음 결제월 보유</th><th></th></tr></thead><tbody>${positions.map(row => {
    const next = row.targets?.[0];
    const held = next ? `${escapeHtml(next.name)} ${next.held_quantity ? _pfRollSigned(next.held_quantity) + '계약' : '없음'}` : '—';
    const action = row.supported
      ? `<button type="button" data-roll-code="${escapeHtml(row.code)}"${PfRollover.position?.code === row.code ? ' aria-pressed="true"' : ''}>롤오버</button>`
      : `<small>${escapeHtml(row.reason || '대상 아님')}</small>`;
    return `<tr><td>${escapeHtml(row.name)}<br><small>${escapeHtml(row.code)}</small></td><td>${PF_ROLL_POSITION[row.side] || ''} ${_pfRollNum(row.quantity)}</td>`
      + `<td>${row.liquidatable === null || row.liquidatable === undefined ? '미확인' : _pfRollNum(row.liquidatable)}</td>`
      + `<td>${escapeHtml(row.expiry_date || '미확인')}${escapeHtml(_pfRollDays(row.expiry_date))}</td><td>${held}</td><td>${action}</td></tr>`;
  }).join('')}</tbody></table>`;
}

async function pfSelectRolloverPosition(code) {
  const position = (PfRollover.plan?.positions || []).find(row => row.code === code && row.supported);
  if (!position) return;
  PfRollover.position = position;
  PfRollover.quotes = null;
  _pfRollClearConfirm();
  pfRenderRolloverPositions();
  _pfRollEl('FormTitle').textContent = `${position.name} ${PF_ROLL_POSITION[position.side]} ${_pfRollNum(position.quantity)}계약 → 다음 결제월`;
  _pfRollEl('Target').innerHTML = position.targets.map(row => `<option value="${escapeHtml(row.code)}">${escapeHtml(row.name)}${row.spread_code ? '' : ' · 스프레드 종목 없음'}</option>`).join('');
  const available = Math.min(position.quantity, position.liquidatable ?? 0);
  const quantity = _pfRollEl('Quantity');
  quantity.max = String(available || position.quantity);
  quantity.value = available > 0 ? String(available) : '';
  _pfRollEl('Form').hidden = false;
  await pfLoadRolloverQuotes();
}

function _pfRollQuoteRow(label, quote) {
  if (!quote) return '';
  const book = (price, size) => price === null || price === undefined ? '없음' : `${_pfRollNum(price)} <small>(${_pfRollNum(size)})</small>`;
  return `<tr><td>${escapeHtml(label)}<br><small>${escapeHtml(quote.name || quote.code)}</small></td><td>${book(quote.bid, quote.bid_size)}</td><td>${book(quote.ask, quote.ask_size)}</td><td>${_pfRollNum(quote.price)}</td><td>${quote.continuous ? '접속매매' : '동시호가·정지'}</td></tr>`;
}

async function pfLoadRolloverQuotes() {
  const position = PfRollover.position;
  if (!position) return;
  const generation = PfRollover.generation;
  const far = _pfRollEl('Target').value;
  _pfRollClearConfirm();
  _pfRollEl('Quotes').innerHTML = '';
  _pfRollStatus('호가를 조회하고 있습니다…');
  try {
    const params = new URLSearchParams({ near: position.code, far, side: position.side });
    const data = await apiFetchJson(`${_pfRollBase()}/quotes?${params}`, { timeoutMs: 30000, errorMessage: '호가를 불러오지 못했습니다.' });
    if (generation !== PfRollover.generation || PfRollover.position !== position || _pfRollEl('Target').value !== far) return;
    PfRollover.quotes = data;
    const s = data.suggestions || {};
    const better = s.better === 'spread' && data.spread_code ? '스프레드 주문' : '개별 주문';
    const direction = position.side === 'short' ? '매도 포지션은 스프레드가 높을수록 유리합니다.' : '매수 포지션은 스프레드가 낮을수록 유리합니다.';
    _pfRollEl('Quotes').innerHTML = `<table><thead><tr><th>구분</th><th>매수호가</th><th>매도호가</th><th>현재가</th><th>상태</th></tr></thead><tbody>`
      + _pfRollQuoteRow('근월물', data.near) + _pfRollQuoteRow('원월물', data.far) + _pfRollQuoteRow('스프레드', data.spread) + '</tbody></table>'
      + `<p class="pf-trade-help">바로 체결되는 가격 기준 롤 스프레드(원월물 − 근월물): 개별 주문 ${_pfRollSigned(s.legs?.spread)}`
      + (data.spread_code ? ` · 스프레드 호가 ${_pfRollSigned(s.spread?.price)}` : ' · 스프레드 종목 없음')
      + ` · 호가 중간값 ${_pfRollSigned(Math.round(s.implied_spread ?? NaN))}. ${direction} 지금은 <strong>${better}</strong>이 유리합니다.</p>`;
    const spreadRadio = document.querySelector('input[name="pfRolloverMode"][value="spread"]');
    spreadRadio.disabled = !data.spread_code;
    const mode = s.better === 'spread' && data.spread_code ? 'spread' : 'legs';
    document.querySelector(`input[name="pfRolloverMode"][value="${mode}"]`).checked = true;
    const spreadPrice = s.spread?.price ?? (Number.isFinite(s.implied_spread) ? Math.round(s.implied_spread) : '');
    _pfRollEl('SpreadPrice').value = spreadPrice === null ? '' : String(spreadPrice);
    _pfRollEl('ClosePrice').value = s.legs?.close_price ?? '';
    _pfRollEl('OpenPrice').value = s.legs?.open_price ?? '';
    pfRolloverModeChanged();
    _pfRollStatus('');
  } catch (error) {
    if (generation === PfRollover.generation) _pfRollStatus(error.message);
  }
}

function _pfRollMode() {
  return document.querySelector('input[name="pfRolloverMode"]:checked')?.value || 'legs';
}

function pfRolloverModeChanged() {
  const mode = _pfRollMode();
  for (const label of _pfRollEl('Fields').querySelectorAll('[data-rollover-mode]')) {
    label.hidden = label.dataset.rolloverMode !== mode;
  }
  _pfRollClearConfirm();
}

function _pfRollNumberInput(id, label, { positive = false } = {}) {
  const raw = _pfRollEl(id).value.trim();
  const value = Number(raw);
  if (!raw || !Number.isFinite(value) || (positive && value <= 0)) throw new Error(`${label}을 확인해 주세요.`);
  return value;
}

function pfReviewRollover(event) {
  event?.preventDefault();
  const { position, quotes, plan } = PfRollover;
  _pfRollClearConfirm();
  if (!position || !quotes) { _pfRollStatus('호가를 먼저 조회해 주세요.'); return; }
  try {
    const quantity = Number(_pfRollEl('Quantity').value);
    const available = Math.min(position.quantity, position.liquidatable ?? 0);
    if (!Number.isInteger(quantity) || quantity < 1 || quantity > available) throw new Error(`수량은 1~${_pfRollNum(available)}계약 사이의 정수로 입력해 주세요.`);
    const mode = _pfRollMode();
    const request = { mode, near_code: position.code, far_code: _pfRollEl('Target').value, side: position.side, quantity,
      environment: plan.environment, condition: mode === 'spread' ? _pfRollEl('Condition').value : 'ioc' };
    const nearName = quotes.near?.name || position.name;
    const farName = quotes.far?.name || _pfRollEl('Target').selectedOptions[0]?.textContent || '';
    const closeSide = position.side === 'short' ? '매수' : '매도';
    const openSide = position.side === 'short' ? '매도' : '매수';
    let lines, rollSpread;
    if (mode === 'spread') {
      request.spread_price = _pfRollNumberInput('SpreadPrice', '스프레드 가격');
      rollSpread = request.spread_price;
      const condition = request.condition === 'ioc' ? 'IOC · 남은 수량은 즉시 취소' : '일반 · 체결될 때까지 대기(이 창에서 취소 가능)';
      lines = [`스프레드 ${escapeHtml(quotes.spread_code)} <strong>${openSide}</strong> ${_pfRollNum(quantity)}계약 @ ${_pfRollSigned(request.spread_price)} · ${condition}`,
        `체결되면 ${escapeHtml(nearName)} ${closeSide} + ${escapeHtml(farName)} ${openSide}가 같은 수량으로 함께 체결됩니다.`];
    } else {
      request.close_price = _pfRollNumberInput('ClosePrice', '근월물 가격', { positive: true });
      request.open_price = _pfRollNumberInput('OpenPrice', '원월물 가격', { positive: true });
      rollSpread = request.open_price - request.close_price;
      lines = [`① ${escapeHtml(nearName)} <strong>${closeSide}</strong> ${_pfRollNum(quantity)}계약 @ ${_pfRollNum(request.close_price)} · IOC`,
        `② ①에서 체결된 수량만큼 ${escapeHtml(farName)} <strong>${openSide}</strong> @ ${_pfRollNum(request.open_price)} · IOC`,
        '②가 덜 체결되면 부족분은 아래 기록에서 다시 주문합니다. ①이 체결되지 않으면 ②는 보내지 않습니다.'];
    }
    const amount = rollSpread * Number(quotes.multiplier || 0) * quantity;
    PfRollover.pending = request;
    const live = plan.environment === 'live';
    _pfRollEl('Confirm').innerHTML = `<p><span class="pf-rollover-env${live ? ' is-live' : ''}">${live ? '실계좌' : '모의계좌'}</span> NH ${escapeHtml(plan.account_mask || '')}</p>`
      + `<ol class="pf-rollover-lines">${lines.map(line => `<li>${line}</li>`).join('')}</ol>`
      + `<p class="pf-trade-help">롤 스프레드 ${_pfRollSigned(rollSpread)} × 거래승수 ${_pfRollNum(quotes.multiplier)} × ${_pfRollNum(quantity)}계약 = ${_pfRollSigned(amount)}원 (원월물 − 근월물 가격 차, 수수료 제외)</p>`;
    _pfRollEl('Submit').hidden = false;
    _pfRollEl('Submit').textContent = live ? '실제 주문 전송' : '모의 주문 전송';
    _pfRollStatus('');
  } catch (error) {
    _pfRollStatus(error.message);
  }
}

function _pfRollResultText(result) {
  const parts = [`${result.status_label || result.status} · 롤오버 ${_pfRollNum(result.rolled_qty)}/${_pfRollNum(result.requested_qty)}계약`];
  if (result.deficit_qty) parts.push(`원월물 부족 ${_pfRollNum(result.deficit_qty)}계약`);
  if (result.working_qty) parts.push(`대기 ${_pfRollNum(result.working_qty)}계약`);
  return parts.join(' · ');
}

async function _pfRollAfterOrder() {
  // 포트폴리오 잔고를 즉시 맞춘다. 실패해도 60초 주기 동기화가 반영한다.
  try {
    await apiFetchJson(`/api/portfolio/accounts/${encodeURIComponent(PfRollover.account.account_id)}/namuh/sync`, { method: 'POST', timeoutMs: 120000 });
    if (typeof loadPortfolio === 'function') await loadPortfolio({ force: true });
  } catch (_) { /* 다음 주기 동기화에서 반영 */ }
}

async function pfSubmitRollover() {
  const request = PfRollover.pending;
  if (!request || PfRollover.busy) return;
  PfRollover.busy = true;
  PfRollover.pending = null;
  const button = _pfRollEl('Submit');
  button.disabled = true;
  _pfRollStatus('주문을 보내고 체결을 확인하고 있습니다. 창을 닫지 마세요…');
  try {
    const result = await apiFetchJson(_pfRollBase(), { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(request), timeoutMs: 120000, errorMessage: '롤오버 주문을 처리하지 못했습니다.' });
    button.hidden = true;
    _pfRollEl('Confirm').innerHTML = '';
    _pfRollResetForm();
    _pfRollStatus(_pfRollResultText(result));
    await pfLoadRolloverPlan();
    _pfRollStatus(_pfRollResultText(result));
    _pfRollAfterOrder();
  } catch (error) {
    button.hidden = true;
    _pfRollResetForm();
    _pfRollStatus(`${error.message} 같은 주문을 다시 보내기 전에 아래 기록과 NH 체결내역을 확인하세요.`);
    await pfLoadRolloverPlan();
    _pfRollStatus(`${error.message} 같은 주문을 다시 보내기 전에 아래 기록과 NH 체결내역을 확인하세요.`);
  } finally {
    PfRollover.busy = false;
    button.disabled = false;
  }
}

function pfRenderRolloverHistory(rows) {
  if (!rows.length) { _pfRollEl('History').innerHTML = ''; return; }
  _pfRollEl('History').innerHTML = '<h3>최근 롤오버</h3>' + rows.map(row => {
    const orders = (row.orders || []).map(order => `<li>${PF_ROLL_LEG[order.leg] || order.leg} ${escapeHtml(order.contract)} ${PF_ROLL_SIDE[order.side] || ''} ${_pfRollNum(order.quantity)}@${_pfRollSigned(order.price)} ${order.condition === 'day' ? '일반' : 'IOC'}`
      + ` · 체결 ${_pfRollNum(order.filled_qty)}${order.fill_price !== null && order.fill_price !== undefined ? '@' + _pfRollNum(order.fill_price, 2) : ''} · ${PF_ROLL_STATE[order.state] || order.state}`
      + `${order.message ? ' · ' + escapeHtml(order.message) : ''}</li>`).join('');
    const actions = [];
    if (row.status === 'needs_check' || row.status === 'working') actions.push('<button type="button" data-roll-action="check">체결 다시 확인</button>');
    if (row.status === 'working') actions.push('<button type="button" data-roll-action="cancel">대기 잔량 취소</button>');
    if (row.status === 'imbalanced') {
      actions.push(`<label>원월물 가격<input type="number" step="any" inputmode="decimal" data-roll-open-price></label><button type="button" data-roll-action="fill">부족분 ${_pfRollNum(row.deficit_qty)}계약 IOC 주문</button>`);
    }
    return `<article class="pf-rollover-record is-${escapeHtml(row.status)}" data-rollover-id="${Number(row.rollover_id)}">`
      + `<p><strong>${escapeHtml(row.underlying_name)} ${escapeHtml(row.near_month)} → ${escapeHtml(row.far_month)}</strong> · ${row.mode === 'spread' ? '스프레드' : '개별 주문'} · <span class="pf-rollover-badge">${escapeHtml(row.status_label || row.status)}</span>`
      + ` <small>${escapeHtml(new Date(row.created_at).toLocaleString('ko-KR'))}${row.environment === 'mock' ? ' · 모의' : ''}</small></p>`
      + `<p>${escapeHtml(_pfRollResultText(row))}</p><ul>${orders}</ul>${actions.length ? `<div class="pf-rollover-actions">${actions.join('')}</div>` : ''}</article>`;
  }).join('');
}

async function pfRolloverRecordAction(button) {
  const record = button.closest('[data-rollover-id]');
  if (!record || PfRollover.busy) return;
  const id = record.dataset.rolloverId;
  const action = button.dataset.rollAction;
  let path = `${_pfRollBase()}/${encodeURIComponent(id)}/continue`, body = {};
  if (action === 'cancel') {
    if (!confirm('대기 중인 스프레드 주문의 남은 수량을 취소할까요?')) return;
    path = `${_pfRollBase()}/${encodeURIComponent(id)}/cancel`;
  } else if (action === 'fill') {
    const price = Number(record.querySelector('[data-roll-open-price]')?.value);
    if (!Number.isFinite(price) || price <= 0) { _pfRollStatus('원월물 가격을 입력해 주세요.'); return; }
    const live = PfRollover.plan?.environment === 'live';
    if (!confirm(`${live ? '실계좌에 ' : '모의계좌에 '}원월물 부족분을 ${_pfRollNum(price)}에 IOC로 주문할까요?`)) return;
    body = { open_price: price };
  }
  PfRollover.busy = true;
  button.disabled = true;
  _pfRollStatus(action === 'check' ? 'NH 체결내역을 확인하고 있습니다…' : '주문을 보내고 체결을 확인하고 있습니다…');
  try {
    const result = await apiFetchJson(path, { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body), timeoutMs: 120000, errorMessage: '롤오버 기록을 갱신하지 못했습니다.' });
    if (action !== 'check') _pfRollResetForm();
    await pfLoadRolloverPlan();
    _pfRollStatus(_pfRollResultText(result));
    if (action !== 'check') _pfRollAfterOrder();
  } catch (error) {
    _pfRollStatus(error.message);
  } finally {
    PfRollover.busy = false;
    button.disabled = false;
  }
}

_pfRollEl('Close').addEventListener('click', () => { PfRollover.generation += 1; _pfRollEl('Dialog').close(); });
_pfRollEl('Form').addEventListener('submit', pfReviewRollover);
_pfRollEl('Target').addEventListener('change', () => pfLoadRolloverQuotes());
_pfRollEl('Refresh').addEventListener('click', () => pfLoadRolloverQuotes());
_pfRollEl('Modes').addEventListener('change', pfRolloverModeChanged);
_pfRollEl('Fields').addEventListener('input', event => { if (event.target.name !== 'pfRolloverMode') _pfRollClearConfirm(); });
_pfRollEl('Submit').addEventListener('click', pfSubmitRollover);
_pfRollEl('Dialog').addEventListener('click', event => {
  const choose = event.target.closest('[data-roll-code]');
  if (choose) { pfSelectRolloverPosition(choose.dataset.rollCode); return; }
  const action = event.target.closest('[data-roll-action]');
  if (action) pfRolloverRecordAction(action);
});
