// 전체 계좌 합산(또는 증권사 연동 계좌)에서 '매매 기록'·'자금 입출금'·'분배금 출금'을 누르면 여는 조회 창.
// 지연 로드 그룹 'overview'. 직접 기록할 때만 수동 계좌를 골라 기존 입력 창으로 넘어간다.
const _pfOverview = { kind: 'trades', generation: 0 };
const _pfOverviewEl = id => document.getElementById(`pfOverview${id}`);
const _PF_OVERVIEW_KINDS = {
  trades: { title: '최근 매매 기록', path: 'trades', record: '매매 기록하기', render: _pfOverviewTrades,
    open: async () => { await loadFeatureScripts('trades'); pfOpenTrade(); } },
  cash: { title: '계좌별 예수금 현황', path: 'cash', record: '입출금 등록하기', render: _pfOverviewCash,
    open: async () => pfOpenCashflow() },
  dividends: { title: '최근 배당금 수령', path: 'dividends', record: '분배금 출금하기', render: _pfOverviewDividends,
    open: async () => { await loadFeatureScripts('distributions'); await pfOpenDistribution(); } },
};
const _PF_OVERVIEW_SIDES = { buy: '매수', sell: '매도', exchange: '환전' };

function _pfOverviewNumber(value, currency = 'KRW') {
  if (value == null || !Number.isFinite(Number(value))) return '-';
  return Number(value).toLocaleString('ko-KR', { maximumFractionDigits: ['KRW', 'JPY', 'VND'].includes(currency) ? 0 : 2 });
}

function _pfOverviewMoney(value, currency) {
  return `${_pfOverviewNumber(value, currency)}${currency === 'KRW' ? '원' : ` ${escapeHtml(currency)}`}`;
}

function _pfOverviewDay(ymd) {
  const date = new Date(`${ymd}T00:00:00Z`);
  if (Number.isNaN(date.getTime())) return escapeHtml(ymd);
  const label = `${date.getUTCMonth() + 1}월 ${date.getUTCDate()}일 (${'일월화수목금토'[date.getUTCDay()]})`;
  return ymd.slice(0, 4) === kstTodayYmd().slice(0, 4) ? label : `${date.getUTCFullYear()}년 ${label}`;
}

function _pfOverviewName(row) {
  return escapeHtml(row.stock_name || row.stock_code || '종목 미상');
}

function _pfOverviewByDay(items, renderRow) {
  const days = new Map();
  for (const item of items) days.set(item.date, [...(days.get(item.date) || []), item]);
  return [...days].map(([day, rows]) => `<section class="pf-ov-day"><h3>${_pfOverviewDay(day)}</h3><ul>${rows.map(renderRow).join('')}</ul></section>`).join('');
}

function _pfOverviewTrades(data) {
  const rows = _pfOverviewByDay(data.items, row => {
    const meta = [escapeHtml(row.account_name)];
    if (row.source === 'manual') meta.push('직접 기록');
    if (row.fills > 1) meta.push(`주문 ${row.fills}건 합계`);
    if (row.date_basis === 'settlement') meta.push('결제일 기준');
    const detail = row.side === 'exchange'
      ? `→ ${_pfOverviewMoney(row.received_amount, row.to_currency)}`
      : `${Number(row.quantity).toLocaleString('ko-KR', { maximumFractionDigits: 8 })}${/^(CRYPTO_|KRX_GOLD)/.test(row.stock_code) ? '' : '주'} × ${_pfOverviewNumber(row.price, row.currency)}`;
    return `<li><span class="pf-ov-side ${escapeHtml(row.side)}">${_PF_OVERVIEW_SIDES[row.side] || ''}</span>
      <span class="pf-ov-main"><strong>${_pfOverviewName(row)}</strong><small>${meta.filter(Boolean).join(' · ')}</small></span>
      <span class="pf-ov-num"><strong>${_pfOverviewMoney(row.amount, row.currency)}</strong><small>${detail}</small></span></li>`;
  });
  const excluded = data.accounts.filter(row => !row.supported).map(row => escapeHtml(row.name));
  const notes = [];
  if (data.accounts.some(row => row.supported)) notes.push('NH 주식 계좌는 최근 30일 체결을 자동으로 가져오며, 다른 앱에서 낸 주문도 포함합니다. 금액은 수수료·세금 제외입니다. 해외 체결은 결제 후 표시됩니다.');
  if (excluded.length) notes.push(`체결 내역을 가져오지 않는 연동 계좌: ${excluded.join(', ')}`);
  return (rows || '<p class="pf-ov-empty">최근 매매 기록이 없습니다.</p>') + notes.map(note => `<p class="pf-trade-help">${note}</p>`).join('');
}

function _pfOverviewCash(data) {
  const active = data.accounts.filter(row => row.balances.length || row.sync_error || row.futures);
  const empty = data.accounts.filter(row => !active.includes(row));
  const labels = { today: '오늘 예수금', d1: 'D+1', d2: 'D+2', withdrawable: '출금 가능', equity: '계좌 평가액' };
  const lines = balances => balances.map(row => `<div><dt>${row.currency === 'KRW' ? '원화' : escapeHtml(row.currency)}</dt>
    <dd>${_pfOverviewMoney(row.amount, row.currency)}${row.currency === 'KRW' ? '' : `<small>${row.amount_krw == null ? '환율 확인 불가' : `${_pfOverviewNumber(row.amount_krw)}원`}</small>`}</dd></div>`).join('');
  const total = `<section class="pf-ov-total"><h3>합계 <strong>${_pfOverviewNumber(data.total_krw)}원</strong></h3><dl>${lines(data.totals)}</dl></section>`;
  const cards = active.map(row => {
    const detail = Object.entries(labels).filter(([key]) => row.detail?.[key] != null).map(([key, label]) => `${label} ${_pfOverviewNumber(row.detail[key])}원`);
    return `<section class="pf-ov-account"><h3>${escapeHtml(row.name)} <strong>${_pfOverviewNumber(row.total_krw)}원</strong></h3>
      <dl>${lines(row.balances)}</dl>${detail.length ? `<p class="pf-trade-help">${detail.join(' · ')}</p>` : ''}
      ${row.sync_error ? `<p class="pf-account-error">잔고 갱신 보류 · ${escapeHtml(row.sync_error)}</p>` : ''}</section>`;
  }).join('');
  const notes = ['NH 주식 계좌의 원화는 매매 결제를 반영한 D+2 예수금입니다.'];
  if (active.some(row => row.futures)) notes.push('선물 계좌는 예탁금입니다. 보유종목 표의 원화 현금은 계약 평가액을 반영한 환산값이라 이 금액과 다릅니다.');
  if (data.missing_rates.length) notes.push(`${data.missing_rates.map(escapeHtml).join(', ')} 환율을 확인하지 못해 원화 합계에서 제외했습니다.`);
  if (empty.length) notes.push(`현금 잔액이 없는 계좌: ${empty.map(row => escapeHtml(row.name)).join(', ')}`);
  return (data.totals.length ? total : '') + (cards || '<p class="pf-ov-empty">예수금이 있는 계좌가 없습니다.</p>')
    + notes.map(note => `<p class="pf-trade-help">${note}</p>`).join('');
}

function _pfOverviewDividends(data) {
  const sum = (label, row) => `<div><span>${label}</span><strong>${_pfOverviewNumber(row.net_krw)}원</strong><small>${row.count}건${row.unconverted ? ` · 원화 미확인 ${row.unconverted}건 제외` : ''}</small></div>`;
  const rows = _pfOverviewByDay(data.items, row => {
    const meta = [escapeHtml(row.account_name)];
    if (row.source === 'manual') meta.push('직접 기록');
    if (row.adjustment) meta.push('배당 세금 정산');
    if (row.verification === 'needs_review') meta.push('확인 필요');
    if (row.gross_amount != null) meta.push(`세전 ${_pfOverviewMoney(row.gross_amount, row.currency)}`);
    const native = row.currency === 'KRW' ? '' : _pfOverviewMoney(row.net_amount, row.currency);
    return `<li><span class="pf-ov-main"><strong>${_pfOverviewName(row)}</strong><small>${meta.filter(Boolean).join(' · ')}</small></span>
      <span class="pf-ov-num"><strong>${row.net_krw == null ? native || '금액 확인 필요' : `${_pfOverviewNumber(row.net_krw)}원`}</strong>${row.net_krw == null ? '' : `<small>${native}</small>`}</span></li>`;
  });
  return `<div class="pf-ov-sums">${sum(`${Number(data.as_of.slice(5, 7))}월 세후`, data.month)}${sum(`${data.as_of.slice(0, 4)}년 세후`, data.year)}</div>`
    + (rows || '<p class="pf-ov-empty">최근 배당금 수령 내역이 없습니다.</p>')
    + (data.has_more ? `<p class="pf-trade-help">최근 ${data.items.length}건만 표시합니다. 합계는 전체 기준입니다.</p>` : '')
    + '<p class="pf-trade-help">NH 배당 입금은 자동으로 가져옵니다. 다른 계좌의 배당은 직접 기록한 내역만 표시합니다.</p>';
}

function _pfOverviewRecordForm() {
  const spec = _PF_OVERVIEW_KINDS[_pfOverview.kind];
  const manual = PfAccounts.rows.filter(row => !row.broker);
  _pfOverviewEl('Record').hidden = !manual.length;
  _pfOverviewEl('RecordButton').textContent = spec.record;
  _pfOverviewEl('Account').innerHTML = manual.map(row => `<option value="${escapeHtml(row.account_id)}">${escapeHtml(row.name)}</option>`).join('');
}

async function pfOpenOverview(kind) {
  const spec = _PF_OVERVIEW_KINDS[kind];
  const generation = ++_pfOverview.generation;
  _pfOverview.kind = kind;
  const account = PfAccounts.rows.find(row => row.account_id === PfStore.accountId);
  const query = account ? `?account_id=${encodeURIComponent(account.account_id)}` : '';
  const content = _pfOverviewEl('Content'), status = _pfOverviewEl('Status');
  const isCurrent = () => generation === _pfOverview.generation;
  _pfOverviewEl('Title').textContent = account ? `${account.name} · ${spec.title}` : spec.title;
  content.innerHTML = '';
  status.textContent = '불러오는 중입니다…';
  _pfOverviewRecordForm();
  const dialog = _pfOverviewEl('Dialog');
  if (!dialog.open) dialog.showModal();
  dialog.scrollTop = 0;
  try {
    const data = await apiFetchJson(`/api/portfolio/overview/${spec.path}${query}`, { errorMessage: '내역을 불러오지 못했습니다.' });
    if (!isCurrent()) return;
    content.innerHTML = spec.render(data);
    status.textContent = '';
    if (kind !== 'trades' || !data.accounts.some(row => row.supported)) return;
    // 저장된 이력을 먼저 보여 준 뒤 오늘 체결을 조회한다.
    status.textContent = 'NH에서 최신 체결을 확인하고 있습니다…';
    const fresh = await apiFetchJson(`/api/portfolio/overview/trades/refresh${query}`, { method: 'POST', timeoutMs: 120000, errorMessage: '최신 체결을 확인하지 못했습니다.' });
    if (!isCurrent()) return;
    content.innerHTML = spec.render(fresh);
    status.textContent = fresh.errors.length
      ? `일부 계좌의 최신 체결을 확인하지 못했습니다. ${[...new Set(fresh.errors.map(row => row.message))].join(' ')}` : '';
  } catch (error) { if (isCurrent()) status.textContent = error.message; }
}

async function _pfOverviewRecord(event) {
  event.preventDefault();
  const spec = _PF_OVERVIEW_KINDS[_pfOverview.kind];
  const id = _pfOverviewEl('Account').value;
  const button = _pfOverviewEl('RecordButton');
  if (!id || button.disabled) return;
  button.disabled = true;
  try {
    // 기존 입력 창은 화면에서 선택한 계좌에 저장한다.
    if (PfStore.accountId !== id) await pfSelectAccount(id);
    if (PfStore.accountId !== id) { _pfOverviewEl('Status').textContent = '잔고를 갱신하는 중입니다. 잠시 후 다시 눌러 주세요.'; return; }
    _pfOverviewEl('Dialog').close();
    await spec.open();
  } catch (error) { reportApiError(error, spec.record); }
  finally { button.disabled = false; }
}

_pfOverviewEl('RecordForm').addEventListener('submit', _pfOverviewRecord);
_pfOverviewEl('Close').addEventListener('click', () => _pfOverviewEl('Dialog').close());
// 닫은 뒤 도착한 응답은 버린다. 로그아웃으로 닫혀도 이전 사용자의 내역이 남지 않는다.
_pfOverviewEl('Dialog').addEventListener('close', event => {
  // close 이벤트는 늦게 온다. 그 사이 다시 연 창은 건드리지 않는다.
  if (event.target.open) return;
  _pfOverview.generation++;
  _pfOverviewEl('Content').innerHTML = '';
  _pfOverviewEl('Status').textContent = '';
});
