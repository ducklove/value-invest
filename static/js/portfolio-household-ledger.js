// All charts and reports here use the household KST settlement series, never the selected account.
const hhNode = id => document.getElementById(id);
const hhExact = value => value == null ? '—' : Math.round(value).toLocaleString('ko-KR') + '원';
const hhSigned = value => value == null ? '—' : (value > 0 ? '+' : '') + hhExact(value);
const hhTone = value => value > 0 ? 'hh-up' : value < 0 ? 'hh-down' : '';
const hhDay = day => day.slice(5).replace('-', '.');
const hhCategory = key => key === 'portfolio' ? '투자계좌' : PfHousehold.categories[key]?.label || key;

function pfHhShow(view) {
  const changed = PfHousehold.view !== view;
  PfHousehold.view = view;
  document.querySelectorAll('[data-hh-tab]').forEach(el => el.setAttribute('aria-pressed', String(el.dataset.hhTab === view)));
  document.querySelectorAll('[data-hh-view]').forEach(el => { el.hidden = el.dataset.hhView !== view; });
  if (!PfHousehold.loaded) return;
  // 개요 하단의 ‘결산 보기’와 ‘자산 편집’으로 이동해도 새 화면의 첫 줄을 보여 준다.
  if (changed && window.matchMedia?.('(max-width: 760px)').matches && window.scrollY) {
    const tabs = hhNode('pfHouseholdContent').querySelector('.hh-tabs');
    if (tabs?.getClientRects().length) tabs.scrollIntoView({block:'start'});
  }
  _pfHouseholdRenderSummary(_pfHouseholdSummaryData());
  if (view === 'monthly') pfHhMonth(PfHousehold.month || PfHousehold.today.slice(0, 7));
  if (view === 'overview' && PfHousehold.days.length) pfHhRange(PfHousehold.span);
}

function pfHhHelp(section = 'Balance') {
  const dialog = hhNode('hhManual');
  const title = hhNode('hhHelp' + section);
  dialog.showModal();
  dialog.querySelectorAll('h4').forEach(el => el.classList.toggle('active', el === title));
  title.scrollIntoView({ block: 'nearest' });
}

async function pfHhLoadLedger() {
  const h = PfHousehold;
  const seq = ++h.ledgerSeq;
  if (h.view === 'monthly') pfHhMonth(h.month);
  hhNode('hhHistory').textContent = '일별 기록을 불러오는 중입니다.';
  try {
    const data = await apiFetchJson('/api/household-assets/history');
    if (seq !== h.ledgerSeq) return;
    h.days = data.days;
    h.today = data.today;
    pfHhRange(h.span);
    const valid = h.days.filter(r => r.net_worth != null);
    const current = h.today.slice(0, 7);
    const active = valid.filter(r => r.date.slice(0, 7) === current);
    const latest = active.at(-1);
    const monthEnd = new Date(Date.parse(current + '-01') - 86400000).toISOString().slice(0, 10);
    const prior = valid.find(r => r.date === monthEnd) || active[0];
    const change = prior && latest && prior.date < latest.date ? latest.net_worth - prior.net_worth : null;
    hhNode('hhBrief').innerHTML = `<div><h3>이번 달 순자산 변동</h3>
      <p>${change === null ? '비교할 날짜의 정산액이 쌓이면 변동을 알려드립니다.'
        : hhDay(prior.date) + ' → ' + hhDay(latest.date) + ' 정산 기준' + (prior.status === 'stale' || latest.status === 'stale' ? ' · 지연 포함' : '')}</p></div>
      <strong class="${hhTone(change)}">${hhSigned(change)}</strong>
      <button class="hh-text" onclick="PfHousehold.month='';pfHhShow('monthly')">결산 보기 ›</button>`;
  } catch {
    if (seq !== h.ledgerSeq) return;
    h.days = [];
    hhNode('hhHistory').innerHTML = '<button class="hh-text" onclick="pfHhLoadLedger()">기록 조회 실패 · 다시 시도</button>';
    hhNode('hhBrief').replaceChildren();
  }
}

function pfHhRange(span) {
  const h = PfHousehold;
  h.span = span;
  document.querySelectorAll('[data-span]').forEach(el => {
    el.classList.toggle('active', Number(el.dataset.span) === span);
    el.setAttribute('aria-pressed', String(Number(el.dataset.span) === span));
  });
  const rows = h.days.filter(r => Date.parse(h.today) - Date.parse(r.date) < span * 86400000);
  const valid = rows.filter(r => Number.isFinite(r.net_worth));
  const root = hhNode('hhHistory');
  if (valid.length < 2) {
    root.innerHTML = `<div class="hh-empty"><strong>${valid.length ? hhDay(valid[0].date) + ' 정산 · ' + hhExact(valid[0].net_worth)
      : rows.length ? '투자 정산액을 확인 중입니다' : '첫 기록을 기다리고 있습니다'}</strong>
      <p>매일 21시에 기록합니다. 두 날짜의 정산액이 있으면 추이가 표시됩니다.</p>
      <button class="hh-text" onclick="pfHhShow('assets')">자산과 부채 확인 ›</button></div>`;
    return;
  }
  const first = valid[0], last = valid.at(-1);
  const delta = last.net_worth - first.net_worth;
  const values = valid.map(r => r.net_worth);
  const low = Math.min(...values), high = Math.max(...values);
  const width = Math.max(230, root.clientWidth - 32);
  const x = r => 6 + (width - 12) * (Date.parse(r.date) - Date.parse(first.date)) / (Date.parse(last.date) - Date.parse(first.date));
  const y = r => high === low ? 72 : 128 - 110 * (r.net_worth - low) / (high - low);
  const paths = [];
  let previous;
  for (const r of valid) {
    if (!previous || Date.parse(r.date) - Date.parse(previous.date) > 86400000) paths.push([]);
    paths.at(-1).push(r);
    previous = r;
  }
  const lines = paths.map(part => {
    const path = part.map((r, i) => (i ? 'L' : 'M') + x(r).toFixed(1) + ',' + y(r).toFixed(1)).join(' ');
    return `<path fill="url(#hhFade)" d="${path} V146 H${x(part[0])} Z"/>
      <path d="${path} l0,0" stroke="currentColor" stroke-width="2.5" stroke-linejoin="round" stroke-linecap="round" fill="none"/>`;
  }).join('');
  const warnings = rows.filter(r => r.status !== 'ok').length;
  root.innerHTML = `<div class="hh-trend-caption"><strong class="${hhTone(delta)}">${hhSigned(delta)}</strong>
    <span>${hhDay(first.date)} – ${hhDay(last.date)} · ${valid.length}일 기록${warnings ? ' · 확인 필요 ' + warnings + '일' : ''}</span></div>
    <svg viewBox="0 0 ${width} 146" aria-hidden="true">
      <defs><linearGradient id="hhFade" x2="0" y2="1"><stop stop-color="currentColor" stop-opacity=".19"/><stop offset="1" stop-color="currentColor" stop-opacity=".01"/></linearGradient></defs>
      <path stroke="var(--border)" stroke-dasharray="3 4" d="M0 18H${width} M0 73H${width} M0 128H${width}"/>
      ${lines}<line id="hhHair" y1="0" y2="146" stroke="currentColor" stroke-dasharray="3 3"/>
      <circle id="hhPoint" r="5" fill="currentColor" stroke="var(--surface)" stroke-width="2"/>
    </svg>
    <div class="hh-dates"><span>${hhDay(first.date)}</span><span>${hhDay(last.date)}</span></div>
    <input type="range" min="0" max="${valid.length - 1}" value="${valid.length - 1}" aria-label="일별 순자산 탐색">
    <output id="hhCursor"></output>`;
  const slider = root.querySelector('input');
  const select = i => {
    const r = valid[i];
    slider.value = i;
    hhNode('hhPoint').setAttribute('cx', x(r));
    hhNode('hhPoint').setAttribute('cy', y(r));
    for (const attr of ['x1', 'x2']) hhNode('hhHair').setAttribute(attr, x(r));
    const label = r.date + ' · ' + hhExact(r.net_worth) + (r.status === 'stale' ? ' · 지연' : '');
    slider.setAttribute('aria-valuetext', label);
    hhNode('hhCursor').textContent = label;
  };
  slider.oninput = () => select(Number(slider.value));
  const svg = root.querySelector('svg');
  svg.onpointerdown = svg.onpointermove = event => {
    const box = svg.getBoundingClientRect();
    const target = (event.clientX - box.left) * width / box.width;
    select(valid.reduce((a, r, i) => Math.abs(x(r) - target) < Math.abs(x(valid[a]) - target) ? i : a, 0));
  };
  select(valid.length - 1);
}

function pfHhMoveMonth(by) {
  const [year, month] = PfHousehold.month.split('-').map(Number);
  pfHhMonth(new Date(Date.UTC(year, month - 1 + by, 1)).toISOString().slice(0, 7));
}

async function pfHhMonth(month) {
  const h = PfHousehold;
  const input = hhNode('hhMonth');
  input.max = h.today.slice(0, 7);
  if (!/^[1-9]\d{3}-(0[1-9]|1[012])$/.test(month) || month > input.max) {
    input.value = h.month;
    return;
  }
  input.value = h.month = month;
  hhNode('hhNext').disabled = month === input.max;
  const seq = ++h.monthSeq;
  const root = hhNode('hhMonthly');
  root.innerHTML = '<p>월간 기록을 불러오는 중입니다.</p>';
  try {
    const data = await apiFetchJson('/api/household-assets/monthly?month=' + month);
    if (seq === h.monthSeq) root.innerHTML = pfHhReportHtml(data);
  } catch {
    if (seq === h.monthSeq) root.innerHTML = `<button class="hh-text" onclick="pfHhMonth(PfHousehold.month)">월간 기록 조회 실패 · 다시 시도</button>`;
  }
}

function pfHhReportHtml({ report, days }) {
  const r = report;
  const daily = days.slice().reverse().map(day => `<details>
    <summary>${day.date} <b>${hhExact(day.net_worth)}</b>${day.status === 'ok' ? '' : ' · ' + (day.status === 'partial' ? '정산 누락' : '지연')}</summary>
    <div class="hh-pair"><span>투자계좌 · ${day.portfolio_date || '정산일 없음'}</span><b>${hhExact(day.portfolio)}</b></div>
    ${day.items.map(item => `<div class="hh-pair"><span>${escapeHtml(item.name)} · ${item.valuation_date || '평가일 미상'}</span><b>${hhExact(item.category === 'liability' ? -item.amount : item.amount)}</b></div>`).join('')}
  </details>`).join('');
  const notes = (r.notes || []).map(note => `<p>${escapeHtml(note)}</p>`).join('');
  const explanation = notes ? `<div class="hh-notes">${notes}</div>` : '';
  const tail = (daily ? `<article class="pf-hh-card hh-daily"><h3>일별 기록 · ${days.length}일</h3>${daily}</article>` : '');
  if (!r.available) return `<div class="pf-hh-card hh-empty"><strong>비교할 정산 기록이 부족합니다</strong>
    <p>지난달 말과 이번 달 기록이 필요합니다. 첫 달은 두 번째 기록부터 비교할 수 있습니다.</p>${explanation}</div>` + tail;
  const components = r.components.filter(c => c.amount !== 0);
  const scale = Math.max(...components.map(c => Math.abs(c.amount)), 1);
  const bars = components.map(c => `<div class="hh-factor">
    <div class="hh-pair"><span>${escapeHtml(c.label)}</span><b class="${hhTone(c.amount)}">${hhSigned(c.amount)}</b></div>
    <div><i class="${hhTone(c.amount)}" style="width:${Math.abs(c.amount) / scale * 100}%"></i></div></div>`).join('');
  const categories = r.categories.map(row => `<div class="hh-category">
    <span>${escapeHtml(row.key === 'unclassified' ? '미분류 차이' : hhCategory(row.key))}</span><strong class="${hhTone(row.change)}">${hhSigned(row.change)}</strong>
    <small>${hhExact(row.starting_value)} → ${hhExact(row.ending_value)}</small></div>`).join('');
  return `<div class="pf-hh-card hh-headline">
    <div><h3>순자산 증감${r.partial ? ' · 부분 결산' : ''}</h3><p>${r.start_date} → ${r.end_date}</p></div>
    <div><strong class="${hhTone(r.change)}">${hhSigned(r.change)}</strong><p>${hhExact(r.starting_value)} → ${hhExact(r.ending_value)}</p></div>
    </div><div class="hh-grid hh-breakdown">
      <article class="pf-hh-card"><h3>증감 원인</h3>${bars || '<p>변동 없음</p>'}${explanation}</article>
      <article class="pf-hh-card"><h3>자산별 변화</h3>${categories}<p>부채는 순자산에 미친 방향으로 표시합니다.</p></article>
    </div>${tail}`;
}
