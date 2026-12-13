// Household asset register, national net-worth position, and retirement plan.
// Official reference values are supplied by /api/household-assets so their
// survey date/source stays explicit and can be updated server-side.

const PfHousehold = {
  loaded: false,
  loading: false,
  saving: false,
  dirty: false,
  items: [],
  retirement: null,
  categories: {},
  owners: {},
  distribution: null,
  retirementReference: null,
  portfolioValue: null,
  view: 'overview',
  live: null,
  today: '',
  days: [],
  span: 90,
  month: '',
  generation: 0,
  ledgerSeq: 0,
  monthSeq: 0,
  valueSeq: 0,
  refreshTimer: null,
  updatedAt: null,
  wealthView: null,
};

// 가계자산 차트 팔레트 — 하드코딩 대신 CSS 토큰(base.css --hh-*)을 렌더 시점에
// 읽어 다크 테마와 톤을 맞춘다(_sparkTrendColor 선례). 토큰이 없으면 종전 색 폴백.
const PF_HH_COLOR_FALLBACKS = {
  portfolio: '#4f46e5',
  real_estate: '#0f766e',
  cash: '#0891b2',
  pension: '#7c3aed',
  insurance: '#2563eb',
  business: '#d97706',
  vehicle: '#64748b',
  other: '#94a3b8',
  liability: '#e11d48',
};

function pfHhColor(category) {
  const key = String(category || 'other');
  const token = `--hh-${key.replace(/_/g, '-')}`;
  return cssToken(token, PF_HH_COLOR_FALLBACKS[key] || PF_HH_COLOR_FALLBACKS.other);
}

function _pfHouseholdMoney(value) {
  if (value == null) return '—';
  const amount = Number(value || 0);
  if (typeof fmtKrw === 'function') return `${fmtKrw(amount, 2)}원`;
  return `${Math.round(amount).toLocaleString('ko-KR')}원`;
}

function _pfHouseholdSummaryData() {
  let assets = Number(PfHousehold.portfolioValue || 0);
  let liabilities = 0;
  let retirementCapital = PfHousehold.retirement?.include_portfolio === false ? 0 : Number(PfHousehold.portfolioValue || 0);
  const byCategory = { portfolio: Number(PfHousehold.portfolioValue || 0) };
  for (const item of PfHousehold.items) {
    const amount = Math.max(0, Number(item.amount || 0));
    const meta = PfHousehold.categories[item.category] || {};
    byCategory[item.category] = (byCategory[item.category] || 0) + amount;
    if (meta.kind === 'liability') {
      liabilities += amount;
      if (item.retirement_eligible) retirementCapital -= amount;
    } else {
      assets += amount;
      if (item.retirement_eligible) retirementCapital += amount;
    }
  }
  const broadAssets = {
    financial: (byCategory.portfolio || 0) + (byCategory.cash || 0)
      + (byCategory.pension || 0) + (byCategory.insurance || 0),
    realEstate: byCategory.real_estate || 0,
    other: (byCategory.business || 0) + (byCategory.vehicle || 0) + (byCategory.other || 0),
  };
  return {
    assets,
    liabilities,
    netWorth: assets - liabilities,
    retirementCapital,
    byCategory,
    broadAssets,
    debtRatio: assets > 0 ? liabilities / assets * 100 : 0,
  };
}

function _pfHouseholdOfficialBracket(value, distribution = PfHousehold.distribution) {
  const points = distribution?.official_percentiles || [];
  if (!points.length) return '비교 자료 없음';
  if (value < points[0].amount) return '하위 10% 구간';
  for (let i = 1; i < points.length; i += 1) {
    if (value < points[i].amount) {
      const upperTop = 100 - points[i].percentile;
      const lowerTop = 100 - points[i - 1].percentile;
      return `상위 ${upperTop}~${lowerTop}% 구간`;
    }
  }
  return '상위 10% 이내';
}

function pfHouseholdEstimatePercentile(value, distribution = PfHousehold.distribution) {
  const amount = Number(value || 0);
  const points = distribution?.official_percentiles || [];
  if (!points.length || amount <= 0) return 0;
  const first = points[0];
  if (amount <= first.amount) return Math.max(0, first.percentile * amount / first.amount);
  const tail = distribution?.estimated_tail;
  if (tail && amount >= Number(tail.threshold_amount)) {
    const thresholdP = Number(tail.threshold_percentile) / 100;
    const shape = Number(tail.shape);
    const scale = Number(tail.scale);
    const excess = amount - Number(tail.threshold_amount);
    if (scale > 0 && shape !== 0) {
      const survival = Math.pow(1 + shape * excess / scale, -1 / shape);
      return Math.max(tail.threshold_percentile, Math.min(99.99, (1 - (1 - thresholdP) * survival) * 100));
    }
  }
  for (let i = 1; i < points.length; i += 1) {
    const left = points[i - 1];
    const right = points[i];
    if (amount <= right.amount) {
      const denominator = Math.log1p(right.amount) - Math.log1p(left.amount);
      const ratio = denominator > 0
        ? (Math.log1p(amount) - Math.log1p(left.amount)) / denominator
        : 0;
      return left.percentile + Math.max(0, Math.min(1, ratio)) * (right.percentile - left.percentile);
    }
  }
  return 90;
}

function _pfHouseholdQuantile(percentile, distribution = PfHousehold.distribution) {
  const p = Math.max(0, Math.min(99.99, Number(percentile || 0)));
  const points = distribution?.official_percentiles || [];
  if (!points.length || p <= 0) return 0;
  if (p <= points[0].percentile) return points[0].amount * p / points[0].percentile;
  const tail = distribution?.estimated_tail;
  if (tail && p >= Number(tail.threshold_percentile)) {
    const thresholdP = Number(tail.threshold_percentile) / 100;
    const targetP = p / 100;
    const survival = (1 - targetP) / (1 - thresholdP);
    const shape = Number(tail.shape);
    const scale = Number(tail.scale);
    const excess = scale / shape * (Math.pow(survival, -shape) - 1);
    return Number(tail.threshold_amount) + excess;
  }
  for (let i = 1; i < points.length; i += 1) {
    const left = points[i - 1];
    const right = points[i];
    if (p <= right.percentile) {
      const ratio = (p - left.percentile) / (right.percentile - left.percentile);
      const logValue = Math.log1p(left.amount) + ratio * (Math.log1p(right.amount) - Math.log1p(left.amount));
      return Math.expm1(logValue);
    }
  }
  return points[points.length - 1].amount;
}

function _pfHouseholdTopMilestones(distribution = PfHousehold.distribution) {
  return [1, 0.5, 0.1, 0.05, 0.01].map(topShare => ({
    topShare,
    percentile: 100 - topShare,
    amount: _pfHouseholdQuantile(100 - topShare, distribution),
  }));
}

function _pfHouseholdRankText(percentile) {
  if (percentile <= 0) return '하위 10% 구간';
  const top = Math.max(0.01, 100 - percentile);
  if (top <= 0.01) return '추정 상위 0.01% 이내';
  if (top < 1) return `추정 상위 ${top.toFixed(2).replace(/0$/, '')}%`;
  return `추정 상위 ${top.toFixed(top < 10 ? 1 : 0)}%`;
}

function _pfHouseholdRenderSummary(summary) {
  const root = document.getElementById('pfHouseholdSummary');
  if (!root) return;
  const value = PfHousehold.portfolioValue;
  const known = Number.isFinite(value);
  const cells = [
    ['가구 순자산', known ? summary.netWorth : null, '총자산 − 총부채'],
    ['총자산', known ? summary.assets : null, '투자계좌와 직접 등록한 자산'],
    ['투자계좌', value, '전체 계좌 합산'],
    ['총부채', summary.liabilities, known && summary.assets > 0 ? '총자산의 ' + summary.debtRatio.toFixed(1) + '%' : '직접 등록한 부채'],
  ];
  root.innerHTML = cells.map(([label, amount, note], i) =>
    `<article class="${i === 0 ? 'pf-hh-summary-primary' : ''}"><span>${label}</span>
      <strong title="${amount == null ? '' : amount.toLocaleString('ko-KR') + '원'}">${_pfHouseholdMoney(amount)}</strong>
      <small>${note}</small></article>`).join('');
  const register = document.getElementById('hhRegisterTotals');
  if (register) register.innerHTML = cells.filter((_, i) => i !== 2).map(([label, amount]) =>
    `<span>${label} <b>${_pfHouseholdMoney(amount)}</b></span>`).join('<i aria-hidden="true"> · </i>');
  const basis = document.getElementById('hhBasis');
  const live = PfHousehold.live;
  if (basis) {
    const time = live?.as_of ? new Date(live.as_of).toLocaleString('ko-KR', {
      timeZone: 'Asia/Seoul', month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', hour12: false,
    }) : '';
    const note = !live ? '평가 중' : live.error ? '조회 실패 · 새로고침해 주세요'
      : live.status === 'partial' ? '평가 보류 · 시세 누락 ' + (live.missing || []).join(', ')
        : time + ' 조회' + (live.status === 'stale' ? ' · 지연 시세 ' + (live.stale || []).join(', ') : '');
    basis.textContent = PfHousehold.view === 'monthly' ? '저장된 일별 기록 기준 · 원화'
      : '전체 계좌 · ' + note;
    basis.classList.toggle('hh-warning', !!live && live.status !== 'ok' && PfHousehold.view !== 'monthly');
  }
  const quality = document.getElementById('hhQuality');
  const stale = PfHousehold.items.filter(pfHhNeedsReview).length;
  if (quality) quality.innerHTML = stale
    ? `<button class="hh-text" onclick="pfHhShow('assets')">평가일 확인 ${stale}건 ›</button>`
    : '직접 등록 ' + PfHousehold.items.length + '건';
}

function pfHhNeedsReview(item) {
  return !item.valuation_date || Date.parse(PfHousehold.today) - Date.parse(item.valuation_date) >= 90 * 86400000;
}

function _pfHouseholdOverviewWealthMarkup(summary, percentile, distribution) {
  const width = 760, height = 274, left = 89, right = 718, top = 26, bottom = 220;
  const x = p => left + (right - left) * p / 100;
  const userValue = Math.max(0, summary.netWorth);
  const maxValue = Math.max(_pfHouseholdQuantile(99), userValue);
  const maxLog = Math.log10(maxValue / 1_000_000 + 1);
  const y = value => bottom - (bottom - top) * Math.log10(Math.max(0, value) / 1_000_000 + 1) / Math.max(1, maxLog);
  const curvePoints = [];
  for (let p = 0; p <= 99; p += 1) curvePoints.push([x(p), y(_pfHouseholdQuantile(p))]);
  const linePath = curvePoints.map((point, index) => `${index ? 'L' : 'M'}${point[0].toFixed(1)},${point[1].toFixed(1)}`).join(' ');
  const areaPath = `${linePath} L${x(99).toFixed(1)},${bottom} L${x(0).toFixed(1)},${bottom} Z`;
  const markerP = Math.min(99, Math.max(0, percentile));
  const markerX = x(markerP);
  const markerY = y(userValue);
  const gridValues = [0, distribution.median, distribution.official_percentiles[7].amount, distribution.official_percentiles[8].amount, maxValue];
  let previousY = Infinity;
  const grids = [...new Set(gridValues.map(v => Math.round(v)))].map(value => {
    const gy = y(value);
    if (previousY - gy < 26) return '';
    previousY = gy;
    return `<line x1="${left}" x2="${right}" y1="${gy}" y2="${gy}" class="pf-hh-chart-grid" />
      <text x="${left - 8}" y="${gy + 4}" text-anchor="end" class="pf-hh-chart-axis">${escapeHtml(value ? _pfHouseholdMoney(value).replace('원', '') : '0')}</text>`;
  }).join('');
  const officialDots = distribution.official_percentiles.map(point =>
    `<circle cx="${x(point.percentile)}" cy="${y(point.amount)}" r="3" class="pf-hh-official-dot"><title>P${point.percentile} 공식 경계 ${_pfHouseholdMoney(point.amount)}</title></circle>`
  ).join('');
  const xTicks = [0, 20, 40, 60, 80, 100].map(p =>
    `<text x="${x(p)}" y="${bottom + 24}" text-anchor="middle" class="pf-hh-chart-axis">P${p}</text>`
  ).join('');
  const chart = `<svg viewBox="0 0 ${width} ${height}" role="img" aria-label="전국 가구 순자산 백분위 곡선에서 우리 가구의 위치">
    <defs><linearGradient id="pfHhWealthFill" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="${pfHhColor('portfolio')}" stop-opacity=".34"/><stop offset="1" stop-color="${pfHhColor('portfolio')}" stop-opacity=".02"/></linearGradient></defs>
    ${grids}<path d="${areaPath}" fill="url(#pfHhWealthFill)"/><path d="${linePath}" class="pf-hh-wealth-line"/>
    ${officialDots}${xTicks}
    <line x1="${markerX}" x2="${markerX}" y1="${markerY}" y2="${bottom}" class="pf-hh-user-line"/>
    <circle cx="${markerX}" cy="${markerY}" r="6" class="pf-hh-user-dot"><title>내 순자산 ${_pfHouseholdMoney(userValue)}</title></circle>
    <g transform="translate(${Math.min(right - 132, Math.max(left + 4, markerX - 62))},${Math.max(top + 4, markerY - 42)})"><rect width="124" height="30" rx="15" class="pf-hh-user-label-bg"/><text x="62" y="20" text-anchor="middle" class="pf-hh-user-label">내 위치 P${percentile.toFixed(1)}</text></g>
  </svg>`;

  const lookup = p => distribution.official_percentiles.find(row => row.percentile === p)?.amount || 0;
  const thresholds = `
    <div><span>중위 가구 P50</span><strong>${_pfHouseholdMoney(lookup(50))}</strong></div>
    <div><span>상위 20% 진입 P80</span><strong>${_pfHouseholdMoney(lookup(80))}</strong></div>
    <div><span>상위 10% 진입 P90</span><strong>${_pfHouseholdMoney(lookup(90))}</strong></div>
    <div><span>조사 기준</span><strong>${escapeHtml(distribution.as_of)} 현재</strong></div>`;
  return { chart, thresholds };
}

function _pfHouseholdTopOneWealthMarkup(summary, percentile, distribution) {
  const milestones = _pfHouseholdTopMilestones(distribution);
  const width = 760, height = 274, left = 100, right = 690, top = 20, bottom = 218;
  const minValue = milestones[0].amount;
  const maxValue = milestones[milestones.length - 1].amount;
  const x = topShare => left + (right - left) * Math.log10(1 / Math.max(0.01, Math.min(1, topShare))) / 2;
  const y = value => {
    const clamped = Math.max(minValue, Math.min(maxValue, Number(value || 0)));
    const ratio = (Math.log(clamped) - Math.log(minValue)) / (Math.log(maxValue) - Math.log(minValue));
    return bottom - (bottom - top) * ratio;
  };
  const curvePoints = [];
  for (let step = 0; step <= 80; step += 1) {
    const topShare = Math.pow(10, -2 * step / 80);
    curvePoints.push([x(topShare), y(_pfHouseholdQuantile(100 - topShare, distribution))]);
  }
  const linePath = curvePoints.map((point, index) => `${index ? 'L' : 'M'}${point[0].toFixed(1)},${point[1].toFixed(1)}`).join(' ');
  const areaPath = `${linePath} L${right},${bottom} L${left},${bottom} Z`;
  const actualTopShare = Math.max(0.01, 100 - percentile);
  const markerTopShare = Math.max(0.01, Math.min(1, actualTopShare));
  const markerValue = Math.max(minValue, Math.min(maxValue, Number(summary.netWorth || 0)));
  const markerX = x(markerTopShare);
  const markerY = y(markerValue);
  const grids = milestones.map(item => `<line x1="${left}" x2="${right}" y1="${y(item.amount)}" y2="${y(item.amount)}" class="pf-hh-chart-grid" />
    <text x="${left - 9}" y="${y(item.amount) + 4}" text-anchor="end" class="pf-hh-chart-axis">${escapeHtml(_pfHouseholdMoney(item.amount).replace('원', ''))}</text>`).join('');
  const ticks = milestones.map(item => `<line x1="${x(item.topShare)}" x2="${x(item.topShare)}" y1="${top}" y2="${bottom}" class="pf-hh-top1-guide" />
    <circle cx="${x(item.topShare)}" cy="${y(item.amount)}" r="3" class="pf-hh-estimated-dot"><title>추정 상위 ${item.topShare}% 경계 ${_pfHouseholdMoney(item.amount)}</title></circle>
    <text x="${x(item.topShare)}" y="${bottom + 24}" text-anchor="middle" class="pf-hh-chart-axis"><tspan class="pf-hh-axis-prefix">상위 </tspan>${item.topShare}%</text>`).join('');
  const label = actualTopShare <= 0.01 ? '상위 0.01% 이내' : `상위 ${actualTopShare.toFixed(2).replace(/0$/, '')}%`;
  const next = milestones.find(item => item.topShare < actualTopShare - 1e-8);
  const insight = next
    ? `<strong>다음 기준: 추정 상위 ${next.topShare}%</strong><span>${_pfHouseholdMoney(Math.max(0, next.amount - summary.netWorth))} 더 필요 · 경계 ${_pfHouseholdMoney(next.amount)}</span>`
    : '<strong>확대 범위의 최상단입니다</strong><span>추정 상위 0.01%보다 더 세밀한 구간은 표시하지 않습니다.</span>';
  const chart = `<div class="pf-hh-top1-insight"><div><small>현재 위치</small><b>${escapeHtml(label)}</b></div><div>${insight}</div></div>
    <svg viewBox="0 0 ${width} ${height}" role="img" aria-label="추정 상위 1퍼센트부터 0.01퍼센트까지 확대 순자산 분포에서 우리 가구의 위치">
      <defs><linearGradient id="pfHhTopOneFill" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="${pfHhColor('pension')}" stop-opacity=".32"/><stop offset="1" stop-color="${pfHhColor('pension')}" stop-opacity=".02"/></linearGradient></defs>
      ${grids}${ticks}<path d="${areaPath}" fill="url(#pfHhTopOneFill)"/><path d="${linePath}" class="pf-hh-wealth-line pf-hh-top1-line"/>
      <line x1="${markerX}" x2="${markerX}" y1="${markerY}" y2="${bottom}" class="pf-hh-user-line"/>
      <circle cx="${markerX}" cy="${markerY}" r="7" class="pf-hh-user-dot"><title>내 순자산 ${_pfHouseholdMoney(summary.netWorth)}</title></circle>
      <g transform="translate(${Math.min(right - 138, Math.max(left + 4, markerX - 66))},${Math.max(top + 4, markerY - 42)})"><rect width="132" height="30" rx="15" class="pf-hh-user-label-bg"/><text x="66" y="20" text-anchor="middle" class="pf-hh-user-label">내 위치 ${escapeHtml(label)}</text></g>
    </svg>`;
  const thresholds = milestones.map(item => `<div><span>추정 상위 ${item.topShare}% 경계</span><strong>${_pfHouseholdMoney(item.amount)}</strong></div>`).join('');
  return { chart, thresholds };
}

function pfHouseholdSetWealthView(view) {
  if (!['overview', 'top1'].includes(view)) return;
  PfHousehold.wealthView = view;
  if (PfHousehold.loaded) _pfHouseholdRenderWealth(_pfHouseholdSummaryData());
}

function _pfHouseholdRenderWealth(summary) {
  const chart = document.getElementById('pfHouseholdWealthChart');
  const badge = document.getElementById('pfHouseholdRankBadge');
  const thresholds = document.getElementById('pfHouseholdThresholds');
  const toggle = document.getElementById('pfHouseholdWealthViewToggle');
  const distribution = PfHousehold.distribution;
  if (!chart || !badge || !thresholds || !distribution) return;
  if (PfHousehold.portfolioValue == null || summary.netWorth <= 0) {
    chart.textContent = PfHousehold.portfolioValue == null ? '평가가 끝나면 순위를 계산합니다.' : '순자산이 0원 이하인 경우 추정 순위는 제공하지 않습니다.';
    thresholds.replaceChildren();
    badge.textContent = '—';
    return;
  }
  const percentile = pfHouseholdEstimatePercentile(summary.netWorth, distribution);
  badge.textContent = _pfHouseholdRankText(percentile);
  badge.dataset.tone = percentile >= 90 ? 'top' : percentile >= 50 ? 'middle' : 'base';
  if (!PfHousehold.wealthView) PfHousehold.wealthView = percentile >= 99 ? 'top1' : 'overview';
  toggle?.querySelectorAll('button').forEach(button => {
    const active = button.dataset.view === PfHousehold.wealthView;
    button.classList.toggle('active', active);
    button.setAttribute('aria-pressed', String(active));
  });
  const markup = PfHousehold.wealthView === 'top1'
    ? _pfHouseholdTopOneWealthMarkup(summary, percentile, distribution)
    : _pfHouseholdOverviewWealthMarkup(summary, percentile, distribution);
  chart.dataset.view = PfHousehold.wealthView;
  thresholds.dataset.view = PfHousehold.wealthView;
  chart.innerHTML = markup.chart;
  thresholds.innerHTML = markup.thresholds;
}

function _pfHouseholdRenderMix(summary) {
  const root = document.getElementById('pfHouseholdMix');
  if (!root) return;
  const parts = Object.entries(summary.byCategory)
    .filter(([category, amount]) => category !== 'liability' && amount > 0)
    .map(([category, amount]) => ({
      category,
      amount,
      label: category === 'portfolio' ? '투자 포트폴리오' : (PfHousehold.categories[category]?.label || category),
      color: pfHhColor(category),
    }))
    .sort((a, b) => b.amount - a.amount);
  let offset = 0;
  const segments = parts.map(part => {
    const start = summary.assets > 0 ? offset / summary.assets * 100 : 0;
    offset += part.amount;
    const end = summary.assets > 0 ? offset / summary.assets * 100 : 0;
    return `${part.color} ${start.toFixed(2)}% ${end.toFixed(2)}%`;
  });
  const legend = parts.length ? parts.map(part => `
    <div class="pf-hh-mix-row"><span class="pf-hh-mix-dot" style="background:${part.color}"></span><span>${escapeHtml(part.label)}</span><strong>${_pfHouseholdMoney(part.amount)}</strong><em>${summary.assets > 0 ? (part.amount / summary.assets * 100).toFixed(1) : '0.0'}%</em></div>`).join('')
    : '<div class="pf-risk-empty">자산을 입력하면 구성이 표시됩니다.</div>';
  const official = PfHousehold.distribution?.asset_composition;
  const broadRows = [
    { key: 'financial', label: '금융자산', color: pfHhColor('portfolio'), national: Number(official?.financial_assets?.share_pct || 0) },
    { key: 'realEstate', label: '부동산', color: pfHhColor('real_estate'), national: Number(official?.real_estate?.share_pct || 0) },
    { key: 'other', label: '기타 실물자산', color: pfHhColor('business'), national: Number(official?.other_physical_assets?.share_pct || 0) },
  ];
  const broadComparison = official ? broadRows.map(row => {
    const mine = summary.assets > 0 ? Number(summary.broadAssets?.[row.key] || 0) / summary.assets * 100 : 0;
    const delta = mine - row.national;
    return `<div class="pf-hh-broad-row">
      <div><span><i style="background:${row.color}"></i>${escapeHtml(row.label)}</span><strong>내 비중 ${mine.toFixed(1)}%</strong><em>전국 ${row.national.toFixed(1)}% · ${delta >= 0 ? '+' : ''}${delta.toFixed(1)}%p</em></div>
      <div class="pf-hh-broad-track"><i style="width:${Math.min(100, mine)}%;background:${row.color}"></i><b style="left:${Math.min(100, row.national)}%" title="전국 평균 ${row.national.toFixed(1)}%"></b></div>
    </div>`;
  }).join('') : '<div class="pf-risk-empty">전국 자산구성 자료가 없습니다.</div>';
  const sourceUrl = PfHousehold.distribution?.source_url || '#';
  const national = document.getElementById('hhNationalMix');
  if (national) national.innerHTML = `<div class="pf-hh-broad-compare"><div class="pf-hh-broad-title"><strong>내 자산군 vs 전국 평균</strong><span>총자산 기준 · ${escapeHtml(official?.as_of || '')}</span></div>${broadComparison}
      <p><i></i>막대는 내 비중, 세로선은 전국 평균 · <a href="${escapeHtml(sourceUrl)}" target="_blank" rel="noopener">2025 가계금융복지조사</a></p></div>`;
  if (national && (PfHousehold.portfolioValue == null || PfHousehold.portfolioValue < 0 || summary.assets <= 0)) {
    national.textContent = root.textContent = '자산 평가액을 확인한 후 구성을 표시합니다.';
    return;
  }
  root.innerHTML = `<div class="pf-hh-mix-body"><div class="pf-hh-donut-wrap">
      <div class="pf-hh-donut" style="background:${segments.length ? `conic-gradient(${segments.join(',')})` : 'var(--border)'}"><div><strong>${_pfHouseholdMoney(summary.assets)}</strong><span>총자산</span></div></div>
      <div class="pf-hh-debt-meter"><span><b>부채비율</b><strong>${summary.debtRatio.toFixed(1)}%</strong></span><div><i style="width:${Math.min(100, summary.debtRatio)}%"></i></div></div>
    </div><div class="pf-hh-mix-list">${legend}</div></div>`;
}

function _pfHouseholdCategoryOptions(selected) {
  return Object.entries(PfHousehold.categories).map(([key, meta]) =>
    `<option value="${escapeHtml(key)}"${key === selected ? ' selected' : ''}>${escapeHtml(meta.label)}</option>`
  ).join('');
}

function _pfHouseholdOwnerOptions(selected) {
  return Object.entries(PfHousehold.owners).map(([key, label]) =>
    `<option value="${escapeHtml(key)}"${key === selected ? ' selected' : ''}>${escapeHtml(label)}</option>`
  ).join('');
}

function pfHhCompactItem(item) {
  const label = PfHousehold.categories[item.category]?.label || '';
  const sign = item.category === 'liability' ? '−' : '';
  return `<span>${escapeHtml(item.name || '새 항목')}<small>${escapeHtml(label)} · ${escapeHtml(item.valuation_date || '평가일 미상')}${pfHhNeedsReview(item) ? ' · 확인 필요' : ''}</small></span>
    <b>${sign}${_pfHouseholdMoney(item.amount)}</b>`;
}

function pfHhToggleRow(button, index) {
  const item = PfHousehold.items[index];
  item._expanded = !item._expanded;
  button.setAttribute('aria-expanded', String(item._expanded));
  button.innerHTML = pfHhCompactItem(item);
}

function _pfHouseholdRenderAssets() {
  const root = document.getElementById('pfHouseholdAssets');
  if (!root) return;
  const portfolioRow = `<div class="pf-hh-asset-row pf-hh-asset-fixed">
    <span class="pf-hh-asset-type"><i style="background:${pfHhColor('portfolio')}"></i>투자 포트폴리오</span>
    <span>전체 계좌 자동 합산</span><span>가구 공동</span><strong id="hhPortfolioAmount">${_pfHouseholdMoney(PfHousehold.portfolioValue)}</strong><span>조회 시점</span>
    <label class="pf-hh-retire-check"><input type="checkbox" ${PfHousehold.retirement?.include_portfolio !== false ? 'checked' : ''} onchange="pfHhPortfolioEligible(this.checked)"> 노후재원</label><span></span>
  </div>`;
  const rows = PfHousehold.items.map((item, index) => {
    const color = pfHhColor(item.category);
    return `<div class="pf-hh-asset-row" data-index="${index}">
      <button type="button" class="hh-compact" aria-expanded="${!!item._expanded}" onclick="pfHhToggleRow(this,${index})">${pfHhCompactItem(item)}</button>
      <label><span class="pf-hh-mobile-label">분류</span><select aria-label="자산 분류" onchange="pfHouseholdUpdateItem(${index},'category',this.value)">${_pfHouseholdCategoryOptions(item.category)}</select></label>
      <label><span class="pf-hh-mobile-label">이름</span><input aria-label="자산 이름" maxlength="60" value="${escapeHtml(item.name || '')}" oninput="pfHouseholdUpdateItem(${index},'name',this.value)"></label>
      <label><span class="pf-hh-mobile-label">소유</span><select aria-label="소유 구분" onchange="pfHouseholdUpdateItem(${index},'owner',this.value)">${_pfHouseholdOwnerOptions(item.owner)}</select></label>
      <label class="pf-hh-amount-field"><span class="pf-hh-mobile-label">금액</span><i style="background:${color}"></i><input aria-label="자산 금액" inputmode="numeric" value="${Number(item.amount || 0).toLocaleString('ko-KR')}" oninput="pfHouseholdUpdateItem(${index},'amount',this.value)" onblur="pfHouseholdNormalizeAmount(this,${index})"><span>원</span></label>
      <label class="hh-date"><span class="pf-hh-mobile-label">평가일</span><input type="date" aria-label="평가일" class="${pfHhNeedsReview(item) ? 'hh-old' : ''}" max="${PfHousehold.today}" value="${escapeHtml(item.valuation_date || '')}" onchange="pfHouseholdUpdateItem(${index},'valuation_date',this.value)"></label>
      <label class="pf-hh-retire-check"><input type="checkbox" ${item.retirement_eligible ? 'checked' : ''} onchange="pfHouseholdUpdateItem(${index},'retirement_eligible',this.checked)"> 노후재원</label>
      <button class="pf-hh-remove-btn" type="button" aria-label="${escapeHtml(item.name || '자산')} 삭제" onclick="pfHouseholdRemoveAsset(${index})">삭제</button>
    </div>`;
  }).join('');
  root.innerHTML = `<div class="pf-hh-asset-head"><span>분류</span><span>자산 이름</span><span>소유</span><span>현재 금액</span><span>평가일</span><span>노후재원</span><span></span></div>${portfolioRow}${rows || '<div class="pf-hh-assets-empty">아직 추가 자산이 없습니다. 부동산이나 여유자금부터 등록해 보세요.</div>'}`;
}

function _pfHouseholdDefaultItem() {
  return {
    asset_id: `draft-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
    category: 'cash',
    name: '',
    _expanded: true,
    valuation_date: PfHousehold.today,
    owner: 'household',
    amount: 0,
    retirement_eligible: true,
  };
}

function pfHhPortfolioEligible(value) {
  PfHousehold.retirement.include_portfolio = value;
  _pfHouseholdSetDirty();
  _pfHouseholdRenderInsights();
}

function _pfHouseholdSetDirty() {
  const button = document.getElementById('pfHouseholdSaveBtn');
  if (button) button.disabled = false;
  PfHousehold.dirty = true;
  const status = document.getElementById('pfHouseholdSaveStatus');
  if (status) status.textContent = '저장 전 미리보기';
}

function _pfHouseholdFocusName(input) {
  if (!input) return;
  if (window.matchMedia?.('(max-width: 760px)').matches) {
    input.closest('.pf-hh-asset-row')?.scrollIntoView({block:'start'});
  }
  input.focus();
}

function pfHouseholdAddAsset() {
  PfHousehold.items.push(_pfHouseholdDefaultItem());
  _pfHouseholdSetDirty();
  _pfHouseholdRenderAssets();
  _pfHouseholdRenderInsights();
  const rows = document.querySelectorAll('#pfHouseholdAssets .pf-hh-asset-row:not(.pf-hh-asset-fixed)');
  _pfHouseholdFocusName(rows[rows.length - 1]?.querySelector('input[aria-label="자산 이름"]'));
}

function pfHouseholdRemoveAsset(index) {
  if (!PfHousehold.items[index]) return;
  if (PfHousehold.items[index].name && !confirm('목록에서 삭제할까요? 전체 저장 후 반영됩니다.')) return;
  PfHousehold.items.splice(index, 1);
  _pfHouseholdSetDirty();
  _pfHouseholdRenderAssets();
  _pfHouseholdRenderInsights();
}

function _pfHouseholdParseAmount(value) {
  const parsed = Number(String(value ?? '').replace(/[^0-9.-]/g, ''));
  return Number.isFinite(parsed) ? Math.max(0, Math.round(parsed)) : 0;
}

function pfHouseholdUpdateItem(index, field, value) {
  const item = PfHousehold.items[index];
  if (!item) return;
  if (field === 'amount') {
    item.amount = _pfHouseholdParseAmount(value);
    if (!item._dateChosen) item.valuation_date = PfHousehold.today;
  } else if (field === 'valuation_date') {
    item.valuation_date = value;
    item._dateChosen = true;
  }
  else if (field === 'retirement_eligible') item.retirement_eligible = Boolean(value);
  else item[field] = value;
  const button = document.querySelector(`#pfHouseholdAssets [data-index="${index}"] .hh-compact`);
  if (button) button.innerHTML = pfHhCompactItem(item);
  const dateInput = document.querySelector(`#pfHouseholdAssets [data-index="${index}"] input[type=date]`);
  if (dateInput) {
    dateInput.value = item.valuation_date || '';
    dateInput.classList.toggle('hh-old', pfHhNeedsReview(item));
  }
  if (field === 'category') {
    item.retirement_eligible = Boolean(PfHousehold.categories[value]?.retirement_default);
    _pfHouseholdRenderAssets();
  }
  _pfHouseholdSetDirty();
  _pfHouseholdRenderInsights();
}

function pfHouseholdNormalizeAmount(input, index) {
  const amount = _pfHouseholdParseAmount(input.value);
  if (PfHousehold.items[index]) PfHousehold.items[index].amount = amount;
  input.value = amount.toLocaleString('ko-KR');
}

const PF_HH_RETIREMENT_MONEY_IDS = new Set([
  'pfHrMonthlySpending', 'pfHrPublicPension', 'pfHrOtherIncome', 'pfHrContribution',
]);

function _pfHouseholdFormatInteger(value) {
  const digits = String(value ?? '').replace(/\D/g, '').replace(/^0+(?=\d)/, '');
  return digits ? digits.replace(/\B(?=(\d{3})+(?!\d))/g, ',') : '';
}

function pfHouseholdMoneyInputChanged(input) {
  if (!input) return;
  const raw = String(input.value || '');
  const selection = input.selectionStart;
  const digitsBeforeCursor = selection === null ? null : raw.slice(0, selection).replace(/\D/g, '').length;
  input.value = _pfHouseholdFormatInteger(raw);
  if (digitsBeforeCursor !== null && typeof input.setSelectionRange === 'function') {
    let cursor = 0;
    let seen = 0;
    while (cursor < input.value.length && seen < digitsBeforeCursor) {
      if (/\d/.test(input.value[cursor])) seen += 1;
      cursor += 1;
    }
    input.setSelectionRange(cursor, cursor);
  }
  pfHouseholdRetirementChanged();
}

function _pfHouseholdFillRetirementForm() {
  const p = PfHousehold.retirement || {};
  const values = {
    pfHrHouseholdType: p.household_type || 'couple',
    pfHrCurrentAge: p.current_age ?? '',
    pfHrRetirementAge: p.retirement_age ?? 65,
    pfHrPlanToAge: p.plan_to_age ?? 90,
    pfHrMonthlySpending: p.monthly_spending ?? 0,
    pfHrPublicPension: p.monthly_public_pension ?? 0,
    pfHrOtherIncome: p.monthly_other_income ?? 0,
    pfHrContribution: p.monthly_contribution ?? 0,
    pfHrReturn: p.annual_return_pct ?? 4,
    pfHrInflation: p.inflation_pct ?? 2,
  };
  Object.entries(values).forEach(([id, value]) => {
    const input = document.getElementById(id);
    if (input) input.value = PF_HH_RETIREMENT_MONEY_IDS.has(id)
      ? _pfHouseholdFormatInteger(value)
      : value;
  });
}

function _pfHouseholdFormNumber(id, fallback = 0, nullable = false) {
  const raw = document.getElementById(id)?.value;
  if ((raw === '' || raw === undefined) && nullable) return null;
  const number = Number(String(raw).replace(/,/g, ''));
  return Number.isFinite(number) ? number : fallback;
}

function pfHouseholdRetirementChanged({ markDirty = true } = {}) {
  if (!PfHousehold.retirement) PfHousehold.retirement = {};
  PfHousehold.retirement = {
    include_portfolio: PfHousehold.retirement.include_portfolio !== false,
    household_type: document.getElementById('pfHrHouseholdType')?.value || 'couple',
    current_age: _pfHouseholdFormNumber('pfHrCurrentAge', 0, true),
    retirement_age: _pfHouseholdFormNumber('pfHrRetirementAge', 65),
    plan_to_age: _pfHouseholdFormNumber('pfHrPlanToAge', 90),
    monthly_spending: _pfHouseholdFormNumber('pfHrMonthlySpending', 0),
    monthly_public_pension: _pfHouseholdFormNumber('pfHrPublicPension', 0),
    monthly_other_income: _pfHouseholdFormNumber('pfHrOtherIncome', 0),
    monthly_contribution: _pfHouseholdFormNumber('pfHrContribution', 0),
    annual_return_pct: _pfHouseholdFormNumber('pfHrReturn', 4),
    inflation_pct: _pfHouseholdFormNumber('pfHrInflation', 2),
  };
  if (markDirty) _pfHouseholdSetDirty();
  _pfHouseholdRenderRetirement(_pfHouseholdSummaryData());
}

function pfHouseholdApplyRetirementReference() {
  const type = document.getElementById('pfHrHouseholdType')?.value || 'couple';
  const amount = PfHousehold.retirementReference?.adequate_monthly_spending?.[type];
  const input = document.getElementById('pfHrMonthlySpending');
  if (!amount || !input) return;
  input.value = _pfHouseholdFormatInteger(amount);
  pfHouseholdRetirementChanged();
  if (typeof showToast === 'function') showToast(`조사 기준 적정 노후생활비 ${_pfHouseholdMoney(amount)}을 적용했습니다.`, 'success');
}

function pfHouseholdCalculateRetirement(summary, profile = PfHousehold.retirement) {
  if (!profile || profile.current_age === null || profile.current_age === undefined || profile.current_age === '') return null;
  const currentAge = Number(profile.current_age);
  const retirementAge = Math.max(currentAge, Number(profile.retirement_age || 65));
  const planToAge = Math.max(retirementAge + 1, Number(profile.plan_to_age || 90));
  const yearsToRetirement = Math.max(0, retirementAge - currentAge);
  const retirementYears = Math.max(1, planToAge - retirementAge);
  const nominalReturn = Number(profile.annual_return_pct || 0) / 100;
  const inflation = Number(profile.inflation_pct || 0) / 100;
  const realReturn = Math.max(-0.95, (1 + nominalReturn) / (1 + inflation) - 1);
  const growth = Math.pow(1 + realReturn, yearsToRetirement);
  const accumulationFactor = yearsToRetirement <= 0 ? 0
    : Math.abs(realReturn) < 1e-9 ? yearsToRetirement
      : (growth - 1) / realReturn;
  const currentCapital = Number(summary.retirementCapital || 0);
  const projectedCapital = currentCapital * growth
    + Math.max(0, Number(profile.monthly_contribution || 0)) * 12 * accumulationFactor;
  const monthlyIncome = Math.max(0, Number(profile.monthly_public_pension || 0))
    + Math.max(0, Number(profile.monthly_other_income || 0));
  const monthlyGap = Math.max(0, Number(profile.monthly_spending || 0) - monthlyIncome);
  const annuityFactor = Math.abs(realReturn) < 1e-9
    ? retirementYears
    : (1 - Math.pow(1 + realReturn, -retirementYears)) / realReturn;
  const requiredCapital = monthlyGap * 12 * annuityFactor;
  const fundingGap = Math.max(0, requiredCapital - projectedCapital);
  const coveragePct = requiredCapital <= 0 ? 999 : Math.max(0, projectedCapital / requiredCapital * 100);
  const additionalMonthly = fundingGap <= 0 ? 0
    : yearsToRetirement > 0 && accumulationFactor > 0 ? fundingGap / accumulationFactor / 12
      : fundingGap / 12;
  return {
    currentAge, retirementAge, planToAge, yearsToRetirement, retirementYears,
    realReturn, currentCapital, projectedCapital, monthlyIncome, monthlyGap,
    requiredCapital, fundingGap, coveragePct, additionalMonthly,
  };
}

function _pfHouseholdRetirementTone(coverage) {
  if (coverage >= 120) return { tone: 'strong', label: '충분' };
  if (coverage >= 100) return { tone: 'ready', label: '목표 도달' };
  if (coverage >= 80) return { tone: 'watch', label: '보완 필요' };
  return { tone: 'danger', label: '준비 부족' };
}

function _pfHouseholdRenderRetirement(summary) {
  const root = document.getElementById('pfHouseholdRetirementResult');
  if (!root) return;
  if (PfHousehold.portfolioValue == null && PfHousehold.retirement?.include_portfolio !== false) {
    root.textContent = '투자계좌 평가액을 확인한 뒤 준비율을 계산합니다.';
    return;
  }
  const result = pfHouseholdCalculateRetirement(summary);
  if (!result) {
    root.innerHTML = `<div class="pf-hh-retirement-empty"><span>01</span><h4>현재 나이를 입력해 주세요</h4><p>노후재원으로 표시한 자산과 은퇴까지의 저축 기간을 반영해 준비율을 계산합니다.</p><div><strong>현재 노후재원</strong><b>${_pfHouseholdMoney(summary.retirementCapital)}</b></div></div>`;
    return;
  }
  const status = _pfHouseholdRetirementTone(result.coveragePct);
  const coverageDisplay = result.coveragePct >= 999 ? '충분' : `${result.coveragePct.toFixed(0)}%`;
  const progress = Math.min(100, result.coveragePct);
  const advice = result.fundingGap <= 0
    ? `현재 가정대로라면 목표자금보다 ${_pfHouseholdMoney(Math.max(0, result.projectedCapital - result.requiredCapital))} 여유가 있습니다.`
    : result.yearsToRetirement > 0
      ? `부족분을 메우려면 은퇴 전까지 월 ${_pfHouseholdMoney(result.additionalMonthly)}의 추가 준비가 필요합니다.`
      : `현재 기준 목표자금보다 ${_pfHouseholdMoney(result.fundingGap)} 부족합니다.`;
  root.innerHTML = `<div class="pf-hh-readiness pf-hh-readiness-${status.tone}">
      <div class="pf-hh-readiness-score"><span>${escapeHtml(status.label)}</span><strong>${coverageDisplay}</strong><small>노후자금 준비율</small></div>
      <div class="pf-hh-readiness-main">
        <div class="pf-hh-progress"><i style="width:${progress}%"></i></div>
        <p>${escapeHtml(advice)}</p>
        <div class="pf-hh-retire-stats">
          <div><span>은퇴 시점 예상자금</span><strong>${_pfHouseholdMoney(result.projectedCapital)}</strong></div>
          <div><span>필요 노후자금</span><strong>${_pfHouseholdMoney(result.requiredCapital)}</strong></div>
          <div><span>월 생활비 부족분</span><strong>${_pfHouseholdMoney(result.monthlyGap)}</strong></div>
          <div><span>실질 기대수익률</span><strong>${(result.realReturn * 100).toFixed(1)}%</strong></div>
        </div>
        <div class="pf-hh-retire-timeline"><span>현재 ${result.currentAge}세</span><i></i><span>은퇴 ${result.retirementAge}세</span><i></i><span>계획 ${result.planToAge}세</span></div>
      </div>
    </div>`;
}

function _pfHouseholdRenderInsights() {
  if (!PfHousehold.loaded) return;
  const summary = _pfHouseholdSummaryData();
  _pfHouseholdRenderSummary(summary);
  _pfHouseholdRenderWealth(summary);
  _pfHouseholdRenderMix(summary);
  _pfHouseholdRenderRetirement(summary);
}

function _pfHouseholdApplyPayload(data) {
  PfHousehold.items = Array.isArray(data.items) ? data.items.map(item => ({ ...item })) : [];
  PfHousehold.retirement = { ...(data.retirement || {}) };
  PfHousehold.categories = data.categories || {};
  PfHousehold.owners = data.owners || {};
  PfHousehold.distribution = data.distribution || null;
  PfHousehold.retirementReference = data.retirement_reference || null;
  PfHousehold.updatedAt = data.updated_at || null;
  PfHousehold.today = data.today || PfHousehold.today;
  PfHousehold.loaded = true;
  PfHousehold.dirty = false;

  const wealthLink = document.getElementById('pfHouseholdWealthSource');
  if (wealthLink && PfHousehold.distribution?.source_url) wealthLink.href = PfHousehold.distribution.source_url;
  const retirementLink = document.getElementById('pfHouseholdRetirementSource');
  if (retirementLink && PfHousehold.retirementReference?.source_url) retirementLink.href = PfHousehold.retirementReference.source_url;
  _pfHouseholdFillRetirementForm();
  _pfHouseholdRenderAssets();
  _pfHouseholdRenderInsights();
}

async function pfLoadHouseholdAssets({ force = false } = {}) {
  const h = PfHousehold;
  if (h.loading || h.saving) return;
  const state = document.getElementById('pfHouseholdLoadState');
  const content = document.getElementById('pfHouseholdContent');
  const generation = ++h.generation;
  h.loading = true;
  clearTimeout(h.refreshTimer);
  const reload = !h.loaded || (force && !h.dirty);
  if (reload) {
    state.style.display = 'block';
    state.dataset.state = 'loading';
    state.textContent = '자산 정보를 불러오는 중입니다.';
    content.style.display = 'none';
  }
  try {
    if (reload) {
      const data = await apiFetchJson('/api/household-assets');
      if (generation !== h.generation) return;
      h.live = null;
      h.portfolioValue = null;
      _pfHouseholdApplyPayload(data);
      hhNode('pfHouseholdSaveBtn').disabled = true;
      state.style.display = 'none';
      content.style.display = 'block';
      document.getElementById('pfHouseholdSaveStatus').textContent = '';
    }
    pfHhLoadLedger();
    await pfHhLoadValue();
  } catch (error) {
    if (generation !== h.generation) return;
    h.loaded = false;
    state.dataset.state = 'error';
    state.style.display = 'block';
    state.textContent = error?.status === 401 ? '로그인 후 자산관리를 사용할 수 있습니다.' : '자산 정보를 불러오지 못했습니다. 새로고침으로 다시 시도하세요.';
  } finally {
    if (generation === h.generation) h.loading = false;
  }
}

async function pfHhLoadValue() {
  const h = PfHousehold;
  const seq = ++h.valueSeq;
  try {
    const live = await apiFetchJson('/api/household-assets/portfolio');
    if (seq !== h.valueSeq) return;
    h.live = live;
    h.portfolioValue = live.value;
  } catch {
    if (seq !== h.valueSeq) return;
    h.live = { error: true };
    h.portfolioValue = null;
  }
  const total = document.getElementById('hhPortfolioAmount');
  if (total) total.textContent = _pfHouseholdMoney(h.portfolioValue);
  _pfHouseholdRenderInsights();
  pfHhScheduleRefresh();
}

// Only refresh the independent valuation while this screen is visible. Never replace a draft.
function pfHhScheduleRefresh() {
  const h = PfHousehold;
  clearTimeout(h.refreshTimer);
  if (!h.loaded || !document.getElementById('pfHouseholdTab')?.getClientRects().length) return;
  h.refreshTimer = setTimeout(() => {
    if (document.hidden || h.saving || h.loading) return pfHhScheduleRefresh();
    if (!document.getElementById('pfHouseholdTab')?.getClientRects().length) return;
    if (h.view === 'monthly') return pfHhScheduleRefresh();
    pfHhLoadValue();
  }, 60000);
}

function pfHhRefresh() {
  if (PfHousehold.saving || PfHousehold.loading) return;
  if (PfHousehold.dirty && !window.confirm('저장하지 않은 변경을 취소하고 다시 불러올까요?')) return;
  PfHousehold.dirty = false;
  pfLoadHouseholdAssets({ force: true });
}

function pfHhReset() {
  const h = PfHousehold;
  clearTimeout(h.refreshTimer);
  h.generation++;
  h.valueSeq++;
  h.ledgerSeq++;
  h.monthSeq++;
  Object.assign(h, { items: [], live: null, portfolioValue: null, retirement: null, updatedAt: null,
    loaded: false, loading: false, dirty: false, saving: false, days: [], month: '', wealthView: null });
  document.getElementById('pfHouseholdContent').style.display = 'none';
  document.getElementById('pfHouseholdRetirementForm').reset();
  for (const id of ['pfHouseholdAssets', 'pfHouseholdSummary', 'hhBrief', 'hhHistory', 'hhMonthly',
    'hhRegisterTotals', 'hhBasis', 'hhQuality', 'pfHouseholdMix', 'hhNationalMix', 'pfHouseholdSaveStatus',
    'pfHouseholdWealthChart', 'pfHouseholdRetirementResult', 'pfHouseholdRankBadge', 'pfHouseholdThresholds']) {
    document.getElementById(id)?.replaceChildren();
  }
  document.getElementById('pfHouseholdContent').inert = false;
  document.getElementById('pfHouseholdSaveBtn').disabled = true;
  document.getElementById('pfHouseholdSaveBtn').textContent = '전체 저장';
  pfHhShow('overview');
}

async function pfSaveHouseholdAssets() {
  if (PfHousehold.saving || !PfHousehold.loaded) return;
  pfHouseholdRetirementChanged({ markDirty: false });
  const invalid = PfHousehold.items.find(item => !String(item.name || '').trim());
  if (invalid) {
    invalid._expanded = true;
    pfHhShow('assets');
    _pfHouseholdRenderAssets();
    _pfHouseholdFocusName(document.querySelectorAll('#pfHouseholdAssets input[aria-label="자산 이름"]')[PfHousehold.items.indexOf(invalid)]);
    if (typeof showToast === 'function') showToast('모든 자산의 이름을 입력해 주세요.', 'warning');
    return;
  }
  const button = document.getElementById('pfHouseholdSaveBtn');
  const status = document.getElementById('pfHouseholdSaveStatus');
  const generation = PfHousehold.generation;
  const content = document.getElementById('pfHouseholdContent');
  content.inert = true;
  PfHousehold.saving = true;
  if (button) { button.disabled = true; button.textContent = '저장 중…'; }
  if (status) status.textContent = '저장 중';
  try {
    const data = await apiFetchJson('/api/household-assets', {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ items: PfHousehold.items, retirement: PfHousehold.retirement, updated_at: PfHousehold.updatedAt }),
      errorMessage: '가계 자산 저장에 실패했습니다.',
    });
    if (generation !== PfHousehold.generation) return;
    _pfHouseholdApplyPayload(data);
    pfHhLoadLedger();
    if (status) status.textContent = '방금 저장됨';
    if (typeof showToast === 'function') showToast('가계 자산과 노후계획을 저장했습니다.', 'success');
  } catch (error) {
    if (generation !== PfHousehold.generation) return;
    if (status) status.textContent = '저장 실패';
    if (typeof reportApiError === 'function') reportApiError(error, '가계 자산 저장');
  } finally {
    if (generation === PfHousehold.generation) {
      content.inert = false;
      PfHousehold.saving = false;
      if (button) { button.disabled = !PfHousehold.dirty; button.textContent = '전체 저장'; }
    }
  }
}

window.addEventListener('beforeunload', event => {
  if (!PfHousehold.dirty) return;
  event.preventDefault();
  event.returnValue = '';
});

// 다크 전환 시 가계자산 차트를 --hh-* 토큰 색으로 다시 그린다 — toggleTheme
// (search.js)은 echarts resize 만 하므로, DOM/SVG 기반인 이 화면은 data-theme
// 변화를 직접 관찰해 재렌더한다. 자산 입력 목록(_pfHouseholdRenderAssets)은
// 입력 중 포커스를 잃지 않도록 다시 그리지 않는다(색 점은 다음 렌더에 갱신).
if (typeof MutationObserver === 'function') {
  new MutationObserver(() => {
    if (PfHousehold.loaded) _pfHouseholdRenderInsights();
  }).observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] });
}
