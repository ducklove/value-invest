// Portfolio data loading, sorting/filtering state, and in-place quote row updates.
// Split from static/js/portfolio.js to keep portfolio features maintainable.
let _pfNavHistoryPromise = null;
let _pfTodayStatePromise = null;
const _PF_PORTFOLIO_SNAPSHOT_KEY = 'valueInvestPortfolioSnapshot:v2';
const _PF_PORTFOLIO_SNAPSHOT_QUOTE_TTL_MS = 2 * 60 * 1000;

function pfIsFuturesHolding(item) {
  const code = String(item?.stock_code || '');
  return code.startsWith('KRFUT_') || ['FUTURES_BASE_KRW', 'FUTURES_PNL_KRW'].includes(code);
}

function _pfSetLoadStatus(message = '', state = 'error') {
  const status = document.getElementById('pfLoadStatus');
  if (!status) return;
  status.textContent = message;
  status.dataset.state = state;
  status.style.display = message ? 'block' : 'none';
}

function _pfShowPortfolioLoadFailure(message) {
  _pfSetLoadStatus(message, 'error');
  if (!PfStore.items.length) {
    const empty = document.getElementById('pfEmpty');
    const table = document.getElementById('pfTable');
    if (empty) {
      empty.textContent = message;
      empty.style.display = 'block';
    }
    if (table) table.style.display = 'none';
  }
}

async function pfLoadNavHistory({ force = false } = {}) {
  if (!force && Array.isArray(PfStore.navHistory) && PfStore.navHistory.length) return PfStore.navHistory;
  if (_pfNavHistoryPromise) return _pfNavHistoryPromise;
  _pfNavHistoryPromise = (async () => {
    let rows;
    try {
      rows = await apiFetchJson('/api/portfolio/nav-history', {
        errorMessage: 'NAV history request failed',
      });
    } catch (err) {
      if (err?.status === 401) {
        const authErr = new Error('로그인 후 심층 분석 데이터를 확인할 수 있습니다.');
        authErr.status = err.status;
        throw authErr;
      }
      throw err;
    }
    PfStore.navHistory = Array.isArray(rows) ? rows : [];
    return PfStore.navHistory;
  })().finally(() => {
    _pfNavHistoryPromise = null;
  });
  return _pfNavHistoryPromise;
}

async function pfRefreshTodayState({ force = false, render = true } = {}) {
  if (_pfTodayStatePromise && !force) return _pfTodayStatePromise;
  _pfTodayStatePromise = (async () => {
    const [snapshotResult, intradayResult] = await Promise.allSettled([
      apiFetchJson('/api/portfolio/prev-day-snapshot', { cache: 'no-store', fallback: null }),
      apiFetchJson('/api/portfolio/intraday', { cache: 'no-store', fallback: null }),
    ]);
    let updated = false;
    if (snapshotResult.status === 'fulfilled' && snapshotResult.value) {
      PfStore.snapshots.prevDay = snapshotResult.value;
      updated = true;
    }
    if (intradayResult.status === 'fulfilled' && intradayResult.value) {
      PfStore.snapshots.intraday = intradayResult.value;
      updated = true;
    }
    if (updated && render) renderPortfolio();
    return { updated };
  })().catch(e => {
    reportApiError(e, '오늘 수익 데이터', { silent: true });
    return { updated: false };
  }).finally(() => {
    _pfTodayStatePromise = null;
  });
  return _pfTodayStatePromise;
}

async function loadPortfolio({ force = false } = {}) {
  if (PfStore.loading) return;
  const loadOrderRevision = PfStore.manualOrder.revision;
  const preservePendingManualOrder = !!PfStore.manualOrder.pendingCodes;
  const accountGeneration = typeof PfAccounts === 'undefined' ? 0 : (PfAccounts.generation || 0);
  PfStore.loading = true;
  const accountSelect = document.getElementById('pfAccountSelect');
  if (accountSelect) accountSelect.disabled = true;
  try {
    if (typeof pfLoadAccounts === 'function') await pfLoadAccounts(force);
    _restorePortfolioSnapshotForFastPaint();
    let freshItems;
    try {
      freshItems = await apiFetchJson('/api/portfolio' + (PfStore.accountId ? '?account_id=' + encodeURIComponent(PfStore.accountId) : ''), {
        errorMessage: '포트폴리오 요청 실패',
      });
    } catch (err) {
      if (err?.status === 401) {
        _pfSetLoadStatus('');
        document.getElementById('pfEmpty').textContent = '로그인이 필요합니다.';
        document.getElementById('pfEmpty').style.display = 'block';
        document.getElementById('pfTable').style.display = 'none';
        return;
      }
      const message = err?.status
        ? '포트폴리오를 불러오지 못했습니다. 잠시 후 다시 시도해 주세요.'
        : '포트폴리오를 불러오지 못했습니다. 네트워크 상태를 확인해 주세요.';
      _pfShowPortfolioLoadFailure(message);
      reportApiError(err, '포트폴리오', { silent: true });
      return;
    }
    if (typeof PfAccounts !== 'undefined' && accountGeneration !== (PfAccounts.generation || 0)) return;
    _pfSetLoadStatus('');
    // Load groups (fast), restore cached benchmark names from localStorage
    try {
      PfStore.groups = await apiFetchJson('/api/portfolio/groups', { fallback: PfStore.groups || [] });
    } catch (e) { console.warn(e); }
    // Restore benchmark names from localStorage cache for instant display
    try {
      const cached = JSON.parse(safeStorageGet('pfBenchmarkNames', '{}'));
      for (const [k, v] of Object.entries(cached)) {
        PfStore.benchmarkQuotes[k] = { ...(PfStore.benchmarkQuotes[k] || {}), name: v };
      }
    } catch (e) { console.warn(e); }
    // Refresh the 20:00 settlement baseline before the fresh portfolio render.
    // Cashflows mutate CASH_KRW immediately, so Today must combine the fresh
    // holdings and the fresh cashflow-adjusted baseline in the same paint.
    const todayStatePromise = pfRefreshTodayState({ force: true, render: false }).catch(() => ({ updated: false }));
    apiFetchJson('/api/portfolio/month-end-value', { fallback: null }).then(snap => {
      if (!snap) return;
      PfStore.snapshots.monthEnd = snap && snap.total_value ? snap : null;
      PfStore.snapshots.monthEndStockValues = snap.stock_values || {};
      renderPortfolio();
    }).catch(e => reportApiError(e, '월말 평가액', { silent: true }));
    apiFetchJson('/api/portfolio/year-start-value', { fallback: null }).then(snap => {
      if (!snap) return;
      PfStore.snapshots.yearStart = snap && snap.total_value ? snap : null;
      PfStore.snapshots.yearStartStockValues = (snap && snap.stock_values) || {};
      renderPortfolio();
    }).catch(e => reportApiError(e, '연초 평가액', { silent: true }));
    pfLoadNavHistory({ force: true }).then(() => {
      renderPortfolio();
    }).catch(e => reportApiError(e, 'NAV 히스토리', { silent: true }));
    apiFetchJson('/api/portfolio/benchmark-quotes', { fallback: null }).then(fresh => {
      if (!fresh) return;
      for (const [k, v] of Object.entries(fresh)) pfMergeBenchmarkQuote(k, v);
      // Save names to localStorage
      const names = {};
      for (const [k, v] of Object.entries(PfStore.benchmarkQuotes)) { if (v.name) names[k] = v.name; }
      safeStorageSet('pfBenchmarkNames', JSON.stringify(names));
      renderPortfolio();
    }).catch(e => reportApiError(e, '벤치마크 시세', { silent: true }));
    // Preserve existing quotes from previous load
    const prevQuotes = {};
    PfStore.items.forEach(i => { if (quoteIsUsable(i.quote)) prevQuotes[i.stock_code] = i.quote; });
    let nextPortfolioItems = freshItems.map(item => {
      const prevQuote = prevQuotes[item.stock_code];
      if (quoteIsUsable(prevQuote) && quoteIsUsable(item.quote)) {
        item.quote = mergeQuoteSnapshot(prevQuote, item.quote);
      } else if (!quoteIsUsable(item.quote)) {
        item.quote = prevQuote || item.quote;
      }
      return item;
    });
    if (PfStore.manualOrder.pendingCodes && (preservePendingManualOrder || PfStore.manualOrder.revision > loadOrderRevision)) {
      nextPortfolioItems = pfApplyManualOrder(nextPortfolioItems, PfStore.manualOrder.pendingCodes);
    }
    if (typeof PfAccounts !== 'undefined' && accountGeneration !== (PfAccounts.generation || 0)) return;
    PfStore.items = nextPortfolioItems;
    await todayStatePromise;
    if (typeof PfAccounts !== 'undefined' && accountGeneration !== (PfAccounts.generation || 0)) { PfStore.items = []; return; }
    _savePortfolioSnapshot(PfStore.items);
    renderPortfolio();
    if (
      typeof pfLoadActionBoard === 'function'
      && typeof pfActionBoardIsEnabled === 'function'
      && pfActionBoardIsEnabled()
    ) {
      void pfLoadActionBoard({ force: true });
    }
    _updateQuoteSubscriptions();
  } catch (e) {
    _pfShowPortfolioLoadFailure('포트폴리오를 불러오지 못했습니다. 네트워크 상태를 확인해 주세요.');
    reportApiError(e, '포트폴리오', { silent: true });
  } finally {
    PfStore.loading = false;
    if (accountSelect) accountSelect.disabled = false;
  }
}

function _restorePortfolioSnapshotForFastPaint() {
  if (PfStore.accountId) return;
  if (PfStore.items.length) return;
  try {
    const snapshot = JSON.parse(safeStorageGet(_PF_PORTFOLIO_SNAPSHOT_KEY, 'null'));
    if (!snapshot || !Array.isArray(snapshot.items) || !snapshot.items.length) return;
    if (typeof currentUser !== 'undefined' && (!currentUser || snapshot.userId !== currentUser.google_sub)) return;
    const savedAt = Number(snapshot.savedAt || 0);
    const quotesExpired = !savedAt || (Date.now() - savedAt) > _PF_PORTFOLIO_SNAPSHOT_QUOTE_TTL_MS;
    PfStore.items = snapshot.items.map(item => {
      if (!quotesExpired || !item.quote) return item;
      return { ...item, quote: { ...item.quote, _stale: true } };
    });
    renderPortfolio();
    _updateQuoteSubscriptions();
  } catch (e) { console.warn(e); }
}

function _savePortfolioSnapshot(items) {
  if (PfStore.accountId) return;
  safeStorageSet(_PF_PORTFOLIO_SNAPSHOT_KEY, JSON.stringify({
    savedAt: Date.now(),
    userId: typeof currentUser !== 'undefined' ? currentUser?.google_sub : null,
    items: Array.isArray(items) ? items.slice(0, 300) : [],
  }));
}

function pfApplyManualOrder(items, orderedCodes) {
  if (!Array.isArray(items) || !items.length || !Array.isArray(orderedCodes) || !orderedCodes.length) return items;
  const rank = new Map();
  orderedCodes.forEach((code, index) => {
    const normalized = String(code || '').trim();
    if (normalized && !rank.has(normalized)) rank.set(normalized, index);
  });
  if (!rank.size) return items;
  return items.map((item, index) => ({ item, index })).sort((a, b) => {
    const ar = rank.has(a.item.stock_code) ? rank.get(a.item.stock_code) : Number.POSITIVE_INFINITY;
    const br = rank.has(b.item.stock_code) ? rank.get(b.item.stock_code) : Number.POSITIVE_INFINITY;
    return ar === br ? a.index - b.index : ar - br;
  }).map(entry => entry.item);
}

function pfSort(key) {
  // 클릭 순환: 없음 → 내림차순 → 올림차순 → 없음. 모든 컬럼 동일.
  // 이전 구현은 첫 클릭 후 desc → none 을 반복하며 asc 단계로 아예
  // 넘어가지 않는 버그가 있었다.
  if (key === 'group') {
    PfStore.sort.groupSort = !PfStore.sort.groupSort;
  } else if (PfStore.sort.key === key) {
    if (!PfStore.sort.asc) {
      // 현재 내림차순 → 올림차순
      PfStore.sort.asc = true;
    } else {
      // 현재 올림차순 → 해제
      PfStore.sort.key = null;
      PfStore.sort.asc = true;
    }
  } else {
    PfStore.sort.key = key;
    PfStore.sort.asc = false;   // 첫 클릭은 내림차순 (이름 포함 통일)
  }
  renderPortfolio();
  // 고정 머리행에서 정렬하면 새 순서의 첫 종목으로 이동한다.
  const wrap = document.getElementById('pfTableWrap');
  if (wrap && typeof _pfIsSimpleModeViewport === 'function' && _pfIsSimpleModeViewport()
      && wrap.getBoundingClientRect().top < 0) {
    wrap.scrollIntoView({block:'start'});
  }
}

function pfGetGroup(item) {
  return item.group_name || '기타';
}

function pfGetTags(item) {
  return Array.isArray(item?.tags) ? item.tags : [];
}

// --- 롱숏 페어 -------------------------------------------------------------
// 숏(음수 수량) 행은 pair_long_code 로 같은 포트폴리오의 롱 행을 가리킨다.
// 그룹은 롱을 따라가고(서버 강제) 태그는 가질 수 없다. 여기 헬퍼들은 DOM
// 없이 동작하는 순수 함수라 jsdom 테스트 대상.

function pfPairLongCode(item) {
  const code = item && item.pair_long_code ? String(item.pair_long_code).trim() : '';
  return code || null;
}

function pfPairShortsForLong(longCode, items = PfStore.items) {
  return (Array.isArray(items) ? items : []).filter(i => pfPairLongCode(i) === longCode);
}

function pfPairAnchorCode(item, items = PfStore.items) {
  const longCode = pfPairLongCode(item);
  const longItem = longCode && items.find(i => i.stock_code === longCode);
  return longItem && !pfPairLongCode(longItem) ? longCode : item.stock_code;
}

function pfKeepPairsTogether(items) {
  const shorts = new Map();
  const pinned = new Set();
  for (const item of items) {
    const anchor = pfPairAnchorCode(item, items);
    if (anchor === item.stock_code) continue;
    if (!shorts.has(anchor)) shorts.set(anchor, []);
    shorts.get(anchor).push(item);
    pinned.add(item.stock_code);
  }
  return items.flatMap(item => pinned.has(item.stock_code) ? [] : [item, ...(shorts.get(item.stock_code) || [])]);
}

// 모든 보유 행에 같은 툴팁을 적용한다. 롱숏은 합산 성과를 보여준다.
function pfPerformanceCellHtml(item, contents, metric = 'changePct') {
  if (metric === 'returnPct' && pfIsFuturesHolding(item)) return '-';
  return `<span class="pf-value-hint js-pf-performance-tooltip" data-code="${escapeHtml(item.stock_code)}" data-metric="${metric}" tabindex="0">${contents}</span>`;
}

function pfPairRowPresentation(item, items) {
  if (PfStore.accountId) return { attrs: '', marker: '' };
  const anchor = pfPairAnchorCode(item, items);
  const shorts = pfPairShortsForLong(anchor, items);
  if (!shorts.length) return { attrs: '', marker: '' };
  const isLong = item.stock_code === anchor;
  const position = isLong ? 'first' : shorts[shorts.length - 1].stock_code === item.stock_code ? 'last' : 'middle';
  return {
    attrs: ` data-pair-anchor="${escapeHtml(anchor)}" data-pair-position="${position}"`,
    marker: `<span class="pf-pair-connector" aria-hidden="true">${isLong ? '┌' : position === 'last' ? '└' : '├'}</span>`,
  };
}

function pfHoldingDailyStats(item) {
  const price = quotePriceOrNull(item.quote || {});
  const previous = pfPairPreviousClose(item.quote || {}, price);
  const change = previous === null ? null : Number(price) - previous;
  return { change, dailyPnl: change === null ? null : (Number(item.quantity) || 0) * change };
}

function pfFmtSignedPortfolioValue(value) {
  return value === null ? '-' : `${value > 0 ? '+' : value < 0 ? '-' : ''}${pfFmtPortfolioValue(Math.abs(value))}`;
}

function pfDailyAmountCellHtml(item, metric) {
  const value = pfHoldingDailyStats(item)[metric];
  return pfPerformanceCellHtml(item, `<span class="pf-return ${returnClass(value)}">${pfFmtSignedPortfolioValue(value)}</span>`, metric);
}

function pfPairPreviousClose(quote, price) {
  if (price === null || !Number.isFinite(Number(price)) || Number(price) <= 0 || quote._stale === true) return null;
  const number = value => value === null || value === undefined || value === '' ? null
    : (Number.isFinite(Number(value)) ? Number(value) : null);
  const previous = number(quote.previous_close);
  if (previous !== null && previous > 0) return previous;
  const change = number(quote.change);
  if (change !== null && price - change > 0) return price - change;
  const pct = number(quote.change_pct);
  return pct !== null && pct > -100 ? price / (1 + pct / 100) : null;
}

// 페어 합산 통계. 투자액은 수량 × 평단(KRW 환산)이라 숏은 자연히 음수 —
// 순투자액 = 롱 투자액 + 숏 투자액, 일간 합산등락률은 롱 매입금액 기준.
// 시세가 하나라도 없으면 평가액/손익은
// null (부분 합산으로 오해 방지).
function pfPairStats(longItem, shortItems) {
  const legs = [];
  let netInvested = 0;
  let netMarketValue = 0;
  let totalPnl = 0;
  let allPriced = true;
  let netPreviousValue = 0;
  let dailyPnl = 0;
  let allDailyPriced = true;
  for (const item of [longItem, ...(Array.isArray(shortItems) ? shortItems : [])]) {
    if (!item) continue;
    const qty = Number(item.quantity) || 0;
    const avgKrwRaw = item.avg_price_krw == null ? NaN : Number(item.avg_price_krw);
    const avgKrw = Number.isFinite(avgKrwRaw) ? avgKrwRaw : (Number(item.avg_price) || 0);
    const invested = qty * avgKrw;
    const rawPrice = quotePriceOrNull(item.quote || {});
    const price = rawPrice !== null && Number.isFinite(Number(rawPrice)) ? Number(rawPrice) : null;
    const marketValue = price !== null ? qty * price : null;
    const previous = pfPairPreviousClose(item.quote || {}, price);
    if (previous === null) {
      allDailyPriced = false;
    } else {
      netPreviousValue += qty * previous;
      dailyPnl += qty * (price - previous);
    }
    netInvested += invested;
    if (marketValue === null) {
      allPriced = false;
    } else {
      netMarketValue += marketValue;
      totalPnl += marketValue - invested;
    }
    legs.push({
      code: item.stock_code,
      name: item.stock_name,
      qty,
      invested,
      marketValue,
    });
  }
  const longInvested = legs[0]?.invested ?? 0;
  return {
    legs,
    longInvested,
    netInvested,
    netMarketValue: allPriced ? netMarketValue : null,
    totalPnl: allPriced ? totalPnl : null,
    allPriced,
    netPreviousValue: allDailyPriced ? netPreviousValue : null,
    dailyPnl: allDailyPriced ? dailyPnl : null,
    dailyChangePct: allDailyPriced && Number.isFinite(longInvested) && longInvested > 1e-8
      ? dailyPnl / longInvested * 100 : null,
  };
}

function pfNormalizeSearchText(value) {
  return String(value || '').trim().toLowerCase().replace(/^#/, '');
}

function pfRowMatchesSearch(item, query = PfStore.filters.searchText) {
  const text = pfNormalizeSearchText(query);
  if (!text) return true;
  const tokens = text.split(/[\s,]+/).map(t => t.trim()).filter(Boolean);
  if (!tokens.length) return true;
  const haystack = [
    item?.stock_name,
    item?.stock_code,
    pfGetGroup(item),
    ...pfGetTags(item),
  ].map(v => String(v || '').toLowerCase()).join(' ');
  return tokens.every(token => haystack.includes(token));
}

function pfSetPortfolioSearchText(value) {
  PfStore.filters.searchText = String(value || '').trim();
  renderPortfolio();
}

function _renderPortfolioRowTags(tags) {
  const safeTags = Array.isArray(tags) ? tags.filter(Boolean).slice(0, 3) : [];
  if (!safeTags.length) return '';
  const more = Array.isArray(tags) && tags.length > safeTags.length
    ? `<span class="pf-stock-tag more">+${tags.length - safeTags.length}</span>`
    : '';
  return `<div class="pf-stock-tags">${safeTags.map(tag => {
    const safeTag = escapeHtml(tag);
    return `<button type="button" class="pf-stock-tag js-pf-open-tag-summary" data-tag="${safeTag}" title="#${safeTag}">${safeTag}</button>`;
  }).join('')}${more}</div>`;
}

function _renderPortfolioRowGroup(item) {
  const groupName = pfGetGroup(item);
  const safeGroup = escapeHtml(groupName);
  return `<button type="button" class="pf-group-chip js-pf-open-group-summary" data-group="${safeGroup}" title="${safeGroup} 그룹 요약">${safeGroup}</button>`;
}

function pfToggleGroupFilter(groupName) {
  if (PfStore.filters.group === null) {
    PfStore.filters.group = new Set([groupName]);
  } else if (PfStore.filters.group.has(groupName)) {
    PfStore.filters.group.delete(groupName);
    if (PfStore.filters.group.size === 0) PfStore.filters.group = null;
  } else {
    PfStore.filters.group.add(groupName);
    if (PfStore.groups.length && PfStore.filters.group.size === PfStore.groups.length) PfStore.filters.group = null;
  }
  renderPortfolio();
}

// WS tick 마다 renderPortfolio() 로 tbody 전체를 교체하면 마우스 커서
// 아래 tr 이 매 tick 재생성되면서 :hover transition 이 fresh 시작 →
// '커서 있는 행이 깜빡임' 문제. 영향 받는 셀만 in-place 로 덮어 쓰고
// flash 클래스를 그 행에만 붙여 갱신된 행만 번쩍이게 한다.
function updatePortfolioRowQuote(code, shouldFlash = true) {
  if (typeof pfRefreshPerformanceTooltip === 'function') pfRefreshPerformanceTooltip();
  const tbody = document.getElementById('pfBody');
  if (!tbody) return;
  // Hot path (runs per quote tick): let the browser match the row by attribute
  // instead of materializing every tr[data-code] and scanning in JS. Querying
  // live each call keeps it correct across re-render / reorder / edit — no
  // persistent index to invalidate. CSS.escape guards codes with dots etc.
  const tr = tbody.querySelector(`tr[data-code="${CSS.escape(code)}"]`);
  if (!tr) return;
  if (tr.querySelector('input.pf-edit-input')) return;
  const item = PfStore.items.find(i => i.stock_code === code);
  if (!item) return;

  const q = item.quote || {};
  const price = quotePriceOrNull(q);
  const change = pfHoldingDailyStats(item).change;
  const changePct = price !== null ? (q.change_pct ?? null) : null;
  const qty = item.quantity;
  const avgPrice = pfAvgPriceKrw(item);
  const marketValue = price !== null ? qty * price : null;
  const rawReturn = avgPrice > 0 && price !== null ? ((price - avgPrice) / avgPrice * 100) : null;
  const returnPct = rawReturn !== null && qty < 0 ? -rawReturn : rawReturn;
  const tradingValue = (price !== null && q.trade_value !== undefined && q.trade_value !== null) ? Number(q.trade_value) : null;
  const dividendPerShare = item.dividend_per_share_override ?? item.trailing_dps ?? null;
  const dividendYield = (dividendPerShare !== null && price !== null && price > 0 && qty > 0)
    ? (dividendPerShare / price * 100) : null;
  // _computeTargetPrice 호출 — renderPortfolio 경로와 동일 모양의 첫 인자
  // + PfStore.items (각 item 의 quote.price 로 조회). pfItem.quote 는
  // 이미 onQuote 에서 최신값으로 업데이트된 상태.
  const rowLike = { ...item, price };
  const targetPrice = _computeTargetPrice(rowLike, PfStore.items);
  const achievementPct = (targetPrice != null && targetPrice > 0 && price != null)
    ? (price / targetPrice * 100) : null;

  const setText = (sel, txt) => { const el = tr.querySelector(sel); if (el) el.textContent = txt; };
  const setHtml = (sel, html) => {
    const el = tr.querySelector(sel);
    if (!el) return;
    const button = el.querySelector('.js-pf-performance-tooltip');
    if (button) {
      const next = document.createElement('template');
      next.innerHTML = html;
      const nextButton = next.content.querySelector('.js-pf-performance-tooltip');
      if (nextButton && nextButton.dataset.metric === button.dataset.metric) {
        // 시세 갱신 중에도 클릭 대상과 키보드 포커스를 유지한다.
        button.innerHTML = nextButton.innerHTML;
        return;
      }
    }
    el.innerHTML = html;
  };

  // 컬러 모드는 등락률 셀 내용과 <tr> 의 히트 등급을 함께 갱신해야 tick 이
  // 흘러도 행 색·게이지가 현재 시세와 어긋나지 않는다(재렌더 없이).
  const heatRow = { ...item, price, changePct, change };
  setHtml('.pf-col-curprice', pfFmtCurrentPriceCell(item, price));
  setHtml('.pf-col-changepct', pfChangeCellHtml(heatRow));
  setHtml('.pf-col-change', pfDailyAmountCellHtml(item, 'change'));
  setHtml('.pf-col-daypnl', pfDailyAmountCellHtml(item, 'dailyPnl'));
  pfHeatApplyRow(tr, heatRow);
  setHtml('.pf-col-return', pfPerformanceCellHtml(item, `<span class="pf-return ${returnClass(returnPct)}">${returnPct !== null ? fmtPct(returnPct) : '-'}</span>`, 'returnPct'));
  setText('.pf-col-mktval', marketValue !== null ? pfFmtPortfolioValue(marketValue) : '-');
  setText('.pf-col-invested', tradingValue !== null ? fmtKrw(tradingValue) : '-');
  setText('.pf-col-divyield', dividendYield !== null ? fmtPct(dividendYield, false) : '-');
  setText('.pf-col-target', targetPrice !== null ? pfFmtPortfolioValue(targetPrice) : '-');
  setText('.pf-col-achiev', achievementPct !== null ? fmtPct(achievementPct, false) : '-');

  if (shouldFlash) flashEl(tr);
}

// 벤치마크 tick 전용: 같은 benchmark_code 를 쓰는 모든 행의 벤치마크
// 셀만 갱신. renderPortfolio 전체 재호출 없이.
function updatePortfolioBenchmarkCells(code) {
  const tbody = document.getElementById('pfBody');
  if (!tbody) return;
  // Build a code→item index once per call (O(N)) instead of a linear
  // PfStore.items.find per row (which made this O(N²) per benchmark tick).
  // Local-only, rebuilt each call, so there is no stale-index risk.
  const byCode = new Map(PfStore.items.map(i => [i.stock_code, i]));
  tbody.querySelectorAll('tr[data-code]').forEach(tr => {
    if (tr.querySelector('input.pf-edit-input')) return;
    const pfCode = tr.dataset.code;
    const item = byCode.get(pfCode);
    if (!item || item.benchmark_code !== code) return;
    const cell = tr.querySelector('.pf-col-benchmark');
    if (cell) cell.innerHTML = fmtBenchmarkPct(code) + `<span class="pf-benchmark-name">${escapeHtml(benchmarkName(code || ''))}</span>`;
  });
}
