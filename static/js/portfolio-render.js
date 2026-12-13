// Portfolio holdings table rendering, formatting helpers, sparklines, benchmark labels.
// Split from static/js/portfolio.js to keep portfolio features maintainable.
const PF_AVG_PRICE_CURRENCIES = ['KRW', 'USD', 'EUR', 'JPY', 'CNY', 'HKD', 'GBP', 'AUD', 'CAD', 'CHF', 'TWD', 'VND'];

function pfAvgPriceCurrency(item) {
  const currency = String(item?.avg_price_currency || 'KRW').trim().toUpperCase();
  return PF_AVG_PRICE_CURRENCIES.includes(currency) ? currency : 'KRW';
}

function pfAvgPriceKrw(item) {
  const converted = Number(item?.avg_price_krw);
  if (Number.isFinite(converted)) return converted;
  const raw = Number(item?.avg_price || 0);
  return Number.isFinite(raw) ? raw : 0;
}

function pfCanEditAvgPriceCurrency(stockCode) {
  const code = String(stockCode || '').toUpperCase();
  if (!code || code.startsWith('CASH_') || code.startsWith('KRFUT_')) return false;
  if (['KRX_GOLD', 'CMA_RP_KRW', 'FUTURES_BASE_KRW', 'FUTURES_PNL_KRW', 'CRYPTO_BTC', 'CRYPTO_ETH', 'CRYPTO_USDT'].includes(code)) return false;
  return !/^[0-9][0-9A-Z]{5}$/.test(code);
}

function pfAvgPriceCurrencyOptions(selected) {
  const current = pfAvgPriceCurrency({ avg_price_currency: selected });
  return PF_AVG_PRICE_CURRENCIES.map(currency =>
    `<option value="${currency}"${currency === current ? ' selected' : ''}>${currency}</option>`
  ).join('');
}

function pfNativePriceHtml(value, currency) {
  const n = Number(value || 0);
  const price = Number.isFinite(n) ? fmtNum(n, { maxDecimals: Math.abs(n) >= 100 ? 2 : 4 }) : '-';
  return `<span class="pf-native-price">${escapeHtml(currency)} ${escapeHtml(price)}</span>`;
}

function pfFmtAvgPriceCell(row, formatter = pfFmtPortfolioValue) {
  if (pfIsFuturesHolding(row)) return '-';
  const main = formatter(row.avgPriceKrw);
  if (row.avgPriceCurrency === 'KRW') return main;
  return main + pfNativePriceHtml(row.avgPrice, row.avgPriceCurrency);
}

function pfFmtCurrentPriceCell(row, price) {
  if (price === null) return '-';
  const cash = row.stock_code.startsWith('CASH_');
  const currency = (cash ? row.stock_code.slice(5) : row.quote?.original_currency || row.currency) || 'KRW';
  if (currency === 'KRW') return pfFmtPortfolioValue(price);
  const main = fmtNum(price, { maxDecimals: cash ? 8 : 0 });
  const nativePrice = cash ? 1 : row.quote?.original_price;
  return nativePrice == null ? main : main + pfNativePriceHtml(nativePrice, currency);
}

function _pfInitSortableHeaders() {
  document.querySelectorAll('.pf-sortable').forEach(th => {
    if (!th.dataset.sort) return;
    th.setAttribute('scope', 'col');
    th.setAttribute('tabindex', '0');
    if (!th.hasAttribute('aria-sort')) th.setAttribute('aria-sort', 'none');
    if (th.dataset.keyboardBound) return;
    th.dataset.keyboardBound = '1';
    th.addEventListener('keydown', event => {
      if (event.key !== 'Enter' && event.key !== ' ') return;
      event.preventDefault();
      pfSort(th.dataset.sort);
    });
  });
}

function _pfUpdateSortableHeaders() {
  document.querySelectorAll('.pf-sortable').forEach(th => {
    const key = th.dataset.sort;
    const existing = th.querySelector('.pf-sort-arrow');
    if (existing) existing.remove();
    const isActive = key === 'group' ? PfStore.sort.groupSort : PfStore.sort.key === key;
    th.setAttribute('aria-sort', 'none');
    if (isActive) {
      const arrow = document.createElement('span');
      arrow.className = 'pf-sort-arrow';
      arrow.textContent = key === 'group' ? ' \u25BC' : (PfStore.sort.asc ? ' \u25B2' : ' \u25BC');
      th.appendChild(arrow);
      th.setAttribute('aria-sort', key === 'group' || PfStore.sort.asc ? 'ascending' : 'descending');
    }
  });
}

if (typeof document !== 'undefined') {
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', _pfInitSortableHeaders, { once: true });
  } else {
    _pfInitSortableHeaders();
  }
}

function pfUpdateSummaryCards(summary, html) {
  // Keep buttons (and their children) in place while quotes tick. Replacing
  // a pressed/focused card between pointerdown and click can lose the click.
  const template = document.createElement('template');
  template.innerHTML = html;
  const merge = (target, next) => {
    if (target.nodeType !== next.nodeType || target.nodeName !== next.nodeName) {
      target.replaceWith(next.cloneNode(true));
      return;
    }
    if (next.nodeType === Node.TEXT_NODE) {
      if (target.data !== next.data) target.data = next.data;
      return;
    }
    if (next.nodeType === Node.ELEMENT_NODE) {
      // Sparkline sizing is managed by its renderer, not the HTML template.
      if (next.nodeName !== 'CANVAS') {
        for (const attr of [...target.attributes]) {
          if (!next.hasAttribute(attr.name)) target.removeAttribute(attr.name);
        }
      }
      for (const attr of next.attributes) {
        if (target.getAttribute(attr.name) !== attr.value) target.setAttribute(attr.name, attr.value);
      }
    }
    const children = [...target.childNodes];
    const incoming = [...next.childNodes];
    incoming.forEach((node, i) => children[i] ? merge(children[i], node) : target.appendChild(node.cloneNode(true)));
    children.slice(incoming.length).forEach(node => node.remove());
  };
  const incoming = [...template.content.childNodes];
  const children = [...summary.childNodes];
  incoming.forEach((node, i) => children[i] ? merge(children[i], node) : summary.appendChild(node.cloneNode(true)));
  children.slice(incoming.length).forEach(node => node.remove());
}

function renderPortfolio(options = {}) {
  // 시세·계좌 갱신·늦은 응답이 끌고 있는 DOM을 교체하면 브라우저가 드래그를 취소한다.
  if (PfStore.manualOrder.draggingCode) {
    PfStore.manualOrder.renderPending = true;
    return;
  }
  const summaryOnly = !!(options && options.summaryOnly);
  // 요약 카드가 채워지면 표의 시작 위치가 바뀌므로 머리행을 다시 맞춘다.
  // (다음 프레임에 한 번만 도므로 어느 경로로 빠져나가든 안전하다).
  if (typeof pfScheduleTableHeader === 'function') pfScheduleTableHeader();
  if (!summaryOnly) _pfInitSortableHeaders();
  _pfRenderColToggles();
  const tbody = document.getElementById('pfBody');
  const tfoot = document.getElementById('pfFoot');
  const summary = document.getElementById('pfSummary');
  const table = document.getElementById('pfTable');
  const empty = document.getElementById('pfEmpty');

  // Show/hide filter bar and update counts
  const filterBar = document.getElementById('pfFilterBar');
  if (filterBar && !summaryOnly) {
    filterBar.classList.toggle('pf-filtered', PfStore.filters.group !== null);
    filterBar.style.display = PfStore.items.length ? 'flex' : 'none';
    if (PfStore.items.length && PfStore.groups.length) {
      const counts = {};
      PfStore.groups.forEach(g => counts[g.group_name] = 0);
      PfStore.items.forEach(i => {
        const gn = pfGetGroup(i);
        if (counts[gn] !== undefined) counts[gn]++;
        else counts[gn] = 1;
      });
      // Build a fingerprint to avoid unnecessary DOM rebuilds (prevents click loss during rAF re-renders)
      const fingerprint = PfStore.groups.map(g => {
        const active = PfStore.filters.group === null || PfStore.filters.group.has(g.group_name);
        return `${g.group_name}:${counts[g.group_name] || 0}:${active ? 1 : 0}`;
      }).join('|');
      if (filterBar.dataset.fingerprint !== fingerprint) {
        filterBar.dataset.fingerprint = fingerprint;
        filterBar.innerHTML = '';
        // Set up delegated click handler once
        if (!filterBar.dataset.delegated) {
          filterBar.dataset.delegated = '1';
          filterBar.addEventListener('click', (e) => {
            const btn = e.target.closest('.pf-filter-btn');
            if (!btn) return;
            if (btn.classList.contains('pf-group-manage-btn')) { openGroupModal(); return; }
            const gn = btn.dataset.groupName;
            if (gn) pfToggleGroupFilter(gn);
          });
        }
        PfStore.groups.forEach(g => {
          const active = PfStore.filters.group === null || PfStore.filters.group.has(g.group_name);
          const btn = document.createElement('button');
          btn.className = 'pf-filter-btn' + (active ? ' active' : '');
          btn.dataset.groupName = g.group_name;
          btn.textContent = g.group_name + ' ';
          const cnt = document.createElement('span');
          cnt.className = 'pf-filter-cnt';
          cnt.textContent = counts[g.group_name] || 0;
          btn.appendChild(cnt);
          filterBar.appendChild(btn);
        });
        const gearBtn = document.createElement('button');
        gearBtn.className = 'pf-filter-btn pf-group-manage-btn';
        gearBtn.title = '그룹 관리';
        gearBtn.textContent = '\u2699';
        filterBar.appendChild(gearBtn);
      }
    }
  }

  if (!PfStore.items.length) {
    if (!summaryOnly) {
      table.style.display = 'none';
      empty.style.display = 'block';
      empty.textContent = typeof _pfIsSimpleModeViewport === 'function' && _pfIsSimpleModeViewport()
        ? '보유 종목이 없습니다. 더보기(⋯)에서 종목 등록·필터·열 설정을 열어 보세요.'
        : '포트폴리오가 비어 있습니다. 개별 등록으로 종목을 추가하세요.';
    }
    summary.innerHTML = '';
    if (typeof pfCloseSummaryContributors === 'function') pfCloseSummaryContributors();
    return;
  }

  const allRows = PfStore.items.map(item => {
    const q = item.quote || {};
    const cur = item.currency || 'KRW';
    const price = quotePriceOrNull(q);
    const { change, dailyPnl } = pfHoldingDailyStats(item);
    const changePct = price !== null ? (q.change_pct ?? null) : null;
    const qty = item.quantity;
    const avgPrice = Number(item.avg_price || 0);
    const avgPriceCurrency = pfAvgPriceCurrency(item);
    const avgPriceKrw = pfAvgPriceKrw(item);
    const invested = qty * avgPriceKrw;
    const marketValue = price !== null ? qty * price : null;
    const rawReturn = avgPriceKrw > 0 && price !== null ? ((price - avgPriceKrw) / avgPriceKrw * 100) : null;
    const returnPct = rawReturn !== null && qty < 0 ? -rawReturn : rawReturn;
    // 거래대금은 시세 공급자가 전달한 누적 원화 거래대금이다.
    const tradingValue = (price !== null && q.trade_value !== undefined && q.trade_value !== null)
      ? Number(q.trade_value)
      : null;
    const dividendPerShare = item.dividend_per_share_override ?? item.trailing_dps ?? null;
    // Short / 선물매도 포지션 (qty < 0) 은 실제로는 배당락 만큼 현금
    // 지급 의무가 있어 금융 수학적으로는 음수 배당이 맞지만, 포트폴리오
    // 대시보드에서는 "내가 수취할 연간 배당" 이라는 단순한 의미로 쓰이는
    // 편이 일반적. 따라서 음수·0 수량에는 배당 적용 없음으로 '-' 표시.
    const dividendAmount = (dividendPerShare !== null && qty > 0) ? dividendPerShare * qty : null;
    // 시가배당률 = 주당 배당액 ÷ 현재가. 두 값 모두 KRW 기준이다. 현재가 누락이거나
    // 음수·0 포지션은 계산 의미 없음.
    const dividendYield = (dividendPerShare !== null && price !== null && price > 0 && qty > 0)
      ? (dividendPerShare / price * 100)
      : null;
    const createdAtSort = item.created_at ? item.created_at.slice(0, 10) : '';
    return {
      ...item, cur, price, change, changePct, qty, avgPrice, avgPriceCurrency, avgPriceKrw,
      invested, marketValue, returnPct, dailyPnl,
      tradingValue,
      dividendPerShare, dividendAmount, dividendYield, createdAtSort,
    };
  });

  // 목표가 / 달성률 — _computeTargetPrice 가 portfolio 전체를 본다
  // (우선주의 보통주 lookup, 지주사 자회사 lookup) 라 row build 후 두
  // 번째 패스에서 일괄 부여. 외부 quote (포트폴리오에 없는 보통주 /
  // 자회사) 가 필요한 종목들의 코드를 한 번에 모아 백그라운드 fetch.
  // 응답 도착 시 renderPortfolio 재호출되어 자동 갱신.
  if (!summaryOnly) {
    const _externalCodesNeeded = new Set();
    const _portCodes = new Set(allRows.map(r => r.stock_code));
    for (const r of allRows) {
      // 우선주: 보통주 quote 가 포트폴리오에 없으면 외부 fetch 필요
      if ((r.target_price == null || _targetFormulaUses(r, '본주가격')) && _isPreferredStock(r.stock_code)) {
        const commonCode = r.stock_code.slice(0, -1) + '0';
        if (!_portCodes.has(commonCode)) _externalCodesNeeded.add(commonCode);
      }
      // 지주사: 자회사 quote 들
      const meta = _HOLDING_META[r.stock_code];
      if (meta && (r.target_price == null || _targetFormulaUses(r, '보유지분'))) {
        for (const sub of meta.subsidiaries || []) {
          if (sub.code && !_portCodes.has(sub.code)) _externalCodesNeeded.add(sub.code);
        }
      }
    }
    if (_externalCodesNeeded.size) _ensureExternalQuotes([..._externalCodesNeeded]);

    for (const r of allRows) {
      r.targetPrice = _computeTargetPrice(r, allRows);
      r.targetSource = _targetPriceSource(r);
      r.achievementPct = (r.targetPrice != null && r.targetPrice > 0 && r.price != null)
        ? (r.price / r.targetPrice * 100)
        : null;
    }
  }

  // Check if all quotes are loaded
  const allQuotesLoaded = allRows.every(r => r.price !== null);

  // Total market value across ALL items (for weight calculation)
  let grandTotalMarketValue = 0;
  allRows.forEach(r => { if (r.marketValue !== null) grandTotalMarketValue += r.marketValue; });

  // Apply group + text filters. The text search is deliberately local and
  // instant: it filters the already-loaded holdings by name, code, group, tag.
  const groupRows = PfStore.filters.group === null ? allRows : allRows.filter(r => PfStore.filters.group.has(pfGetGroup(r)));
  const searchText = String(PfStore.filters.searchText || '').trim();
  let rows = searchText ? groupRows.filter(r => pfRowMatchesSearch(r, searchText)) : groupRows.slice();
  if (!PfStore.accountId && searchText) {
    const anchors = new Set(rows.map(r => pfPairAnchorCode(r, allRows)));
    rows = groupRows.filter(r => anchors.has(pfPairAnchorCode(r, allRows)));
  }
  const searchMeta = document.getElementById('pfSearchMeta');
  if (searchMeta && !summaryOnly) {
    searchMeta.textContent = searchText ? `검색 결과 ${rows.length.toLocaleString()} / ${groupRows.length.toLocaleString()}` : '';
  }

  if (!rows.length) {
    if (!summaryOnly) {
      table.style.display = 'none';
      empty.style.display = 'block';
      empty.textContent = searchText ? '검색 결과가 없습니다.' : '해당 분류의 종목이 없습니다.';
    }
    summary.innerHTML = '';
    if (typeof pfCloseSummaryContributors === 'function') pfCloseSummaryContributors();
    return;
  }
  if (!summaryOnly) {
    table.style.display = 'table';
    empty.style.display = 'none';
  }

  let totalInvested = 0, totalMarketValue = 0, totalDailyPnl = 0, totalDividend = 0;
  rows.forEach(r => {
    totalInvested += r.invested;
    if (r.marketValue !== null) totalMarketValue += r.marketValue;
    totalDailyPnl += r.dailyPnl;
    if (r.dividendAmount !== null) totalDividend += r.dividendAmount;
  });
  const dailyPnlComplete = rows.every(r => r.dailyPnl !== null);

  // Sort rows: group sort (primary, if on) + column sort (secondary)
  if (!summaryOnly && (PfStore.sort.groupSort || PfStore.sort.key)) {
    const grpOrder = {};
    if (PfStore.sort.groupSort) PfStore.groups.forEach((g, i) => grpOrder[g.group_name] = i);
    rows.sort((a, b) => {
      // Primary: group sort
      if (PfStore.sort.groupSort) {
        const ga = grpOrder[pfGetGroup(a)] ?? 999;
        const gb = grpOrder[pfGetGroup(b)] ?? 999;
        if (ga !== gb) return ga - gb;
      }
      // Secondary: column sort. null/NaN/빈값은 방향 무관 항상 맨 아래.
      // 이전엔 `?? -Infinity` 로 치환해서 desc 에선 적절히 뒤로 갔지만
      // asc 에선 맨 앞에 몰려 "정렬 안된 것처럼" 보이는 버그가 있었다.
      if (PfStore.sort.key) {
        if (PfStore.sort.key === 'name') {
          const va = a.stock_name || '';
          const vb = b.stock_name || '';
          if (!va && vb) return 1;
          if (va && !vb) return -1;
          return PfStore.sort.asc ? va.localeCompare(vb) : vb.localeCompare(va);
        }
        if (PfStore.sort.key === 'createdAtSort') {
          const va = a.createdAtSort || '';
          const vb = b.createdAtSort || '';
          if (!va && vb) return 1;
          if (va && !vb) return -1;
          return PfStore.sort.asc ? va.localeCompare(vb) : vb.localeCompare(va);
        }
        const aVal = a[PfStore.sort.key];
        const bVal = b[PfStore.sort.key];
        const aMissing = aVal == null || Number.isNaN(aVal);
        const bMissing = bVal == null || Number.isNaN(bVal);
        if (aMissing && bMissing) return 0;
        if (aMissing) return 1;
        if (bMissing) return -1;
        return PfStore.sort.asc ? aVal - bVal : bVal - aVal;
      }
      return 0;
    });
  }
  if (!summaryOnly && PfStore.edit.code) {
    const editingItem = rows.find(r => r.stock_code === PfStore.edit.code);
    const editingCode = !PfStore.accountId && editingItem ? pfPairAnchorCode(editingItem, rows) : PfStore.edit.code;
    const idx = rows.findIndex(r => r.stock_code === editingCode);
    if (idx > 0) {
      const [editing] = rows.splice(idx, 1);
      rows.unshift(editing);
    }
  }
  if (!summaryOnly && !PfStore.accountId) rows = pfKeepPairsTogether(rows);

  // Update sort arrows in header
  if (!summaryOnly) {
    _pfUpdateSortableHeaders();
  }

  // FX helper: convert KRW value using a specific snapshot's FX rate, or current rate
  const _isUsd = PfStore.currency.unit === 'USD' && PfStore.currency.fxRate && PfStore.currency.fxRate > 0;
  const _fxConv = (krwVal, snap) => {
    if (!_isUsd) return krwVal;
    const rate = snap && snap.fx_usdkrw ? snap.fx_usdkrw : PfStore.currency.fxRate;
    return rate && rate > 0 ? krwVal / rate : krwVal;
  };
  const _currentFxVal = _fxConv(totalMarketValue, null); // today uses current rate
  const _currentFxInvested = _fxConv(totalInvested, null);

  const totalReturnPct = _currentFxInvested !== 0 ? ((_currentFxVal - _currentFxInvested) / Math.abs(_currentFxInvested) * 100) : 0;

  // NAV adjusted for currency mode: USD NAV = KRW NAV / FX
  const isFiltered = PfStore.filters.group !== null || Boolean(searchText) || Boolean(PfStore.accountId);
  const _navAdj = (nav, fx) => {
    if (!_isUsd || !nav) return nav;
    const rate = fx && fx > 0 ? fx : PfStore.currency.fxRate;
    return rate && rate > 0 ? nav / rate : nav;
  };

  // FX-adjusted snap value helper
  const _snapToFxVal = (snap, field = 'total_value') => {
    if (!snap || !snap[field]) return null;
    if (_isUsd && snap.fx_usdkrw && snap.fx_usdkrw > 0) return snap[field] / snap.fx_usdkrw;
    return snap[field];
  };

  // Historical baseline for the current filter. For filtered cards, use the
  // exact per-stock settlement snapshot sum for the visible rows, not
  // `whole snapshot total × group ratio`. The latter mixes cash/other assets
  // into the selected group and makes TODAY drift away from the settlement
  // baseline.
  const _periodBaseValue = (snap) => {
    if (PfStore.accountId) return null;
    if (!snap) return null;
    if (!isFiltered) return _snapToFxVal(snap);
    const sv = snap.stock_values || {};
    if (!Object.keys(sv).length) return null;
    let filteredTotal = 0;
    for (const r of rows) {
      if (!Object.prototype.hasOwnProperty.call(sv, r.stock_code)) return null;
      filteredTotal += Number(sv[r.stock_code] || 0);
    }
    return filteredTotal > 0 ? _fxConv(filteredTotal, snap) : null;
  };

  const _periodCashflowValue = (snap) => {
    if (!snap || !isFiltered) return 0;
    const byStock = snap.today_cashflows_by_stock || snap.cashflows_by_stock || {};
    let total = 0;
    for (const r of rows) total += Number(byStock[r.stock_code] || 0);
    return total ? _fxConv(total, null) : 0;
  };

  // Helper: compute return % / PnL / raw value change for a period, group-aware.
  // pnl = 입출금 차감 손익 (%와 같은 의미축), valueChange = 평가액 변동(입금 포함).
  // crossBasis: 정산 기준(price_basis)이 달라도 금액 비교는 한다(Today 전용). NAV 는
  // 새 기준 첫날 1,000 으로 다시 시작하므로 이때 NAV 수익률은 쓰지 않는다.
  // 단, 서버가 기준 경계를 연결해 준 기준점(linked=true, MTD/YTD)은 NAV 가 이미
  // 최신 구간 척도라 같은 기준으로 비교한다(services/portfolio/nav_link.py).
  const _periodReturn = (snap, navField, { crossBasis = false } = {}) => {
    if (!snap) return { pct: null, pnl: null, valueChange: null };
    const sameBasis = Boolean(snap.linked)
      || !(latestSnap?.price_basis && (snap.price_basis || 'legacy_latest') !== latestSnap.price_basis);
    if (!sameBasis && !crossBasis) {
      return { pct: null, pnl: null, valueChange: null };
    }
    const baseVal = _periodBaseValue(snap);
    if (isFiltered) {
      // Under a filter, if exact historical per-stock data is unavailable for
      // this reference date, return null so the card renders "-" instead
      // of falling through to whole-portfolio NAV (which would misleadingly
      // show the entire portfolio's return for the filtered view).
      if (baseVal === null) return { pct: null, pnl: null, valueChange: null };
      const valueChange = _currentFxVal - baseVal;
      const pnl = valueChange - _periodCashflowValue(snap);
      const pct = baseVal > 0 ? (pnl / baseVal * 100) : null;
      return { pct, pnl, valueChange };
    }
    // Whole portfolio: NAV-based % + cashflow-adjusted PnL
    const nav = _navAdj(snap.return_nav ?? snap[navField || 'nav'], snap.fx_usdkrw);
    const pct = sameBasis && nav && curNav ? ((curNav / nav - 1) * 100) : null;
    const valueChange = baseVal != null ? _currentFxVal - baseVal : null;
    const netCf = Number(snap.today_net_cashflow ?? snap.net_cashflow ?? 0) || 0;
    const pnl = valueChange != null ? valueChange - _fxConv(netCf, null) : null;
    return { pct, pnl, valueChange };
  };

  // --- Compute current NAV ---
  const _historyLatest = PfStore.navHistory.length ? PfStore.navHistory[PfStore.navHistory.length - 1] : null;
  const _todaySettlement = PfStore.snapshots.prevDay?.regular_close;
  const latestSnap = _todaySettlement?.total_units != null && (!_historyLatest || _todaySettlement.date >= _historyLatest.date)
    ? _todaySettlement : _historyLatest;
  let _pendingUnitsChange = 0;
  let _pendingCashflowWithoutUnits = 0;
  let _pendingDistribution = 0;
  if (!isFiltered && Array.isArray(PfStore.snapshots.prevDay?.today_cashflows)) {
    for (const cf of PfStore.snapshots.prevDay.today_cashflows) {
      // Today 기준선 이후 거래라도 최신 NAV 정산에 이미 반영됐으면 제외한다.
      if (cf.applied_snapshot_date && latestSnap && cf.applied_snapshot_date <= latestSnap.date) continue;
      if (cf.type === 'distribution') _pendingDistribution += Number(cf.amount || 0);
      const units = cf?.units_change == null ? NaN : Number(cf?.units_change);
      if (Number.isFinite(units)) _pendingUnitsChange += units;
      else _pendingCashflowWithoutUnits += Number(cf?.signed_amount || 0);
    }
  } else if (!isFiltered && PfStore.snapshots.prevDay?.today_net_cashflow) {
    _pendingCashflowWithoutUnits = Number(PfStore.snapshots.prevDay.today_net_cashflow || 0);
  }
  const _liveNavUnits = latestSnap && latestSnap.total_units
    ? Number(latestSnap.total_units) + _pendingUnitsChange
    : null;
  const _liveNavValueKrw = grandTotalMarketValue - _pendingCashflowWithoutUnits;
  const _curNavKrw = (_liveNavUnits && _liveNavUnits > 0 && _liveNavValueKrw > 0)
    ? _liveNavValueKrw / _liveNavUnits
    : (latestSnap ? latestSnap.nav : null);
  const _curReturnNav = _curNavKrw == null ? null : (_curNavKrw + (_liveNavUnits > 0 ? _pendingDistribution / _liveNavUnits : 0)) * (latestSnap?.return_factor || 1);
  const curNav = PfStore.accountId ? null : _navAdj(_curReturnNav, PfStore.currency.fxRate);

  // --- Daily return ---
  const _dailyBaseValue = _periodBaseValue(PfStore.snapshots.prevDay);
  const _daily = _periodReturn(PfStore.snapshots.prevDay, 'nav', { crossBasis: true });
  let dailyNavPct = _daily.pct;
  let totalDailyPnlDisplay = _daily.pnl ?? 0;
  let _dailyValueChange = _daily.valueChange;
  if (!isFiltered && _dailyBaseValue && _dailyBaseValue > 0) {
    // Keep the headline % and amount on the same 20:00 settlement basis.
    // After the 20:00 snapshot, latestSnap.nav equals the baseline NAV, so a
    // pure snapshot NAV comparison stays at 0.00% even while live ticks move
    // the amount. Use the cashflow-adjusted live PnL over the same base value.
    dailyNavPct = totalDailyPnlDisplay / _dailyBaseValue * 100;
  }
  // Today 카드는 하루 종일(금일 정산이 생긴 15:35~24:00 포함) 전날 정산 대비 최신 평가다.
  // 금일 정산(prevDay.regular_close)은 NAV 좌수(latestSnap)에만 쓰고 Today 값을 바꾸지 않는다.
  // Table footer uses quote-session changes; Today uses the settlement basis.
  const tableDailyBaseValue = totalMarketValue - totalDailyPnl;
  const dailyReturnPct = dailyPnlComplete && tableDailyBaseValue > 0 ? (totalDailyPnl / tableDailyBaseValue * 100) : null;

  // --- Monthly return (MTD) ---
  const _mtd = _periodReturn(PfStore.snapshots.monthEnd, 'nav');
  const monthlyNavPct = _mtd.pct;
  const _mtdPnl = _mtd.pnl;
  const _mtdValueChange = _mtd.valueChange;
  const monthlyReturnPct = monthlyNavPct;

  // --- YTD return ---
  const yearStartSnap = PfStore.snapshots.yearStart || null;
  const _ytd = _periodReturn(yearStartSnap, 'nav');
  const ytdReturnPct = _ytd.pct;
  const _ytdPnl = _ytd.pnl;
  const _ytdValueChange = _ytd.valueChange;

  // Date labels for summary cards
  const _now = new Date();
  const _timeLabel = `${String(_now.getHours()).padStart(2,'0')}:${String(_now.getMinutes()).padStart(2,'0')}`;
  // Today retains the previous settlement baseline after the market closes.
  const _todayBaseDate = PfStore.snapshots.prevDay && PfStore.snapshots.prevDay.date;
  // Slice YYYY-MM-DD directly to avoid timezone-off-by-one browser parsing.
  const _todayLabel = (PfStore.snapshots.prevDay?.settlement_pending ? '정산 미완료 · ' : '') + (_todayBaseDate
    ? `${_todayBaseDate.slice(5).replace('-', '/')} ${PfStore.snapshots.prevDay?.price_basis === 'regular_close_v1' ? '정규장' : '기존'} 정산 대비 · 최신 평가`
    : '기준 없음');
  const _mtdLabel = `${_now.getFullYear()}/${String(_now.getMonth()+1).padStart(2,'0')}`;
  const _ytdLabel = `${_now.getFullYear()}`;

  // Summary cards: Total, Today, MTD, YTD — show '-' until all quotes loaded
  const _l = allQuotesLoaded;
  const _loadingCount = allRows.filter(r => r.price === null).length;
  const _loadingSub = !_l ? `<span style="opacity:0.5">시세 로딩 중 (${allRows.length - _loadingCount}/${allRows.length})</span>` : '';
  // Format helpers — values passed here are already FX-converted
  const _fmtUsdVal = v => '$' + Number(v).toLocaleString(undefined, {minimumFractionDigits: 3, maximumFractionDigits: 3});
  const _fv = v => PfStore.currency.unit === 'USD' ? _fmtUsdVal(v) : fmtKrw(v);
  const totalText = _l ? _fv(_currentFxVal) : '-';
  const _fsv = v => {
    if (PfStore.currency.unit === 'USD') {
      const abs = Math.round(Math.abs(v));
      const sign = v > 0 ? '+' : v < 0 ? '-' : '';
      return sign + '$' + abs.toLocaleString();
    }
    return fmtSignedKrw(v);
  };
  // Today's daily PnL in selected currency
  const _dailyPnlFx = PfStore.currency.unit === 'USD' ? pfFx(totalDailyPnl) : totalDailyPnl;
  // 기간 카드 보조 줄: 손익(입출금 차감, 손익색)이 주 금액, 평가액 변동(입금
  // 포함)은 손익과 다를 때만 중립색으로 병기 — 입출금 없으면 한 줄만 남는다.
  const _subPair = (pnl, valueChange) => {
    if (pnl === null || pnl === undefined) return '<div class="pf-summary-sub">-</div>';
    let html = `<div class="pf-summary-sub ${returnClass(pnl)}">손익 ${_fsv(pnl)}</div>`;
    if (valueChange !== null && valueChange !== undefined && Math.round(valueChange) !== Math.round(pnl)) {
      html += `<div class="pf-summary-sub pf-summary-sub-flow">평가액 ${_fsv(valueChange)}</div>`;
    }
    return html;
  };

  const contributorFocus = typeof pfSummaryContributorFocus === 'function' ? pfSummaryContributorFocus() : null;
  pfUpdateSummaryCards(summary, `
    <div class="pf-summary-card">
      <div class="pf-summary-text">
        <div class="pf-summary-label">Total · 최신 평가 <span class="pf-summary-date">${_timeLabel}</span></div>
        <div class="pf-summary-value" data-long="${totalText.length >= 10}">${totalText}</div>
        <div class="pf-summary-sub">${_l ? '투자금액 ' + _fv(_currentFxInvested) : _loadingSub}</div>
      </div>
      <div class="pf-summary-side">
        <div class="pf-summary-label">NAV</div>
        <div class="pf-summary-side-value">${_l && curNav != null ? Number(curNav).toFixed(2) : '-'}</div>
      </div>
    </div>
    <button type="button" class="pf-summary-card js-pf-contributors" data-period="today"
      aria-label="TODAY 성과 기여 종목 보기" aria-haspopup="dialog" aria-controls="pfContributorPopover" aria-expanded="false">
      <div class="pf-summary-text">
        <div class="pf-summary-label">Today <span class="pf-summary-info" aria-hidden="true">ⓘ</span><span class="pf-summary-date">${_todayLabel}</span></div>
        <div class="pf-summary-value ${_l ? returnClass(dailyNavPct) : ''}">${_l ? (dailyNavPct !== null ? fmtPct(dailyNavPct) : '-') : '-'}</div>
        ${_l && dailyNavPct !== null ? _subPair(totalDailyPnlDisplay, _dailyValueChange) : '<div class="pf-summary-sub">비교 기준 대기</div>'}
      </div>
      <canvas class="pf-sparkline" id="sparkDaily"></canvas>
    </button>
    <button type="button" class="pf-summary-card js-pf-contributors" data-period="mtd"
      aria-label="MTD 성과 기여 종목 보기" aria-haspopup="dialog" aria-controls="pfContributorPopover" aria-expanded="false">
      <div class="pf-summary-text">
        <div class="pf-summary-label">MTD <span class="pf-summary-info" aria-hidden="true">ⓘ</span><span class="pf-summary-date">${_mtdLabel}</span></div>
        <div class="pf-summary-value ${_l ? returnClass(monthlyNavPct) : ''}">${_l ? (monthlyNavPct !== null ? fmtPct(monthlyNavPct) : '-') : '-'}</div>
        ${_l ? _subPair(_mtdPnl, _mtdValueChange) : '<div class="pf-summary-sub"></div>'}
      </div>
      <canvas class="pf-sparkline" id="sparkMonthly"></canvas>
    </button>
    <button type="button" class="pf-summary-card js-pf-contributors" data-period="ytd"
      aria-label="YTD 성과 기여 종목 보기" aria-haspopup="dialog" aria-controls="pfContributorPopover" aria-expanded="false">
      <div class="pf-summary-text">
        <div class="pf-summary-label">YTD <span class="pf-summary-info" aria-hidden="true">ⓘ</span><span class="pf-summary-date">${_ytdLabel}</span></div>
        <div class="pf-summary-value ${_l ? returnClass(ytdReturnPct) : ''}">${_l ? (ytdReturnPct !== null ? fmtPct(ytdReturnPct) : '-') : '-'}</div>
        ${_l ? _subPair(_ytdPnl, _ytdValueChange) : '<div class="pf-summary-sub"></div>'}
      </div>
      <canvas class="pf-sparkline" id="sparkYearly"></canvas>
    </button>`);
  if (typeof pfUpdateSummaryContributors === 'function') pfUpdateSummaryContributors(rows, latestSnap, _l, contributorFocus, allRows);
  _renderSummarySparklines(_l ? _liveNavValueKrw : null, { currentReturnNav: _l ? curNav : null, latestSnap });
  const dailyPnlHtml = () => `<span class="pf-return ${returnClass(dailyPnlComplete ? totalDailyPnl : null)}">${dailyPnlComplete ? pfFmtSignedPortfolioValue(totalDailyPnl) : '-'}</span>`;
  if (summaryOnly) {
    const dailyCell = tfoot?.querySelector('.pf-col-daypnl');
    if (dailyCell) dailyCell.innerHTML = dailyPnlHtml();
  }
  if (summaryOnly) return;

  // Table body — apply FX conversion to price columns
  const _fp = pfFmtPortfolioValue;
  // 편집 중 input 의 사용자 입력(값/포커스/커서)을 re-render 전후로 보존.
  // tbody.innerHTML 재할당은 모든 <input> 을 재생성하므로, QuoteManager
  // WebSocket tick 이나 benchmark polling 이 돌 때마다 편집 중인 값이
  // DB 값으로 덮어써지는 문제가 있었다. 목표가 × 버튼으로 input 을
  // 비워도 즉시 '자동 계산 값' 으로 복원되던 증상이 대표적.
  // 따라서 DOM 교체 전에 현재 값을 snapshot 하고, 교체 후에 복원한다.
  const _editInputIds = ['pfEditPrice', 'pfEditPriceCurrency', 'pfEditTarget', 'pfEditQty', 'pfEditDps', 'pfEditCreatedAt', 'pfEditMemo'];
  const _preservedEdit = PfStore.edit.code ? {} : null;
  if (_preservedEdit) {
    for (const id of _editInputIds) {
      const el = document.getElementById(id);
      if (!el) continue;
      let selStart = null, selEnd = null;
      // type=number 는 selectionStart 접근 시 DOMException 발생할 수 있음
      try { selStart = el.selectionStart; selEnd = el.selectionEnd; } catch (e) {}
      _preservedEdit[id] = {
        value: el.value,
        focused: el === document.activeElement,
        selStart, selEnd,
      };
    }
  }

  const canManualDrag = !PfStore.sort.key && !PfStore.sort.groupSort && currentUser && !PfStore.edit.code;

  // 컬러 모드 게이지의 분모는 "지금 보이는 행들의 최대 |등락률|" — 필터/검색
  // 결과에 맞춰 매 렌더 다시 잡아야 한 화면 안의 상대 크기가 의미를 가진다.
  pfHeatSetScale(rows);
  pfHeatUpdateSummary(rows);

  tbody.innerHTML = rows.map((r, i) => {
    const weight = grandTotalMarketValue > 0 && r.marketValue !== null ? (r.marketValue / grandTotalMarketValue * 100) : 0;
    const isEditing = PfStore.edit.code === r.stock_code;
    const isCash = r.stock_code.startsWith('CASH_');
    const isRp = r.stock_code === 'CMA_RP_KRW';
    const isFutures = pfIsFuturesHolding(r);
    const isFuturesValue = ['FUTURES_BASE_KRW', 'FUTURES_PNL_KRW'].includes(r.stock_code);
    const dpsSource = r.dividend_per_share_override != null ? '직접 입력' : '자동';
    const dpsText = r.dividendPerShare === null ? '-' : _fp(r.dividendPerShare, 6);
    const isSpecialFloat = ['KRX_GOLD', 'CMA_RP_KRW', 'CRYPTO_BTC', 'CRYPTO_ETH', 'CRYPTO_USDT'].includes(r.stock_code) || isCash || isFuturesValue;
    const curTag = isFuturesValue ? '<span class="pf-stock-code" title="수량 열은 원화 평가 금액입니다. 계약 수는 선물 잔고에서 확인하세요.">평가액 · 원</span>' : isRp ? '<span class="pf-stock-code" title="수량은 최근 잔고 동기화 시점의 RP 평가액(원)입니다.">평가액 · 원</span>' : r.stock_code === 'KRX_GOLD' ? '<span class="pf-stock-code">원/g</span>' : r.cur !== 'KRW' ? `<span class="pf-stock-code">${r.cur}</span>` : '';
    const qtyStep = isSpecialFloat ? 'any' : '1';
    const qtyDecimals = r.stock_code === 'KRX_GOLD' ? 2 : isCash ? 2 : 8;
    const fmtQty = isSpecialFloat ? (v => v !== null && v !== undefined ? Number(v).toLocaleString(undefined, {minimumFractionDigits: 0, maximumFractionDigits: qtyDecimals}) : '-') : fmtNum;
    const groupOpts = PfStore.groups.map(g => `<option value="${escapeHtml(g.group_name)}"${g.group_name === pfGetGroup(r) ? ' selected' : ''}>${escapeHtml(g.group_name)}</option>`).join('');
    const targetInputValue = r.target_price_formula ?? (r.target_price ?? '');
    const targetTooltip = _targetPriceTooltip(r);
    const targetTitle = targetTooltip ? ` title="${escapeHtml(targetTooltip)}"` : '';
    const targetHelp = '숫자 또는 수식. 사용 가능: BPS, EPS, DPS, 보유지분, 본주가격, 매입가. 예: BPS*0.4+DPS*10. 기존 목표가를 비우면 -로 고정됩니다.';

    const liveDotE = QuoteManager.isLive(r.stock_code) ? '<span class="ws-live-dot" title="실시간"></span>' : '';
    const safeCode = escapeHtml(r.stock_code);
    const displayCode = escapeHtml(r.stock_code.replace(/^KRFUT_/, ''));
    const pairLongCode = pfPairLongCode(r);
    const tagHtml = _renderPortfolioRowTags(pfGetTags(r));
    const groupHtml = _renderPortfolioRowGroup(r);
    const isSaving = PfStore.edit.savingCode === r.stock_code;
    const editAttrs = isSaving ? ' disabled' : '';
    const saveAttrs = isSaving ? ' disabled aria-busy="true"' : '';
    const rowClass = isSaving ? ' class="pf-row-saving" aria-busy="true"' : '';
    const pair = pfPairRowPresentation(r, rows);
    const metadataOnly = typeof pfAccountNeedsSelection === 'function' && !!pfAccountNeedsSelection();
    const balanceAttrs = metadataOnly ? ' disabled data-balance-locked title="증권사 잔고 또는 계좌별 잔고에서 관리합니다"' : editAttrs;
    const canEditAvgPriceCurrency = !metadataOnly && pfCanEditAvgPriceCurrency(r.stock_code);
    const avgPriceCurrencyControl = canEditAvgPriceCurrency
      ? `<select class="pf-price-currency-select js-pf-edit-price-currency" id="pfEditPriceCurrency"${editAttrs}>${pfAvgPriceCurrencyOptions(r.avgPriceCurrency)}</select>`
      : `<span class="pf-price-currency-lock">${escapeHtml(r.avgPriceCurrency)}</span>`;
    const saveContent = isSaving
      ? '<span class="pf-save-spinner" aria-hidden="true"></span><span class="pf-save-label">저장중</span>'
      : '✓';
    const canDragRow = canManualDrag && (PfStore.accountId || pfPairAnchorCode(r) === r.stock_code);
    const dragHandle = canDragRow
      ? '<button type="button" class="pf-row-drag-handle js-pf-row-drag" draggable="true" title="드래그하여 순서 변경" aria-label="드래그하여 순서 변경">&#x2630;</button>'
      : (pair.marker || '<span class="pf-row-position" aria-hidden="true"></span>');
    const safeName = escapeHtml(r.stock_name);
    const signalBadgeHtml = typeof pfActionBoardBadgesForCode === 'function'
      ? pfActionBoardBadgesForCode(r.stock_code)
      : '';
    // 메모 — 기본 숨김 컬럼. 폭이 부족하면 셀 안에서 줄바꿈되도록
    // .pf-col-memo 만 white-space: normal (다른 셀은 nowrap 유지).
    // 보기 모드에서도 칸을 누르면 메모 팝오버가 열린다 (portfolio-memo.js).
    const memoText = String(r.memo || '');
    const memoAria = `${escapeHtml(r.stock_name)} 메모 ${memoText ? '편집' : '추가'}`;
    const memoCell = memoText
      ? `<button type="button" class="pf-memo-cell js-pf-memo-edit" title="${escapeHtml(memoText)}" aria-label="${memoAria}"><span class="pf-memo-text">${escapeHtml(memoText)}</span></button>`
      : `<button type="button" class="pf-memo-cell is-empty js-pf-memo-edit" aria-label="${memoAria}">+ 메모</button>`;
    // 메모 컬럼을 숨겨도(기본값·모바일 간편 모드) 종목명 옆 배지로 보고 고친다.
    const memoBadge = memoText
      ? `<button type="button" class="pf-memo-badge js-pf-memo-edit" title="${escapeHtml(memoText)}" aria-label="${memoAria}">📝</button>`
      : `<button type="button" class="pf-memo-badge is-empty js-pf-memo-edit" title="메모 추가" aria-label="${memoAria}">📝</button>`;
    const stockIdentity = `<span class="pf-stock-main"><span class="pf-stock-line"><a href="#" class="pf-stock-link js-pf-open-insight" title="${safeName}"><strong>${safeName}</strong></a><span class="pf-stock-code">${displayCode}</span>${curTag}${liveDotE}${memoBadge}${signalBadgeHtml}</span>${tagHtml}</span>`;
    const stockEditIdentity = `<span class="pf-stock-main pf-stock-edit-main"><input class="pf-edit-input pf-stock-name-edit js-pf-edit-name" id="pfEditName" value="${safeName}" type="text" maxlength="80" autocomplete="off"${editAttrs}><span class="pf-stock-line"><span class="pf-stock-code">${displayCode}</span>${curTag}${liveDotE}${signalBadgeHtml}</span>${tagHtml}</span>`;
    const heatAttrs = pfHeatRowAttrs(r);
    const changeCell = pfChangeCellHtml(r);
    // 편집 모드 그룹 셀: 숏(음수 수량) 행에는 롱숏 페어 선택 박스를 함께
    // 노출한다. 페어가 걸린 숏의 그룹은 롱을 따라가므로 그룹 select 잠금.
    let groupEditCell = `<select class="pf-group-select js-pf-group"${editAttrs}${pairLongCode ? ' disabled title="페어 롱 종목의 그룹을 따릅니다"' : ''}>${groupOpts}</select>`;
    if (r.qty < 0 && !isFuturesValue) {
      const pairOpts = ['<option value="">페어 없음</option>'].concat(
        PfStore.items
          .filter(i => i.stock_code !== r.stock_code && Number(i.quantity) > 0 && !i.stock_code.startsWith('CASH_'))
          .map(i => `<option value="${escapeHtml(i.stock_code)}"${i.stock_code === pairLongCode ? ' selected' : ''}>${escapeHtml(i.stock_name)}</option>`)
      ).join('');
      groupEditCell += `<select class="pf-pair-select js-pf-pair" title="롱숏 페어 — 묶을 롱 종목 선택"${editAttrs}>${pairOpts}</select>`;
    }
    if (isEditing) {
      const autoDps = r.trailing_dps == null ? '자동' : `자동 ${fmtNum(r.trailing_dps, { maxDecimals: 6 })}`;
      const dpsInput = (isCash || isFutures || isFuturesValue) ? dpsText
        : `<input class="pf-edit-input js-pf-edit-dps" id="pfEditDps" value="${r.dividend_per_share_override ?? ''}" type="text" inputmode="decimal" placeholder="${escapeHtml(autoDps)}" aria-label="주당 배당액 (원)" title="원화 기준. 비워 두면 자동값을 사용합니다."${editAttrs}>`;
      return `<tr data-code="${safeCode}"${rowClass}${heatAttrs}${pair.attrs}>
        <td class="pf-stock-cell pf-stock-cell-editing"><div class="pf-stock-layout">${pair.marker || '<span class="pf-row-position" aria-hidden="true"></span>'}${stockEditIdentity}</div></td>
        <td class="pf-col-group">${groupEditCell}</td>
        <td class="pf-col-num pf-col-changepct">${changeCell}</td>
        <td class="pf-col-num pf-col-change">${pfDailyAmountCellHtml(r, 'change')}</td>
        <td class="pf-col-num pf-col-curprice">${pfFmtCurrentPriceCell(r, r.price)}</td>
        <td class="pf-col-num pf-col-benchmark js-pf-bench-picker" title="벤치마크 변경">${fmtBenchmarkPct(r.benchmark_code)}<span class="pf-benchmark-name">${escapeHtml(benchmarkName(r.benchmark_code || ''))}</span></td>
        <td class="pf-col-num pf-col-invested">${r.tradingValue !== null ? fmtTradingValueKrw(r.tradingValue) : '-'}</td>
        <td class="pf-col-num pf-col-buyprice">${isFutures ? `-<input class="pf-edit-input js-pf-edit-price" id="pfEditPrice" value="${r.avgPrice}" type="hidden">` : `<span class="pf-price-edit-wrap"><input class="pf-edit-input js-pf-edit-price" id="pfEditPrice" value="${r.avgPrice}" type="number" step="any"${balanceAttrs}>${avgPriceCurrencyControl}</span>`}</td>
        <td class="pf-col-num pf-col-target"${targetTitle}>${isFutures ? '-' : `<span class="pf-target-edit-wrap"><input class="pf-edit-input js-pf-edit-target" id="pfEditTarget" value="${escapeHtml(targetInputValue)}" type="text" inputmode="decimal" placeholder="자동 또는 BPS*0.4+DPS*10" title="${escapeHtml(targetHelp)}"${editAttrs}><button type="button" class="pf-target-clear js-pf-target-clear" title="목표가 표시 안 함 (- 로 고정)"${editAttrs}>×</button></span>`}</td>
        <td class="pf-col-num pf-col-achiev"${targetTitle}>${r.achievementPct !== null ? fmtPct(r.achievementPct, false) : '-'}</td>
        <td class="pf-col-num pf-col-return">${pfPerformanceCellHtml(r, `<span class="pf-return ${returnClass(r.returnPct)}">${r.returnPct !== null ? fmtPct(r.returnPct) : '-'}</span>`, 'returnPct')}</td>
        <td class="pf-col-num pf-col-qty"><input class="pf-edit-input js-pf-edit-qty" id="pfEditQty" value="${r.qty}" type="number" step="${qtyStep}"${balanceAttrs}></td>
        <td class="pf-col-num pf-col-mktval">${r.marketValue !== null ? _fp(r.marketValue) : '-'}</td>
        <td class="pf-col-num pf-col-daypnl">${pfDailyAmountCellHtml(r, 'dailyPnl')}</td>
        <td class="pf-col-num pf-col-dps">${dpsInput}</td>
        <td class="pf-col-num pf-col-dividend">${r.dividendAmount !== null ? _fp(r.dividendAmount) : '-'}</td>
        <td class="pf-col-num pf-col-divyield">${r.dividendYield !== null ? fmtPct(r.dividendYield, false) : '-'}</td>
        <td class="pf-col-num pf-col-weight">${fmtPct(weight)}</td>
        <td class="pf-col-date"><input class="pf-edit-input js-pf-edit-created-at" id="pfEditCreatedAt" value="${r.createdAtSort || ''}" type="date"${editAttrs}></td>
        <td class="pf-col-memo"><input class="pf-edit-input pf-memo-edit js-pf-edit-memo" id="pfEditMemo" value="${escapeHtml(memoText)}" type="text" maxlength="500" placeholder="메모" autocomplete="off"${editAttrs}></td>
        <td class="pf-col-act"><div class="pf-row-actions">
          <button type="button" class="pf-row-btn save js-pf-save" title="${isSaving ? '저장 중입니다' : '저장'}"${saveAttrs}>${saveContent}</button>
          <button type="button" class="pf-row-btn cancel js-pf-cancel" title="취소"${editAttrs}>✕</button>
      </div></td>
      </tr>`;
    }
    return `<tr data-code="${safeCode}"${heatAttrs}${pair.attrs}>
      <td class="pf-stock-cell js-pf-analyze"><div class="pf-stock-layout">${dragHandle}${stockIdentity}</div></td>
      <td class="pf-col-group">${groupHtml}</td>
      <td class="pf-col-num pf-col-changepct">${changeCell}</td>
      <td class="pf-col-num pf-col-change">${pfDailyAmountCellHtml(r, 'change')}</td>
      <td class="pf-col-num pf-col-curprice">${pfFmtCurrentPriceCell(r, r.price)}</td>
      <td class="pf-col-num pf-col-benchmark" title="수정모드에서 변경">${fmtBenchmarkPct(r.benchmark_code)}<span class="pf-benchmark-name">${escapeHtml(benchmarkName(r.benchmark_code || ''))}</span></td>
      <td class="pf-col-num pf-col-invested">${r.tradingValue !== null ? fmtTradingValueKrw(r.tradingValue) : '-'}</td>
      <td class="pf-col-num pf-col-buyprice">${pfFmtAvgPriceCell(r, _fp)}</td>
      <td class="pf-col-num pf-col-target"${targetTitle}>${r.targetPrice !== null ? _fp(r.targetPrice) : '-'}</td>
      <td class="pf-col-num pf-col-achiev"${targetTitle}>${r.achievementPct !== null ? fmtPct(r.achievementPct, false) : '-'}</td>
      <td class="pf-col-num pf-col-return">${pfPerformanceCellHtml(r, `<span class="pf-return ${returnClass(r.returnPct)}">${r.returnPct !== null ? fmtPct(r.returnPct) : '-'}</span>`, 'returnPct')}</td>
      <td class="pf-col-num pf-col-qty">${fmtQty(r.qty)}</td>
      <td class="pf-col-num pf-col-mktval">${r.marketValue !== null ? _fp(r.marketValue) : '-'}</td>
      <td class="pf-col-num pf-col-daypnl">${pfDailyAmountCellHtml(r, 'dailyPnl')}</td>
      <td class="pf-col-num pf-col-dps" title="${dpsSource}">${dpsText}</td>
      <td class="pf-col-num pf-col-dividend">${r.dividendAmount !== null ? _fp(r.dividendAmount) : '-'}</td>
      <td class="pf-col-num pf-col-divyield">${r.dividendYield !== null ? fmtPct(r.dividendYield, false) : '-'}</td>
      <td class="pf-col-num pf-col-weight">${fmtPct(weight)}</td>
      <td class="pf-col-date">${r.createdAtSort || '-'}</td>
      <td class="pf-col-memo">${memoCell}</td>
      <td class="pf-col-act"><div class="pf-row-actions">
        ${!isCash && !isFuturesValue && /^[0-9][0-9A-Z]{5}$/.test(r.stock_code) && typeof pfHasOrderAccount === 'function' && pfHasOrderAccount() ? `<button type="button" class="pf-row-btn js-pf-order" title="NH 호가창에서 매수·매도 주문" aria-label="${escapeHtml(r.stock_name)} 주문">주문</button>` : ''}
        ${metadataOnly ? '<button type="button" class="pf-row-btn js-pf-account-detail">계좌별 보기</button>' : `
        ${document.getElementById('pfTradeDialog') && r.qty >= 0 && !isFuturesValue ? `<button type="button" class="pf-row-btn js-pf-trade" title="${isCash ? '다른 통화로 환전 기록' : '매수·매도 기록'}">${isCash ? '환전' : '매매'}</button>` : ''}
        <button type="button" class="pf-row-btn delete js-pf-delete" title="매도 또는 등록 삭제" aria-label="${escapeHtml(r.stock_name)} 보유분 정리">✕</button>
      `}
        <button type="button" class="pf-row-btn edit js-pf-edit" title="${metadataOnly ? '종목명·그룹·목표가·주당 배당액·벤치마크·등록일·메모 수정' : '보유 정보 수정 (현금 변동 없음)'}" aria-label="${escapeHtml(r.stock_name)} 보유 정보 편집">✎</button>
      </div></td>
    </tr>`;
  }).join('');

  // snapshot 복원 — DOM 교체 직후 편집 input 의 값/포커스/커서 복귀.
  if (_preservedEdit) {
    for (const [id, snap] of Object.entries(_preservedEdit)) {
      const el = document.getElementById(id);
      if (!el) continue;
      el.value = snap.value;
      if (snap.focused) {
        el.focus();
        try {
          if (snap.selStart !== null && snap.selEnd !== null) {
            el.setSelectionRange(snap.selStart, snap.selEnd);
          }
        } catch (e) {}
      }
    }
  }

  // Footer
  tfoot.innerHTML = `<tr>
    <td>합계</td>
    <td class="pf-col-group"></td>
    <td class="pf-col-num pf-col-changepct">${fmtChangePct(dailyReturnPct, totalDailyPnl)}</td>
    <td class="pf-col-change"></td>
    <td class="pf-col-curprice"></td>
    <td class="pf-col-benchmark"></td>
    <td class="pf-col-invested"></td>
    <td class="pf-col-num pf-col-buyprice"></td>
    <td class="pf-col-target"></td>
    <td class="pf-col-achiev"></td>
    <td class="pf-col-num pf-col-return"><span class="pf-return ${returnClass(totalReturnPct)}">${fmtPct(totalReturnPct)}</span></td>
    <td class="pf-col-qty"></td>
    <td class="pf-col-num pf-col-mktval">${_fp(totalMarketValue)}</td>
    <td class="pf-col-num pf-col-daypnl">${dailyPnlHtml()}</td>
    <td class="pf-col-dps"></td>
    <td class="pf-col-num pf-col-dividend">${totalDividend > 0 ? _fp(totalDividend) : '-'}</td>
    <td class="pf-col-num pf-col-divyield">${totalDividend > 0 && totalMarketValue > 0 ? fmtPct(totalDividend / totalMarketValue * 100, false) : '-'}</td>
    <td class="pf-col-num pf-col-weight">${fmtPct(grandTotalMarketValue > 0 ? totalMarketValue / grandTotalMarketValue * 100 : 0)}</td>
    <td class="pf-col-date"></td>
    <td class="pf-col-memo"></td>
    <td class="pf-col-act"></td>
  </tr>`;

  // Drag-and-drop uses an explicit handle so normal stock-name clicks never
  // get swallowed by the browser's native row-drag gesture.
  if (canManualDrag) {
    tbody.querySelectorAll('.js-pf-row-drag').forEach(handle => {
      handle.addEventListener('dragstart', (e) => {
        const tr = handle.closest('tr[data-code]');
        if (!tr) return;
        tr.classList.add('dragging');
        e.dataTransfer.effectAllowed = 'move';
        e.dataTransfer.setData('text/plain', tr.dataset.code);
        _pfStartRowDrag(tr.dataset.code);
      });
      handle.addEventListener('dragend', () => {
        const tr = handle.closest('tr[data-code]');
        if (!tr) return;
        tr.classList.remove('dragging');
        _pfClearPortfolioDragOver(tbody);
      });
    });
    tbody.querySelectorAll('tr[data-code]').forEach(tr => {
      tr.addEventListener('dragover', (e) => {
        e.preventDefault();
        e.dataTransfer.dropEffect = 'move';
        _pfClearPortfolioDragOver(tbody);
        if (!tr.classList.contains('dragging')) {
          const position = _pfDropPositionForEvent(e, tr);
          _pfDropMarkerRow(tr, position, tbody).classList.add(position === 'after' ? 'drag-over-after' : 'drag-over-before');
        }
      });
      tr.addEventListener('dragleave', () => _pfClearPortfolioDragOver(tbody));
      tr.addEventListener('drop', (e) => {
        e.preventDefault();
        const dropPosition = _pfDropPositionForEvent(e, tr);
        _pfClearPortfolioDragOver(tbody);
        const fromCode = e.dataTransfer.getData('text/plain');
        const toCode = tr.dataset.code;
        if (fromCode && toCode && fromCode !== toCode) pfDropRow(fromCode, toCode, dropPosition);
      });
    });
  }
  _pfApplyFocus();
  if (typeof pfRefreshPerformanceTooltip === 'function') pfRefreshPerformanceTooltip();
}

// --- /portfolio?focus=CODE 딥링크 — 보유 행으로 한 번 스크롤하고 잠시 강조한다 ---
// app-main.js 가 URL 을 읽어 pfFocusHolding 을 부른다. 목록이 아직 없으면 다음 전체 렌더를
// 기다리고, 강조 시간 안에 시세 갱신으로 행이 다시 그려지면 클래스를 다시 붙인다.
const PF_FOCUS_HIGHLIGHT_MS = 4000;
let _pfFocus = null;  // { code, until } — until 은 첫 스크롤 시각 + 강조 시간(0 = 아직 못 찾음)
let _pfFocusTimer = null;

function pfFocusHolding(code) {
  const c = String(code || '').trim().toUpperCase();
  if (!c) return;
  _pfFocus = { code: c, until: 0 };
  _pfApplyFocus();
}

function _pfClearFocus() {
  _pfFocus = null;
  clearTimeout(_pfFocusTimer);
  document.querySelectorAll('#pfBody tr.pf-row-focus').forEach(tr => tr.classList.remove('pf-row-focus'));
}

function _pfApplyFocus() {
  if (!_pfFocus) return;
  const tbody = document.getElementById('pfBody');
  const row = tbody ? [...tbody.querySelectorAll('tr[data-code]')].find(tr => tr.dataset.code === _pfFocus.code) : null;
  if (!row) {
    // 목록은 왔는데 행이 없다(보유하지 않았거나 필터로 가려짐) — 조용히 포기한다.
    if (_pfFocus.until || (PfStore.items || []).length) _pfClearFocus();
    return;
  }
  if (!_pfFocus.until) {
    _pfFocus.until = Date.now() + PF_FOCUS_HIGHLIGHT_MS;
    if (typeof row.scrollIntoView === 'function') row.scrollIntoView({ block: 'center', behavior: 'smooth' });
    clearTimeout(_pfFocusTimer);
    _pfFocusTimer = setTimeout(_pfClearFocus, PF_FOCUS_HIGHLIGHT_MS);
  }
  row.classList.add('pf-row-focus');
}

function returnClass(val) {
  if (val === null || val === undefined) return '';
  return val > 0 ? 'pf-return positive' : val < 0 ? 'pf-return negative' : '';
}

// 요약 카드 스파크라인은 그리기(_drawSparkline*)와 데이터 준비
// (_renderSummarySparklines + _spark* 결산축 헬퍼)가 모두
// static/js/portfolio-sparklines.js 로 옮겨졌다 (이 파일이 상한에 닿아서).

// 공용 숫자 포맷터(fmtNum/fmtKrw/fmtSignedKrw/fmtPct)는 utils.js 로 승격됨
// (CLAUDE.md 의 "공용 헬퍼는 utils.js" 계약과 일치). 여기엔 포트폴리오
// 상태(PfStore)에 의존하거나 이 화면 전용인 파생 포맷터만 남는다.
function fmtTradingValueKrw(n) {
  return fmtKrw(n, 2);
}

function pfFmtPortfolioValue(value, maxDecimals = 0) {
  const converted = pfFx(value);
  return PfStore.currency.unit === 'USD'
    ? '$' + Number(converted).toLocaleString(undefined, { minimumFractionDigits: 3, maximumFractionDigits: Math.max(3, maxDecimals) })
    : maxDecimals ? fmtNum(converted, { maxDecimals }) : fmtNum(Math.round(converted));
}
const _BENCHMARK_PRESETS = [
  {code: 'IDX_KOSPI', name: '코스피'},
  {code: 'IDX_KOSDAQ', name: '코스닥'},
  {code: 'IDX_SP500', name: 'S&P500'},
  {code: 'GOLD', name: '금'},
  {code: 'AGG', name: '미국 종합채권'},
  {code: 'FX_USDKRW', name: 'USD/KRW'},
];

function fmtBenchmarkPct(benchmarkCode) {
  if (!benchmarkCode) return '<span class="pf-benchmark-val">-</span>';
  const bq = PfStore.benchmarkQuotes[benchmarkCode];
  // For stock benchmarks (e.g., common stock for preferred), check regular quote cache
  if (!bq && benchmarkCode.length === 6) {
    const item = PfStore.items.find(i => i.stock_code === benchmarkCode);
    if (item && item.quote) {
      const pct = item.quote.change_pct;
      if (pct !== null && pct !== undefined) {
        const cls = pct > 0 ? 'positive' : pct < 0 ? 'negative' : '';
        return `<span class="pf-benchmark-val pf-return ${cls}">${fmtPct(pct)}</span>`;
      }
    }
  }
  if (!bq || bq.change_pct === null || bq.change_pct === undefined) return '<span class="pf-benchmark-val">-</span>';
  const pct = bq.change_pct;
  const cls = pct > 0 ? 'positive' : pct < 0 ? 'negative' : '';
  return `<span class="pf-benchmark-val pf-return ${cls}">${fmtPct(pct)}</span>`;
}

function benchmarkName(code) {
  if (!code) return '';
  let name;
  // Check if benchmark-quotes API returned a name
  const bq = PfStore.benchmarkQuotes[code];
  if (bq && bq.name && bq.name !== code) name = bq.name;
  else {
    const preset = _BENCHMARK_PRESETS.find(p => p.code === code);
    if (preset) name = preset.name;
    else {
      const item = PfStore.items.find(i => i.stock_code === code);
      name = item ? item.stock_name : code;
    }
  }
  // Truncate to 5 characters for display
  return name.length > 5 ? name.slice(0, 5) + '..' : name;
}

function fmtChangePct(pct, change) {
  if (pct === null || pct === undefined) return '-';
  const cls = pct > 0 ? 'positive' : pct < 0 ? 'negative' : '';
  return `<span class="pf-return ${cls}">${fmtPct(pct)}</span>`;
}
