// Portfolio performance tab shell, treemap, and performance data loading.
// Split from static/js/portfolio.js to keep portfolio features maintainable.
// --- Portfolio Performance Tab ---
let pfActiveTab = 'holdings';
let _performanceLoadSeq = 0;
let _pfGroupWeightHistory = [];
let _pfGroupWeightHistoryPromise = null;

function _pfSetChartMessage(ids, message) {
  ids.forEach(id => {
    const el = document.getElementById(id);
    if (!el) return;
    el.innerHTML = `<div class="pf-chart-message">${escapeHtml(message)}</div>`;
  });
}

async function _pfFetchJson(path, label) {
  try {
    return await apiFetchJson(path, { errorMessage: `${label} request failed` });
  } catch (err) {
    if (err?.status === 401) {
      const authErr = new Error('로그인 후 심층 분석 데이터를 확인할 수 있습니다.');
      authErr.status = err.status;
      throw authErr;
    }
    throw err;
  }
}

async function pfLoadGroupWeightHistory({ force = false } = {}) {
  if (!force && Array.isArray(_pfGroupWeightHistory) && _pfGroupWeightHistory.length) {
    return _pfGroupWeightHistory;
  }
  if (_pfGroupWeightHistoryPromise) return _pfGroupWeightHistoryPromise;
  _pfGroupWeightHistoryPromise = (async () => {
    const rows = await _pfFetchJson('/api/portfolio/group-weight-history', 'Group weight history');
    _pfGroupWeightHistory = Array.isArray(rows) ? rows : [];
    return _pfGroupWeightHistory;
  })().finally(() => {
    _pfGroupWeightHistoryPromise = null;
  });
  return _pfGroupWeightHistoryPromise;
}

// 심층 분석 점프 내비(index.html .pf-deep-anchors) — 스크롤 위치에 맞춰 지금 보고 있는
// 묶음만 펼치고 현재 카드를 표시한다. 링크 자체는 순수 앵커라 이 코드가 없어도 동작한다.
let _pfDeepNavBound = false;
let _pfDeepNavQueued = false;
let _pfDeepNavPinned = null;
function _pfDeepNavSync() {
  _pfDeepNavQueued = false;
  const nav = document.querySelector('#pfPerformanceTab .pf-deep-anchors');
  if (!nav || typeof pfActiveTab === 'undefined' || pfActiveTab !== 'performance') return;
  const links = [...nav.querySelectorAll('.pf-deep-anchor-link')];
  if (!links.length) return;
  const targetTop = link => {
    const target = document.getElementById((link.getAttribute('href') || '').slice(1));
    return target ? target.getBoundingClientRect().top : NaN;
  };
  // 내비 바 아래쪽을 지난 마지막 카드가 현재 카드다. 아직 아무것도 지나지 않았으면 첫 카드.
  const line = nav.getBoundingClientRect().bottom + 24;
  let current = links[0];
  links.forEach(link => {
    // A section link lands on its heading, a few pixels above its first card.
    const group = link.closest('.pf-deep-nav-group');
    const first = group.querySelector('.pf-deep-anchor-link') === link;
    const target = first ? group.querySelector('.pf-deep-nav-section') : link;
    if (targetTop(target || link) <= line) current = link;
  });
  // 방금 누른 대상이 화면에는 보이는데 기준선까지 못 올라온 경우(페이지 끝이라 더 못 내려감)에는
  // 누른 쪽을 현재로 둔다. 기준선을 지나거나 화면 밖으로 나가면 다시 위치로 판단한다.
  if (_pfDeepNavPinned) {
    const top = targetTop(_pfDeepNavPinned);
    const pinned = _pfDeepNavPinned.classList.contains('pf-deep-anchor-link')
      ? _pfDeepNavPinned
      : _pfDeepNavPinned.parentElement.querySelector('.pf-deep-anchor-link');
    if (pinned && top > line && top < window.innerHeight) current = pinned;
    else _pfDeepNavPinned = null;
  }
  links.forEach(link => {
    const active = link === current;
    link.classList.toggle('is-active', active);
    if (active) link.setAttribute('aria-current', 'true');
    else link.removeAttribute('aria-current');
  });
  const group = current.closest('.pf-deep-nav-group');
  const changed = group && !group.classList.contains('is-active');
  nav.querySelectorAll('.pf-deep-nav-group').forEach(el => el.classList.toggle('is-active', el === group));
  nav.classList.add('is-spy');
  // 좁은 화면에서는 바가 가로로 넘친다. 묶음이 바뀌면 그 캡슐을 왼쪽으로 당겨 온다.
  if (changed && nav.scrollWidth > nav.clientWidth) nav.scrollLeft = Math.max(0, group.offsetLeft - 8);
}
function pfInitDeepNav() {
  if (!_pfDeepNavBound) {
    _pfDeepNavBound = true;
    const queue = () => {
      if (_pfDeepNavQueued) return;
      _pfDeepNavQueued = true;
      (typeof requestAnimationFrame === 'function' ? requestAnimationFrame : callback => setTimeout(callback, 16))(_pfDeepNavSync);
    };
    // 스크롤 컨테이너가 화면 크기에 따라 달라서(창 또는 본문 영역) 캡처 단계에서 한 번에 받는다.
    document.addEventListener('scroll', queue, { capture: true, passive: true });
    window.addEventListener('resize', queue, { passive: true });
    // 폰에서 점프 직후 위쪽 차트가 늦게 커지면 선택한 카드가 화면 밖으로 밀린다.
    // 사용자가 다른 곳으로 이동하기 전까지만 같은 위치를 유지한다.
    let landing = null;
    const release = () => { landing = null; };
    for (const type of ['pointerdown', 'wheel', 'keydown', 'resize']) {
      window.addEventListener(type, release, { passive: true, capture: true });
    }
    if (typeof ResizeObserver === 'function') {
      const resize = new ResizeObserver(() => {
        if (landing && (pfActiveTab !== 'performance' || window.scrollY !== landing.scrollY)) release();
        if (landing && Math.abs(landing.target.getBoundingClientRect().top - landing.top) > 1) {
          landing.target.scrollIntoView({ block: 'start' });
          landing.scrollY = window.scrollY;
          landing.top = landing.target.getBoundingClientRect().top;
        }
        queue();
      });
      document.querySelectorAll('#pfPerformanceTab .pf-deep-section').forEach(el => resize.observe(el));
    }
    document.addEventListener('click', event => {
      const link = event.target && event.target.closest ? event.target.closest('.pf-deep-anchors a[href^="#"]') : null;
      if (!link || event.defaultPrevented || event.ctrlKey || event.metaKey || event.altKey || event.shiftKey) return;
      // 로그인 직후 모바일의 기본 경로는 / 이다. 해시 변경으로 popstate가
      // 메인 화면을 다시 열지 않도록 이 탭 안에서는 문서 위치만 바꾼다.
      const target = document.getElementById(link.hash.slice(1));
      if (target && typeof _pfIsSimpleModeViewport === 'function' && _pfIsSimpleModeViewport()) {
        event.preventDefault();
        target.scrollIntoView({block:'start'});
        landing = { target, scrollY: window.scrollY, top: target.getBoundingClientRect().top };
      }
      _pfDeepNavPinned = link;
      queue();
    });
  }
  _pfDeepNavSync();
}

let _pfTabRequestId = 0;
function pfSwitchTab(tab) {
  const requestId = ++_pfTabRequestId;
  if (!['holdings', 'performance', 'household'].includes(tab)) tab = 'holdings';
  const feature = `portfolio-${tab}`;
  if (typeof featureScriptsReady === 'function' && !featureScriptsReady(feature)) {
    return loadFeatureScripts(feature).then(() => {
      if (requestId === _pfTabRequestId) return pfSwitchTab(tab);
    }).catch(error => reportApiError(error, '포트폴리오 화면 불러오기'));
  }
  const changedTab = pfActiveTab !== tab;
  pfActiveTab = tab;
  document.querySelectorAll('.pf-tab').forEach(btn => {
    const active = btn.dataset.tab === tab;
    btn.classList.toggle('active', active);
    btn.setAttribute('aria-selected', active ? 'true' : 'false');
  });
  const holdingsTab = document.getElementById('pfHoldingsTab');
  const performanceTab = document.getElementById('pfPerformanceTab');
  const householdTab = document.getElementById('pfHouseholdTab');
  holdingsTab.style.display = tab === 'holdings' ? '' : 'none';
  performanceTab.style.display = tab === 'performance' ? '' : 'none';
  if (householdTab) householdTab.style.display = tab === 'household' ? '' : 'none';
  const portfolioView = document.getElementById('portfolioView');
  if (portfolioView) {
    portfolioView.classList.toggle('pf-household-active', tab === 'household');
    portfolioView.dataset.section = tab;
    if (changedTab && typeof _pfIsSimpleModeViewport === 'function' && _pfIsSimpleModeViewport() && window.scrollY) {
      window.scrollTo(0, 0);
    }
  }
  // 표가 다시 보이면 가로 스크롤과 머리행 위치를 갱신한다.
  if (tab === 'holdings' && typeof pfScheduleTableHeader === 'function') {
    pfScheduleTableHeader();
  }
  const activeEl = tab === 'holdings' ? holdingsTab : tab === 'performance' ? performanceTab : householdTab;
  if (!activeEl) return;
  activeEl.classList.remove('fade-in');
  void activeEl.offsetWidth;
  activeEl.classList.add('fade-in');
  if (tab !== 'performance') _performanceLoadSeq += 1;
  if (tab === 'performance') {
    pfInitDeepNav();
    loadPerformanceData();
    if (typeof pfLoadAttribution === 'function') pfLoadAttribution();
    // 실현손익·세금 추정 카드 동일 패턴(portfolio-tax.js).
    if (typeof pfLoadTaxPanel === 'function') pfLoadTaxPanel();
    if (typeof pfLoadTheses === 'function') pfLoadTheses();
    _loadAiModels();
    // 기간 투자 보고서 카드도 성과 탭에서만 lazy 로드(portfolio-reports.js).
    if (typeof pfLoadPeriodReportsPanel === 'function') pfLoadPeriodReportsPanel();
    // 리스크 카드도 성과 탭이 보일 때만 lazy 로드(portfolio-risk.js).
    if (typeof pfLoadRiskPanel === 'function') pfLoadRiskPanel();
    // X-Ray 카드 동일 패턴(portfolio-exposure.js).
    if (typeof pfLoadExposurePanel === 'function') pfLoadExposurePanel();
    // 리밸런싱 카드 동일 패턴(portfolio-rebalance.js).
    if (typeof pfLoadRebalancePanel === 'function') pfLoadRebalancePanel();
    // 배당 캘린더 카드 동일 패턴(portfolio-dividends-calendar.js).
    if (typeof pfLoadDividendCalendarPanel === 'function') pfLoadDividendCalendarPanel();
    // 투자 일지 카드 동일 패턴(portfolio-journal.js).
    if (typeof pfLoadJournalPanel === 'function') pfLoadJournalPanel();
    // 유령 포트폴리오 · 매도 후 추적 카드 동일 패턴(portfolio-ghost.js).
    if (typeof pfLoadGhostPanel === 'function') pfLoadGhostPanel();
  } else if (tab === 'household' && typeof pfLoadHouseholdAssets === 'function') {
    pfLoadHouseholdAssets();
  }
}

// 영역지도 팝업 — 기존에는 보유종목 탭 안에서 테이블/영역지도 토글 뷰로
// 존재했으나, 영역지도만 단독으로 보면 썰렁해 보이고 테이블과 전환하며
// 보는 니즈도 낮아 모달로 전환. ESC / backdrop / ✕ 모두 닫기 지원.
function pfOpenTreemap() {
  const modal = document.getElementById('pfTreemapModal');
  if (!modal) return;
  openManagedModal(modal, {
    initialFocus: '.pf-modal-close',
    onEscape: pfCloseTreemap,
  });
  // ECharts 는 컨테이너가 화면에 보여진 뒤 init/resize 해야 크기를 맞게
  // 측정함. display 전환 → 레이아웃 확정 → 측정 순서 보장 위해 두 번째
  // rAF 에서 렌더 (첫 rAF 는 style flush, 두 번째에 실제 크기가 확정).
  requestAnimationFrame(() => {
    requestAnimationFrame(() => {
      if (!USE_UPLOT) renderTreemap();
    });
  });
}

function pfCloseTreemap() {
  const modal = document.getElementById('pfTreemapModal');
  if (!modal) return;
  closeManagedModal(modal);
  // ECharts 인스턴스 해제 — 다음 open 에서 다시 그림. 메모리 관리 겸
  // 닫은 뒤 브라우저 창 리사이즈 때 hidden 컨테이너에 대고 resize 가
  // 호출되지 않도록. ResizeObserver 도 함께 해제.
  if (_treemapInstance) { _treemapInstance.dispose(); _treemapInstance = null; }
  if (_treemapResizeObserver) { _treemapResizeObserver.disconnect(); _treemapResizeObserver = null; }
}

async function loadPerformanceData() {
  const loadSeq = ++_performanceLoadSeq;
  const cachedNav = Array.isArray(PfStore.navHistory) && PfStore.navHistory.length ? PfStore.navHistory : null;
  const cachedGroup = Array.isArray(_pfGroupWeightHistory) && _pfGroupWeightHistory.length ? _pfGroupWeightHistory : null;
  const navPromise = typeof pfLoadNavHistory === 'function'
    ? pfLoadNavHistory()
    : _pfFetchJson('/api/portfolio/nav-history', 'NAV history');
  const cashflowPromise = _pfFetchJson('/api/portfolio/cashflows', 'Cashflow history').catch(err => {
    if (err?.status !== 401) console.warn(err);
    return [];
  });
  void cashflowPromise.then(cfData => {
    if (loadSeq !== _performanceLoadSeq) return;
    renderCashflows(cfData, cachedNav || PfStore.navHistory || _navChartData);
  });
  const groupPromise = pfLoadGroupWeightHistory().catch(err => {
    if (err?.status !== 401) console.warn(err);
    return [];
  });
  try {
    if (cachedNav) {
      renderNavReturns(cachedNav);
      await Promise.all([
        renderNavChart(cachedNav),
        renderValueChart(cachedNav),
      ]);
    } else {
      _pfSetChartMessage(['pfNavChart', 'pfValueChart'], '심층 분석 데이터를 불러오는 중입니다...');
    }

    if (cachedGroup) {
      await renderGroupWeightChart(cachedGroup);
    } else {
      _pfSetChartMessage(['pfGroupWeightChart'], '그룹 비중 데이터를 불러오는 중입니다...');
    }

    void groupPromise.then(async groupWeightData => {
      if (loadSeq !== _performanceLoadSeq) return;
      await renderGroupWeightChart(groupWeightData);
    });

    const navData = await navPromise;
    if (loadSeq !== _performanceLoadSeq) return;
    if (!cachedNav || navData !== cachedNav) {
      renderNavReturns(navData);
      await Promise.all([
        renderNavChart(navData),
        renderValueChart(navData),
      ]);
    }

    const cfData = await cashflowPromise;
    if (loadSeq !== _performanceLoadSeq) return;
    renderCashflows(cfData, navData);

  } catch (e) {
    if (e?.status !== 401) console.warn(e);
    const message = e?.message || '심층 분석 그래프를 불러오지 못했습니다.';
    if (loadSeq !== _performanceLoadSeq) return;
    _pfSetChartMessage(['pfNavChart', 'pfValueChart'], message);
    if (e?.status !== 401 && typeof showToast === 'function') showToast(message, 'error');
  }
}

let _treemapInstance = null;
// 모달 open 시점에 flex 레이아웃이 아직 확정 안 돼 container height 가
// 0 에 가까운 상태로 echarts.init 이 불리면 treemap 이 상단 일부에만
// 그려지는 증상이 있음. ResizeObserver 로 container 크기 변화를 잡아
// 자동 ec.resize() 해주면 레이아웃 확정 순간 바로 교정된다.
let _treemapResizeObserver = null;

async function renderTreemap() {
  const container = document.getElementById('pfTreemap');
  if (!container) return;
  if (_treemapInstance) { _treemapInstance.dispose(); _treemapInstance = null; }
  if (_treemapResizeObserver) { _treemapResizeObserver.disconnect(); _treemapResizeObserver = null; }

  // ECharts required for treemap
  if (typeof echarts === 'undefined') {
    await new Promise((resolve, reject) => {
      const s = document.createElement('script');
      s.src = 'https://cdn.jsdelivr.net/npm/echarts@5.6.0/dist/echarts.min.js';
      s.onload = resolve;
      s.onerror = reject;
      document.head.appendChild(s);
    });
  }

  // Wait one frame for container layout
  await new Promise(r => requestAnimationFrame(r));

  if (!PfStore.items.length) {
    container.innerHTML = '<div class="pf-chart-message">포트폴리오가 비어 있습니다.</div>';
    return;
  }

  const isDark = isDarkTheme();

  // Build treemap data grouped by pfGetGroup (exclude negative qty)
  const groups = {};
  PfStore.items.forEach(item => {
    if (item.quantity <= 0) return;
    const gn = pfGetGroup(item);
    if (!groups[gn]) groups[gn] = [];
    const q = item.quote || {};
    const price = quotePriceOrNull(q);
    const qty = item.quantity;
    const mv = price !== null ? qty * price : qty * pfAvgPriceKrw(item);
    if (mv <= 0) return;
    const changePct = price !== null ? (q.change_pct ?? null) : null;
    groups[gn].push({
      name: item.stock_name,
      value: mv,
      changePct,
      code: item.stock_code,
    });
  });

  // Map changePct to color: blue(-) → gray(0) → red(+)
  function _pctToColor(pct) {
    if (pct === null || pct === undefined) return isDark ? '#475569' : '#9ca3af';
    const clamped = Math.max(-5, Math.min(5, pct));
    const t = (clamped + 5) / 10; // 0~1
    let r, g, b;
    if (t < 0.5) {
      const s = t / 0.5;
      r = Math.round(37 + (148 - 37) * s);
      g = Math.round(99 + (163 - 99) * s);
      b = Math.round(235 + (184 - 235) * s);
    } else {
      const s = (t - 0.5) / 0.5;
      r = Math.round(148 + (220 - 148) * s);
      g = Math.round(163 + (38 - 163) * s);
      b = Math.round(184 + (38 - 184) * s);
    }
    return `rgb(${r},${g},${b})`;
  }

  // Compute grand total for weight %
  let grandTotal = 0;
  Object.values(groups).forEach(items => items.forEach(it => { grandTotal += it.value; }));

  // Muted color for group header based on changePct
  function _pctToHeaderColor(pct) {
    if (pct === null || pct === undefined) return isDark ? '#1e293b' : '#f3f4f6';
    const clamped = Math.max(-3, Math.min(3, pct));
    const abs = Math.abs(clamped) / 3; // 0~1
    if (clamped < 0) {
      // Blue tint
      return isDark
        ? `rgba(37,99,235,${0.08 + abs * 0.2})`
        : `rgba(37,99,235,${0.04 + abs * 0.12})`;
    } else {
      // Red tint
      return isDark
        ? `rgba(220,38,38,${0.08 + abs * 0.2})`
        : `rgba(220,38,38,${0.04 + abs * 0.12})`;
    }
  }

  function _pctToHeaderTextColor(pct) {
    if (pct === null || pct === undefined) return isDark ? '#94a3b8' : '#6b7280';
    if (pct < 0) return isDark ? '#93c5fd' : '#2563eb';
    if (pct > 0) return isDark ? '#fca5a5' : '#dc2626';
    return isDark ? '#94a3b8' : '#6b7280';
  }

  const treeData = Object.entries(groups).map(([gn, items]) => {
    // Group-level weighted daily change
    const grpTotal = items.reduce((s, it) => s + it.value, 0);
    let grpChangePct = null;
    const withPct = items.filter(it => it.changePct !== null);
    if (withPct.length > 0 && grpTotal > 0) {
      grpChangePct = withPct.reduce((s, it) => s + (it.changePct * it.value), 0) / grpTotal;
    }
    const grpWeight = grandTotal > 0 ? (grpTotal / grandTotal * 100) : 0;

    return {
      name: gn,
      changePct: grpChangePct,
      weight: grpWeight,
      itemStyle: { color: _pctToHeaderColor(grpChangePct), borderColor: 'transparent' },
      upperLabel: {
        color: _pctToHeaderTextColor(grpChangePct),
        backgroundColor: _pctToHeaderColor(grpChangePct),
      },
      children: items.map(it => ({
        name: it.name,
        value: it.value,
        changePct: it.changePct,
        weight: grandTotal > 0 ? (it.value / grandTotal * 100) : 0,
        code: it.code,
        itemStyle: { color: _pctToColor(it.changePct) },
      })),
    };
  });

  const ec = echarts.init(container);
  _treemapInstance = ec;

  // Container 가 flex 레이아웃 완료 전이라 처음 init 크기가 잘못
  // 잡혔더라도, ResizeObserver 가 실제 확정 크기를 감지해 즉시 resize.
  // 모달 open 시 '위쪽 반만 그려지는' 증상의 근본 대책.
  if (typeof ResizeObserver !== 'undefined') {
    const ro = new ResizeObserver(() => {
      if (_treemapInstance) _treemapInstance.resize();
    });
    ro.observe(container);
    _treemapResizeObserver = ro;
  }

  ec.setOption({
    tooltip: {
      formatter(info) {
        const d = info.data;
        const cpStr = fmtPct(d.changePct);
        const wStr = d.weight !== undefined ? d.weight.toFixed(1) + '%' : '';
        const val = Number(info.value).toLocaleString();
        return `<strong>${escapeHtml(info.name)}</strong><br/>평가: ${val}<br/>비중: ${wStr}<br/>일간: ${cpStr}`;
      },
    },
    series: [{
      type: 'treemap',
      left: 0, right: 0, top: 0, bottom: 0,
      roam: false,
      nodeClick: false,
      breadcrumb: { show: false },
      itemStyle: {
        borderColor: isDark ? '#334155' : '#e5e7eb',
        borderWidth: 1,
      },
      upperLabel: { show: false },
      levels: [
        {
          // Level 0: root — hide upperLabel
          upperLabel: { show: false },
          itemStyle: { borderWidth: 0 },
        },
        {
          // Level 1: group — header tinted by performance
          itemStyle: {
            borderColor: isDark ? '#475569' : '#d1d5db',
            borderWidth: 2,
          },
          upperLabel: {
            show: true,
            height: 22,
            fontSize: 11,
            fontWeight: 600,
            padding: [2, 8],
            formatter(params) {
              const d = params.data;
              const wStr = d.weight !== undefined ? ` (${d.weight.toFixed(1)}%)` : '';
              if (d.changePct === null || d.changePct === undefined) return params.name + wStr;
              return `${params.name}  ${_fmtPct(d.changePct)}${wStr}`;
            },
          },
        },
        {
          // Stock level
          itemStyle: {
            borderColor: isDark ? 'rgba(255,255,255,0.08)' : 'rgba(255,255,255,0.6)',
            borderWidth: 1,
          },
          label: {
            show: true,
            formatter(params) {
              const cp = params.data.changePct;
              const cpStr = cp !== null && cp !== undefined ? (cp > 0 ? '+' : '') + cp.toFixed(2) + '%' : '';
              return `{name|${params.name}}\n{pct|${cpStr}}`;
            },
            rich: {
              name: { fontSize: 11, fontWeight: 600, color: '#fff', lineHeight: 16 },
              pct: { fontSize: 10, color: 'rgba(255,255,255,0.8)', lineHeight: 14 },
            },
          },
        },
      ],
      data: treeData,
    }],
  });
}
