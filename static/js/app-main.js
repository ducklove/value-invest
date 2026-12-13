// --- Quote subscription management ---
function _updateQuoteSubscriptions() {
  const requested = { portfolio: [], benchmark: [], sidebar: [], analysis: [] };
  PfStore.items.forEach(item => {
    requested.portfolio.push(item.stock_code);
    if (item.benchmark_code) requested.benchmark.push(item.benchmark_code);
  });
  recentListItems.forEach(item => requested.sidebar.push(item.stock_code));
  if (activeStockCode) requested.analysis.push(activeStockCode);
  QuoteManager.updateSubscriptions(requested);
}

let _pfQuotePaintQueued = false;
let _pfDeferredRenderTimer = null;
let _pfSummaryRenderQueued = false;
const _pfQuoteQueuedCodes = new Set();
const _pfBenchmarkQueuedCodes = new Set();
const _pfFlashQueuedCodes = new Set();

function _schedulePortfolioDeferredRender(delay = 1200) {
  if (PfStore.edit.code) return;
  if (_pfDeferredRenderTimer) return;
  _pfDeferredRenderTimer = setTimeout(() => {
    _pfDeferredRenderTimer = null;
    if (typeof _pfIsPointerInteractionActive === 'function' && _pfIsPointerInteractionActive()) {
      _schedulePortfolioDeferredRender(350);
      return;
    }
    renderPortfolio();
  }, delay);
}

function _queuePortfolioSummaryRender() {
  if (_pfSummaryRenderQueued) return;
  _pfSummaryRenderQueued = true;
  requestAnimationFrame(() => {
    _pfSummaryRenderQueued = false;
    if (PfStore.activeView === 'portfolio' && typeof renderPortfolio === 'function') {
      renderPortfolio({ summaryOnly: true });
    }
  });
}

function _paintPortfolioQuoteUpdates() {
  _pfQuotePaintQueued = false;
  const rowCodes = [..._pfQuoteQueuedCodes];
  const benchmarkCodes = [..._pfBenchmarkQueuedCodes];
  _pfQuoteQueuedCodes.clear();
  _pfBenchmarkQueuedCodes.clear();

  rowCodes.forEach(rowCode => {
    updatePortfolioRowQuote(rowCode, _pfFlashQueuedCodes.has(rowCode));
  });
  benchmarkCodes.forEach(updatePortfolioBenchmarkCells);
  _pfFlashQueuedCodes.clear();
  _queuePortfolioSummaryRender();
  _schedulePortfolioDeferredRender();
}

function _queuePortfolioQuotePaint() {
  if (PfStore.edit.code || _pfQuotePaintQueued) return;
  _pfQuotePaintQueued = true;
  requestAnimationFrame(_paintPortfolioQuoteUpdates);
}

QuoteManager.onQuote = function(code, q) {
  const usableQuote = quoteIsUsable(q);
  // 1) 분석 뷰 활성 종목
  if (code === activeStockCode && usableQuote) {
    const nextQuote = mergeQuoteSnapshot(activeQuoteSnapshot, q);
    const accepted = quoteSnapshotDisplayChanged(activeQuoteSnapshot, nextQuote);
    activeQuoteSnapshot = nextQuote;
    if (accepted) {
      renderQuoteSnapshot({
        date: activeQuoteSnapshot.date, price: activeQuoteSnapshot.price, previous_close: activeQuoteSnapshot.previous_close,
        change: activeQuoteSnapshot.change, change_pct: activeQuoteSnapshot.change_pct,
      }, activeIndicators);
      if (typeof analysisPositionRefreshPrice === 'function') analysisPositionRefreshPrice();
      flashEl(document.getElementById('quoteSummary'));
    }
  }
  // 2) 포트폴리오 종목. 가격이 실제 변경된 경우에만 flash 대상에 추가 —
  //    tick 수신 자체로 flash 하면 거래 활발한 종목이 계속 번쩍거려 거슬림.
  const pfItem = PfStore.items.find(i => i.stock_code === code);
  let pfQuoteAccepted = false;
  if (pfItem && usableQuote) {
    const prevPrice = quotePriceOrNull(pfItem.quote);
    const nextQuote = mergeQuoteSnapshot(pfItem.quote, q);
    pfQuoteAccepted = quoteSnapshotDisplayChanged(pfItem.quote, nextQuote);
    if (pfQuoteAccepted) {
      pfItem.quote = nextQuote;
      if (prevPrice !== quotePriceOrNull(pfItem.quote)) _pfFlashQueuedCodes.add(code);
      _pfQuoteQueuedCodes.add(code);
    }
  }
  const isBenchmark = PfStore.items.some(i => i.benchmark_code === code);
  if (isBenchmark && q.change_pct != null && q._stale !== true) {
    PfStore.benchmarkQuotes[code] = { ...(PfStore.benchmarkQuotes[code] || {}), change_pct: q.change_pct };
    _pfBenchmarkQueuedCodes.add(code);
  }
  if (pfQuoteAccepted || (isBenchmark && q._stale !== true)) {
    _queuePortfolioQuotePaint();
  }
  // 3) 사이드바
  const sbItem = recentListItems.find(i => i.stock_code === code);
  if (sbItem && usableQuote) {
    const nextQuote = mergeQuoteSnapshot(sbItem.quote_snapshot, {
      date: q.date, price: q.price, previous_close: q.previous_close,
      change: q.change, change_pct: q.change_pct, source: q.source,
      ts: q.ts, fetched_at: q.fetched_at,
    });
    if (quoteSnapshotDisplayChanged(sbItem.quote_snapshot, nextQuote)) {
      sbItem.quote_snapshot = nextQuote;
      const wrapper = document.querySelector(`#recentList .sidebar-item[data-code="${code}"]`);
      if (wrapper) {
        const sq = sbItem.quote_snapshot || {};
        const priceEl = wrapper.querySelector('.quote-price');
        const changeEl = wrapper.querySelector('.quote-change');
        if (priceEl) priceEl.textContent = Number(sq.price).toLocaleString();
        if (changeEl) {
          const change = Number(sq.change || 0);
          changeEl.classList.remove('up', 'down', 'flat');
          changeEl.classList.add(change > 0 ? 'up' : change < 0 ? 'down' : 'flat');
          if (sq.change_pct != null) {
            changeEl.textContent = `${change > 0 ? '+' : ''}${Number(sq.change_pct).toFixed(2)}%`;
          }
        }
        // live dot
        const nameEl = wrapper.querySelector('.name');
        if (nameEl) {
          const dot = nameEl.querySelector('.ws-live-dot');
          if (QuoteManager.isLive(code) && !dot) {
            const d = document.createElement('span');
            d.className = 'ws-live-dot'; d.title = '실시간';
            nameEl.appendChild(d);
          } else if (!QuoteManager.isLive(code) && dot) { dot.remove(); }
        }
      }
    }
  }
};

QuoteManager.onIndicators = function(data) {
  if (typeof _mbApplyIndicators === 'function') _mbApplyIndicators(data);
  if (typeof _mdApplyIndicators === 'function') _mdApplyIndicators(data);
  const benchmarks = {KOSPI:'IDX_KOSPI',KOSDAQ:'IDX_KOSDAQ',USD_KRW:'FX_USDKRW',EUR_KRW:'FX_EURKRW',JPY_KRW:'FX_JPYKRW',CNY_KRW:'FX_CNYKRW'};
  for (const [code, row] of Object.entries(data || {})) {
    if (row._stale) continue;
    const benchmark = benchmarks[code];
    const magnitude = row.change_pct ? Number(String(row.change_pct).replace(/[%+,]/g, '')) : NaN;
    if (benchmark && Number.isFinite(magnitude)) {
      PfStore.benchmarkQuotes[benchmark] = {...(PfStore.benchmarkQuotes[benchmark] || {}), change_pct:(row.direction === 'down' ? -1 : 1) * Math.abs(magnitude), as_of:row.as_of, _stale:false};
      if (PfStore.items.some(item => item.benchmark_code === benchmark)) {
        _pfBenchmarkQueuedCodes.add(benchmark);
        _queuePortfolioQuotePaint();
      }
    }
    if (/^(USD|EUR|JPY|CNY|AUD|VND)_KRW$/.test(code)) {
      const currency = code.slice(0,3);
      const unit = ['JPY','VND'].includes(currency) ? 100 : 1;
      const price = Number(String(row.value || '').replace(/,/g,'')) / unit;
      if (!Number.isFinite(price) || price <= 0) continue;
      if (currency === 'USD') PfStore.currency.fxRate = price;
      const change = row.change ? Number(String(row.change).replace(/,/g,'')) / unit * (row.direction === 'down' ? -1 : row.direction === 'up' ? 1 : 0) : undefined;
      QuoteManager.onQuote?.(`CASH_${currency}`, {price,change,change_pct:Number.isFinite(magnitude) ? (row.direction === 'down' ? -1 : 1) * Math.abs(magnitude) : undefined,
        previous_close:Number.isFinite(change) ? price-change : undefined, as_of:row.as_of, source:'fx_quote', date:row.as_of?.slice(0,10)});
    }
  }
};

// 한 목록을 공유해 관심 해제, 실시간 시세와 화면 회전 후에도 같은 상태를 쓴다.
function initPhoneNavigation() {
  const phone = window.matchMedia('(max-width: 760px)');
  const list = document.getElementById('recentList');
  const tabs = document.getElementById('sidebarTabs');
  const sidebar = list?.parentElement;
  const search = document.getElementById('phoneSearchList');
  const coverage = document.getElementById('coverageNote');
  const moveList = () => {
    const anchor = document.getElementById(phone.matches ? 'analysisPositionStrip' : 'stock360Panel');
    if (anchor && coverage) anchor.before(coverage);
    if (sidebar && search && tabs) (phone.matches ? search : sidebar).append(tabs, list);
  };
  moveList();
  phone.addEventListener('change', moveList);

  // 고정 메뉴의 실제 위치를 기준으로 계산한다. 알림 창에서는 창 내부만 움직인다.
  // 주소에 해시를 붙이면 앱의 popstate 경로 복원이 실행되므로 URL은 유지한다.
  for (const nav of document.querySelectorAll('.phone-sections')) {
    const pane = nav.closest('.pf-modal-body');
    const root = pane || nav.parentElement;
    const scroller = pane || window;
    const buttons = [...nav.querySelectorAll('[data-jump]')];
    const targetOf = button => [...root.querySelectorAll(button.dataset.jump)]
      .find(el => el.getBoundingClientRect().height > 0);
    let frame = 0;
    let requested;
    const refresh = () => {
      frame = 0;
      if (!phone.matches || !root.getClientRects().length) return;
      const limit = nav.getBoundingClientRect().bottom + 12;
      let current;
      for (const button of buttons) {
        const target = targetOf(button);
        button.hidden = !target;
        if (target && (!current || target.getBoundingClientRect().top <= limit)) current = button;
      }
      // 페이지 끝에서는 짧은 여러 섹션이 동시에 보이므로 탭한 위치를 유지한다.
      const page = pane || document.scrollingElement;
      const atEnd = page.scrollHeight - page.scrollTop <= page.clientHeight + 2;
      if (atEnd && requested && !requested.hidden) current = requested;
      else requested = null;
      for (const button of buttons) {
        if (button === current) button.setAttribute('aria-current', 'location');
        else button.removeAttribute('aria-current');
      }
    };
    const schedule = () => {
      if (!frame && phone.matches) frame = requestAnimationFrame(refresh);
    };
    nav.addEventListener('click', event => {
      const button = event.target.closest('[data-jump]');
      const target = button && targetOf(button);
      if (!target) return;
      if (target.tagName === 'DETAILS') target.open = true;
      requested = button;
      const top = target.getBoundingClientRect().top - (pane?.getBoundingClientRect().top || 0);
      scroller.scrollBy(0, Math.round(top - nav.offsetHeight - 6));
      schedule();
    });
    scroller.addEventListener('scroll', schedule, { passive: true });
    phone.addEventListener('change', schedule);
    // 지연 로딩, 차트 리사이즈, 화면 전환으로 바뀐 섹션 위치를 갱신한다.
    const observer = new ResizeObserver(schedule);
    observer.observe(root);
    // 모달은 최대 높이에 도달하면 본문 크기만 바뀐다.
    if (pane) for (const section of pane.querySelectorAll('.pf-alert-section')) observer.observe(section);
  }
}

// Init
async function initApp() {
  if (document.querySelector('.phone-sections')) initPhoneNavigation();
  // 브라우저의 스크롤 위치 복원을 끈다 — 모바일에서 새로고침/재방문 시 이전 스크롤
  // 위치(아래로 내려간 상태)로 복원돼 포트폴리오가 중간부터 보이는 문제를 막는다.
  if ('scrollRestoration' in history) {
    try { history.scrollRestoration = 'manual'; } catch (e) {}
  }
  await initAuth();
  // 외부 사이트에서 특정 탭·종목으로 바로 연결 가능하도록 URL 을 해석.
  //   /analysis?code=005930  → 분석 탭 + 005930 자동 분석
  //   /portfolio             → 포트폴리오 탭
  //   /labs, /tools          → 도구 허브 (국민연금·스크리너·인사이트 보드 카드)
  //   /nps                   → 도구 허브의 국민연금 대시보드 (직접 URL, 메인 탭 아님)
  //   /insights              → 도구 허브의 인사이트 보드 (직접 URL, 실험)
  //   /screener              → 도구 허브의 밸류 스크리너 (직접 URL)
  //   /opportunities         → 도구 허브의 기회 보드 (직접 URL)
  //   /?code=005930          → (기존 호환) 분석 탭 + 자동 분석
  //   /portfolio?focus=005930 → 포트폴리오 탭 + 그 보유 행으로 스크롤·강조
  //   /bonds?view=fx         → 채권·금리 화면의 해당 bond-mate 탭 (market-bond-mate.js)
  // 서버가 이 path 들을 모두 index.html 로 서빙하므로 SPA 진입 후
  // pathname 만 보고 탭을 정하면 됨.
  const params = new URLSearchParams(window.location.search);
  const code = params.get('code');
  const path = window.location.pathname.replace(/\/+$/, '') || '/';
  // 경로 ↔ 뷰 매핑은 portfolio-shell.js 의 PF_PATH_TO_VIEW 하나를 공유한다
  // (switchView 의 history.pushState 도 같은 표의 역방향을 쓴다).
  const viewFromPath = PF_PATH_TO_VIEW[path];
  // 최초 진입 시점의 라우팅은 브라우저가 이미 이 URL에 있으므로 history 를 다시 쓰지 않는다
  // (안 그러면 code= 같은 쿼리가 pushState 로 지워지거나 새로고침마다 히스토리가 쌓인다).
  if (viewFromPath) {
    switchView(viewFromPath, { skipHistory: true });
  }
  if (code) {
    // code 가 있으면 분석 대상. path 와 무관하게 분석 탭으로 이동해
    // 종목을 로드 — '/portfolio?code=...' 같은 조합도 자연스럽게 동작.
    switchView('analysis', { skipHistory: true });
    analyzeStock(code.trim());
  } else if (!viewFromPath && currentUser && window.innerWidth <= 900) {
    // Mobile + logged in → default to portfolio (경로가 명시된 경우
    // 이 기본값은 덮지 않음).
    switchView('portfolio', { skipHistory: true });
  } else if (!viewFromPath) {
    // 기본 주소도 화면 진입을 실행해야 투자정보 데이터 로딩이 시작된다.
    switchView('investing', { skipHistory: true });
  }
  if (!code && viewFromPath) _applyViewDeepLink(viewFromPath, params);
  // 모바일 첫 진입은 최상단에서 — 포트폴리오 요약(집계 숫자)이 화면 맨 위라
  // 조금만 밀려 있어도 가장 먼저 가려진다. 기본값 진입과 경로 진입(/portfolio)
  // 모두 대상이고, 데이터가 채워진 뒤의 뒤늦은 위치 복원까지 되돌린다
  // (holdPageScrollTop 주석 참고). code= 딥링크는 분석 결과로 가는 흐름이라 제외하고,
  // /portfolio?focus= 는 보유 행으로 스크롤하는 흐름이라 맨 위로 되돌리면 안 된다.
  const focusDeepLink = viewFromPath === 'portfolio' && !!params.get('focus');
  if (!code && !focusDeepLink && typeof isCompactMobileViewport === 'function' && isCompactMobileViewport()) {
    holdPageScrollTop();
  }
  // URL에 맞는 화면과 필수 데이터부터 시작하고 부가 데이터는 독립적으로 준비한다.
  await Promise.allSettled([loadRecentList(), _mbLoadCatalog(), _mbLoadCodes()]);
  loadMarketSummary();
  loadMarketTape();
  loadDailyMarketBrief();
  loadWikiStats();
  // 가시성 인지 폴링(utils.js schedulePoll): 숨은 탭에선 멈추고, 보일 때 주기보다
  // 오래됐으면 한 번 즉시 갱신한다. 시장 요약·오늘 수익은 아래 visibilitychange
  // 핸들러가 이미 즉시 갱신하므로 refreshOnVisible:false 로 중복을 막는다.
  schedulePoll('mb.summary', loadMarketSummary, 60_000, { refreshOnVisible: false });
  schedulePoll('mb.tape', () => loadMarketTape(false), 45_000);
  schedulePoll('pf.benchmarks', _pollBenchmarkQuotes, 60_000, { when: () => !!currentUser });
  schedulePoll('pf.todayState', _refreshActivePortfolioTodayState, 5 * 60_000, { refreshOnVisible: false });
  // Refresh wiki stats every 5 minutes so the badge reflects ongoing
  // background ingestion without needing a reload.
  schedulePoll('wiki.stats', loadWikiStats, 5 * 60_000);
  QuoteManager.connect();
  _updateQuoteSubscriptions();
  trackEvent('app_ready', { auth_state: currentUser ? 'logged_in' : 'guest' });


}

// 화면 안의 딥링크 쿼리 — 최초 진입과 뒤로/앞으로가기가 같이 쓴다.
// (?code 는 분석 흐름이라 호출부가 따로 처리하고, /bonds?view 는 최초 진입 때
// loadBondsView 가 스스로 읽는다.)
function _applyViewDeepLink(view, params) {
  if (view === 'portfolio') {
    const focus = String(params.get('focus') || '').trim().toUpperCase();
    if (focus && typeof pfFocusHolding === 'function') pfFocusHolding(focus);
    // 다른 프로젝트가 주문 창을 미리 채워 열 수 있다. 전송은 항상 사용자가 확인해서 누른다.
    const order = String(params.get('order') || '').trim().toUpperCase();
    if (/^[0-9][0-9A-Z]{5}$/.test(order) && typeof loadFeatureScripts === 'function') {
      const mode = String(params.get('mode') || '').trim().toLowerCase();
      const options = {
        side: params.get('side'),
        quantity: params.get('qty'),
        price: params.get('price'),
        accountId: params.get('account'),
        venue: String(params.get('venue') || '').trim().toUpperCase() || undefined,
        mode: mode === 'algo' || mode === 'switch' ? mode : undefined,
      };
      loadFeatureScripts('order').then(() => pfOpenBrokerOrder(order, options)).catch(error => showToast(error.message));
    }
  }
}

initApp();

// 뒤로/앞으로가기 복원. switchView 가 매 전환마다 pushState 하므로, 브라우저가 URL을
// 이미 바꾼 뒤 이 리스너는 화면만 그 URL에 맞춰 동기화한다(skipHistory 로 재-push 방지).
// /analysis?code=X 는 분석이 성공할 때 analysis.js 가 replaceState 로 남긴 주소다 —
// 지금 보고 있는 종목과 다르면 그 종목을 다시 분석해 URL 과 화면을 맞춘다.
window.addEventListener('popstate', () => {
  const path = window.location.pathname.replace(/\/+$/, '') || '/';
  const params = new URLSearchParams(window.location.search);
  const code = String(params.get('code') || '').trim().toUpperCase();
  const view = code && (path === '/analysis' || path === '/') ? 'analysis' : (PF_PATH_TO_VIEW[path] || 'investing');
  switchView(view, { skipHistory: true, allowMobileLockOverride: true });
  if (view === 'analysis' && code) {
    if (code !== String(activeStockCode || '').toUpperCase()) analyzeStock(code);
  } else if (view === 'bonds' && params.get('view') && typeof loadBondsView === 'function') {
    loadBondsView({ view: params.get('view') });
  } else {
    _applyViewDeepLink(view, params);
  }
});

window.addEventListener('pageshow', (event) => {
  syncAuthState({ refreshRecentList: true, refreshPreference: true });
  _refreshActivePortfolioTodayState();
  // bfcache 복귀 시 소켓은 거의 확실히 죽어 있다 — visibilitychange 가 오지
  // 않는 브라우저 경로까지 여기서 한 번 더 검증한다 (ping 은 중복 방지됨).
  // 최초 로드(persisted=false)는 initApp 의 connect() 가 담당하므로 제외 —
  // 인증 초기화 전에 앞질러 연결하면 관리자 슬롯 재청구 순서가 어긋난다.
  if (event && event.persisted) {
    QuoteManager.verifyConnection();
    loadMarketSummary();
  }
  // bfcache 로 되살아난 페이지는 브라우저가 이전 스크롤 위치를 그대로 안고 돌아온다
  // (문서를 새로 만들지 않으므로 scrollRestoration='manual' 이 개입하지 못한다).
  // 앱 내 탭 이동은 switchView 가 이미 최상단으로 보내므로, 여기선 외부에서 되돌아온
  // 경우만 맞춘다 — 모바일에서 요약이 가려진 채 열리는 마지막 경로.
  if (event && event.persisted
      && typeof isCompactMobileViewport === 'function' && isCompactMobileViewport()) {
    holdPageScrollTop();
  }
});

window.addEventListener('focus', () => {
  syncAuthState({ refreshRecentList: true, refreshPreference: true });
  _refreshActivePortfolioTodayState();
});

document.addEventListener('visibilitychange', () => {
  if (!document.hidden) {
    loadMarketSummary();
    syncAuthState({ refreshRecentList: true, refreshPreference: true });
    _refreshActivePortfolioTodayState();
    // 백그라운드에서 끊긴 웹소켓이 '연결됨'으로 남지 않도록 실제 생사를 검증한다.
    QuoteManager.verifyConnection();
    // 백그라운드에서 화면 폭이 달라졌을 수 있어 넓은 표의 머리행을 다시 맞춘다.
    if (typeof pfScheduleTableHeader === 'function') pfScheduleTableHeader();
  }
});

function _refreshActivePortfolioTodayState() {
  if (PfStore.activeView !== 'portfolio' || !currentUser || typeof pfRefreshTodayState !== 'function') return;
  // 탭 복귀 시 백그라운드 갱신 — 실패해도 토스트 없이 로그만.
  pfRefreshTodayState({ force: true }).catch(e => reportApiError(e, '오늘 수익 갱신', { silent: true }));
}

function _resizeAllCharts() {
  Object.values(charts).forEach(c => { if (c && c.resize) c.resize(); });
  if (typeof _modalChart !== 'undefined') _modalChart?.resize();
  if (_treemapInstance && _treemapInstance.resize) _treemapInstance.resize();
  if (_navChartInstance && _navChartInstance.resize) _navChartInstance.resize();
  if (_valueChartInstance && _valueChartInstance.resize) _valueChartInstance.resize();
}

window.addEventListener('resize', () => {
  if (typeof updateMobileAuthChrome === 'function') updateMobileAuthChrome();
  if (typeof pfSyncSimpleModeForViewport === 'function') pfSyncSimpleModeForViewport();
  if (typeof pfSyncMobileFixedView === 'function') pfSyncMobileFixedView();
  _resizeAllCharts();
});

// 모바일 회전 대응. iOS Safari 는 orientationchange 직후 resize 이벤트가 레이아웃
// 갱신 전에 발생해 차트가 옛 폭으로 남는다. 레이아웃이 안정될 시간을 두고 여러 시점에
// 다시 리사이즈해 가로↔세로 전환 시 그래프가 새 폭에 맞춰지도록 한다.
window.addEventListener('orientationchange', () => {
  [120, 350, 650].forEach(delay => setTimeout(_resizeAllCharts, delay));
});

// --- Wiki stats badge in the top header --------------------------------
async function loadWikiStats() {
  const el = document.getElementById('wikiStats');
  if (!el) return;
  try {
    const d = await apiFetchJson('/api/wiki/stats', { fallback: null });
    if (!d) return;
    const stocks = Number(d.stocks_covered || 0);
    const entries = Number(d.total_entries || 0);
    if (stocks === 0 && entries === 0) {
      el.innerHTML = '';
      return;
    }
    // Keep it compact — `<num> 리포트 · <num> 종목`.
    el.innerHTML = `<span class="ws-num">${entries.toLocaleString()}</span> 리포트`
      + `<span class="ws-sep">·</span>`
      + `<span class="ws-num">${stocks.toLocaleString()}</span> 종목`;
  } catch {
    // Silent — the badge is optional UX; no error toast.
  }
}

// --- PWA: service worker registration (installability v1) ---------------
// Feature-detected and non-fatal — the app behaves identically without it.
// sw.js is conservative by contract: network-first for HTML and /api/*,
// cache-first only for ?v=-stamped (immutable) assets and manifest/icons.
if ('serviceWorker' in navigator) {
  window.addEventListener('load', () => {
    navigator.serviceWorker.register('/sw.js').catch(() => {
      // Silent — installability is a progressive enhancement.
    });
  });
}
