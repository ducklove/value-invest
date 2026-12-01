"""포트폴리오 화면 구조 계약 — 보유종목 테이블·성과 탭 카드·현금흐름·시세 폴링."""
# 구 test_frontend_structure.py(1,500줄 단일 파일)를 2026-07-07 화면별로 분할.
# 새 화면 계약 테스트는 해당 화면 파일에 추가한다. 공용 경로/상수/헬퍼는
# tests/_frontend_structure.py 에 있다.
import re

from _frontend_structure import JS, PORTFOLIO_SPLIT_FILES, ROOT, STATIC, _all_css


def test_index_loads_portfolio_split_scripts_in_contract_order():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    assert "<title>Value Compass</title>" in html
    assert "Value is All You Need" in html
    assert "한국 주식 가치투자 분석" not in html

    positions = []
    for name in PORTFOLIO_SPLIT_FILES:
        marker = f'./js/{name}'
        pos = html.find(marker)
        assert pos != -1, f"{name} is not loaded by index.html"
        positions.append(pos)
    assert positions == sorted(positions), "portfolio split script order changed"
    assert './js/portfolio.js"' not in html, "legacy monolith entrypoint should not be loaded by new HTML"

def test_portfolio_feature_files_stay_below_maintenance_ceiling():
    for name in PORTFOLIO_SPLIT_FILES:
        lines = (JS / name).read_text(encoding="utf-8").splitlines()
        assert len(lines) < 1000, f"{name} grew to {len(lines)} lines; split it before extending"

def test_portfolio_ai_result_has_framed_output_contract():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    styles = _all_css()
    source = (JS / "portfolio-ai.js").read_text(encoding="utf-8")

    assert 'id="pfAiOutput"' in html
    assert 'id="pfAiStatus"' in html
    assert "function _pfAiSectionKind" in source
    assert "function _decoratePfAiResult" in source
    assert "function _normalizePfAiEmptySections" in source
    assert "_renderPfAiMarkdown(result, mdText, { decorate: true" in source
    assert "d.truncated" in source
    assert "d.finish_reason" in source
    assert "context_holdings" in source
    assert "data-kind=\"visual\"" in styles or 'data-kind="visual"' in styles
    assert ".pf-ai-output" in styles
    assert ".pf-ai-section" in styles
    assert ".pf-ai-group-heading" in styles
    assert '.pf-ai-section[data-kind="action"]' in styles
    assert ".pf-ai-result:not(.pf-ai-empty)" in styles
    assert "repeat(auto-fit" in styles

def test_portfolio_ai_card_uses_css_classes_instead_of_inline_styles():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    styles = _all_css()

    # 긴 인라인 스타일은 portfolio.css 클래스로 이전(시각 동일) —
    # pfAiModelPicker 의 display:none 만 JS 계약(portfolio-ai.js 가
    # style.display='' 로 해제)이라 인라인에 남는다.
    assert 'id="pfAiModelPicker" class="pf-ai-model-picker" style="display:none;"' in html
    assert 'id="pfAiModelInput" class="pf-ai-model-input"' in html
    assert 'class="bt-run pf-ai-run-btn"' in html
    assert 'id="pfAiPremiumBtn"' in html
    assert "runAiAnalysis('balanced')" in html
    assert "runAiAnalysis('premium')" in html
    assert 'id="pfAiQuery" class="pf-ai-query"' in html
    assert "width:260px" not in html
    assert "resize:vertical" not in html
    assert ".pf-ai-model-picker { margin-left: 8px; }" in styles
    assert ".pf-ai-model-input" in styles
    assert ".pf-ai-actions { margin-left: auto;" in styles
    assert ".pf-ai-premium-btn" in styles
    assert ".pf-ai-query" in styles

    source = (JS / "portfolio-ai.js").read_text(encoding="utf-8")
    assert "const payload = { profile: selectedProfile };" in source
    assert "AI_PREMIUM" not in source
    assert "input.value = '';" in source

def test_portfolio_summary_card_has_single_merged_definition():
    # 기본 정의(§23)와 파일 말미 액션트 보더 블록의 이중 정의를 병합 —
    # border 축약 '뒤'에 border-left 가 와야 캐스케이드 의미가 보존된다.
    portfolio_css = (ROOT / "static" / "css" / "portfolio.css").read_text(encoding="utf-8")
    assert portfolio_css.count(".pf-summary-card {") == 1
    base_block = portfolio_css.split(".pf-summary-card {", 1)[1].split("}", 1)[0]
    assert "border: 1px solid var(--border)" in base_block
    assert base_block.find("border: 1px solid var(--border)") < base_block.find("border-left: 3px solid transparent")
    assert "transition: border-color 0.2s ease" in base_block
    assert ".pf-summary-card:has(.positive) { border-left-color: var(--up); }" in portfolio_css
    assert ".pf-summary-card:has(.negative) { border-left-color: var(--down); }" in portfolio_css

def test_household_palette_reads_css_tokens_with_fallback():
    source = (JS / "portfolio-household.js").read_text(encoding="utf-8")
    styles = _all_css()

    # 색은 하드코딩 대신 CSS 토큰(--hh-*)을 렌더 시점에 읽는 pfHhColor 를 쓴다
    # (_sparkTrendColor 선례). 토큰 미정의 시 종전 팔레트 폴백.
    assert "function pfHhColor" in source
    assert "PF_HH_COLOR_FALLBACKS" in source
    assert "PF_HH_COLORS" not in source
    assert "`--hh-${" in source
    # 라이트/다크 쌍이 base.css 에 정의돼 있다.
    assert styles.count("--hh-portfolio:") == 2
    assert styles.count("--hh-liability:") == 2
    assert "--hh-real-estate:" in styles
    # 다크 전환 시 재렌더 경로 — data-theme 를 관찰해 인사이트를 다시 그린다.
    assert "attributeFilter: ['data-theme']" in source
    assert "_pfHouseholdRenderInsights();" in source

def test_today_card_does_not_fallback_to_quote_session_return():
    source = (JS / "portfolio-render.js").read_text(encoding="utf-8")
    forbidden = "totalDailyPnl / prevMV"
    assert forbidden not in source, "TODAY card must stay on the 20:00 settlement baseline, not quote-session math"

def test_today_card_percent_uses_same_settlement_base_as_amount():
    source = (JS / "portfolio-render.js").read_text(encoding="utf-8")

    assert "const _dailyBaseValue = _periodBaseValue(PfStore.snapshots.prevDay);" in source
    assert "dailyNavPct = totalDailyPnlDisplay / _dailyBaseValue * 100;" in source
    assert "const _liveNavValueKrw" in source
    assert "let _pendingUnitsChange = 0;" in source
    assert "let _pendingCashflowWithoutUnits = 0;" in source
    assert "Number(cf?.units_change)" in source
    assert "Number(cf?.signed_amount || 0)" in source
    assert "Number(latestSnap.total_units) + _pendingUnitsChange" in source
    assert "grandTotalMarketValue - _pendingCashflowWithoutUnits" in source
    assert "_renderSummarySparklines(_l ? _liveNavValueKrw : null, { currentReturnNav: _l ? curNav : null, latestSnap });" in source

def test_today_sparkline_uses_8_to_20_session_axis():
    # 스파크라인은 그리기·데이터준비 모두 portfolio-sparklines.js 로 모였다
    # (portfolio-render.js 가 유지보수 상한 1,000줄에 닿아 2026-08-14 이동).
    source = (JS / "portfolio-sparklines.js").read_text(encoding="utf-8")
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")
    assert "function _renderSummarySparklines" not in render

    assert "function _sparkAxisHoursFromTs" in source
    assert "function _sparkNowKstIsoMinute" in source
    assert "function _sparkTodayCashflowThroughTs" in source
    # TODAY 축은 세션일 08:00~20:00(KST) 고정 — 결산창의 야간 빈 구간을 잘라낸다.
    # 세션일은 intraday 최신 점 날짜(주말·공휴일에도 정합), 없으면 현재 KST.
    assert "const SPARK_DAILY_START_HOUR = 8;" in source
    assert "const SPARK_DAILY_END_HOUR = 20;" in source
    assert "function _sparkDailyAxis" in source
    assert "const _dailyAxis = _sparkDailyAxis();" in source
    assert "const axisStartTs = _dailyAxis.start;" in source
    assert "const axisEndTs = _dailyAxis.end;" in source
    assert "const _dailyAxisHours = SPARK_DAILY_END_HOUR - SPARK_DAILY_START_HOUR;" in source
    assert "_sparkAxisHoursFromTs(d.ts, axisStartTs, axisEndTs)" in source
    assert "_sparkAxisHoursFromTs(_sparkNowKstIsoMinute(), axisStartTs, axisEndTs)" in source
    # y 는 직전 20:00 결산(prevClose) 대비 등락% 유지(축만 바뀜).
    assert "const adjustedTotal = Number(d.total_value) - _sparkTodayCashflowThroughTs(d.ts);" in source
    assert "adjustedTotal / _prevClose - 1" in source
    # 색은 하드코딩 대신 CSS 토큰(--up/--down)을 읽는 _sparkTrendColor 를 쓴다.
    assert "function _sparkTrendColor" in source
    assert "_drawSparklinePoints('sparkDaily', raw, _sparkTrendColor(lastPct >= 0), _dailyAxisHours);" in source
    assert "raw.filter(p => p.y" not in source
    # 24시간 결산창 축은 제거됨.
    assert "_sparkAxisEndTs" not in source
    assert "visibleAxisMaxHours" not in source
    assert "hour + 2" not in source
    assert "endsWith('T00:00')" not in source

def test_filtered_today_card_excludes_attributed_cashflows():
    source = (JS / "portfolio-render.js").read_text(encoding="utf-8")

    assert "const _periodCashflowValue = (snap) =>" in source
    # Today 는 today_cashflows_by_stock, MTD/YTD 는 서버가 내려주는
    # cashflows_by_stock — 필터 카드가 두 스냅샷 계약을 모두 지원해야 한다.
    assert "snap.today_cashflows_by_stock || snap.cashflows_by_stock || {}" in source
    assert "for (const r of rows) total += Number(byStock[r.stock_code] || 0);" in source
    assert "const pnl = valueChange - _periodCashflowValue(snap);" in source

def test_cashflow_history_renders_before_nav_charts_finish():
    source = (JS / "portfolio-performance.js").read_text(encoding="utf-8")

    assert "void cashflowPromise.then(cfData =>" in source
    assert "renderCashflows(cfData, cachedNav || PfStore.navHistory || _navChartData);" in source
    assert source.find("void cashflowPromise.then(cfData =>") < source.find("const navData = await navPromise;")
    assert "renderCashflows(cfData, navData);" in source

def test_performance_tab_includes_realized_tax_card_without_inputs():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    styles = _all_css()
    tax = (JS / "portfolio-tax.js").read_text(encoding="utf-8")
    performance = (JS / "portfolio-performance.js").read_text(encoding="utf-8")
    board = (JS / "portfolio-action-board.js").read_text(encoding="utf-8")

    assert 'id="pfTaxWrap"' in html
    assert 'id="pfTaxContent"' in html
    assert '<a class="pf-deep-anchor-link" href="#pfTaxWrap">세금</a>' in html
    assert html.find('id="pfAttributionWrap"') < html.find('id="pfTaxWrap"') < html.find('id="pfThesisWrap"')
    # 같은 지연 로드 그룹에서 수익 분해 뒤, 보고서 앞에 실행한다(docs/portfolio-frontend-structure.md).
    assert '<script data-feature="portfolio-performance" data-src="./js/portfolio-tax.js"></script>' in html
    assert html.find("./js/portfolio-attribution.js") < html.find("./js/portfolio-tax.js") < html.find("./js/portfolio-reports.js")
    assert "if (typeof pfLoadTaxPanel === 'function') pfLoadTaxPanel();" in performance
    assert "async function pfLoadTaxPanel(" in tax
    assert "/api/portfolio/realized-tax" in tax
    # 액션 보드 항목의 열기 버튼이 심층 분석 탭으로 이동하고 간편 모드도 해제한다.
    assert "'#pfTaxWrap'" in board
    assert ".pf-tax-meter" in styles
    section = html[html.find('id="pfTaxWrap"'):html.find('id="pfThesisWrap"')]
    assert "<input" not in section and "<form" not in section


def test_performance_tab_includes_period_report_panel():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    styles = _all_css()
    reports = (JS / "portfolio-reports.js").read_text(encoding="utf-8")
    performance = (JS / "portfolio-performance.js").read_text(encoding="utf-8")

    assert 'id="pfPeriodReportWrap"' in html
    assert 'id="pfPeriodReportType"' in html
    assert 'id="pfPeriodReportKey"' in html
    assert 'id="pfPeriodReportGenerateBtn"' in html
    assert html.find('id="pfNavChart"') < html.find('id="pfPeriodReportWrap"')
    assert html.find('id="pfRiskWrap"') < html.find('id="pfPeriodReportWrap"')
    assert "./js/portfolio-ai.js" in html
    assert html.find("./js/portfolio-ai.js") < html.find("./js/portfolio-reports.js")
    assert html.find("./js/portfolio-reports.js") < html.find("./js/portfolio-performance.js")
    assert "if (typeof pfLoadPeriodReportsPanel === 'function') pfLoadPeriodReportsPanel();" in performance
    assert "async function pfLoadPeriodReportsPanel(" in reports
    assert "async function pfGeneratePeriodReport()" in reports
    assert "/api/portfolio/period-reports/periods" in reports
    assert "/api/portfolio/period-reports/generate" in reports
    assert "report.composition_changes || {}" in reports
    assert "function _pfCompositionActivityLabel" in reports
    assert "futures_short: '선물 매도'" in reports
    assert "매수·편입 구성 변화" in reports
    assert "매도·축소 구성 변화" in reports
    assert "schema v" in reports
    assert "pfDownloadPeriodReportMarkdown" in reports
    assert ".pf-period-report-card" in styles
    assert ".pf-period-report-table" in styles
    assert ".pf-period-note" in styles

    # 기간 종료 스냅샷(보고서 안, 기본 접힘) — 행이 많아 2열 그리드에서 풀폭.
    assert "기간 종료 스냅샷" in reports
    assert "function _pfEndSnapshotSection(" in reports
    assert "function pfTogglePeriodEndSnapshot()" in reports
    assert 'id="pfPeriodEndSnapshotBody"' in reports
    assert ".pf-period-report-sections .pf-period-report-wide" in styles
    assert ".pf-period-snapshot-group" in styles

    # 연간 실적 목록 — 보고서 카드 '안'이 아니라 독립 카드다. 성과 묶음(리스크 다음)에 살고,
    # 보고서 카드는 기록·리포트 묶음에 산다.
    assert 'class="pf-nav-chart-wrap pf-analysis-card pf-period-perf" id="pfPeriodPerformanceWrap"' in html
    assert 'id="pfPeriodPerformanceContent"' in html
    assert html.find('id="pfRiskWrap"') < html.find('id="pfPeriodPerformanceWrap"') < html.find('id="pfDeepExposure"')
    assert html.find('id="pfDeepRecords"') < html.find('id="pfPeriodReportContent"')
    # 점프 내비에도 독립 섹션으로 올라간다.
    assert '<a class="pf-deep-anchor-link" href="#pfPeriodPerformanceWrap">연간실적</a>' in html
    assert "/api/portfolio/period-reports/performance" in reports
    assert "function pfTogglePerformanceYear(" in reports
    assert "async function pfSelectPeriodFromPerformance(" in reports
    assert ".pf-perf-year" in styles
    assert ".pf-perf-month-row" in styles

def test_cashflow_mutations_refresh_today_and_holdings_before_rerender():
    data = (JS / "portfolio-data.js").read_text(encoding="utf-8")
    cashflows = (JS / "portfolio-cashflows.js").read_text(encoding="utf-8")

    assert "async function loadPortfolio({ force = false } = {})" in data
    assert "const todayStatePromise = pfRefreshTodayState({ force: true, render: false }).catch(() => ({ updated: false }));" in data
    assert "await todayStatePromise;" in data
    assert data.find("await todayStatePromise;") < data.find("_savePortfolioSnapshot(PfStore.items);")
    assert "async function refreshPortfolioAfterCashflowMutation()" in cashflows
    assert "loadPortfolio({ force: true })" in cashflows
    assert "pfRefreshTodayState({ force: true, render: false })" in cashflows
    assert "await refreshPortfolioAfterCashflowMutation();" in cashflows
    assert "loadPerformanceData();" in cashflows

def test_trade_value_column_uses_two_decimal_compact_format():
    source = (JS / "portfolio-render.js").read_text(encoding="utf-8")
    assert "function fmtTradingValueKrw(n)" in source
    assert "return fmtKrw(n, 2);" in source
    assert "fmtKrw(r.tradingValue)" not in source

def test_portfolio_actions_support_alphanumeric_krx_codes():
    source = (JS / "portfolio-actions.js").read_text(encoding="utf-8")

    assert "function _normalizePortfolioCode" in source
    assert "^[0-9][0-9A-Z]{5}$" in source
    assert "^[0-9]{5}[1-9A-Z]$" in source
    assert "code.length === 6 && /^\\d{5}/.test(code)" not in source

def test_group_management_daily_profit_uses_full_amount_format():
    source = (JS / "portfolio-groups-market.js").read_text(encoding="utf-8")

    assert "function _fmtSignedFullKrw" in source
    assert "${_fmtSignedFullKrw(dailyPnl)}" in source
    assert "${fmtSignedKrw(dailyPnl)}" not in source

def test_portfolio_delete_uses_encoded_url_and_server_reload():
    source = (JS / "portfolio-add-search.js").read_text(encoding="utf-8")

    assert "/api/portfolio/${encodeURIComponent(item.stock_code)}" in source
    assert "loadPortfolio({ force: true }).catch" in source

def test_portfolio_reorder_persists_snapshot_and_checks_save_response():
    store = (JS / "portfolio-store.js").read_text(encoding="utf-8")
    data = (JS / "portfolio-data.js").read_text(encoding="utf-8")
    order = (JS / "portfolio-order.js").read_text(encoding="utf-8")
    actions = (JS / "portfolio-actions.js").read_text(encoding="utf-8")
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")
    styles = _all_css()

    assert "manualOrder: { pendingCodes: null, revision: 0, saveInFlight: false," in store
    assert "const loadOrderRevision = PfStore.manualOrder.revision;" in data
    assert "const preservePendingManualOrder = !!PfStore.manualOrder.pendingCodes;" in data
    assert "nextPortfolioItems = pfApplyManualOrder(nextPortfolioItems, PfStore.manualOrder.pendingCodes);" in data
    assert data.find("nextPortfolioItems = pfApplyManualOrder(nextPortfolioItems, PfStore.manualOrder.pendingCodes);") < data.find("PfStore.items = nextPortfolioItems;")
    assert "function pfApplyManualOrder(items, orderedCodes)" in data
    assert "function _pfNextOrderAfterDrop(items, fromCode, toCode, dropPosition = 'before')" in order
    assert "const targetIdx = next.findIndex(i => i.stock_code === toCode);" in order
    assert "const insertIdx = dropPosition === 'after' ? targetIdx + 1 : targetIdx;" in order
    assert "function _pfClearPortfolioDragOver(root = document)" in order
    assert "function _pfDropPositionForEvent(e, row)" in order
    assert "async function pfFlushManualOrderSave()" in order
    assert "while (PfStore.manualOrder.pendingCodes && PfStore.manualOrder.pendingCodes.length)" in order
    assert "if (!_pfSameOrderCodes(PfStore.manualOrder.pendingCodes, orderCodes) || PfStore.manualOrder.revision !== orderRevision)" in order
    assert "_legacyPfDropRowImmediateSave" not in order
    assert "PfStore.manualOrder.pendingCodes = orderCodes;" in order
    assert "PfStore.manualOrder.revision += 1;" in order
    assert "PfStore.manualOrder.saveInFlight = true;" in order
    assert "_pfSetPortfolioSortOrder(orderCodes);" in order
    assert "_savePortfolioSnapshot(PfStore.items);" in order
    assert "await apiFetchJson('/api/portfolio/order', {" in order
    assert "errorMessage: 'Portfolio order save failed'," in order
    assert "await loadPortfolio({ force: true });" in order
    assert "async function pfDropRow" not in actions
    assert "const canManualDrag = !PfStore.sort.key && !PfStore.sort.groupSort && currentUser && !PfStore.edit.code;" in render
    assert "_pfDropPositionForEvent(e, tr)" in render
    assert "_pfClearPortfolioDragOver(tbody)" in render
    assert "pfDropRow(fromCode, toCode, dropPosition)" in render
    assert ".pf-table tbody tr.drag-over-before td" in styles
    assert ".pf-table tbody tr.drag-over-after td" in styles

def test_portfolio_stock_click_uses_explicit_insight_link_handler():
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")
    styles = _all_css()
    events = (JS / "portfolio-events.js").read_text(encoding="utf-8")

    assert 'const stockIdentity = `<span class="pf-stock-main"><span class="pf-stock-line"><a href="#" class="pf-stock-link js-pf-open-insight"' in render
    assert '<td class="pf-stock-cell js-pf-analyze"><div class="pf-stock-layout">${dragHandle}${stockIdentity}</div></td>' in render
    assert ".pf-stock-layout" in styles
    assert "grid-template-columns: 16px minmax(0, 1fr);" in styles
    assert ".pf-stock-main" in styles
    assert "display: inline-flex;" in styles
    assert ".pf-stock-line" in styles
    assert "flex-direction: column;" in styles
    assert "flex-wrap: wrap;" in styles
    assert "overflow-wrap: anywhere;" in styles
    assert "pf-stock-link js-pf-open-insight" in render
    save_branch = "((el = t.closest('.js-pf-save')))"
    open_branch = "((el = t.closest('.js-pf-open-insight')))"
    analyze_branch = "((el = t.closest('.js-pf-analyze')))"
    assert events.find(save_branch) != -1
    assert events.find(save_branch) < events.find(open_branch)
    assert events.find(save_branch) < events.find(analyze_branch)
    assert events.find(open_branch) != -1
    assert events.find(open_branch) < events.find(analyze_branch)
    assert "target.closest('#pfBody tr[data-code]')" in events
    assert "isPassivePortfolioRowTarget" in events
    assert "!PfStore.edit.code && (el = portfolioRowFromTarget(t))" in events
    assert "if (code) pfGoAnalyze(code, e);" in events

def test_portfolio_tag_summary_popup_uses_weighted_daily_return():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    data = (JS / "portfolio-data.js").read_text(encoding="utf-8")
    events = (JS / "portfolio-events.js").read_text(encoding="utf-8")
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")
    source = (JS / "portfolio-tag-summary.js").read_text(encoding="utf-8")

    assert html.find("./js/portfolio-tag-summary.js") < html.find("./js/portfolio-events.js")
    assert "js-pf-open-tag-summary" in data
    assert "data-tag=\"${safeTag}\"" in data
    assert "js-pf-open-group-summary" in data
    assert '<td class="pf-col-group">${groupHtml}</td>' in render
    # 편집 모드 그룹 셀은 groupEditCell 로 조립 — 그룹 select + (숏 행이면)
    # 롱숏 페어 select. 페어된 숏은 그룹이 롱을 따라가므로 select 잠금.
    assert '<td class="pf-col-group">${groupEditCell}</td>' in render
    assert 'let groupEditCell = `<select class="pf-group-select js-pf-group"${editAttrs}' in render
    assert '<td class="pf-col-group"><select class="pf-group-select js-pf-group">${groupOpts}</select></td>' not in render
    assert "pfOpenTagSummary(el.dataset.tag || '')" in events
    assert "pfOpenGroupSummary(el.dataset.group || '')" in events
    assert "function pfOpenTagSummary(tag)" in source
    assert "function pfOpenGroupSummary(groupName)" in source
    assert "/api/portfolio/group-weight-history" in source
    assert "baseValue > 0 ? dailyPnl / baseValue * 100 : null" in source
    assert "sliceStats.dailyReturnPct - allStats.dailyReturnPct" in source
    assert "pf-tag-summary-table" in source

def test_portfolio_long_short_pair_contract():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    data = (JS / "portfolio-data.js").read_text(encoding="utf-8")
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")
    events = (JS / "portfolio-events.js").read_text(encoding="utf-8")
    pair = (JS / "portfolio-pair.js").read_text(encoding="utf-8")
    styles = _all_css()

    # 페어 액션 파일은 actions 뒤 · events(클릭 위임이 참조) 앞에 로드.
    assert html.find("./js/portfolio-actions.js") < html.find("./js/portfolio-pair.js") < html.find("./js/portfolio-events.js")
    # 순수 헬퍼는 portfolio-data.js 홈 (jsdom 테스트 대상).
    assert "function pfPairLongCode(item)" in data
    assert "function pfPairStats(longItem, shortItems)" in data
    assert "function pfPairShortsForLong(longCode" in data
    assert "function pfKeepPairsTogether(items)" in data
    assert "function pfPerformanceCellHtml(item, contents, metric = 'changePct')" in data
    assert "function pfPairRowPresentation(item, items)" in data
    # 렌더: 연결된 묶음 표시와 성과 툴팁, 숏은 롱 바로 아래 고정.
    assert "_renderPortfolioRowPairChip" not in data + render
    assert "rows = pfKeepPairsTogether(rows)" in render
    assert "const dragHandle = canDragRow" in render
    assert "js-pf-pair" in render
    assert "pf-pair-select" in render
    # 위임 핸들러 — 가리키거나 포커스할 때 성과 툴팁과 select 변경(저장).
    assert "pfPreviewPerformanceTooltip(event, type === 'pointerover' || type === 'focusin')" in events
    assert "pfChangePair(host.dataset.code, el.value || null)" in events
    # 페어 액션 파일: API 계약과 일간 합산 성과.
    assert "async function pfChangePair(stockCode, longCode)" in pair
    assert "function pfPerformanceTooltipHtml(item, metric)" in pair
    assert "/api/portfolio/${encodeURIComponent(stockCode)}/pair" in pair
    assert "합산 ${cumulative ? '수익률' : '등락률'}" in pair
    assert "function pfRefreshPerformanceTooltip()" in pair
    # 스타일 홈: portfolio.css.
    assert ".pf-pair-chip" not in styles
    assert ".pf-pair-connector" in styles
    assert ".pf-pair-select" in styles
    assert ".pf-performance-tooltip" in styles


def test_portfolio_insight_modal_renders_valuation_cards():
    source = (JS / "portfolio-insights.js").read_text(encoding="utf-8")

    assert "/api/portfolio/asset-insight/${encodeURIComponent(stockCode)}?_=${Date.now()}" in source
    assert "cache: 'no-store'," in source
    assert "const valuation = data.valuation || {}" in source
    assert "function _fmtInsightMultiple(value)" in source
    assert "_renderInsightCard('PBR'" in source
    assert "_renderInsightCard('PER'" in source
    assert "_renderInsightCard('ROE'" in source
    assert "_renderInsightCard('자사주 비율'" in source
    assert "valuation.treasuryShareRatioPct" in source
    assert "valuation.applicable" in source

def test_portfolio_search_and_registration_are_separate_controls():
    html = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
    shell = (JS / "portfolio-shell.js").read_text(encoding="utf-8")
    data = (JS / "portfolio-data.js").read_text(encoding="utf-8")
    actions = (JS / "portfolio-actions.js").read_text(encoding="utf-8")
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")

    assert 'id="pfSearchInput"' in html
    assert 'id="pfAddToggle"' in html
    assert 'id="pfAddPanel"' in html
    assert html.find('id="pfAddToggle"') < html.find('id="pfCsvToggle"')
    assert "PfStore.filters.searchText" in shell or "PfStore.filters.searchText" in data
    assert "function pfRowMatchesSearch" in data
    assert "...pfGetTags(item)" in data
    assert "function pfSetAddPanelOpen" in actions
    assert "pfInitPortfolioTextSearch()" in actions
    assert "pfSearchMeta" in render
    assert "검색 결과가 없습니다." in render

def test_holding_target_formula_keeps_external_quotes_fresh():
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")
    actions = (JS / "portfolio-actions.js").read_text(encoding="utf-8")
    insights = (JS / "portfolio-insights.js").read_text(encoding="utf-8")

    assert "function _syncHoldingContext(holding)" in insights
    assert "function _holdingValueAction(stockCode)" in insights
    assert "_renderInsightActionLinks(code, goldGap, holding, etf)" in insights
    assert "_renderInsightCard('자회사 비율 추이'" in insights
    assert "holdingValuePerShare: it.current?.holdingValuePerShare" in insights
    assert "function _targetFormulaUses(item, variableName)" in actions
    assert "meta.holdingValuePerShare" in actions
    assert "r.target_price == null || _targetFormulaUses(r, '보유지분')" in render
    assert "r.target_price == null || _targetFormulaUses(r, '본주가격')" in render
    assert "if (_applyHoldingPayload(data, true) && typeof renderPortfolio === 'function')" in insights

def test_portfolio_edit_save_is_row_scoped_and_safe():
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")
    actions = (JS / "portfolio-actions.js").read_text(encoding="utf-8")
    events = (JS / "portfolio-events.js").read_text(encoding="utf-8")
    styles = _all_css()

    assert 'type="button" class="pf-row-btn save js-pf-save"' in render
    assert "const isSaving = PfStore.edit.savingCode === r.stock_code" in render
    assert 'class="pf-row-saving" aria-busy="true"' in render
    assert "pf-save-spinner" in render
    assert 'class="pf-edit-input pf-stock-name-edit js-pf-edit-name"' in render
    assert 'id="pfEditName"' in render
    assert "pf-stock-cell-editing" in render
    assert 'class="pf-edit-input js-pf-edit-qty"' in render
    assert 'class="pf-edit-input js-pf-edit-price"' in render
    assert 'class="pf-price-currency-select js-pf-edit-price-currency"' in render
    assert "function pfAvgPriceKrw" in render
    assert "pfFmtAvgPriceCell(r, _fp)" in render
    assert 'class="pf-edit-input js-pf-edit-target"' in render
    assert "savePortfolioEdit(code, undefined, el.closest('tr[data-code]'))" in events
    assert "function _pfFindEditRow(stockCode, row)" in actions
    assert "function _pfSetEditSaving(stockCode, saving, row)" in actions
    assert "if (PfStore.edit.savingCode) return;" in actions
    assert "_pfSetEditSaving(stockCode, true, editRow)" in actions
    assert ".pf-stock-name-edit" in styles
    assert ".pf-stock-cell-editing" in styles
    assert "const nameEl = editRow?.querySelector('.js-pf-edit-name')" in actions
    assert "stockName = nameEl ? nameEl.value.trim()" in actions
    assert "showToast('종목명을 입력해 주세요.');" in actions
    assert "editRow?.querySelector('.js-pf-edit-qty')" in actions
    assert "editRow?.querySelector('.js-pf-edit-price')" in actions
    assert "editRow?.querySelector('.js-pf-edit-price-currency')" in actions
    assert "avg_price_currency: avgPriceCurrency" in actions
    assert "const hadExplicitTarget = !!(" in actions
    assert "const targetUnchanged = !!existingItem && (" in actions
    assert "Do not resend an unchanged target/formula." in actions
    assert "body.target_price_disabled = true;" in actions
    assert "기존 목표가를 비우면 -로 고정됩니다" in render
    assert "/api/portfolio/${encodeURIComponent(stockCode)}" in actions
    assert "/api/portfolio/${encodeURIComponent(stockCode)}/benchmark" in actions

def test_portfolio_add_canonicalizes_alias_before_save():
    source = (JS / "portfolio-actions.js").read_text(encoding="utf-8")

    assert "portfolio code canonicalization failed" in source
    assert "/api/portfolio/resolve-name?code=${encodeURIComponent(resolvedCode)}" in source
    assert "pfOpenInitialRegistration({ code: resolvedCode" in source

def test_portfolio_add_has_fast_foreign_search_path():
    source = (
        (JS / "portfolio-add-search.js").read_text(encoding="utf-8")
        + "\n"
        + (JS / "portfolio-actions.js").read_text(encoding="utf-8")
    )

    assert "function pfCanonicalDirectTicker" in source
    assert "function pfInferTickerCurrency" in source
    assert "/api/portfolio/search-foreign?q=${encodeURIComponent(raw)}" in source
    assert "/api/portfolio/search-foreign?q=${encodeURIComponent(q)}" in source
    assert "currency: resolvedCurrency" in source

def test_quote_manager_polls_stale_websocket_quotes_as_rest_fallback():
    source = (JS / "quote-manager.js").read_text(encoding="utf-8")

    assert "const QUOTE_MANAGER_STALE_WS_MS = 55_000;" in source
    assert "lastWsQuoteAt: {}" in source
    assert "_markWsQuoteFresh(msg.code, msg)" in source
    rest_fetch_loop = source.split("const data = await apiFetchJson('/api/asset-quotes',", 1)[1].split("} catch", 1)[0]
    assert "_markWsQuoteFresh" not in rest_fetch_loop
    assert "async _pollAll()" in source
    assert "this._getStaleWsCodes().forEach(c => allCodes.add(c));" in source

def test_foreground_return_revalidates_websocket_connection():
    """포그라운드 복귀 시 죽은 웹소켓이 '연결됨'으로 남지 않는 계약.

    백그라운드에서 OS/브라우저가 소켓을 끊어도 close 이벤트가 오지 않는
    half-open 상태가 흔하다. 복귀 시 verifyConnection 이 readyState 확인 +
    서버 ping/pong(routes/ws_quotes.py 의 action=ping 계약)으로 생사를
    판별해 죽었으면 즉시 재접속·상태 표시를 맞춘다.
    """
    quote_manager = (JS / "quote-manager.js").read_text(encoding="utf-8")
    app_main = (JS / "app-main.js").read_text(encoding="utf-8")

    assert "const QUOTE_MANAGER_PING_TIMEOUT_MS = 4_000;" in quote_manager
    assert "verifyConnection() {" in quote_manager
    assert "JSON.stringify({ action: 'ping' })" in quote_manager
    assert "} else if (msg.type === 'pong') {" in quote_manager
    assert "_forceReconnect() {" in quote_manager

    # visibilitychange(백그라운드→포그라운드)에서 항상 검증한다.
    vis_section = app_main.split(
        "document.addEventListener('visibilitychange'", 1
    )[1].split("function _refreshActivePortfolioTodayState", 1)[0]
    assert "QuoteManager.verifyConnection();" in vis_section
    # pageshow 는 bfcache 복귀(persisted)에만 — 최초 로드는 initApp 이 담당.
    pageshow_section = app_main.split(
        "window.addEventListener('pageshow'", 1
    )[1].split("window.addEventListener('focus'", 1)[0]
    assert "if (event && event.persisted) {\n    QuoteManager.verifyConnection();\n    loadMarketSummary();" in pageshow_section


def test_frontend_displays_stale_quotes_but_keeps_refreshing_them():
    utils = (JS / "utils.js").read_text(encoding="utf-8")
    quote_manager = (JS / "quote-manager.js").read_text(encoding="utf-8")
    app_main = (JS / "app-main.js").read_text(encoding="utf-8")
    data = (JS / "portfolio-data.js").read_text(encoding="utf-8")
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")

    assert "function quoteIsUsable(q)" in utils
    assert "q._stale !== true" in utils
    assert "function quotePriceOrNull(q)" in utils
    assert "return q && q.price !== null && q.price !== undefined ? q.price : null;" in utils
    assert "function shouldAcceptQuoteSnapshot(current, incoming)" in utils
    assert "function quoteSnapshotTimeValue(q)" in utils
    assert "q.ts ?? q.fetched_at ?? q.fetchedAt ?? q._receivedAt" in utils
    assert "if (incomingDate < currentDate) return false;" in utils
    assert "const currentRank = quoteSourceRank(current);" in utils
    assert "const incomingRank = quoteSourceRank(incoming);" in utils
    assert "if (incomingRank > currentRank) return true;" in utils
    # 랭크 강등 거부는 보호 시간 내 신선한 시세에만 적용 — WS 틱이 끊긴
    # 종목이 같은 날짜 안에서 폴링 갱신까지 막혀 동결되지 않게 한다.
    assert "const QUOTE_RANK_PROTECT_MS = 20_000;" in utils
    assert "function quoteSnapshotIsRecent(q)" in utils
    assert "if (incomingRank < currentRank && quoteSnapshotIsRecent(current)) return false;" in utils
    assert utils.find("if (incomingRank < currentRank && quoteSnapshotIsRecent(current)) return false;") < utils.find("const currentTime = quoteSnapshotTimeValue(current);")
    assert "function mergeQuoteSupplementalFields(current, incoming)" in utils
    assert "!quoteValuePresent(next.trade_value) && quoteValuePresent(incoming.trade_value)" in utils
    assert "!quoteValuePresent(next.previous_close) && quoteValuePresent(incoming.previous_close)" in utils
    assert "if (!quoteValuePresent(next.change_pct))" in utils
    assert "(price - previousClose) / previousClose * 100" in utils
    assert "function mergeQuoteSnapshot(current, incoming)" in utils
    assert "if (!shouldAcceptQuoteSnapshot(current, incoming)) return mergeQuoteSupplementalFields(current, incoming);" in utils
    assert "function quoteSnapshotDisplayChanged(before, after)" in utils
    assert "if (!quoteIsUsable(i.quote)) missing.add(i.stock_code);" in quote_manager
    assert "const QUOTE_MANAGER_BATCH_SIZE = 30;" in quote_manager
    assert "const QUOTE_MANAGER_BATCH_PARALLEL = 1;" in quote_manager
    assert "await this._fetchQuotes(wsCodes, { fresh: false, scheduleRetry: false });" in quote_manager
    assert "await this._fetchQuotes(missing, { fresh: true });" in quote_manager
    assert "const nextQuote = mergeQuoteSnapshot(pfItem.quote, q);" in app_main
    assert "pfQuoteAccepted = quoteSnapshotDisplayChanged(pfItem.quote, nextQuote);" in app_main
    assert "pfItem.quote = nextQuote;" in app_main
    assert "const _PF_PORTFOLIO_SNAPSHOT_QUOTE_TTL_MS = 2 * 60 * 1000;" in data
    assert "quote: { ...item.quote, _stale: true }" in data
    assert "if (quoteIsUsable(i.quote)) prevQuotes[i.stock_code] = i.quote;" in data
    assert "item.quote = mergeQuoteSnapshot(prevQuote, item.quote);" in data
    assert "const price = quotePriceOrNull(q);" in data
    assert "const price = quotePriceOrNull(q);" in render

def test_market_bar_and_benchmark_polling_do_not_clear_good_values_on_empty_refresh():
    shell = (JS / "portfolio-shell.js").read_text(encoding="utf-8")
    groups = (JS / "portfolio-groups-market.js").read_text(encoding="utf-8")
    data = (JS / "portfolio-data.js").read_text(encoding="utf-8")
    actions = (JS / "portfolio-actions.js").read_text(encoding="utf-8")

    assert "function pfMergeBenchmarkQuote(code, incoming)" in shell
    assert "incoming._stale !== true || !currentHasChange" in shell
    assert "let mbLastDataMap = {}" in groups
    assert "function _mbMergeDataMap(dataMap)" in groups
    # Empty refresh and newer pushed indices are exercised in tests/js/market-bar.test.mjs.
    assert "for (const [k, v] of Object.entries(fresh)) pfMergeBenchmarkQuote(k, v);" in groups
    assert "for (const [k, v] of Object.entries(fresh)) pfMergeBenchmarkQuote(k, v);" in data
    assert "pfMergeBenchmarkQuote(data.effective_benchmark" in actions

def test_benchmark_picker_only_opens_in_edit_mode():
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")
    actions = (JS / "portfolio-actions.js").read_text(encoding="utf-8")
    events = (JS / "portfolio-events.js").read_text(encoding="utf-8")
    styles = _all_css()

    assert '<td class="pf-col-num pf-col-benchmark js-pf-bench-picker" title="벤치마크 변경">' in render
    assert '<td class="pf-col-num pf-col-benchmark" title="수정모드에서 변경">' in render
    assert "if (code && PfStore.edit.code === code) pfShowBenchmarkPicker(code, el);" in events
    assert events.find("((el = t.closest('.js-pf-bench-set')))") < events.find("((el = t.closest('.js-pf-bench-picker')))")
    assert "if (PfStore.edit.code !== stockCode)" in actions
    assert ".pf-col-benchmark.js-pf-bench-picker { cursor: pointer; }" in styles

def test_nav_chart_shows_selected_benchmark_beta_overlay():
    benchmark = (JS / "portfolio-trends-benchmark.js").read_text(encoding="utf-8")
    trends = (JS / "portfolio-trends.js").read_text(encoding="utf-8")
    styles = _all_css()

    # beta/R² 통계와 오버레이 정의는 portfolio-trends-benchmark.js 가 기능 홈.
    assert "function _computeReturnStats" in benchmark
    assert "function _navBenchmarkBeta" in benchmark
    assert "function _updateNavBetaOverlay" in benchmark
    assert "NAV beta vs selected benchmark" in benchmark
    assert "\\u03b2" in benchmark
    assert "\\u00b2" in benchmark
    # NAV 차트 렌더(본체)가 초기/줌 양쪽에서 오버레이를 갱신한다.
    assert "_updateNavBetaOverlay(labels, navValues, benchCodes, fullWindow.startIdx, fullWindow.endIdx);" in trends
    assert "_updateNavBetaOverlay(labels, navValues, benchCodes, startIdx, endIdx);" in trends
    assert ".pf-nav-beta-overlay" in styles
    assert ".pf-nav-beta-chip" in styles

def test_trends_split_files_keep_feature_homes():
    benchmark = (JS / "portfolio-trends-benchmark.js").read_text(encoding="utf-8")
    trends = (JS / "portfolio-trends.js").read_text(encoding="utf-8")
    group_weight = (JS / "portfolio-trends-group-weight.js").read_text(encoding="utf-8")
    composition = (JS / "portfolio-group-composition.js").read_text(encoding="utf-8")
    html = (STATIC / "index.html").read_text(encoding="utf-8")

    # 본체: NAV/평가금액 차트 렌더, 수익률 카드, 기간/Y축 동기화, 공용 차트 헬퍼.
    assert "async function renderNavChart(data)" in trends
    assert "async function renderValueChart(data)" in trends
    assert "function renderNavReturns(data)" in trends
    assert "function onNavYZeroToggle()" in trends
    assert "function onValueYZeroToggle()" in trends
    assert "function _navZoomToDays(days)" in trends
    assert "function _valueZoomToDays(days)" in trends
    assert "function _updateNavCagrCard(" in trends
    assert "function _updateValueCagrCard(" in trends
    assert "function _chartZoomWindow(" in trends
    assert "function _chartWindowFromInstance(" in trends
    assert "function _applyVisibleYAxis(" in trends
    assert "function _updateChartRangeLabel(" in trends
    assert "function _isMobileChartMode()" in trends
    # 비교지수: 칩 선택 → 히스토리 fetch/캐시 → NAV 재렌더 + beta 오버레이.
    assert "async function onBenchToggle()" in benchmark
    assert "function _getSelectedBenchmarks()" in benchmark
    assert "let _benchCache = {};" in benchmark
    assert "let _benchRatios = {};" in benchmark
    assert "/api/portfolio/benchmark-history" in benchmark
    assert "await renderNavChart(_navChartData);" in benchmark
    # 그룹 비중: 100% 누적 차트 + 구성 drill-down 진입. 색상 팔레트는
    # portfolio-group-composition.js 와 공유하므로 그보다 먼저 로드된다.
    assert "function _prepareGroupWeightChartData(rows)" in group_weight
    assert "async function renderGroupWeightChart(rows)" in group_weight
    assert "const _GROUP_WEIGHT_COLORS = [" in group_weight
    assert "pfShowGroupComposition(card.dataset.group || '')" in group_weight
    assert "_GROUP_WEIGHT_COLORS[idx % _GROUP_WEIGHT_COLORS.length]" in composition
    assert html.find("./js/portfolio-trends-group-weight.js") < html.find("./js/portfolio-group-composition.js")
    # 이동한 심볼이 본체에 중복 정의로 남지 않는다.
    assert "function _computeReturnStats" not in trends
    assert "function _updateNavBetaOverlay(" not in trends
    assert "_GROUP_WEIGHT_COLORS = [" not in trends
    assert "function renderGroupWeightChart" not in trends

def test_performance_tab_includes_group_weight_trend():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    styles = _all_css()
    data = (JS / "portfolio-data.js").read_text(encoding="utf-8")
    performance = (JS / "portfolio-performance.js").read_text(encoding="utf-8")
    trends = (JS / "portfolio-trends.js").read_text(encoding="utf-8")
    group_weight = (JS / "portfolio-trends-group-weight.js").read_text(encoding="utf-8")
    chart = (JS / "portfolio-trend-chart.js").read_text(encoding="utf-8")
    composition = (JS / "portfolio-group-composition.js").read_text(encoding="utf-8")

    assert "pfGroupWeightChart" in html
    assert "pfGroupCompositionChart" in html
    assert "#pfGroupWeightChart" in styles
    assert "#pfGroupCompositionChart" in styles
    assert ".pf-group-composition-wrap" in styles
    assert "background: transparent" in styles
    assert "100% 누적 면적 차트" in html
    assert "async function pfLoadNavHistory" in data
    assert "_pfNavHistoryPromise" in data
    assert "/api/portfolio/group-weight-history" in performance
    assert "pfLoadGroupWeightHistory" in performance
    assert "_performanceLoadSeq" in performance
    assert "const [navResp, cfResp, groupResp] = await Promise.all" not in performance
    assert "renderGroupWeightChart(groupWeightData)" in performance
    assert "async function renderGroupWeightChart(rows)" in group_weight
    assert "async function _waitForChartContainer" in trends
    assert "container.offsetParent === null" in trends
    assert "container.offsetParent === null" in group_weight
    assert "/api/portfolio/group-constituent-history" in composition
    assert "async function pfShowGroupComposition(groupName)" in composition
    assert "_groupCompositionRequestSeq" in composition
    assert "stack: 'groupComposition'" in composition
    assert "stock_count" in group_weight
    assert "stack: 'groupWeight'" in group_weight
    assert "areaStyle: { opacity:" in group_weight
    assert "stack: series.stack || null" in chart
    assert "stackedIndexes.add(seriesIdx)" in chart
    assert "#pfPerformanceTab" in styles
    assert "width: 100%;" in styles
    assert "max-width: 1180px" not in styles[styles.find("#pfPerformanceTab"):styles.find(".pf-deep-head")]
    assert "grid-template-columns: minmax(0, 1fr);" in styles
    assert "return `${parts[0]}-${parts[1]}`;" in chart
    assert "{ label: '전일 NAV'" not in trends
    assert "_periodPctByCalendarDays(data, navValues, 7)" in trends

def test_performance_tab_includes_risk_panel():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    styles = _all_css()
    performance = (JS / "portfolio-performance.js").read_text(encoding="utf-8")
    risk = (JS / "portfolio-risk.js").read_text(encoding="utf-8")

    # '리스크' 카드는 성과 탭의 NAV 수익률 요약(#pfNavReturns) 바로 다음,
    # 평가금액 추이 앞에 산다. 윈도 버튼은 기존 .vp-btn 스타일 재사용.
    assert 'id="pfRiskWrap"' in html
    assert 'id="pfRiskWindowBtns"' in html
    assert 'id="pfRiskContent"' in html
    assert html.find('id="pfNavReturns"') < html.find('id="pfRiskWrap"')
    assert html.find('id="pfRiskWrap"') < html.find('id="pfValueChart"')
    # 성과 탭이 보일 때만 lazy 로드(pfSwitchTab 경유) — 앱 시작 시 조회 금지.
    assert "if (typeof pfLoadRiskPanel === 'function') pfLoadRiskPanel();" in performance
    # 기능 홈: fetch/렌더/윈도 전환/메모는 portfolio-risk.js.
    assert "async function pfLoadRiskPanel(" in risk
    assert "function pfRiskSetWindow(" in risk
    assert "function _pfRenderRiskPanel(" in risk
    assert "/api/portfolio/risk?window=" in risk
    assert "const _pfRiskCache = {};" in risk
    # 백그라운드 로드 — 오류는 silent 보고 + 패널 내 안내.
    assert "reportApiError(e, '리스크 지표', { silent: true });" in risk
    # 데이터 부족 시 친절한 빈 상태 문구.
    assert "데이터가 부족합니다" in risk
    # 최고/최악 월간 타일 + 값 없는 베타·상관은 빈 타일 대신 생략.
    assert "'최고 월간'" in risk
    assert "'최악 월간'" in risk
    assert "베타·상관계수는 생략" in risk
    # 포맷터는 portfolio-render.js / utils.js 공용 헬퍼 재사용(중복 정의 금지).
    assert "function fmtPct(" not in risk
    assert "function returnClass(" not in risk
    assert "function escapeHtml(" not in risk
    # 스타일: 타일은 .pf-nav-ret-card 재사용, 좁은 화면에선 2열 그리드.
    assert ".pf-risk-grid" in styles
    assert ".pf-risk-empty" in styles
    assert ".pf-risk-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }" in styles
    # 서브라벨이 긴 MDD 타일은 두 칸 폭(날짜 잘림 방지).
    assert ".pf-risk-grid .pf-risk-tile-wide { grid-column: span 2; }" in styles
    assert "'pf-risk-tile-wide'" in risk

def test_performance_tab_includes_rebalance_panel():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    styles = _all_css()
    performance = (JS / "portfolio-performance.js").read_text(encoding="utf-8")
    rebalance = (JS / "portfolio-rebalance.js").read_text(encoding="utf-8")
    alerts = (JS / "portfolio-alerts.js").read_text(encoding="utf-8")

    # '리밸런싱' 카드는 기간 보고서 다음, 평가금액 추이 앞에 산다.
    # 에디터는 모달이 아닌 인라인 리스트.
    assert 'id="pfRebalanceWrap"' in html
    assert 'id="pfRebalanceContent"' in html
    assert 'id="pfRebalanceEditor"' in html
    assert 'id="pfRebalanceAlertCb"' in html
    # 구성·위험 묶음에서 그룹 비중 추이 다음에 산다.
    assert html.find('id="pfDeepExposure"') < html.find('id="pfGroupWeightWrap"') < html.find('id="pfRebalanceWrap"')
    assert html.find('id="pfRebalanceWrap"') < html.find('id="pfDeepIncome"')
    # 성과 탭이 보일 때만 lazy 로드(pfSwitchTab 경유) — 앱 시작 시 조회 금지.
    assert "if (typeof pfLoadRebalancePanel === 'function') pfLoadRebalancePanel();" in performance
    # 기능 홈: 보고서 fetch/렌더, 목표 에디터(PUT 전체 교체), 알림 토글.
    assert "async function pfLoadRebalancePanel(" in rebalance
    assert "function _pfRenderRebalanceReport(" in rebalance
    assert "'/api/portfolio/rebalance'" in rebalance
    assert "'/api/portfolio/rebalance/targets'" in rebalance
    assert "method: 'PUT'" in rebalance
    assert "목표 비중을 설정하면 이탈 현황이 표시됩니다." in rebalance
    # 이탈 시 알림 = rebalance_drift 규칙(사용자당 singleton, 임계값 없음).
    assert "alert_type: 'rebalance_drift'" in rebalance
    assert "/api/notifications/alerts" in rebalance
    assert "리밸런싱 — 목표 비중 이탈 시" in alerts
    # 백그라운드 로드는 silent, 사용자 조작(저장/토글)은 토스트.
    assert "reportApiError(e, '리밸런싱 현황', { silent: true });" in rebalance
    assert "reportApiError(e, '리밸런싱 목표 저장');" in rebalance
    assert "reportApiError(e, '리밸런싱 이탈 알림');" in rebalance
    # 포맷터는 공용 헬퍼 재사용(중복 정의 금지).
    assert "function fmtPct(" not in rebalance
    assert "function fmtKrw(" not in rebalance
    assert "function escapeHtml(" not in rebalance
    # 스타일: 빈 상태는 .pf-risk-empty 재사용, 에디터 행은 모바일 2열 접기.
    assert ".pf-rebal-table" in styles
    assert ".pf-rebal-editor-row" in styles
    assert ".pf-rebal-editor-row { grid-template-columns: repeat(2, minmax(0, 1fr)); }" in styles

def test_portfolio_includes_action_board_and_linked_signal_badges():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    styles = _all_css()
    data = (JS / "portfolio-data.js").read_text(encoding="utf-8")
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")
    action_board = (JS / "portfolio-action-board.js").read_text(encoding="utf-8")

    # 액션 보드는 opt-in: 기본 hidden 상태이고 탭 바의 작은 버튼으로만 연다.
    assert 'id="pfActionBoard"' in html
    assert 'id="pfActionBoardContent"' in html
    assert 'id="pfActionBoardToggle"' in html
    assert 'aria-controls="pfActionBoard"' in html
    assert html.find('id="pfSummary"') < html.find('id="pfActionBoard"')
    assert html.find('id="pfActionBoard"') < html.find('class="pf-tab-bar"')
    assert "./js/portfolio-render.js" in html
    assert html.find("./js/portfolio-render.js") < html.find("./js/portfolio-action-board.js")

    # 포트폴리오 데이터 로드 후에도 사용자가 켠 경우에만 오늘 액션을 갱신한다.
    assert "typeof pfActionBoardIsEnabled === 'function'" in data
    assert "&& pfActionBoardIsEnabled()" in data
    assert "void pfLoadActionBoard({ force: true });" in data
    assert "/api/portfolio/action-board" in action_board
    assert "/api/portfolio/action-board/queue/" in action_board
    assert "PF_ACTION_BOARD_ENABLED_KEY" in action_board
    assert "function pfToggleActionBoard(" in action_board
    assert "function pfActionBoardIsEnabled(" in action_board
    assert "board.hidden = true;" in action_board
    assert "function pfActionBoardBadgesForCode(" in action_board
    assert "PfActionBoard.signalsByCode" in action_board

    # 연결 프로젝트 신호 배지도 보드 opt-in 후에만 보유종목 행 옆에 노출된다.
    assert "if (!pfActionBoardIsEnabled()) return '';" in action_board
    assert "pfActionBoardBadgesForCode(r.stock_code)" in render
    assert ".pf-action-board" in styles
    assert ".pf-action-toggle" in styles
    assert ".pf-action-card" in styles
    assert ".pf-linked-signal-badge" in styles

def test_performance_tab_includes_dividend_calendar_panel():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    styles = _all_css()
    performance = (JS / "portfolio-performance.js").read_text(encoding="utf-8")
    divcal = (JS / "portfolio-dividends-calendar.js").read_text(encoding="utf-8")

    # '배당 캘린더' 카드는 손익·현금 묶음에서 세금 카드 다음, 자금 입출금 앞에 산다.
    assert 'id="pfDivCalWrap"' in html
    assert 'id="pfDivCalContent"' in html
    assert html.find('id="pfDeepIncome"') < html.find('id="pfTaxWrap"') < html.find('id="pfDivCalWrap"')
    assert html.find('id="pfDivCalWrap"') < html.find('id="pfCashflowWrap"') < html.find('id="pfDeepRecords"')
    # 성과 탭이 보일 때만 lazy 로드(pfSwitchTab 경유) — 앱 시작 시 조회 금지.
    assert "if (typeof pfLoadDividendCalendarPanel === 'function') pfLoadDividendCalendarPanel();" in performance
    # 기능 홈: fetch/렌더/월 펼침은 portfolio-dividends-calendar.js.
    assert "async function pfLoadDividendCalendarPanel(" in divcal
    assert "function _pfRenderDividendCalendar(" in divcal
    assert "function pfDivCalToggleMonth(" in divcal
    assert "/api/portfolio/dividend-calendar?months=12" in divcal
    # 빈 상태 + 확정/예상 배지 + 기준일은 월 합계 제외 안내.
    assert "보유 종목의 배당 정보가 수집되면 표시됩니다." in divcal
    assert "확정" in divcal and "예상" in divcal
    assert "월 합계에서 제외" in divcal
    # 백그라운드 로드는 silent 보고 + 패널 내 안내.
    assert "reportApiError(e, '배당 캘린더', { silent: true });" in divcal
    # 포맷터는 공용 헬퍼 재사용(중복 정의 금지).
    assert "function fmtKrw(" not in divcal
    assert "function escapeHtml(" not in divcal
    # 월별 표 + 예상·임박 구분 + 모바일 가로 스크롤과 기준일 열 고정.
    assert ".pf-divcal-month" in styles
    assert ".pf-divcal-event" in styles
    assert ".pf-divcal-badge.confirmed" not in styles
    assert ".pf-divcal-event.pf-divcal-est" in styles
    assert ".pf-divcal-event.pf-divcal-upcoming .pf-divcal-pay-day" in styles
    assert ".pf-divcal-table-scroll" in styles
    assert ".pf-divcal-table .pf-divcal-record-date { position: sticky; left: 0;" in styles

def test_color_heat_mode_shares_one_state_source_across_render_and_tick():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    styles = _all_css()
    store = (JS / "portfolio-store.js").read_text(encoding="utf-8")
    shell = (JS / "portfolio-shell.js").read_text(encoding="utf-8")
    heat = (JS / "portfolio-heat.js").read_text(encoding="utf-8")
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")
    data = (JS / "portfolio-data.js").read_text(encoding="utf-8")
    events = (JS / "portfolio-events.js").read_text(encoding="utf-8")

    # 등락률 셀 렌더 경로가 둘(전체 재렌더 / WS tick in-place)이라 상태 계산은
    # portfolio-heat.js 한 곳에 모으고 양쪽이 같은 진입점을 쓴다.
    assert html.find("./js/portfolio-heat.js") < html.find("./js/portfolio-render.js")
    assert "heatMode: true" in store
    assert "function pfHeatRowState" in heat
    assert "function pfChangeCellHtml" in heat
    assert "function pfHeatRowAttrs" in heat
    assert "function pfHeatApplyRow" in heat
    assert "const changeCell = pfChangeCellHtml(r);" in render
    assert "const heatAttrs = pfHeatRowAttrs(r);" in render
    assert '<td class="pf-col-num pf-col-changepct">${changeCell}</td>' in render
    assert 'return `<tr data-code="${safeCode}"${heatAttrs}${pair.attrs}>' in render
    assert "setHtml('.pf-col-changepct', pfChangeCellHtml(heatRow));" in data
    assert "pfHeatApplyRow(tr, heatRow);" in data

    # 게이지 분모는 "지금 보이는 행들"의 최대 등락률 — 필터/검색마다 다시 잡는다.
    assert "pfHeatSetScale(rows);" in render
    assert "pfHeatUpdateSummary(rows);" in render

    # 상/하한가는 근사 ±30% 가 아니라 호가단위에 정렬된 정확한 값으로 판정한다
    # (services/krx_limits.py 와 동일 규칙).
    assert "function pfKrxTickSize" in heat
    assert "function pfKrxUpperLimit" in heat
    assert "function pfKrxLowerLimit" in heat
    assert "const PF_KRX_TICK_BANDS" in heat
    assert "^[0-9][0-9A-Z]{5}$" in heat

    # 상/하한가는 오늘(KST) 거래일 스냅샷에만 선다 — 며칠 지난 시세는
    # price/previous_close 가 함께 멈춰 있어 가격 비교만으로는 계속 상한가로
    # 보이고, 며칠 뒤 첫 접속에 축포가 터진다. 판정은 utils.js 의 날짜
    # 파서를 쓰므로 로드 순서(utils → heat)가 계약이다.
    assert "function pfHeatQuoteIsToday" in heat
    assert "if (!pfHeatQuoteIsToday(row)) return null;" in heat
    assert "quoteSnapshotDateValue(row && row.quote)" in heat
    assert html.find("./js/utils.js") < html.find("./js/portfolio-heat.js")

    # 토글은 컬럼 토글 줄 맨 앞 버튼 + 오늘의 급등/급락 요약.
    assert 'id="pfHeatToggle"' in shell
    assert 'id="pfHeatSummary"' in shell
    assert "wrap.innerHTML = heatToggle + compactToggle + colToggles;" in shell
    assert "pfToggleHeatMode();" in events
    assert "const PF_HEAT_MODE_KEY = 'pf_heat_mode';" in heat

    # 상/하한 라벨은 등락률 옆에 덧붙이지 않고 같은 칸에서 교대로 뜬다 —
    # 칸 폭이 라벨 때문에 넓어지지 않게(겹친 그리드 + 교대 애니메이션).
    assert '<span class="pf-heat-swap">' in heat
    assert "pf-heat-limit-tag" not in heat
    assert ".pf-heat-swap {\n  display: inline-grid;" in styles
    assert "@keyframes pfHeatSwapPct" in styles
    assert "@keyframes pfHeatSwapTag" in styles

    # 컬러 모드는 실제 보유분(수량 > 0)에만 걸고, 상/하한가는 컬러 모드 밖에서도
    # 부호 대신 화살표로 구분된다.
    assert "function pfHeatAppliesTo" in heat
    assert "function pfHeatQty" in heat
    assert "function pfLimitPctText" in heat
    assert "function pfPlainChangeCell" in heat
    assert "const contents = pfHeatAppliesTo(row) ? pfHeatChangeCell(row) : pfPlainChangeCell(row);" in heat
    assert ".pf-limit-mark" in styles

    # 축포는 "보고 있는 동안 상한가로 넘어가는 순간"에만 — 첫 관찰(이미 상한가로
    # 마감한 종목·지난 스냅샷)은 상태만 기억하고 넘어가고, 그 순간에 못 띄우면
    # (안 보는 탭 / 이미 떠 있음) 큐에 쌓지 않고 버린다.
    assert "function pfHeatTrackLimit" in heat
    assert "function pfHeatCelebrate" in heat
    assert "pfHeatTrackLimit(row, state);" in heat
    assert "if (!known || !limit) return;" in heat
    assert "if (document.hidden) return false;" in heat
    assert "if (document.querySelector('.pf-fx')) return false;" in heat
    assert "setTimeout" not in heat[heat.find("function pfHeatTrackLimit"):heat.find("function _pfFxBannerNames")]
    assert "pointer-events: none;" in styles[styles.find(".pf-fx {"):styles.find(".pf-fx-veil")]
    assert "@keyframes pfFxFall" in styles

    # 스타일: 행 틴트는 background-image 라 zebra/flash 를 죽이지 않고,
    # 상/하한가에서만 애니메이션을 과장하며, 동작 줄이기 설정을 존중한다.
    assert "body.pf-heat-mode" in styles
    assert 'body.pf-heat-mode .pf-table tbody tr[data-heat-dir] {\n  background-image: linear-gradient(' in styles
    assert 'body.pf-heat-mode .pf-table tbody tr[data-heat-limit] {' in styles
    assert "@keyframes pfHeatSweep" in styles
    assert "@keyframes pfHeatRowGlow" in styles
    assert ".pf-heat-gauge" in styles
    assert "calc(var(--pf-heat-ratio, 0) * 100%)" in styles
    reduced = styles[styles.find("@media (prefers-reduced-motion: reduce)", styles.find(".pf-heat-toggle")):]
    assert "animation: none !important;" in reduced

def test_portfolio_memo_column_is_last_and_hidden_by_default():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    shell = (JS / "portfolio-shell.js").read_text(encoding="utf-8")
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")
    actions = (JS / "portfolio-actions.js").read_text(encoding="utf-8")
    styles = _all_css()

    # 메모는 데이터 컬럼 중 마지막 — 액션 버튼 칸 바로 앞.
    assert '<th class="pf-col-memo" scope="col">메모</th>\n            <th class="pf-col-act">' in html
    # 다른 컬럼과 같은 토글 대상이되 기본은 숨김.
    assert "{ key: 'memo',      cls: 'pf-col-memo',       label: '메모',      defaultVisible: false }," in shell

    # 행 3종(읽기/편집/합계) 모두에 셀이 있어야 컬럼을 숨겼을 때 열이 안 밀린다.
    assert '<td class="pf-col-memo">${memoCell}</td>' in render
    assert 'id="pfEditMemo"' in render
    assert '<td class="pf-col-memo"></td>' in render
    # 편집 중 재렌더에도 입력값이 보존되는 input 목록에 포함.
    assert "'pfEditCreatedAt', 'pfEditMemo'" in render

    # tfoot 셀 순서는 thead/tbody 와 같아야 한다 — 어긋나면 컬럼을 숨겼을 때
    # 합계행만 한 칸씩 밀린다.
    foot = render[render.find("tfoot.innerHTML = `<tr>"):]
    foot = foot[:foot.find("</tr>`")]
    order = [c for c in ("pf-col-curprice", "pf-col-benchmark", "pf-col-invested", "pf-col-buyprice")]
    assert sorted(order, key=foot.find) == order

    # 저장은 값이 바뀐 경우에만 payload 에 실는다 (미전달 = 기존값 유지).
    assert "if (memo !== String(existingItem?.memo || '')) body.memo = memo;" in actions
    assert "if ('memo' in data) item.memo = data.memo;" in actions

    # 폭이 부족하면 메모 칸 안에서만 줄바꿈 — 다른 칸은 한 줄 유지.
    assert ".pf-col-memo {" in styles
    assert "white-space: normal;" in styles[styles.find(".pf-col-memo {"):]

def test_portfolio_quote_ticks_refresh_summary_without_debouncing_forever():
    app = (JS / "app-main.js").read_text(encoding="utf-8")
    render = (JS / "portfolio-render.js").read_text(encoding="utf-8")

    assert "function _queuePortfolioSummaryRender()" in app
    assert "renderPortfolio({ summaryOnly: true })" in app
    assert "_queuePortfolioSummaryRender();" in app
    assert "if (_pfDeferredRenderTimer) return;" in app
    assert "clearTimeout(_pfDeferredRenderTimer)" not in app
    assert "function renderPortfolio(options = {})" in render
    assert "const summaryOnly = !!(options && options.summaryOnly);" in render
    assert "if (summaryOnly) return;" in render

def test_performance_tab_has_sticky_anchor_nav_covering_every_card():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    styles = _all_css()

    # 심층 분석 탭이 카드 15개짜리 단일 스크롤이라 탐색성이 낮았다(UX 감사 P2⑥).
    # 카드를 네 묶음으로 나누고, 순수 <a href="#id"> 앵커라 JS 없이 동작한다 —
    # 묶음과 카드 id 가 전부 존재하고, 카드는 자기 묶음 안에 내비와 같은 순서로 있어야 한다.
    sections = {
        "pfDeepPerformance": ["pfNavWrap", "pfRiskWrap", "pfPeriodPerformanceWrap", "pfValueWrap", "pfGhostWrap"],
        "pfDeepExposure": ["pfExposureWrap", "pfGroupWeightWrap", "pfRebalanceWrap"],
        "pfDeepIncome": ["pfAttributionWrap", "pfTaxWrap", "pfDivCalWrap", "pfCashflowWrap"],
        "pfDeepRecords": ["pfPeriodReportWrap", "pfThesisWrap", "pfJournalWrap", "pfAiWrap"],
    }
    nav_start = html.find('<nav class="pf-deep-anchors"')
    nav_end = html.find("</nav>", nav_start)
    assert nav_start != -1 and nav_end != -1
    anchor_block = html[nav_start:nav_end]
    tab_end = html.find("<!-- /pfPerformanceTab -->")
    nav_cursor = 0
    body_cursor = nav_end
    for section_id, card_ids in sections.items():
        for target_id in [section_id, *card_ids]:
            link = anchor_block.find(f'href="#{target_id}"', nav_cursor)
            assert link != -1, f"missing or misordered anchor link for #{target_id}"
            nav_cursor = link
            target = html.find(f'id="{target_id}"', body_cursor)
            assert target != -1, f"missing or misordered scroll target #{target_id}"
            body_cursor = target
        assert f'<div class="pf-deep-nav-group" data-section="{section_id}">' in anchor_block
        assert f'<section class="pf-deep-section" id="{section_id}"' in html
    assert body_cursor < tab_end
    # 내비에 없는 카드가 생기면 점프할 길이 없다.
    cards = re.findall(r'class="[^"]*\bpf-analysis-card(?![-\w])[^"]*"', html[nav_end:tab_end])
    assert len(cards) == sum(len(ids) for ids in sections.values())

    # 스크롤 위치에 따라 보고 있는 묶음만 펼친다. 스크립트가 없으면 전부 펼친 채로 남는다.
    performance = (JS / "portfolio-performance.js").read_text(encoding="utf-8")
    assert "function pfInitDeepNav()" in performance
    assert "pfInitDeepNav();" in performance[performance.find("function pfSwitchTab("):]
    assert ".pf-deep-anchors.is-spy .pf-deep-nav-group:not(.is-active) .pf-deep-anchor-link { display: none; }" in styles

    # 모바일 슬림 헤더(--m-header-h, 데스크톱에선 미정의라 0px 로 빠짐) 밑에 붙고,
    # 점프 대상은 헤더 + 이 바 높이만큼 scroll-margin 을 둬 제목이 가려지지 않는다.
    assert "top: var(--m-header-h, 0px);" in styles


def test_portfolio_xray_card_structure():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    performance = (JS / "portfolio-performance.js").read_text(encoding="utf-8")
    accounts = (JS / "portfolio-accounts.js").read_text(encoding="utf-8")
    exposure = (JS / "portfolio-exposure.js").read_text(encoding="utf-8")
    styles = _all_css()

    # 구성·위험 묶음의 첫 카드다(성과 묶음 뒤, 수익 분해 앞). 점프 내비로도 갈 수 있다.
    assert html.find('id="pfRiskWrap"') < html.find('id="pfDeepExposure"') < html.find('id="pfExposureWrap"') < html.find('id="pfAttributionWrap"')
    assert 'href="#pfExposureWrap"' in html
    assert 'id="pfExposureContent"' in html
    # 심층 분석 진입 때 지연 로드하고, 리스크 스크립트 다음에 등록한다.
    assert '<script data-feature="portfolio-performance" data-src="./js/portfolio-exposure.js"></script>' in html
    assert html.find("./js/portfolio-risk.js") < html.find("./js/portfolio-exposure.js")
    assert "if (typeof pfLoadExposurePanel === 'function') pfLoadExposurePanel();" in performance
    # 탭이 열려 있는 동안 계좌를 바꾸면 다시 계산하고, 로그아웃하면 메모를 지운다.
    assert "pfActiveTab === 'performance') pfLoadExposurePanel();" in accounts
    assert "pfResetExposurePanel();" in accounts
    # 기능 홈과 계좌 필터.
    assert "async function pfLoadExposurePanel(" in exposure
    assert "/api/portfolio/exposure" in exposure
    assert "account_id=" in exposure
    assert ".pf-xray-bar" in styles
    assert ".pf-xray-heatmap" in styles
    # X-Ray 규칙이 다른 카드의 미디어 쿼리 안에 갇히면 데스크톱에서 통째로 사라진다
    # (2026-11 머지에서 닫는 중괄호가 빠져 실제로 그랬다). 파일의 중괄호 짝을 고정한다.
    portfolio_css = (STATIC / "css" / "portfolio.css").read_text(encoding="utf-8")
    assert portfolio_css.count("{") == portfolio_css.count("}")
    xray_rule = portfolio_css.find("\n.pf-xray-stats {")
    assert xray_rule != -1
    assert portfolio_css.rfind("@media", 0, xray_rule) < portfolio_css.rfind("\n}\n", 0, xray_rule)


def test_performance_tab_includes_ghost_portfolio_card():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    styles = _all_css()
    ghost_js = (JS / "portfolio-ghost.js").read_text(encoding="utf-8")
    performance = (JS / "portfolio-performance.js").read_text(encoding="utf-8")

    assert 'id="pfGhostWrap"' in html
    assert 'id="pfGhostContent"' in html
    assert '<a class="pf-deep-anchor-link" href="#pfGhostWrap">유령 비교</a>' in html
    assert html.find('id="pfValueWrap"') < html.find('id="pfGhostWrap"') < html.find('id="pfDeepExposure"')
    assert '<script data-feature="portfolio-performance" data-src="./js/portfolio-ghost.js"></script>' in html
    assert html.find("./js/portfolio-journal.js") < html.find("./js/portfolio-ghost.js")
    assert "if (typeof pfLoadGhostPanel === 'function') pfLoadGhostPanel();" in performance
    assert "async function pfLoadGhostPanel(" in ghost_js
    assert "/api/portfolio/ghost" in ghost_js
    assert "stockLinkHtml(" in ghost_js
    assert ".pf-ghost-headline" in styles
    assert ".pf-ghost-postsale-table" in styles
    section = html[html.find('id="pfGhostWrap"'):html.find('id="pfDeepExposure"')]
    assert "<input" not in section and "<form" not in section
