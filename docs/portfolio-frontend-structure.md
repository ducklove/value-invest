# Portfolio Frontend Structure

작성일: 2026-04-30 · 갱신: 2026-09-30 (생태계 셸·utils.js 공용 헬퍼 의존성 반영)

`static/js/portfolio.js`가 4,000줄을 넘으면서 작은 UI 변경이 실시간 시세, 그래프, 메뉴, 태그, 현금흐름에 예상치 못한 영향을 주는 상태가 되었다. 1차 리팩토링은 빌드 시스템을 새로 도입하지 않고, classic script 전역 계약과 실행 순서를 유지하면서 기능별 파일 경계를 나누는 방식으로 진행했다.

## Script Order

2026-09-08: `utils.js` 다음의 `feature-loader.js`가 화면별 classic script를
필요할 때 로드한다. `index.html`의 `data-feature`·`data-src`가 로드 목록이며,
같은 그룹의 파일은 HTML 순서대로 실행한다. 성공한 파일은 재실행하지 않고,
실패한 파일부터 재시도한다. `core/static_routes.py`는 `href`/`src`/`data-src`에
파일별 콘텐츠 해시(`?v=` sha1 앞 10자, `core/runtime.AssetManifest`)를 붙이고, 현재 해시와
같은 요청만 `immutable`로 캐시한다(2026-09-30).

- 심층 분석 진입: 수익 분해, 세금 추정, 논거, 보고서, 리스크, X-Ray, 리밸런싱, 배당, 투자일지 9개.
- [자산 통합관리](household-assets.md)는 `portfolio-household.js` → `portfolio-household-ledger.js` 순으로 불러온다.
- 매매 기록 열기: `portfolio-trades.js` (`trades` 그룹). 현금·현물의 원자적 변경과 재시도 계약은 [매매 기록](portfolio-trades.md)을 따른다.
- 개별 등록의 초기 잔고 입력·보유분 정리 선택 창: `portfolio-add-search.js`. 초안은 창 안에서만 유지하고 저장 전 보유 목록에 넣지 않는다. 매수·매도는 같은 `trades` 그룹으로 종목과 입력 기본값을 전달한다.
- NH 선물 롤오버: 보유종목 계좌 도구줄(NH 국내선물 계좌를 골랐거나 합산 화면에 그런 계좌가 하나뿐일 때)과 계좌 관리 카드의 버튼이 `portfolio-rollover.js`(`rollover` 그룹)를 로드해 연다. 실제 주문 계약은 [주식선물 롤오버](futures-rollover.md)를 따른다.
- NH 국내주식 주문: 보유종목 행의 `.js-pf-order` 버튼(NH 국내주식 계좌가 있을 때, `pfHasOrderAccount()` — 연동 계좌·합산 보기의 메타데이터 모드(`pfAccountNeedsSelection()`) 분기 **밖**에 둬야 NH 사용자에게 보인다), 휴대폰처럼 행 버튼 열이 숨는 화면을 위한 종목분석 "내 포지션" 바의 `.js-ap-order`(`analysis-position.js`, 계좌 목록이 없으면 `pfLoadAccounts()`로 받아 판단)와 `?order=` 딥링크가 `portfolio-broker-order.js` → `portfolio-algo-order.js` → `portfolio-algo-switch.js`(`order` 그룹)를 순서대로 로드해 `pfOpenBrokerOrder(code, options)`로 연다. 같은 파일의 주문 API 키 창은 계좌 관리 카드에서 연다. 실시간 호가는 `QuoteManager.watchOrderbook(accountId, code, venue)`와 window `vi:orderbook`·`vi:orderbook_status` 이벤트(시장 `venue` 포함)로 받는다. 주문 시장(SOR·KRX·NXT)은 `/api/orders/book` 응답의 `venue`·`venues`로 버튼을 그린다. `portfolio-algo-order.js`는 주문 창의 "분할 주문" 모드(가격 한도 5종·과거 분포 밴드·확인/등록·분할 주문 현황·10초 폴링·이력 펼침)를, `portfolio-algo-switch.js`는 "교체 매매" 모드(짝 후보 선택·매도가능수량 조회·양쪽 한도 실시간 계산·자회사 비중 안내·확인/등록·두 다리 현황·10초 폴링·이력 펼침)를 담당한다. 계약은 [주문 API](order-api.md), [분할 주문](algo-orders.md), [교체 매매](algo-switch.md).
- 분배금 출금: `portfolio-distributions.js` (`distributions` 그룹). 수동 배당 수취 입력은 제거했다. 기존 원장과 NAV·총수익 분리 계약은 [배당 기록과 분배금](dividend-receipts.md)을 따른다.
- 도구 진입: `insights.js`, `screener.js`, `masters.js`를 각 화면에서 로드.
- 기회 보드 `/opportunities`: `opportunity-board.js`를 `opportunities` 그룹으로 지연 로드한다. 스타일은 `labs.css`, 점수·순위 규칙은 [연결 프로젝트](linked-projects.md#기회-보드와-종목-360)를 따른다.
- 퀀트 운용실 `/quant`: `quant-research.js` → `quant-scanner.js` → `quant-basis.js`를 `quant` 그룹으로 지연 로드한다. 첫 화면은 전체 순회·후보 호가 감시이며 기존 연구는 접힌 보조 메뉴다. 스타일은 `labs.css`, [감시 설계·현재 구현 범위](realtime-arbitrage-terminal.md)와 [퀀트 연구 안내](quant-research.md)를 따른다.
- `switchView()`·`pfSwitchTab()`은 필요한 파일이 준비되면 화면을 열며, 그 사이
  사용자가 다른 탭을 선택하면 이전 전환을 적용하지 않는다. 전환 후 스크롤 등
  후속 동작이 필요한 호출자는 반환값을 `await`한다.
- 보유종목 진입 시 로컬 JS 요청은 52개에서 42개로 줄었다. 빌드·압축 전 JS
  파일 합계는 약 17% 감소했으며, 실제 전송량·기기별 로딩 시간 측정값은 아니다.
- 숨겨진 투자 대시보드의 초기 요청은 실행하지 않는다. 해당 화면을 열면
  `switchView()`가 데이터를 불러온다.

포트폴리오 공용 상태·차트·이벤트 연결 파일은 계속 미리 로드한다. 아래 목록은
파일의 책임과 의존 순서를 나타내며, 지연 그룹은 별도로 첫 진입할 때 실행된다.

2026-09-05: `utils.js`보다 먼저 `js/vendor/marked.js`·`js/vendor/purify.js`를
defer로 로드한다. CDN의 가변 버전 대신 저장소에 포함한 고정 원본을 사용한다.
`initApp()`은 인증 후 URL에 맞는 화면을 먼저 열고 최근 목록·시장 지표·시장바 설정을
병렬로 준비한다. 브라우저 계약 검증은 `npm run test:e2e`로 실행한다.

2026-09-30 (생태계 통합): `<head>`의 `<!-- vc:theme-boot -->` 블록이 모든 스타일시트보다
먼저 테마를 정한다(`?theme=light|dark` > localStorage `theme` > OS 설정, `?theme`은 저장하지
않음). 블록 내용의 정본은 `static/ecosystem/vc-theme-boot.js`이고 손으로 고치지 않는다 —
`node scripts/sync-ecosystem.mjs`가 허브 index.html 블록까지 검증하고 `--write`가 재생성한다.
`search.js`의 테마 코드도 같은 우선순위를 따르며, 저장된 선택이 없으면 OS 설정 변경을 따라간다.

CSS: 생태계 공통 토큰 `./static/ecosystem/vc-tokens.css`가 분할 CSS 계약(`base.css`→…→`labs.css`)
**바로 앞**에 온다. `--vc-*` 변수만 정의하고 값은 `base.css`와 같아 허브 화면은 바뀌지 않는다
(부수 효과는 `color-scheme` 선언과 `vc-shell` 높이 예약뿐). 허브 CSS는 `var(--vc-*)`를 쓰지 않는다.

`static/index.html`은 아래 순서로 포트폴리오 기능을 로드한다. 순서가 곧 의존성 계약이므로 임의로 바꾸지 않는다.

0. `./static/ecosystem/vc-shell.js`: 생태계 도구 전환(`<vc-shell tool="value-invest" variant="menu">`,
   헤더의 테마 토글 옆)과 `VCShell` API(아이콘 스프라이트 등). 의존성 없음 — `utils.js` 앞.
1. `utils.js`: 공통 API fetch, 포맷, 앱 설정, markdown 렌더링. 2026-09-30부터 아래 공용 헬퍼도
   여기 있다 — 뒤에 오는 파일(지연 그룹 포함)은 사본을 두지 말고 이것을 쓴다.
   - `cssToken(name, fallback)`: `:root` CSS 변수 값(없으면 fallback) — 캔버스 차트 색.
     사용: `stock-hover-chart.js`, `portfolio-trend-chart.js`, `analysis-charts.js`,
     `market-dashboard.js`, `masters.js`(지연), `admin-charts.js`.
   - `isDarkTheme()`: `html[data-theme="dark"]` 여부. 사용: `analysis-charts.js`, `market-dashboard.js`, `admin.js`.
   - `schedulePoll(name, fn, ms, {freshMs, when, runNow, refreshOnVisible})` / `cancelPoll(name)`:
     이름당 타이머 하나, 숨은 탭에서 멈추고 복귀 시 신선도 창을 넘겼으면 한 번 즉시 실행.
     사용: `quote-manager.js`, `market-dashboard.js`, `app-main.js`, `admin-observability.js`.
     새 `setInterval` 폴링 대신 이것을 쓴다.
   - `safeStorageGet/Set/Remove(key, …, area)`: 차단·용량 초과에도 던지지 않는 local/session
     저장소 접근. 사용: `quote-manager.js`, `market-dashboard.js`, `admin.js`.
1a. `ecosystem-links.js`: `APP_CONFIG.ecosystem`(레지스트리 공개 투영) 헬퍼 — 형제 대시보드
   딥링크(stockLink/viewLink), 도구 화면 '연결 대시보드'(`/go/{id}` 새 탭), 분석 헤더 칩이 쓰는
   `ecoStockTools`·`ecoArrivalTool`·`ecoLinkHref`, iframe 메시지 브리지(`vc:ready`/`vc:height`/
   `vc:theme`/`vc:open-stock` + bond-mate 구 `height`). 다른 파일은 `typeof`로 확인하고 쓴다.
2. `stock-hover-chart.js`: 종목 hover 당일 일중(1일) 그래프 툴팁 — utils.js(`apiFetchJson`, `escapeHtml`)만 의존하는 전 화면 공통 위임 핸들러. 새 표면은 요소에 `data-candle-code`를 붙이면 자동 적용.
3. `portfolio-trend-chart.js`: NAV/평가금액 추이용 canvas chart adapter.
4. `quote-manager.js`: WebSocket 시세와 polling fallback lifecycle. 서버의 `fill`·`orderbook`·`orderbook_status` 메시지는 window `vi:<type>` 이벤트로 넘긴다.
   바로 뒤의 `trade-toasts.js`는 `vi:fill`을 받아 체결 알림 팝업을 띄운다(전 화면, 포커스 없음. 주문 창처럼 `showModal()`로 연 모달은 top layer라 z-index로 못 이기므로, 열린 모달이 있으면 팝업 상자를 그 안으로 옮기고 닫히면 본문으로 돌린다). 허브·API 주문의 체결 방향은 통보 코드가 아니라 원장(`broker_orders.side`)을 따른다. 설정은 `portfolio-alerts.js`의 🔔 알림 창.
5. `auth.js`: 로그인, 세션, 사용자 상태.
6. `search.js`: 종목 검색 UI.
7. `analysis-charts.js`: 주간/연간 가치평가 차트 렌더, 기간 전환, 목표가 오버레이, 차트 모달.
8. `analysis-filings.js`: DART AI 리뷰 카드/상세, 리포트 테이블, 위키 요약 로딩.
9. `analysis-valuation.js`: 밸류에이션 요약 카드 그리드(#coverageNote) — PER/PBR/배당 등 지표 계산(주간 시계열 우선), 베타/외부 도구/DR 카드.
    바로 뒤의 `analysis-360.js`는 종목 360° 수치 패널(#stock360Panel)을 담당한다. `renderResult`가 종목마다 부르고, 신호가 없으면 패널을 숨긴다.
10. `analysis.js`: 단일 종목 분석 본체 — 검색, 기업 헤더, 개인화, analyze SSE, 위키 Q&A.
11. `portfolio-store.js`: `PfStore` — 파일 간 공유 포트폴리오 상태의 단일 컨테이너.
    바로 뒤의 `portfolio-accounts.js`는 계좌 선택·관리·NH 연결 창과 사용자 전용 시세 소켓을 담당한다. 선택 계좌는 `PfStore.accountId`, 키·시크릿은 브라우저 저장소에 보관하지 않는다.
    그 다음 `portfolio-account-activity.js`는 NH 수입·입출금 내역과 사유 편집을 담당한다. 서버 변경 통보로 갱신하되 저장하지 않은 사유는 보존한다. [수입·통보 계약](namuh-account-activity.md).
    `portfolio-account-overview.js`(지연 그룹 `overview`)는 전체 계좌 합산이나 증권사 연동 계좌에서 상단 `매매 기록`·`자금 입출금`·`분배금 출금`을 눌렀을 때의 조회 창이다. 최근 매매·계좌별 예수금·최근 배당을 보여주고, 직접 기록은 수동 계좌를 고른 뒤 기존 입력 창으로 넘긴다. 분기는 `portfolio-accounts.js`의 캡처 클릭 핸들러가 한다.
    `portfolio-cash-reviews.js`는 로그인 후 미확인 예수금 순변동 사유 입력 창·알림·이력을 담당한다. [관측·사유 계약](broker-cash-reviews.md).
12. `portfolio-shell.js`: 컬럼 표시 설정, 뷰 전환, NPS 탭(nps-tracker iframe) 진입점, 파일 로컬 plumbing.
13. `portfolio-data.js`: 포트폴리오 API 로딩, 정렬/필터 상태, 실시간 quote row 업데이트.
14. `portfolio-order.js`: 보유종목 drag/drop 정렬과 저장.
15. `portfolio-heat.js`: 컬러 모드(일간 등락 히트맵) — 강도 등급, KRX 상/하한가 판정, 등락률 셀 HTML, 요약 스트립. `portfolio-render.js`와 `portfolio-data.js`(WS tick)가 공유하므로 둘보다 먼저 로드된다.
16. `portfolio-render.js`: 보유종목 테이블/카드 렌더링, 숫자 포맷, sparkline, benchmark 표시.
    바로 뒤의 `portfolio-contributors.js`는 TODAY·MTD·YTD의 종목 기여 팝오버를 담당한다.
    마우스 hover/키보드 focus로 미리 보고 클릭·터치로 고정한다. 기간별 정산과 같은
    `stock_values`·`stock_positions`를 비교하고, `stock_trade_flows`로 매매대금·비용을
    반영해 상승·하락 손익 금액순 각 3개와 변동률을 표시한다. 전량 매도분도 포함하며,
    기록으로 설명되지 않는 수량 변경·기준 누락은 제외한다. 현금·배당은 순위에 넣지 않는다.
    변동률 분모는 기준 평가액 절댓값 + 기간 매수금액이다. 달러 보기에서는 기준일·현재
    환율을 각각 적용하고, 외화 매매대금은 현재 환율로 환산한다. quote 갱신 시 카드
    DOM·팝오버·키보드 포커스를 유지한다. 종목별 기준이 없거나 비교 가능한 종목이
    없으면 안내 아이콘·툴팁만 숨기고 전체 NAV 수익률·손익은 유지한다. 종목별 자료
    해석 오류도 전체 기간 기준선 응답을 막지 않는다. 이벤트 연결은 `portfolio-events.js`.
17. `portfolio-actions.js`: 그룹/benchmark/편집/삭제/검색/목표가/외부 링크 액션.
    바로 뒤의 `portfolio-pair.js`는 롱숏 설정과 보유 행의 성과 툴팁을 담당한다.
    전체 계좌 합산에서는 숏을 롱 바로 아래에 고정하고 롱 이동 시 함께 저장한다.
    검색은 연결된 종목을 함께 보여주며, 개별 계좌의 표시 순서는 독립적으로 유지한다.
    페어는 연결선과 같은 들여쓰기로 표시한다. 등락률·수익률 숫자를 가리키거나
    키보드로 포커스하면 성과 툴팁을 보여준다. 페어는 합산, 일반 행은 개별 성과다.
    `portfolio-memo.js`는 수정 모드 없이 메모를 고치는 팝오버(메모 칸·종목명 옆 📝
    배지)와 투자 인사이트 모달의 메모 섹션을 담당한다. 팝오버는 body 에 붙어 시세
    tick 재렌더에도 입력이 유지되고, 저장은 `PUT /api/portfolio/{code}/metadata {memo}`.
    종목분석의 `analysis-position.js`(내 포지션 바)와 `analysis-timeline.js`(최근 뉴스+DART
    공시, `GET /api/stocks/{code}/timeline`, 소스별 상태 표시)는 `analysis.js` 앞에 로드된다.
    `등락액`은 등락률 뒤, `당일손익`은 평가금액 뒤에 위치하며 둘 다 기본 숨김이다.
    등락액은 현재가 − 전일종가, 당일손익은 등락액 × 부호 있는 보유 수량이다.
    합산 손익은 부호 있는 수량 × (현재가 − 전일종가), 합산등락률 분모는
    롱 종목의 수량 × 원화 매입단가다. 전일종가가 없으면 가격 변동·등락률
    순으로 추정하고, 시세 누락·지연 또는 롱 투자금 누락은 퍼센트를 표시하지 않는다.
    시세 갱신 시 열린 툴팁과 숫자 포커스를 유지하며, Escape로 툴팁을 닫는다.
18. `portfolio-insights.js`: 투자 인사이트 모달, 태그 관리, linked dashboard 액션, 우선주/지주사 helper.
19. `portfolio-groups-market.js`: 그룹 관리 모달, market bar, CSV import/export, 통화 전환.
20. `portfolio-ai.js`: 포트폴리오 AI 분석 요청 흐름.
21. `portfolio-reports.js`: 월간/연간 기간 투자 보고서 목록·생성·렌더링. v2 보고서의 매수/매도 기반 `composition_changes` 블록과 v3의 기간 종료 스냅샷(`holdings.end_snapshot`, 기본 접힘)을 보여주고, 바로 아래의 독립 카드 `#pfPeriodPerformanceWrap`에는 저장 여부와 무관하게 NAV에서 계산한 연간 실적 목록(연도 행 클릭 → 월간 펼침)을 그린다.
22. `portfolio-performance.js`: 심층 분석 탭 shell, 점프 내비 표시(`pfInitDeepNav`), 영역지도, 성과 데이터 로딩.
23. `portfolio-trends-benchmark.js`: NAV 차트 비교지수 선택/캐시, beta·R² 통계와 beta 오버레이.
24. `portfolio-trends.js`: NAV/평가금액 추이 차트, 수익률 카드, 기간/Y축 동기화, 공용 차트 헬퍼.
25. `portfolio-trends-group-weight.js`: 그룹 비중 100% 누적 면적 차트와 drill-down 진입(`_GROUP_WEIGHT_COLORS` 공급).
26. `portfolio-group-composition.js`: 그룹 구성 추이 drill-down.
27. `portfolio-cashflows.js`: 상단 자금 입출금 입력 창, 심층 분석의 입출금·분배금 내역 표와 입출금 mutation.
28. `portfolio-tag-summary.js`: 태그 요약 UI.
29. `portfolio-events.js`: document-level delegated event handlers.
30. `insights.js`: 인사이트 목록 UI.
31. `app-main.js`: 앱 초기화와 전역 lifecycle 연결.

## 딥링크 (2026-09-30)

| 주소 | 동작 | 코드 |
|---|---|---|
| `/analysis?code=CODE` | 분석 성공 시 `history.replaceState`로 되쓴다. `?theme`은 적용 후 걷어내고 `?from`은 같은 종목일 때만 유지. 뒤로/앞으로가기는 `popstate`가 다른 종목일 때만 다시 분석 | `analysis.js` `syncAnalysisUrl`, `app-main.js` |
| `/analysis?code=CODE&from=<도구 id>` | 레지스트리 공개 도구면 헤더에 '← {도구}(으)로 돌아가기' 칩(그 도구 stockLink, 같은 종목) | `analysis-valuation.js` `renderAnalysisToolLinks` |
| `/portfolio?focus=CODE` | 보유 행으로 한 번 스크롤하고 4초 강조(보유하지 않으면 조용히 무시) | `portfolio-render.js` `pfFocusHolding` |
| `/bonds?view=<탭>` | bond-mate 임베드 탭 선택(레지스트리 viewLink.accepts, 탭 라벨은 viewLink.labels), 탭 전환은 URL을 되쓴다 | `market-bond-mate.js` |
| `?theme=light\|dark` | 모든 화면 — 첫 페인트 전 적용, 저장하지 않음 | vc:theme-boot, `search.js` |

## Legacy Entrypoint

`static/js/portfolio.js`는 더 이상 구현 파일이 아니다. 새 HTML은 split 파일을 직접 로드한다. 다만 사용자가 배포 직후 오래된 HTML을 들고 있어 `/js/portfolio.js`만 요청하는 경우를 위해, `portfolio.js`는 split 파일을 동기 로드하는 호환 로더로 남겨둔다.

## Maintenance Rules

- 새 포트폴리오 기능은 가장 가까운 split 파일에 넣는다.
- split 파일이 1,000줄에 가까워지면 기능을 더 나눈다.
- UI 이벤트는 가능하면 `portfolio-events.js`의 delegated handler에 추가한다.
- 테이블 전체 재렌더가 필요한지, 특정 셀 in-place update로 충분한지 먼저 구분한다.
- NAV/평가금액 추이 차트는 `portfolio-trends.js`와 `portfolio-trend-chart.js` 안에서만 수정한다. 비교지수/beta 오버레이는 `portfolio-trends-benchmark.js`, 그룹 비중 차트는 `portfolio-trends-group-weight.js`가 기능 홈이다.
- 파일 간 공유 상태는 `PfStore`(portfolio-store.js)에 둔다 — sort/filters/edit/manualOrder/snapshots/currency/prefs 그룹 또는 최상위 속성. 단일 파일만 쓰는 plumbing(타이머, DOM ref, 상수)만 해당 파일 상단 `let`으로 두고 이름 앞에 `_pf`를 붙인다.

## Test Guardrails

`tests/test_frontend_structure.py`는 다음을 고정한다.

- `index.html`이 split 파일을 계약 순서대로 로드한다.
- 새 HTML이 legacy `portfolio.js`를 직접 로드하지 않는다.
- 포트폴리오 split 파일이 1,000줄 미만을 유지한다.

- `ANALYSIS_SPLIT_FILES` / `ADMIN_SPLIT_FILES` 계약: analysis/admin 분할 파일의 로드 순서, 기능 귀속(함수가 약속된 파일에 존재), 1,000줄 상한.

이 테스트가 실패하면 단순히 숫자를 고치지 말고, 왜 해당 파일이 커졌는지 보고 도메인 경계를 다시 잘라야 한다.

## Admin Page

`static/admin.html`은 `utils.js`(apiFetch·escapeHtml·cssToken·isDarkTheme·schedulePoll·safeStorage*; 옛 inline `apiFetch` 사본은 제거) → `admin.js`(부트스트랩·AI 설정) →
`admin-observability.js`(관측성 패널·라이브 갱신·수동 잡) →
`admin-linked-projects.js`(연결 프로젝트 config·외국/우선주 배당 관리) 순서로 로드한다.

## 심층 분석 탭 배치

카드 16개는 `index.html` 에서 네 묶음(`<section class="pf-deep-section">`)으로 나뉜다. 카드 id 와 로드 방식은 그대로이고 순서만 묶음을 따른다.

| 묶음 (`id`) | 카드 |
|---|---|
| 성과 `pfDeepPerformance` | NAV · 리스크 · 연간 실적 · 평가금액 추이 · 유령 비교 |
| 구성·위험 `pfDeepExposure` | X-Ray · 그룹 비중 추이 · 리밸런싱 |
| 손익·현금 `pfDeepIncome` | 수익 원인 분해 · 실현손익·세금 · 배당 캘린더 · 자금 입출금 |
| 기록·리포트 `pfDeepRecords` | 기간 보고서 · 투자 논거 · 투자 일지 · AI 분석 |

- 점프 내비(`.pf-deep-anchors`)는 묶음마다 캡슐 하나(`.pf-deep-nav-group`)이고 링크는 전부 순수 앵커다. `pfInitDeepNav` 가 스크롤 위치에 맞춰
  보고 있는 묶음만 펼치고(`.is-spy` + `.is-active`) 현재 카드를 표시한다. 스크립트가 없으면 전부 펼친 채로 동작한다.
- 폭 760px 이하에서는 분류와 현재 분류의 링크(`.pf-deep-links`)가 각각 한 줄씩 고정된다. 섹션 제목부터 새 분류를 표시하고, 차트 또는 다른 카드가 늦게 채워져도 현재 위치를 다시 계산한다. 차트를 터치하면 날짜와 값이 표시된다. 간편 보기에는 최근 7·30·90일 변화와 기준가 또는 평가액, 전년 대비와 연 환산 수치를 배치한다. 일반 보기에서는 52주 최저·최고도 표시한다.
- 카드를 추가하면 묶음 안에 넣고 내비에 링크를 같은 순서로 추가한다(`test_performance_tab_has_sticky_anchor_nav_covering_every_card` 가 확인).
- 카드·제목·안내문(`.pf-insight-notice`)·접이식(`details.pf-insight-method`)·요약 숫자(`.pf-insight-summary`)의 공통 모양은
  `portfolio.css` 끝의 "심층 분석 탭 화면 정리" 블록에 `#pfPerformanceTab` 범위로 모여 있다. 카드별 규칙보다 우선하고
  760px 이하의 카드와 내비게이션은 `mobile-overrides.css` 아래쪽에서 같은 범위로 좁혀 조정한다.

## 투자 판단 도구

`portfolio-attribution.js`(수익 분해·배당 분류)와 `portfolio-theses.js`(논거 CRUD·변경 이력)를 `portfolio-reports.js` 앞에 로드한다. 심층 분석 탭에서 각각 독립 요청으로 불러오며, 기간 보고서는 같은 수익 분해 렌더러를 재사용한다. 투자일지의 연결 버튼과 액션 보드의 논거 항목은 해당 카드로 이동한다. 상세 계약은 [investment-insights.md](investment-insights.md)에 정리한다.

`portfolio-tax.js`(실현손익·세금 추정)는 같은 `portfolio-performance` 그룹에서 `portfolio-attribution.js` 바로 뒤에 온다. 입력 없이 `GET /api/portfolio/realized-tax`만 읽고, 액션 보드의 세금 항목은 `#pfTaxWrap` 카드로 이동한다. 상세 계약은 [realized-tax.md](realized-tax.md)에 정리한다.

## 화면 폭별 보유종목 표시 (2026-12-14)

JS 판정(`isCompactMobileViewport`, 간편 모드)과 CSS 모바일 셸은 같은 범위다:
`(max-width: 900px), (max-height: 520px) and (max-width: 1180px)`. 모바일 셸에서는
창이 스크롤하므로 `.main`을 스크롤 컨테이너로 만들지 않는다(`overflow-x: clip`).
그래야 헤더·표 머리행 sticky가 붙는다.

- 폭 760px 이하에서 `app-main.js`의 `initPhoneNavigation()`은 종목 분석의 최근·관심 목록을
  검색창 아래로 옮기고, 화면이 넓어지면 같은 목록을 사이드바로 돌려놓는다.
  `.phone-sections` 버튼의 `data-jump`에는 같은 부모 아래의 대상 선택자를 지정한다.
  화면에 표시되는 구간만 메뉴에 남기며 알림 창에서는 창 내부만 스크롤한다.
  투자정보의 차트 전환은 iframe을 유지한다. 종목 분석에서 처음 차트를 확대할 때는
  `loadEcharts()` 완료 후에도 확대 창이 열려 있는지 확인한다.
- 간편 모드(`body.pf-mobile-simple`, 기본 ≤760px): 폭에 따라 열이 늘어난다.
  350px 미만은 현재가를 빼고, 600px부터 매입가·수량·비중, 700px부터 배당수익률,
  820px부터 배당액을 보인다. `mobile-overrides.css`에는 숨김 규칙만 두므로 사용자가
  숨긴 열은 계속 숨겨진다.
- 세로 화면에서는 포트폴리오 탭과 표 머리행이 위에 남고 가로 폰(높이 ≤520px)은 머리행만 남는다. 두 방향 모두 문서만 세로로 스크롤한다. 마지막 합계 다음에 하단 탭바와 안전 영역만큼 여백을 확보한다.
- 넓은 표는 `pf-pan-x`를 적용해 표 안에서 가로로 이동한다. 종목명은 왼쪽에 고정하고, 가로 스크롤 컨테이너로 인해 문서에 붙지 않는 머리행은 `pfSyncTableHeader`가 실제 탭 높이와 표 위치에 맞춘다. 기본 간편 표는 CSS sticky를 사용한다.
- 자산 통합관리에서 폭 760px 이하일 때는 안내·새로고침·저장을 상단 탭으로 옮긴다. 화면이 넓어지면 원래 자리로 돌려놓는다. 가구 전체 합산과 계좌별 조회 기준은 기존 데이터 계층을 그대로 사용한다.
- 계좌 행의 매매와 입출금 버튼은 데스크톱과 동일한 DOM을 옮겨 쓴다. 돋보기는 검색, 더보기는 등록·필터·열 설정과 표시 통화 등을 연다. 등록·필터·열 설정을 열면 잠시 일반 보기로 전환하고, 패널을 닫으면 사용자가 선택했던 보기로 돌아온다. 간편 보기에서도 심층 분석과 자산관리에 들어갈 수 있다. 리사이즈는 활성 탭을 바꾸지 않는다.
- ≤1440px: 사이드바를 280px로 줄이고 표 셀 좌우 패딩을 8px로 줄인다.
