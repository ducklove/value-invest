import { test, expect } from '@playwright/test';

test.use({ viewport: { width: 320, height: 680 }, hasTouch: true, isMobile: true, locale: 'ko-KR' });

test.beforeEach(async ({ page }) => {
  await page.route('**/*', route => new URL(route.request().url()).hostname === '127.0.0.1'
    ? route.continue() : route.abort());
});

async function login(page) {
  await page.goto('/login');
  await page.locator('#loginEmail').fill('browser@example.com');
  await page.locator('#loginPassword').fill('browser-test-password');
  await page.getByRole('button', { name: '이메일로 로그인' }).tap();
  await expect(page.locator('#pfBody tr').first()).toBeVisible();
}

async function fits(page, selector) {
  const el = page.locator(selector);
  await expect(el).toBeVisible();
  expect(await el.evaluate(node => node.scrollWidth <= node.clientWidth + 1)).toBe(true);
}

test('투자정보의 두 시세를 유지하며 차트 전환, 섹션 끝 이동, 데스크톱 복원', async ({ page }) => {
  await page.route('**/api/market-indicators', r => r.fulfill({ json: {
    KOSPI: { label: '코스피', category: '국내 지수' },
    KOSDAQ: { label: '코스닥', category: '국내 지수' },
  } }));
  await page.goto('/investing');
  const kospi = page.locator('[data-md-frame-index=ekospi]');
  const kosdaq = page.locator('[data-md-frame-index=kosdaq]');
  await expect(kospi).toBeVisible();
  await expect(kosdaq).toBeHidden();
  const original = await kospi.elementHandle();
  const basis = page.locator('.md-index-basis:visible');
  await expect(basis.locator('summary')).toContainText('장외 추정치');
  await basis.locator('summary').tap();
  await page.evaluate(() => _mdApplyIndicators({ KOSPI: { value: '3,000', as_of: '2026-10-23T10:00:05+09:00' } }));
  await expect(basis.locator('small')).toBeVisible();
  await expect(basis.locator('small')).toContainText('10:00:05');
  await page.locator('[data-chart-code=KOSDAQ]').tap();
  await expect(basis.locator('summary')).toContainText('KOSDAQ');
  await expect(kosdaq).toBeVisible();
  await expect(kospi).toBeHidden();
  await expect(page.locator('.md-index-quote:visible')).toHaveCount(2);
  await page.locator('[data-jump="#econCalSection"]').tap();
  await expect(page.locator('#econCalSection')).toBeInViewport();
  await expect(page.locator('#investingView [aria-current]')).toHaveText('일정');
  await expect(page).toHaveURL(/\/investing$/);
  await page.setViewportSize({ width: 1200, height: 850 });
  await expect(kospi).toBeVisible();
  await expect(kosdaq).toBeVisible();
  expect(await original.evaluate(el => el.isConnected)).toBe(true);
});

test('최근 검색과 관심 목록을 공유하고 종목 분석 후에도 목록과 산출 기준을 펼친다', async ({ page }) => {
  const item = { corp_name: '삼성전자', stock_code: '005930' };
  await page.route('**/api/cache/list?*', r => r.fulfill({ json: [item] }));
  await page.route('**/api/analyze/005930', r => r.fulfill({ json: {
    ...item, indicators: {}, quote_snapshot: { price: 71000 }, cached: true, analyzed_at: '2026-12-11',
  } }));
  await page.route('**/api/analyze/005930/valuation', r => r.fulfill({ json: {
    current: { earnings_basis: 'ttm', eps_ttm: 5000, period_end: '2026-09-30' },
  } }));
  await login(page);
  await page.locator('.mnav-btn[data-view=analysis]').tap();
  const list = page.locator('#phoneSearchList #recentList');
  await expect(list).toContainText(item.corp_name);
  await page.locator('#phoneSearchList [data-tab=starred]').tap();
  await expect(list).toContainText(item.corp_name);
  // 차트 라이브러리는 외부 CDN에서 로드되므로 이 검증에서는 그리기만 생략한다.
  await page.evaluate(() => { window.loadChartLib = async () => {}; });
  await list.locator('.info').tap();
  await expect(page.locator('#companyName')).toContainText(item.corp_name);
  await expect(list).toBeHidden();
  await page.locator('.valuation-guide summary').tap();
  await expect(page.locator('#valuationBasisNotes')).toContainText('2026-09-30');
  await page.locator('#phoneHistory').tap();
  await expect(list).toBeVisible();
  await page.setViewportSize({ width: 1200, height: 850 });
  await expect(page.locator('.sidebar #recentList')).toBeVisible();
  await expect(page.locator('.phone-sections:visible')).toHaveCount(0);
});

test('도구 7개와 작성 초안, 스크리너 조건 설명과 결과, 퀀트 표 가로 이동', async ({ page }) => {
  await page.route('**/api/screener/spec', r => r.fulfill({ json: {
    history: { status: 'ready' },
    conditions: [{ key: 'growth', label: '매출 증가', description: '연속 증가', group: '실적' }],
    filters: { per: { label: 'P/E', group: '밸류에이션' } },
  } }));
  await page.route('**/api/screener/run?*', r => r.fulfill({ json: {
    total: 1, rows: [{ stock_code: '005930', corp_name: '삼성전자', market: 'KOSPI', per: 15 }],
  } }));
  await page.route('**/api/quant/capabilities', r => r.fulfill({ json: { pairs: [] } }));
  await page.route('**/api/quant/scanner', r => r.fulfill({ json: {
    accounts: [], progress: {}, runtime: {}, events: [],
    rows: [{ contract: 'KA0A6C000', name: '삼성전자', spot_code: '005930', error: '관측 대기' }],
  } }));
  await login(page);
  const tools = page.locator('.mnav-btn[data-view=labs]');
  await tools.tap();
  await expect(page.locator('.lab-card')).toHaveCount(7);
  await expect(page.locator('.lab-card').last()).toBeInViewport();
  await page.locator('.lab-card[href="/insights"]').tap();
  await expect(page.locator('#insightTitle')).toBeHidden();
  await page.locator('#phoneCompose').tap();
  await page.locator('#insightTitle').fill('입력 중');
  await page.locator('#phoneCompose').tap();
  await page.locator('#phoneCompose').tap();
  await expect(page.locator('#insightTitle')).toHaveValue('입력 중');
  await tools.tap();
  await page.locator('.lab-card[href="/screener"]').tap();
  await page.locator('#screenHelp').tap();
  await expect(page.locator('.screener-cond-desc')).toBeVisible();
  await page.locator('.screener-cond').tap();
  await page.locator('[data-jump=".screener-controls"]').tap();
  await expect(page.locator('.screener-table')).toBeInViewport();
  await fits(page, '#screenerView');
  await tools.tap();
  await page.locator('.lab-card[href="/quant"]').tap();
  await page.locator('[data-jump=".scanner-toolbar"]').tap();
  await expect(page.locator('#scannerRows table')).toBeInViewport();
  await fits(page, '#quantView');
  expect(await page.locator('#scannerRows').evaluate(el => { el.scrollLeft = 150; return el.scrollLeft; })).toBeGreaterThan(0);
  await page.locator('[data-jump="#quantResearchTools"]').tap();
  await expect(page.locator('#quantHealth')).toBeVisible();
});

test('알림과 주문 창은 배경을 밀지 않고 320px에서 호가·입력·현황을 오간다', async ({ page }) => {
  const writes = [];
  await page.route('**/api/orders**', r => {
    const path = new URL(r.request().url()).pathname;
    if (r.request().method() !== 'GET') writes.push(path);
    if (path.endsWith('/accounts')) return r.fulfill({ json: [{ account_id: 'mock', environment: 'mock', name: '모의계좌' }] });
    if (path.endsWith('/book')) return r.fulfill({ json: {
      price: 70000, previous_close: 69000, code: '005930',
      asks: Array.from({ length: 10 }, (_, i) => [70100 + i * 100, 150]),
      bids: Array.from({ length: 10 }, (_, i) => [70000 - i * 100, 150]),
    } });
    return r.fulfill({ json: { orders: [] } });
  });
  await login(page);
  await page.locator('#mobileAuthStatus').tap();
  await page.locator('.profile-alerts-link').tap();
  await page.locator('[data-jump="#phoneEconomic"]').tap();
  await expect(page.locator('#phoneEconomic')).toBeInViewport();
  await expect(page.locator('[data-jump="#phoneEconomic"]')).toHaveAttribute('aria-current', 'location');
  await page.locator('#pfAlertsModal .pf-modal-close').tap();
  await page.evaluate(async () => { await loadFeatureScripts('order'); await pfOpenBrokerOrder('005930'); });
  await expect(page.locator('#pfOrderBook tr')).toHaveCount(20);
  await page.locator('[data-order-jump=form]').tap();
  await fits(page, '#pfOrderDialog');
  await expect(page.locator('[data-order-step="1"]')).toBeInViewport({ ratio: 1 });
  await page.locator('[data-order-jump=today]').tap();
  await expect(page.locator('#pfOrderToday')).toBeInViewport();
  await page.locator('[data-order-jump=account]').tap();
  await expect(page.locator('#pfOrderAccount')).toBeInViewport();
  await page.locator('#pfOrderClose').tap();
  expect(await page.evaluate(() => scrollY)).toBe(0);
  expect(writes).toEqual([]);
});
