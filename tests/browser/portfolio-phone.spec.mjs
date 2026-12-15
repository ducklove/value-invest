import { test, expect } from '@playwright/test';

test.use({ viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true, locale: 'ko-KR' });

async function openHoldings(page, navHistory) {
  await page.route('**/*', route => new URL(route.request().url()).hostname === '127.0.0.1' ? route.continue() : route.abort());
  if (navHistory) await page.route('**/api/portfolio/nav-history*', r => r.fulfill({json:navHistory}));
  await page.goto('/login');
  await page.locator('#loginEmail').fill('browser@example.com');
  await page.locator('#loginPassword').fill('browser-test-password');
  await page.getByRole('button', { name:'이메일로 로그인' }).click();
  await page.waitForSelector('#pfBody tr[data-code]');
  await page.waitForFunction(() => !PfStore.loading);
  // Exercise the real renderer and live updates, without adding holdings to other tests' accounts.
  await page.evaluate(() => {
    const sample = PfStore.items[0];
    PfStore.items = Array.from({length:48}, (_, index) => ({
      ...sample, stock_code: String(802000 + index), stock_name: index === 4 ? '두산퓨얼셀1우' : '종목 ' + index,
      quantity: 260 + index, avg_price: 68000, avg_price_krw: 68000,
      quote: {price:75000, previous_close:74000, change_pct:1.35},
    }));
    renderPortfolio();
  });
  await expect(page.locator('#pfBody tr')).toHaveCount(48);
}

async function swipeUp(page) {
  const cdp = await page.context().newCDPSession(page);
  const touch = (type, y) => cdp.send('Input.dispatchTouchEvent', {
    type, touchPoints: y ? [{ x:205, y }] : [],
  });
  await touch('touchStart', 685);
  for (let y = 660; y >= 310; y -= 25) await touch('touchMove', y);
  await page.waitForTimeout(120);
  await touch('touchEnd');
  await cdp.detach();
}

const headerTop = page => page.locator('#pfTable th').first().evaluate(el => Math.round(el.getBoundingClientRect().top));
const visibleCode = page => page.evaluate(() => document.elementFromPoint(28, 98)?.closest('tr')?.dataset.code);

test('세로 보기에서 터치로 페이지 스크롤 · 실시간 갱신 · 정렬 · 마지막 합계 노출', async ({ page }) => {
  await openHoldings(page);
  const first = page.locator('#pfBody tr').first();
  expect((await first.boundingBox()).y).toBeLessThan(260);
  expect((await first.locator('.pf-stock-cell').boundingBox()).width).toBeGreaterThan(100);
  expect(await page.locator('#pfTableWrap').evaluate(el => el.scrollHeight <= el.clientHeight + 1)).toBe(true);
  await swipeUp(page);
  await expect.poll(() => page.evaluate(() => scrollY)).toBeGreaterThan(260);
  await expect.poll(() => headerTop(page)).toBe(44);
  const code = await visibleCode(page);
  expect(code).toBeTruthy();
  await page.evaluate(code => {
    PfStore.items.find(i => i.stock_code === code).quote.price = 81400;
    updatePortfolioRowQuote(code, false);
    renderPortfolio({summaryOnly:true});
    window.dispatchEvent(new Event('resize'));
  }, code);
  await expect(page.locator('[data-code="' + code + '"] .pf-col-curprice')).toContainText('81,400');
  expect(await visibleCode(page)).toBe(code);
  await page.locator('#pfTable th.pf-col-mktval').tap();
  await expect.poll(() => first.evaluate(el => Math.round(el.getBoundingClientRect().top))).toBeLessThan(110);
  await page.evaluate(() => window.scrollTo(0, document.documentElement.scrollHeight));
  const foot = await page.locator('#pfFoot').boundingBox();
  const bottom = await page.locator('#mobileTabbar').boundingBox();
  expect(foot.y + foot.height).toBeLessThanOrEqual(bottom.y);
  expect(await page.locator('#pfTableWrap').evaluate(el => el.scrollTop)).toBe(0);
  await page.locator('[data-tab=holdings]').tap();
  await expect.poll(() => page.evaluate(() => scrollY)).toBe(0);
  // The last inertial offset can arrive after the tab was tapped.
  await page.evaluate(() => window.scrollTo(0,22));
  await expect.poll(() => page.evaluate(() => scrollY)).toBe(0);
  // A new gesture must immediately take control again.
  await swipeUp(page);
  await expect.poll(() => page.evaluate(() => scrollY)).toBeGreaterThan(260);
  await page.waitForTimeout(250);
  expect(await page.evaluate(() => scrollY)).toBeGreaterThan(260);
});

test('모바일 검색 닫기 · 도구 · 가로 표 머리행과 종목명 고정 · 보기 전환', async ({ page }) => {
  await openHoldings(page);
  await page.locator('#pfFindToggle').tap();
  await page.locator('#pfSearchInput').fill('두산');
  await expect(page.locator('#pfBody tr')).toHaveCount(1);
  const meta = await page.locator('#pfSearchMeta').boundingBox();
  expect(meta.y + meta.height).toBeLessThanOrEqual(await headerTop(page));
  await page.locator('#pfFindToggle').tap();
  await expect(page.locator('#pfBody tr')).toHaveCount(48);
  await page.locator('#pfToolsToggle').tap();
  await expect(page.locator('#pfPhoneTools')).toBeVisible();
  await page.keyboard.press('Escape');
  await expect(page.locator('#pfPhoneTools')).toBeHidden();
  await page.locator('#pfToolsToggle').tap();
  await page.locator('#pfOptionsToggle').tap();
  await expect(page.locator('#pfColToggles')).toBeVisible();
  await expect(page.locator('#pfAddToggle')).toBeVisible();
  await page.setViewportSize({width:375,height:812});
  await expect(page.locator('#pfAddToggle')).toBeVisible();
  await page.locator('#pfToolsToggle').tap();
  await page.locator('#pfOptionsToggle').tap();
  await expect(page.locator('#pfSimpleToggle')).toHaveAttribute('aria-pressed','true');
  await expect(page.locator('#pfColToggles')).toBeHidden();
  await page.locator('#pfSimpleToggle').tap();
  await expect(page.locator('#pfSimpleToggle')).toHaveAttribute('aria-pressed','false');
  await expect(page.locator('#pfTableWrap')).toHaveClass(/pf-pan-x/);
  await page.evaluate(() => { window.scrollTo(0,700); document.querySelector('#pfTableWrap').scrollLeft=100; });
  await expect.poll(() => headerTop(page)).toBe(44);
  expect(await page.locator('#pfTableWrap').evaluate(el => el.scrollLeft)).toBeGreaterThan(0);
  expect((await page.locator('#pfBody .pf-stock-cell').first().boundingBox()).x).toBeCloseTo(0,0);
  const code = await visibleCode(page);
  expect(code).toBeTruthy();
  await page.locator('#pfSimpleToggle').tap();
  await expect.poll(() => visibleCode(page)).toBe(code);
  await page.locator('[data-tab=performance]').tap();
  await expect(page.locator('#pfPerformanceTab')).toBeVisible();
  for (const [width,height] of [[844,390],[390,844]]) {
    await page.setViewportSize({width,height});
    await expect(page.locator('[data-tab=performance]')).toHaveAttribute('aria-selected','true');
  }
  await page.locator('[data-tab=household]').tap();
  await expect(page.locator('#pfHouseholdContent')).toBeVisible();
  await expect(page.locator('#pfAccountSelect')).toBeHidden();
});

test('좁은 폰과 가로 화면에서 페이지 넘침 없이 메뉴와 마지막 행에 접근한다', async ({ page }) => {
  await openHoldings(page);
  // A first touch releases the initial browser scroll-restoration guard.
  await swipeUp(page);
  await expect.poll(() => page.evaluate(() => scrollY)).toBeGreaterThan(260);
  for (const [width,height] of [[320,640],[360,740],[375,812],[430,932],[844,390],[932,430],[390,844]]) {
    await page.setViewportSize({width,height});
    await page.evaluate(() => window.scrollTo(0,0));
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(width);
    expect(await page.locator('.pf-tab-bar').evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
    if (width >= 350) await expect(page.locator('#pfTable th.pf-col-curprice')).toBeVisible();
    await page.evaluate(() => window.scrollTo(0,document.documentElement.scrollHeight));
    await expect.poll(() => headerTop(page)).toBe(height <= 520 ? 0 : 44);
    expect(await page.evaluate(() => document.querySelector('#pfFoot').getBoundingClientRect().bottom <=
      document.querySelector('#mobileTabbar').getBoundingClientRect().top)).toBe(true);
  }
});

test('심층 분석 두 줄 메뉴로 16개 카드를 이동하고 차트의 날짜와 도움말을 확인한다', async ({page}) => {
  const history = Array.from({length:100}, (_, i) => ({
    date:new Date(Date.UTC(2026, 0, 1+i)).toISOString().slice(0,10),
    nav:1000+i, return_nav:1000+i, total_value:(1000+i)*1000000, total_units:1000000,
  }));
  await openHoldings(page, history);
  await page.locator('[data-tab=performance]').tap();
  const nav = page.locator('.pf-deep-anchors');
  const entryURL = page.url();
  await expect(nav.locator('.pf-deep-nav-section:visible')).toHaveCount(4);
  const stats = page.locator('#pfNavReturns .pf-nav-ret-card:visible');
  await expect(stats).toHaveCount(6);
  await page.locator('#pfSimpleToggle').tap();
  await expect(stats).toHaveCount(8);
  await page.locator('#pfSimpleToggle').tap();
  await expect(stats).toHaveCount(6);
  await expect(page.locator('#pfNavReturns')).toContainText(/최근 90일\+8\.92%/);
  expect((await page.locator('#pfNavWrap').boundingBox()).y).toBeLessThan(310);
  await page.locator('#pfDeepHelp').tap();
  await expect(page.locator('#pfDeepGuide')).toBeVisible();
  await page.locator('#pfDeepGuide button').tap();
  await page.locator('#pfNavChart canvas').tap();
  await expect(page.locator('#pfNavChart .pf-lite-tooltip')).toBeVisible();
  // Include real amounts and cancellation controls without posting a cashflow.
  await page.evaluate(() => renderCashflows([{
    id:207, type:'deposit', amount:2560000, date:'2026-10-27', nav_at_time:1000,
    units_change:2560, memo:'월 정기 입금',
  }]));
  await page.setViewportSize({width:320,height:680});
  let count = 0;
  for (const id of ['pfDeepIncome','pfDeepRecords','pfDeepExposure','pfDeepPerformance']) {
    const group = nav.locator('[data-section="' + id + '"]');
    await group.locator('.pf-deep-nav-section').tap();
    await expect(group).toHaveClass(/is-active/);
    const links = group.locator('.pf-deep-anchor-link');
    for (const link of await links.all()) {
      await link.tap();
      await expect(link).toHaveAttribute('aria-current','true');
      const target = page.locator(await link.getAttribute('href'));
      await expect.poll(async () => {
        const bar = await nav.boundingBox();
        const card = await target.boundingBox();
        return card.y >= bar.y + bar.height - 1 && card.y < 620;
      }).toBe(true);
      if (await link.getAttribute('href') === '#pfJournalWrap') {
        // 상단 차트가 뒤늦게 채워져도 선택한 카드와 내비가 함께 남아야 한다.
        const before = (await target.boundingBox()).y;
        await page.locator('#pfNavChart').evaluate(el => { el.parentElement.style.height = '980px'; });
        await expect.poll(async () => Math.abs((await target.boundingBox()).y - before)).toBeLessThan(2);
        await expect(link).toHaveAttribute('aria-current', 'true');
      }
      count++;
    }
  }
  expect(count).toBe(16);
  expect(page.url()).toBe(entryURL);
  expect(await nav.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
  expect(await page.locator('#pfCfTable').evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(320);
});

test('자산 관리 메뉴와 저장은 편집 중에도 보이고, 회전 후에도 한 번만 표시된다', async ({page}) => {
  await openHoldings(page);
  await page.locator('[data-tab=household]').tap();
  await expect(page.locator('#pfHouseholdContent')).toBeVisible();
  const save = page.locator('#pfHouseholdSaveBtn');
  await expect(page.locator('.pf-tab-bar #pfHouseholdSaveBtn')).toBeVisible();
  await page.locator('.hh-title button').tap();
  await expect(page.locator('#hhManual')).toBeVisible();
  await page.locator('#hhManual button').tap();
  const summary = await page.locator('#pfHouseholdSummary').boundingBox();
  expect(summary.height).toBeLessThan(130);
  await page.locator('[data-hh-tab=assets]').tap();
  for (let i=0; i<3; i++) {
    await page.locator('.pf-hh-assets-head .pf-hh-secondary-btn').tap();
    const name = page.locator('input[aria-label="자산 이름"]').last();
    await expect(name).toBeFocused();
    await name.fill('예금 ' + i);
  }
  await expect(save).toBeEnabled();
  expect((await save.boundingBox()).y).toBeLessThan(50);
  await expect(page.locator('.hh-tabs')).toBeInViewport({ratio:1});
  for (const [width,height] of [[844,390],[320,680],[430,932],[390,844]]) {
    await page.setViewportSize({width,height});
    await expect(save).toHaveCount(1);
    await expect(save).toBeVisible();
    await expect(page.locator('input[aria-label="자산 이름"]').last()).toHaveValue('예금 2');
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(width);
  }
  await page.locator('[data-hh-tab=retire]').tap();
  await expect(page.locator('#pfHouseholdRetirementResult')).toBeInViewport();
  await page.locator('[data-hh-tab=compare]').tap();
  await page.locator('#pfHouseholdWealthViewToggle [data-view=top1]').tap();
  await expect(page.locator('#pfHouseholdWealthChart')).toHaveAttribute('data-view','top1');
  await page.locator('[data-tab=holdings]').tap();
  await expect(save).toBeHidden();
});

test('심층 분석 기간 보고서의 보유 종목과 거래 항목을 가로 스크롤 없이 읽는다', async ({ page }) => {
  await openHoldings(page, []);
  const key = '2026-06';
  const position = {
    stock_name: '테스트 장기국채 인덱스 펀드', stock_code: '123456',
    quantity: 15000, market_value: 1234567890, weight_pct: 21.5, gain_value: 12345678,
  };
  await page.route('**/api/portfolio/period-reports/periods*', route => route.fulfill({ json: {
    monthly: [{ key, is_complete: true }], annual: [], defaults: { monthly: key },
    saved: [{ period_type: 'monthly', period_key: key }],
  }}));
  await page.route('**/api/portfolio/period-reports/monthly/2026-06*', route => route.fulfill({ json: {
    report: {
      holdings: { end_snapshot: { positions: [position] } },
      composition_changes: { top_buys: [{ ...position, quantity_change: 3500, trade_value_estimate: 12000000 }] },
    },
  }}));
  await page.locator('[data-tab=performance]').tap();
  await page.locator('#pfPeriodEndSnapshotToggle').tap();
  const tables = page.locator('#pfPeriodReportContent .pf-period-report-table-wrap');
  await expect(tables).toHaveCount(2);
  await expect(tables.first()).toBeVisible();
  for (const width of [390, 320]) {
    await page.setViewportSize({ width, height: 844 });
    for (const table of await tables.all()) {
      expect(await table.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
      const name = table.locator('td').first();
      await expect(name).toContainText(position.stock_name);
      expect(await name.evaluate(el => getComputedStyle(el, '::before').content)).toContain('종목');
    }
  }
});
