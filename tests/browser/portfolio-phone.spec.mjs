import { test, expect } from '@playwright/test';

test.use({ viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true, locale: 'ko-KR' });

async function openHoldings(page) {
  await page.route('**/*', route => new URL(route.request().url()).hostname === '127.0.0.1' ? route.continue() : route.abort());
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
