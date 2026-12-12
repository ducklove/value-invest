import { test, expect } from '@playwright/test';

test('계좌 선택과 무관한 가구 합산 · 저장과 결산 · 모바일 안내', async ({ page }) => {
  const errors = [];
  page.on('pageerror', err => errors.push(err.message));
  await page.route('**/*', r => new URL(r.request().url()).hostname === '127.0.0.1' ? r.continue() : r.abort());
  const api = async (method, path, data, extra = {}) => {
    const response = await page.request.fetch('/api/' + path, {
      method, data, headers: { Origin: 'http://127.0.0.1:18765', ...extra },
    });
    expect(response.ok(), path).toBeTruthy();
    return response.json();
  };
  await page.goto('/login');
  await api('POST', 'auth/register', { email: 'hh' + Date.now() + '@example.com', name: '가구', password: 'browser-test-password' });
  const a = (await api('GET', 'portfolio/accounts'))[0].account_id;
  const b = (await api('POST', 'portfolio/accounts', { name: '예비 계좌' })).account_id;
  for (const [id, quantity] of [[a, 100000000], [b, 200000000]]) {
    await api('PUT', 'portfolio/CASH_KRW', { stock_name: '원화', quantity, avg_price: 1 }, { 'X-Portfolio-Account': id });
  }
  await api('PUT', 'household-assets', {
    items: [{ name: '주택', category: 'real_estate', amount: 500000000 },
      { name: '대출', category: 'liability', amount: 200000000 }],
    retirement: { current_age: 60, retirement_age: 60, monthly_spending: 2000000, annual_return_pct: 2, inflation_pct: 2 },
  });
  await page.goto('/portfolio');
  await page.waitForSelector('#pfBody [data-code="CASH_KRW"]');
  const select = page.locator('#pfAccountSelect');
  const view = name => page.locator('[data-hh-tab="' + name + '"]').click();
  for (const id of [a, b, '']) {
    await expect(select).toBeEnabled();
    await select.selectOption(id);
    await page.waitForFunction(id => PfStore.accountId === id && !PfStore.loading && PfStore.items.length, id);
    await page.locator('.pf-tab[data-tab=household]').click();
    await expect(select).toBeHidden();
    await expect(page.locator('.pf-hh-summary-primary strong')).toHaveText('6.00억원');
    await view('retire');
    await expect(page.locator('.pf-hh-readiness-score')).toContainText('42%');
    await view('assets');
    await expect(page.locator('#hhPortfolioAmount')).toHaveText('3.00억원');
    await view('overview');
    if (id) await page.locator('.pf-tab[data-tab=holdings]').click();
  }
  await view('assets');
  await page.locator('.pf-hh-asset-fixed input').uncheck();
  await page.locator('[aria-label="자산 금액"]').first().fill('510000000');
  await page.locator('#pfHouseholdSaveBtn').click();
  await expect(page.locator('#pfHouseholdSaveStatus')).toHaveText('방금 저장됨');
  await page.reload();
  await page.locator('.pf-tab[data-tab=household]').click();
  await expect(page.locator('.pf-hh-summary-primary strong')).toHaveText('6.10억원');
  await view('retire');
  await expect(page.locator('.pf-hh-readiness-score')).toContainText('0%');
  await page.setViewportSize({ width: 390, height: 844 });
  for (const key of ['overview', 'assets', 'retire', 'compare', 'monthly']) {
    await view(key);
    if (key === 'assets') {
      const expand = page.locator('.hh-compact').first();
      await expand.click();
      await expect(expand).toHaveAttribute('aria-expanded', 'true');
      await page.locator('[aria-label="자산 이름"]').first().fill('우리 집');
      await expand.click();
      await expect(expand).toContainText('우리 집');
      await expect(page.locator('#pfHouseholdSaveStatus')).toHaveText('저장 전 미리보기');
    }
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), key).toBeTruthy();
  }
  await expect(page.locator('.hh-daily details')).toHaveCount(1);
  await page.locator('.hh-daily summary').click();
  await expect(page.locator('.hh-daily')).toContainText('주택');
  await page.locator('[aria-label="이전 달"]').click();
  await expect(page.locator('.hh-daily')).toHaveCount(0);
  await page.locator('#hhNext').click();
  await expect(page.locator('.hh-daily')).toBeVisible();
  await page.getByRole('button', { name: '결산 계산법', exact: true }).click();
  await expect(page.locator('#hhHelpReport')).toBeVisible();
  await page.keyboard.press('Escape');
  await expect(page.locator('#hhManual')).not.toBeVisible();
  expect(errors).toEqual([]);
});
