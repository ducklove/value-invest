import { test, expect } from '@playwright/test';

test('로그인·보유 수량 저장·새로고침·소켓 재접속이 이어진다', async ({ page }) => {
  await page.route('**/*', route => {
    const url = new URL(route.request().url());
    return url.hostname === '127.0.0.1' ? route.continue() : route.abort();
  });
  await page.goto('/login?return_to=/portfolio');
  await page.locator('#loginEmail').fill('browser@example.com');
  await page.locator('#loginPassword').fill('browser-test-password');
  await page.getByRole('button', { name: '이메일로 로그인' }).click();
  await expect(page).toHaveURL(/\/portfolio$/);
  // 시장 지표 응답이 지연되는 동안에도 포트폴리오를 먼저 보여야 한다.
  await expect(page.locator('#portfolioView')).toBeVisible({ timeout: 1500 });
  const row = page.locator('#pfTable tr[data-code="005930"]');
  await expect(row).toContainText('삼성전자');
  await row.locator('.js-pf-edit').click();
  await page.locator('#pfEditQty').fill('12');
  const saved = page.waitForResponse(r => r.request().method() === 'PUT' && r.url().endsWith('/api/portfolio/005930'));
  await page.locator('.js-pf-save').click();
  expect((await saved).status()).toBe(200);
  await page.reload();
  await expect(row.locator('.pf-col-qty')).toHaveText('12');
  await page.waitForFunction(() => QuoteManager.connected);
  const newSocket = page.waitForEvent('websocket');
  await page.evaluate(() => QuoteManager.ws.close());
  await newSocket;
  await page.waitForFunction(() => QuoteManager.connected);
  await expect(row.locator('.pf-col-qty')).toHaveText('12');
});

test('주당 배당액을 수정하고 자동 계산으로 되돌린다', async ({ page }) => {
  await page.route('**/*', async route => {
    const url = new URL(route.request().url());
    if (url.hostname !== '127.0.0.1') return route.abort();
    if (url.pathname !== '/api/portfolio') return route.continue();
    const response = await route.fetch();
    const holdings = await response.json();
    for (const item of holdings) {
      if (item.stock_code === '005930') item.trailing_dps = 1000;
    }
    return route.fulfill({ response, json: holdings });
  });
  await page.goto('/login?return_to=/portfolio');
  await page.locator('#loginEmail').fill('browser@example.com');
  await page.locator('#loginPassword').fill('browser-test-password');
  await page.getByRole('button', { name: '이메일로 로그인' }).click();
  const row = page.locator('#pfBody tr[data-code="005930"]');
  const dps = row.locator('.pf-col-dps');
  const amount = row.locator('.pf-col-dividend');
  const yieldCell = row.locator('.pf-col-divyield');
  const header = page.getByRole('columnheader', {name: '주당 배당액'});
  await expect(header).toBeVisible();
  await expect(page.locator('th.pf-col-dps + th.pf-col-dividend')).toHaveText('배당액');
  await expect(dps).toHaveText('1,000');
  await row.locator('.js-pf-edit').click();
  const input = row.getByRole('textbox', {name: '주당 배당액 (원)'});
  await expect(input).toHaveAttribute('placeholder', '자동 1,000');
  await input.fill('1,500.5');
  const save = async () => {
    const saved = page.waitForResponse(r => r.request().method() === 'PUT' && r.url().endsWith('/api/portfolio/005930'));
    await row.locator('.js-pf-save').click();
    expect((await saved).ok()).toBe(true);
  };
  await save();
  await expect(dps).toHaveText('1,500.5');
  const quantity = await row.locator('.pf-col-qty').evaluate(el => Number(el.textContent.replace(/,/g, '')));
  await expect(amount).toHaveText(Math.round(quantity * 1500.5).toLocaleString('en-US'));
  await expect(yieldCell).toHaveText('2.00%');
  await page.evaluate(() => {
    const item = PfStore.items.find(item => item.stock_code === '005930');
    item.quote = {...item.quote, price: 50000};
    updatePortfolioRowQuote('005930', false);
  });
  await expect(yieldCell).toHaveText('3.00%');

  await page.reload();
  await expect(dps).toHaveText('1,500.5');
  await row.locator('.js-pf-edit').click();
  await input.fill('0');
  await save();
  await expect(dps).toHaveText('0');
  await expect(amount).toHaveText('0');
  await row.locator('.js-pf-edit').click();
  await input.fill('');
  await save();
  await expect(dps).toHaveText('1,000');
  await expect(amount).toHaveText((quantity * 1000).toLocaleString('en-US'));
});
