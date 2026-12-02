import { test, expect } from '@playwright/test';

test('매매 종목 검색에서 두산 뒤에 계속 입력하고 우선주 코드도 한글 종목명으로 선택한다', async ({ page }) => {
  await page.route('**/*', route => new URL(route.request().url()).hostname === '127.0.0.1' ? route.continue() : route.abort());
  const domestic = [
    { stock_code: '000150', corp_name: '두산' },
    { stock_code: '336260', corp_name: '두산퓨얼셀' },
    { stock_code: '33626K', corp_name: '두산퓨얼셀1우' },
  ];
  await page.route(/\/api\/(?:search|portfolio\/search-domestic)\?/, route => {
    const query = new URL(route.request().url()).searchParams.get('q').toUpperCase();
    return route.fulfill({ json: domestic.filter(item => item.corp_name.includes(query) || item.stock_code === query) });
  });
  await page.route('**/api/portfolio/search-foreign?**', route => route.fulfill({ json: [
    { stock_code: '33626K', stock_name: 'Doosanfc(1P)', exchange: 'Korea', currency: 'KRW' },
  ] }));

  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto('/login?return_to=/portfolio');
  await page.locator('#loginEmail').fill('browser@example.com');
  await page.locator('#loginPassword').fill('browser-test-password');
  await page.getByRole('button', { name: '이메일로 로그인' }).click();
  await expect(page.locator('#pfBody tr[data-code="005930"]')).toBeVisible();
  await page.getByRole('button', { name: '매매 기록', exact: true }).click();

  const search = page.locator('#pfTradeStock');
  const selected = page.locator('#pfTradeSelected');
  await search.fill('두산');
  await expect(selected).toContainText('두산 · 000150');
  await expect(search).toHaveValue('두산');
  await page.keyboard.insertText('퓨얼셀');
  await expect(selected).toContainText('두산퓨얼셀 · 336260');
  await expect(search).toHaveValue('두산퓨얼셀');
  await page.keyboard.insertText('1우');
  await expect(selected).toContainText('두산퓨얼셀1우 · 33626K');
  await expect(search).toHaveValue('두산퓨얼셀1우');

  await search.fill('33626k');
  await expect(page.locator('#pfTradeStocks option[value="두산퓨얼셀1우 (33626K)"]')).toHaveCount(1);
  await expect(selected).toContainText('두산퓨얼셀1우 · 33626K');
  await expect(search).toHaveValue('33626k');
  await page.locator('#pfTradeQuantity').fill('1');
  await page.locator('#pfTradePrice').fill('10000');
  await page.getByRole('button', { name: '변경 내용 확인' }).click();
  await expect(page.locator('#pfTradePreview')).toContainText('두산퓨얼셀1우 매수');
});

test('매매 기록에서 미리보기·매수·매도 후 현금과 보유 수량이 새로고침에도 유지된다', async ({ page }, testInfo) => {
  await page.route('**/*', route => new URL(route.request().url()).hostname === '127.0.0.1' ? route.continue() : route.abort());
  await page.goto('/login?return_to=/portfolio');
  await page.locator('#loginEmail').fill('browser@example.com');
  await page.locator('#loginPassword').fill('browser-test-password');
  await page.getByRole('button', { name: '이메일로 로그인' }).click();
  await expect(page.locator('#pfBody tr[data-code="005930"]')).toBeVisible();
  const before = await page.evaluate(async () => (await fetch('/api/portfolio')).json());
  const stockBefore = before.find(i => i.stock_code === '005930');
  const cashBefore = before.find(i => i.stock_code === 'CASH_KRW');
  await page.locator('#pfBody tr[data-code="005930"] .js-pf-trade').click();
  const dialog = page.getByRole('dialog', { name: '매매 기록' });
  await expect(dialog).toBeVisible();
  await dialog.getByLabel('수량', { exact: true }).fill('2');
  await page.getByLabel('체결 단가', { exact: true }).fill('80000');
  await page.locator('#pfTradeFees').fill('100');
  await page.getByRole('button', { name: '변경 내용 확인' }).click();
  await expect(page.locator('#pfTradePreview')).toContainText('160,000 / 100 KRW');
  await dialog.screenshot({ path: testInfo.outputPath('trade-desktop.png') });
  await page.getByRole('button', { name: '매매 기록 저장' }).click();
  await expect(page.locator('#pfTradeStatus')).toContainText('저장했습니다');
  await page.getByRole('button', { name: '매매 기록 닫기' }).click();
  await page.reload();
  const bought = await page.evaluate(async () => (await fetch('/api/portfolio')).json());
  expect(bought.find(i => i.stock_code === '005930').quantity).toBe(stockBefore.quantity + 2);
  expect(bought.find(i => i.stock_code === 'CASH_KRW').quantity).toBe(cashBefore.quantity - 160100);

  await page.setViewportSize({ width: 390, height: 844 });
  // 좁은 폭의 탭바는 한 줄 가로 스크롤이다 — 버튼이 잘리지 않고(스크롤로 닿음) 페이지는 넘치지 않아야 한다.
  expect(await page.locator('.pf-tab-bar').evaluate(el => (el.scrollWidth <= el.clientWidth || getComputedStyle(el).overflowX === 'auto')
    && document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await page.getByRole('button', { name: '매매 기록', exact: true }).click();
  await page.locator('#pfTradeStock').fill('삼성전자 (005930)');
  await page.locator('#pfTradeSide').selectOption('sell');
  await page.locator('#pfTradeQuantity').fill('1');
  await page.locator('#pfTradePrice').fill('85000');
  await page.locator('#pfTradeFees').fill('50');
  await expect(page.locator('#pfTradeTaxRate')).toHaveValue('0.2');
  await expect(page.locator('#pfTradeCosts')).toContainText('세금 170 = 합계 220 KRW');
  await page.getByRole('button', { name: '변경 내용 확인' }).click();
  await expect(page.locator('#pfTradePreview')).toContainText('삼성전자 매도');
  const overflow = await dialog.evaluate(el => el.scrollWidth > el.clientWidth);
  expect(overflow).toBe(false);
  await dialog.screenshot({ path: testInfo.outputPath('trade-mobile.png') });
  await page.getByRole('button', { name: '매매 기록 저장' }).click();
  await expect(page.locator('#pfTradeStatus')).toContainText('저장했습니다');
  await dialog.locator('.pf-trade-history summary').click();
  await expect(page.locator('#pfTradeHistory article').first()).toContainText('매도');
  const sold = await page.evaluate(async () => (await fetch('/api/portfolio')).json());
  expect(sold.find(i => i.stock_code === '005930').quantity).toBe(stockBefore.quantity + 1);
  expect(sold.find(i => i.stock_code === 'CASH_KRW').quantity).toBe(cashBefore.quantity - 160100 + 84780);
});
