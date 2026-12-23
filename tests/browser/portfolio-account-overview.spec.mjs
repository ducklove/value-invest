import { test, expect } from '@playwright/test';

test('여러 계좌 합산에서 상단 버튼은 내역을 열고, 직접 기록은 고른 계좌에 저장한다', async ({ page }, testInfo) => {
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  await page.route('**/*', route => new URL(route.request().url()).hostname === '127.0.0.1' ? route.continue() : route.abort());
  await page.goto('/login');
  await page.request.post('/api/auth/register', {data:{email:`overview-${Date.now()}@example.com`, name:'내역 검증', password:'browser-test-password'}, headers:{Origin:'http://127.0.0.1:18765'}});
  await page.goto('/portfolio');
  await expect(page.locator('#pfAccountSelect option')).toHaveCount(2);
  const api = (path, options) => page.evaluate(async ({path, options}) => (await fetch(path, options)).json(), {path, options});
  await api('/api/portfolio/accounts', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({name:'둘째 계좌'})});
  await page.reload();
  await expect(page.locator('#pfAccountSelect option')).toHaveCount(3);

  const dialog = page.locator('#pfOverviewDialog');
  await page.getByRole('button', {name:'매매 기록', exact:true}).click();
  await expect(dialog.getByRole('heading', {name:'최근 매매 기록'})).toBeVisible();
  await expect(dialog).toContainText('최근 매매 기록이 없습니다');
  await expect(page.locator('#pfAccountsDialog')).toBeHidden();
  await dialog.getByRole('button', {name:'내역 닫기'}).click();

  await page.getByRole('button', {name:'자금 입출금', exact:true}).click();
  await expect(dialog.getByRole('heading', {name:'계좌별 예수금 현황'})).toBeVisible();
  await page.locator('#pfOverviewAccount').selectOption({label:'둘째 계좌'});
  await page.getByRole('button', {name:'입출금 등록하기'}).click();
  await expect(page.locator('#pfCfDialog')).toBeVisible();
  await expect(dialog).toBeHidden();
  await page.locator('#pfCfAmount').fill('3000');
  await page.getByRole('button', {name:'입출금 등록', exact:true}).click();
  await expect(page.locator('#pfCfDialog')).toBeHidden();

  await page.setViewportSize({width:390, height:844});
  await page.locator('#pfAccountSelect').selectOption('');
  await page.getByRole('button', {name:'자금 입출금', exact:true}).click();
  await expect(dialog.locator('.pf-ov-account')).toHaveCount(1);
  await expect(dialog.locator('.pf-ov-account')).toContainText('둘째 계좌');
  await expect(dialog.locator('.pf-ov-total')).toContainText('3,000원');
  expect(await dialog.evaluate(el => el.scrollWidth > el.clientWidth)).toBe(false);
  await dialog.screenshot({path: testInfo.outputPath('cash-mobile.png')});
  await dialog.getByRole('button', {name:'내역 닫기'}).click();

  await page.locator('#pfToolsToggle').click();
  await page.getByRole('button', {name:'분배금 출금', exact:true}).click();
  await expect(dialog.getByRole('heading', {name:'최근 배당금 수령'})).toBeVisible();
  await expect(dialog).toContainText('최근 배당금 수령 내역이 없습니다');
  expect(errors).toEqual([]);
});
