import { expect, test } from '@playwright/test';
import { fixture } from './fixture.mjs';

async function openEditor(page) {
  await fixture(page);
  await page.route('**/api/bifrost/autocomplete', route => route.fulfill({ json: { suggestion: '' } }));
  await page.goto('/workspace/catalog');
  const editor = page.getByLabel('Cypher query', { exact: true });
  await editor.fill('MATCH (n) RETURN n');
  return editor;
}

test('typing in the middle of a query keeps the caret where it was typed', async ({ page }) => {
  const editor = await openEditor(page);
  await editor.evaluate(el => el.setSelectionRange(9, 9));

  await editor.pressSequentially(' WHERE n.x = 1');

  await expect(editor).toHaveValue('MATCH (n) WHERE n.x = 1 RETURN n');
  expect(await editor.evaluate(el => el.selectionStart)).toBe(23);
});

test('deleting in the middle of a query keeps the caret where it was deleted', async ({ page }) => {
  const editor = await openEditor(page);
  await editor.evaluate(el => el.setSelectionRange(9, 9));

  await editor.press('Backspace');
  await editor.press('Backspace');

  await expect(editor).toHaveValue('MATCH ( RETURN n');
  expect(await editor.evaluate(el => el.selectionStart)).toBe(7);
});

test('typing a query does not add a browser history entry per keystroke', async ({ page }) => {
  const editor = await openEditor(page);
  const before = await page.evaluate(() => history.length);

  await editor.pressSequentially(' LIMIT 5');

  await expect(editor).toHaveValue('MATCH (n) RETURN n LIMIT 5');
  expect(await page.evaluate(() => history.length)).toBe(before);
});

test('typing in the middle of a search keeps the caret and every keystroke', async ({ page }) => {
  await fixture(page);
  await page.goto('/workspace/catalog?tab=search');
  const input = page.getByLabel('Search terms', { exact: true });
  await input.fill('glass art');
  await input.evaluate(el => el.setSelectionRange(6, 6));

  await input.pressSequentially('fused ');

  await expect(input).toHaveValue('glass fused art');
  expect(await input.evaluate(el => el.selectionStart)).toBe(12);
});

test('clearing the query keeps the editor empty after the URL catches up', async ({ page }) => {
  const editor = await openEditor(page);
  await expect(page).toHaveURL(/query=MATCH/);

  await editor.fill('');
  await expect(page).not.toHaveURL(/query=/);

  await expect(editor).toHaveValue('');
});

test('the URL follows the query after a pause without adding a history entry', async ({ page }) => {
  const editor = await openEditor(page);
  await expect(page).toHaveURL(/query=MATCH/);
  const before = await page.evaluate(() => history.length);

  await editor.pressSequentially(' LIMIT 5');

  await expect(page).toHaveURL(/query=MATCH\+%28n%29\+RETURN\+n\+LIMIT\+5/);
  expect(await page.evaluate(() => history.length)).toBe(before);
});

test('Back and Forward replace the query with the one in the URL', async ({ page }) => {
  await fixture(page);
  await page.route('**/api/bifrost/autocomplete', route => route.fulfill({ json: { suggestion: '' } }));
  await page.goto('/workspace/catalog?query=RETURN+1');
  await page.goto('/workspace/catalog?query=RETURN+2');
  const editor = page.getByLabel('Cypher query', { exact: true });
  await expect(editor).toHaveValue('RETURN 2');

  await page.goBack();
  await expect(editor).toHaveValue('RETURN 1');
  await page.goForward();
  await expect(editor).toHaveValue('RETURN 2');
});

test('typing in the middle of the database name filter keeps the caret and every keystroke', async ({ page }) => {
  await fixture(page);
  await page.goto('/databases');
  const input = page.getByLabel('Filter databases by name', { exact: true });
  await input.fill('cat log');
  await input.evaluate(el => el.setSelectionRange(3, 3));

  await input.pressSequentially('alo');

  await expect(input).toHaveValue('catalo log');
  expect(await input.evaluate(el => el.selectionStart)).toBe(6);
});
