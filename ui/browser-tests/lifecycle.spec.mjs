import { expect, test } from '@playwright/test';
import { fixture } from './fixture.mjs';

const intervals = { catalog: '30s', research: '2m' };

// Serves the MVCC lifecycle endpoints on top of the shared fixture and records
// every status and debt request. `debtDelay` holds debt responses per database;
// `debtFail` makes a database's debt request fail.
async function lifecycleFixture(page, { debtDelay = {}, debtFail = {} } = {}) {
  await fixture(page);
  const calls = { status: [], debt: [], debtDone: 0 };
  await page.route('**/admin/databases/*/mvcc/**', async route => {
    const url = new URL(route.request().url());
    const db = decodeURIComponent(url.pathname.match(/\/admin\/databases\/([^/]+)\/mvcc\//)[1]);
    if (url.pathname.endsWith('/mvcc/status')) {
      calls.status.push(db);
      return route.fulfill({ json: { database: db, enabled: true, automatic: true, cycle_interval: intervals[db], readers: [] } });
    }
    if (url.pathname.endsWith('/mvcc/debt')) {
      const limit = Number(url.searchParams.get('limit'));
      calls.debt.push({ db, limit });
      if (debtDelay[db]) await new Promise(resolve => setTimeout(resolve, debtDelay[db]));
      const response = debtFail[db]
        ? { status: 503, json: { message: `${db} debt unavailable` } }
        : { json: { database: db, limit, keys: [{ logical_key: `${db}-key`, namespace: db, debt_bytes: 1024, tombstone_depth: 1, versions_to_delete: 1 }] } };
      await route.fulfill(response).catch(() => {});
      calls.debtDone++;
      return;
    }
    return route.fulfill({ status: 404, json: { message: 'not configured' } });
  });
  return calls;
}

async function openLifecycle(page, search = '?db=catalog') {
  await page.goto('/security/lifecycle' + search);
  const rows = page.getByLabel('Rows', { exact: true });
  await expect(rows).toBeVisible();
  await expect(page.getByText('catalog-key')).toBeVisible();
  return rows;
}

test('editing Rows keeps focus and the unsaved interval, and reloads only the debt table', async ({ page }) => {
  const calls = await lifecycleFixture(page);
  const rows = await openLifecycle(page);
  const interval = page.getByLabel('Automatic lifecycle interval', { exact: true });
  await interval.fill('5m');
  const statusBefore = calls.status.length;
  const debtBefore = calls.debt.length;

  await rows.click();
  await rows.press('End');
  await rows.press('Backspace');
  await rows.press('Backspace');
  await rows.pressSequentially('10');

  await expect(page).toHaveURL(/debtLimit=10/);
  await expect.poll(() => calls.debt.slice(debtBefore).at(-1)?.limit).toBe(10);
  await expect(rows).toBeFocused();
  await expect(rows).toHaveValue('10');
  await expect(interval).toHaveValue('5m');
  await expect(page).toHaveURL(/interval=5m/);
  expect(calls.status.length).toBe(statusBefore);
});

test('Refresh right after typing in Rows uses the typed limit', async ({ page }) => {
  const calls = await lifecycleFixture(page);
  const rows = await openLifecycle(page);
  const statusBefore = calls.status.length;

  await rows.fill('7');
  const debtBefore = calls.debt.length;
  await page.getByRole('button', { name: 'Refresh' }).click();

  // The first request after the click comes from Refresh, before the URL
  // catches up with the typed value.
  await expect.poll(() => calls.debt.length).toBeGreaterThan(debtBefore);
  expect(calls.debt[debtBefore].limit).toBe(7);
  await expect.poll(() => calls.status.length).toBe(statusBefore + 1);
});

test('switching database does not show the previous database debt rows', async ({ page }) => {
  await lifecycleFixture(page, { debtDelay: { research: 1500 } });
  await openLifecycle(page);

  await page.locator('#lifecycle-db').selectOption('research');

  await expect(page.getByLabel('Rows', { exact: true })).toBeVisible();
  await expect(page.getByText('catalog-key')).toHaveCount(0);
  await expect(page.getByText('research-key')).toBeVisible();
});

test('a failed debt request for the previous database does not show an error', async ({ page }) => {
  const calls = await lifecycleFixture(page, { debtDelay: { catalog: 1500 }, debtFail: { catalog: true } });
  await page.goto('/security/lifecycle?db=catalog');
  await expect(page.getByLabel('Rows', { exact: true })).toBeVisible();

  await page.locator('#lifecycle-db').selectOption('research');

  await expect(page.getByText('research-key')).toBeVisible();
  await expect.poll(() => calls.debtDone).toBe(calls.debt.length);
  await expect(page.getByText('catalog debt unavailable')).toHaveCount(0);
});

test('switching database still replaces an unsaved interval with the server value', async ({ page }) => {
  await lifecycleFixture(page);
  await openLifecycle(page);
  const interval = page.getByLabel('Automatic lifecycle interval', { exact: true });
  await interval.fill('5m');

  await page.locator('#lifecycle-db').selectOption('research');

  await expect(page.getByText('research-key')).toBeVisible();
  await expect(interval).toHaveValue('2m');
});

test('a shared link with debtLimit requests that many rows', async ({ page }) => {
  const calls = await lifecycleFixture(page);
  const rows = await openLifecycle(page, '?db=catalog&debtLimit=40');

  await expect(rows).toHaveValue('40');
  expect(calls.debt.at(-1)?.limit).toBe(40);
});

test('Back and Forward restore the Rows value and refetch its debt rows', async ({ page }) => {
  const calls = await lifecycleFixture(page);
  await openLifecycle(page, '?db=catalog&debtLimit=10');
  const rows = await openLifecycle(page, '?db=catalog&debtLimit=20');
  await expect(rows).toHaveValue('20');

  await page.goBack();
  await expect(rows).toHaveValue('10');
  await expect.poll(() => calls.debt.at(-1)?.limit).toBe(10);
  await page.goForward();
  await expect(rows).toHaveValue('20');
  await expect.poll(() => calls.debt.at(-1)?.limit).toBe(20);
});
