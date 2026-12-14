import { expect, test } from '@playwright/test';

for (const [name, flags, visible] of [
  ['password login', { passwordLoginEnabled: true, devLoginEnabled: false }, true],
  ['legacy server', { devLoginEnabled: true }, true],
  ['explicitly disabled', { passwordLoginEnabled: false, devLoginEnabled: true }, false],
]) {
  test(`login form follows ${name}`, async ({ page }) => {
    await page.route('**/auth/config', route => route.fulfill({
      json: { securityEnabled: true, oauthProviders: [], ...flags },
    }));
    await page.route('**/auth/me', route => route.fulfill({ status: 401 }));
    await page.goto('/login');
    if (visible) {
      await expect(page.getByLabel('Username')).toBeVisible();
      await expect(page.getByLabel('Password')).toBeVisible();
      await expect(page.getByRole('button', { name: 'Connect' })).toBeVisible();
    } else {
      await expect(page.getByText('No authentication providers configured')).toBeVisible();
      await expect(page.getByLabel('Password')).toHaveCount(0);
    }
    await expect(page.getByText(/development mode/i)).toHaveCount(0);
  });
}
