import { randomUUID } from 'node:crypto';
import { mkdir } from 'node:fs/promises';
import { expect, test } from '@playwright/test';

const origin = process.env.NORNICDB_SECURITY_E2E_ORIGIN;
const adminPassword = process.env.NORNICDB_SECURITY_E2E_ADMIN_PASSWORD;
const screenshotDir = process.env.NORNICDB_SECURITY_E2E_SCREENSHOTS;
async function screenshot(page, name) {
  if (!screenshotDir) return;
  await mkdir(screenshotDir, { recursive: true });
  await page.screenshot({ path: `${screenshotDir}/${name}.png`, fullPage: true });
}
test.skip(!origin || !adminPassword, 'Requires a disposable NornicDB server with WebAuthn configured');

test('enrolls a FIDO2 key, signs in, and rotates JWTs from the account and users pages', async ({ browser, playwright }) => {
  const admin = await playwright.request.newContext({ baseURL: origin });
  const context = await browser.newContext({ baseURL: origin });
  const username = `webauthn-${randomUUID()}`;
  const password = randomUUID();
  try {
    expect((await admin.post('/auth/token', { data: { username: 'admin', password: adminPassword } })).status()).toBe(200);
    expect((await admin.post('/auth/users', { data: { username, password, roles: ['viewer'] } })).status()).toBe(201);
    const page = await context.newPage();
    page.setDefaultTimeout(10000);
    const cdp = await context.newCDPSession(page);
    await cdp.send('WebAuthn.enable');
    const { authenticatorId } = await cdp.send('WebAuthn.addVirtualAuthenticator', {
      options: {
        protocol: 'ctap2',
        transport: 'usb',
        hasResidentKey: true,
        hasUserVerification: true,
        isUserVerified: true,
        automaticPresenceSimulation: true,
      },
    });

    await page.goto('/login?returnTo=%2Fsecurity');
    await screenshot(page, 'passkey-sign-in');
    await page.getByLabel('Username').fill(username);
    await page.getByLabel('Password').fill(password);
    await page.getByRole('button', { name: 'Connect' }).click();
    await page.getByText('Passkeys and security keys', { exact: true }).click();
    await page.getByLabel('Confirm your account password').fill(password);
    const enrolling = page.waitForResponse(r => r.url().endsWith('/auth/passkeys/register/finish'));
    await page.getByRole('button', { name: 'Add a passkey or security key' }).click();
    expect((await enrolling).status()).toBe(204);
    const { credentials } = await cdp.send('WebAuthn.getCredentials', { authenticatorId });
    expect(credentials).toHaveLength(1);
    await screenshot(page, 'account-passkey-enrolled');

    const jwt = (await context.cookies()).find(cookie => cookie.name === 'nornicdb_token');
    const logout = await context.request.post('/auth/logout');
    expect(logout.status()).toBe(200);
    expect((await logout.json()).receipt.scope).toBe('token');
    const meWithJWT = token => context.request.get('/auth/me', { headers: { Authorization: `Bearer ${token}` } });
    expect((await meWithJWT(jwt.value)).status()).toBe(401);

    await page.goto('/login?returnTo=%2Fsecurity');
    const signingIn = page.waitForResponse(r => r.url().endsWith('/auth/passkeys/login/finish'));
    await page.getByRole('button', { name: 'Sign in with a passkey or security key' }).click();
    expect((await signingIn).status()).toBe(200);
    const userJWT = (await context.cookies()).find(cookie => cookie.name === 'nornicdb_token');
    expect((await meWithJWT(userJWT.value)).status()).toBe(200);

    const adminContext = await browser.newContext({ baseURL: origin });
    try {
      await adminContext.addCookies((await admin.storageState()).cookies);
      const users = await adminContext.newPage();
      await users.goto('/security/admin');
      const rotate = users.getByRole('button', { name: `Rotate JWT key for ${username}`, exact: true });
      await expect(rotate).toBeVisible();
      await screenshot(users, 'admin-jwt-rotation');
      users.once('dialog', async dialog => {
        expect(dialog.message()).toContain('requires them to sign in again');
        await dialog.dismiss();
      });
      await rotate.click();
      expect((await meWithJWT(userJWT.value)).status()).toBe(200);
      users.once('dialog', dialog => dialog.accept());
      await rotate.click();
      await expect(users.getByText(`Rotated the JWT key for ${username}.`)).toBeVisible();
      expect((await meWithJWT(userJWT.value)).status()).toBe(401);
      expect((await adminContext.request.get('/auth/me')).status()).toBe(200);
    } finally {
      await adminContext.close();
    }

    await page.goto('/login?returnTo=%2Fsecurity');
    await page.getByRole('button', { name: 'Sign in with a passkey or security key' }).click();
    await page.getByText('Account sessions', { exact: true }).click();
    await screenshot(page, 'account-jwt-rotation');
    page.once('dialog', dialog => dialog.accept());
    await page.getByRole('button', { name: 'Rotate JWT key and sign out everywhere' }).click();
    await expect(page).toHaveURL(/\/login/);
    expect((await context.request.get('/auth/me')).status()).toBe(401);
  } finally {
    await admin.delete(`/auth/users/${username}`);
    await context.close();
    await admin.dispose();
  }
});
