import { BASE_PATH, joinBasePath } from './basePath';

async function securityRequest(path: string, method: string, body?: object): Promise<Response> {
  const response = await fetch(joinBasePath(BASE_PATH, path), {
    method,
    credentials: 'include',
    headers: body === undefined ? undefined : { 'Content-Type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!response.ok) {
    const data = await response.json().catch(() => null);
    throw new Error(data?.message || 'Account security request failed');
  }
  return response;
}

export async function revokeAccountTokens(username?: string): Promise<void> {
  const path = username === undefined
    ? '/auth/token/rotate'
    : `/auth/users/${encodeURIComponent(username)}/token/rotate`;
  await securityRequest(path, 'POST');
}

export function browserSupportsPasskeys(): boolean {
  return window.isSecureContext &&
    typeof PublicKeyCredential !== 'undefined' &&
    typeof PublicKeyCredential.parseCreationOptionsFromJSON === 'function' &&
    typeof PublicKeyCredential.parseRequestOptionsFromJSON === 'function';
}

export async function enrollPasskey(password: string): Promise<void> {
  const start = await securityRequest('/auth/passkeys/register/begin', 'POST', { password });
  const { id, options } = await start.json();
  const publicKey = PublicKeyCredential.parseCreationOptionsFromJSON(options.publicKey);
  const credential = await navigator.credentials.create({ publicKey });
  if (!(credential instanceof PublicKeyCredential)) {
    throw new Error('No passkey was created');
  }
  await securityRequest('/auth/passkeys/register/finish', 'POST', { id, credential: credential.toJSON() });
}

export async function signInWithPasskey(): Promise<void> {
  const start = await securityRequest('/auth/passkeys/login/begin', 'POST');
  const { id, options } = await start.json();
  const publicKey = PublicKeyCredential.parseRequestOptionsFromJSON(options.publicKey);
  const credential = await navigator.credentials.get({ publicKey });
  if (!(credential instanceof PublicKeyCredential)) {
    throw new Error('No passkey was selected');
  }
  await securityRequest('/auth/passkeys/login/finish', 'POST', { id, credential: credential.toJSON() });
}

export interface PasskeyInfo {
  id: string;
  created_at: string;
}

export async function listPasskeys(): Promise<PasskeyInfo[]> {
  const response = await securityRequest('/auth/passkeys', 'GET');
  return response.json();
}

export async function removePasskey(id: string, password: string): Promise<void> {
  await securityRequest('/auth/passkeys', 'DELETE', { id, password });
}
