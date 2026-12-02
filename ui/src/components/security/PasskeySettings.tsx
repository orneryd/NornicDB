import { useEffect, useId, useState } from 'react';
import { KeyRound } from 'lucide-react';
import { Alert } from '../common/Alert';
import { Button } from '../common/Button';
import { Disclosure } from '../common/Disclosure';
import { FormInput } from '../common/FormInput';
import { browserSupportsPasskeys, enrollPasskey, listPasskeys, removePasskey, type PasskeyInfo } from '../../utils/accountSecurity';

export function PasskeySettings({ canRead, canManage }: { canRead: boolean; canManage: boolean }) {
  const passwordId = useId();
  const [passkeys, setPasskeys] = useState<PasskeyInfo[]>([]);
  const [password, setPassword] = useState('');
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (!canRead) return;
    let active = true;
    listPasskeys().then((credentials) => {
      if (active) setPasskeys(credentials);
    }).catch((err: Error) => {
      if (active) setError(err.message);
    });
    return () => { active = false; };
  }, [canRead]);

  const update = async (action: () => Promise<void>) => {
    setBusy(true);
    setError('');
    try {
      await action();
      setPassword('');
      if (canRead) setPasskeys(await listPasskeys());
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Passkey update failed');
    } finally {
      setBusy(false);
    }
  };

  return (
    <Disclosure id="passkeys" title="Passkeys and security keys" className="mb-6">
      <div className="space-y-4">
        {canManage && (browserSupportsPasskeys() || (canRead && passkeys.length > 0)) && (
          <FormInput id={passwordId} label="Confirm your account password" type="password"
            value={password} onChange={setPassword} />
        )}
        {canManage && browserSupportsPasskeys() && (
          <Button variant="secondary" icon={KeyRound} disabled={busy || password === ''}
            onClick={() => void update(() => enrollPasskey(password))}>
            Add a passkey or security key
          </Button>
        )}
        {error && <Alert type="error" message={error} />}
        {canRead && passkeys.length > 0 && (
          <ul className="space-y-2">
            {passkeys.map((passkey) => (
              <li key={passkey.id} className="flex items-center justify-between gap-3 text-sm text-norse-silver">
                <span>Key ending in {passkey.id.slice(-8)} · added {new Date(passkey.created_at).toLocaleDateString()}</span>
                {canManage && (
                  <Button variant="secondary" size="sm" disabled={busy || password === ''}
                    onClick={() => void update(() => removePasskey(passkey.id, password))}>
                    Remove
                  </Button>
                )}
              </li>
            ))}
          </ul>
        )}
      </div>
    </Disclosure>
  );
}
