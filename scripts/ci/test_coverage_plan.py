"""Compare serial coverage groups with the per-group CI execution plan."""
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
BASH = os.environ.get('TEST_BASH', 'bash')


class CoveragePlan(unittest.TestCase):
    def test_each_listed_group_matches_the_serial_run(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'scripts/ci').mkdir(parents=True)
            shutil.copy(ROOT / 'scripts/ci/test-groups.sh', root / 'scripts/ci/test-groups.sh')
            fake = root / 'scripts/generate-coverage.sh'
            fake.write_text('''#!/usr/bin/env bash
set -euo pipefail
if [[ $1 == --append ]]; then
  [[ -s $2 ]] || printf 'mode: set\\n' > "$2"
  printf '%s\\n' "$3" >> "$2"
  printf '%s\\n' "$3" >> "$CALL_LOG"
  printf '%s\\t' "${@:3}" >> "$ARG_LOG"
  printf '\\n' >> "$ARG_LOG"
else
  cp "$2" "$3"
fi
''', encoding='utf-8')
            env = dict(os.environ, CALL_LOG=str(root / 'calls.log'),
                       ARG_LOG=str(root / 'arguments.log'))
            def run(*args, **extra):
                return subprocess.run([BASH, 'scripts/ci/test-groups.sh', *args], cwd=root,
                                      env={**env, **extra}, text=True, capture_output=True, check=True)
            groups = run('--list').stdout.splitlines()
            self.assertTrue(groups)
            self.assertEqual(len(groups), len(set(groups)))
            run('serial.raw', 'serial.out')
            expected = (root / 'serial.raw').read_text().splitlines()
            arguments = (root / 'arguments.log').read_text().splitlines()
            (root / 'calls.log').unlink()
            (root / 'arguments.log').unlink()
            combined = ['mode: set']
            for group in groups:
                run('part.raw', 'part.out', TEST_GROUPS_ONLY=group)
                lines = (root / 'part.raw').read_text().splitlines()
                self.assertEqual(lines[0], 'mode: set')
                combined.extend(lines[1:])
            self.assertEqual(combined, expected)
            self.assertEqual((root / 'calls.log').read_text().splitlines(), groups)
            self.assertEqual((root / 'arguments.log').read_text().splitlines(), arguments)

            # Inspect the actual flags forwarded to the coverage owner, rather
            # than duplicating the grouping script's expressions in this test.
            storage = {}
            for line in arguments:
                group, *flags, package = line.rstrip('\t').split('\t')
                if not group.startswith('storage-'):
                    continue
                self.assertEqual(package, './pkg/storage')
                self.assertEqual(len(flags) % 2, 0)
                selectors = {}
                for flag, pattern in zip(flags[::2], flags[1::2]):
                    self.assertIn(flag, ('-run', '-skip'))
                    self.assertNotIn(flag, selectors)
                    selectors[flag] = re.compile(pattern)
                storage[group] = selectors
            self.assertEqual(set(storage), {
                'storage-badger', 'storage-async', 'storage-wal-recovery',
                'storage-composite-tx', 'storage-rest-a-m', 'storage-rest',
            })
            self.assertEqual(set(storage['storage-rest-a-m']), {'-run', '-skip'})
            self.assertEqual(set(storage['storage-rest']), {'-skip'})

            cases = {
                'storage-badger': (
                    'TestBadgerEngineNewCase', 'TestBadgerTransactionNewCase',
                    'TestBadgerCacheNewCase', 'TestBadgerSchemaHelpersNewCase',
                    'TestBadgerConstraintValidationHelpersNewCase',
                ),
                'storage-async': (
                    'TestAsyncEngineNewCase', 'TestAsyncEngineConfigNewCase',
                    'TestNewAsyncEngineNewCase', 'TestBugNewCase',
                ),
                'storage-wal-recovery': (
                    'TestWALNewCase', 'TestRecoverFromWALNewCase',
                    'TestRecoveryResultSummaryNewCase',
                ),
                'storage-composite-tx': (
                    'TestCompositeEngineNewCase', 'TestTransactionNewCase',
                    'TestBatchNewCase', 'TestTxNewCase',
                    'TestSnapshotIsolationConflictNewCase',
                ),
                'storage-rest-a-m': ('TestAlpha', 'TestMiddle', 'TestA'),
                'storage-rest': (
                    'TestNovember', 'TestZulu', 'TestN', 'Test_Unknown',
                    'TestΩUnicode', 'TestÉUnicode', 'TestNewUnclassifiedCase',
                    'TestRecoveryFutureCase', 'TestSnapshotFutureCase',
                    'FuzzSnapshotTranscoderDifferential', 'ExampleStorage',
                ),
            }
            for expected_group, names in cases.items():
                for name in names:
                    with self.subTest(name=name):
                        selected = [
                            group for group, selectors in storage.items()
                            if ('-run' not in selectors or selectors['-run'].search(name))
                            and ('-skip' not in selectors or not selectors['-skip'].search(name))
                        ]
                        self.assertEqual(selected, [expected_group])


if __name__ == '__main__':
    unittest.main()
