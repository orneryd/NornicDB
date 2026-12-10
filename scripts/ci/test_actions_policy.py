import copy
import json
import os
import subprocess
import tempfile
import runpy
from pathlib import Path
import unittest
import yaml

ROOT = Path(__file__).resolve().parents[2]
policy = runpy.run_path(str(ROOT / 'scripts/check-actions-policy.py'))


class PolicyTests(unittest.TestCase):
    def load(self, name):
        return yaml.safe_load((ROOT / '.github/workflows' / name).read_text())

    def test_release_requires_all_guarded_jobs(self):
        name = 'release-verification.yml'
        workflow = self.load(name)
        self.assertFalse(policy['violations'](name, workflow))
        for mutate in ('guard', 'dependency', 'final'):
            broken = copy.deepcopy(workflow)
            if mutate == 'guard':
                broken['jobs']['prepare'].pop('if')
            elif mutate == 'dependency':
                broken['jobs']['checks'].pop('needs')
            else:
                broken['jobs']['verify']['needs'].remove('tests')
            self.assertTrue(policy['violations'](name, broken), mutate)

    def test_automatic_release_jobs_run_after_manual_authorization_is_skipped(self):
        jobs = self.load('release-verification.yml')['jobs']
        for name in ('build', 'tests', 'lint'):
            # An explicit status function suppresses GitHub's implicit success()
            # over the skipped manual-only ancestor. Preparation still gates it.
            self.assertEqual(jobs[name].get('if'),
                             "${{ !cancelled() && needs.prepare.result == 'success' }}", name)

    def test_manual_ui_review_retains_the_administrator_environment(self):
        workflow = self.load('ui-review.yml')
        self.assertEqual(workflow.get('on', workflow.get(True)), {'workflow_dispatch': None})
        self.assertEqual(workflow['jobs']['ui']['environment'], policy['GATE'])
        self.assertFalse(policy['violations']('ui-review.yml', workflow))

    def test_release_final_gate_rejects_every_incomplete_dependency(self):
        jobs = self.load('release-verification.yml')['jobs']
        final = jobs['verify']
        command = next(step['run'] for step in final['steps'] if 'run' in step)
        complete = {name: {'result': 'success'} for name in final['needs']}
        def result(values):
            env = dict(os.environ, RESULTS=json.dumps(values))
            return subprocess.run(['bash', '-c', command], env=env,
                                  capture_output=True, text=True).returncode
        self.assertEqual(result(complete), 0)
        for name in complete:
            for status in ('failure', 'cancelled', 'skipped'):
                incomplete = copy.deepcopy(complete)
                incomplete[name]['result'] = status
                self.assertNotEqual(result(incomplete), 0, (name, status))

    def test_release_matrix_keeps_every_coverage_group_and_make_test_shard(self):
        workflow = self.load('release-verification.yml')
        step = next(step for step in workflow['jobs']['prepare']['steps'] if step.get('id') == 'groups')
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / 'scripts/ci/test-groups.sh'
            source.parent.mkdir(parents=True)
            source.write_text("#!/usr/bin/env bash\nprintf '%s\\n' util-small cypher server-rest\n")
            output = root / 'output'
            env = dict(os.environ, GITHUB_OUTPUT=str(output))
            subprocess.run([os.environ.get('TEST_BASH', 'bash'), '-c', step['run']], cwd=root, env=env, check=True)
            matrix = json.loads(output.read_text().split('=', 1)[1])['include']
        self.assertEqual([x['item'] for x in matrix if x['kind'] == 'coverage'], ['util-small', 'cypher', 'server-rest'])
        self.assertEqual([x['item'] for x in matrix if x['kind'] == 'make-test'],
                         ['cypher', 'storage', 'server', 'storagecensus', 'capturecensus', 'command', 'other'])
        jobs = workflow['jobs']
        self.assertEqual(jobs['tests']['strategy']['max-parallel'], 6)
        self.assertEqual(jobs['checks']['strategy']['matrix']['check'],
                         ['allocations', 'conformance', 'differential', 'docs', 'differential-ratchet'])

    def test_graphify_policy_requires_gate_and_secret_isolation(self):
        name = 'release-graphify-pr.yml'
        workflow = self.load(name)
        self.assertFalse(policy['violations'](name, workflow))
        broken = copy.deepcopy(workflow)
        broken['jobs']['extract']['steps'].append({'run': 'echo ignored', 'env': {'TOKEN': '${{ secrets.TOKEN }}'}})
        self.assertTrue(policy['violations'](name, broken))
        broken = copy.deepcopy(workflow)
        broken['jobs']['authorize']['steps'][-1]['run'] = 'echo bypass'
        self.assertTrue(policy['violations'](name, broken))

    def test_manual_ci_requires_one_approved_plan_for_every_job(self):
        name = 'ci.yml'
        workflow = self.load(name)
        self.assertFalse(policy['violations'](name, workflow))
        for job in ('test', 'coverage-groups', 'coverage', 'make-test-shards', 'make-test-lint', 'make-test'):
            broken = copy.deepcopy(workflow)
            broken['jobs'][job].pop('needs')
            self.assertTrue(policy['violations'](name, broken), job)
        broken = copy.deepcopy(workflow)
        broken['jobs']['coverage']['if'] = "${{ always() }}"
        self.assertTrue(policy['violations'](name, broken))
        broken = copy.deepcopy(workflow)
        broken['jobs']['coverage-plan'].pop('environment')
        self.assertTrue(policy['violations'](name, broken))

    def test_ci_matrices_use_hosted_runners_and_hydrate_llama(self):
        for name, jobs in (('ci.yml', ('coverage-groups', 'make-test-shards')),
                           ('release-verification.yml', ('tests',))):
            workflow = self.load(name)
            for job in jobs:
                with self.subTest(workflow=name, job=job):
                    config = workflow['jobs'][job]
                    self.assertEqual(config['runs-on'], 'ubuntu-latest')
                    steps = config['steps']
                    hydration = [step for step in steps
                                 if step.get('run') == 'bash scripts/hydrate-llama-cpu-libs.sh']
                    self.assertEqual(len(hydration), 1)
                    self.assertNotIn('if', hydration[0])
                    self.assertFalse(any('/opt/nornic-llama' in step.get('run', '')
                                         for step in steps))

    def test_ci_test_jobs_enable_cgo_and_do_not_disable_local_llm(self):
        for name, jobs in (("ci.yml", ("coverage-groups", "make-test-shards")),
                           ("release-verification.yml", ("tests", "checks")),
                           ("cypher-conformance.yml", ("allocations", "conformance")),
                           ("cypher-differential-ratchet.yml", ("ratchet",))):
            workflow = self.load(name)
            for job in jobs:
                self.assertEqual(str(workflow["jobs"][job]["env"]["CGO_ENABLED"]), "1", (name, job))
        for path in ("scripts/cypher-tck/run-differential.sh", "scripts/cypher-tck/allocation_ratchet.py"):
            self.assertNotIn("nolocalllm", (ROOT / path).read_text())
        makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
        self.assertIn("CYPHER_TCK_TAGS := noui\n", makefile)
        self.assertIn("./pkg/heimdall/...", (ROOT / "scripts/ci/test-groups.sh").read_text())

    def test_ingestion_policy_requires_authorization(self):
        name = 'release-graphify-ingest.yml'
        workflow = self.load(name)
        self.assertFalse(policy['violations'](name, workflow))
        workflow['jobs']['ingest'].pop('needs')
        self.assertTrue(policy['violations'](name, workflow))


if __name__ == '__main__':
    unittest.main()
