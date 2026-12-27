import tempfile
import unittest
from pathlib import Path

from experiment_isolation import isolate, verify


class IsolationTest(unittest.TestCase):
    log = """Heimdall using saga: weights
{"event_id":"server.heimdall.ready","plugins_loaded":1}
PrePrompt hooks: request=one plugins=1 hooks=0
PrePrompt hooks: request=two plugins=1 hooks=0
"""

    def test_private_discovery(self):
        with tempfile.TemporaryDirectory() as root:
            env = {"NORNICDB_PLUGINS_DIR": "/other", "NORNICDB_HEIMDALL_SAGA_PLUGIN": "saga.so"}
            isolate(env, Path(root))
            self.assertEqual(env["NORNICDB_HEIMDALL_SAGA_PLUGIN"], "saga.so")
            for name in ("NORNICDB_PLUGINS_DIR", "NORNICDB_HEIMDALL_PLUGINS_DIR"):
                directory = Path(env[name])
                self.assertEqual(directory.parent, Path(root).resolve())
                self.assertEqual(list(directory.iterdir()), [])

    def test_audit(self):
        self.assertEqual(verify(self.log, 2)["requests"], 2)
        for log in (
            self.log.replace('loaded":1', 'loaded":2'),
            self.log.replace("hooks=0", "hooks=1"),
            self.log.replace("request=two", "request=one"),
            self.log.replace("using saga:", "using ollama:"),
            self.log.split("request=two")[0],
            self.log + "[HeimdallCodingAgent] PrePrompt",
            self.log + "event_id=heimdall.tool.call",
        ):
            with self.subTest(log=log), self.assertRaises(RuntimeError):
                verify(log, 2)
