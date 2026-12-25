import importlib.util
from pathlib import Path
import unittest
from unittest.mock import MagicMock, patch

spec = importlib.util.spec_from_file_location('read_tls_runner', Path(__file__).with_name('run-read-tls-differential.py'))
assert spec is not None and spec.loader is not None
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class ChildExitContractTest(unittest.TestCase):
    def test_child_exit_is_normalized_by_runner(self):
        # Isolate process orchestration; this is not a client or TLS contract test.
        for child_code, expected in [(0, 0), (1, 1), (2, 2), (-9, 2), (-15, 2), (3, 2), (127, 2)]:
            with self.subTest(child_code=child_code):
                adapter = MagicMock()
                adapter.poll.return_value = None
                def child_run(args, **kwargs):
                    result = MagicMock()
                    result.returncode = child_code if args[:2] == ['node', 'test/mongodb/read-tls-differential.ts'] else 0
                    return result
                with patch.object(runner, 'run'), patch.object(runner, 'port', return_value=12345), \
                     patch.object(runner.time, 'sleep'), patch.object(runner.shutil, 'copy'), \
                     patch.object(Path, 'chmod'), patch.object(runner.socket, 'create_connection'), \
                     patch.object(runner.subprocess, 'Popen', return_value=adapter), \
                     patch.object(runner.subprocess, 'run', side_effect=child_run):
                    self.assertEqual(runner.main(), expected)


if __name__ == '__main__':
    unittest.main()
