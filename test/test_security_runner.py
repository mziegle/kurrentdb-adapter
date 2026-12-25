import importlib.util
import pathlib
import unittest

spec = importlib.util.spec_from_file_location('security_runner', pathlib.Path(__file__).with_name('run-security-differential.py'))
assert spec is not None and spec.loader is not None
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class ExitPrecedenceTest(unittest.TestCase):
    def test_setup_error_always_precedes_mismatch(self):
        for reference, differential, expected in [(0, 0, 0), (1, 0, 1), (0, 1, 1), (1, 1, 1), (2, 1, 2), (1, 2, 2), (2, 2, 2), (1, -9, 2), (3, 0, 2)]:
            with self.subTest(reference=reference, differential=differential):
                self.assertEqual(runner.combined_result(reference, differential), expected)


if __name__ == '__main__':
    unittest.main()
