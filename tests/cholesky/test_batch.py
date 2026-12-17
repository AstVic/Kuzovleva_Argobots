"""Integration checks using the same executable as scripts/run_cholesky.sh."""
import os
from pathlib import Path
import subprocess
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import run_cholesky_batch as batch


class CholeskyBatchTest(unittest.TestCase):
    def invoke(self, *args, spawn="locked", valid=True):
        env = dict(os.environ, **batch.ENV, CHOLESKY_DAG_SPAWN=spawn)
        proc = subprocess.run([str(batch.EXE), *map(str, args)], env=env, timeout=30,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        if valid:
            self.assertEqual(proc.returncode, 0, proc.stdout)
            self.assertIn("Validation succeeded.", proc.stdout)
        else:
            self.assertGreater(proc.returncode, 0, proc.stdout)
        return proc.stdout

    def test_single_matrix_interface(self):
        for policy in ("fifo", "path_length", "path_cost"):
            self.invoke(128, 32, 2, policy)
        self.invoke(129, 32, 2, "path_cost", valid=False)

    def test_batch(self):
        for spawn in ("locked", "unlocked"):
            for name, (policy, model) in batch.MODES.items():
                with self.subTest(mode=name, spawn=spawn):
                    log = self.invoke("--batch", 4, 2, policy, model, 16, 32, 16, 48, spawn=spawn)
                    count, _, _, residual = batch.parse_log(log, 4, 4)
                    self.assertEqual(count, 80)
                    self.assertLessEqual(residual, 1e-10)

    def test_single_tile(self):
        log = self.invoke("--batch", 1, 1, "path_cost", "flops", 16, 32)
        self.assertEqual(batch.parse_log(log, 1, 2)[0], 2)

    def test_invalid_args(self):
        for params in [(3, "flops"), (3, "unknown", 16), (0, "type", 16),
                       (3, "size", 0), (3, "flops", 16, -1), (2, "flops", 2147483647),
                       (1, "flops", 10000000)]:
            with self.subTest(params=params):
                t, model, *blocks = params
                self.invoke("--batch", t, 2, "path_cost", model, *blocks, valid=False)

    def test_paired_savings(self):
        times = dict(length=[2, 8, 4], flops=[1, 4, 5])
        self.assertEqual(batch.paired(times, "length"), (4, 2, 50.0, 2))


if __name__ == "__main__":
    unittest.main()
