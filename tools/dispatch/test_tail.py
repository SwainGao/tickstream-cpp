"""Exact decomposition and integrity checks on the installed TLS consumer."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import matrix


class Tail(unittest.TestCase):
    def test_same_tick(self):
        with matrix.certificate() as d:
            for trace in (False, True):
                row = matrix.measure(binary, d, (-1, -1, -1), 3, 1, 1024, trace=trace)
                self.assertEqual(row["strategy_max_ns"], sum(row["worst_" + k + "_ns"]
                                 for k in ("frame", "dispatch", "handoff")))
                self.assertTrue(0 <= row["worst_index"] < row["count"])
                self.assertEqual(row["slow_1ms"] > 0, row["strategy_max_ns"] >= 1000000)
                self.assertTrue(0 <= row["episodes_1ms"] <= row["slow_1ms"] <= row["count"])
                self.assertEqual("io_off_ns" in row, trace)


if __name__ == "__main__":
    binary = Path(sys.argv.pop(1)).resolve()
    unittest.main()
