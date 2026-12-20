import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from placement import choose


class Placement(unittest.TestCase):
    # Simulated scheduling runtime and wait deltas in ns across the observation.
    groups = {0: (0, 1), 1: (0, 1), 2: (2, 3), 3: (2, 3), 4: (4,), 5: (5,)}
    load = {0: (1, 1), 1: (200, 0), 2: (0, 0), 3: (2, 1), 4: (4, 0), 5: (0, 9)}

    def test_siblings(self):
        self.assertEqual(choose(self.groups, self.load), (2, 4))

    def test_allowed(self):
        self.assertEqual(choose({i: self.groups[i] for i in (0, 3, 5)}, self.load), (3, 5))

    def test_avoid_busy_lanes_but_keep_room_to_migrate(self):
        # At most one runnable thread per physical core. Keep the caller's
        # affinity when filtering would leave only two physical cores.
        from placement import pool
        self.assertEqual(set(pool(self.groups, self.load, 200)), {0, 2, 4})
        self.assertIsNone(pool(self.groups, self.load, 100))

    def test_few_wakeups(self):
        from placement import lanes
        switches = [0, 0, 20, 4, 2, 0]
        self.assertEqual(lanes(self.groups, self.load, switches, 200), (0, 4))
        self.assertIsNone(lanes(self.groups, self.load, switches, 30))

    def test_missing(self):
        self.assertIsNone(choose({0: (0, 1), 1: (0, 1)}, self.load))
        self.assertIsNone(choose(self.groups, {}))
        self.assertIsNone(choose(self.groups, {0: (0, 0), 2: (3, 4)}))


if __name__ == "__main__":
    unittest.main()
