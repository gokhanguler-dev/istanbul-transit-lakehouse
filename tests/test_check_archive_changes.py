import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

from collector.check_archive_changes import compare


def trip(trip_id, status="T"):
    return {"NGOREVID": trip_id, "SGOREVDURUM": status}


class CompareTest(unittest.TestCase):
    def test_order_does_not_matter(self):
        result = compare([trip(1), trip(2)], [trip(2), trip(1)])
        self.assertEqual((result["added"], result["removed"], result["changed"]), (0, 0, 0))

    def test_counts_every_kind_of_change(self):
        result = compare([trip(1), trip(2), trip(3)], [trip(1), trip(2, "I"), trip(4)])
        self.assertEqual((result["added"], result["removed"], result["changed"]), (1, 1, 1))
        self.assertEqual(result["changed_fields"], "SGOREVDURUM=1")


if __name__ == "__main__":
    unittest.main()
