import gzip
import io
import sys
import unittest
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

from collector import route_patterns


def resource(name, file_format="CSV"):
    return {"name": name, "format": file_format}


ALL = [resource("routes"), resource("trips"), resource("stops"), resource("stop_times", "ZIP")]


class RoutePatternsTest(unittest.TestCase):
    def test_takes_the_zip_and_not_the_cut_off_csv(self):
        chosen = route_patterns.choose([*ALL, resource("stop_times"), resource("agency")])
        self.assertEqual(set(chosen), {"routes", "trips", "stops", "stop_times"})
        self.assertEqual(chosen["stop_times"]["format"], "ZIP")

    def test_rejects_missing_or_repeated_files(self):
        for resources in (ALL[1:], [*ALL, resource("stops")]):
            with self.subTest(resources=resources), self.assertRaises(ValueError):
                route_patterns.choose(resources)

    def test_packs_again_without_a_change(self):
        content = b"trip_id,stop_id\n1,2\n" * 1000
        packed = io.BytesIO()
        with zipfile.ZipFile(packed, "w") as archive:
            archive.writestr("stop_times.txt", content)
        self.assertEqual(gzip.decompress(route_patterns.zip_to_gzip(packed.getvalue())), content)


if __name__ == "__main__":
    unittest.main()
