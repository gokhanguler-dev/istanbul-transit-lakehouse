import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

from collector import line_stop_lists as lists

LINE = lists.SOURCES["line"]


def lines(count):
    return [dict.fromkeys(LINE.fields, "Ş") | {"SHATKODU": str(n)} for n in range(count)]


def response(rows):
    name = LINE.method
    return f'<r xmlns="{lists.NAMESPACE}"><{name}Result>{json.dumps(rows)}</{name}Result></r>'.encode()


class LineStopListsTest(unittest.TestCase):
    def test_reads_a_list(self):
        self.assertEqual(lists.parse(response(lines(3)), LINE)[1], 3)

    def test_rejects_wrong_lists(self):
        renamed = [{"CODE" if k == "SHATKODU" else k: v for k, v in row.items()} for row in lines(2)]
        no_code = lines(2) + [lines(1)[0] | {"SHATKODU": ""}]
        for rows in ([], renamed, no_code, lines(2) + lines(1)):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                lists.parse(response(rows), LINE)

    def test_rejects_a_much_shorter_list(self):
        lists.parse(response(lines(9)), LINE, last_count=10)
        with self.assertRaises(ValueError):
            lists.parse(response(lines(8)), LINE, last_count=10)

    def test_file_has_the_istanbul_date_and_the_same_text(self):
        with tempfile.TemporaryDirectory() as folder:
            night = datetime(2026, 12, 28, 22, 30, tzinfo=timezone.utc)
            target = lists.write('[{"a": "Ş"}]', night, Path(folder))
            self.assertEqual((target.parent.name, target.name), ("date=2026-12-29", "20261228T223000Z.json.gz"))
            self.assertEqual(lists.read(target), [{"a": "Ş"}])

    def test_tries_again_after_a_temporary_error(self):
        answers = [TimeoutError(), response(lines(1))]
        with mock.patch.object(lists, "fetch", side_effect=answers), mock.patch("time.sleep") as sleep:
            self.assertEqual(lists.download(LINE)[1], 1)
        sleep.assert_called_once_with(5)

    def test_skips_today_and_reports_a_failed_list(self):
        with tempfile.TemporaryDirectory() as folder, mock.patch("builtins.print"):
            command = ["line_stop_lists.py", "--output", folder]
            lists.write(json.dumps(lines(1)), datetime.now(timezone.utc), Path(folder) / "line")
            with mock.patch("sys.argv", command), mock.patch.object(lists, "download", side_effect=ValueError) as get:
                with self.assertRaises(SystemExit) as stop:
                    lists.main()
            self.assertEqual([c.args[0].method for c in get.call_args_list], ["GetDurak_json"])
            self.assertIn("stop", str(stop.exception))


if __name__ == "__main__":
    unittest.main()
