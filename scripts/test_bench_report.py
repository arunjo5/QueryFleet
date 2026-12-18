import csv
import shutil
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from bench_report import medians, scaling_chart, table

ROOT = Path(__file__).resolve().parents[1]
RECORDED = ROOT / "results" / "sf10"


class ReportTest(unittest.TestCase):
    def test_published_numbers_and_chart(self):
        values = medians(RECORDED)
        self.assertIn(table(values), (ROOT / "README.md").read_text())
        self.assertEqual(scaling_chart(values), (RECORDED / "scaling.svg").read_text())

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        shutil.copyfile(RECORDED / "queryfleet.csv", self.directory / "queryfleet.csv")
        with (RECORDED / "spark.csv").open() as src:
            self.header, *self.samples = csv.reader(src)

    def report(self, samples):
        with (self.directory / "spark.csv").open("w", newline="") as dst:
            csv.writer(dst).writerows([self.header, *samples])
        return medians(self.directory)

    def test_warmup_is_excluded_and_sample_order_does_not_matter(self):
        measured = sorted(int(row[4]) for row in self.samples if row[2] == "q1" and row[3] != "0")
        self.samples[0][4] = str(measured[-1] * 2)
        self.assertEqual(self.report(reversed(self.samples))["Q1"][-1], measured[1])

    def test_reject_incomplete_duplicate_or_mismatched_results(self):
        for bad in (self.samples[1:], self.samples[:-1], self.samples + [self.samples[0]]):
            with self.assertRaises(ValueError):
                self.report(bad)
        self.samples[-1][-1] = str(int(self.samples[-1][-1]) + 1)
        with self.assertRaises(ValueError):
            self.report(self.samples)
