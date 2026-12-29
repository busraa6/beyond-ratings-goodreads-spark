import sys
import unittest
from pathlib import Path

source = Path(__file__).parent
if not (source / "analysis_statistics.py").is_file():
    source = source.parent / "src"
sys.path.insert(0, str(source))
from analysis_statistics import analyze, paired_bootstrap, user_metrics


class StatisticsTests(unittest.TestCase):
    def test_ranking_metrics_include_misses(self):
        recall, ap = user_metrics([10, 11, 12, 13], [11, 13])
        self.assertEqual(recall, 1)
        self.assertEqual(ap, 0.5)
        self.assertEqual(user_metrics([1, 2], [99]), (0, 0))

    def test_identical_models_have_zero_interval(self):
        report = paired_bootstrap([0, 0, 0], 100)
        self.assertEqual(report["ci95"], [0, 0])
        self.assertFalse(report["interval_excludes_zero"])

    def test_pairing_not_independent_sampling(self):
        report = paired_bootstrap([0.1, 0.1, 0.1], 100)
        self.assertAlmostEqual(report["ci95"][0], 0.1)
        self.assertAlmostEqual(report["ci95"][1], 0.1)

    def test_coverage_and_zero_hit_users(self):
        rows = [dict(user_id=uid, als_recall=0, als_ap=0, popularity_recall=0, popularity_ap=0,
                     exact_count=10, exact_in_catalog=8, target_count=2, targets_in_catalog=1)
                for uid in (1, 2)]
        report = analyze(rows, 100)
        self.assertEqual(report["candidate_catalog_coverage"]["exact_top10_micro"], 0.8)
        self.assertEqual(report["candidate_catalog_coverage"]["heldout_targets_micro"], 0.5)
        with self.assertRaises(ValueError):
            analyze([rows[0], rows[0]], 100)

    def test_nonfinite_and_empty_targets_rejected(self):
        with self.assertRaises(ValueError):
            paired_bootstrap([0, float("nan")], 100)
        with self.assertRaises(ValueError):
            user_metrics([1], [])


if __name__ == "__main__":
    unittest.main()
