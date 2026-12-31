import unittest

from routes.attendance_routes import FULL_DAY_NOVELTIES, covered_by_novelty


class NoveltyJustifiesWarningsTest(unittest.TestCase):
    def test_rp_covers_tardiness_first(self):
        self.assertEqual(covered_by_novelty(120, [115, 0, 0, 0]), [0, 0, 0, 0])

    def test_rp_leftover_goes_to_exit(self):
        self.assertEqual(covered_by_novelty(60, [30, 45, 0, 0]), [0, 15, 0, 0])

    def test_absence_is_full_day(self):
        self.assertIn("Inasistencia", FULL_DAY_NOVELTIES)


if __name__ == "__main__":
    unittest.main()
