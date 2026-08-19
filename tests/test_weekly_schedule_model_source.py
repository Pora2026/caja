import unittest
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class WeeklyScheduleModelSourceTests(unittest.TestCase):
    def test_weekly_schedule_uses_stable_user_identity(self):
        source = (
            PROJECT_ROOT / "models" / "attendance.py"
        ).read_text(encoding="utf-8")

        self.assertIn("class WeeklySchedule", source)
        self.assertIn('db.ForeignKey("user.id")', source)
        self.assertIn(
            '"uq_weekly_schedule_employee_day"',
            source,
        )

    def test_models_exports_weekly_schedule(self):
        source = (
            PROJECT_ROOT / "models" / "__init__.py"
        ).read_text(encoding="utf-8")
        self.assertIn("WeeklySchedule", source)


if __name__ == "__main__":
    unittest.main()
