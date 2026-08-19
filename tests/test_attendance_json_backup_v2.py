import unittest
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class AttendanceJsonBackupV21SourceTests(unittest.TestCase):
    def setUp(self):
        self.io_source = (
            PROJECT_ROOT / "routes" / "attendance_io_routes.py"
        ).read_text(encoding="utf-8")

    def test_export_is_v2(self):
        self.assertIn('"version": 2', self.io_source)
        self.assertIn('"collaborators": collaborators', self.io_source)
        self.assertIn('"weekly_schedules": weekly_schedules', self.io_source)

    def test_import_accepts_v1_and_v2(self):
        self.assertIn("if version not in (1, 2):", self.io_source)

    def test_legacy_employee_filter_is_not_used_by_json_import(self):
        json_part = self.io_source[
            self.io_source.index("def import_asistencia_json():"):
        ]
        self.assertNotIn("emp not in EMPLOYEES", json_part)
        self.assertNotIn("employee not in EMPLOYEES", json_part)

    def test_weekly_schedule_uses_username_and_local_user_id(self):
        self.assertIn("username=employee", self.io_source)
        self.assertIn("employee_id=user.id", self.io_source)

    def test_empty_auto_placeholders_are_not_exported_or_imported(self):
        self.assertIn(
            "and not _stored_attendance_has_payload(a)",
            self.io_source,
        )
        self.assertIn(
            "and not _incoming_attendance_has_payload(a)",
            self.io_source,
        )
        self.assertIn("placeholders_removed", self.io_source)

    def test_replace_cleans_empty_auto_placeholders_across_backup_range(self):
        self.assertIn(
            'if mode == "replace":',
            self.io_source,
        )
        self.assertIn(
            "range_placeholders_removed",
            self.io_source,
        )
        self.assertIn(
            "Attendance.day >= cleanup_start",
            self.io_source,
        )
        self.assertIn(
            "and not _stored_attendance_has_payload(",
            self.io_source,
        )

    def test_import_canonicalizes_names_ignoring_accents_and_case(self):
        self.assertIn("def _employee_match_key", self.io_source)
        self.assertIn('unicodedata.normalize("NFKD"', self.io_source)
        self.assertIn(
            "employee = _canonical_employee_name(raw_employee)",
            self.io_source,
        )


if __name__ == "__main__":
    unittest.main()
