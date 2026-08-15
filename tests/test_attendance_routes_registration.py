import ast
import re
import unittest
from pathlib import Path

from app import app, attendance_service
from services.attendance_core_service import AttendanceCoreService


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class AttendanceRoutesRegistrationTests(unittest.TestCase):
    def test_attendance_urls_and_endpoint_names_are_preserved(self):
        expected = {
            "/asistencia/config": "att_config",
            "/asistencia": "asistencia",
            "/asistencia/export/excel": "att_export_excel",
            "/asistencia/export/json": "att_export_json",
            "/import/asistencia": "import_asistencia",
            "/import/asistencia/json": "import_asistencia_json",
        }

        actual = {
            rule.rule: rule.endpoint
            for rule in app.url_map.iter_rules()
            if rule.rule in expected
        }

        self.assertEqual(actual, expected)

    def test_attendance_routes_are_not_declared_directly_in_app(self):
        content = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")

        declarations = (
            '@app.route("/asistencia/config"',
            '@app.route("/asistencia"',
            '@app.route("/asistencia/export/excel"',
            '@app.route("/asistencia/export/json"',
            '@app.route("/import/asistencia"',
            '@app.route("/import/asistencia/json"',
        )

        for declaration in declarations:
            self.assertNotIn(declaration, content)

    def test_app_reuses_existing_attendance_modules(self):
        content = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")

        self.assertIn(
            "from routes.attendance_routes import register_attendance_routes",
            content,
        )
        self.assertIn(
            "from routes.attendance_io_routes import register_attendance_io_routes",
            content,
        )
        self.assertIn("register_attendance_routes(", content)
        self.assertIn("register_attendance_io_routes(", content)

    def test_attendance_modules_do_not_import_app(self):
        for relative_path in (
            "routes/attendance_routes.py",
            "routes/attendance_io_routes.py",
        ):
            tree = ast.parse(
                (PROJECT_ROOT / relative_path).read_text(encoding="utf-8")
            )

            imported_modules = set()
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    imported_modules.update(
                        alias.name for alias in node.names
                    )
                elif isinstance(node, ast.ImportFrom) and node.module:
                    imported_modules.add(node.module)

            self.assertNotIn("app", imported_modules)

    def test_attendance_endpoints_are_unique(self):
        watched_prefixes = (
            "/asistencia",
            "/import/asistencia",
        )

        endpoint_counts = {}
        for rule in app.url_map.iter_rules():
            if rule.rule.startswith(watched_prefixes):
                endpoint_counts[rule.endpoint] = (
                    endpoint_counts.get(rule.endpoint, 0) + 1
                )

        self.assertTrue(endpoint_counts)
        self.assertTrue(
            all(count == 1 for count in endpoint_counts.values())
        )

    def test_real_attendance_service_replaces_compat_adapter(self):
        content = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")

        self.assertIsInstance(attendance_service, AttendanceCoreService)
        self.assertNotIn("attendance_service_compat", content)
        self.assertNotIn("SimpleNamespace", content)
        self.assertIn("AttendanceCoreService(", content)

        legacy_defs = (
            "def time_to_min(",
            "def diff_minutes(",
            "def compute_work_minutes_and_flags(",
            "def group_for_employee_on_day(",
            "def attendance_summary_rows(",
        )
        for definition in legacy_defs:
            self.assertNotIn(definition, content)

    def test_service_has_every_helper_used_by_attendance_routes(self):
        required = set()

        for relative_path in (
            "routes/attendance_routes.py",
            "routes/attendance_io_routes.py",
        ):
            source = (PROJECT_ROOT / relative_path).read_text(
                encoding="utf-8"
            )
            required.update(
                re.findall(
                    r"attendance_service\.([A-Za-z_][A-Za-z0-9_]*)",
                    source,
                )
            )

        missing = sorted(
            name
            for name in required
            if not hasattr(attendance_service, name)
        )

        self.assertEqual(
            missing,
            [],
            f"Helpers faltantes en AttendanceCoreService: {missing}",
        )


if __name__ == "__main__":
    unittest.main()
