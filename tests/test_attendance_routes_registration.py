import ast
import unittest
from pathlib import Path

from app import app, attendance_service_compat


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

    def test_core_attendance_helpers_remain_legacy_for_this_step(self):
        content = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")

        # Esta prueba es deliberada: este paso mueve rutas, no modifica
        # todavía la lógica horaria/salarial.
        self.assertIn(
            "def compute_work_minutes_and_flags(a) -> dict:",
            content,
        )
        self.assertIn(
            "compute_work_minutes_and_flags=compute_work_minutes_and_flags",
            content,
        )
        self.assertIn("def time_to_min(t: str)", content)
        self.assertIn("def diff_minutes(t_in: str, t_out: str)", content)

    def test_attendance_service_adapter_has_every_required_helper(self):
        source = (
            PROJECT_ROOT / "routes" / "attendance_routes.py"
        ).read_text(encoding="utf-8")

        import re
        required = set(
            re.findall(
                r"attendance_service\.([A-Za-z_][A-Za-z0-9_]*)",
                source,
            )
        )
        missing = sorted(
            name
            for name in required
            if not hasattr(attendance_service_compat, name)
        )

        self.assertEqual(
            missing,
            [],
            f"Helpers faltantes en attendance_service_compat: {missing}",
        )


if __name__ == "__main__":
    unittest.main()
