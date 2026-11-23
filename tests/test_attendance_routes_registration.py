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
            "/asistencia/detalle": "attendance_detail",
            "/asistencia/horarios": "attendance_weekly_schedule",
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
            '@app.route("/asistencia/detalle"',
            '@app.route("/asistencia/horarios"',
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

    def test_main_attendance_template_is_reduced_to_daily_operational_fields(self):
        content = (PROJECT_ROOT / "routes/attendance_routes.py").read_text(
            encoding="utf-8"
        )

        self.assertIn("<th>Empleado</th>", content)
        self.assertIn("<th>Turno</th>", content)
        self.assertIn("<th>Entrada</th>", content)
        self.assertIn("<th>Incidencias</th>", content)
        self.assertIn("<th>Salida</th>", content)
        self.assertIn("<th>Hs. dia</th>", content)
        self.assertIn("attendance_detail", content)
        self.assertIn('value="save_times"', content)

    def test_detail_screen_owns_novelties_notes_and_consumptions(self):
        content = (PROJECT_ROOT / "routes/attendance_routes.py").read_text(
            encoding="utf-8"
        )

        self.assertIn("ATTENDANCE_DETAIL_HTML", content)
        self.assertIn('name="novelty"', content)
        self.assertIn('name="notes"', content)
        self.assertIn('name="cons_count"', content)

    def test_config_screen_manages_collaborators_instead_of_ab_rotation(self):
        content = (PROJECT_ROOT / "routes/attendance_routes.py").read_text(
            encoding="utf-8"
        )

        self.assertIn("add_collaborator", content)
        self.assertIn("rename_collaborator", content)
        self.assertIn("deactivate_collaborator", content)
        self.assertIn("reactivate_collaborator", content)
        self.assertNotIn("Rotacion semanal (A/B)", content)
        self.assertNotIn('name="g_{{e}}"', content)

    def test_daily_attendance_uses_dynamic_active_collaborators(self):
        content = (PROJECT_ROOT / "routes/attendance_routes.py").read_text(
            encoding="utf-8"
        )

        self.assertIn(
            "active_employees = attendance_service.active_employee_names()",
            content,
        )
        self.assertIn(
            "filter_employees = list(active_employees)",
            content,
        )

    def test_weekly_schedule_screen_and_early_exit_are_present(self):
        content = (PROJECT_ROOT / "routes/attendance_routes.py").read_text(
            encoding="utf-8"
        )

        self.assertIn("WEEKLY_SCHEDULE_HTML", content)
        self.assertIn("attendance_weekly_schedule", content)
        self.assertIn("Mantener semana anterior", content)
        self.assertIn("Guardar semana", content)
        self.assertIn("Justificar salida", content)
        self.assertIn(
            "expected_times_for_employee",
            content,
        )

    def test_weekly_schedule_is_two_rows_per_collaborator(self):
        content = (PROJECT_ROOT / "routes/attendance_routes.py").read_text(
            encoding="utf-8"
        )

        self.assertIn("Lunes a Viernes", content)
        self.assertIn("Sábado", content)
        self.assertIn("u{{emp.id}}_weekday_layout", content)
        self.assertIn("u{{emp.id}}_saturday_shift", content)
        self.assertNotIn("for r in emp.days", content)
        self.assertIn("07:55 → 13:00", content)
        self.assertIn("15:55 → 21:00", content)

    def test_weekly_hours_plan_is_recalculated_in_browser(self):
        content = (PROJECT_ROOT / "routes/attendance_routes.py").read_text(
            encoding="utf-8"
        )

        self.assertIn("function updateWeekdayPlan", content)
        self.assertIn("weekday-plan-{{emp.id}}", content)
        self.assertIn("timeToMinutes", content)
        self.assertIn("total === 545", content)

    def test_corrido_daily_save_clears_inactive_segment(self):
        content = (PROJECT_ROOT / "routes/attendance_routes.py").read_text(
            encoding="utf-8"
        )

        self.assertIn("layout == 'CORRIDO' and corrido_morning", content)
        self.assertIn("row.afternoon_in = None", content)
        self.assertIn("row.afternoon_out = None", content)

    def test_generic_schedule_note_is_suppressed_by_specific_incidents_or_novelty(self):
        content = (PROJECT_ROOT / "routes/attendance_routes.py").read_text(
            encoding="utf-8"
        )

        self.assertIn("generic_schedule_note", content)
        self.assertIn("not specific_incident", content)
        self.assertIn("not has_novelty", content)
        self.assertIn("Diferencia de horas - justificar", content)

    def test_corrido_compensation_is_visibly_labeled(self):
        content = (PROJECT_ROOT / "routes/attendance_routes.py").read_text(
            encoding="utf-8"
        )

        self.assertIn("total === 545", content)
        self.assertIn(">compensado</div>", content)
        self.assertIn("weekday_compensation", content)

    def test_saturday_can_be_off(self):
        content = (PROJECT_ROOT / "routes/attendance_routes.py").read_text(
            encoding="utf-8"
        )
        self.assertIn('value="OFF"', content)
        self.assertIn('select.value === "OFF"', content)
        self.assertIn("'is_off': is_off", content)

    def test_employee_filter_uses_only_active_collaborators(self):
        content = (PROJECT_ROOT / "routes/attendance_routes.py").read_text(
            encoding="utf-8"
        )
        self.assertIn(
            "filter_employees = list(active_employees)",
            content,
        )
        self.assertNotIn(
            "filter_employees = attendance_service.employee_filter_names()",
            content,
        )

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
