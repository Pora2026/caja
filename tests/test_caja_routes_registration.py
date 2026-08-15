import ast
import inspect
import unittest
from pathlib import Path

from app import app
from routes.caja_routes import register_caja_routes


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class CajaRoutesRegistrationTests(unittest.TestCase):
    def test_caja_urls_and_endpoint_names_are_preserved(self):
        expected = {
            "/caja": "caja_index",
            "/caja/open/<turn>": "open_shift",
            "/caja/shift/<int:id>": "shift",
            "/caja/shift/<int:id>/delivery_draft": "save_delivery_draft",
            "/caja/shift/<int:id>/sales": "sales",
            "/caja/shift/<int:id>/expense": "expense",
            "/caja/shift/<int:id>/close": "close_shift",
            "/caja/shift/<int:id>/edit_all": "edit_all",
            "/caja/export/excel": "export_excel",
            "/caja/export/json": "export_caja_json",
            "/import/caja": "import_caja",
            "/import/caja/json": "import_caja_json",
        }

        actual = {
            rule.rule: rule.endpoint
            for rule in app.url_map.iter_rules()
            if rule.rule in expected
        }

        self.assertEqual(actual, expected)

    def test_caja_routes_are_not_declared_directly_in_app(self):
        content = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")

        declarations = (
            '@app.route("/caja"',
            '@app.route("/caja/open/<turn>"',
            '@app.route("/caja/shift/<int:id>"',
            '@app.route("/caja/shift/<int:id>/delivery_draft"',
            '@app.route("/caja/shift/<int:id>/sales"',
            '@app.route("/caja/shift/<int:id>/expense"',
            '@app.route("/caja/shift/<int:id>/close"',
            '@app.route("/caja/shift/<int:id>/edit_all"',
            '@app.route("/caja/export/excel"',
            '@app.route("/caja/export/json"',
            '@app.route("/import/caja"',
            '@app.route("/import/caja/json"',
        )

        for declaration in declarations:
            self.assertNotIn(declaration, content)

    def test_app_is_registration_center_for_caja(self):
        content = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")

        self.assertIn(
            "from routes.caja_routes import register_caja_routes",
            content,
        )
        self.assertIn("register_caja_routes(", content)

    def test_caja_module_does_not_import_app(self):
        tree = ast.parse(
            (PROJECT_ROOT / "routes" / "caja_routes.py").read_text(
                encoding="utf-8"
            )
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

    def test_caja_endpoints_are_unique(self):
        endpoint_counts = {}

        for rule in app.url_map.iter_rules():
            if (
                rule.rule.startswith("/caja")
                or rule.rule.startswith("/import/caja")
            ):
                endpoint_counts[rule.endpoint] = (
                    endpoint_counts.get(rule.endpoint, 0) + 1
                )

        self.assertTrue(endpoint_counts)
        self.assertTrue(
            all(count == 1 for count in endpoint_counts.values())
        )

    def test_registration_dependencies_are_explicit(self):
        signature = inspect.signature(register_caja_routes)

        required = {
            "db",
            "login_required",
            "current_user",
            "backup_caja_local_y_drive",
            "Shift",
            "ShiftClose",
            "CashExpense",
            "build_delivery_payload",
            "delivery_sanitize_payload",
            "caja_get_caja_summary",
            "caja_is_placeholder_shift",
        }

        self.assertTrue(
            required.issubset(set(signature.parameters))
        )

    def test_registration_does_not_require_legacy_placeholder_wrapper(self):
        signature = inspect.signature(register_caja_routes)

        self.assertNotIn(
            "is_placeholder_shift",
            signature.parameters,
        )
        self.assertIn(
            "caja_is_placeholder_shift",
            signature.parameters,
        )



if __name__ == "__main__":
    unittest.main()
