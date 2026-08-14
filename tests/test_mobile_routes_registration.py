import ast
import unittest
from pathlib import Path

from app import app


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class MobileRoutesRegistrationTests(unittest.TestCase):
    def test_mobile_routes_keep_historical_urls_and_endpoints(self):
        expected = {
            "/admin/pin_mobile": "admin_pin_mobile",
            "/m": "m_login",
            "/m/menu": "m_menu",
            "/m/logout": "m_logout",
            "/m/adelantos/nuevo": "m_adv_new",
            "/m/admin/adelantos": "m_adv_admin",
            "/m/admin/adelantos/<int:adv_id>/decide": "m_adv_decide",
            "/m/adelantos/historial": "m_adv_history",
        }

        actual = {
            rule.rule: rule.endpoint
            for rule in app.url_map.iter_rules()
            if rule.rule in expected
        }

        self.assertEqual(actual, expected)

    def test_mobile_routes_are_not_declared_directly_in_app(self):
        content = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")
        declarations = (
            '@app.route("/admin/pin_mobile"',
            '@app.route("/m"',
            '@app.route("/m/menu"',
            '@app.route("/m/logout"',
            '@app.route("/m/adelantos/nuevo"',
            '@app.route("/m/admin/adelantos"',
            '@app.route("/m/admin/adelantos/<int:adv_id>/decide"',
            '@app.route("/m/adelantos/historial"',
        )
        for declaration in declarations:
            self.assertNotIn(declaration, content)

    def test_app_registers_existing_mobile_module(self):
        content = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")
        self.assertIn(
            "from routes.mobile_routes import register_mobile_routes",
            content,
        )
        self.assertIn("register_mobile_routes(", content)

    def test_mobile_module_does_not_import_app(self):
        tree = ast.parse(
            (PROJECT_ROOT / "routes" / "mobile_routes.py").read_text(
                encoding="utf-8"
            )
        )

        imported_modules = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported_modules.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported_modules.add(node.module)

        self.assertNotIn("app", imported_modules)

    def test_mobile_route_endpoints_are_unique(self):
        endpoint_counts = {}
        for rule in app.url_map.iter_rules():
            if rule.rule.startswith("/m") or rule.rule == "/admin/pin_mobile":
                endpoint_counts[rule.endpoint] = (
                    endpoint_counts.get(rule.endpoint, 0) + 1
                )

        self.assertTrue(endpoint_counts)
        self.assertTrue(all(count == 1 for count in endpoint_counts.values()))


if __name__ == "__main__":
    unittest.main()
