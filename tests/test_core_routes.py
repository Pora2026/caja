import ast
import unittest
from pathlib import Path

from app import app


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class CoreRoutesTests(unittest.TestCase):
    def test_core_routes_keep_original_urls_and_endpoint_names(self):
        expected = {
            "/": "home",
            "/login": "login",
            "/setup": "setup_password",
            "/logout": "logout",
            "/stock": "stock",
            "/health": "health",
            "/favicon.ico": "favicon",
        }
        actual = {
            rule.rule: rule.endpoint
            for rule in app.url_map.iter_rules()
            if rule.rule in expected
        }
        self.assertEqual(actual, expected)

    def test_health_route_works(self):
        response = app.test_client().get("/health")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_data(as_text=True), "ok")

    def test_protected_home_redirects_to_login(self):
        response = app.test_client().get("/", follow_redirects=False)
        self.assertEqual(response.status_code, 302)
        self.assertIn("/login", response.headers["Location"])

    def test_core_module_does_not_import_app_module(self):
        tree = ast.parse(
            (PROJECT_ROOT / "routes" / "core_routes.py").read_text(
                encoding="utf-8"
            )
        )
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module)
        self.assertNotIn("app", imported)

    def test_app_is_registration_center(self):
        content = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")
        self.assertIn("register_core_routes(", content)
        self.assertIn("from routes.core_routes import", content)

    def test_moved_routes_are_no_longer_declared_in_app(self):
        content = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")
        for declaration in (
            '@app.route("/")',
            '@app.route("/login"',
            '@app.route("/setup"',
            '@app.route("/logout"',
            '@app.route("/stock"',
            '@app.route("/health"',
            '@app.route("/favicon.ico"',
        ):
            self.assertNotIn(declaration, content)


if __name__ == "__main__":
    unittest.main()
