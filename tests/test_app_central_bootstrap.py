import ast
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from flask import Flask

from config import configure_app, resolve_database


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class AppCentralBootstrapTests(unittest.TestCase):
    def test_app_defines_create_app(self):
        tree = ast.parse((PROJECT_ROOT / "app.py").read_text(encoding="utf-8"))
        names = {
            node.name
            for node in tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        }
        self.assertIn("create_app", names)

    def test_app_exposes_global_app_from_create_app(self):
        tree = ast.parse((PROJECT_ROOT / "app.py").read_text(encoding="utf-8"))
        found = False

        for node in tree.body:
            if not isinstance(node, ast.Assign):
                continue
            if not any(isinstance(target, ast.Name) and target.id == "app" for target in node.targets):
                continue
            if isinstance(node.value, ast.Call) and isinstance(node.value.func, ast.Name):
                found = node.value.func.id == "create_app"

        self.assertTrue(found)

    def test_app_has_no_app_factory_dependency(self):
        content = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")
        self.assertNotIn("from app_factory", content)
        self.assertNotIn("import app_factory", content)

    def test_default_sqlite_path_is_absolute(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch.dict(os.environ, {}, clear=True):
                uri, path = resolve_database(tmp)

        self.assertTrue(uri.startswith("sqlite:///"))
        self.assertTrue(Path(path).is_absolute())
        self.assertTrue(path.endswith(str(Path("instance") / "caja.db")))

    def test_postgres_url_is_normalized_and_schema_is_configured(self):
        with patch.dict(
            os.environ,
            {"DATABASE_URL": "postgres://user:pass@host/db"},
            clear=True,
        ):
            app = configure_app(Flask("test"))

        self.assertEqual(
            app.config["SQLALCHEMY_DATABASE_URI"],
            "postgresql://user:pass@host/db",
        )
        self.assertEqual(
            app.config["SQLALCHEMY_ENGINE_OPTIONS"]["connect_args"]["options"],
            "-c search_path=caja",
        )

    def test_relative_sqlite_environment_url_becomes_absolute(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch.dict(
                os.environ,
                {"DATABASE_URL": "sqlite:///data/test.db"},
                clear=True,
            ):
                app = configure_app(Flask("test"), base_dir=tmp)

        self.assertTrue(Path(app.config["DB_PATH"]).is_absolute())
        self.assertTrue(app.config["DB_PATH"].endswith(str(Path("data") / "test.db")))


if __name__ == "__main__":
    unittest.main()
