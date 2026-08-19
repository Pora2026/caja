import ast
import unittest
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class CollaboratorArchitectureTests(unittest.TestCase):
    def test_user_id_remains_identity_and_attendance_name_is_synced_on_rename(self):
        source = (
            PROJECT_ROOT / "services" / "attendance_core_service.py"
        ).read_text(encoding="utf-8")

        self.assertIn("def rename_collaborator", source)
        self.assertIn('{"employee": new_name}', source)
        self.assertIn("u.username = new_name", source)
        self.assertNotIn("self.db.session.delete(u)", source)

    def test_delete_is_soft_delete(self):
        source = (
            PROJECT_ROOT / "services" / "attendance_core_service.py"
        ).read_text(encoding="utf-8")

        self.assertIn("def deactivate_collaborator", source)
        self.assertIn("u.is_active = 0", source)

    def test_inactive_mobile_session_is_rejected(self):
        source = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")
        tree = ast.parse(source)

        fn = next(
            n for n in tree.body
            if isinstance(n, ast.FunctionDef)
            and n.name == "mobile_current_user"
        )
        snippet = ast.get_source_segment(source, fn)
        self.assertIn("is_active", snippet)


if __name__ == "__main__":
    unittest.main()
