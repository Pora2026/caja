import ast
import unittest
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class BackupTriggerSourceTests(unittest.TestCase):
    def test_regular_backup_calls_are_noop_by_default(self):
        source = (PROJECT_ROOT / "app.py").read_text(encoding="utf-8")
        tree = ast.parse(source)

        fn = next(
            node for node in tree.body
            if isinstance(node, ast.FunctionDef)
            and node.name == "backup_caja_local_y_drive"
        )

        args = [a.arg for a in fn.args.kwonlyargs]
        self.assertIn("force", args)
        self.assertIn("if not force:", ast.get_source_segment(source, fn))

    def test_only_shift_close_forces_automatic_backup(self):
        source = (PROJECT_ROOT / "routes" / "caja_routes.py").read_text(
            encoding="utf-8"
        )

        self.assertEqual(
            source.count("backup_caja_local_y_drive(force=True)"),
            1,
        )

        close_index = source.index("def close_shift")
        force_index = source.index(
            "backup_caja_local_y_drive(force=True)",
            close_index,
        )
        self.assertGreater(force_index, close_index)


if __name__ == "__main__":
    unittest.main()
