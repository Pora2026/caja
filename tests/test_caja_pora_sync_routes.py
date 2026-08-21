from __future__ import annotations

import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class CajaPoraSyncRouteSourceTests(unittest.TestCase):
    def test_caja_routes_accepts_sync_callback(self):
        source = (ROOT / "routes" / "caja_routes.py").read_text(encoding="utf-8")
        self.assertIn("caja_sync_day_callback=None", source)

    def test_afternoon_close_triggers_sync_after_close_commit(self):
        source = (ROOT / "routes" / "caja_routes.py").read_text(encoding="utf-8")
        close_start = source.index("def close_shift(id):")
        edit_start = source.index("def edit_all(id):")
        block = source[close_start:edit_start]
        self.assertIn('if s.turn == "AFTERNOON" and caja_sync_day_callback:', block)
        self.assertLess(block.index("db.session.commit()"), block.index("caja_sync_day_callback(s.day)"))

    def test_edit_requeues_full_day_without_breaking_edit(self):
        source = (ROOT / "routes" / "caja_routes.py").read_text(encoding="utf-8")
        edit_start = source.index("def edit_all(id):")
        export_start = source.index('def export_excel():')
        block = source[edit_start:export_start]
        self.assertIn("caja_sync_day_callback(s.day)", block)
        self.assertLess(block.index("db.session.commit()"), block.index("caja_sync_day_callback(s.day)"))

    def test_manual_range_sync_route_and_admin_ui_are_present(self):
        source = (ROOT / "routes" / "caja_routes.py").read_text(encoding="utf-8")
        self.assertIn('caja_sync_range_callback=None', source)
        self.assertIn('@app.route("/caja/sync/pora", methods=["POST"])', source)
        self.assertIn('Sincronizar con PORÁ', source)
        self.assertIn('user.role != "admin"', source)
        self.assertIn('{% if is_admin and sync_enabled %}', source)
        self.assertIn('is_admin=bool(u and u.role == "admin")', source)

    def test_app_wires_range_sync_callback(self):
        source = (ROOT / "app.py").read_text(encoding="utf-8")
        self.assertIn("def sync_caja_range_to_pora", source)
        self.assertIn("caja_sync_range_callback=sync_caja_range_to_pora", source)



if __name__ == "__main__":
    unittest.main()
