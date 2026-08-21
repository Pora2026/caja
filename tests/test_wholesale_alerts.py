from datetime import datetime
from pathlib import Path
import ast
import unittest

from services.wholesale_service import WholesaleService


ROOT = Path(__file__).resolve().parents[1]


class WholesaleAlertsTests(unittest.TestCase):
    def test_eight_operating_hours_ignore_midday_closure_and_sunday(self):
        start = datetime(2026, 8, 19, 19, 30)   # miércoles
        end = datetime(2026, 8, 20, 18, 0)      # jueves
        self.assertEqual(
            WholesaleService.operating_minutes_between(start, end),
            480.0,
        )

        sunday = datetime(2026, 8, 23, 10, 0)
        monday_open = datetime(2026, 8, 24, 8, 0)
        self.assertEqual(
            WholesaleService.operating_minutes_between(sunday, monday_open),
            0.0,
        )

    def test_alert_levels_follow_single_confirmation_flow(self):
        due = datetime(2026, 8, 20, 18, 0)

        upcoming = WholesaleService.alert_kind_for_delivery(
            due,
            now=datetime(2026, 8, 20, 10, 0),
        )
        self.assertEqual(upcoming["level"], "UPCOMING")
        self.assertIsNone(upcoming["action"])

        urgent = WholesaleService.alert_kind_for_delivery(
            due,
            now=datetime(2026, 8, 20, 17, 45),
        )
        self.assertEqual(urgent["level"], "URGENT")
        self.assertEqual(urgent["action"], "CONFIRM_SENT")

        overdue = WholesaleService.alert_kind_for_delivery(
            due,
            now=datetime(2026, 8, 20, 18, 1),
        )
        self.assertEqual(overdue["level"], "OVERDUE")
        self.assertEqual(overdue["action"], "CONFIRM_DELIVERED")

    def test_more_than_eight_operating_hours_has_no_alert(self):
        due = datetime(2026, 8, 22, 18, 0)  # sábado
        result = WholesaleService.alert_kind_for_delivery(
            due,
            now=datetime(2026, 8, 21, 12, 0),  # viernes
        )
        self.assertIsNone(result)

    def test_service_declares_recurring_generation_and_auto_delivery(self):
        source = (ROOT / "services" / "wholesale_service.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        wholesale = next(
            node for node in tree.body
            if isinstance(node, ast.ClassDef) and node.name == "WholesaleService"
        )
        methods = {
            node.name for node in wholesale.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        }
        for method in (
            "ensure_recurring_orders_for_alert_window",
            "auto_deliver_sent_orders",
            "get_active_alerts",
            "confirm_sent",
            "confirm_delivered",
        ):
            self.assertIn(method, methods)
        self.assertIn('BUSINESS_TIMEZONE = "America/Argentina/Buenos_Aires"', source)

    def test_routes_and_app_enable_global_pc_and_mobile_alerts(self):
        routes = (ROOT / "routes" / "wholesale_routes.py").read_text(encoding="utf-8")
        app = (ROOT / "app.py").read_text(encoding="utf-8")
        for token in (
            '"/mayoristas/api/alertas"',
            '"/mayoristas/alerts.js"',
            "confirmar-enviado",
            "confirmar-entregado",
            "POLL_MS = 2 * 60 * 1000",
        ):
            self.assertIn(token, routes)
        self.assertIn("ENVÍO NO CONFIRMADO", (ROOT / "services" / "wholesale_service.py").read_text(encoding="utf-8"))
        self.assertGreaterEqual(app.count('/mayoristas/alerts.js'), 2)
        self.assertIn("current_user=current_user", app)
        self.assertIn("mobile_current_user=mobile_current_user", app)

    def test_polling_stops_when_session_is_not_authenticated(self):
        routes = (ROOT / "routes" / "wholesale_routes.py").read_text(encoding="utf-8")
        self.assertIn("function stopPolling()", routes)
        self.assertIn("response.status === 401 || response.redirected", routes)
        self.assertIn("window.clearInterval(pollingTimer)", routes)


if __name__ == "__main__":
    unittest.main()
