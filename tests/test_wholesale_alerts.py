from datetime import datetime
from pathlib import Path
import ast
import unittest

from services.wholesale_service import WholesaleService


ROOT = Path(__file__).resolve().parents[1]


class WholesaleAlertsTests(unittest.TestCase):
    def test_eight_operating_hours_ignore_midday_closure_and_sunday(self):
        start = datetime(2026, 8, 19, 19, 30)
        end = datetime(2026, 8, 20, 18, 0)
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

    def test_more_than_eight_operating_hours_has_no_alert(self):
        due = datetime(2026, 8, 22, 18, 0)
        result = WholesaleService.alert_kind_for_delivery(
            due,
            now=datetime(2026, 8, 21, 12, 0),
            status="PENDING",
        )
        self.assertIsNone(result)

    def test_pending_enters_preparation_window(self):
        due = datetime(2026, 8, 20, 18, 0)
        alert = WholesaleService.alert_kind_for_delivery(
            due,
            now=datetime(2026, 8, 20, 10, 0),
            status="PENDING",
        )
        self.assertEqual(alert["level"], "UPCOMING")
        self.assertEqual(alert["action"], "START_PREPARING")
        self.assertEqual(alert["action_label"], "En preparación")

    def test_preparing_is_silent_until_fifteen_minutes(self):
        due = datetime(2026, 8, 20, 18, 0)
        silent = WholesaleService.alert_kind_for_delivery(
            due,
            now=datetime(2026, 8, 20, 10, 0),
            status="PREPARING",
        )
        self.assertIsNone(silent)

        urgent = WholesaleService.alert_kind_for_delivery(
            due,
            now=datetime(2026, 8, 20, 17, 45),
            status="PREPARING",
        )
        self.assertEqual(urgent["level"], "URGENT")
        self.assertEqual(urgent["action"], "CONFIRM_SENT")

    def test_overdue_unsent_still_requires_send_confirmation(self):
        due = datetime(2026, 8, 20, 18, 0)
        overdue = WholesaleService.alert_kind_for_delivery(
            due,
            now=datetime(2026, 8, 20, 18, 1),
            status="PREPARING",
        )
        self.assertEqual(overdue["level"], "OVERDUE")
        self.assertEqual(overdue["action"], "CONFIRM_SENT")

    def test_sent_has_no_alert_and_is_auto_delivered_by_service(self):
        due = datetime(2026, 8, 20, 18, 0)
        result = WholesaleService.alert_kind_for_delivery(
            due,
            now=datetime(2026, 8, 20, 17, 50),
            status="SENT",
        )
        self.assertIsNone(result)

        source = (ROOT / "services" / "wholesale_service.py").read_text(encoding="utf-8")
        self.assertIn("def auto_deliver_sent_orders", source)
        self.assertIn("self.WholesaleOrder.status == self.STATUS_SENT", source)
        self.assertIn("row.status = self.STATUS_DELIVERED", source)

    def test_service_declares_operational_methods(self):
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
            "mark_preparing",
            "confirm_sent",
            "cancel_order",
        ):
            self.assertIn(method, methods)

    def test_routes_expose_prepare_modify_cancel_and_send(self):
        routes = (ROOT / "routes" / "wholesale_routes.py").read_text(encoding="utf-8")
        for token in (
            '"/mayoristas/api/alertas"',
            '"/mayoristas/alerts.js"',
            "en-preparacion",
            "confirmar-enviado",
            "cancelar",
            "Modificar pedido",
            "Cancelar pedido",
        ):
            self.assertIn(token, routes)


if __name__ == "__main__":
    unittest.main()
