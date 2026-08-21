from decimal import Decimal
from pathlib import Path
import ast
import unittest

from services.wholesale_service import WholesaleService, WholesaleValidationError

ROOT = Path(__file__).resolve().parents[1]


class WholesaleOrdersRecurringTests(unittest.TestCase):
    def test_quantity_accepts_comma_and_preserves_decimal_precision(self):
        self.assertEqual(WholesaleService._quantity_value("8,5"), Decimal("8.500"))
        self.assertEqual(WholesaleService._quantity_value("30"), Decimal("30.000"))
        self.assertEqual(WholesaleService.format_quantity(Decimal("8.500")), "8,5")
        self.assertEqual(WholesaleService.format_quantity(Decimal("30.000")), "30")
        with self.assertRaises(WholesaleValidationError):
            WholesaleService._quantity_value("0")

    def test_weekday_rule_accepts_monday_and_thursday_and_requires_one_day(self):
        values = WholesaleService._weekday_values({"monday": "1", "thursday": "1"})
        self.assertTrue(values["monday"])
        self.assertTrue(values["thursday"])
        self.assertFalse(values["saturday"])
        with self.assertRaises(WholesaleValidationError):
            WholesaleService._weekday_values({})

    def test_service_declares_order_and_recurring_operations(self):
        source = (ROOT / "services" / "wholesale_service.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        wholesale = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "WholesaleService")
        methods = {n.name for n in wholesale.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
        for method in (
            "create_order",
            "update_order",
            "list_upcoming_orders",
            "create_recurring_plan",
            "update_recurring_plan",
            "set_recurring_plan_active",
        ):
            self.assertIn(method, methods)
        self.assertIn('UNIT_KG = "KG"', source)
        self.assertIn('UNIT_UNITS = "UNITS"', source)

    def test_route_module_exposes_orders_recurring_and_mobile_item_editor(self):
        source = (ROOT / "routes" / "wholesale_routes.py").read_text(encoding="utf-8")
        for token in (
            "def wholesale_order_new",
            "def wholesale_order_detail",
            "def wholesale_order_edit",
            "def wholesale_recurring_new",
            "def wholesale_recurring_edit",
            'name="product_id"',
            'name="quantity"',
            "remove-item",
            "@media(max-width:720px)",
        ):
            self.assertIn(token, source)

    def test_app_injects_all_models_needed_by_wholesale_service(self):
        source = (ROOT / "app.py").read_text(encoding="utf-8")
        for token in (
            "WholesaleOrder=WholesaleOrder",
            "WholesaleOrderItem=WholesaleOrderItem",
            "WholesaleRecurringPlan=WholesaleRecurringPlan",
            "WholesaleRecurringPlanItem=WholesaleRecurringPlanItem",
        ):
            self.assertIn(token, source)


if __name__ == "__main__":
    unittest.main()
