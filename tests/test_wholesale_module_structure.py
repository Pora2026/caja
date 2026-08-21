from pathlib import Path
import ast
import unittest


ROOT = Path(__file__).resolve().parents[1]


class WholesaleModuleStructureTests(unittest.TestCase):
    def test_wholesale_model_declares_expected_entities(self):
        source = (ROOT / "models" / "wholesale.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        names = {node.name for node in tree.body if isinstance(node, ast.ClassDef)}
        expected = {
            "WholesaleCustomer",
            "WholesaleProduct",
            "WholesaleOrder",
            "WholesaleOrderItem",
            "WholesaleRecurringPlan",
            "WholesaleRecurringPlanItem",
        }
        self.assertTrue(expected.issubset(names))
        self.assertIn("db.Numeric(12, 3)", source)
        self.assertIn('default="PENDING"', source)

    def test_models_package_exports_all_wholesale_entities(self):
        source = (ROOT / "models" / "__init__.py").read_text(encoding="utf-8")
        for name in (
            "WholesaleCustomer",
            "WholesaleProduct",
            "WholesaleOrder",
            "WholesaleOrderItem",
            "WholesaleRecurringPlan",
            "WholesaleRecurringPlanItem",
        ):
            self.assertIn(f'"{name}"', source)

    def test_app_registers_wholesale_module(self):
        source = (ROOT / "app.py").read_text(encoding="utf-8")
        self.assertIn("WholesaleService", source)
        self.assertIn("register_wholesale_routes(", source)

    def test_panel_has_wholesale_card(self):
        source = (ROOT / "routes" / "core_routes.py").read_text(encoding="utf-8")
        self.assertIn("url_for('wholesale_index')", source)
        self.assertIn("Mayoristas", source)

    def test_routes_are_responsive_and_expose_stage_one_crud(self):
        source = (ROOT / "routes" / "wholesale_routes.py").read_text(encoding="utf-8")
        self.assertIn('@app.route("/mayoristas")', source)
        self.assertIn("wholesale_customer_new", source)
        self.assertIn("wholesale_products", source)
        self.assertIn("@media(max-width:720px)", source)


if __name__ == "__main__":
    unittest.main()
