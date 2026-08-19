import unittest

from routes.caja_routes import _resolve_imported_retirado


class CajaJsonImportTests(unittest.TestCase):
    def test_current_backup_uses_retirado(self):
        shift = {
            "retirado": 74000,
            "cash_final": 22400,
            "sales_cash": 96400,
        }
        self.assertEqual(_resolve_imported_retirado(shift), 74000)

    def test_round_trip_preserves_efectivo_bruto(self):
        shift = {
            "retirado": 67000,
            "cash_final": 15000,
            "sales_cash": 82000,
        }
        retirado = _resolve_imported_retirado(shift)
        self.assertEqual(retirado, 67000)
        self.assertEqual(retirado + shift["cash_final"], 82000)

    def test_fallback_close_withdrawn_cash(self):
        shift = {"cash_final": 15000, "sales_cash": 82000}
        close = {"withdrawn_cash": 67000}
        self.assertEqual(_resolve_imported_retirado(shift, close), 67000)

    def test_fallback_reconstructs_gross_minus_final(self):
        shift = {"cash_final": 15000, "sales_cash": 82000}
        self.assertEqual(_resolve_imported_retirado(shift), 67000)

    def test_old_legacy_sales_cash_is_preserved(self):
        shift = {"sales_cash": 67000}
        self.assertEqual(_resolve_imported_retirado(shift), 67000)


if __name__ == "__main__":
    unittest.main()
