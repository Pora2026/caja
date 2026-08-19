import unittest
from datetime import date
from types import SimpleNamespace

from services.caja_service import (
    expenses_total,
    cash_final_value,
    cash_bruto,
    cash_neto,
    calc_ingreso_bruto,
    calc_ingreso_neto,
    calc_ending_calc,
)


class _FilterResult:
    def __init__(self, rows):
        self._rows = rows

    def all(self):
        return list(self._rows)

    def first(self):
        return self._rows[0] if self._rows else None


class _Query:
    def __init__(self, rows_by_shift):
        self._rows_by_shift = rows_by_shift

    def filter_by(self, *, shift_id):
        return _FilterResult(self._rows_by_shift.get(shift_id, []))


class _Model:
    query = None


class CajaServiceTests(unittest.TestCase):
    def setUp(self):
        self.shift = SimpleNamespace(
            id=7,
            opening_cash=10_000,
            sales_cash=50_000,
            sales_mp=20_000,
            sales_pya=15_000,
            sales_rappi=5_000,
        )

        self.expense_model = type("ExpenseModel", (_Model,), {})
        self.expense_model.query = _Query({
            7: [SimpleNamespace(amount=3_000), SimpleNamespace(amount=2_000)],
        })

        self.close_model = type("CloseModel", (_Model,), {})
        self.close_model.query = _Query({
            7: [SimpleNamespace(ending_cash=12_000)],
        })

    def test_expenses_total(self):
        self.assertEqual(expenses_total(7, self.expense_model), 5_000)

    def test_cash_values(self):
        self.assertEqual(cash_final_value(self.shift, self.close_model), 12_000)
        self.assertEqual(cash_bruto(self.shift, self.close_model), 62_000)
        self.assertEqual(cash_neto(self.shift), 40_000)

    def test_income_calculations(self):
        bruto = calc_ingreso_bruto(
            self.shift,
            5_000,
            self.close_model,
            cash_final=12_000,
        )
        neto = calc_ingreso_neto(
            self.shift,
            self.close_model,
            self.expense_model,
            egresos=5_000,
            cash_final=12_000,
        )

        self.assertEqual(bruto, 107_000)
        self.assertEqual(neto, 102_000)

    def test_legacy_formula_is_preserved_through_july_31(self):
        self.shift.day = date(2026, 7, 31)

        bruto = calc_ingreso_bruto(
            self.shift,
            5_000,
            self.close_model,
            cash_final=12_000,
        )
        neto = calc_ingreso_neto(
            self.shift,
            self.close_model,
            self.expense_model,
            egresos=5_000,
            cash_final=12_000,
        )

        self.assertEqual(bruto, 107_000)
        self.assertEqual(neto, 102_000)

    def test_new_formula_starts_august_1(self):
        self.shift.day = date(2026, 8, 1)

        bruto = calc_ingreso_bruto(
            self.shift,
            5_000,
            self.close_model,
            cash_final=12_000,
        )
        neto = calc_ingreso_neto(
            self.shift,
            self.close_model,
            self.expense_model,
            egresos=5_000,
            cash_final=12_000,
        )

        self.assertEqual(bruto, 97_000)
        self.assertEqual(neto, 92_000)

    def test_august_14_real_case_matches_parallel_spreadsheet(self):
        shift = SimpleNamespace(
            id=14,
            day=date(2026, 8, 14),
            opening_cash=11_200,
            sales_cash=74_000,   # retirado
            sales_mp=385_537,
            sales_pya=26_609,
            sales_rappi=6_300,
        )

        bruto = calc_ingreso_bruto(
            shift,
            42_580,
            self.close_model,
            cash_final=22_400,
        )
        neto = calc_ingreso_neto(
            shift,
            self.close_model,
            self.expense_model,
            egresos=42_580,
            cash_final=22_400,
        )

        self.assertEqual(bruto, 546_226)
        self.assertEqual(neto, 503_646)

    def test_negative_cash_variation_is_reflected(self):
        shift = SimpleNamespace(
            id=17,
            day=date(2026, 8, 17),
            opening_cash=17_700,
            sales_cash=67_000,   # retirado
            sales_mp=231_918,
            sales_pya=27_243,
            sales_rappi=0,
        )

        bruto = calc_ingreso_bruto(
            shift,
            32_000,
            self.close_model,
            cash_final=15_000,
        )
        neto = calc_ingreso_neto(
            shift,
            self.close_model,
            self.expense_model,
            egresos=32_000,
            cash_final=15_000,
        )

        # Variacion de caja: 15.000 - 17.700 = -2.700
        self.assertEqual(bruto, 355_461)
        self.assertEqual(neto, 323_461)

    def test_cash_bruto_is_not_changed_by_new_sales_formula(self):
        self.shift.day = date(2026, 8, 14)

        self.assertEqual(
            cash_bruto(self.shift, self.close_model, cash_final=12_000),
            62_000,
        )

    def test_income_calculation_loads_expenses_when_omitted(self):
        self.assertEqual(
            calc_ingreso_neto(
                self.shift,
                self.close_model,
                self.expense_model,
                cash_final=12_000,
            ),
            102_000,
        )

    def test_legacy_ending_calc_preserves_manual_cash_final(self):
        self.assertEqual(calc_ending_calc(12_000, 50_000), 12_000)

    def test_missing_close_returns_zero(self):
        shift = SimpleNamespace(id=99, sales_cash=1_000, opening_cash=500)
        self.assertEqual(cash_final_value(shift, self.close_model), 0)
        self.assertEqual(cash_bruto(shift, self.close_model), 1_000)


if __name__ == "__main__":
    unittest.main()
