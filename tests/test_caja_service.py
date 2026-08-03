import unittest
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
