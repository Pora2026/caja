import unittest
from datetime import date
from types import SimpleNamespace

from services.caja_flow_service import (
    prev_turn_of,
    get_locked_opening_cash,
    is_placeholder_shift,
    get_caja_summary,
)


class _FilterResult:
    def __init__(self, rows):
        self._rows = list(rows)

    def first(self):
        return self._rows[0] if self._rows else None


class _FilterByQuery:
    def __init__(self, resolver):
        self._resolver = resolver

    def filter_by(self, **kwargs):
        return _FilterResult(self._resolver(kwargs))


class _Field:
    def __eq__(self, other):
        return ("eq", other)

    def __ge__(self, other):
        return ("ge", other)

    def __le__(self, other):
        return ("le", other)

    def asc(self):
        return self

    def desc(self):
        return self


class _SummaryQuery:
    def __init__(self, rows):
        self._rows = list(rows)
        self.limit_value = None

    def join(self, *args, **kwargs):
        return self

    def filter(self, *args, **kwargs):
        return self

    def order_by(self, *args, **kwargs):
        return self

    def limit(self, value):
        self.limit_value = value
        return self

    def all(self):
        if self.limit_value is None:
            return list(self._rows)
        return list(self._rows[: self.limit_value])


class _Session:
    def __init__(self, rows):
        self._rows = rows

    def query(self, *models):
        return _SummaryQuery(self._rows)


class CajaFlowServiceTests(unittest.TestCase):
    def test_prev_turn(self):
        d = date(2026, 8, 3)
        self.assertEqual(prev_turn_of(d, "AFTERNOON"), (d, "MORNING"))
        self.assertEqual(prev_turn_of(d, "MORNING"), (date(2026, 8, 2), "AFTERNOON"))

    def test_locked_opening_prefers_ending_calc(self):
        previous = SimpleNamespace(id=9, status="CLOSED")
        close = SimpleNamespace(ending_calc=12_000, ending_cash=11_000)

        Shift = type("Shift", (), {})
        Shift.query = _FilterByQuery(
            lambda values: [previous]
            if values == {"day": date(2026, 8, 3), "turn": "MORNING"}
            else []
        )
        ShiftClose = type("ShiftClose", (), {})
        ShiftClose.query = _FilterByQuery(
            lambda values: [close] if values == {"shift_id": 9} else []
        )

        value = get_locked_opening_cash(
            date(2026, 8, 3), "AFTERNOON", Shift, ShiftClose
        )
        self.assertEqual(value, 12_000)

    def test_locked_opening_falls_back_to_ending_cash(self):
        previous = SimpleNamespace(id=9, status="CLOSED")
        close = SimpleNamespace(ending_calc=0, ending_cash=11_000)

        Shift = type("Shift", (), {})
        Shift.query = _FilterByQuery(lambda values: [previous])
        ShiftClose = type("ShiftClose", (), {})
        ShiftClose.query = _FilterByQuery(lambda values: [close])

        value = get_locked_opening_cash(
            date(2026, 8, 3), "AFTERNOON", Shift, ShiftClose
        )
        self.assertEqual(value, 11_000)

    def test_placeholder_shift(self):
        shift = SimpleNamespace(
            id=5,
            status="CLOSED",
            opening_cash=0,
            sales_cash=0,
            sales_mp=0,
            sales_pya=0,
            sales_rappi=0,
            sales_apps=0,
        )
        Expense = type("Expense", (), {})
        Expense.query = _FilterByQuery(lambda values: [])
        Close = type("Close", (), {})
        Close.query = _FilterByQuery(
            lambda values: [SimpleNamespace(
                withdrawn_cash=0,
                ending_calc=0,
                ending_cash=0,
                difference=0,
                note=None,
            )]
        )

        self.assertTrue(is_placeholder_shift(shift, Expense, Close))
        shift.sales_mp = 1
        self.assertFalse(is_placeholder_shift(shift, Expense, Close))

    def test_summary_preserves_current_output(self):
        shift = SimpleNamespace(
            id=7,
            day=date(2026, 8, 3),
            turn="MORNING",
            responsible="Bernardo",
            opening_cash=10_000,
            sales_cash=50_000,
            sales_mp=20_000,
            sales_pya=15_000,
            sales_rappi=5_000,
            status="CLOSED",
        )
        close = SimpleNamespace(
            shift_id=7,
            ending_cash=12_000,
            difference=0,
            close_ok=1,
        )

        Shift = type("Shift", (), {
            "id": _Field(),
            "status": _Field(),
            "day": _Field(),
            "turn": _Field(),
            "responsible": _Field(),
        })
        ShiftClose = type("ShiftClose", (), {"shift_id": _Field()})
        CashExpense = type("CashExpense", (), {})
        db = SimpleNamespace(session=_Session([(shift, close)]))

        def expenses_total(shift_id, model):
            self.assertEqual(shift_id, 7)
            self.assertIs(model, CashExpense)
            return 5_000

        def calc_ingreso_bruto(row, expenses, close_model, *, cash_final=None):
            self.assertIs(close_model, ShiftClose)
            return 107_000

        def calc_ingreso_neto(row, close_model, expense_model, *, egresos=None, cash_final=None):
            self.assertIs(close_model, ShiftClose)
            self.assertIs(expense_model, CashExpense)
            return 102_000

        def cash_bruto(row, close_model, *, cash_final=None):
            self.assertIs(close_model, ShiftClose)
            return 62_000

        rows = get_caja_summary(
            db,
            Shift,
            ShiftClose,
            CashExpense,
            limit=200,
            weekday_es=lambda d: "Lunes",
            responsible_name=lambda name: name,
            turn_names={"MORNING": "Manana"},
            expenses_total=expenses_total,
            calc_ingreso_bruto=calc_ingreso_bruto,
            calc_ingreso_neto=calc_ingreso_neto,
            cash_bruto=cash_bruto,
        )

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["day"], "2026-08-03")
        self.assertEqual(rows[0]["turn_name"], "Manana")
        self.assertEqual(rows[0]["sales_cash"], 62_000)
        self.assertEqual(rows[0]["ventas_bruto"], 107_000)
        self.assertEqual(rows[0]["ventas_neto"], 102_000)
        self.assertEqual(rows[0]["expenses"], 5_000)


if __name__ == "__main__":
    unittest.main()
