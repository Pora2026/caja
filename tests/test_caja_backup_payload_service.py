import unittest
from datetime import date, datetime
from types import SimpleNamespace

from services.caja_backup_payload_service import build_caja_backup_payload


class _Query:
    def __init__(self, rows):
        self.rows = rows

    def order_by(self, *args, **kwargs):
        return self

    def all(self):
        return list(self.rows)


class _Column:
    def asc(self):
        return self


def _model(rows, columns):
    attrs = {"query": _Query(rows)}
    for name in columns:
        attrs[name] = _Column()
    return type("FakeModel", (), attrs)


class CajaBackupPayloadServiceTests(unittest.TestCase):
    def test_backup_is_restorable_caja_contract(self):
        shift = SimpleNamespace(
            id=1,
            day=date(2026, 8, 14),
            turn="MORNING",
            responsible="Sofia",
            opening_cash=11200,
            sales_cash=74000,  # retirado
            sales_mp=385537,
            sales_pya=26609,
            sales_rappi=6300,
            delivery_data_json=None,
            hour_shift=None,
            hour_in=None,
            hour_out=None,
            status="CLOSED",
            closed_at=datetime(2026, 8, 14, 13, 0),
        )
        close = SimpleNamespace(
            shift_id=1,
            withdrawn_cash=74000,
            ending_calc=96400,
            ending_cash=22400,
            difference=0,
            note=None,
            close_ok=1,
            created_at=datetime(2026, 8, 14, 13, 0),
            edited_by=None,
            edited_at=None,
            edit_reason=None,
            edit_count=0,
        )
        expense = SimpleNamespace(
            shift_id=1,
            category="Insumos urgentes",
            amount=42580,
            note=None,
            created_at=datetime(2026, 8, 14, 12, 0),
        )

        Shift = _model([shift], ["day", "turn"])
        CashExpense = _model([expense], ["created_at"])
        ShiftClose = _model([close], ["created_at"])

        payload = build_caja_backup_payload(
            Shift=Shift,
            CashExpense=CashExpense,
            ShiftClose=ShiftClose,
            cash_bruto=lambda s, cash_final=0: int(s.sales_cash or 0) + int(cash_final or 0),
            exported_at=datetime(2026, 8, 18, 13, 0),
        )

        self.assertEqual(payload["type"], "caja_backup")
        self.assertEqual(payload["version"], 1)
        self.assertEqual(payload["range"], {"start": None, "end": None})

        restored = payload["shifts"][0]
        self.assertEqual(restored["retirado"], 74000)
        self.assertEqual(restored["cash_final"], 22400)
        self.assertEqual(restored["sales_cash"], 96400)

        self.assertEqual(payload["expenses"][0]["amount"], 42580)
        self.assertEqual(payload["closes"][0]["withdrawn_cash"], 74000)
        self.assertEqual(payload["closes"][0]["ending_cash"], 22400)


if __name__ == "__main__":
    unittest.main()
