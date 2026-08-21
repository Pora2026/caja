from __future__ import annotations

import json
import unittest
from datetime import date
from types import SimpleNamespace

from flask import Flask

from extensions import db
from models.caja import CashExpense, Shift, ShiftClose
from models.caja_sync import CajaSyncOutbox
from services.caja_service import calc_ingreso_neto
from services.caja_sync_service import CajaPoraSyncService


class _Response:
    def __init__(self, status_code=200, text="ok"):
        self.status_code = status_code
        self.text = text


class CajaPoraSyncTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.config.update(
            SQLALCHEMY_DATABASE_URI="sqlite:///:memory:",
            SQLALCHEMY_TRACK_MODIFICATIONS=False,
        )
        db.init_app(self.app)
        self.ctx = self.app.app_context()
        self.ctx.push()
        db.create_all()

    def tearDown(self):
        db.session.remove()
        db.drop_all()
        self.ctx.pop()

    def _service(self, http_put=lambda *a, **k: _Response(200)):
        return CajaPoraSyncService(
            db=db,
            Shift=Shift,
            ShiftClose=ShiftClose,
            CashExpense=CashExpense,
            CajaSyncOutbox=CajaSyncOutbox,
            calc_ingreso_neto=calc_ingreso_neto,
            base_url="http://127.0.0.1:5001",
            token="test-token",
            start_date="2026-08-13",
            http_put=http_put,
        )

    def _seed_day(self, day=date(2026, 8, 20)):
        m = Shift(day=day, turn="MORNING", responsible="A", opening_cash=10000,
                  sales_cash=53000, sales_mp=263060, sales_pya=23707, sales_rappi=6500,
                  status="CLOSED")
        a = Shift(day=day, turn="AFTERNOON", responsible="B", opening_cash=17200,
                  sales_cash=172000, sales_mp=235294, sales_pya=27112, sales_rappi=0,
                  status="CLOSED")
        db.session.add_all([m, a])
        db.session.flush()
        db.session.add_all([
            ShiftClose(shift_id=m.id, withdrawn_cash=53000, ending_calc=70200,
                       ending_cash=17200, difference=0),
            ShiftClose(shift_id=a.id, withdrawn_cash=172000, ending_calc=187100,
                       ending_cash=15100, difference=0),
        ])
        db.session.commit()
        return m, a

    def test_snapshot_matches_confirmed_mapping(self):
        m, a = self._seed_day()
        service = self._service()
        payload = service.build_day_payload(m.day)
        self.assertEqual(payload["contract_version"], 1)
        self.assertEqual(payload["source"], "caja")
        self.assertEqual(payload["day"], "2026-08-20")
        self.assertEqual(payload["real_apps_pending"], 57319)
        self.assertEqual(payload["daily_mercadopago"], 498354)
        self.assertEqual(payload["daily_cash_withdrawn"], 225000)
        self.assertEqual(payload["operating_cash_balance"], 15100)
        self.assertEqual(payload["shifts"]["MORNING"]["income"], calc_ingreso_neto(m, ShiftClose, CashExpense))
        self.assertEqual(payload["shifts"]["AFTERNOON"]["income"], calc_ingreso_neto(a, ShiftClose, CashExpense))

    def test_does_not_build_before_august_13(self):
        service = self._service()
        self.assertIsNone(service.build_day_payload(date(2026, 8, 12)))

    def test_requires_both_closed_turns(self):
        m = Shift(day=date(2026, 8, 20), turn="MORNING", responsible="A", opening_cash=0, status="CLOSED")
        db.session.add(m)
        db.session.flush()
        db.session.add(ShiftClose(shift_id=m.id, withdrawn_cash=0, ending_calc=0, ending_cash=0, difference=0))
        db.session.commit()
        self.assertIsNone(self._service().build_day_payload(m.day))

    def test_queue_is_idempotent_by_day(self):
        self._seed_day()
        service = self._service()
        first = service.queue_day(date(2026, 8, 20))
        second = service.queue_day(date(2026, 8, 20))
        self.assertEqual(first.id, second.id)
        self.assertEqual(CajaSyncOutbox.query.count(), 1)

    def test_failed_http_keeps_pending_and_never_raises(self):
        self._seed_day()
        def broken(*args, **kwargs):
            raise RuntimeError("receiver down")
        service = self._service(http_put=broken)
        self.assertFalse(service.queue_and_try_sync(date(2026, 8, 20)))
        row = CajaSyncOutbox.query.one()
        self.assertEqual(row.status, "PENDING")
        self.assertEqual(row.attempts, 1)
        self.assertIn("receiver down", row.last_error)

    def test_success_marks_outbox_sent(self):
        self._seed_day()
        calls = []
        def fake_put(url, **kwargs):
            calls.append((url, kwargs))
            return _Response(201, '{"ok":true}')
        service = self._service(http_put=fake_put)
        self.assertTrue(service.queue_and_try_sync(date(2026, 8, 20)))
        row = CajaSyncOutbox.query.one()
        self.assertEqual(row.status, "SENT")
        self.assertEqual(row.attempts, 1)
        self.assertIsNotNone(row.synced_at)
        self.assertTrue(calls[0][0].endswith("/api/v1/caja/days/2026-08-20"))
        self.assertEqual(calls[0][1]["headers"]["Authorization"], "Bearer test-token")

    def test_requeue_after_edit_replaces_payload_not_row(self):
        _, a = self._seed_day()
        service = self._service()
        row1 = service.queue_day(date(2026, 8, 20))
        a.sales_mp = 300000
        db.session.commit()
        row2 = service.queue_day(date(2026, 8, 20))
        self.assertEqual(row1.id, row2.id)
        payload = json.loads(row2.payload_json)
        self.assertEqual(payload["daily_mercadopago"], 563060)
        self.assertEqual(row2.status, "PENDING")

    def test_manual_range_sync_sends_all_complete_days_and_skips_incomplete(self):
        self._seed_day(date(2026, 8, 13))
        self._seed_day(date(2026, 8, 14))
        # 15/08 queda incompleto a propósito.
        m = Shift(day=date(2026, 8, 15), turn="MORNING", responsible="A", opening_cash=0, status="CLOSED")
        db.session.add(m)
        db.session.flush()
        db.session.add(ShiftClose(shift_id=m.id, withdrawn_cash=0, ending_calc=0, ending_cash=0, difference=0))
        db.session.commit()

        calls = []
        def fake_put(url, **kwargs):
            calls.append(url)
            return _Response(200, '{"ok":true}')

        result = self._service(http_put=fake_put).sync_closed_range("2026-08-13", "2026-08-15")
        self.assertEqual(result["eligible"], 2)
        self.assertEqual(result["sent"], 2)
        self.assertEqual(result["failed"], 0)
        self.assertEqual(result["skipped"], 1)
        self.assertEqual(CajaSyncOutbox.query.count(), 2)
        self.assertEqual(len(calls), 2)

    def test_manual_range_sync_never_crosses_historical_cutoff(self):
        self._seed_day(date(2026, 8, 12))
        self._seed_day(date(2026, 8, 13))
        calls = []
        def fake_put(url, **kwargs):
            calls.append(url)
            return _Response(200, 'ok')
        result = self._service(http_put=fake_put).sync_closed_range("2026-08-01", "2026-08-13")
        self.assertEqual(result["start"], "2026-08-13")
        self.assertEqual(result["sent"], 1)
        self.assertTrue(calls[0].endswith("/api/v1/caja/days/2026-08-13"))

    def test_manual_range_resync_reuses_same_outbox_row(self):
        self._seed_day(date(2026, 8, 20))
        service = self._service()
        first = service.sync_closed_range("2026-08-20", "2026-08-20")
        second = service.sync_closed_range("2026-08-20", "2026-08-20")
        self.assertEqual(first["sent"], 1)
        self.assertEqual(second["sent"], 1)
        self.assertEqual(CajaSyncOutbox.query.count(), 1)



if __name__ == "__main__":
    unittest.main()
