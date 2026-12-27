from __future__ import annotations

import json
from datetime import date, datetime
from typing import Callable

import requests


CONTRACT_VERSION = 1
SOURCE_NAME = "caja"
TURN_CODES = ("MORNING", "AFTERNOON")


class CajaPoraSyncService:
    """Construye y envía snapshots diarios de CAJA hacia PORÁ.

    El cierre de CAJA nunca depende del resultado HTTP: primero se persiste el
    cierre y el snapshot queda en una outbox local. Si PORÁ no responde, queda
    PENDING para un reintento posterior.
    """

    def __init__(
        self,
        *,
        db,
        Shift,
        ShiftClose,
        CashExpense,
        CajaSyncOutbox,
        calc_ingreso_neto: Callable,
        base_url: str | None,
        token: str | None,
        start_date: str | date = "2026-08-13",
        timeout_seconds: float = 2.5,
        http_put: Callable = requests.put,
    ):
        self.db = db
        self.Shift = Shift
        self.ShiftClose = ShiftClose
        self.CashExpense = CashExpense
        self.CajaSyncOutbox = CajaSyncOutbox
        self.calc_ingreso_neto = calc_ingreso_neto
        self.base_url = (base_url or "").strip().rstrip("/")
        self.token = (token or "").strip()
        self.start_date = self._parse_date(start_date)
        self.timeout_seconds = float(timeout_seconds)
        self.http_put = http_put

    @staticmethod
    def _parse_date(value) -> date:
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        return date.fromisoformat(str(value))

    @property
    def configured(self) -> bool:
        return bool(self.base_url and self.token)

    def _closed_day_rows(self, day_obj: date):
        shifts = {
            s.turn: s
            for s in self.Shift.query.filter_by(day=day_obj).all()
            if s.turn in TURN_CODES
        }

        if any(code not in shifts for code in TURN_CODES):
            return None
        if any((shifts[code].status or "").upper() != "CLOSED" for code in TURN_CODES):
            return None

        closes = {}
        for code in TURN_CODES:
            close_row = self.ShiftClose.query.filter_by(shift_id=shifts[code].id).first()
            if close_row is None:
                return None
            closes[code] = close_row

        return shifts, closes

    def build_day_payload(self, day_value) -> dict | None:
        day_obj = self._parse_date(day_value)
        if day_obj < self.start_date or day_obj.weekday() == 6:
            return None

        rows = self._closed_day_rows(day_obj)
        if rows is None:
            return None
        shifts, closes = rows

        incomes = {}
        for code in TURN_CODES:
            shift = shifts[code]
            close_row = closes[code]
            egresos = sum(
                int(row.amount or 0)
                for row in self.CashExpense.query.filter_by(shift_id=shift.id).all()
            )
            incomes[code] = int(
                self.calc_ingreso_neto(
                    shift,
                    self.ShiftClose,
                    self.CashExpense,
                    egresos=egresos,
                    cash_final=int(close_row.ending_cash or 0),
                )
            )

        morning = shifts["MORNING"]
        afternoon = shifts["AFTERNOON"]
        afternoon_close = closes["AFTERNOON"]

        return {
            "contract_version": CONTRACT_VERSION,
            "source": SOURCE_NAME,
            "day": day_obj.isoformat(),
            "shifts": {
                "MORNING": {"income": incomes["MORNING"]},
                "AFTERNOON": {"income": incomes["AFTERNOON"]},
            },
            "real_apps_pending": int(morning.sales_pya or 0)
            + int(morning.sales_rappi or 0)
            + int(afternoon.sales_pya or 0)
            + int(afternoon.sales_rappi or 0),
            "daily_bna": int(getattr(morning, "sales_bna", 0) or 0)
            + int(getattr(afternoon, "sales_bna", 0) or 0),
            "daily_mercadopago": int(morning.sales_mp or 0)
            + int(afternoon.sales_mp or 0),
            "daily_cash_withdrawn": int(morning.sales_cash or 0)
            + int(afternoon.sales_cash or 0),
            "cash_opening_balance": int(morning.opening_cash or 0),
            "operating_cash_balance": int(afternoon_close.ending_cash or 0),
        }

    def queue_day(self, day_value):
        payload = self.build_day_payload(day_value)
        if payload is None:
            return None

        day_obj = self._parse_date(payload["day"])
        row = self.CajaSyncOutbox.query.filter_by(day=day_obj).first()
        if row is None:
            row = self.CajaSyncOutbox(day=day_obj)
            self.db.session.add(row)

        row.payload_json = json.dumps(payload, ensure_ascii=False, sort_keys=True)
        row.status = "PENDING"
        row.last_error = None
        row.synced_at = None
        self.db.session.commit()
        return row

    def _send_row(self, row) -> bool:
        if row is None:
            return False
        if not self.configured:
            row.status = "PENDING"
            row.last_error = "sync_not_configured"
            self.db.session.commit()
            return False

        payload = json.loads(row.payload_json)
        url = f"{self.base_url}/api/v1/caja/days/{payload['day']}"
        row.attempts = int(row.attempts or 0) + 1
        row.last_attempt_at = datetime.utcnow()

        try:
            response = self.http_put(
                url,
                json=payload,
                headers={
                    "Authorization": f"Bearer {self.token}",
                    "Content-Type": "application/json",
                },
                timeout=self.timeout_seconds,
            )
            if int(response.status_code) not in (200, 201):
                detail = (getattr(response, "text", "") or "").strip()
                raise RuntimeError(f"HTTP {response.status_code}: {detail[:300]}")
        except Exception as exc:
            row.status = "PENDING"
            row.last_error = str(exc)[:1000]
            self.db.session.commit()
            return False

        row.status = "SENT"
        row.last_error = None
        row.synced_at = datetime.utcnow()
        self.db.session.commit()
        return True

    def queue_and_try_sync(self, day_value) -> bool:
        """Encola el día y hace un intento inmediato sin propagar errores.

        Si el envío actual funciona, aprovecha para reintentar hasta 5 días
        pendientes anteriores. Si PORÁ está caído no multiplica timeouts.
        """
        try:
            row = self.queue_day(day_value)
            if row is None:
                return False
            sent = self._send_row(row)
            if sent:
                pending = (
                    self.CajaSyncOutbox.query
                    .filter(
                        self.CajaSyncOutbox.status == "PENDING",
                        self.CajaSyncOutbox.id != row.id,
                    )
                    .order_by(self.CajaSyncOutbox.day.asc())
                    .limit(5)
                    .all()
                )
                for old_row in pending:
                    self._send_row(old_row)
            return sent
        except Exception:
            self.db.session.rollback()
            return False

    def sync_closed_range(self, start_value=None, end_value=None) -> dict:
        """Fuerza la sincronización de todos los días completos de un rango.

        Está pensada para backfill/resincronización manual. Reutiliza el mismo
        snapshot diario e idempotencia por fecha que la sincronización normal.
        Días anteriores a ``start_date``, domingos o días sin ambos turnos
        cerrados quedan omitidos.
        """
        start_day = self.start_date if start_value in (None, "") else self._parse_date(start_value)
        end_day = date.today() if end_value in (None, "") else self._parse_date(end_value)
        if start_day < self.start_date:
            start_day = self.start_date
        if end_day < start_day:
            raise ValueError("El rango de sincronización es inválido.")

        eligible = 0
        sent = 0
        failed = 0
        skipped = 0
        current = start_day
        while current <= end_day:
            payload = self.build_day_payload(current)
            if payload is None:
                skipped += 1
            else:
                eligible += 1
                row = self.queue_day(current)
                if self._send_row(row):
                    sent += 1
                else:
                    failed += 1
            current = date.fromordinal(current.toordinal() + 1)

        return {
            "start": start_day.isoformat(),
            "end": end_day.isoformat(),
            "eligible": eligible,
            "sent": sent,
            "failed": failed,
            "skipped": skipped,
        }

    def retry_pending(self, limit: int = 10) -> dict:
        rows = (
            self.CajaSyncOutbox.query
            .filter_by(status="PENDING")
            .order_by(self.CajaSyncOutbox.day.asc())
            .limit(max(1, int(limit)))
            .all()
        )
        sent = 0
        failed = 0
        for row in rows:
            if self._send_row(row):
                sent += 1
            else:
                failed += 1
        return {"attempted": len(rows), "sent": sent, "failed": failed}
