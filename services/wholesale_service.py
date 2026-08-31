from __future__ import annotations

import re
import unicodedata
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any


class WholesaleValidationError(ValueError):
    pass


class WholesaleService:
    UNIT_KG = "KG"
    UNIT_UNITS = "UNITS"
    VALID_UNITS = {UNIT_KG, UNIT_UNITS}
    UNIT_LABELS = {
        UNIT_KG: "kg",
        UNIT_UNITS: "unidades",
    }

    STATUS_PENDING = "PENDING"
    STATUS_PREPARING = "PREPARING"
    STATUS_READY = "READY"
    STATUS_SENT = "SENT"
    STATUS_DELIVERED = "DELIVERED"
    STATUS_CANCELLED = "CANCELLED"
    VALID_STATUSES = {
        STATUS_PENDING,
        STATUS_PREPARING,
        STATUS_READY,
        STATUS_SENT,
        STATUS_DELIVERED,
        STATUS_CANCELLED,
    }
    EDITABLE_STATUSES = {
        STATUS_PENDING,
        STATUS_PREPARING,
        STATUS_READY,
        STATUS_CANCELLED,
    }
    STATUS_LABELS = {
        STATUS_PENDING: "Pendiente",
        STATUS_PREPARING: "En preparación",
        STATUS_READY: "Listo",
        STATUS_SENT: "Enviado",
        STATUS_DELIVERED: "Entregado",
        STATUS_CANCELLED: "Cancelado",
    }

    WEEKDAY_FIELDS = (
        ("monday", "Lunes"),
        ("tuesday", "Martes"),
        ("wednesday", "Miércoles"),
        ("thursday", "Jueves"),
        ("friday", "Viernes"),
        ("saturday", "Sábado"),
    )

    BUSINESS_TIMEZONE = "America/Argentina/Buenos_Aires"
    BUSINESS_UTC_OFFSET_HOURS = -3
    ALERT_OPERATING_MINUTES = 8 * 60
    ALERT_CONFIRM_MINUTES = 15
    OPERATING_WINDOWS = (
        (time(8, 0), time(13, 0)),
        (time(16, 30), time(21, 0)),
    )


    def __init__(
        self,
        *,
        db,
        WholesaleCustomer,
        WholesaleProduct,
        WholesaleOrder,
        WholesaleOrderItem,
        WholesaleRecurringPlan,
        WholesaleRecurringPlanItem,
    ):
        self.db = db
        self.WholesaleCustomer = WholesaleCustomer
        self.WholesaleProduct = WholesaleProduct
        self.WholesaleOrder = WholesaleOrder
        self.WholesaleOrderItem = WholesaleOrderItem
        self.WholesaleRecurringPlan = WholesaleRecurringPlan
        self.WholesaleRecurringPlanItem = WholesaleRecurringPlanItem

    @staticmethod
    def _clean(value: Any, *, max_len: int | None = None) -> str:
        text = re.sub(r"\s+", " ", str(value or "").strip())
        if max_len is not None:
            text = text[:max_len]
        return text

    @classmethod
    def _name_key(cls, value: Any) -> str:
        text = cls._clean(value).casefold()
        text = unicodedata.normalize("NFKD", text)
        return "".join(ch for ch in text if not unicodedata.combining(ch))

    @staticmethod
    def _date_value(value: Any, *, label: str = "fecha") -> date:
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        text = str(value or "").strip()
        if not text:
            return date.today()
        try:
            return date.fromisoformat(text)
        except ValueError as exc:
            raise WholesaleValidationError(f"La {label} ingresada no es válida.") from exc

    @staticmethod
    def _time_value(value: Any) -> time:
        if isinstance(value, datetime):
            return value.time().replace(second=0, microsecond=0)
        if isinstance(value, time):
            return value.replace(second=0, microsecond=0)
        text = str(value or "").strip()
        if not text:
            raise WholesaleValidationError("La hora de entrega es obligatoria.")
        try:
            return time.fromisoformat(text)
        except ValueError as exc:
            raise WholesaleValidationError("La hora de entrega no es válida.") from exc

    @classmethod
    def _datetime_value(cls, day_value: Any, time_value: Any) -> datetime:
        day_obj = cls._date_value(day_value, label="fecha de entrega")
        time_obj = cls._time_value(time_value)
        return datetime.combine(day_obj, time_obj)

    @staticmethod
    def _quantity_value(value: Any) -> Decimal:
        text = str(value or "").strip().replace(",", ".")
        if not text:
            raise WholesaleValidationError("La cantidad es obligatoria.")
        try:
            quantity = Decimal(text)
        except InvalidOperation as exc:
            raise WholesaleValidationError("La cantidad ingresada no es válida.") from exc
        if quantity <= 0:
            raise WholesaleValidationError("La cantidad debe ser mayor que cero.")
        return quantity.quantize(Decimal("0.001"))

    @staticmethod
    def format_quantity(value: Any) -> str:
        if value is None:
            return "0"
        try:
            decimal_value = Decimal(value)
        except Exception:
            return str(value)
        text = f"{decimal_value:.3f}".rstrip("0").rstrip(".")
        return text.replace(".", ",")

    def unit_label(self, unit: str) -> str:
        return self.UNIT_LABELS.get(unit, unit or "-")

    def status_label(self, status: str) -> str:
        return self.STATUS_LABELS.get(status, status or "-")

    @classmethod
    def local_now(cls) -> datetime:
        """Hora local operativa de PORÁ, independiente del huso horario de Render."""
        local_tz = timezone(timedelta(hours=cls.BUSINESS_UTC_OFFSET_HOURS))
        return datetime.now(local_tz).replace(tzinfo=None)

    @classmethod
    def operating_minutes_between(cls, start: datetime, end: datetime) -> float:
        """Minutos efectivamente laborables entre dos instantes locales.

        Se computa lunes a sábado, 08:00-13:00 y 16:30-21:00.
        Los cierres intermedios, domingos y horas nocturnas no suman.
        """
        if end <= start:
            return 0.0

        total_seconds = 0.0
        day_cursor = start.date()
        last_day = end.date()
        while day_cursor <= last_day:
            if day_cursor.weekday() <= 5:
                for window_start, window_end in cls.OPERATING_WINDOWS:
                    segment_start = datetime.combine(day_cursor, window_start)
                    segment_end = datetime.combine(day_cursor, window_end)
                    overlap_start = max(start, segment_start)
                    overlap_end = min(end, segment_end)
                    if overlap_end > overlap_start:
                        total_seconds += (overlap_end - overlap_start).total_seconds()
            day_cursor += timedelta(days=1)
        return total_seconds / 60.0

    @classmethod
    def alert_kind_for_delivery(
        cls,
        delivery_at: datetime,
        *,
        now: datetime,
        status: str = "PENDING",
    ):
        """Devuelve la alerta operativa según hora y estado del pedido.

        - > 8 h operativas: sin alerta.
        - <= 8 h operativas: Preparar pedido, sólo mientras está PENDING.
        - PREPARING/READY: se silencia hasta los 15 min previos.
        - <= 15 min: confirmar envío.
        - vencido sin envío: confirmar envío, rojo/repetitivo.
        - SENT/DELIVERED/CANCELLED: sin alerta; SENT se auto-entrega al vencer.
        """
        status = (status or cls.STATUS_PENDING).upper()

        if status in {
            cls.STATUS_SENT,
            cls.STATUS_DELIVERED,
            cls.STATUS_CANCELLED,
        }:
            return None

        if now >= delivery_at:
            return {
                "level": "OVERDUE",
                "title": "ENVÍO NO CONFIRMADO",
                "action": "CONFIRM_SENT",
                "action_label": "Confirmar envío",
            }

        clock_minutes = (delivery_at - now).total_seconds() / 60.0
        if clock_minutes <= cls.ALERT_CONFIRM_MINUTES:
            return {
                "level": "URGENT",
                "title": "CONFIRMAR ENVÍO",
                "action": "CONFIRM_SENT",
                "action_label": "Confirmar envío",
            }

        operating_minutes = cls.operating_minutes_between(now, delivery_at)
        if operating_minutes <= cls.ALERT_OPERATING_MINUTES:
            if status == cls.STATUS_PENDING:
                return {
                    "level": "UPCOMING",
                    "title": "PREPARAR PEDIDO",
                    "action": "START_PREPARING",
                    "action_label": "En preparación",
                }
            # Ya fue reconocido como "En preparación": no molestar hasta
            # entrar en los 15 minutos previos a la entrega.
            return None

        return None

    def _validate_product_name(self, name: str, *, exclude_id: int | None = None) -> str:
        name = self._clean(name, max_len=160)
        if not name:
            raise WholesaleValidationError("El nombre del producto es obligatorio.")

        key = self._name_key(name)
        for row in self.WholesaleProduct.query.all():
            if exclude_id is not None and row.id == exclude_id:
                continue
            if self._name_key(row.name) == key:
                state = "activo" if int(row.is_active or 0) == 1 else "inactivo"
                raise WholesaleValidationError(
                    f"Ya existe el producto '{row.name}' ({state}). "
                    "Editalo o reactivalo en lugar de duplicarlo."
                )
        return name

    def _validate_unit(self, unit: str) -> str:
        unit = self._clean(unit).upper()
        if unit not in self.VALID_UNITS:
            raise WholesaleValidationError("La unidad debe ser kg o unidades.")
        return unit

    def _validate_status(self, status: str, *, allow_operational: bool = True) -> str:
        status = self._clean(status).upper() or self.STATUS_PENDING
        valid = self.VALID_STATUSES if allow_operational else self.EDITABLE_STATUSES
        if status not in valid:
            raise WholesaleValidationError("El estado del pedido no es válido.")
        return status

    # ------------------------------
    # Productos
    # ------------------------------
    def list_products(self, *, include_inactive: bool = False):
        query = self.WholesaleProduct.query
        if not include_inactive:
            query = query.filter_by(is_active=1)
        return query.order_by(self.WholesaleProduct.name.asc()).all()

    def get_product(self, product_id: int):
        return self.WholesaleProduct.query.get_or_404(product_id)

    def create_product(self, *, name: str, unit: str):
        row = self.WholesaleProduct(
            name=self._validate_product_name(name),
            unit=self._validate_unit(unit),
            is_active=1,
        )
        self.db.session.add(row)
        self.db.session.commit()
        return row

    def update_product(self, product_id: int, *, name: str, unit: str):
        row = self.get_product(product_id)
        row.name = self._validate_product_name(name, exclude_id=row.id)
        row.unit = self._validate_unit(unit)
        self.db.session.commit()
        return row

    def set_product_active(self, product_id: int, *, active: bool):
        row = self.get_product(product_id)
        row.is_active = 1 if active else 0
        self.db.session.commit()
        return row

    # ------------------------------
    # Clientes
    # ------------------------------
    def list_customers(self, *, include_inactive: bool = False):
        query = self.WholesaleCustomer.query
        if not include_inactive:
            query = query.filter_by(is_active=1)
        customers = query.order_by(self.WholesaleCustomer.business_name.asc()).all()

        result = []
        for customer in customers:
            has_recurring = (
                self.WholesaleRecurringPlan.query
                .filter_by(customer_id=customer.id, is_active=1)
                .first()
                is not None
            )
            last_order = (
                self.WholesaleOrder.query
                .filter_by(customer_id=customer.id)
                .order_by(self.WholesaleOrder.delivery_at.desc())
                .first()
            )
            result.append({
                "customer": customer,
                "has_recurring": has_recurring,
                "phone_digits": re.sub(r"\D+", "", customer.phone or ""),
                "last_order": last_order,
            })
        return result

    def get_customer(self, customer_id: int):
        return self.WholesaleCustomer.query.get_or_404(customer_id)

    def customer_has_active_recurring(self, customer_id: int) -> bool:
        return (
            self.WholesaleRecurringPlan.query
            .filter_by(customer_id=customer_id, is_active=1)
            .first()
            is not None
        )

    def create_customer(
        self,
        *,
        registered_on,
        responsible_name,
        business_name,
        address="",
        phone="",
        contact_person="",
        notes="",
    ):
        responsible_name = self._clean(responsible_name, max_len=120)
        business_name = self._clean(business_name, max_len=160)
        if not responsible_name:
            raise WholesaleValidationError("El titular / responsable es obligatorio.")
        if not business_name:
            raise WholesaleValidationError("El nombre del local es obligatorio.")

        row = self.WholesaleCustomer(
            registered_on=self._date_value(registered_on),
            responsible_name=responsible_name,
            business_name=business_name,
            address=self._clean(address, max_len=250) or None,
            phone=self._clean(phone, max_len=60) or None,
            contact_person=self._clean(contact_person, max_len=120) or None,
            notes=self._clean(notes) or None,
            is_active=1,
        )
        self.db.session.add(row)
        self.db.session.commit()
        return row

    def update_customer(
        self,
        customer_id: int,
        *,
        registered_on,
        responsible_name,
        business_name,
        address="",
        phone="",
        contact_person="",
        notes="",
    ):
        row = self.get_customer(customer_id)
        responsible_name = self._clean(responsible_name, max_len=120)
        business_name = self._clean(business_name, max_len=160)
        if not responsible_name:
            raise WholesaleValidationError("El titular / responsable es obligatorio.")
        if not business_name:
            raise WholesaleValidationError("El nombre del local es obligatorio.")

        row.registered_on = self._date_value(registered_on)
        row.responsible_name = responsible_name
        row.business_name = business_name
        row.address = self._clean(address, max_len=250) or None
        row.phone = self._clean(phone, max_len=60) or None
        row.contact_person = self._clean(contact_person, max_len=120) or None
        row.notes = self._clean(notes) or None
        self.db.session.commit()
        return row

    def set_customer_active(self, customer_id: int, *, active: bool):
        row = self.get_customer(customer_id)
        row.is_active = 1 if active else 0
        self.db.session.commit()
        return row

    # ------------------------------
    # Items compartidos por pedidos / recurrencias
    # ------------------------------
    def _validated_items(self, items, *, allow_inactive_product_ids=None):
        allow_inactive_product_ids = set(allow_inactive_product_ids or [])
        clean_items = []
        used = set()
        for item in items or []:
            try:
                product_id = int(item.get("product_id") or 0)
            except (TypeError, ValueError):
                product_id = 0
            if not product_id and not str(item.get("quantity") or "").strip():
                continue
            if not product_id:
                raise WholesaleValidationError("Seleccioná un producto en cada renglón cargado.")
            if product_id in used:
                raise WholesaleValidationError("Un mismo producto no puede repetirse en el pedido.")

            product = self.WholesaleProduct.query.get(product_id)
            if not product:
                raise WholesaleValidationError("Uno de los productos seleccionados ya no existe.")
            if int(product.is_active or 0) != 1 and product_id not in allow_inactive_product_ids:
                raise WholesaleValidationError(
                    f"El producto '{product.name}' está inactivo y no puede agregarse a un pedido nuevo."
                )

            clean_items.append({
                "product": product,
                "quantity": self._quantity_value(item.get("quantity")),
                "unit": product.unit,
            })
            used.add(product_id)

        if not clean_items:
            raise WholesaleValidationError("Agregá al menos un producto.")
        return clean_items

    # ------------------------------
    # Pedidos puntuales / reales
    # ------------------------------
    def list_orders(self, *, customer_id: int | None = None, limit: int | None = None):
        query = self.WholesaleOrder.query
        if customer_id is not None:
            query = query.filter_by(customer_id=customer_id)
        query = query.order_by(self.WholesaleOrder.delivery_at.desc())
        if limit:
            query = query.limit(limit)
        return query.all()

    def list_upcoming_orders(self, *, limit: int = 20):
        self.sync_alert_state()
        return (
            self.WholesaleOrder.query
            .filter(self.WholesaleOrder.status.notin_([self.STATUS_DELIVERED, self.STATUS_CANCELLED]))
            .order_by(self.WholesaleOrder.delivery_at.asc())
            .limit(limit)
            .all()
        )

    def get_order(self, order_id: int):
        return self.WholesaleOrder.query.get_or_404(order_id)

    def create_order(
        self,
        *,
        customer_id,
        order_date,
        delivery_date,
        delivery_time,
        status="PENDING",
        notes="",
        items=None,
        recurring_plan_id=None,
    ):
        customer = self.get_customer(int(customer_id))
        if int(customer.is_active or 0) != 1:
            raise WholesaleValidationError("No se puede crear un pedido para un cliente inactivo.")
        clean_items = self._validated_items(items)
        status = self._validate_status(status, allow_operational=False)

        recurring_plan = None
        if recurring_plan_id:
            recurring_plan = self.WholesaleRecurringPlan.query.get(int(recurring_plan_id))
            if not recurring_plan or recurring_plan.customer_id != customer.id:
                raise WholesaleValidationError("El plan recurrente seleccionado no corresponde al cliente.")

        row = self.WholesaleOrder(
            customer_id=customer.id,
            recurring_plan_id=recurring_plan.id if recurring_plan else None,
            order_date=self._date_value(order_date, label="fecha del pedido"),
            delivery_at=self._datetime_value(delivery_date, delivery_time),
            status=status,
            notes=self._clean(notes) or None,
        )
        self.db.session.add(row)
        self.db.session.flush()
        for item in clean_items:
            self.db.session.add(self.WholesaleOrderItem(
                order_id=row.id,
                product_id=item["product"].id,
                quantity=item["quantity"],
                unit=item["unit"],
            ))
        self.db.session.commit()
        return row

    def update_order(
        self,
        order_id: int,
        *,
        customer_id,
        order_date,
        delivery_date,
        delivery_time,
        status,
        notes="",
        items=None,
    ):
        row = self.get_order(order_id)
        customer = self.get_customer(int(customer_id))
        if int(customer.is_active or 0) != 1 and customer.id != row.customer_id:
            raise WholesaleValidationError("No se puede mover el pedido a un cliente inactivo.")

        existing_product_ids = {item.product_id for item in row.items}
        clean_items = self._validated_items(
            items,
            allow_inactive_product_ids=existing_product_ids,
        )
        row.customer_id = customer.id
        row.order_date = self._date_value(order_date, label="fecha del pedido")
        row.delivery_at = self._datetime_value(delivery_date, delivery_time)
        row.status = self._validate_status(status, allow_operational=False)
        row.notes = self._clean(notes) or None

        row.items[:] = []
        self.db.session.flush()
        for item in clean_items:
            row.items.append(self.WholesaleOrderItem(
                product_id=item["product"].id,
                quantity=item["quantity"],
                unit=item["unit"],
            ))
        self.db.session.commit()
        return row

    # ------------------------------
    # Alertas y ejecución operativa
    # ------------------------------
    def _recurring_plan_has_day(self, plan, day_obj: date) -> bool:
        field = (
            "monday", "tuesday", "wednesday", "thursday",
            "friday", "saturday", "sunday",
        )[day_obj.weekday()]
        return field != "sunday" and bool(getattr(plan, field, False))

    def _recurring_order_exists_for_day(self, plan_id: int, day_obj: date) -> bool:
        start = datetime.combine(day_obj, time.min)
        end = start + timedelta(days=1)
        return (
            self.WholesaleOrder.query
            .filter(
                self.WholesaleOrder.recurring_plan_id == plan_id,
                self.WholesaleOrder.delivery_at >= start,
                self.WholesaleOrder.delivery_at < end,
            )
            .first()
            is not None
        )

    def ensure_recurring_orders_for_alert_window(self, *, now: datetime | None = None) -> int:
        """Materializa sólo las recurrencias que ya entraron en la ventana operativa.

        Esto evita crear semanas enteras por adelantado y conserva cada ocurrencia
        como pedido real independiente cuando ya es relevante para la operación.
        """
        now = now or self.local_now()
        created = 0
        plans = (
            self.WholesaleRecurringPlan.query
            .filter_by(is_active=1)
            .all()
        )

        # Siete días alcanzan para encontrar el próximo día configurado; sólo se
        # materializa si está dentro de las 8 horas operativas o ya venció hoy.
        for plan in plans:
            if int(plan.customer.is_active or 0) != 1:
                continue
            for offset in range(0, 7):
                day_obj = now.date() + timedelta(days=offset)
                if not self._recurring_plan_has_day(plan, day_obj):
                    continue
                delivery_at = datetime.combine(day_obj, plan.delivery_time)
                is_overdue_today = offset == 0 and delivery_at <= now
                in_alert_window = (
                    delivery_at > now
                    and self.operating_minutes_between(now, delivery_at)
                    <= self.ALERT_OPERATING_MINUTES
                )
                if not (is_overdue_today or in_alert_window):
                    continue
                if self._recurring_order_exists_for_day(plan.id, day_obj):
                    continue

                order = self.WholesaleOrder(
                    customer_id=plan.customer_id,
                    recurring_plan_id=plan.id,
                    order_date=day_obj,
                    delivery_at=delivery_at,
                    status=self.STATUS_PENDING,
                    notes="Pedido recurrente generado automáticamente.",
                )
                self.db.session.add(order)
                self.db.session.flush()
                for plan_item in plan.items:
                    order.items.append(self.WholesaleOrderItem(
                        product_id=plan_item.product_id,
                        quantity=plan_item.quantity,
                        unit=plan_item.unit,
                    ))
                created += 1

        if created:
            self.db.session.commit()
        return created

    def auto_deliver_sent_orders(self, *, now: datetime | None = None) -> int:
        """Cierra automáticamente pedidos enviados al llegar la hora pactada."""
        now = now or self.local_now()
        rows = (
            self.WholesaleOrder.query
            .filter(
                self.WholesaleOrder.status == self.STATUS_SENT,
                self.WholesaleOrder.delivery_at <= now,
            )
            .all()
        )
        for row in rows:
            row.status = self.STATUS_DELIVERED
            # La entrega automática representa el cumplimiento al horario pactado.
            row.delivered_at = row.delivery_at
        if rows:
            self.db.session.commit()
        return len(rows)

    def sync_alert_state(self, *, now: datetime | None = None) -> None:
        now = now or self.local_now()
        self.ensure_recurring_orders_for_alert_window(now=now)
        self.auto_deliver_sent_orders(now=now)

    def _items_summary(self, order) -> str:
        return "; ".join(
            f"{self.format_quantity(item.quantity)} {self.unit_label(item.unit)} {item.product.name}"
            for item in order.items
        )

    def get_active_alerts(self, *, now: datetime | None = None) -> list[dict]:
        now = now or self.local_now()
        self.sync_alert_state(now=now)

        rows = (
            self.WholesaleOrder.query
            .filter(
                self.WholesaleOrder.status.in_([
                    self.STATUS_PENDING,
                    self.STATUS_PREPARING,
                    self.STATUS_READY,
                ])
            )
            .order_by(self.WholesaleOrder.delivery_at.asc())
            .all()
        )
        alerts = []
        for order in rows:
            kind = self.alert_kind_for_delivery(
                order.delivery_at,
                now=now,
                status=order.status,
            )
            if not kind:
                continue
            customer = order.customer
            alerts.append({
                "order_id": order.id,
                "level": kind["level"],
                "title": kind["title"],
                "action": kind["action"],
                "action_label": kind["action_label"],
                "business_name": customer.business_name or "Cliente mayorista",
                "person_name": customer.contact_person or customer.responsible_name or "",
                "delivery_at": order.delivery_at.isoformat(timespec="minutes"),
                "delivery_label": order.delivery_at.strftime("%d/%m/%Y %H:%M"),
                "items_summary": self._items_summary(order),
                "status": order.status,
            })
        return alerts

    def mark_preparing(self, order_id: int):
        order = self.get_order(order_id)
        if order.status == self.STATUS_PENDING:
            order.status = self.STATUS_PREPARING
            self.db.session.commit()
            return order
        if order.status in {self.STATUS_PREPARING, self.STATUS_READY}:
            return order
        raise WholesaleValidationError(
            "Este pedido ya no puede marcarse como en preparación."
        )

    def cancel_order(self, order_id: int):
        order = self.get_order(order_id)
        if order.status == self.STATUS_DELIVERED:
            raise WholesaleValidationError(
                "Un pedido entregado no puede cancelarse."
            )
        if order.status == self.STATUS_CANCELLED:
            return order
        order.status = self.STATUS_CANCELLED
        self.db.session.commit()
        return order

    def confirm_sent(self, order_id: int, *, now: datetime | None = None):
        now = now or self.local_now()
        order = self.get_order(order_id)
        if order.status in {self.STATUS_CANCELLED, self.STATUS_DELIVERED}:
            raise WholesaleValidationError("Este pedido ya no admite confirmación de envío.")
        order.status = self.STATUS_SENT
        order.sent_at = now
        self.db.session.commit()
        return order

    def confirm_delivered(self, order_id: int, *, now: datetime | None = None):
        now = now or self.local_now()
        order = self.get_order(order_id)
        if order.status == self.STATUS_CANCELLED:
            raise WholesaleValidationError("El pedido está cancelado.")
        if order.status == self.STATUS_DELIVERED:
            return order
        if now < order.delivery_at:
            raise WholesaleValidationError(
                "La confirmación de entrega manual sólo se habilita al vencer el horario pactado."
            )
        order.status = self.STATUS_DELIVERED
        order.delivered_at = now
        self.db.session.commit()
        return order

    # ------------------------------
    # Planes recurrentes
    # ------------------------------
    def list_recurring_plans(self, *, customer_id: int, include_inactive: bool = False):
        query = self.WholesaleRecurringPlan.query.filter_by(customer_id=customer_id)
        if not include_inactive:
            query = query.filter_by(is_active=1)
        return query.order_by(self.WholesaleRecurringPlan.delivery_time.asc()).all()

    def get_recurring_plan(self, plan_id: int):
        return self.WholesaleRecurringPlan.query.get_or_404(plan_id)

    def recurring_days(self, plan) -> list[str]:
        return [label for field, label in self.WEEKDAY_FIELDS if bool(getattr(plan, field, False))]

    def recurring_days_text(self, plan) -> str:
        days = self.recurring_days(plan)
        return ", ".join(days) if days else "Sin días"

    @classmethod
    def _weekday_values(cls, source) -> dict[str, bool]:
        values = {}
        for field, _label in cls.WEEKDAY_FIELDS:
            raw = source.get(field) if hasattr(source, "get") else getattr(source, field, False)
            values[field] = str(raw or "").lower() in {"1", "true", "on", "yes"} if not isinstance(raw, bool) else raw
        if not any(values.values()):
            raise WholesaleValidationError("Seleccioná al menos un día de entrega recurrente.")
        return values

    def create_recurring_plan(
        self,
        *,
        customer_id,
        delivery_time,
        weekdays,
        items=None,
    ):
        customer = self.get_customer(int(customer_id))
        if int(customer.is_active or 0) != 1:
            raise WholesaleValidationError("No se puede crear una recurrencia para un cliente inactivo.")
        clean_items = self._validated_items(items)
        day_values = self._weekday_values(weekdays)

        row = self.WholesaleRecurringPlan(
            customer_id=customer.id,
            delivery_time=self._time_value(delivery_time),
            is_active=1,
            **day_values,
        )
        self.db.session.add(row)
        self.db.session.flush()
        for item in clean_items:
            row.items.append(self.WholesaleRecurringPlanItem(
                product_id=item["product"].id,
                quantity=item["quantity"],
                unit=item["unit"],
            ))
        self.db.session.commit()
        return row

    def update_recurring_plan(
        self,
        plan_id: int,
        *,
        delivery_time,
        weekdays,
        items=None,
    ):
        row = self.get_recurring_plan(plan_id)
        existing_product_ids = {item.product_id for item in row.items}
        clean_items = self._validated_items(
            items,
            allow_inactive_product_ids=existing_product_ids,
        )
        day_values = self._weekday_values(weekdays)

        row.delivery_time = self._time_value(delivery_time)
        for field, value in day_values.items():
            setattr(row, field, value)
        row.items[:] = []
        self.db.session.flush()
        for item in clean_items:
            row.items.append(self.WholesaleRecurringPlanItem(
                product_id=item["product"].id,
                quantity=item["quantity"],
                unit=item["unit"],
            ))
        self.db.session.commit()
        return row

    def set_recurring_plan_active(self, plan_id: int, *, active: bool):
        row = self.get_recurring_plan(plan_id)
        row.is_active = 1 if active else 0
        self.db.session.commit()
        return row
