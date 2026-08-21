from __future__ import annotations

from datetime import date, datetime

from extensions import db


class WholesaleCustomer(db.Model):
    __tablename__ = "wholesale_customer"

    id = db.Column(db.Integer, primary_key=True)
    registered_on = db.Column(db.Date, nullable=False, default=date.today)
    responsible_name = db.Column(db.String(120), nullable=False)
    business_name = db.Column(db.String(160), nullable=False)
    address = db.Column(db.String(250))
    phone = db.Column(db.String(60))
    contact_person = db.Column(db.String(120))
    notes = db.Column(db.Text)
    is_active = db.Column(db.Integer, nullable=False, default=1)
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)
    updated_at = db.Column(
        db.DateTime,
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )

    orders = db.relationship("WholesaleOrder", back_populates="customer")
    recurring_plans = db.relationship(
        "WholesaleRecurringPlan",
        back_populates="customer",
    )


class WholesaleProduct(db.Model):
    __tablename__ = "wholesale_product"

    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(160), nullable=False, unique=True)
    unit = db.Column(db.String(10), nullable=False)  # KG / UNITS
    is_active = db.Column(db.Integer, nullable=False, default=1)
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)
    updated_at = db.Column(
        db.DateTime,
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )

    order_items = db.relationship("WholesaleOrderItem", back_populates="product")
    recurring_items = db.relationship(
        "WholesaleRecurringPlanItem",
        back_populates="product",
    )


class WholesaleRecurringPlan(db.Model):
    __tablename__ = "wholesale_recurring_plan"

    id = db.Column(db.Integer, primary_key=True)
    customer_id = db.Column(
        db.Integer,
        db.ForeignKey("wholesale_customer.id"),
        nullable=False,
    )
    delivery_time = db.Column(db.Time, nullable=False)
    monday = db.Column(db.Boolean, nullable=False, default=False)
    tuesday = db.Column(db.Boolean, nullable=False, default=False)
    wednesday = db.Column(db.Boolean, nullable=False, default=False)
    thursday = db.Column(db.Boolean, nullable=False, default=False)
    friday = db.Column(db.Boolean, nullable=False, default=False)
    saturday = db.Column(db.Boolean, nullable=False, default=False)
    is_active = db.Column(db.Integer, nullable=False, default=1)
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)
    updated_at = db.Column(
        db.DateTime,
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )

    customer = db.relationship("WholesaleCustomer", back_populates="recurring_plans")
    items = db.relationship(
        "WholesaleRecurringPlanItem",
        back_populates="plan",
        cascade="all, delete-orphan",
    )
    orders = db.relationship("WholesaleOrder", back_populates="recurring_plan")


class WholesaleRecurringPlanItem(db.Model):
    __tablename__ = "wholesale_recurring_plan_item"

    id = db.Column(db.Integer, primary_key=True)
    plan_id = db.Column(
        db.Integer,
        db.ForeignKey("wholesale_recurring_plan.id"),
        nullable=False,
    )
    product_id = db.Column(
        db.Integer,
        db.ForeignKey("wholesale_product.id"),
        nullable=False,
    )
    quantity = db.Column(db.Numeric(12, 3), nullable=False)
    unit = db.Column(db.String(10), nullable=False)  # snapshot: KG / UNITS

    plan = db.relationship("WholesaleRecurringPlan", back_populates="items")
    product = db.relationship("WholesaleProduct", back_populates="recurring_items")

    __table_args__ = (
        db.UniqueConstraint(
            "plan_id",
            "product_id",
            name="uq_wholesale_recurring_plan_product",
        ),
    )


class WholesaleOrder(db.Model):
    __tablename__ = "wholesale_order"

    id = db.Column(db.Integer, primary_key=True)
    customer_id = db.Column(
        db.Integer,
        db.ForeignKey("wholesale_customer.id"),
        nullable=False,
    )
    recurring_plan_id = db.Column(
        db.Integer,
        db.ForeignKey("wholesale_recurring_plan.id"),
        nullable=True,
    )
    order_date = db.Column(db.Date, nullable=False, default=date.today)
    delivery_at = db.Column(db.DateTime, nullable=False)
    status = db.Column(db.String(24), nullable=False, default="PENDING")
    notes = db.Column(db.Text)
    sent_at = db.Column(db.DateTime)
    delivered_at = db.Column(db.DateTime)
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)
    updated_at = db.Column(
        db.DateTime,
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )

    customer = db.relationship("WholesaleCustomer", back_populates="orders")
    recurring_plan = db.relationship("WholesaleRecurringPlan", back_populates="orders")
    items = db.relationship(
        "WholesaleOrderItem",
        back_populates="order",
        cascade="all, delete-orphan",
    )


class WholesaleOrderItem(db.Model):
    __tablename__ = "wholesale_order_item"

    id = db.Column(db.Integer, primary_key=True)
    order_id = db.Column(
        db.Integer,
        db.ForeignKey("wholesale_order.id"),
        nullable=False,
    )
    product_id = db.Column(
        db.Integer,
        db.ForeignKey("wholesale_product.id"),
        nullable=False,
    )
    quantity = db.Column(db.Numeric(12, 3), nullable=False)
    unit = db.Column(db.String(10), nullable=False)  # snapshot: KG / UNITS

    order = db.relationship("WholesaleOrder", back_populates="items")
    product = db.relationship("WholesaleProduct", back_populates="order_items")

    __table_args__ = (
        db.UniqueConstraint(
            "order_id",
            "product_id",
            name="uq_wholesale_order_product",
        ),
    )
