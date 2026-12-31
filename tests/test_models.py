from __future__ import annotations

import unittest

from flask import Flask
from sqlalchemy import inspect

from extensions import db
from models import (
    AdvanceRequest,
    Attendance,
    AttendanceConsumption,
    CalendarDay,
    CashExpense,
    RotationConfig,
    Shift,
    ShiftClose,
    User,
    Vacation,
)


class ModelExtractionTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask("test_models")
        self.app.config.update(
            TESTING=True,
            SQLALCHEMY_DATABASE_URI="sqlite:///:memory:",
            SQLALCHEMY_TRACK_MODIFICATIONS=False,
        )
        db.init_app(self.app)

    def test_model_table_names_are_preserved(self):
        expected = {
            User: "user",
            Shift: "shift",
            CashExpense: "cash_expense",
            ShiftClose: "shift_close",
            Attendance: "attendance",
            AttendanceConsumption: "attendance_consumption",
            RotationConfig: "rotation_config",
            Vacation: "vacation",
            CalendarDay: "calendar_day",
            AdvanceRequest: "advance_request",
        }
        for model, table_name in expected.items():
            with self.subTest(model=model.__name__):
                self.assertEqual(model.__tablename__, table_name)

    def test_all_tables_can_be_created_with_shared_extension(self):
        expected_tables = {
            "user",
            "shift",
            "cash_expense",
            "shift_close",
            "attendance",
            "attendance_consumption",
            "attendance_mark",
            "access_log",
            "rotation_config",
            "vacation",
            "paid_leave",
            "consumption_request",
            "attendance_review",
            "pos_product",
            "pos_sale",
            "pos_sale_item",
            "stock_entry",
            "calendar_day",
            "advance_request",
            "weekly_schedule",
            "schedule_template",
            "pay_estimate",
            "pay_profile",
            "employee_profile",
            "pay_raise",
            "pay_setting",
            "push_key",
            "push_subscription",
            "wholesale_customer",
            "wholesale_product",
            "wholesale_order",
            "wholesale_order_item",
            "wholesale_recurring_plan",
            "wholesale_recurring_plan_item",
            "caja_sync_outbox",
            "pos_category",
            "pos_image",
            "waste_entry",
            "supply",
            "supply_count",
            "pos_order",
            "pos_order_item",
            "pos_order_reminder",
            "shift_audit",
            "shift_trial",
            "app_order",
        }
        with self.app.app_context():
            db.create_all()
            table_names = set(inspect(db.engine).get_table_names())
            self.assertEqual(table_names, expected_tables)

    def test_existing_unique_constraints_are_preserved(self):
        with self.app.app_context():
            db.create_all()
            inspector = inspect(db.engine)

            shift_constraints = {
                item.get("name")
                for item in inspector.get_unique_constraints("shift")
            }
            attendance_constraints = {
                item.get("name")
                for item in inspector.get_unique_constraints("attendance")
            }
            consumption_constraints = {
                item.get("name")
                for item in inspector.get_unique_constraints("attendance_consumption")
            }

            self.assertIn("uq_day_turn", shift_constraints)
            self.assertIn("uq_att_day_emp", attendance_constraints)
            self.assertIn("uq_attcons_att_idx", consumption_constraints)

    def test_foreign_key_targets_are_preserved(self):
        self.assertEqual(
            next(iter(CashExpense.__table__.c.shift_id.foreign_keys)).target_fullname,
            "shift.id",
        )
        self.assertEqual(
            next(iter(ShiftClose.__table__.c.shift_id.foreign_keys)).target_fullname,
            "shift.id",
        )
        self.assertEqual(
            next(iter(AttendanceConsumption.__table__.c.attendance_id.foreign_keys)).target_fullname,
            "attendance.id",
        )
        self.assertEqual(
            next(iter(AdvanceRequest.__table__.c.user_id.foreign_keys)).target_fullname,
            "user.id",
        )
        self.assertEqual(
            next(iter(AdvanceRequest.__table__.c.decided_by_user_id.foreign_keys)).target_fullname,
            "user.id",
        )


if __name__ == "__main__":
    unittest.main()
