from __future__ import annotations

import unittest

from flask import Flask

from extensions import db
from infrastructure.database import (
    ensure_columns_shift,
    ensure_columns_user_mobile,
    init_db,
    is_sqlite,
    seed_users,
    table_columns,
)
from models import User


class DatabaseInfrastructureTests(unittest.TestCase):
    def create_app(self) -> Flask:
        app = Flask(__name__)
        app.config.update(
            TESTING=True,
            SQLALCHEMY_DATABASE_URI="sqlite:///:memory:",
            SQLALCHEMY_TRACK_MODIFICATIONS=False,
        )
        db.init_app(app)
        return app

    def test_is_sqlite_reads_application_configuration(self):
        app = Flask(__name__)
        app.config["SQLALCHEMY_DATABASE_URI"] = "sqlite:///:memory:"
        self.assertTrue(is_sqlite(app))

        app.config["SQLALCHEMY_DATABASE_URI"] = "postgresql://example/test"
        self.assertFalse(is_sqlite(app))

    def test_init_db_creates_tables_and_seeds_users(self):
        app = self.create_app()

        init_db(app, ["Paula"], ["Bernardo"])

        with app.app_context():
            users = {
                user.username: user.role
                for user in User.query.order_by(User.username.asc()).all()
            }
            self.assertEqual(users, {"Bernardo": "admin", "Paula": "user"})
            self.assertIn("shift", db.metadata.tables)
            self.assertIn("attendance", db.metadata.tables)

    def test_seed_users_is_idempotent(self):
        app = self.create_app()

        with app.app_context():
            db.create_all()
            seed_users(["Paula"], ["Bernardo"])
            seed_users(["Paula"], ["Bernardo"])
            self.assertEqual(User.query.count(), 2)

    def test_legacy_shift_columns_are_added(self):
        app = self.create_app()

        with app.app_context():
            with db.engine.begin() as conn:
                conn.exec_driver_sql("CREATE TABLE shift (id INTEGER PRIMARY KEY)")

            ensure_columns_shift(app)
            columns = set(table_columns(app, "shift"))

            self.assertTrue(
                {
                    "sales_pya",
                    "sales_rappi",
                    "sales_apps",
                    "delivery_data_json",
                    "hour_shift",
                    "hour_in",
                    "hour_out",
                }.issubset(columns)
            )

    def test_legacy_user_mobile_columns_are_added(self):
        app = self.create_app()

        with app.app_context():
            with db.engine.begin() as conn:
                conn.exec_driver_sql("CREATE TABLE user (id INTEGER PRIMARY KEY)")

            ensure_columns_user_mobile(app)
            columns = set(table_columns(app, "user"))

            self.assertTrue(
                {
                    "mobile_pin_hash",
                    "mobile_pin_fingerprint",
                    "mobile_pin_attempts",
                    "mobile_pin_locked_until",
                }.issubset(columns)
            )


if __name__ == "__main__":
    unittest.main()
