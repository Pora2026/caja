import unittest

import app as app_module
from extensions import db as shared_db


class DbExtensionTests(unittest.TestCase):
    def test_app_uses_shared_db_extension(self):
        self.assertIs(app_module.db, shared_db)

    def test_sqlalchemy_extension_is_registered(self):
        self.assertIn("sqlalchemy", app_module.app.extensions)

    def test_models_use_shared_metadata(self):
        self.assertIs(app_module.User.metadata, shared_db.metadata)
        self.assertIs(app_module.Shift.metadata, shared_db.metadata)
        self.assertIs(app_module.Attendance.metadata, shared_db.metadata)


if __name__ == "__main__":
    unittest.main()
