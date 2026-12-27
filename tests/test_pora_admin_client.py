import unittest

import requests

from services.pora_admin_client import PoraAdminClient, PoraAdminError, parse_amount


class _Resp:
    def __init__(self, status, data):
        self.status_code = status
        self._data = data

    def json(self):
        if self._data is None:
            raise ValueError("no json")
        return self._data


class ParseAmountTests(unittest.TestCase):
    def test_formats(self):
        cases = {"": None, "  ": None, "185217": 185217, "185.217": 185217, "1.234.567": 1234567,
                 "185.217,50": 185217.5, "$ 80.000": 80000, "1300.5": 1300.5, "1300,5": 1300.5,
                 "0": 0, "-1.200": -1200}
        for raw, want in cases.items():
            self.assertEqual(parse_amount(raw), want, raw)

    def test_invalid(self):
        with self.assertRaises(ValueError):
            parse_amount("mil")


class ClientTests(unittest.TestCase):
    def test_not_configured(self):
        with self.assertRaises(PoraAdminError):
            PoraAdminClient(base_url="", token="").get_day("2026-12-22")

    def test_sends_token_and_path(self):
        seen = {}

        def http(method, url, **kw):
            seen.update(method=method, url=url, **kw)
            return _Resp(200, {"ok": True, "day": "2026-12-22"})

        c = PoraAdminClient(base_url="https://pora.example/", token="t0k", http=http)
        c.add_expense("2026-12-22", "variable", 3, 2500.0, "F1")
        self.assertEqual(seen["method"], "POST")
        self.assertEqual(seen["url"], "https://pora.example/api/v2/admin/days/2026-12-22/expenses")
        self.assertEqual(seen["headers"]["Authorization"], "Bearer t0k")
        self.assertEqual(seen["json"]["amount"], 2500.0)

    def test_error_messages(self):
        def mk(status, data):
            return PoraAdminClient(base_url="https://p", token="t", http=lambda *a, **k: _Resp(status, data))

        with self.assertRaisesRegex(PoraAdminError, "Domingo"):
            mk(400, {"ok": False, "error": "invalid_payload", "detail": "Domingo: no se trabaja."}).get_day("x")
        with self.assertRaisesRegex(PoraAdminError, "token"):
            mk(401, {"ok": False, "error": "unauthorized"}).get_day("x")
        with self.assertRaisesRegex(PoraAdminError, "falta actualizarlo"):
            mk(404, None).get_day("x")

        def slow(*a, **k):
            raise requests.Timeout()

        with self.assertRaisesRegex(PoraAdminError, "tardó"):
            PoraAdminClient(base_url="https://p", token="t", http=slow).get_day("x")


if __name__ == "__main__":
    unittest.main()
