import json
import unittest

from services.delivery_service import (
    DELIVERY_SHIFT_PRESETS,
    build_delivery_payload,
    delivery_hours_decimal,
    sanitize_delivery_payload,
    valid_time_str,
)


class DeliveryServiceTests(unittest.TestCase):
    def test_valid_time_string(self):
        self.assertTrue(valid_time_str("08:55"))
        self.assertTrue(valid_time_str(""))
        self.assertFalse(valid_time_str("24:00"))
        self.assertFalse(valid_time_str("8:55"))

    def test_delivery_hours_decimal(self):
        self.assertEqual(delivery_hours_decimal("08:55", "12:50"), 3.92)
        self.assertEqual(delivery_hours_decimal("12:50", "08:55"), 0.0)
        self.assertEqual(delivery_hours_decimal("", "12:50"), 0.0)

    def test_build_payload_uses_defaults(self):
        payload = build_delivery_payload(None, None, None, None)

        self.assertEqual(payload["rates"], [1500, 2000, 2500, 3000, 2500])
        self.assertEqual(payload["hour_shift"], "MORNING")
        self.assertEqual(payload["hour_in"], DELIVERY_SHIFT_PRESETS["MORNING"]["hour_in"])
        self.assertEqual(payload["hour_out"], DELIVERY_SHIFT_PRESETS["MORNING"]["hour_out"])
        self.assertEqual(payload["qtys"][4], 3.92)

    def test_build_payload_preserves_saved_values_and_recalculates_hours(self):
        saved = json.dumps({
            "rates": [1000, 2000, 3000, 4000, 5000],
            "qtys": [1, 2, 3, 4, 99],
            "consume_amount": "1250.9",
            "consume_note": 123,
            "hour_shift": "AFTERNOON",
            "hour_in": "16:55",
            "hour_out": "20:50",
        })

        payload = build_delivery_payload(saved, None, None, None)

        self.assertEqual(payload["rates"], [1000, 2000, 3000, 4000, 5000])
        self.assertEqual(payload["qtys"][:4], [1, 2, 3, 4])
        self.assertEqual(payload["qtys"][4], 3.92)
        self.assertEqual(payload["consume_amount"], 1250)
        self.assertEqual(payload["consume_note"], "123")
        self.assertEqual(payload["hour_shift"], "AFTERNOON")

    def test_build_payload_recovers_from_invalid_json_and_lists(self):
        payload = build_delivery_payload("{invalid", "UNKNOWN", None, None)
        self.assertEqual(payload["hour_shift"], "MORNING")
        self.assertEqual(len(payload["rates"]), 5)
        self.assertEqual(len(payload["qtys"]), 5)

        malformed_lists = json.dumps({"rates": [1], "qtys": "bad"})
        payload = build_delivery_payload(malformed_lists, None, None, None)
        self.assertEqual(payload["rates"], [1500, 2000, 2500, 3000, 2500])
        self.assertEqual(payload["qtys"][:4], [0, 0, 0, 0])

    def test_sanitize_payload_normalizes_values(self):
        clean = sanitize_delivery_payload({
            "rates": ["1500", "x", 2500.9, None, -50, 999],
            "qtys": ["2", "x", 3.8, None, 99, 500],
            "consume_amount": "1200.9",
            "consume_note": "a" * 250,
            "hour_shift": "afternoon",
            "hour_in": "16:55",
            "hour_out": "20:50",
        })

        self.assertEqual(clean["rates"], [1500, 0, 2500, 0, -50])
        self.assertEqual(clean["qtys"], [2, 0, 3, 0, 3.92])
        self.assertEqual(clean["consume_amount"], 1200)
        self.assertEqual(len(clean["consume_note"]), 200)
        self.assertEqual(clean["hour_shift"], "AFTERNOON")

    def test_sanitize_payload_rejects_invalid_times(self):
        with self.assertRaisesRegex(ValueError, "Hora de entrada invalida"):
            sanitize_delivery_payload({"hour_in": "25:10", "hour_out": "20:50"})

        with self.assertRaisesRegex(ValueError, "Hora de salida invalida"):
            sanitize_delivery_payload({"hour_in": "16:55", "hour_out": "20:99"})


if __name__ == "__main__":
    unittest.main()
