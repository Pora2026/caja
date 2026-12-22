import unittest
from datetime import date, datetime
from types import SimpleNamespace

from services.attendance_quick_service import (
    apply_quick_choice,
    can_mark,
    choose_slot,
    current_choice,
    next_slot,
    plan_text,
    planned_slots,
    week_days,
    week_monday,
)

CORTADO = {
    "morning_in": "07:55", "morning_out": "12:30",
    "afternoon_in": "15:55", "afternoon_out": "20:30",
    "layout": "CORTADO",
}
CORRIDO_TARDE = {
    "morning_in": None, "morning_out": None,
    "afternoon_in": "15:55", "afternoon_out": "21:00",
    "layout": "CORRIDO",
}


def row(**kw):
    base = dict(morning_in=None, morning_out=None, afternoon_in=None,
                afternoon_out=None, novelty=None, novelty_minutes=0)
    base.update(kw)
    return SimpleNamespace(**base)


class AttendanceQuickServiceTests(unittest.TestCase):
    def test_week_is_monday_to_saturday(self):
        monday = week_monday(date(2026, 12, 23))
        self.assertEqual(monday, date(2026, 12, 21))
        days = week_days(monday)
        self.assertEqual(len(days), 6)
        self.assertEqual(days[-1], date(2026, 12, 26))

    def test_planned_slots_by_layout(self):
        self.assertEqual(len(planned_slots(CORTADO, "CORTADO")), 4)
        self.assertEqual(planned_slots(CORRIDO_TARDE, "CORRIDO"), ["afternoon_in", "afternoon_out"])
        self.assertEqual(planned_slots({}, "OFF"), [])
        self.assertEqual(plan_text({}, "OFF"), "Franco")
        self.assertEqual(plan_text(CORTADO, "CORTADO"), "07:55-12:30 / 15:55-20:30")

    def test_next_slot_follows_order(self):
        slots = planned_slots(CORTADO, "CORTADO")
        self.assertEqual(next_slot(slots, []), "morning_in")
        self.assertEqual(next_slot(slots, ["morning_in", "morning_out"]), "afternoon_in")
        self.assertIsNone(next_slot(slots, slots))

    def test_ok_fills_plan_and_keeps_phone_marks(self):
        r = row(morning_in="08:02")
        changed = apply_quick_choice(r, "OK", CORTADO, "CORTADO")
        self.assertTrue(changed)
        self.assertEqual(r.morning_in, "08:02")
        self.assertEqual(r.morning_out, "12:30")
        self.assertEqual(r.afternoon_out, "20:30")
        self.assertIsNone(r.novelty)

    def test_ok_clears_slots_outside_plan(self):
        r = row(morning_in="07:55", morning_out="12:30")
        apply_quick_choice(r, "OK", CORRIDO_TARDE, "CORRIDO")
        self.assertIsNone(r.morning_in)
        self.assertEqual(r.afternoon_in, "15:55")

    def test_absence_clears_times(self):
        r = row(morning_in="07:55", morning_out="12:30")
        apply_quick_choice(r, "Inasistencia", CORTADO, "CORTADO")
        self.assertEqual(r.novelty, "Inasistencia")
        self.assertIsNone(r.morning_in)

    def test_ok_after_absence_restores_plan(self):
        r = row(novelty="Inasistencia")
        apply_quick_choice(r, "OK", CORTADO, "CORTADO")
        self.assertIsNone(r.novelty)
        self.assertEqual(r.morning_in, "07:55")

    def test_unknown_choice_does_nothing(self):
        r = row(novelty="Razones particulares", novelty_minutes=60)
        self.assertFalse(apply_quick_choice(r, "KEEP", CORTADO, "CORTADO"))
        self.assertEqual(r.novelty_minutes, 60)

    def test_current_choice(self):
        self.assertEqual(current_choice(None, False), "OK")
        self.assertEqual(current_choice(row(novelty="Curso"), True), "Curso")
        self.assertEqual(current_choice(row(novelty="Enfermedad"), True), "KEEP")

    def test_late_first_mark_goes_to_afternoon(self):
        slots = planned_slots(CORTADO, "CORTADO")
        # Corte 12:30-15:55: la mitad es 14:12.
        self.assertEqual(choose_slot(slots, [], CORTADO, datetime(2026, 12, 22, 7, 50)), "morning_in")
        self.assertEqual(choose_slot(slots, [], CORTADO, datetime(2026, 12, 22, 15, 50)), "afternoon_in")
        self.assertEqual(
            choose_slot(slots, ["morning_in"], CORTADO, datetime(2026, 12, 22, 12, 35)),
            "morning_out",
        )
        self.assertEqual(
            choose_slot(slots, ["morning_in"], CORTADO, datetime(2026, 12, 22, 16, 0)),
            "afternoon_in",
        )

    def test_double_tap_is_blocked(self):
        now = datetime(2026, 12, 22, 8, 0)
        self.assertTrue(can_mark(None, now))
        self.assertFalse(can_mark(datetime(2026, 12, 22, 7, 59), now))
        self.assertTrue(can_mark(datetime(2026, 12, 22, 7, 50), now))


if __name__ == "__main__":
    unittest.main()
