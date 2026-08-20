import unittest
from datetime import date

from services.attendance_core_service import AttendanceCoreService


class Dummy:
    pass


def make_service():
    return AttendanceCoreService(
        db=Dummy(),
        Attendance=Dummy,
        AttendanceConsumption=Dummy,
        RotationConfig=Dummy,
        Vacation=Dummy,
        CalendarDay=Dummy,
        employees=[],
        group_a={},
        group_b={},
        jornada_min=550,
        saturday_min=305,
        rp_limit_min_per_month=0,
        sick_limit_min_per_month=0,
        max_consumos=5,
        novelty_items=[],
        User=None,
        WeeklySchedule=None,
    )


class LaborableHolidayRulesTest(unittest.TestCase):
    def test_laborable_holiday_defaults_to_one_half_shift(self):
        svc = make_service()
        svc.get_holiday_type = lambda d: "LABORABLE"

        svc.group_for_employee_on_day = lambda emp, d: "A"
        morning = svc.expected_times_for_employee("Pato", date(2026, 8, 17))
        self.assertEqual("CORRIDO", morning["layout"])
        self.assertEqual("07:55", morning["morning_in"])
        self.assertEqual("13:00", morning["morning_out"])
        self.assertEqual("", morning["afternoon_in"])
        self.assertEqual("MORNING", morning["holiday_shift"])

        svc.group_for_employee_on_day = lambda emp, d: "B"
        afternoon = svc.expected_times_for_employee("Sofía", date(2026, 8, 17))
        self.assertEqual("CORRIDO", afternoon["layout"])
        self.assertEqual("", afternoon["morning_in"])
        self.assertEqual("15:55", afternoon["afternoon_in"])
        self.assertEqual("21:00", afternoon["afternoon_out"])
        self.assertEqual("AFTERNOON", afternoon["holiday_shift"])

    def test_laborable_holiday_pays_double_and_skips_weekday_compensation(self):
        svc = make_service()
        svc.get_holiday_type = lambda d: "LABORABLE"
        svc.group_for_employee_on_day = lambda emp, d: "A"
        svc.expected_times_for_employee = lambda emp, d, a=None: {
            "layout": "CORRIDO",
            "morning_in": "07:55",
            "morning_out": "13:00",
            "afternoon_in": "",
            "afternoon_out": "",
        }
        svc.planned_minutes_for_employee_day = lambda *args, **kwargs: 305
        svc.is_vacation = lambda emp, d: False
        svc.monthly_used_minutes = lambda *args, **kwargs: 0

        a = Dummy()
        a.employee = "Pato"
        a.day = date(2026, 8, 17)
        a.group_code = "A"
        a.novelty = None
        a.novelty_minutes = 0
        a.notes = None
        a.morning_in = "07:55"
        a.morning_out = "13:00"
        a.afternoon_in = None
        a.afternoon_out = None

        result = svc.compute_work_minutes_and_flags(a)

        self.assertEqual(305, result["total_worked_min"])
        self.assertEqual(610, result["payable_min"])
        self.assertEqual(0, result["compensation_min"])
        self.assertIn("Feriado laborable: paga x2", result["warnings"])
        self.assertFalse(
            any(
                text in warning
                for warning in result["warnings"]
                for text in ("Horas extra", "Faltan horas", "Menos horas")
            )
        )

    def test_route_exposes_holiday_shift_assignment_ui(self):
        from pathlib import Path

        source = Path("routes/attendance_routes.py").read_text(encoding="utf-8")
        self.assertIn("save_holiday_shifts", source)
        self.assertIn("Turnos del feriado laborable", source)
        self.assertIn("Aplicar turnos", source)
        self.assertIn("paga x2", source)
        self.assertIn("not in ('save_times', 'set_holiday', 'save_holiday_shifts')", source)


if __name__ == "__main__":
    unittest.main()
