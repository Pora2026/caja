import unittest
from datetime import date
from types import SimpleNamespace

from services.attendance_core_service import AttendanceCoreService


class Dummy:
    pass


class AttendanceCoreServiceTests(unittest.TestCase):
    def setUp(self):
        self.service = AttendanceCoreService(
            db=Dummy(),
            Attendance=Dummy,
            AttendanceConsumption=Dummy,
            RotationConfig=Dummy,
            Vacation=Dummy,
            CalendarDay=Dummy,
            employees=["Paula"],
            group_a={
                "morning_in": "07:55",
                "morning_out": "12:30",
                "afternoon_in": "15:55",
                "afternoon_out": "20:30",
            },
            group_b={
                "morning_in": "07:55",
                "morning_out": "13:00",
                "afternoon_in": "16:55",
                "afternoon_out": "21:00",
            },
            jornada_min=550,
            saturday_min=305,
            rp_limit_min_per_month=120,
            sick_limit_min_per_month=1100,
            max_consumos=5,
            novelty_items=[],
        )

        self.holiday_type = ""
        self.monthly_used = 0

        self.service.is_vacation = lambda emp, d: False
        self.service.get_holiday_type = lambda d: self.holiday_type
        self.service.monthly_used_minutes = (
            lambda emp, d, novelty: self.monthly_used
        )

    def row(
        self,
        *,
        day=date(2026, 8, 14),
        group="A",
        mi="07:55",
        mo="12:30",
        ai="15:55",
        ao="20:30",
        novelty=None,
        novelty_minutes=0,
        notes=None,
    ):
        return SimpleNamespace(
            employee="Paula",
            day=day,
            group_code=group,
            morning_in=mi,
            morning_out=mo,
            afternoon_in=ai,
            afternoon_out=ao,
            novelty=novelty,
            novelty_minutes=novelty_minutes,
            notes=notes,
        )

    def test_time_helpers_preserve_historical_behavior(self):
        self.assertTrue(self.service.valid_time_str("07:55"))
        self.assertFalse(self.service.valid_time_str("24:00"))
        self.assertEqual(self.service.time_to_min("07:55"), 475)
        self.assertIsNone(self.service.time_to_min(""))
        self.assertEqual(
            self.service.diff_minutes("07:55", "12:30"),
            275,
        )
        self.assertEqual(self.service.fmt_minutes(550), "09:10")
        self.assertEqual(self.service.fmt_minutes(-30), "-00:30")

    def test_consumption_parser_preserves_historical_behavior(self):
        cons, notes = self.service.extract_consumptions_and_clean_notes(
            "adelanto $40.000 / lata $1.200",
            max_items=5,
        )

        self.assertEqual(
            cons,
            [("adelanto", 40000), ("lata", 1200)],
        )
        self.assertEqual(notes, "adelanto / lata")

    def test_saturday_group_schedules_are_preserved(self):
        saturday = date(2026, 8, 15)

        self.assertEqual(
            self.service.expected_times_for_group("A", saturday),
            {
                "morning_in": "07:55",
                "morning_out": "13:00",
                "afternoon_in": "",
                "afternoon_out": "",
            },
        )
        self.assertEqual(
            self.service.expected_times_for_group("B", saturday),
            {
                "morning_in": "",
                "morning_out": "",
                "afternoon_in": "15:55",
                "afternoon_out": "21:00",
            },
        )
        self.assertEqual(
            self.service.jornada_min_for_day(saturday),
            305,
        )

    def test_less_hours_keeps_both_historical_warning_messages(self):
        result = self.service.compute_work_minutes_and_flags(
            self.row(mi="08:25")
        )

        self.assertEqual(result["total_worked_min"], 520)
        self.assertEqual(result["payable_min"], 520)
        self.assertEqual(
            result["warnings"],
            [
                "! Faltan horas: carga novedad",
                "! Menos horas: carga una Novedad",
            ],
        )

    def test_extra_hours_keeps_both_historical_warning_messages(self):
        result = self.service.compute_work_minutes_and_flags(
            self.row(mo="13:00")
        )

        self.assertEqual(result["total_worked_min"], 580)
        self.assertEqual(
            result["warnings"],
            [
                "! Horas extra: justifica en notas",
                "! Horas extra: carga Nota",
            ],
        )

    def test_weekday_tardiness_keeps_current_duplicate_warning(self):
        result = self.service.compute_work_minutes_and_flags(
            self.row(
                mi="08:25",
                novelty="Tardanza",
            )
        )

        self.assertEqual(result["tardy_min"], 30)
        self.assertEqual(
            result["warnings"],
            [
                "Tardanza: 30 min",
                "Tardanza: 30 min",
            ],
        )

    def test_saturday_group_b_tardiness_uses_afternoon_start(self):
        result = self.service.compute_work_minutes_and_flags(
            self.row(
                day=date(2026, 8, 15),
                group="B",
                mi=None,
                mo=None,
                ai="16:10",
                ao="21:00",
                novelty="Tardanza",
            )
        )

        self.assertEqual(result["tardy_min"], 15)
        self.assertEqual(result["payable_min"], 290)
        self.assertEqual(
            result["warnings"],
            ["Tardanza: 15 min"],
        )

    def test_rp_limit_preserves_current_payable_and_warnings(self):
        self.monthly_used = 180

        result = self.service.compute_work_minutes_and_flags(
            self.row(
                novelty="Razones particulares",
                novelty_minutes=60,
            )
        )

        self.assertEqual(result["rp_unpaid_min"], 60)
        self.assertEqual(result["payable_min"], 490)
        self.assertEqual(
            result["warnings"],
            [
                "! Excede RP: 60 min NO pagos",
                "! Excede RP: 60 min NO pagos",
            ],
        )

    def test_holiday_rules_are_preserved(self):
        self.holiday_type = "LABORABLE"
        laborable = self.service.compute_work_minutes_and_flags(
            self.row()
        )
        self.assertEqual(laborable["payable_min"], 1100)
        self.assertIn(
            "Feriado laborable: paga x2",
            laborable["warnings"],
        )

        self.holiday_type = "NO_LABORABLE"
        non_working = self.service.compute_work_minutes_and_flags(
            self.row(mi="08:25")
        )
        self.assertEqual(non_working["payable_min"], 550)
        self.assertIn(
            "Feriado no laborable: paga normal",
            non_working["warnings"],
        )

    def test_special_novelties_are_preserved(self):
        vacation = self.service.compute_work_minutes_and_flags(
            self.row(novelty="Vacaciones")
        )
        absent = self.service.compute_work_minutes_and_flags(
            self.row(novelty="Inasistencia")
        )
        delivery = self.service.compute_work_minutes_and_flags(
            self.row(novelty="Delivery")
        )

        self.assertEqual(vacation["payable_min"], 550)
        self.assertEqual(vacation["warnings"], ["Vacaciones"])
        self.assertEqual(absent["payable_min"], 0)
        self.assertEqual(absent["warnings"], ["Inasistencia"])
        self.assertEqual(delivery["payable_min"], 0)
        self.assertEqual(
            delivery["warnings"],
            ["Delivery (pago aparte)"],
        )


if __name__ == "__main__":
    unittest.main()
