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

    def test_segment_tardiness_is_calculated_per_shift(self):
        self.assertEqual(
            self.service.segment_tardy_minutes("08:05", "07:55"),
            5,  # planificado 07:55: la tardanza cuenta desde las 08:00
        )
        self.assertEqual(
            self.service.segment_tardy_minutes("08:00", "07:55"),
            0,
        )
        self.assertEqual(
            self.service.segment_tardy_minutes("08:01", "07:55"),
            1,
        )
        self.assertEqual(
            self.service.segment_tardy_minutes("15:55", "15:55"),
            0,
        )
        self.assertEqual(
            self.service.segment_tardy_minutes("15:45", "15:55"),
            0,
        )

    # ---- Reglas v2 (desde el 21/12/2026) ----
    V2_DAY = date(2026, 12, 22)

    def test_v2_arrival_inside_grace_is_paid_from_real_time(self):
        calc = self.service.compute_work_minutes_and_flags(self.row(day=self.V2_DAY, mi="07:58"))
        self.assertEqual(calc["tardy_min"], 0)
        self.assertEqual(calc["payable_min"], 547)  # 9:07: los 3 min no se pagan

    def test_v2_early_arrival_does_not_add_minutes(self):
        calc = self.service.compute_work_minutes_and_flags(self.row(day=self.V2_DAY, mi="07:40"))
        self.assertEqual(calc["payable_min"], 550)

    def test_v2_early_arrival_does_not_ask_to_justify(self):
        calc = self.service.compute_work_minutes_and_flags(self.row(day=self.V2_DAY, mi="07:54"))
        self.assertFalse([w for w in calc["warnings"] if w.startswith("! Horas extra")])

    def test_v2_tardiness_counts_from_eight(self):
        calc = self.service.compute_work_minutes_and_flags(self.row(day=self.V2_DAY, mi="08:03"))
        self.assertEqual(calc["tardy_min"], 3)
        self.assertEqual(calc["payable_min"], 542)

    def test_v2_up_to_ten_minutes_short_needs_no_justification(self):
        for mi, minutes in (("07:58", 547), ("08:03", 542), ("08:05", 540)):
            calc = self.service.compute_work_minutes_and_flags(self.row(day=self.V2_DAY, mi=mi))
            self.assertEqual(calc["payable_min"], minutes)
            self.assertEqual(calc["warnings"], [], mi)

    def test_v2_more_than_ten_minutes_short_still_asks_for_a_novelty(self):
        calc = self.service.compute_work_minutes_and_flags(self.row(day=self.V2_DAY, mi="08:06"))
        self.assertIn("! Faltan horas: carga novedad", calc["warnings"])

    def test_v2_unjustified_extra_is_not_paid(self):
        calc = self.service.compute_work_minutes_and_flags(self.row(day=self.V2_DAY, ao="20:45"))
        self.assertEqual(calc["payable_min"], 550)
        justified = self.service.compute_work_minutes_and_flags(
            self.row(day=self.V2_DAY, ao="20:45", notes="Esperó al delivery")
        )
        self.assertEqual(justified["payable_min"], 565)

    def test_v2_exam_pays_full_planned_day(self):
        calc = self.service.compute_work_minutes_and_flags(
            self.row(day=self.V2_DAY, mi=None, mo=None, ai=None, ao=None, novelty="Examen")
        )
        self.assertEqual(calc["payable_min"], 550)

    def test_v2_corrido_has_no_compensation(self):
        exp = {"layout": "CORRIDO", "morning_in": "07:55", "morning_out": "17:00"}
        self.assertEqual(self.service.corrido_compensation_minutes(date(2026, 12, 18), exp), 5)
        self.assertEqual(self.service.corrido_compensation_minutes(self.V2_DAY, exp), 0)

    def test_history_keeps_old_rules(self):
        old_day = date(2026, 12, 15)
        calc = self.service.compute_work_minutes_and_flags(self.row(day=old_day, mi="08:03"))
        self.assertEqual(calc["tardy_min"], 8)

    def test_turn_layout_distinguishes_split_and_single_shift(self):
        self.assertEqual(
            self.service.turn_layout(
                {
                    "morning_in": "07:55",
                    "morning_out": "12:30",
                    "afternoon_in": "15:55",
                    "afternoon_out": "20:30",
                }
            ),
            "CORTADO",
        )
        self.assertEqual(
            self.service.turn_layout(
                {
                    "morning_in": "07:55",
                    "morning_out": "13:00",
                    "afternoon_in": "",
                    "afternoon_out": "",
                }
            ),
            "CORRIDO",
        )

    def test_emp_key_supports_accents_and_spaces(self):
        self.assertEqual(self.service.emp_key("Sofía Gómez"), "sofia_gomez")

    def test_name_normalization_collapses_spaces(self):
        self.assertEqual(
            self.service.normalize_collaborator_name("  María   José  "),
            "María José",
        )

    def test_early_exit_minutes(self):
        self.assertEqual(
            self.service.segment_early_exit_minutes("12:30", "13:00"),
            30,
        )
        self.assertEqual(
            self.service.segment_early_exit_minutes("13:00", "13:00"),
            0,
        )
        self.assertEqual(
            self.service.segment_early_exit_minutes("13:10", "13:00"),
            0,
        )

    def test_validate_corrido_disables_second_segment(self):
        data = self.service.validate_schedule_times(
            "CORRIDO",
            "07:55",
            "17:05",
            "16:00",
            "20:00",
        )
        self.assertEqual(data["layout"], "CORRIDO")
        self.assertEqual(data["afternoon_in"], "")
        self.assertEqual(data["afternoon_out"], "")

    def test_validate_cortado_requires_both_segments(self):
        data = self.service.validate_schedule_times(
            "CORTADO",
            "07:55",
            "13:00",
            "16:55",
            "21:00",
        )
        self.assertEqual(
            self.service.planned_minutes_from_expected(data),
            550,
        )

    def test_saturday_shift_has_fixed_default_times(self):
        morning = self.service.saturday_expected_for_shift("MORNING")
        afternoon = self.service.saturday_expected_for_shift("AFTERNOON")

        self.assertEqual(morning["morning_in"], "07:55")
        self.assertEqual(morning["morning_out"], "13:00")
        self.assertEqual(morning["afternoon_in"], "")
        self.assertEqual(
            self.service.planned_minutes_from_expected(morning),
            305,
        )

        self.assertEqual(afternoon["morning_in"], "")
        self.assertEqual(afternoon["afternoon_in"], "15:55")
        self.assertEqual(afternoon["afternoon_out"], "21:00")
        self.assertEqual(
            self.service.planned_minutes_from_expected(afternoon),
            305,
        )

    def test_planned_hours_are_calculated_from_visible_corrido_times(self):
        self.assertEqual(
            self.service.planned_minutes_from_expected(
                {
                    "layout": "CORRIDO",
                    "morning_in": "07:55",
                    "morning_out": "13:00",
                    "afternoon_in": "",
                    "afternoon_out": "",
                }
            ),
            305,
        )
        self.assertEqual(
            self.service.planned_minutes_from_expected(
                {
                    "layout": "CORRIDO",
                    "morning_in": "07:55",
                    "morning_out": "17:00",
                    "afternoon_in": "",
                    "afternoon_out": "",
                }
            ),
            545,
        )
        self.assertEqual(
            self.service.planned_minutes_from_expected(
                {
                    "layout": "CORRIDO",
                    "morning_in": "07:55",
                    "morning_out": "17:05",
                    "afternoon_in": "",
                    "afternoon_out": "",
                }
            ),
            550,
        )

    def test_corrido_ignores_stale_second_segment_in_worked_hours(self):
        self.service.expected_times_for_employee = lambda emp, d, a=None: {
            "layout": "CORRIDO",
            "morning_in": "07:55",
            "morning_out": "17:05",
            "afternoon_in": "",
            "afternoon_out": "",
        }

        result = self.service.compute_work_minutes_and_flags(
            self.row(
                mi="07:55",
                mo="17:05",
                ai="16:55",
                ao="21:00",
            )
        )

        self.assertEqual(result["total_worked_min"], 550)
        self.assertEqual(result["payable_min"], 550)
        self.assertEqual(result["warnings"], [])

    def test_only_905_weekday_corrido_gets_five_minute_compensation(self):
        day = date(2026, 8, 18)

        schedule_905 = {
            "layout": "CORRIDO",
            "morning_in": "07:55",
            "morning_out": "17:00",
            "afternoon_in": "",
            "afternoon_out": "",
        }
        schedule_910 = {
            "layout": "CORRIDO",
            "morning_in": "07:55",
            "morning_out": "17:05",
            "afternoon_in": "",
            "afternoon_out": "",
        }

        self.assertEqual(
            self.service.corrido_compensation_minutes(day, schedule_905),
            5,
        )
        self.assertEqual(
            self.service.corrido_compensation_minutes(day, schedule_910),
            0,
        )

    def test_corrido_905_real_becomes_910_payable(self):
        self.service.expected_times_for_employee = lambda emp, d, a=None: {
            "layout": "CORRIDO",
            "morning_in": "07:55",
            "morning_out": "17:00",
            "afternoon_in": "",
            "afternoon_out": "",
        }

        result = self.service.compute_work_minutes_and_flags(
            self.row(mi="07:55", mo="17:00", ai=None, ao=None)
        )

        self.assertEqual(result["total_worked_min"], 545)
        self.assertEqual(result["compensation_min"], 5)
        self.assertEqual(result["payable_min"], 550)
        self.assertEqual(result["warnings"], [])

    def test_custom_short_split_schedule_is_normal_without_910_target(self):
        self.service.expected_times_for_employee = lambda emp, d, a=None: {
            "layout": "CORTADO",
            "morning_in": "07:55",
            "morning_out": "12:30",
            "afternoon_in": "16:55",
            "afternoon_out": "20:30",
        }

        result = self.service.compute_work_minutes_and_flags(
            self.row(
                mi="07:55",
                mo="12:30",
                ai="16:55",
                ao="20:30",
            )
        )

        self.assertEqual(result["total_worked_min"], 490)
        self.assertEqual(result["payable_min"], 490)
        self.assertEqual(result["warnings"], [])

    def test_saturday_off_has_zero_planned_hours(self):
        off = self.service.saturday_expected_for_shift("OFF")
        self.assertEqual(off["layout"], "OFF")
        self.assertEqual(
            self.service.planned_minutes_from_expected(off),
            0,
        )
        self.assertEqual(
            self.service.saturday_shift_from_expected(off),
            "OFF",
        )

    def test_laborable_holiday_doubles_half_shift_even_with_sickness_novelty(self):
        self.holiday_type = "LABORABLE"
        self.monthly_used = 5000

        self.service.expected_times_for_employee = lambda emp, d, a=None: {
            "layout": "CORRIDO",
            "morning_in": "07:55",
            "morning_out": "13:00",
            "afternoon_in": "",
            "afternoon_out": "",
        }

        result = self.service.compute_work_minutes_and_flags(
            self.row(
                mi="07:55",
                mo="13:00",
                ai=None,
                ao=None,
                novelty="Enfermedad",
                novelty_minutes=180,
            )
        )

        self.assertEqual(result["total_worked_min"], 305)
        self.assertEqual(result["compensation_min"], 0)
        self.assertEqual(result["payable_min"], 610)
        self.assertEqual(result["sick_unpaid_min"], 0)
        self.assertIn(
            "Feriado laborable: paga x2",
            result["warnings"],
        )

    def test_empty_auto_row_has_no_stored_payload(self):
        row = SimpleNamespace(
            id=None,
            mode="AUTO",
            morning_in=None,
            morning_out=None,
            afternoon_in=None,
            afternoon_out=None,
            novelty=None,
            novelty_minutes=0,
            notes=None,
        )
        self.assertFalse(
            self.service.attendance_has_stored_payload(row)
        )

    def test_row_with_real_time_has_stored_payload(self):
        row = SimpleNamespace(
            id=None,
            mode="AUTO",
            morning_in="07:55",
            morning_out="17:00",
            afternoon_in=None,
            afternoon_out=None,
            novelty=None,
            novelty_minutes=0,
            notes=None,
        )
        self.assertTrue(
            self.service.attendance_has_stored_payload(row)
        )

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
        self.assertEqual(result["payable_min"], 550)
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
            self.row(
                mi="07:55",
                mo="13:00",
                ai=None,
                ao=None,
            )
        )
        self.assertEqual(laborable["total_worked_min"], 305)
        self.assertEqual(laborable["compensation_min"], 0)
        self.assertEqual(laborable["payable_min"], 610)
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
