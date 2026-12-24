from __future__ import annotations

from services.roles import admin_only, manager_required

import unicodedata

def register_attendance_io_routes(
    app,
    *,
    db,
    login_required,
    render_template_string,
    send_file,
    request,
    json_module,
    BytesIO,
    Workbook,
    load_workbook,
    datetime_cls,
    date_cls,
    parse_range_params,
    attendance_service,
    backup_caja_local_y_drive,
    safe_int,
    EMPLOYEES,
    MAX_CONSUMOS,
    NOVELTY_ITEMS,
    Attendance,
    AttendanceConsumption,
    RotationConfig,
    WeeklySchedule,
    Vacation,
    CalendarDay,
    User,
    BASE_CSS,
):
    IMPORT_ATT_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><title>Import Asistencia</title>{{ base_css|safe }}</head>
<body style="max-width:950px;">
  <a href="{{ url_for('asistencia') }}"><- Volver</a>
  <h2>Importar datos (Excel) - Asistencia</h2>

  <div class="box" style="margin-bottom:12px;">
    <b>Formato:</b> hoja <code>attendance</code> (y opcional <code>consumptions</code>).<br>
    Columnas minimas: <code>day</code>, <code>employee</code>, <code>group</code>, <code>morning_in</code>, <code>morning_out</code>,
    <code>afternoon_in</code>, <code>afternoon_out</code>, <code>novelty</code>, <code>novelty_minutes</code>, <code>notes</code>.
  </div>

  {% if msg %}<div class="box" style="border-color:#7ad2a4;background:#dff5e6;"><b>{{msg}}</b></div>{% endif %}
  {% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{err}}</div>{% endif %}

  <form method="post" enctype="multipart/form-data" style="margin-top:12px;">
    <div class="box">
      <label><b>Archivo Excel</b></label><br>
      <input type="file" name="file" accept=".xlsx" required>
      <br><br>
      <label><b>Modo</b></label><br>
      <select name="mode">
        <option value="skip" selected>Si existe el dia/empleado, NO tocar (skip)</option>
        <option value="replace">Si existe el dia/empleado, REEMPLAZAR (replace)</option>
      </select>
    </div>
    <br>
    <button class="btn">Importar</button>
  </form>
</body>
</html>
"""

    IMPORT_ATT_JSON_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><title>Import Asistencia (JSON)</title>{{ base_css|safe }}</head>
<body style="max-width:950px;">
  <a href="{{ url_for('asistencia') }}"><- Volver</a>
  <h2>Importar Backup JSON - Asistencia</h2>

  <div class="box" style="margin-bottom:12px;">
    <b>Formato:</b> archivo JSON exportado por "Exportar JSON".<br>
    <b>Modo skip:</b> si existe (dia+empleado), no lo toca.<br>
    <b>Modo replace:</b> reemplaza (dia+empleado) y recrea consumos.<br>
    <span class="muted">
      Compatible con backups V1 y V2.
      V1 restaura historico / consumos / vacaciones / feriados.
      V2 agrega colaboradores y horarios semanales.
    </span>
  </div>

  {% if msg %}<div class="box" style="border-color:#7ad2a4;background:#dff5e6;"><b>{{msg}}</b></div>{% endif %}
  {% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{err}}</div>{% endif %}

  <form method="post" enctype="multipart/form-data" style="margin-top:12px;">
    <div class="box">
      <label><b>Archivo JSON</b></label><br>
      <input type="file" name="file" accept=".json" required>
      <br><br>
      <label><b>Modo</b></label><br>
      <select name="mode">
        <option value="skip" selected>Si existe el dia/empleado, NO tocar (skip)</option>
        <option value="replace">Si existe el dia/empleado, REEMPLAZAR (replace)</option>
      </select>
    </div>
    <br>
    <button class="btn">Importar JSON</button>
  </form>
</body>
</html>
"""

    def _rotation_config_get():
        return attendance_service.rotation_config_get()

    def _employee_match_key(value):
        """
        Clave sólo para conciliación de nombres importados:
        ignora espacios repetidos, mayúsculas/minúsculas y acentos.
        No modifica el nombre almacenado salvo que exista un colaborador
        actual/inactivo con coincidencia inequívoca.
        """
        text = " ".join((value or "").strip().split()).casefold()
        decomposed = unicodedata.normalize("NFKD", text)
        return "".join(
            ch for ch in decomposed
            if not unicodedata.combining(ch)
        )

    def _canonical_employee_name(value):
        incoming = " ".join((value or "").strip().split())
        if not incoming:
            return ""

        users = User.query.filter_by(role="user").all()

        # Prioridad 1: coincidencia exacta.
        for user in users:
            username = (user.username or "").strip()
            if username == incoming:
                return username

        # Prioridad 2: coincidencia normalizada inequívoca.
        key = _employee_match_key(incoming)
        matches = [
            (user.username or "").strip()
            for user in users
            if _employee_match_key(user.username or "") == key
        ]
        matches = [name for name in matches if name]

        if len(matches) == 1:
            return matches[0]

        # Si no hay match o es ambiguo, conservar nombre histórico.
        return incoming

    def _incoming_attendance_has_payload(item):
        if not isinstance(item, dict):
            return False

        if any(
            (item.get(field) or "").strip()
            for field in (
                "morning_in",
                "morning_out",
                "afternoon_in",
                "afternoon_out",
                "novelty",
                "notes",
            )
        ):
            return True

        if int(item.get("novelty_minutes") or 0) != 0:
            return True

        if item.get("consumptions"):
            return True

        return False

    def _stored_attendance_has_payload(row):
        return attendance_service.attendance_has_stored_payload(row)

    @app.route("/asistencia/export/excel")
    @login_required
    @manager_required
    def att_export_excel():
        emp = request.args.get("emp") or "ALL"
        novf = request.args.get("novf") or "ALL"
        start_date, end_date = parse_range_params(request.args.get("start"), request.args.get("end"))
        data = attendance_service.attendance_summary_rows(start_date, end_date, emp, novf)

        wb = Workbook()
        ws = wb.active
        ws.title = "Asistencia"
        ws.append(["Fecha","Empleado","Grupo","Manana","Tarde","Horas pagas","Novedad","Notas","Consumos total","Consumos items"])

        for r in data:
            ws.append([
                r["day"], r["employee"], r["group"], r["morning"], r["afternoon"],
                r["payable"], r["novelty"], r["notes"],
                r["cons_total"], r["cons_items"]
            ])

        bio = BytesIO()
        wb.save(bio)
        bio.seek(0)
        filename = f"asistencia_{start_date.isoformat()}_{end_date.isoformat()}.xlsx"
        return send_file(
            bio,
            as_attachment=True,
            download_name=filename,
            mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        )

    @app.route("/asistencia/export/json")
    @login_required
    @manager_required
    def att_export_json():
        emp = request.args.get("emp") or "ALL"
        novf = request.args.get("novf") or "ALL"
        start_date, end_date = parse_range_params(
            request.args.get("start"),
            request.args.get("end"),
        )

        data = attendance_service.attendance_summary_rows(
            start_date,
            end_date,
            emp,
            novf,
        )

        q = Attendance.query.filter(
            Attendance.day >= start_date,
            Attendance.day <= end_date,
        )
        if emp != "ALL":
            q = q.filter(Attendance.employee == emp)

        attendances = []
        for a in q.order_by(
            Attendance.day.asc(),
            Attendance.employee.asc(),
        ).all():
            cons = (
                AttendanceConsumption.query
                .filter_by(attendance_id=a.id)
                .order_by(AttendanceConsumption.idx.asc())
                .all()
            )

            # Una fila AUTO completamente vacía es sólo un placeholder
            # generado por navegación; no es información de asistencia.
            if (
                (a.mode or "AUTO").upper() == "AUTO"
                and not _stored_attendance_has_payload(a)
            ):
                continue

            attendances.append({
                "day": a.day.isoformat(),
                "employee": a.employee,
                "group_code": a.group_code,
                "mode": a.mode,
                "morning_in": a.morning_in,
                "morning_out": a.morning_out,
                "afternoon_in": a.afternoon_in,
                "afternoon_out": a.afternoon_out,
                "novelty": a.novelty,
                "novelty_minutes": int(a.novelty_minutes or 0),
                "notes": a.notes,
                "consumptions": [
                    {
                        "idx": int(c.idx),
                        "item": c.item,
                        "amount": int(c.amount or 0),
                    }
                    for c in cons
                ],
            })

        collaborators = []
        for u in (
            User.query
            .filter_by(role="user")
            .order_by(User.id.asc())
            .all()
        ):
            collaborators.append({
                "username": u.username,
                "is_active": int(u.is_active or 0),
            })

        user_by_id = {
            u.id: u
            for u in User.query.filter_by(role="user").all()
        }

        weekly_schedules = []
        for ws in (
            WeeklySchedule.query
            .order_by(
                WeeklySchedule.day.asc(),
                WeeklySchedule.employee_id.asc(),
            )
            .all()
        ):
            u = user_by_id.get(ws.employee_id)
            if not u:
                continue
            weekly_schedules.append({
                "employee": u.username,
                "day": ws.day.isoformat(),
                "layout": ws.layout,
                "morning_in": ws.morning_in,
                "morning_out": ws.morning_out,
                "afternoon_in": ws.afternoon_in,
                "afternoon_out": ws.afternoon_out,
            })

        rc = _rotation_config_get()

        payload = {
            "type": "asistencia_backup",
            "version": 2,
            "exported_at": datetime_cls.utcnow().isoformat(),
            "range": {
                "start": start_date.isoformat(),
                "end": end_date.isoformat(),
            },
            "filters": {
                "emp": emp,
                "novf": novf,
            },
            "attendances": attendances,
            "summary": data,

            # Nuevo contrato V2.
            "collaborators": collaborators,
            "weekly_schedules": weekly_schedules,

            # Legacy: se conserva para poder restaurar semanas históricas
            # que todavía dependan de la antigua rotación A/B.
            "rotation_config": (
                {
                    "week0_map": rc.week0_map,
                    "created_by": rc.created_by,
                    "created_at": rc.created_at.isoformat(),
                }
                if rc
                else None
            ),
            "vacations": [
                {
                    "employee": v.employee,
                    "start_day": v.start_day.isoformat(),
                    "end_day": v.end_day.isoformat(),
                }
                for v in Vacation.query.order_by(
                    Vacation.employee.asc(),
                    Vacation.start_day.asc(),
                ).all()
            ],
            "calendar_days": [
                {
                    "day": cd.day.isoformat(),
                    "holiday_type": cd.holiday_type or "",
                }
                for cd in CalendarDay.query.order_by(
                    CalendarDay.day.asc()
                ).all()
            ],
        }

        bio = BytesIO()
        bio.write(
            json_module.dumps(
                payload,
                ensure_ascii=False,
                indent=2,
            ).encode("utf-8")
        )
        bio.seek(0)

        filename = (
            f"asistencia_backup_"
            f"{start_date.isoformat()}_{end_date.isoformat()}.json"
        )
        return send_file(
            bio,
            as_attachment=True,
            download_name=filename,
            mimetype="application/json",
        )

    @app.route("/import/asistencia", methods=["GET", "POST"])
    @login_required
    @admin_only
    def import_asistencia():
        err = None
        msg = None
        if request.method == "POST":
            mode = (request.form.get("mode") or "skip").strip()
            f = request.files.get("file")
            if not f:
                err = "No se recibio archivo."
            else:
                try:
                    wb = load_workbook(f, data_only=True)
                    if "attendance" not in wb.sheetnames:
                        raise ValueError("No existe la hoja 'attendance'.")

                    ws = wb["attendance"]
                    rows = list(ws.iter_rows(values_only=True))
                    if len(rows) < 2:
                        raise ValueError("La hoja 'attendance' no tiene datos.")

                    h = [str(x).strip() if x is not None else "" for x in rows[0]]
                    need = ["day","employee","group","morning_in","morning_out","afternoon_in","afternoon_out","novelty","novelty_minutes","notes"]
                    for n in need:
                        if n not in h:
                            raise ValueError(f"Falta columna '{n}' en attendance.")
                    idx = {k:i for i,k in enumerate(h)}

                    imported = 0
                    replaced = 0

                    for r in rows[1:]:
                        if not r or all(v is None or str(v).strip() == "" for v in r):
                            continue

                        day_v = r[idx["day"]]
                        if isinstance(day_v, datetime_cls):
                            day_v = day_v.date()
                        elif isinstance(day_v, date_cls):
                            pass
                        else:
                            day_v = date_cls.fromisoformat(str(day_v).strip()[:10])

                        emp = str(r[idx["employee"]]).strip()
                        if emp not in EMPLOYEES:
                            continue

                        existing = Attendance.query.filter_by(day=day_v, employee=emp).first()
                        if existing:
                            if mode == "skip":
                                continue
                            AttendanceConsumption.query.filter_by(attendance_id=existing.id).delete()
                            db.session.delete(existing)
                            db.session.flush()
                            replaced += 1

                        grp = (str(r[idx["group"]]).strip().upper() or "A")
                        if grp not in ("A","B"):
                            grp = "A"

                        mi = (str(r[idx["morning_in"]]).strip() if r[idx["morning_in"]] else None)
                        mo = (str(r[idx["morning_out"]]).strip() if r[idx["morning_out"]] else None)
                        ai = (str(r[idx["afternoon_in"]]).strip() if r[idx["afternoon_in"]] else None)
                        ao = (str(r[idx["afternoon_out"]]).strip() if r[idx["afternoon_out"]] else None)

                        nov = (str(r[idx["novelty"]]).strip() if r[idx["novelty"]] else "") or ""
                        if nov not in NOVELTY_ITEMS:
                            nov = ""

                        novm = int(r[idx["novelty_minutes"]] or 0)

                        raw_notes_cell = r[idx["notes"]]
                        raw_notes = None if raw_notes_cell is None else str(raw_notes_cell).strip()

                        cons, notes_clean = attendance_service.extract_consumptions_and_clean_notes(
                            raw_notes, max_items=MAX_CONSUMOS
                        )

                        a = Attendance(
                            day=day_v,
                            employee=emp,
                            group_code=grp,
                            mode="MANUAL",
                            morning_in=mi,
                            morning_out=mo,
                            afternoon_in=ai,
                            afternoon_out=ao,
                            novelty=nov or None,
                            novelty_minutes=novm,
                            notes=notes_clean,
                        )
                        db.session.add(a)
                        db.session.flush()

                        for i, (item, amount) in enumerate(cons, start=1):
                            db.session.add(
                                AttendanceConsumption(
                                    attendance_id=a.id,
                                    idx=i,
                                    item=item,
                                    amount=amount,
                                )
                            )

                        imported += 1

                    db.session.commit()
                    backup_caja_local_y_drive()
                    msg = f"Import OK. Registros: {imported}. Reemplazados: {replaced}."
                except Exception as ex:
                    db.session.rollback()
                    err = str(ex)

        return render_template_string(IMPORT_ATT_HTML, base_css=BASE_CSS, err=err, msg=msg)

    @app.route("/import/asistencia/json", methods=["GET", "POST"])
    @login_required
    @admin_only
    def import_asistencia_json():
        err = None
        msg = None

        if request.method == "POST":
            mode = (request.form.get("mode") or "skip").strip()
            if mode not in ("skip", "replace"):
                mode = "skip"

            f = request.files.get("file")
            if not f:
                err = "No se recibio archivo."
            else:
                try:
                    payload = json_module.load(f)

                    if (
                        not isinstance(payload, dict)
                        or payload.get("type") != "asistencia_backup"
                    ):
                        raise ValueError(
                            "JSON invalido: no parece un backup de Asistencia."
                        )

                    version = int(payload.get("version") or 1)
                    if version not in (1, 2):
                        raise ValueError(
                            f"Version de backup no soportada: {version}."
                        )

                    imported = 0
                    replaced = 0
                    skipped = 0
                    invalid = 0
                    placeholders_skipped = 0
                    placeholders_removed = 0
                    range_placeholders_removed = 0
                    collaborators_created = 0
                    schedules_upserted = 0

                    # -------------------------------------------------
                    # V2: colaboradores.
                    # No se tocan admins ni credenciales/PIN.
                    # -------------------------------------------------
                    if version >= 2:
                        for item in payload.get("collaborators") or []:
                            username = (
                                item.get("username") or ""
                            ).strip()
                            if not username:
                                continue

                            existing_user = User.query.filter_by(
                                username=username
                            ).first()

                            if existing_user:
                                if existing_user.role == "user":
                                    existing_user.is_active = (
                                        1
                                        if int(item.get("is_active") or 0)
                                        else 0
                                    )
                                # Si coincide con un admin, no tocamos su rol.
                                continue

                            db.session.add(
                                User(
                                    username=username,
                                    role="user",
                                    is_active=(
                                        1
                                        if int(item.get("is_active") or 0)
                                        else 0
                                    ),
                                )
                            )
                            db.session.flush()
                            collaborators_created += 1

                    # -------------------------------------------------
                    # Attendance V1/V2.
                    #
                    # IMPORTANTE: ya NO se filtra por EMPLOYEES.
                    # Los colaboradores históricos deben poder restaurarse
                    # aunque hoy estén inactivos o ya no existan en la lista
                    # legacy de configuración.
                    # -------------------------------------------------
                    attendances = payload.get("attendances") or []

                    for a in attendances:
                        dd = (a.get("day") or "").strip()
                        raw_employee = (a.get("employee") or "").strip()

                        if not dd or not raw_employee:
                            invalid += 1
                            continue

                        try:
                            day_obj = date_cls.fromisoformat(dd)
                        except Exception:
                            invalid += 1
                            continue

                        # Placeholder AUTO vacío:
                        # - nunca se importa como asistencia real;
                        # - en replace limpia una importación previa del mismo
                        #   placeholder exacto, si también sigue vacío.
                        if (
                            (a.get("mode") or "AUTO").strip().upper() == "AUTO"
                            and not _incoming_attendance_has_payload(a)
                        ):
                            exact_existing = Attendance.query.filter_by(
                                day=day_obj,
                                employee=raw_employee,
                            ).first()

                            if (
                                mode == "replace"
                                and exact_existing is not None
                                and not _stored_attendance_has_payload(
                                    exact_existing
                                )
                            ):
                                db.session.delete(exact_existing)
                                placeholders_removed += 1
                            else:
                                placeholders_skipped += 1
                            continue

                        employee = _canonical_employee_name(raw_employee)

                        existing = Attendance.query.filter_by(
                            day=day_obj,
                            employee=employee,
                        ).first()

                        if existing:
                            if mode == "skip":
                                skipped += 1
                                continue

                            AttendanceConsumption.query.filter_by(
                                attendance_id=existing.id
                            ).delete()
                            db.session.delete(existing)
                            db.session.flush()
                            replaced += 1

                        grp = (
                            a.get("group_code") or "A"
                        ).strip().upper()
                        if grp not in ("A", "B"):
                            grp = "A"

                        nov = (a.get("novelty") or "").strip()
                        if nov and nov not in NOVELTY_ITEMS:
                            nov = ""

                        row = Attendance(
                            day=day_obj,
                            employee=employee,
                            group_code=grp,
                            mode=(a.get("mode") or "MANUAL"),
                            morning_in=a.get("morning_in"),
                            morning_out=a.get("morning_out"),
                            afternoon_in=a.get("afternoon_in"),
                            afternoon_out=a.get("afternoon_out"),
                            novelty=nov or None,
                            novelty_minutes=int(
                                a.get("novelty_minutes") or 0
                            ),
                            notes=(a.get("notes") or None),
                        )
                        db.session.add(row)
                        db.session.flush()

                        for c in a.get("consumptions") or []:
                            idx = int(c.get("idx") or 0)
                            if idx <= 0:
                                continue

                            db.session.add(
                                AttendanceConsumption(
                                    attendance_id=row.id,
                                    idx=idx,
                                    item=(c.get("item") or None),
                                    amount=int(c.get("amount") or 0),
                                )
                            )

                        imported += 1

                    # -------------------------------------------------
                    # V2: planificación semanal.
                    # Se resuelve por username, NO por user_id del backup.
                    # Así el backup es portable entre SQLite/PostgreSQL.
                    # -------------------------------------------------
                    if version >= 2:
                        for item in payload.get("weekly_schedules") or []:
                            employee = (
                                item.get("employee") or ""
                            ).strip()
                            dd = (item.get("day") or "").strip()
                            layout = (
                                item.get("layout") or ""
                            ).strip().upper()

                            if (
                                not employee
                                or not dd
                                or layout not in (
                                    "CORTADO",
                                    "CORRIDO",
                                    "OFF",
                                )
                            ):
                                continue

                            user = User.query.filter_by(
                                username=employee,
                                role="user",
                            ).first()

                            if not user:
                                # Respaldo defensivo: si un V2 trae un horario
                                # pero omitió collaborators, conserva la identidad
                                # como colaborador inactivo.
                                user = User(
                                    username=employee,
                                    role="user",
                                    is_active=0,
                                )
                                db.session.add(user)
                                db.session.flush()
                                collaborators_created += 1

                            try:
                                schedule_day = date_cls.fromisoformat(dd)
                            except Exception:
                                continue

                            ws = WeeklySchedule.query.filter_by(
                                employee_id=user.id,
                                day=schedule_day,
                            ).first()

                            if not ws:
                                ws = WeeklySchedule(
                                    employee_id=user.id,
                                    day=schedule_day,
                                )
                                db.session.add(ws)

                            ws.layout = layout
                            ws.morning_in = (
                                item.get("morning_in") or None
                            )
                            ws.morning_out = (
                                item.get("morning_out") or None
                            )
                            ws.afternoon_in = (
                                item.get("afternoon_in") or None
                            )
                            ws.afternoon_out = (
                                item.get("afternoon_out") or None
                            )
                            schedules_upserted += 1

                    # -------------------------------------------------
                    # REPLACE también limpia placeholders AUTO vacíos que
                    # ya existían en la base local dentro del rango del
                    # backup, aunque no aparezcan explícitamente en el JSON.
                    # Esto elimina residuos históricos de navegación sin
                    # tocar filas con horas/novedades/notas/consumos reales.
                    # -------------------------------------------------
                    if mode == "replace":
                        range_info = payload.get("range") or {}
                        range_start = (
                            range_info.get("start") or ""
                        ).strip()
                        range_end = (
                            range_info.get("end") or ""
                        ).strip()

                        if range_start and range_end:
                            try:
                                cleanup_start = date_cls.fromisoformat(
                                    range_start
                                )
                                cleanup_end = date_cls.fromisoformat(
                                    range_end
                                )
                            except Exception:
                                cleanup_start = None
                                cleanup_end = None

                            if cleanup_start and cleanup_end:
                                candidates = (
                                    Attendance.query
                                    .filter(
                                        Attendance.day >= cleanup_start,
                                        Attendance.day <= cleanup_end,
                                    )
                                    .all()
                                )

                                for candidate in candidates:
                                    if (
                                        (candidate.mode or "AUTO").upper()
                                        == "AUTO"
                                        and not _stored_attendance_has_payload(
                                            candidate
                                        )
                                    ):
                                        db.session.delete(candidate)
                                        range_placeholders_removed += 1

                    # -------------------------------------------------
                    # Legacy rotation config.
                    # Se mantiene para historial/fallback.
                    # -------------------------------------------------
                    rc = payload.get("rotation_config")
                    if (
                        rc
                        and isinstance(rc, dict)
                        and rc.get("week0_map")
                    ):
                        latest = attendance_service.rotation_config_get()
                        same_map = bool(
                            latest
                            and (latest.week0_map or "").strip()
                            == str(rc.get("week0_map")).strip()
                        )
                        if not same_map:
                            db.session.add(
                                RotationConfig(
                                    week0_map=str(rc.get("week0_map")),
                                    created_by=(
                                        rc.get("created_by")
                                        or "import-json"
                                    ),
                                )
                            )

                    # Vacaciones: tampoco se filtran por EMPLOYEES.
                    for v in payload.get("vacations") or []:
                        employee = _canonical_employee_name(
                            v.get("employee") or ""
                        )
                        sd = (v.get("start_day") or "").strip()
                        ed = (v.get("end_day") or "").strip()

                        if not employee or not sd or not ed:
                            continue

                        sd2 = date_cls.fromisoformat(sd)
                        ed2 = date_cls.fromisoformat(ed)

                        exists = Vacation.query.filter_by(
                            employee=employee,
                            start_day=sd2,
                            end_day=ed2,
                        ).first()

                        if not exists:
                            db.session.add(
                                Vacation(
                                    employee=employee,
                                    start_day=sd2,
                                    end_day=ed2,
                                )
                            )

                    # Feriados/calendario.
                    for cd in payload.get("calendar_days") or []:
                        dd = (cd.get("day") or "").strip()
                        if not dd:
                            continue

                        d2 = date_cls.fromisoformat(dd)
                        ht = (
                            cd.get("holiday_type") or ""
                        ).strip().upper()

                        if ht not in (
                            "",
                            "LABORABLE",
                            "MEDIO_DIA",
                            "NO_LABORABLE",
                        ):
                            ht = ""

                        attendance_service.set_holiday_type(d2, ht)

                    db.session.commit()

                    # Históricamente estaba aquí. Hoy esta llamada es no-op
                    # salvo force=True, por lo que importar no dispara Drive.
                    backup_caja_local_y_drive()

                    msg = (
                        f"Import JSON V{version} OK. "
                        f"Registros: {imported}. "
                        f"Reemplazados: {replaced}. "
                        f"Omitidos (skip): {skipped}. "
                        f"Placeholders omitidos: {placeholders_skipped}. "
                        f"Placeholders limpiados: {placeholders_removed}. "
                        f"Placeholders del rango limpiados: "
                        f"{range_placeholders_removed}. "
                        f"Invalidos: {invalid}."
                    )

                    if version >= 2:
                        msg += (
                            f" Colaboradores creados: "
                            f"{collaborators_created}. "
                            f"Horarios semanales: "
                            f"{schedules_upserted}."
                        )

                except Exception as ex:
                    db.session.rollback()
                    err = str(ex)

        return render_template_string(
            IMPORT_ATT_JSON_HTML,
            base_css=BASE_CSS,
            err=err,
            msg=msg,
        )
