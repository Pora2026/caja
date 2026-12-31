from __future__ import annotations

from services.roles import manager_required

from datetime import date, timedelta
from typing import Optional

from models.attendance import PaidLeave

ATT_CONFIG_HTML = """
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>Configuracion Asistencia</title>
{{ base_css|safe }}
<style>
  body{max-width:1050px;}
  .config-grid{display:grid;grid-template-columns:1fr;gap:16px;}
  .inline-form{display:flex;gap:8px;align-items:center;flex-wrap:wrap;}
  .name-input{min-width:220px;}
  .danger{border-color:#d92d20;}
  .muted-row{opacity:.72;}
</style>
</head>
<body>
  <a href="{{ url_for('asistencia') }}"><- Volver</a>
  <h2>Configuracion de Asistencia</h2>

  {% if msg %}<div class="box" style="border-color:#7ad2a4;background:#dff5e6;"><b>{{msg}}</b></div>{% endif %}
  {% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{err}}</div>{% endif %}

  <div class="config-grid">
    <div class="box">
      <h3 style="margin-top:0;">Colaboradores</h3>
      <p class="muted">
        Eliminar da de baja al colaborador de la operacion diaria, pero conserva
        sus asistencias, consumos y adelantos historicos.
      </p>

      <form method="post" class="inline-form" style="margin:12px 0 16px;">
        <input type="hidden" name="action" value="add_collaborator">
        <input class="name-input" name="name" maxlength="50" required placeholder="Nombre del nuevo colaborador">
        <button class="btn">+ Agregar colaborador</button>
      </form>

      <table style="width:100%;">
        <tr><th>Colaborador</th><th>Acciones</th></tr>
        {% for u in active_collaborators %}
        <tr>
          <td>
            <form method="post" class="inline-form">
              <input type="hidden" name="action" value="rename_collaborator">
              <input type="hidden" name="user_id" value="{{u.id}}">
              <input class="name-input" name="name" maxlength="50" required value="{{u.username}}">
              <button class="btn">Guardar nombre</button>
            </form>
          </td>
          <td>
            <form method="post" style="display:inline;" onsubmit="return confirm('Eliminar a {{u.username}} de la operacion diaria? Su historial se conservara.');">
              <input type="hidden" name="action" value="deactivate_collaborator">
              <input type="hidden" name="user_id" value="{{u.id}}">
              <button class="btn danger">Eliminar</button>
            </form>
          </td>
        </tr>
        {% endfor %}
        {% if not active_collaborators %}
        <tr><td colspan="2" class="muted">No hay colaboradores activos.</td></tr>
        {% endif %}
      </table>

      {% if inactive_collaborators %}
      <h4 style="margin-bottom:8px;">Eliminados</h4>
      <table style="width:100%;">
        <tr><th>Colaborador</th><th>Accion</th></tr>
        {% for u in inactive_collaborators %}
        <tr class="muted-row">
          <td>{{u.username}}</td>
          <td>
            <form method="post" style="display:inline;">
              <input type="hidden" name="action" value="reactivate_collaborator">
              <input type="hidden" name="user_id" value="{{u.id}}">
              <button class="btn">Restaurar</button>
            </form>
          </td>
        </tr>
        {% endfor %}
      </table>
      {% endif %}
    </div>

    <div class="box">
      <h3 style="margin-top:0;">Vacaciones</h3>
      <form method="post" style="display:flex; gap:10px; flex-wrap:wrap; align-items:end;">
        <input type="hidden" name="action" value="add_vac">
        <div>
          <label class="muted">Colaborador</label><br>
          <select name="emp" required>
            {% for e in employees %}<option value="{{e}}">{{e}}</option>{% endfor %}
          </select>
        </div>
        <div>
          <label class="muted">Desde</label><br>
          <input type="date" name="start" required>
        </div>
        <div>
          <label class="muted">Hasta</label><br>
          <input type="date" name="end" required>
        </div>
        <div><button class="btn">Agregar</button></div>
      </form>

      <table style="margin-top:12px;width:100%;">
        <tr><th>Colaborador</th><th>Desde</th><th>Hasta</th><th>Accion</th></tr>
        {% for v in vacations %}
        <tr>
          <td>{{v.employee}}</td>
          <td>{{v.start_day}}</td>
          <td>{{v.end_day}}</td>
          <td>
            <form method="post" style="display:inline;">
              <input type="hidden" name="action" value="del_vac">
              <input type="hidden" name="id" value="{{v.id}}">
              <button class="btn">Borrar</button>
            </form>
          </td>
        </tr>
        {% endfor %}
        {% if not vacations %}
        <tr><td colspan="4" class="muted">Sin vacaciones configuradas.</td></tr>
        {% endif %}
      </table>
    </div>

    <div class="box">
      <h3 style="margin-top:0;">Licencias pagas</h3>
      <div class="muted">Paternidad, casamiento, duelo, mudanza... Se paga la jornada del horario de cada día.</div>
      <form method="post" style="display:flex; gap:10px; flex-wrap:wrap; align-items:end; margin-top:8px;">
        <input type="hidden" name="action" value="add_leave">
        <div>
          <label class="muted">Colaborador</label><br>
          <select name="emp" required>
            {% for e in employees %}<option value="{{e}}">{{e}}</option>{% endfor %}
          </select>
        </div>
        <div>
          <label class="muted">Desde</label><br>
          <input type="date" name="start" required>
        </div>
        <div>
          <label class="muted">Hasta</label><br>
          <input type="date" name="end" required>
        </div>
        <div>
          <label class="muted">Motivo</label><br>
          <input type="text" name="reason" maxlength="120" placeholder="Ej.: paternidad">
        </div>
        <div><button class="btn">Agregar</button></div>
      </form>

      <table style="margin-top:12px;width:100%;">
        <tr><th>Colaborador</th><th>Desde</th><th>Hasta</th><th>Motivo</th><th>Accion</th></tr>
        {% for lv in leaves %}
        <tr>
          <td>{{lv.employee}}</td>
          <td>{{lv.start_day.strftime('%d/%m/%Y')}}</td>
          <td>{{lv.end_day.strftime('%d/%m/%Y')}}</td>
          <td>{{lv.reason or '-'}}</td>
          <td>
            <form method="post" style="display:inline;">
              <input type="hidden" name="action" value="del_leave">
              <input type="hidden" name="id" value="{{lv.id}}">
              <button class="btn">Borrar</button>
            </form>
          </td>
        </tr>
        {% endfor %}
        {% if not leaves %}
        <tr><td colspan="5" class="muted">Sin licencias cargadas.</td></tr>
        {% endif %}
      </table>
    </div>
  </div>
</body>
</html>
"""

WEEKLY_SCHEDULE_HTML = """
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>Horarios semanales</title>
{{ base_css|safe }}
<style>
  body{max-width:1250px;}
  th,td{padding:9px 10px;vertical-align:middle;text-align:center;}
  .employee-cell{text-align:left;font-weight:700;min-width:140px;}
  .period-cell{text-align:left;min-width:135px;font-weight:700;}
  .time{width:105px;}
  .layout{min-width:110px;}
  .week-nav,.toolbar{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin:12px 0;}
  .subrow td{border-top:1px dashed #ddd;}
  .planned-ok{font-weight:700;}
  .planned-warn{font-weight:700;color:#b42318;}
  .hint{font-size:.82em;color:#777;font-weight:400;}
  .sat-time{font-weight:700;white-space:nowrap;}
</style>
</head>
<body>
  <a href="{{ url_for('asistencia', d=week_monday.isoformat()) }}"><- Volver a Asistencia</a>
  <h2>Horarios semanales</h2>

  {% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{err}}</div>{% endif %}
  {% if msg %}<div class="box" style="border-color:#7ad2a4;background:#dff5e6;"><b>{{msg}}</b></div>{% endif %}

  <div class="week-nav">
    <a class="btn" href="{{ url_for('attendance_weekly_schedule', week=prev_week) }}"><- Semana anterior</a>
    <b>{{week_label}}</b>
    <a class="btn" href="{{ url_for('attendance_weekly_schedule', week=next_week) }}">Semana siguiente -></a>
  </div>

  {% if using_previous_draft %}
  <div class="box">
    Esta semana todavía no está confirmada. Se propone la configuración de la
    semana anterior. Podés mantenerla o cambiar sólo lo necesario.
  </div>
  {% endif %}

  <div class="toolbar">
    <form method="post" style="display:inline;">
      <input type="hidden" name="action" value="copy_previous">
      <input type="hidden" name="week" value="{{week_monday.isoformat()}}">
      <button class="btn" type="submit">Mantener semana anterior</button>
    </form>
  </div>

  <form method="post" id="weekly-form">
    <input type="hidden" name="action" value="save_week">
    <input type="hidden" name="week" value="{{week_monday.isoformat()}}">

    <table style="width:100%;">
      <tr>
        <th>Colaborador</th>
        <th>Día</th>
        <th>Tipo / Turno</th>
        <th>Entrada 1</th>
        <th>Salida 1</th>
        <th>Entrada 2</th>
        <th>Salida 2</th>
        <th>Hs. plan</th>
      </tr>

      {% for emp in employee_rows %}
      <tr>
        <td rowspan="2" class="employee-cell">{{emp.username}}</td>
        <td class="period-cell">
          Lunes a Viernes
          <div class="hint">Horario base semanal</div>
        </td>
        <td>
          <select class="layout" name="u{{emp.id}}_weekday_layout"
                  data-key="u{{emp.id}}" onchange="toggleWeekday(this, true); updateWeekdayPlan('{{emp.id}}');">
            <option value="CORTADO" {% if emp.weekday.layout=='CORTADO' %}selected{% endif %}>Cortado</option>
            <option value="CORRIDO" {% if emp.weekday.layout=='CORRIDO' %}selected{% endif %}>Corrido</option>
          </select>
        </td>
        <td><input class="time" type="time" name="u{{emp.id}}_weekday_mi" id="weekday-mi-{{emp.id}}" value="{{emp.weekday.morning_in}}" oninput="updateWeekdayPlan('{{emp.id}}')" required></td>
        <td><input class="time" type="time" name="u{{emp.id}}_weekday_mo" id="weekday-mo-{{emp.id}}" value="{{emp.weekday.morning_out}}" oninput="updateWeekdayPlan('{{emp.id}}')" required></td>
        <td><input class="time weekday-second-u{{emp.id}}" type="time" name="u{{emp.id}}_weekday_ai" id="weekday-ai-{{emp.id}}" value="{{emp.weekday.afternoon_in}}" oninput="updateWeekdayPlan('{{emp.id}}')"></td>
        <td><input class="time weekday-second-u{{emp.id}}" type="time" name="u{{emp.id}}_weekday_ao" id="weekday-ao-{{emp.id}}" value="{{emp.weekday.afternoon_out}}" oninput="updateWeekdayPlan('{{emp.id}}')"></td>
        <td id="weekday-plan-cell-{{emp.id}}" class="planned-ok">
          <span id="weekday-plan-{{emp.id}}">{{emp.weekday.display_time}}</span>
          <div id="weekday-plan-hint-{{emp.id}}" class="hint"
               {% if not emp.weekday.compensated %}style="display:none;"{% endif %}>compensado</div>
        </td>
      </tr>

      <tr class="subrow">
        <td class="period-cell">Sábado</td>
        <td>
          <select class="layout saturday-shift" name="u{{emp.id}}_saturday_shift"
                  data-id="{{emp.id}}" onchange="updateSaturday(this)">
            <option value="OFF" {% if emp.saturday.shift=='OFF' %}selected{% endif %}>-</option>
            <option value="MORNING" {% if emp.saturday.shift=='MORNING' %}selected{% endif %}>Mañana</option>
            <option value="AFTERNOON" {% if emp.saturday.shift=='AFTERNOON' %}selected{% endif %}>Tarde</option>
          </select>
        </td>
        <td colspan="4" class="sat-time" id="sat-time-{{emp.id}}">
          {{emp.saturday.time_label}}
        </td>
        <td class="planned-ok" id="sat-plan-{{emp.id}}">{{emp.saturday.planned_time}}</td>
      </tr>
      {% endfor %}
    </table>

    <br>
    <button class="btn" type="submit">Guardar semana</button>
  </form>

<script>
function timeToMinutes(value){
  if (!value || !value.includes(":")) return null;
  const parts = value.split(":");
  const h = parseInt(parts[0], 10);
  const m = parseInt(parts[1], 10);
  if (Number.isNaN(h) || Number.isNaN(m)) return null;
  return h * 60 + m;
}

function formatMinutes(total){
  total = Math.max(0, total || 0);
  const h = Math.floor(total / 60);
  const m = total % 60;
  return String(h).padStart(2, "0") + ":" + String(m).padStart(2, "0");
}

function updateWeekdayPlan(id){
  const layoutSelect = document.querySelector(
    'select[name="u' + id + '_weekday_layout"]'
  );
  if (!layoutSelect) return;

  const mi = timeToMinutes(document.getElementById("weekday-mi-" + id).value);
  const mo = timeToMinutes(document.getElementById("weekday-mo-" + id).value);
  const aiEl = document.getElementById("weekday-ai-" + id);
  const aoEl = document.getElementById("weekday-ao-" + id);
  const ai = timeToMinutes(aiEl.value);
  const ao = timeToMinutes(aoEl.value);

  let total = 0;
  if (mi !== null && mo !== null && mo > mi) {
    total += mo - mi;
  }

  if (
    layoutSelect.value === "CORTADO"
    && ai !== null
    && ao !== null
    && ao > ai
  ) {
    total += ao - ai;
  }

  const text = document.getElementById("weekday-plan-" + id);
  const cell = document.getElementById("weekday-plan-cell-" + id);
  const hint = document.getElementById("weekday-plan-hint-" + id);

  const compensated =
    layoutSelect.value === "CORRIDO" && total === 545;
  const displayTotal = total + (compensated ? 5 : 0);

  text.textContent = formatMinutes(displayTotal);
  cell.classList.remove("planned-warn");
  cell.classList.add("planned-ok");
  hint.textContent = "compensado";
  hint.style.display = compensated ? "block" : "none";
}

function toggleWeekday(select, userChanged = false){
  const key = select.dataset.key;
  const id = key.replace(/^u/, "");
  const isCorrido = select.value === "CORRIDO";
  if (userChanged && isCorrido) {
    document.getElementById("weekday-mi-" + id).value = "07:25";
    document.getElementById("weekday-mo-" + id).value = "17:05";
  }
  document.querySelectorAll(".weekday-second-" + key).forEach(el => {
    el.disabled = isCorrido;
    if (isCorrido) el.value = "";
  });
  updateWeekdayPlan(id);
}

function updateSaturday(select){
  const id = select.dataset.id;
  const target = document.getElementById("sat-time-" + id);
  const plan = document.getElementById("sat-plan-" + id);

  if (select.value === "OFF") {
    target.textContent = "-";
    plan.textContent = "00:00";
  } else if (select.value === "AFTERNOON") {
    target.textContent = "15:55 → 21:00";
    plan.textContent = "05:05";
  } else {
    target.textContent = "07:55 → 13:00";
    plan.textContent = "05:05";
  }
}

window.addEventListener("load", () => {
  document.querySelectorAll("select.layout[data-key]").forEach(select => {
    toggleWeekday(select);
    updateWeekdayPlan(select.dataset.key.replace(/^u/, ""));
  });
  document.querySelectorAll("select.saturday-shift").forEach(updateSaturday);
});
</script>
</body>
</html>
"""

ASISTENCIA_HTML = """
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>Asistencia</title>
{{ base_css|safe }}
<style>
  body{max-width:1250px;}
  th,td{padding:9px 10px; vertical-align:middle;}
  .grid{display:flex;gap:10px;flex-wrap:wrap;align-items:end;margin:12px 0;}
  .filters{display:flex;gap:10px;flex-wrap:wrap;align-items:end;margin:12px 0;}
  .holiday-bg{background:#ffe3ec;}
  .holiday-bg table tr{background:#fff;}
  .attendance-table{width:100%;border-collapse:collapse;}
  .attendance-table th{text-align:center;white-space:nowrap;}
  .attendance-table td{text-align:center;}
  .attendance-table .employee-cell{text-align:left;min-width:150px;}
  .attendance-table .turn-cell{font-weight:700;min-width:95px;}
  .attendance-table .hours-cell{min-width:105px;font-size:1.05em;}
  .attendance-table .detail-cell{min-width:90px;}
  .attendance-table .subrow td{border-top:1px dashed #d9d9d9;}
  .w-time{width:112px;}
.entry-cell{white-space:nowrap;}
.entry-cell .plan{color:#888;font-size:12px;margin-right:6px;}
.entry-cell .src{margin-left:6px;font-size:15px;cursor:help;}
.entry-cell .acc{display:block;color:#888;font-size:11px;margin-top:2px;}
.entry-legend{font-size:12px;color:#666;margin:6px 0;}
  .tardy-ok{color:#666;}
  .tardy-late{font-weight:800;color:#b42318;}
  .day-warning{margin-top:4px;font-size:.82em;color:#b42318;}
  .toolbox{display:inline-block;margin-left:6px;}
  .toolbox summary{cursor:pointer;font-weight:700;}
  .toolbox .tool-links{margin-top:8px;display:flex;gap:6px;flex-wrap:wrap;}
  .main-actions{display:flex;gap:8px;align-items:center;flex-wrap:wrap;}
  .section-title{margin-top:26px;}
  .holiday-shifts{display:flex;gap:10px;flex-wrap:wrap;align-items:end;}
  .holiday-shift-item{min-width:150px;}
  .holiday-double{font-size:.82em;color:#7a4b00;margin-top:3px;}
</style>
</head>
<body class="{{ 'holiday-bg' if hday else '' }}">

<div class="top">
  <div>
    <h2 style="margin:0;">Asistencia</h2>
    <div class="muted"><a href="{{ url_for('home') }}"><- Volver al menu</a></div>
  </div>
  {% if monday_reminder and can_manage %}
  <div class="box" id="weekly-reminder" style="margin:12px 0;border-color:#e6b45b;background:#fff4d6;">
    <b>{{ 'Validar horarios semanales' if weekly_loaded else 'Cargar horarios semanales' }}</b>
    <a class="btn" href="{{ url_for('attendance_weekly_schedule', week=current_week) }}" style="margin-left:12px;">{{ 'Validar horarios' if weekly_loaded else 'Cargar horarios' }}</a>
    <button class="btn" type="button" style="margin-left:8px;" onclick="document.getElementById('weekly-reminder').remove();">Cerrar</button>
  </div>
  {% endif %}
  <div class="main-actions">
    <a class="btn" href="{{ url_for('attendance_week', week=d) }}"><b>Carga semanal</b></a>
    <a class="btn" href="{{ url_for('haberes_home') }}">Liquidación de Haberes</a>
    <a class="btn" href="{{ url_for('attendance_qr_screen') }}">Pantalla QR</a>
    {% if can_manage %}
    <a class="btn" href="{{ url_for('attendance_weekly_schedule', week=d) }}">Horarios semanales</a>
    <a class="btn" href="{{ url_for('att_config') }}">Configuracion</a>
    <details class="toolbox">
      <summary>Herramientas</summary>
      <div class="tool-links">
        <a class="btn" href="{{ url_for('att_export_excel', emp=emp, start=start, end=end, novf=novf) }}">Exportar Excel</a>
        <a class="btn" href="{{ url_for('att_export_json', emp=emp, start=start, end=end, novf=novf) }}">Exportar JSON</a>
        <a class="btn" href="{{ url_for('import_asistencia') }}">Importar Excel</a>
        <a class="btn" href="{{ url_for('import_asistencia_json') }}">Importar JSON</a>
      </div>
    </details>
    {% endif %}
  </div>
</div>

<form method="get" action="{{ url_for('asistencia') }}" class="grid">
  <div>
    <label class="muted">Fecha</label><br>
    <input type="date" name="d" value="{{d}}">
  </div>
  <div><button class="btn" type="submit">Ir</button></div>
</form>

<form method="post" action="{{ url_for('asistencia') }}" class="grid" style="margin-top:0;">
  <input type="hidden" name="action" value="set_holiday">
  <input type="hidden" name="d" value="{{d}}">
  <div>
    <label class="muted">Feriado</label><br>
    <select name="hday" style="min-width:220px;">
      <option value="" {% if hday=='' %}selected{% endif %}>-</option>
      <option value="LABORABLE" {% if hday=='LABORABLE' %}selected{% endif %}>Feriado: medio turno, paga doble</option>
      <option value="MEDIO_DIA" {% if hday=='MEDIO_DIA' %}selected{% endif %}>Feriado común: medio turno, paga normal</option>
      <option value="NO_LABORABLE" {% if hday=='NO_LABORABLE' %}selected{% endif %}>Local cerrado: no se trabaja, paga normal</option>
    </select>
  </div>
  <div><button class="btn" type="submit">Aplicar</button></div>
</form>

{% if hday in ('LABORABLE', 'MEDIO_DIA') %}
<div class="box" style="margin-top:12px;">
  <b>Turnos del feriado</b>
  <div class="muted" style="margin:4px 0 10px;">
    Se trabaja un solo medio turno (5:05), como un sábado.
    {% if hday == 'LABORABLE' %}Las horas trabajadas se pagan x2.{% else %}Se paga normal.{% endif %}
  </div>
  <form method="post" class="holiday-shifts">
    <input type="hidden" name="action" value="save_holiday_shifts">
    <input type="hidden" name="d" value="{{d}}">
    {% for hs in holiday_shift_rows %}
    <div class="holiday-shift-item">
      <label class="muted">{{hs.employee}}</label><br>
      <select name="{{hs.key}}_holiday_shift">
        <option value="OFF" {% if hs.shift=='OFF' %}selected{% endif %}>-</option>
        <option value="MORNING" {% if hs.shift=='MORNING' %}selected{% endif %}>Mañana</option>
        <option value="AFTERNOON" {% if hs.shift=='AFTERNOON' %}selected{% endif %}>Tarde</option>
      </select>
    </div>
    {% endfor %}
    <div><button class="btn" type="submit">Aplicar turnos</button></div>
  </form>
</div>
{% endif %}

{% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{err}}</div>{% endif %}
{% if msg %}<div class="box" style="border-color:#7ad2a4;background:#dff5e6;"><b>{{msg}}</b></div>{% endif %}

<form method="post">
  <input type="hidden" name="action" value="save_times">
  <input type="hidden" name="d" value="{{d}}">
  <!-- Botón por defecto: Enter guarda sin abrir el detalle de nadie. -->
  <button type="submit" style="position:absolute;left:-9999px;" tabindex="-1" aria-hidden="true">Guardar</button>

  <div class="entry-legend">En gris el horario, al lado la hora real. La salida se muestra solo si fue fuera de horario. 📱 QR · 🔢 PIN · ✍️ a mano</div>
  <table class="attendance-table">
    <tr>
      <th>Empleado</th>
      <th>Turno</th>
      <th>Entrada</th>
      <th>Incidencias</th>
      <th>Salida</th>
      <th>Hs. dia</th>
      <th>Detalle</th>
    </tr>

    {% for r in rows %}
      {% if r.is_off %}
      <tr>
        <td class="employee-cell"><b>{{r.employee}}</b></td>
        <td class="turn-cell">-</td>
        <td>-</td>
        <td>-</td>
        <td>-</td>
        <td class="hours-cell"><b>00:00</b></td>
        <td class="detail-cell">
          <button class="btn" type="submit" name="goto_detail" value="{{r.employee}}" title="Guarda las horas y abre el detalle">Ver</button>
        </td>
      </tr>
      {% elif r.is_split %}
      <tr class="{% if r.is_vac %}vac-row{% elif r.has_warning %}warn-row{% endif %}">
        <td rowspan="2" class="employee-cell">
          <b>{{r.employee}}</b>
          <div class="muted">Cortado</div>
          {% if r.chip %}<span class="chip {{r.chip_class}}">{{r.chip}}</span>{% elif r.novelty %}<div class="muted">{{r.novelty}}</div>{% endif %}
        </td>
        <td class="turn-cell">Manana</td>
        <td class="entry-cell">{% if r.mi_src %}<span class="plan" title="Horario">{{r.mi_plan}}</span>{% endif %}<input class="w-time {{'preset' if r.mi_preset else ''}}" type="time" name="{{r.key}}_mi" value="{{r.morning_in}}" {% if r.lock_times %}readonly{% endif %}>{% if r.mi_src %}<span class="src" title="{{r.mi_src.title}}">{{r.mi_src.icon}}</span>{% endif %}</td>
        <td class="{{ 'tardy-late' if r.morning_issues else 'tardy-ok' }}">
          {% if r.morning_issues %}
            {% for issue in r.morning_issues %}<div>{{issue}}</div>{% endfor %}
          {% else %}-{% endif %}
        </td>
        <td class="entry-cell">{% if r.mo_src %}<span class="plan" title="Horario">{{r.mo_plan}}</span>{% endif %}<input class="w-time {{'preset' if r.mo_preset else ''}}" type="time" name="{{r.key}}_mo" value="{{r.morning_out}}" {% if r.lock_times %}readonly{% endif %}>{% if r.mo_src %}<span class="src" title="{{r.mo_src.title}}">{{r.mo_src.icon}}</span>{% endif %}</td>
        <td rowspan="2" class="hours-cell">
          <b>{{r.worked_time}}</b>
          {% if r.compensated %}<div class="muted">compensado</div>{% endif %}
          {% if r.holiday_double %}<div class="holiday-double">paga x2</div>{% endif %}
          {% if r.generic_schedule_note %}<div class="day-warning">Diferencia de horas - justificar</div>{% endif %}
        </td>
        <td rowspan="2" class="detail-cell">
          <button class="btn" type="submit" name="goto_detail" value="{{r.employee}}" title="Guarda las horas y abre el detalle">Ver</button>
        </td>
      </tr>
      <tr class="subrow {% if r.is_vac %}vac-row{% elif r.has_warning %}warn-row{% endif %}">
        <td class="turn-cell">Tarde</td>
        <td class="entry-cell">{% if r.ai_src %}<span class="plan" title="Horario">{{r.ai_plan}}</span>{% endif %}<input class="w-time {{'preset' if r.ai_preset else ''}}" type="time" name="{{r.key}}_ai" value="{{r.afternoon_in}}" {% if r.lock_times %}readonly{% endif %}>{% if r.ai_src %}<span class="src" title="{{r.ai_src.title}}">{{r.ai_src.icon}}</span>{% endif %}</td>
        <td class="{{ 'tardy-late' if r.afternoon_issues else 'tardy-ok' }}">
          {% if r.afternoon_issues %}
            {% for issue in r.afternoon_issues %}<div>{{issue}}</div>{% endfor %}
          {% else %}-{% endif %}
        </td>
        <td class="entry-cell">{% if r.ao_src %}<span class="plan" title="Horario">{{r.ao_plan}}</span>{% endif %}<input class="w-time {{'preset' if r.ao_preset else ''}}" type="time" name="{{r.key}}_ao" value="{{r.afternoon_out}}" {% if r.lock_times %}readonly{% endif %}>{% if r.ao_src %}<span class="src" title="{{r.ao_src.title}}">{{r.ao_src.icon}}</span>{% endif %}</td>
      </tr>
      {% else %}
      <tr class="{% if r.is_vac %}vac-row{% elif r.has_warning %}warn-row{% endif %}">
        <td class="employee-cell">
          <b>{{r.employee}}</b>
          {% if r.chip %}<br><span class="chip {{r.chip_class}}">{{r.chip}}</span>{% elif r.novelty %}<div class="muted">{{r.novelty}}</div>{% endif %}
        </td>
        <td class="turn-cell">
          {% if r.holiday_double %}
            {{ 'Mañana' if r.single_period == 'morning' else 'Tarde' }}
          {% else %}
            Corrido
          {% endif %}
        </td>

        {% if r.single_period == 'morning' %}
          <td class="entry-cell">{% if r.mi_src %}<span class="plan" title="Horario">{{r.mi_plan}}</span>{% endif %}<input class="w-time {{'preset' if r.mi_preset else ''}}" type="time" name="{{r.key}}_mi" value="{{r.morning_in}}" {% if r.lock_times %}readonly{% endif %}>{% if r.mi_src %}<span class="src" title="{{r.mi_src.title}}">{{r.mi_src.icon}}</span>{% endif %}</td>
          <td class="{{ 'tardy-late' if r.morning_issues else 'tardy-ok' }}">
            {% if r.morning_issues %}
              {% for issue in r.morning_issues %}<div>{{issue}}</div>{% endfor %}
            {% else %}-{% endif %}
          </td>
          <td class="entry-cell">{% if r.mo_src %}<span class="plan" title="Horario">{{r.mo_plan}}</span>{% endif %}<input class="w-time {{'preset' if r.mo_preset else ''}}" type="time" name="{{r.key}}_mo" value="{{r.morning_out}}" {% if r.lock_times %}readonly{% endif %}>{% if r.mo_src %}<span class="src" title="{{r.mo_src.title}}">{{r.mo_src.icon}}</span>{% endif %}</td>
          <input type="hidden" name="{{r.key}}_ai" value="">
          <input type="hidden" name="{{r.key}}_ao" value="">
        {% else %}
          <input type="hidden" name="{{r.key}}_mi" value="">
          <input type="hidden" name="{{r.key}}_mo" value="">
          <td class="entry-cell">{% if r.ai_src %}<span class="plan" title="Horario">{{r.ai_plan}}</span>{% endif %}<input class="w-time {{'preset' if r.ai_preset else ''}}" type="time" name="{{r.key}}_ai" value="{{r.afternoon_in}}" {% if r.lock_times %}readonly{% endif %}>{% if r.ai_src %}<span class="src" title="{{r.ai_src.title}}">{{r.ai_src.icon}}</span>{% endif %}</td>
          <td class="{{ 'tardy-late' if r.afternoon_issues else 'tardy-ok' }}">
            {% if r.afternoon_issues %}
              {% for issue in r.afternoon_issues %}<div>{{issue}}</div>{% endfor %}
            {% else %}-{% endif %}
          </td>
          <td class="entry-cell">{% if r.ao_src %}<span class="plan" title="Horario">{{r.ao_plan}}</span>{% endif %}<input class="w-time {{'preset' if r.ao_preset else ''}}" type="time" name="{{r.key}}_ao" value="{{r.afternoon_out}}" {% if r.lock_times %}readonly{% endif %}>{% if r.ao_src %}<span class="src" title="{{r.ao_src.title}}">{{r.ao_src.icon}}</span>{% endif %}</td>
        {% endif %}

        <td class="hours-cell">
          <b>{{r.worked_time}}</b>
          {% if r.compensated %}<div class="muted">compensado</div>{% endif %}
          {% if r.holiday_double %}<div class="holiday-double">paga x2</div>{% endif %}
          {% if r.generic_schedule_note %}<div class="day-warning">Diferencia de horas - justificar</div>{% endif %}
        </td>
        <td class="detail-cell">
          <button class="btn" type="submit" name="goto_detail" value="{{r.employee}}" title="Guarda las horas y abre el detalle">Ver</button>
        </td>
      </tr>
      {% endif %}
    {% endfor %}
  </table>

  <br>
  <button class="btn">Guardar horarios</button>
</form>

<hr>

<h2 class="section-title">Resumen / Filtros</h2>

<div class="row" style="margin:10px 0; gap:10px;">
  <div class="box" style="min-width:220px;"><b>Horas totales:</b> {{ sum_hours_txt }}</div>
  <div class="box" style="min-width:220px;"><b>Consumos totales:</b> {{ sum_cons_money|money }}</div>
</div>

<form method="get" action="{{ url_for('asistencia') }}" class="filters">
  <input type="hidden" name="d" value="{{d}}">
  <div>
    <label class="muted">Empleado</label><br>
    <select name="emp">
      <option value="ALL" {% if emp=='ALL' %}selected{% endif %}>Todos</option>
      {% for e in employees %}<option value="{{e}}" {% if emp==e %}selected{% endif %}>{{e}}</option>{% endfor %}
    </select>
  </div>
  <div><label class="muted">Desde</label><br><input type="date" name="start" value="{{start}}"></div>
  <div><label class="muted">Hasta</label><br><input type="date" name="end" value="{{end}}"></div>
  <div>
    <label class="muted">Novedad</label><br>
    <select name="novf">
      <option value="ALL" {% if novf=='ALL' %}selected{% endif %}>Todas</option>
      {% for it in novelty_items %}{% if it %}<option value="{{it}}" {% if novf==it %}selected{% endif %}>{{it}}</option>{% endif %}{% endfor %}
    </select>
  </div>
  <div><button class="btn" type="submit">Aplicar</button></div>
</form>

<table>
  <tr>
    <th>Fecha</th><th>Empleado</th><th>Modalidad</th><th>Manana</th><th>Tarde</th>
    <th>Horas pagas</th><th>Novedad</th><th>Notas</th><th>Consumos</th>
  </tr>
  {% for r in summary %}
  <tr>
    <td>{{r.day}}</td><td>{{r.employee}}</td><td>{{r.layout}}</td>
    <td>{{r.morning}}</td><td>{{r.afternoon}}</td><td><b>{{r.payable}}</b></td>
    <td>{{r.novelty}}</td><td>{{r.notes}}</td>
    <td><b>{{r.cons_total|money}}</b>{% if r.cons_items %}<div class="muted">{{r.cons_items}}</div>{% endif %}</td>
  </tr>
  {% endfor %}
  {% if not summary %}<tr><td colspan="9" class="muted">Sin registros en el rango.</td></tr>{% endif %}
</table>

</body>
</html>
"""

ATTENDANCE_DETAIL_HTML = """
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>Detalle Asistencia</title>
{{ base_css|safe }}
<style>
  body{max-width:900px;}
  .detail-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:12px;}
  .field label{display:block;margin-bottom:4px;}
  .cons-table input{width:100%;}
  .cons-table .amount{max-width:150px;}
</style>
</head>
<body>
  <a href="{{ url_for('asistencia', d=d) }}"><- Volver a Asistencia</a>
  <h2>Detalle - {{employee}}</h2>
  <div class="muted">{{d}}</div>

  {% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{err}}</div>{% endif %}

  {% if early_exit_warning %}
  <div class="box" style="margin-top:12px;border-color:#d92d20;background:#fff1f0;">
    <b>Justificar salida:</b> {{early_exit_warning}}
    <div class="muted">Use el campo Notas para dejar el motivo.</div>
  </div>
  {% endif %}

  <div class="box" style="margin-top:12px;">
    <b>Horario esperado</b><br>
    <span class="muted">
      Grupo {{group}} · {{layout|title}} ·
      {% if exp.morning_in %}{{exp.morning_in}}-{{exp.morning_out}}{% endif %}
      {% if exp.morning_in and exp.afternoon_in %} / {% endif %}
      {% if exp.afternoon_in %}{{exp.afternoon_in}}-{{exp.afternoon_out}}{% endif %}
    </span>
    <div style="margin-top:6px;"><b>Horas trabajadas:</b> {{worked_time}}</div>
  </div>

  {% if msg %}<div class="box" style="margin-top:12px;border-color:#7ad2a4;background:#dff5e6;"><b>{{msg}}</b></div>{% endif %}

  {% if real_rows %}
  <div class="box" style="margin-top:12px;border-color:#2e7d32;">
    <b style="font-size:16px;">✍️ Hora real</b>
    <div class="muted" style="margin:4px 0 10px;">Cargar acá es como marcar con QR o PIN, pero a mano. No cambia el horario.
      Llegar antes no suma horas.</div>
    <form method="post">
      <input type="hidden" name="action" value="save_real">
      <input type="hidden" name="d" value="{{d}}">
      <input type="hidden" name="employee" value="{{employee}}">
      <div class="detail-grid">
        {% for r in real_rows %}
        <div class="field">
          <label class="muted">{{ r.label }} <span title="Horario">(horario {{ r.plan }})</span></label>
          <div style="white-space:nowrap;"><input type="time" name="real_{{ r.field }}" value="{{ r.value }}">
          {% if r.src %}<span title="{{ r.src.title }}" style="font-size:15px;margin-left:4px;">{{ r.src.icon }}</span>{% endif %}</div>
        </div>
        {% endfor %}
      </div>
      <div class="field" style="margin-top:10px;">
        <label class="muted">Motivo (solo si salió después de hora)</label>
        <input style="width:100%;" name="real_reason" maxlength="150" placeholder="Ej.: se quedó a hacer inventario">
      </div>
      <button class="btn" type="submit" style="margin-top:10px;">Guardar hora real</button>
    </form>
  </div>
  {% endif %}

  {% if can_manage %}
  <details class="box" style="margin-top:12px;border-color:#5a2ca0;">
    <summary style="cursor:pointer;font-size:16px;"><b>✏️ Cambiar el horario estipulado de este día</b></summary>
    <div class="muted" style="margin:6px 0 10px;"><b>Esto cambia el horario, no la hora real.</b> Para la hora a la que llegó o se fue, usá Hora real.
      Solo cambia el {{d}} de {{employee}}. Para toda la semana, usá
      <a href="{{ url_for('attendance_weekly_schedule', week=d) }}">Horarios semanales</a>.</div>
    <form method="post" action="{{ url_for('attendance_day_schedule') }}" id="day-sched">
      <input type="hidden" name="d" value="{{d}}">
      <input type="hidden" name="employee" value="{{employee}}">
      <div class="detail-grid">
        <div class="field">
          <label class="muted">1. Elegí un horario guardado</label>
          <select id="tpl-pick">
            <option value="">(a mano)</option>
            {% for t in schedule_templates %}<option value="{{ loop.index0 }}">{{ t.name }}</option>{% endfor %}
            <option value="F">Franco</option>
          </select>
        </div>
      </div>
      <div class="muted" style="margin:10px 0 4px;">2. Revisá o cambiá las horas (el turno 2 queda vacío si es corrido)</div>
      <div class="detail-grid">
        <div class="field"><label class="muted">Turno 1 entra</label><input type="time" name="i1" value="{{ day_slots[0] }}"></div>
        <div class="field"><label class="muted">Turno 1 sale</label><input type="time" name="o1" value="{{ day_slots[1] }}"></div>
        <div class="field"><label class="muted">Turno 2 entra</label><input type="time" name="i2" value="{{ day_slots[2] }}"></div>
        <div class="field"><label class="muted">Turno 2 sale</label><input type="time" name="o2" value="{{ day_slots[3] }}"></div>
      </div>
      <div class="field" style="margin-top:10px;">
        <label class="muted">3. Motivo (obligatorio)</label>
        <input style="width:100%;" name="reason" maxlength="150" required placeholder="Ej.: cubre a Pato / víspera de Navidad">
      </div>
      <button class="btn" type="submit" style="margin-top:10px;">Guardar horario del día</button>
    </form>
    <script>
    (function(){
      var t={{ schedule_templates|tojson }}, f=document.getElementById('day-sched'), s=document.getElementById('tpl-pick');
      s.onchange=function(){
        var v=s.value; if(v===''){return;}
        var x=(v==='F')?['','','','']:t[+v].slots;
        ['i1','o1','i2','o2'].forEach(function(n,i){ f.elements[n].value=x[i]||''; });
      };
    })();
    </script>
  </details>
  {% endif %}

  <form method="post" style="margin-top:14px;">
    <input type="hidden" name="d" value="{{d}}">
    <input type="hidden" name="employee" value="{{employee}}">

    <div class="box">
      <h3 style="margin-top:0;">Configuracion del registro</h3>
      <div class="detail-grid">
        <div class="field">
          <label class="muted">Modo</label>
          <select name="mode">
            <option value="AUTO" {% if mode=='AUTO' %}selected{% endif %}>Auto</option>
            <option value="MANUAL" {% if mode=='MANUAL' %}selected{% endif %}>Manual</option>
          </select>
        </div>
        <input type="hidden" name="group" value="{{group}}">
        <div class="field">
          <label class="muted">Novedad</label>
          <select name="novelty" id="novelty" onchange="toggleNovelty()">
            {% for it in novelty_items %}
              <option value="{{it}}" {% if novelty==it %}selected{% endif %}>{{it if it else "-"}}</option>
            {% endfor %}
          </select>
        </div>
        <div class="field" id="novelty-extra">
          <label class="muted" id="novelty-label">Detalle</label>
          <input type="text" name="novelty_value" id="novelty-value" value="{{novelty_value}}">
        </div>
      </div>

      <div class="muted" style="margin-top:10px;line-height:1.45;">
        <b>Razones particulares:</b> usadas {{rp_balance.used_label}} · disponibles {{rp_balance.remaining_label}} · cupo {{rp_balance.limit_label}} · máximo 02:00 por evento.<br>
        <b>Enfermedad:</b> usadas {{sick_balance.used_label}} · disponibles {{sick_balance.remaining_label}} · cupo {{sick_balance.limit_label}}.
      </div>

      <div class="field" style="margin-top:12px;">
        <label class="muted">Notas</label>
        <input style="width:100%;" name="notes" value="{{notes}}" placeholder="Detalle opcional (ej.: licencia por paternidad)">
      </div>
    </div>

    <div class="box" style="margin-top:12px;">
      <h3 style="margin-top:0;">Consumos</h3>
      <div class="field">
        <label class="muted">Cantidad</label>
        <select name="cons_count" id="cons_count" onchange="setRows()">
          {% for i in range(0, maxc+1) %}
            <option value="{{i}}" {% if (cons_count if cons_count > 0 else 1)==i %}selected{% endif %}>{{i}}</option>
          {% endfor %}
        </select>
      </div>

      <table class="cons-table" style="margin-top:10px;width:100%;">
        <tr><th>#</th><th>Consumo</th><th>Monto</th></tr>
        {% for i in range(1, maxc+1) %}
        <tr class="cons-row" data-i="{{i}}">
          <td>{{i}}</td>
          <td><input name="ci{{i}}" value="{{ cons[i-1].item if cons|length>=i else '' }}"></td>
          <td><input class="amount" type="number" min="0" name="cm{{i}}" value="{{ cons[i-1].amount if cons|length>=i and cons[i-1].amount is not none else '' }}"></td>
        </tr>
        {% endfor %}
      </table>
    </div>

    <br>
    <button class="btn">Guardar detalle</button>
  </form>

<script>
function setRows(){
  const n = parseInt(document.getElementById("cons_count").value || "0", 10);
  document.querySelectorAll(".cons-row").forEach(row => {
    const i = parseInt(row.getAttribute("data-i"), 10);
    row.style.display = (i <= n) ? "table-row" : "none";
  });
}

function toggleNovelty(){
  const v = document.getElementById("novelty").value || "";
  const box = document.getElementById("novelty-extra");
  const label = document.getElementById("novelty-label");
  const input = document.getElementById("novelty-value");

  if (v === "Razones particulares") {
    box.style.display = "block";
    label.textContent = "Minutos tomados";
    input.placeholder = "Ej: 30";
  } else if (v === "Enfermedad") {
    box.style.display = "block";
    label.textContent = "Horas de enfermedad";
    input.placeholder = "Ej: 2.5";
  } else {
    box.style.display = "none";
  }
}

window.addEventListener("load", () => {
  setRows();
  toggleNovelty();
});
</script>
</body>
</html>
"""



_MARK_SOURCES = {
    'QR': ('📱', 'Marcó con QR'),
    'MOBILE': ('📱', 'Marcó con QR'),
    'PC_PIN': ('🔢', 'Marcó con PIN'),
}


REAL_FIELDS = ('morning_in', 'morning_out', 'afternoon_in', 'afternoon_out')
REAL_LABELS = {
    'morning_in': 'Entrada', 'morning_out': 'Salida',
    'afternoon_in': 'Entrada tarde', 'afternoon_out': 'Salida tarde',
}



FULL_DAY_NOVELTIES = ('Inasistencia', 'Vacaciones', 'Delivery', 'Examen', 'Licencia paga')
MINUTE_NOVELTIES = ('Razones particulares', 'Enfermedad')


def covered_by_novelty(minutes: int, issues: list) -> list:
    """Descuenta los minutos de la novedad de los avisos, en orden."""
    left = max(0, int(minutes or 0))
    out = []
    for value in issues:
        value = int(value or 0)
        used = min(left, value)
        left -= used
        out.append(value - used)
    return out


def detail_early_exit_warning(attendance_service, row, exp, vac=False) -> str:
    nov = (row.novelty or '').strip()
    if vac or nov in FULL_DAY_NOVELTIES:
        return ''
    tardy_m = attendance_service.segment_tardy_minutes(row.morning_in or '', exp.get('morning_in'))
    exit_m = attendance_service.segment_early_exit_minutes(row.morning_out or '', exp.get('morning_out'))
    tardy_a = attendance_service.segment_tardy_minutes(row.afternoon_in or '', exp.get('afternoon_in'))
    exit_a = attendance_service.segment_early_exit_minutes(row.afternoon_out or '', exp.get('afternoon_out'))
    if nov in MINUTE_NOVELTIES:
        _t, exit_m, _t2, exit_a = covered_by_novelty(int(row.novelty_minutes or 0), [tardy_m, exit_m, tardy_a, exit_a])
    parts = []
    if exit_m:
        parts.append(f'Ma\u00f1ana: {exit_m} min')
    if exit_a:
        parts.append(f'Tarde: {exit_a} min')
    return ' / '.join(parts)

def _exit_source(mark, real, planned, preset):
    """Salida: solo se muestra si no coincide con el horario."""
    real = (real or '').strip()
    if preset or not real or real == (planned or '').strip():
        return None
    return _entry_source(mark, real, planned, preset)


def _entry_source(mark, real, planned, preset):
    """Ícono del origen de la hora real de entrada: QR, PIN o a mano."""
    real = (real or '').strip()
    if preset or not real:
        return None
    marked = mark.marked_at.strftime('%H:%M') if mark is not None and mark.marked_at else ''
    if marked and marked == real:
        icon, title = _MARK_SOURCES.get((mark.source or '').upper(), _MARK_SOURCES['MOBILE'])
        return {'icon': icon, 'title': f'{title} a las {real}'}
    if marked:
        return {'icon': '✍️', 'title': f'Cargado a mano. La marca decía {marked}'}
    if real != (planned or '').strip():
        return {'icon': '✍️', 'title': 'Cargado a mano'}
    return None


def register_attendance_routes(
    app,
    *,
    db,
    login_required,
    current_user,
    render_template_string,
    request,
    redirect,
    url_for,
    backup_caja_local_y_drive,
    parse_day_param,
    parse_range_params,
    safe_int,
    safe_float,
    Attendance,
    AttendanceConsumption,
    RotationConfig,
    WeeklySchedule,
    Vacation,
    EMPLOYEES,
    MAX_CONSUMOS,
    NOVELTY_ITEMS,
    GROUP_A,
    GROUP_B,
    attendance_service,
    BASE_CSS,
):
    _leave_table = {'ok': False}

    def _leave_note(reason: str) -> str:
        return f"Licencia: {reason}" if reason else "Licencia paga"

    def _set_leave_days(emp: str, start: date, end: date, reason: str) -> int:
        """Marca cada día del rango (salvo domingos) con la novedad 'Licencia paga'."""
        note = _leave_note(reason)
        count = 0
        d = start
        while d <= end:
            if d.weekday() != 6:
                row = Attendance.query.filter_by(day=d, employee=emp).first()
                if row is None:
                    row = Attendance(day=d, employee=emp, mode='AUTO')
                    db.session.add(row)
                if row.group_code not in ('A', 'B'):
                    row.group_code = attendance_service.group_for_employee_on_day(emp, d)
                row.novelty = 'Licencia paga'
                row.novelty_minutes = 0
                row.morning_in = row.morning_out = None
                row.afternoon_in = row.afternoon_out = None
                row.notes = note
                count += 1
            d += timedelta(days=1)
        return count

    def _clear_leave_days(lv) -> None:
        note = _leave_note(lv.reason or '')
        rows = Attendance.query.filter(
            Attendance.employee == lv.employee,
            Attendance.day >= lv.start_day,
            Attendance.day <= lv.end_day,
            Attendance.novelty == 'Licencia paga',
        ).all()
        for row in rows:
            row.novelty = None
            if (row.notes or '') == note:
                row.notes = None

    @app.route('/asistencia/config', methods=['GET', 'POST'])
    @login_required
    @manager_required
    def att_config():
        err = None
        msg = None
        if not _leave_table['ok']:
            # En Render (gunicorn) no siempre corre init_db: la tabla se crea sola.
            PaidLeave.__table__.create(bind=db.engine, checkfirst=True)
            _leave_table['ok'] = True

        if request.method == 'POST':
            action = (request.form.get('action') or '').strip()
            try:
                if action == 'add_collaborator':
                    attendance_service.add_collaborator(
                        request.form.get('name') or ''
                    )
                    db.session.commit()
                    msg = 'Colaborador agregado.'

                elif action == 'rename_collaborator':
                    uid = int(request.form.get('user_id') or 0)
                    attendance_service.rename_collaborator(
                        uid,
                        request.form.get('name') or '',
                    )
                    db.session.commit()
                    msg = 'Nombre actualizado.'

                elif action == 'deactivate_collaborator':
                    uid = int(request.form.get('user_id') or 0)
                    attendance_service.deactivate_collaborator(uid)
                    db.session.commit()
                    msg = 'Colaborador eliminado de la operacion diaria.'

                elif action == 'reactivate_collaborator':
                    uid = int(request.form.get('user_id') or 0)
                    attendance_service.reactivate_collaborator(uid)
                    db.session.commit()
                    msg = 'Colaborador restaurado.'

                elif action == 'add_vac':
                    active_names = attendance_service.active_employee_names()
                    emp = (request.form.get('emp') or '').strip()
                    start = date.fromisoformat(request.form.get('start'))
                    end = date.fromisoformat(request.form.get('end'))
                    if emp not in active_names:
                        raise ValueError('Colaborador invalido.')
                    if start > end:
                        start, end = end, start
                    db.session.add(
                        Vacation(
                            employee=emp,
                            start_day=start,
                            end_day=end,
                        )
                    )
                    db.session.commit()
                    msg = 'Vacaciones agregadas.'

                elif action == 'del_vac':
                    vid = int(request.form.get('id') or 0)
                    v = db.session.get(Vacation, vid)
                    if v:
                        db.session.delete(v)
                        db.session.commit()
                    msg = 'Vacaciones borradas.'

                elif action == 'add_leave':
                    emp = (request.form.get('emp') or '').strip()
                    if emp not in attendance_service.active_employee_names():
                        raise ValueError('Colaborador invalido.')
                    start = date.fromisoformat(request.form.get('start'))
                    end = date.fromisoformat(request.form.get('end'))
                    if start > end:
                        start, end = end, start
                    if (end - start).days > 120:
                        raise ValueError('La licencia no puede superar 120 dias.')
                    reason = (request.form.get('reason') or '').strip()[:120]
                    db.session.add(PaidLeave(employee=emp, start_day=start, end_day=end, reason=reason or None))
                    days = _set_leave_days(emp, start, end, reason)
                    db.session.commit()
                    msg = f'Licencia paga agregada: {days} dia(s).'

                elif action == 'del_leave':
                    lv = db.session.get(PaidLeave, int(request.form.get('id') or 0))
                    if lv:
                        _clear_leave_days(lv)
                        db.session.delete(lv)
                        db.session.commit()
                    msg = 'Licencia borrada.'

            except Exception as ex:
                db.session.rollback()
                err = str(ex)

        collaborators = attendance_service.collaborators(
            include_inactive=True
        )
        active_collaborators = [
            u for u in collaborators if int(u.is_active or 0) == 1
        ]
        inactive_collaborators = [
            u for u in collaborators if int(u.is_active or 0) != 1
        ]
        active_names = [
            (u.username or '').strip()
            for u in active_collaborators
            if (u.username or '').strip()
        ]

        vacations = (
            Vacation.query
            .order_by(Vacation.employee.asc(), Vacation.start_day.asc())
            .all()
        )

        return render_template_string(
            ATT_CONFIG_HTML,
            base_css=BASE_CSS,
            employees=active_names,
            active_collaborators=active_collaborators,
            inactive_collaborators=inactive_collaborators,
            vacations=vacations,
            leaves=PaidLeave.query.order_by(PaidLeave.start_day.desc()).all(),
            err=err,
            msg=msg,
        )

    # Pantalla anterior (un solo horario para lunes a viernes). La reemplaza
    # la grilla por día de attendance_quick_routes; queda accesible por las dudas.
    @app.route('/asistencia/horarios-anterior', methods=['GET', 'POST'])
    @login_required
    @manager_required
    def attendance_weekly_schedule_old():
        raw_week = (
            request.args.get('week')
            or request.form.get('week')
            or date.today().isoformat()
        )
        try:
            selected = date.fromisoformat(raw_week)
        except Exception:
            selected = date.today()

        week_monday = attendance_service.week_monday(selected)
        active_users = attendance_service.collaborators(include_inactive=False)
        err = None
        msg = None

        if request.method == 'POST':
            action = (request.form.get('action') or '').strip()
            try:
                if action == 'copy_previous':
                    attendance_service.copy_previous_week(
                        week_monday,
                        active_users,
                    )
                    db.session.commit()
                    msg = f'Se mantuvieron los horarios de {len(active_users)} colaboradores.'

                elif action == 'save_week':
                    for user in active_users:
                        key = f'u{user.id}'
                        attendance_service.save_week_pattern(
                            user.id,
                            week_monday,
                            request.form.get(f'{key}_weekday_layout') or '',
                            request.form.get(f'{key}_weekday_mi') or '',
                            request.form.get(f'{key}_weekday_mo') or '',
                            request.form.get(f'{key}_weekday_ai') or '',
                            request.form.get(f'{key}_weekday_ao') or '',
                            request.form.get(f'{key}_saturday_shift') or 'MORNING',
                        )

                    db.session.commit()
                    msg = 'Semana guardada.'

            except Exception as ex:
                db.session.rollback()
                err = str(ex)

        employee_rows = []
        using_previous_draft = False

        for user in active_users:
            weekday = attendance_service.weekly_weekday_draft(
                user,
                week_monday,
            )
            saturday = attendance_service.weekly_saturday_draft(
                user,
                week_monday + timedelta(days=5),
            )

            if (
                weekday.get('source') == 'SEMANA_ANTERIOR'
                or saturday.get('source') == 'SEMANA_ANTERIOR'
            ):
                using_previous_draft = True

            weekday_planned = attendance_service.planned_minutes_from_expected(
                weekday
            )
            weekday_compensation = attendance_service.corrido_compensation_minutes(
                week_monday,
                weekday,
            )
            weekday_display = weekday_planned + weekday_compensation
            saturday_shift = saturday.get('shift') or 'MORNING'
            saturday_off = saturday_shift == 'OFF'

            employee_rows.append({
                'id': user.id,
                'username': user.username,
                'weekday': {
                    'layout': weekday.get('layout') or 'CORTADO',
                    'morning_in': weekday.get('morning_in') or '',
                    'morning_out': weekday.get('morning_out') or '',
                    'afternoon_in': weekday.get('afternoon_in') or '',
                    'afternoon_out': weekday.get('afternoon_out') or '',
                    'planned_time': attendance_service.fmt_minutes(
                        weekday_planned
                    ),
                    'display_time': attendance_service.fmt_minutes(
                        weekday_display
                    ),
                    'compensated': bool(weekday_compensation),
                },
                'saturday': {
                    'shift': saturday_shift,
                    'time_label': (
                        '-'
                        if saturday_off
                        else (
                            '15:55 → 21:00'
                            if saturday_shift == 'AFTERNOON'
                            else '07:55 → 13:00'
                        )
                    ),
                    'planned_time': '00:00' if saturday_off else '05:05',
                },
            })

        return render_template_string(
            WEEKLY_SCHEDULE_HTML,
            base_css=BASE_CSS,
            week_monday=week_monday,
            week_label=(
                f'{week_monday.strftime("%d/%m/%Y")} al '
                f'{(week_monday + timedelta(days=5)).strftime("%d/%m/%Y")}'
            ),
            prev_week=(week_monday - timedelta(days=7)).isoformat(),
            next_week=(week_monday + timedelta(days=7)).isoformat(),
            employee_rows=employee_rows,
            using_previous_draft=using_previous_draft,
            err=err,
            msg=msg,
        )

    @app.route('/asistencia', methods=['GET', 'POST'])
    @login_required
    def asistencia():
        day_obj, d = parse_day_param(request.args.get('d') or request.form.get('d'))
        active_employees = attendance_service.active_employee_names()
        # El selector operativo muestra sólo colaboradores activos.
        filter_employees = list(active_employees)
        err = None
        msg = None
        empf = request.args.get('emp') or 'ALL'
        novf = request.args.get('novf') or 'ALL'
        start_date, end_date = parse_range_params(request.args.get('start'), request.args.get('end'))
        start = start_date.isoformat()
        end = end_date.isoformat()
        hday = attendance_service.get_holiday_type(day_obj)

        if request.method == 'POST' and (request.form.get('action') or '').strip() == 'set_holiday':
            try:
                h = (request.form.get('hday') or '').strip().upper()
                if h not in ('', 'LABORABLE', 'MEDIO_DIA', 'NO_LABORABLE'):
                    h = ''
                previous_hday = (hday or '').upper().strip()
                attendance_service.set_holiday_type(day_obj, h)

                # Si se desmarca un feriado laborable de lunes a viernes,
                # restaura el patrón semanal base que había sido reemplazado
                # por el override Mañana/Tarde/OFF de ese día.
                if (
                    attendance_service.is_half_shift_holiday_type(previous_hday)
                    and not attendance_service.is_half_shift_holiday_type(h)
                    and day_obj.weekday() < 5
                ):
                    monday = attendance_service.week_monday(day_obj)
                    for user in attendance_service.collaborators(
                        include_inactive=False
                    ):
                        base = attendance_service.weekly_weekday_draft(
                            user,
                            monday,
                        )
                        attendance_service.upsert_weekly_schedule(
                            user.id,
                            day_obj,
                            base.get('layout') or 'CORTADO',
                            base.get('morning_in') or '',
                            base.get('morning_out') or '',
                            base.get('afternoon_in') or '',
                            base.get('afternoon_out') or '',
                        )

                db.session.commit()
                backup_caja_local_y_drive()
                msg = 'Feriado aplicado.'
                return redirect(url_for('asistencia', d=d, emp=empf, start=start, end=end, novf=novf))
            except Exception as ex:
                db.session.rollback()
                err = str(ex)


        if request.method == 'POST' and err is None and (request.form.get('action') or '').strip() == 'save_holiday_shifts':
            try:
                if not attendance_service.is_half_shift_holiday_type(attendance_service.get_holiday_type(day_obj)):
                    raise ValueError('El día no está marcado como feriado laborable.')

                for emp_name in active_employees:
                    key = attendance_service.emp_key(emp_name)
                    shift = (
                        request.form.get(f'{key}_holiday_shift')
                        or 'OFF'
                    ).strip().upper()
                    if shift not in ('OFF', 'MORNING', 'AFTERNOON'):
                        raise ValueError(f'Turno de feriado inválido para {emp_name}.')

                    attendance_service.upsert_laborable_holiday_schedule_for_employee(
                        emp_name,
                        day_obj,
                        shift,
                    )
                    expected_holiday = attendance_service.saturday_expected_for_shift(
                        shift
                    )

                    row = Attendance.query.filter_by(
                        day=day_obj,
                        employee=emp_name,
                    ).first()
                    if row is not None:
                        auto_mode = (row.mode or 'AUTO').upper() == 'AUTO'
                        if shift == 'MORNING':
                            if auto_mode:
                                row.morning_in = expected_holiday.get('morning_in') or None
                                row.morning_out = expected_holiday.get('morning_out') or None
                            row.afternoon_in = None
                            row.afternoon_out = None
                        elif shift == 'AFTERNOON':
                            if auto_mode:
                                row.afternoon_in = expected_holiday.get('afternoon_in') or None
                                row.afternoon_out = expected_holiday.get('afternoon_out') or None
                            row.morning_in = None
                            row.morning_out = None
                        else:
                            row.morning_in = None
                            row.morning_out = None
                            row.afternoon_in = None
                            row.afternoon_out = None

                db.session.commit()
                backup_caja_local_y_drive()
                return redirect(
                    url_for(
                        'asistencia',
                        d=d,
                        emp=empf,
                        start=start,
                        end=end,
                        novf=novf,
                    )
                )
            except Exception as ex:
                db.session.rollback()
                err = str(ex)

        if request.method == 'POST' and err is None and (request.form.get('action') or '').strip() == 'save_times':
            try:
                for emp_name in active_employees:
                    key = attendance_service.emp_key(emp_name)
                    row = Attendance.query.filter_by(day=day_obj, employee=emp_name).first()
                    if not row:
                        row = Attendance(day=day_obj, employee=emp_name, mode='AUTO')
                        db.session.add(row)
                        db.session.flush()

                    g = row.group_code or attendance_service.group_for_employee_on_day(emp_name, day_obj)
                    if g not in ('A', 'B'):
                        g = attendance_service.group_for_employee_on_day(emp_name, day_obj)
                    if not row.group_code:
                        row.group_code = g

                    exp = attendance_service.expected_times_for_employee(emp_name, day_obj, row)
                    vac = attendance_service.is_vacation(emp_name, day_obj) or (row.novelty == 'Vacaciones')
                    locked = bool(vac or row.novelty == 'Delivery')

                    def get_post_time(field_name: str) -> Optional[str]:
                        v = (request.form.get(field_name) or '').strip()
                        if v and not attendance_service.valid_time_str(v):
                            raise ValueError(f'Hora invalida en {emp_name}: {v}')
                        return v or None

                    mi_post = get_post_time(f'{key}_mi')
                    mo_post = get_post_time(f'{key}_mo')
                    ai_post = get_post_time(f'{key}_ai')
                    ao_post = get_post_time(f'{key}_ao')

                    if not locked:
                        layout = (
                            exp.get('layout')
                            or attendance_service.turn_layout(exp)
                        ).upper()
                        corrido_morning = bool(
                            exp.get('morning_in') or exp.get('morning_out')
                        )
                        corrido_afternoon = bool(
                            exp.get('afternoon_in') or exp.get('afternoon_out')
                        )

                        if layout == 'CORRIDO' and corrido_morning:
                            if (row.mode or 'AUTO').upper() == 'AUTO':
                                row.morning_in = mi_post or row.morning_in or exp.get('morning_in') or None
                                row.morning_out = mo_post or row.morning_out or exp.get('morning_out') or None
                            else:
                                row.morning_in = mi_post
                                row.morning_out = mo_post

                            # Limpia datos residuales de cuando la jornada era cortada.
                            row.afternoon_in = None
                            row.afternoon_out = None

                        elif layout == 'CORRIDO' and corrido_afternoon:
                            if (row.mode or 'AUTO').upper() == 'AUTO':
                                row.afternoon_in = ai_post or row.afternoon_in or exp.get('afternoon_in') or None
                                row.afternoon_out = ao_post or row.afternoon_out or exp.get('afternoon_out') or None
                            else:
                                row.afternoon_in = ai_post
                                row.afternoon_out = ao_post

                            row.morning_in = None
                            row.morning_out = None

                        elif (row.mode or 'AUTO').upper() == 'AUTO':
                            row.morning_in = mi_post or row.morning_in or exp.get('morning_in') or None
                            row.morning_out = mo_post or row.morning_out or exp.get('morning_out') or None
                            row.afternoon_in = ai_post or row.afternoon_in or exp.get('afternoon_in') or None
                            row.afternoon_out = ao_post or row.afternoon_out or exp.get('afternoon_out') or None
                        else:
                            row.morning_in = mi_post
                            row.morning_out = mo_post
                            row.afternoon_in = ai_post
                            row.afternoon_out = ao_post

                db.session.commit()
                backup_caja_local_y_drive()
                # "Ver" guarda primero lo tipeado y después abre el detalle,
                # así no se pierden las horas cargadas en la grilla.
                goto_detail = (request.form.get('goto_detail') or '').strip()
                if goto_detail in active_employees:
                    return redirect(url_for('attendance_detail', d=d, employee=goto_detail))
                return redirect(url_for('asistencia', d=d, emp=empf, start=start, end=end, novf=novf))
            except Exception as ex:
                db.session.rollback()
                err = str(ex)

        if (
            request.method == 'POST'
            and err is None
            and (request.form.get('action') or '').strip()
            not in ('save_times', 'set_holiday', 'save_holiday_shifts')
        ):
            try:
                for emp_name in active_employees:
                    key = attendance_service.emp_key(emp_name)
                    row = Attendance.query.filter_by(day=day_obj, employee=emp_name).first()
                    if not row:
                        row = Attendance(day=day_obj, employee=emp_name, mode='AUTO')
                        db.session.add(row)
                        db.session.flush()

                    mode = (request.form.get(f'{key}_mode') or 'AUTO').strip().upper()
                    if mode not in ('AUTO', 'MANUAL'):
                        mode = 'AUTO'
                    g = (request.form.get(f'{key}_group') or '').strip().upper()
                    if g not in ('A', 'B'):
                        g = attendance_service.group_for_employee_on_day(emp_name, day_obj)
                    row.mode = mode
                    row.group_code = g
                    exp = attendance_service.expected_times_for_employee(emp_name, day_obj, row)
                    vac = attendance_service.is_vacation(emp_name, day_obj)
                    nov = (request.form.get(f'{key}_nov') or '').strip()
                    if nov not in NOVELTY_ITEMS:
                        nov = ''
                    row.novelty = nov or None

                    def get_post_time(field_name: str) -> Optional[str]:
                        v = (request.form.get(field_name) or '').strip()
                        if v and not attendance_service.valid_time_str(v):
                            raise ValueError(f'Hora invalida en {emp_name}: {v}')
                        return v or None

                    mi_post = get_post_time(f'{key}_mi')
                    mo_post = get_post_time(f'{key}_mo')
                    ai_post = get_post_time(f'{key}_ai')
                    ao_post = get_post_time(f'{key}_ao')
                    if vac or nov == 'Vacaciones':
                        row.morning_in = exp.get('morning_in')
                        row.morning_out = exp.get('morning_out')
                        row.afternoon_in = exp.get('afternoon_in')
                        row.afternoon_out = exp.get('afternoon_out')
                    elif nov == 'Delivery':
                        row.morning_in = None
                        row.morning_out = None
                        row.afternoon_in = None
                        row.afternoon_out = None
                    else:
                        if mode == 'AUTO':
                            row.morning_in = mi_post or row.morning_in or exp.get('morning_in')
                            row.morning_out = mo_post or row.morning_out or exp.get('morning_out')
                            row.afternoon_in = ai_post or row.afternoon_in or exp.get('afternoon_in')
                            row.afternoon_out = ao_post or row.afternoon_out or exp.get('afternoon_out')
                        else:
                            row.morning_in = mi_post
                            row.morning_out = mo_post
                            row.afternoon_in = ai_post
                            row.afternoon_out = ao_post

                    novx = (request.form.get(f'{key}_novx') or '').strip()
                    if nov == 'Razones particulares':
                        requested = max(0, int(safe_int(novx) or 0))
                        row.novelty_minutes = attendance_service.validate_novelty_minutes(
                            emp_name, day_obj, nov, requested, attendance_id=row.id
                        )
                    elif nov == 'Enfermedad':
                        hours = max(0.0, float(safe_float(novx) or 0.0))
                        requested = int(round(hours * 60.0))
                        row.novelty_minutes = attendance_service.validate_novelty_minutes(
                            emp_name, day_obj, nov, requested, attendance_id=row.id
                        )
                    else:
                        row.novelty_minutes = 0
                    row.notes = (request.form.get(f'{key}_notes') or '').strip() or None
                    calc = attendance_service.compute_work_minutes_and_flags(row)
                    jornada_min = attendance_service.jornada_min_for_day(day_obj)
                    is_laborable_holiday = attendance_service.is_half_shift_holiday_type(
                        attendance_service.get_holiday_type(day_obj)
                    )
                    if (
                        not is_laborable_holiday
                        and not (vac or nov == 'Vacaciones' or nov == 'Inasistencia')
                    ):
                        if calc['total_worked_min'] < jornada_min and not (row.novelty or ''):
                            raise ValueError(f"{emp_name}: si trabajo menos de {attendance_service.fmt_minutes(jornada_min)} debe cargar Novedad.")
                        if calc['total_worked_min'] > jornada_min and not (row.notes and row.notes.strip()):
                            raise ValueError(f"{emp_name}: si trabajo mas de {attendance_service.fmt_minutes(jornada_min)} debe justificar en Notas.")
                    db.session.flush()
                    AttendanceConsumption.query.filter_by(attendance_id=row.id).delete()
                    qty = safe_int(request.form.get(f'{key}_cq')) or 0
                    qty = max(0, min(qty, MAX_CONSUMOS))
                    for i in range(1, qty + 1):
                        item = (request.form.get(f'{key}_ci{i}') or '').strip() or None
                        amount = safe_int(request.form.get(f'{key}_cm{i}'))
                        db.session.add(AttendanceConsumption(attendance_id=row.id, idx=i, item=item, amount=amount))

                db.session.commit()
                backup_caja_local_y_drive()
                msg = 'Guardado.'
                return redirect(url_for('asistencia', d=d, emp=empf, start=start, end=end, novf=novf))
            except Exception as ex:
                db.session.rollback()
                err = str(ex)

        hday = attendance_service.get_holiday_type(day_obj)
        holiday_shift_rows = []
        if attendance_service.is_half_shift_holiday_type(hday):
            for emp_name in active_employees:
                current_row = Attendance.query.filter_by(
                    day=day_obj,
                    employee=emp_name,
                ).first()
                holiday_shift_rows.append({
                    'employee': emp_name,
                    'key': attendance_service.emp_key(emp_name),
                    'shift': attendance_service.laborable_holiday_shift_for_employee(
                        emp_name,
                        day_obj,
                        current_row,
                    ),
                })

        rows = []
        auto_fix_commit = False
        day_marks = {}
        try:
            from models.attendance import AttendanceMark
            for m in AttendanceMark.query.filter_by(day=day_obj).all():
                day_marks[((m.employee or '').strip(), m.slot)] = m
        except Exception:  # noqa: BLE001 - sin tabla de marcas todavia
            db.session.rollback()
        for emp_name in active_employees:
            key = attendance_service.emp_key(emp_name)
            row = Attendance.query.filter_by(day=day_obj, employee=emp_name).first()
            if not row:
                row = Attendance(day=day_obj, employee=emp_name, mode='AUTO')
                db.session.add(row)
                db.session.flush()
                db.session.commit()
            g = row.group_code or attendance_service.group_for_employee_on_day(emp_name, day_obj)
            exp = attendance_service.expected_times_for_employee(emp_name, day_obj, row)
            if (row.mode or '').upper() == 'MANUAL':
                cons_cnt = AttendanceConsumption.query.filter_by(attendance_id=row.id).count()
                if (not (row.novelty or '').strip()) and (not (row.notes or '').strip()) and cons_cnt == 0:
                    def _eq(a_, b_):
                        return (a_ or '') == (b_ or '')
                    if (_eq(row.morning_in, exp.get('morning_in')) and _eq(row.morning_out, exp.get('morning_out')) and _eq(row.afternoon_in, exp.get('afternoon_in')) and _eq(row.afternoon_out, exp.get('afternoon_out'))):
                        row.mode = 'AUTO'
                        auto_fix_commit = True
            vac = attendance_service.is_vacation(emp_name, day_obj) or (row.novelty == 'Vacaciones')
            mi_preset = (row.mode or 'AUTO') == 'AUTO' and (row.morning_in is None) and not vac and bool(exp.get('morning_in'))
            mo_preset = (row.mode or 'AUTO') == 'AUTO' and (row.morning_out is None) and not vac and bool(exp.get('morning_out'))
            ai_preset = (row.mode or 'AUTO') == 'AUTO' and (row.afternoon_in is None) and not vac and bool(exp.get('afternoon_in'))
            ao_preset = (row.mode or 'AUTO') == 'AUTO' and (row.afternoon_out is None) and not vac and bool(exp.get('afternoon_out'))

            def show_time(v: Optional[str], default: str) -> str:
                if vac:
                    return default or ''
                if (row.mode or 'AUTO') == 'AUTO':
                    return v or (default or '')
                return v or ''

            mi = show_time(row.morning_in, exp['morning_in'])
            mo = show_time(row.morning_out, exp['morning_out'])
            ai = show_time(row.afternoon_in, exp['afternoon_in'])
            ao = show_time(row.afternoon_out, exp['afternoon_out'])
            mm = attendance_service.diff_minutes(mi, mo)
            ma = attendance_service.diff_minutes(ai, ao)
            cons_rows = AttendanceConsumption.query.filter_by(attendance_id=row.id).order_by(AttendanceConsumption.idx.asc()).all()
            calc = attendance_service.compute_work_minutes_and_flags(row)
            holiday_double = (
                (hday or '').upper().strip() == 'LABORABLE'
                and not vac
                and row.novelty not in ('Inasistencia', 'Delivery')
            )
            display_minutes = (
                int(calc.get('payable_min') or 0)
                if holiday_double
                else (
                    int(calc['total_worked_min'] or 0)
                    + int(calc.get('compensation_min') or 0)
                )
            )
            worked_time = attendance_service.fmt_minutes(display_minutes)
            compensated = bool(calc.get('compensation_min')) and not holiday_double
            warn_text = ' | '.join(calc['warnings']) if calc['warnings'] else ''
            layout = attendance_service.turn_layout(exp)
            is_off = layout == 'OFF'
            is_split = layout == 'CORTADO'
            single_period = 'morning' if (exp.get('morning_in') or exp.get('morning_out')) else 'afternoon'
            morning_tardy_min = attendance_service.segment_tardy_minutes(mi, exp.get('morning_in'))
            afternoon_tardy_min = attendance_service.segment_tardy_minutes(ai, exp.get('afternoon_in'))
            morning_early_exit_min = attendance_service.segment_early_exit_minutes(
                mo,
                exp.get('morning_out'),
            )
            afternoon_early_exit_min = attendance_service.segment_early_exit_minutes(
                ao,
                exp.get('afternoon_out'),
            )

            # Una novedad cargada justifica la tardanza o la salida:
            # las de dia completo borran el aviso y las de minutos
            # (Razones particulares, Enfermedad) descuentan sus minutos.
            _nov = (row.novelty or '').strip()
            if vac or _nov in FULL_DAY_NOVELTIES:
                morning_tardy_min = afternoon_tardy_min = 0
                morning_early_exit_min = afternoon_early_exit_min = 0
            elif _nov in MINUTE_NOVELTIES:
                (morning_tardy_min, morning_early_exit_min,
                 afternoon_tardy_min, afternoon_early_exit_min) = covered_by_novelty(
                    int(row.novelty_minutes or 0),
                    [morning_tardy_min, morning_early_exit_min,
                     afternoon_tardy_min, afternoon_early_exit_min],
                )

            morning_issues = []
            if morning_tardy_min:
                morning_issues.append(f'{morning_tardy_min} min tarde')
            if morning_early_exit_min:
                morning_issues.append(
                    f'Justificar salida ({morning_early_exit_min} min)'
                )

            afternoon_issues = []
            if afternoon_tardy_min:
                afternoon_issues.append(f'{afternoon_tardy_min} min tarde')
            if afternoon_early_exit_min:
                afternoon_issues.append(
                    f'Justificar salida ({afternoon_early_exit_min} min)'
                )

            specific_incident = bool(morning_issues or afternoon_issues)
            has_novelty = bool(vac or (row.novelty or '').strip())

            active_pairs = []
            if layout == 'CORTADO' or single_period == 'morning':
                active_pairs.extend([
                    (row.morning_in, exp.get('morning_in')),
                    (row.morning_out, exp.get('morning_out')),
                ])
            if layout == 'CORTADO' or single_period == 'afternoon':
                active_pairs.extend([
                    (row.afternoon_in, exp.get('afternoon_in')),
                    (row.afternoon_out, exp.get('afternoon_out')),
                ])

            has_real_mark = any(
                bool((real or '').strip())
                for real, _expected in active_pairs
            )
            schedule_differs = any(
                bool((real or '').strip())
                and (real or '') != (_expected or '')
                for real, _expected in active_pairs
            )

            # La alerta genérica depende del déficit/exceso de horas,
            # no de que las marcas difieran de las horas planificadas.
            # Los avisos específicos de tardanza/salida conservan su lógica.
            generic_schedule_note = bool(
                any(
                    str(w).startswith(('! Faltan horas:', '! Horas extra:'))
                    for w in calc['warnings']
                )
                and not specific_incident
                and not has_novelty
            )

            chip = ''
            chip_class = 'chip-rp'
            if vac:
                chip = 'VAC'
                chip_class = 'chip-vac'
            elif row.novelty == 'Razones particulares':
                chip = 'RP'
                chip_class = 'chip-rp'
            elif row.novelty == 'Curso':
                chip = 'Curso'
                chip_class = 'chip-curso'
            elif row.novelty == 'Delivery':
                chip = 'DEL'
                chip_class = 'chip-curso'
            novelty_ui = (row.novelty or '')
            if vac and novelty_ui != 'Vacaciones':
                novelty_ui = 'Vacaciones'
            rows.append({
                'employee': emp_name,
                'key': key,
                'group': g,
                'mode': (row.mode or 'AUTO'),
                'morning_in': mi,
                'morning_out': mo,
                'afternoon_in': ai,
                'afternoon_out': ao,
                'morning_time': attendance_service.fmt_minutes(mm),
                'afternoon_time': attendance_service.fmt_minutes(ma),
                'worked_time': worked_time,
                'compensated': compensated,
                'holiday_double': holiday_double,
                'generic_schedule_note': generic_schedule_note,
                'layout': layout,
                'is_off': is_off,
                'is_split': is_split,
                'single_period': single_period,
                'morning_tardy_min': morning_tardy_min,
                'afternoon_tardy_min': afternoon_tardy_min,
                'morning_early_exit_min': morning_early_exit_min,
                'afternoon_early_exit_min': afternoon_early_exit_min,
                'morning_issues': morning_issues,
                'afternoon_issues': afternoon_issues,
                'novelty': novelty_ui,
                'novelty_minutes': int(row.novelty_minutes or 0),
                'notes': row.notes or '',
                'cons_count': len(cons_rows),
                'cons': cons_rows,
                'is_vac': bool(vac),
                'lock_times': bool(vac or (row.novelty == 'Delivery')),
                'has_warning': bool(morning_issues or afternoon_issues or generic_schedule_note or any(str(w).startswith('! Excede') for w in calc['warnings'])),
                'warn_text': warn_text,
                'chip': chip,
                'chip_class': chip_class,
                'mo_plan': exp.get('morning_out') or '',
                'ao_plan': exp.get('afternoon_out') or '',
                'mo_src': _exit_source(day_marks.get((emp_name, 'morning_out')), row.morning_out, exp.get('morning_out'), mo_preset),
                'ao_src': _exit_source(day_marks.get((emp_name, 'afternoon_out')), row.afternoon_out, exp.get('afternoon_out'), ao_preset),
                'mi_plan': exp.get('morning_in') or '',
                'ai_plan': exp.get('afternoon_in') or '',
                'mi_src': _entry_source(day_marks.get((emp_name, 'morning_in')), row.morning_in, exp.get('morning_in'), mi_preset),
                'ai_src': _entry_source(day_marks.get((emp_name, 'afternoon_in')), row.afternoon_in, exp.get('afternoon_in'), ai_preset),
                'mi_preset': mi_preset,
                'mo_preset': mo_preset,
                'ai_preset': ai_preset,
                'ao_preset': ao_preset,
            })

        if auto_fix_commit:
            db.session.commit()
        backup_caja_local_y_drive()
        summary = attendance_service.attendance_summary_rows(start_date, end_date, empf, novf)
        sum_payable_min = 0
        sum_cons = 0
        for rr in summary:
            try:
                hh, mm = str(rr.get('payable', '0:0')).split(':')
                sum_payable_min += int(hh) * 60 + int(mm)
            except Exception:
                pass
            sum_cons += int(rr.get('cons_total') or 0)
        sum_hours_txt = attendance_service.fmt_minutes(sum_payable_min)

        # Recordatorio de lunes: siempre visible al abrir Asistencia ese día.
        # Se considera cargada la semana si cada colaborador activo tiene
        # su patrón confirmado (lunes a viernes y sábado).
        today = date.today()
        monday_reminder = today.weekday() == 0
        current_week = attendance_service.week_monday(today)
        weekly_loaded = False
        if monday_reminder:
            users = attendance_service.collaborators(include_inactive=False)
            weekly_loaded = bool(users) and all(
                all(
                    attendance_service.weekly_schedule_for_user_day(
                        user.id, current_week + timedelta(days=offset)
                    ) is not None
                    for offset in range(6)
                )
                for user in users
            )

        return render_template_string(
            ASISTENCIA_HTML,
            monday_reminder=monday_reminder,
            weekly_loaded=weekly_loaded,
            current_week=current_week.isoformat(),
            base_css=BASE_CSS,
            d=d,
            hday=hday,
            holiday_shift_rows=holiday_shift_rows,
            ga=GROUP_A, gb=GROUP_B,
            rows=rows,
            novelty_items=NOVELTY_ITEMS,
            maxc=MAX_CONSUMOS,
            err=err,
            msg=msg,
            employees=filter_employees,
            emp=empf,
            start=start,
            end=end,
            novf=novf,
            summary=summary,
            sum_hours_txt=sum_hours_txt,
            sum_cons_money=sum_cons,
        )

    @app.route('/asistencia/detalle', methods=['GET', 'POST'])
    @login_required
    def attendance_detail():
        day_obj, d = parse_day_param(request.args.get('d') or request.form.get('d'))
        emp_name = (request.args.get('employee') or request.form.get('employee') or '').strip()
        active_employees = attendance_service.active_employee_names()

        if emp_name not in active_employees:
            return redirect(url_for('asistencia', d=d))

        err = request.args.get('err')
        msg = request.args.get('msg')
        row = Attendance.query.filter_by(day=day_obj, employee=emp_name).first()
        if not row:
            row = Attendance(day=day_obj, employee=emp_name, mode='AUTO')
            db.session.add(row)
            db.session.flush()
            db.session.commit()

        if request.method == 'POST' and (request.form.get('action') or '') == 'save_real':
            try:
                exp_r = attendance_service.expected_times_for_employee(emp_name, day_obj, row)
                late_exit = []
                for field in REAL_FIELDS:
                    if not (exp_r.get(field) or ''):
                        continue
                    v = (request.form.get(f'real_{field}') or '').strip()
                    if v and not attendance_service.valid_time_str(v):
                        raise ValueError(f'Hora inválida: {v}')
                    if field.endswith('_out') and v and v > (exp_r.get(field) or ''):
                        late_exit.append(f"{REAL_LABELS[field]} {v}")
                    setattr(row, field, v or None)
                reason = (request.form.get('real_reason') or '').strip()[:150]
                if late_exit and not reason and not (row.notes or '').strip():
                    raise ValueError('Salió después de hora: escribí el motivo.')
                if reason:
                    old = (row.notes or '').strip()
                    extra = f"{', '.join(late_exit) + ': ' if late_exit else ''}{reason}"
                    row.notes = f"{old} | {extra}" if old else extra
                db.session.commit()
                backup_caja_local_y_drive()
                return redirect(url_for('attendance_detail', d=d, employee=emp_name, msg='Hora real guardada.'))
            except Exception as ex:
                db.session.rollback()
                err = str(ex)

        if request.method == 'POST' and (request.form.get('action') or '') != 'save_real':
            try:
                mode = (request.form.get('mode') or row.mode or 'AUTO').strip().upper()
                if mode not in ('AUTO', 'MANUAL'):
                    mode = 'AUTO'

                g = (request.form.get('group') or row.group_code or '').strip().upper()
                if g not in ('A', 'B'):
                    g = attendance_service.group_for_employee_on_day(emp_name, day_obj)

                novelty = (request.form.get('novelty') or '').strip()
                if novelty not in NOVELTY_ITEMS:
                    novelty = ''

                row.mode = mode
                row.group_code = g
                row.novelty = novelty or None

                novelty_value = (request.form.get('novelty_value') or '').strip()
                if novelty == 'Razones particulares':
                    requested = max(0, int(safe_int(novelty_value) or 0))
                    row.novelty_minutes = attendance_service.validate_novelty_minutes(
                        emp_name, day_obj, novelty, requested, attendance_id=row.id
                    )
                elif novelty == 'Enfermedad':
                    hours = max(0.0, float(safe_float(novelty_value) or 0.0))
                    requested = int(round(hours * 60.0))
                    row.novelty_minutes = attendance_service.validate_novelty_minutes(
                        emp_name, day_obj, novelty, requested, attendance_id=row.id
                    )
                elif novelty == 'Examen':
                    attendance_service.validate_exam(emp_name, day_obj, attendance_id=row.id)
                    row.novelty_minutes = 0
                else:
                    row.novelty_minutes = 0

                row.notes = (request.form.get('notes') or '').strip() or None

                exp = attendance_service.expected_times_for_employee(emp_name, day_obj, row)
                vac = attendance_service.is_vacation(emp_name, day_obj)

                if vac or novelty == 'Vacaciones':
                    row.morning_in = exp.get('morning_in') or None
                    row.morning_out = exp.get('morning_out') or None
                    row.afternoon_in = exp.get('afternoon_in') or None
                    row.afternoon_out = exp.get('afternoon_out') or None
                elif novelty == 'Delivery':
                    row.morning_in = None
                    row.morning_out = None
                    row.afternoon_in = None
                    row.afternoon_out = None

                db.session.flush()
                AttendanceConsumption.query.filter_by(attendance_id=row.id).delete()
                qty = safe_int(request.form.get('cons_count')) or 0
                qty = max(0, min(qty, MAX_CONSUMOS))

                for i in range(1, qty + 1):
                    item = (request.form.get(f'ci{i}') or '').strip() or None
                    amount = safe_int(request.form.get(f'cm{i}'))
                    if item is None and not amount:
                        continue
                    db.session.add(
                        AttendanceConsumption(
                            attendance_id=row.id,
                            idx=i,
                            item=item,
                            amount=amount,
                        )
                    )

                db.session.commit()
                backup_caja_local_y_drive()
                return redirect(url_for('asistencia', d=d))
            except Exception as ex:
                db.session.rollback()
                err = str(ex)

        g = row.group_code or attendance_service.group_for_employee_on_day(emp_name, day_obj)
        exp = attendance_service.expected_times_for_employee(emp_name, day_obj, row)
        calc = attendance_service.compute_work_minutes_and_flags(row)
        cons_rows = (
            AttendanceConsumption.query
            .filter_by(attendance_id=row.id)
            .order_by(AttendanceConsumption.idx.asc())
            .all()
        )

        novelty_value = ''
        if row.novelty == 'Razones particulares':
            novelty_value = str(int(row.novelty_minutes or 0))
        elif row.novelty == 'Enfermedad':
            novelty_value = str((int(row.novelty_minutes or 0)) / 60.0)

        rp_raw = attendance_service.novelty_balance(emp_name, day_obj, 'Razones particulares')
        sick_raw = attendance_service.novelty_balance(emp_name, day_obj, 'Enfermedad')
        rp_balance = {
            **rp_raw,
            'used_label': attendance_service.fmt_minutes(rp_raw['used_min']),
            'remaining_label': attendance_service.fmt_minutes(rp_raw['remaining_min']),
            'limit_label': attendance_service.fmt_minutes(rp_raw['limit_min']),
        }
        sick_balance = {
            **sick_raw,
            'used_label': attendance_service.fmt_minutes(sick_raw['used_min']),
            'remaining_label': attendance_service.fmt_minutes(sick_raw['remaining_min']),
            'limit_label': attendance_service.fmt_minutes(sick_raw['limit_min']),
        }

        try:
            from models.attendance import ScheduleTemplate
            tpls = [
                {'name': t.name, 'slots': [t.in1 or '', t.out1 or '', t.in2 or '', t.out2 or '']}
                for t in ScheduleTemplate.query.order_by(ScheduleTemplate.sort.asc(), ScheduleTemplate.id.asc()).all()
            ]
        except Exception:
            db.session.rollback()
            tpls = []
        mi_, mo_ = exp.get('morning_in') or '', exp.get('morning_out') or ''
        ai_, ao_ = exp.get('afternoon_in') or '', exp.get('afternoon_out') or ''
        if mi_ and ai_:
            day_slots = [mi_, mo_, ai_, ao_]
        elif mi_:
            day_slots = [mi_, mo_, '', '']
        else:
            day_slots = [ai_, ao_, '', '']

        real_rows = []
        try:
            from models.attendance import AttendanceMark
            marks = {m.slot: m for m in AttendanceMark.query.filter_by(day=day_obj, employee=emp_name).all()}
        except Exception:  # noqa: BLE001
            db.session.rollback()
            marks = {}
        for field in REAL_FIELDS:
            plan = exp.get(field) or ''
            if not plan:
                continue
            value = getattr(row, field, None) or ''
            src_fn = _exit_source if field.endswith('_out') else _entry_source
            real_rows.append({
                'field': field,
                'label': REAL_LABELS[field],
                'plan': plan,
                'value': value or plan,
                'src': src_fn(marks.get(field), value, plan, False),
            })

        return render_template_string(
            ATTENDANCE_DETAIL_HTML,
            base_css=BASE_CSS,
            msg=msg,
            real_rows=real_rows,
            day_slots=day_slots,
            schedule_templates=tpls,
            d=d,
            employee=emp_name,
            group=g,
            mode=(row.mode or 'AUTO'),
            layout=attendance_service.turn_layout(exp),
            exp=exp,
            worked_time=attendance_service.fmt_minutes(calc['total_worked_min']),
            early_exit_warning=detail_early_exit_warning(
                attendance_service, row, exp,
                vac=attendance_service.is_vacation(emp_name, day_obj),
            ),
            novelty=(row.novelty or ''),
            novelty_value=novelty_value,
            notes=(row.notes or ''),
            novelty_items=NOVELTY_ITEMS,
            cons_count=len(cons_rows),
            cons=cons_rows,
            maxc=MAX_CONSUMOS,
            rp_balance=rp_balance,
            sick_balance=sick_balance,
            err=err,
        )
