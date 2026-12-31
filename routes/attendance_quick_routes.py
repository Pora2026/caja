"""Rutas de carga rápida de asistencia (PC) y marcas desde el celular."""
from __future__ import annotations

from services.roles import can_manage_attendance as svc_can_manage, manager_required

import hmac
import json
import time
from datetime import date, timedelta

from urllib.parse import quote as url_quote

from flask import Response, session

from models.attendance import AttendanceReview, PayEstimate, PayProfile, PayRaise, PaySetting, ScheduleTemplate
from services.pay_estimate_service import compute_adjustment, fmt_hours, parse_hours

from services.attendance_quick_service import (
    HALF_DAY_DISCOUNT_MIN,
    TARDIES_PER_DISCOUNT,
    JUSTIFIED_NOVELTIES,
    fortnight_for,
    tardy_discount_days,
    qr_svg,
    qr_token,
    qr_token_valid,
    QUICK_CHOICES,
    SLOT_FIELDS,
    SLOT_LABELS,
    apply_quick_choice,
    can_mark,
    choose_slot,
    current_choice,
    detect_preset,
    local_now,
    PRESET_ORDER,
    preset_times,
    SCHEDULE_PRESETS,
    local_today,
    missing_entries,
    next_slot,
    plan_text,
    planned_slots,
    week_days,
    week_monday,
    _to_min,
)

DAY_NAMES = ["Lun", "Mar", "Mié", "Jue", "Vie", "Sáb", "Dom"]

WEEK_HTML = """
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>Asistencia - Semana</title>
{{ base_css|safe }}
<style>
  body{max-width:1400px;}
  .wk{width:100%;border-collapse:collapse;table-layout:fixed;}
  .wk th{position:sticky;top:0;background:#f4f4f4;z-index:1;padding:8px 6px;}
  .wk td{vertical-align:top;padding:6px;border:1px solid #e3e3e3;}
  .wk td.emp{width:120px;font-weight:700;}
  .plan{font-size:.78em;color:#666;margin-bottom:4px;}
  .st{font-size:.8em;margin-top:4px;}
  .st-pend{color:#9a5b00;font-weight:700;}
  .st-ok{color:#1d7a46;font-weight:700;}
  .st-warn{color:#b42318;font-weight:700;}
  .st-nov{color:#6b3fa0;font-weight:700;}
  .cell-off{background:#f7f7f7;color:#999;}
  .cell-future{background:#fafafa;}
  .cell-hol{background:#ffe3ec;}
  .cell-vac{background:#efe7fb;}
  .wk select{width:100%;}
  .legend{display:flex;gap:14px;flex-wrap:wrap;font-size:.85em;margin:8px 0;}
  .nav{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin:10px 0;}
  .tot{font-size:.85em;}
</style>
</head>
<body>
<div class="top">
  <div>
    <h2 style="margin:0;">Asistencia · Semana del {{ monday_txt }}</h2>
    <a class="back" href="{{ url_for('asistencia') }}">&larr; Volver a asistencia</a><div class="muted"><a href="{{ url_for('asistencia') }}">Vista por día</a>{% if can_manage %} · <a href="{{ url_for('attendance_weekly_schedule', week=monday) }}">Horarios semanales</a>{% endif %}</div>
  </div>
</div>

<div class="nav">
  <a class="btn" href="{{ url_for('attendance_week', week=prev_week) }}">&lt; Semana anterior</a>
  <a class="btn" href="{{ url_for('attendance_week', week=this_week) }}">Esta semana</a>
  <a class="btn" href="{{ url_for('attendance_week', week=next_week) }}">Semana siguiente &gt;</a>
  <a class="btn" href="{{ url_for('haberes_home') }}"><b>Liquidación de Haberes</b></a>
  <a class="btn" href="{{ url_for('attendance_qr_screen') }}">Pantalla QR</a>
</div>

{% if msg %}<div class="box" style="border-color:#7ad2a4;background:#dff5e6;"><b>{{msg}}</b></div>{% endif %}
{% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{err}}</div>{% endif %}

<div class="box">
  Cada día queda <b>según horario</b> salvo que elijas otra cosa. Cambiá solo las excepciones y tocá <b>Guardar semana</b>.
  Para tardanzas, razones particulares, enfermedad u horas distintas usá <b>Detalle</b>.
  {% if pending %}<div class="st-pend" style="margin-top:6px;">{{pending}} día(s) sin confirmar.</div>{% endif %}
</div>
{% if can_manage %}
<details class="box">
  <summary style="cursor:pointer;"><b>Confirmar de una vez los días anteriores sin cargar</b></summary>
  <form method="post" style="margin-top:8px;" onsubmit="return confirm('¿Confirmar según horario todos los días sin cargar de ese rango?');">
    <input type="hidden" name="action" value="confirm_past"><input type="hidden" name="week" value="{{ monday }}">
    Desde <input type="date" name="from" value="{{ past_from }}" required>
    hasta <input type="date" name="to" value="{{ past_to }}" required>
    <button class="btn" type="submit">Confirmar según horario</button>
    <div class="muted" style="margin-top:4px;">Solo toca los días <b>sin confirmar</b> con horario. No cambia marcas, novedades, vacaciones ni licencias.</div>
  </form>
</details>
{% endif %}

<div class="legend">
  <span class="st-pend">● Sin confirmar</span>
  <span class="st-ok">● Confirmado</span>
  <span class="st-nov">● Con novedad</span>
  <span class="st-warn">● Revisar: corregí la hora en Asistencia diaria, o tildá "Validar así" y Guardar semana</span>
  <span>📱 Marcas con QR o PIN</span>
  <span>✍ Cargado a mano (sin marca)</span>
</div>

<form method="post">
<input type="hidden" name="action" value="save_week">
<table class="wk">
  <tr>
    <th style="width:120px;">Empleado</th>
    {% for d in days %}<th>{{ d.label }}</th>{% endfor %}
    <th style="width:90px;">Horas</th>
  </tr>
  {% for e in grid %}
  <tr>
    <td class="emp">{{ e.employee }}</td>
    {% for c in e.cells %}
    <td class="{{ c.css }}">
      <div class="plan">{{ c.plan }}</div>
      {% if c.editable %}
        <select name="{{ c.field }}">
          {% if c.choice == 'KEEP' %}<option value="KEEP" selected>{{ c.novelty }} (detalle)</option>{% endif %}
          {% for value, label in choices %}
            <option value="{{value}}" {% if c.choice == value %}selected{% endif %}>{{label}}</option>
          {% endfor %}
        </select>
      {% endif %}
      <div class="st {{ c.st_css }}">{{ c.status }}{% if c.marks %} · 📱{{ c.marks }}{% endif %}</div>
      {% if c.needs_review and can_manage %}
        <label class="st" style="display:block;color:#b42318;"><input type="checkbox" name="{{ c.vfield }}" value="1"> Validar así</label>
      {% endif %}
      {% if c.show_detail %}<div class="st"><a href="{{ url_for('attendance_detail', d=c.day, employee=e.employee) }}">Detalle</a></div>{% endif %}
    </td>
    {% endfor %}
    <td class="tot"><b>{{ e.total }}</b>{% if e.pending %}<div class="st-pend">{{e.pending}} sin conf.</div>{% endif %}</td>
  </tr>
  {% endfor %}
</table>
<br>
<button class="btn" type="submit">Guardar semana</button>
</form>
</body>
</html>
"""

M_ATT_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Asistencia</title>
{{ mobile_css|safe }}
<style>
  .big{font-size:1.25em;padding:18px;width:100%;}
  .mk{display:flex;justify-content:space-between;padding:6px 0;border-bottom:1px solid #eee;}
  .clock{font-size:2.2em;font-weight:800;text-align:center;margin:8px 0;}
</style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <div class="title">Asistencia</div>
      <div class="sub">{{ u.username }} · {{ today_txt }}</div>

      {% if err %}<div class="err"><b>{{err}}</b></div>{% endif %}
      {% if msg %}<div class="ok"><b>{{msg}}</b></div>{% endif %}

      <div class="clock">{{ now_txt }}</div>
      <div class="muted" style="text-align:center;">Horario de hoy: <b>{{ plan }}</b></div>

      {% if not slots %}
        <div class="err" style="margin-top:12px;">Hoy no tenés horario cargado. Avisale al encargado.</div>
      {% elif next_slot and not qr_ok %}
        <div class="err" style="margin-top:12px;"><b>Para marcar {{ next_label }}, escaneá el QR de la PC del local con la cámara del celular.</b></div>
      {% elif next_slot %}
        <form method="post" style="margin-top:14px;">
          <input type="hidden" name="slot" value="{{ next_slot }}">
          {% if ask_reason %}
          <div style="margin-bottom:8px;"><b>Te quedaste más tiempo. ¿Por qué?</b></div>
          <input name="reason" maxlength="200" required placeholder="Motivo (ej: delivery, cierre de caja)" style="width:100%;font-size:18px;padding:10px;margin-bottom:10px;">
          {% endif %}
          <button class="btn big" type="submit">Marcar {{ next_label }}</button>
        </form>
      {% else %}
        <div class="ok" style="margin-top:12px;"><b>Jornada completa. ¡Gracias!</b></div>
      {% endif %}

      <div style="margin-top:14px;">
        <b>Marcas de hoy</b>
        {% for m in marks %}
          <div class="mk"><span>{{ m.label }}</span><b>{{ m.time }}</b></div>
        {% else %}
          <div class="muted">Todavía no marcaste.</div>
        {% endfor %}
      </div>

      <div class="grid" style="margin-top:14px;">
        <a class="btn2" href="{{ url_for('m_my_hours') }}">Mis horas de la semana</a>
        <a class="btn2" href="{{ url_for('m_menu') }}">Volver al menú</a>
      </div>
      <div class="muted" style="margin-top:10px;">Si te equivocaste, avisale al encargado para corregirlo.</div>
    </div>
  </div>
</body>
</html>
"""

QR_SCREEN_HTML = """
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Asistencia - QR</title>
<style>
  html,body{margin:0;height:100%;font-family:Arial,Helvetica,sans-serif;background:#fff;color:#222;}
  .wrap{display:flex;height:100%;align-items:center;justify-content:center;gap:60px;flex-wrap:wrap;padding:20px;box-sizing:border-box;}
  .qr{text-align:center;}
  .qr img{width:min(60vh,82vw,420px);height:min(60vh,82vw,420px);border:10px solid #fff;box-shadow:0 0 0 2px #ddd;}
  .clock{font-size:64px;font-weight:800;}
  .date{font-size:22px;color:#666;margin-bottom:18px;}
  .side{min-width:280px;}
  .msg{font-size:22px;padding:14px;border-radius:10px;margin-bottom:16px;}
  .ok{background:#dff5e6;border:2px solid #7ad2a4;}
  .err{background:#ffe6d6;border:2px solid #ffb866;}
  .off{display:none;color:#b42318;font-weight:700;margin-top:8px;}
  input{font-size:28px;width:160px;text-align:center;letter-spacing:8px;padding:8px;}
  button{font-size:22px;padding:10px 18px;margin-left:8px;cursor:pointer;}
  .hint{color:#666;font-size:16px;margin-top:6px;}
  .back{display:inline-block;margin:6px 0 4px;padding:8px 14px;font-size:16px;font-weight:700;border:1px solid #bbb;border-radius:8px;background:#f4f4f4;color:#222;text-decoration:none;}
</style>
</head>
<body>
<div class="wrap">
  <div class="qr">
    <img id="qr" src="{{ url_for('attendance_qr_svg') }}" alt="QR de asistencia">
    <div style="font-size:24px;margin-top:10px;"><b>Escaneá con el celular para marcar</b></div>
    <div id="off" class="off">Sin conexión. Marcá con tu PIN o avisale al encargado.</div>
    {% if test_link %}<div style="margin-top:8px;font-size:14px;">Prueba local: <a href="{{ test_link }}" target="_blank">abrir el enlace del QR</a> (vale 3 min)</div>{% endif %}
  </div>
  <div class="side">
    <div class="clock" id="clock">--:--</div>
    <div class="date" id="date"></div>
    {% if msg %}<div class="msg ok" id="flash">✔ {{ msg }}</div>{% endif %}
    {% if err %}<div class="msg err" id="flash">{{ err }}</div>{% endif %}
    <form method="post" action="{{ url_for('attendance_qr_pin') }}" autocomplete="off">
      <div><b>¿Sin celular? Marcá con tu PIN</b></div>
      <input name="pin" inputmode="numeric" pattern="[0-9]{4}" maxlength="4" placeholder="••••" required>
      <input name="reason" maxlength="200" placeholder="Motivo (solo si te quedaste mas tiempo)">
      <button type="submit">Marcar</button>
      <div class="hint">El sistema pone la hora. Si te equivocás, avisale al encargado.</div>
    </form>
  </div>
</div>
<script>
  var dias=["Domingo","Lunes","Martes","Miércoles","Jueves","Viernes","Sábado"];
  function tick(){
    var n=new Date();
    var p=function(v){return (v<10?"0":"")+v;};
    document.getElementById("clock").textContent=p(n.getHours())+":"+p(n.getMinutes());
    document.getElementById("date").textContent=dias[n.getDay()]+" "+p(n.getDate())+"/"+p(n.getMonth()+1)+"/"+n.getFullYear();
  }
  function refresh(){
    // Una sola descarga por ciclo: se muestra la imagen ya bajada (el SVG es no-store).
    fetch("{{ url_for('attendance_qr_svg') }}?t="+Date.now(),{cache:"no-store"})
      .then(function(r){if(!r.ok){throw new Error(r.status);}return r.blob();})
      .then(function(b){
        var el=document.getElementById("qr");
        var old=el.dataset.blob;
        el.src=URL.createObjectURL(b);el.dataset.blob=el.src;
        if(old){URL.revokeObjectURL(old);}
        document.getElementById("off").style.display="none";
      })
      .catch(function(){document.getElementById("off").style.display="block";});
  }
  tick(); setInterval(tick,1000); setInterval(refresh,30000);
  if(document.getElementById("flash")){setTimeout(function(){location.href="{{ url_for('attendance_qr_screen') }}";},6000);}
</script>
</body>
</html>
"""

PAY_VALUES_HTML = """
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Valor Hora / Aumentos</title>
{{ base_css|safe }}
<style>
  body{max-width:1100px;}
  .q{border-collapse:collapse;}
  .q th{background:#f4f4f4;padding:8px 6px;font-size:.9em;}
  .q td{padding:7px 6px;border-bottom:1px solid #e3e3e3;text-align:center;font-size:14px;}
  .q td.emp{text-align:left;}
  .legend{font-size:.85em;color:#555;margin:8px 0;}
</style>
</head>
<body>
{{ tabs|safe }}
<h2 style="margin:0;">Valor Hora / Aumentos</h2>
<div class="box" style="margin-top:18px;">
  <b>Valor hora</b>
  <div class="legend">$ x hs = valor base vigente × (1 + 1% por año de antigüedad) × 1,20 si es supervisor. Con fecha de ingreso, la antigüedad se calcula sola a la fecha de la quincena.
    <b>Supervisor</b> también da permiso para cambiar horarios, cargar la asistencia y ver el RRHH de todos.</div>
  <form method="post" action="{{ url_for('attendance_pay_settings') }}">
    <input type="hidden" name="fin" value="{{ end }}">
    Valor base inicial: <input name="base_rate" value="{{ base_rate }}" inputmode="decimal" style="width:90px;">
    <span class="legend">Vigente en esta quincena (con aumentos): <b>{{ base_now_txt }}</b></span>
    <table class="q" style="width:auto;margin-top:8px;">
      <tr><th>Empleado</th><th>Ingreso</th><th>Años (si no hay ingreso)</th><th>Supervisor</th><th>$ x hs</th></tr>
      {% for p in profiles %}
      <tr>
        <td class="emp">{{ p.name }}</td>
        <td><input type="date" name="hire_{{ p.id }}" value="{{ p.hire }}"></td>
        <td><input name="years_{{ p.id }}" value="{{ p.years }}" inputmode="numeric" style="width:60px;"></td>
        <td><input type="checkbox" name="sup_{{ p.id }}" value="1" {% if p.supervisor %}checked{% endif %}></td>
        <td>{{ p.rate_txt }}</td>
      </tr>
      {% endfor %}
    </table>
    <button class="btn" type="submit" style="margin-top:8px;">Guardar valores</button>
  </form>
  <div style="margin-top:14px;"><b>Aumentos</b>
    <div class="legend">Cada aumento sube el valor base desde su fecha. Las quincenas anteriores no cambian.</div>
    <table class="q" style="width:auto;margin-top:6px;">
      <tr><th>Desde</th><th>Aumento %</th><th></th></tr>
      {% for x in raises %}
      <tr><td>{{ x.date }}</td><td>{{ x.percent }} %</td>
        <td><form method="post" action="{{ url_for('attendance_pay_settings') }}" style="margin:0;">
          <input type="hidden" name="fin" value="{{ end }}"><input type="hidden" name="action" value="raise_del">
          <input type="hidden" name="raise_id" value="{{ x.id }}"><button class="btn" type="submit">Borrar</button></form></td></tr>
      {% endfor %}
      {% if not raises %}<tr><td colspan="3" class="legend">Todavía no hay aumentos cargados.</td></tr>{% endif %}
    </table>
    <form method="post" action="{{ url_for('attendance_pay_settings') }}" style="margin-top:6px;">
      <input type="hidden" name="fin" value="{{ end }}"><input type="hidden" name="action" value="raise_add">
      Desde <input type="date" name="raise_date" required>
      Aumento <input name="raise_pct" inputmode="decimal" style="width:60px;" required> %
      <button class="btn" type="submit">Agregar aumento</button>
    </form>
  </div>
</div>
</body>
</html>
"""

HABERES_HOME_HTML = """
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Liquidación de Haberes</title>
{{ base_css|safe }}
<style>
  body{max-width:900px;}
  .hb-cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:14px;margin-top:14px;}
  .hb-c{display:block;padding:18px;border-radius:14px;border:1px solid #ddd;background:#fff;color:#222;text-decoration:none;}
  .hb-c b{font-size:19px;display:block;margin-bottom:6px;}
  .hb-c span{color:#555;font-size:14px;}
  .hb-badge{background:#b42318;color:#fff;border-radius:10px;padding:1px 8px;font-size:13px;margin-left:6px;}
</style>
</head>
<body>
{{ tabs|safe }}
<h2 style="margin:0;">Liquidación de Haberes</h2>
<div class="hb-cards">
  <a class="hb-c" href="{{ url_for('attendance_fortnight', fin=end) }}"><b>Quincena</b><span>Horas, descuentos, neto y recibos PDF de cada uno.</span></a>
  <a class="hb-c" href="{{ url_for('attendance_liquidation', fin=end) }}"><b>Estimación de Horas{% if alerts %}<span class="hb-badge">{{ alerts }}</span>{% endif %}</b><span>Estimar días que faltan y controlar contra lo real.</span></a>
  <a class="hb-c" href="{{ url_for('attendance_pay_values', fin=end) }}"><b>Valor Hora / Aumentos</b><span>Valor base, antigüedad, supervisor y aumentos.</span></a>
</div>
</body>
</html>
"""

LIQ_HTML = """
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Liquidación de Haberes</title>
{{ base_css|safe }}
<style>
  body{max-width:1100px;margin:0 auto;padding:10px;}
  .lq-nav{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin:10px 0;}
  .lq-box{border-radius:10px;padding:10px 12px;margin:10px 0;border:1px solid #ddd;background:#fff;color:#222;}
  .lq-ok{border-color:#7ad2a4;background:#e7f6ec;color:#14532d;}
  .lq-bad{border-color:#e08b84;background:#fde8e6;color:#7a1d14;}
  .lq-warn{border-color:#e6b45b;background:#fff7e0;color:#5c3b00;}
  .lq-emp{border:1px solid #ddd;border-radius:10px;margin:8px 0;background:#fff;color:#222;}
  .lq-emp summary{padding:10px 12px;font-weight:700;cursor:pointer;}
  .lq-days{display:grid;grid-template-columns:repeat(auto-fill,minmax(105px,1fr));gap:8px;padding:0 12px 12px;}
  .lq-day{border:1px solid #e3e3e3;border-radius:8px;padding:6px;font-size:13px;}
  .lq-day b{display:block;margin-bottom:4px;}
  .lq-day input{width:100%;box-sizing:border-box;font-size:16px;padding:6px;}
  .lq-day small{color:#666;}
  .lq-real{background:#f2f2f2;color:#555;}
  .lq-scroll{overflow-x:auto;}
  .lq-t{border-collapse:collapse;width:100%;background:#fff;color:#222;font-size:14px;}
  .lq-t th,.lq-t td{padding:6px 8px;border-bottom:1px solid #e3e3e3;text-align:left;white-space:nowrap;}
  .lq-t tr.alert td{background:#fde8e6;}
  .lq-t tr.wait td{color:#888;}
  .lq-t tr.done td{color:#666;}
  .lq-btn{display:inline-block;padding:10px 14px;font-size:16px;font-weight:700;border-radius:8px;border:1px solid #5a2ca0;background:#5a2ca0;color:#fff;text-decoration:none;cursor:pointer;}
  .lq-btn2{background:#f4f4f4;color:#222;border-color:#bbb;}
  .lq-leg{font-size:13px;color:#555;margin:6px 0;}
</style>
</head>
<body>
<h2 style="margin:0;">Liquidación de Haberes</h2>
{% if tabs %}{{ tabs|safe }}{% else %}<a class="lq-btn lq-btn2" style="margin-top:8px;" href="{{ urls.back }}">&larr; Volver</a>{% endif %}
<div class="lq-nav">
  <a class="lq-btn lq-btn2" href="{{ urls.prev }}">&lt;</a>
  <b>Quincena del {{ start_txt }} al {{ end_txt }}</b>
  <a class="lq-btn lq-btn2" href="{{ urls.next }}">&gt;</a>
</div>

{% if msg %}<div class="lq-box lq-ok">{{ msg }}</div>{% endif %}
{% if err %}<div class="lq-box lq-bad">{{ err }}</div>{% endif %}
{% if alerts %}<div class="lq-box lq-warn"><b>Hay {{ alerts|length }} diferencia(s) para ajustar.</b> Mirá la tabla de control más abajo.</div>{% endif %}

<h3>1. Estimar horas de los días que faltan</h3>
<div class="lq-leg">Escribí la cantidad de horas, por ejemplo <b>9:10</b> o <b>5:05</b>. Vacío = sin estimar. La quincena paga lo estimado. Los consumos de esos días se descuentan después, en el ajuste.</div>
<form method="post" action="{{ urls.save }}">
  {% for r in grid %}
  <details class="lq-emp" {% if r.n_est %}open{% endif %}>
    <summary>{{ r.employee }}{% if r.n_est %} <small>({{ r.n_est }} estimado(s))</small>{% endif %}</summary>
    <div class="lq-days">
      {% for c in r.cells %}
      <div class="lq-day {% if c.state == 'real' %}lq-real{% endif %}">
        <b>{{ c.label }}</b>
        {% if c.state == 'edit' %}<input name="{{ c.key }}" value="{{ c.value }}" placeholder="{{ c.plan or 'h:mm' }}" autocomplete="off">
        {% elif c.state == 'locked' %}{{ c.value }} <small>saldado</small>
        {% else %}{{ c.real }} <small>real</small>{% endif %}
      </div>
      {% endfor %}
    </div>
  </details>
  {% endfor %}
  <button class="lq-btn" type="submit" style="margin-top:8px;">Guardar estimaciones</button>
</form>

<h3>2. Control: estimado contra real</h3>
<div class="lq-leg">Avisa si la diferencia es de 5 minutos o más, o si hubo consumos. Un monto positivo se le debe al colaborador; uno negativo, lo debe él.</div>
{% if control %}
<div class="lq-scroll"><table class="lq-t">
  <tr><th>Colaborador</th><th>Día</th><th>Estimado</th><th>Real</th><th>Dif.</th><th>Consumos</th><th>Ajuste</th><th>Estado</th><th></th></tr>
  {% for c in control %}
  <tr class="{{ c.state }}">
    <td>{{ c.employee }}</td><td>{{ c.day_txt }}</td><td>{{ c.est_txt }}</td>
    {% if c.ready %}<td>{{ c.real_txt }}</td><td>{{ c.diff_txt }}</td>
      <td>{% if c.cons_items %}<details><summary>{{ c.cons_txt }}</summary>{% for i in c.cons_items %}{{ i.item }}: {{ i.amount }}<br>{% endfor %}</details>{% else %}-{% endif %}</td>
      <td><b>{{ c.amount_txt }}</b></td>
    {% else %}<td>-</td><td>-</td><td>-</td><td>-</td>{% endif %}
    <td>{{ c.state_txt }}</td>
    <td>{% if c.ready and c.state == 'alert' %}
      <form method="post" action="{{ urls.settle }}" style="margin:0;"><input type="hidden" name="id" value="{{ c.id }}"><input type="hidden" name="action" value="settle"><button class="lq-btn lq-btn2" type="submit">Saldar ahora</button></form>
      {% elif c.ready and c.status == 'SETTLED' %}
      <form method="post" action="{{ urls.settle }}" style="margin:0;"><input type="hidden" name="id" value="{{ c.id }}"><input type="hidden" name="action" value="reopen"><button class="lq-btn lq-btn2" type="submit">Pasar a la próxima quincena</button></form>
      {% endif %}</td>
  </tr>
  {% endfor %}
</table></div>
{% else %}
<div class="lq-box">Todavía no hay horas estimadas.</div>
{% endif %}
</body>
</html>
"""

FORTNIGHT_HTML = """
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>Asistencia - Quincena</title>
{{ base_css|safe }}
<style>
  body{max-width:1400px;}
  .q{width:100%;border-collapse:collapse;}
  .q th{position:sticky;top:0;background:#f4f4f4;z-index:1;padding:8px 6px;font-size:.9em;}
  .q td{padding:7px 6px;border-bottom:1px solid #e3e3e3;text-align:center;font-size:14px;white-space:nowrap;}
  .q td.emp{text-align:left;}
  .pay{background:#f3efff;}
  .bad{color:#b42318;}
  .pend{color:#9a5b00;}
  .pendbox{border-color:#e6b45b;background:#fff7e0;color:#5c3b00;}
  .pendbox ul{margin:6px 0 0 18px;padding:0;}
  .off{color:#888;text-decoration:line-through;}
  .q td.c-est,.q th.c-est{background:#e8f3ff!important;}
  .q td.c-tar,.q th.c-tar{background:#fdeceb!important;}
  .q td.c-lic,.q th.c-lic{background:#f3efff!important;}
  .q td.c-hol,.q th.c-hol{background:#fff0f4!important;}
  .q td.c-mon,.q th.c-mon{background:#eef7ee!important;}
  .q td.c-con,.q th.c-con{background:#fff7e0!important;}
  .q td.c-net,.q th.c-net{background:#d9f0e0!important;font-weight:700;}
  .q td.c-wrk,.q th.c-wrk{background:#e7f6ec!important;}
  .q .cl{display:block;font-size:11px;white-space:normal;text-align:left;line-height:1.3;}
  .q .cl.adv{color:#b54708;font-weight:700;} .q .cl.con{color:#6b4e00;}
  .q td .sub{display:block;font-size:11px;color:#6b3fa0;white-space:normal;}
  .q details summary{cursor:pointer;}
  .q details table{margin-top:4px;font-size:12px;border-collapse:collapse;}
  .q details td{padding:2px 6px;border:0;text-align:left;}
  .nav{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin:10px 0;}
  .legend{font-size:.85em;color:#555;margin:8px 0;}
  .qc{width:100%;border-collapse:separate;border-spacing:4px;table-layout:fixed;margin:6px 0 10px;}
  .qc th{font-size:12px;color:#555;text-align:center;}
  .qc td{border:1px solid #ddd;border-radius:6px;padding:4px;vertical-align:top;height:74px;font-size:12px;text-align:center;white-space:normal;background:#fff;}
  .qc .h{font-size:15px;font-weight:700;}
  .qc .s{font-size:11px;color:#444;}
  .qk{display:inline-block;padding:2px 8px;border-radius:6px;margin:2px 6px 2px 0;font-size:12px;border:1px solid #ddd;}
  .k-ok{background:#e7f6ec!important;} .k-tardy{background:#fde8e6!important;} .k-lic{background:#efe7fb!important;}
  .k-hol{background:#ffe3ec!important;} .k-abs{background:#f4d6d2!important;} .k-pend{background:#fff4d6!important;}
  .k-off{background:#f2f2f2!important;color:#888;} .k-future{background:#fff;} .k-est{background:#e0f0ff!important;}
  .back{display:inline-block;margin:6px 0 4px;padding:8px 14px;font-size:16px;font-weight:700;border:1px solid #bbb;border-radius:8px;background:#f4f4f4;color:#222;text-decoration:none;}
</style>
</head>
<body>
{% if is_admin %}{{ tabs|safe }}{% endif %}
<div class="top">
  <div>
    <h2 style="margin:0;">Quincena del {{ start_txt }} al {{ end_txt }} · pago sábado {{ end_txt }}</h2>
    {% if not is_admin %}<a class="back" href="{{ url_for('asistencia') }}">&larr; Volver a asistencia</a>{% endif %}
    <div class="muted"><a href="{{ url_for('attendance_week', week=start) }}">Carga semanal</a></div>
  </div>
</div>
<div class="nav">
  <a class="btn" href="{{ url_for('attendance_fortnight', fin=prev_end) }}">&lt; Quincena anterior</a>
  <a class="btn" href="{{ url_for('attendance_fortnight') }}">Actual</a>
  <a class="btn" href="{{ url_for('attendance_fortnight', fin=next_end) }}">Quincena siguiente &gt;</a>
</div>
{% if is_admin and rows %}<div style="margin:6px 0;"><a class="btn" href="{{ url_for('attendance_payslips_zip', fin=end) }}">Descargar todos los recibos (ZIP)</a>
  <span class="legend">Un PDF por persona, con el detalle de horas, licencias y consumos.</span></div>{% endif %}
{% if pending_total %}<div class="box pendbox">
  <b>Hay {{ pending_total }} día(s) sin confirmar.</b> Son días ya pasados sin marcas ni carga, así que todavía no se pagan.
  <ul>{% for r in rows if r.pending_days %}<li>{{ r.employee }}: {{ r.pending_days|join(', ') }}</li>{% endfor %}</ul>
  <div style="margin-top:6px;">Cómo se confirman: abrí la <a href="{{ url_for('attendance_week', week=start) }}"><b>Carga semanal</b></a>,
  elegí en cada día "Según horario" (o la novedad que corresponda) y tocá <b>Guardar semana</b>.</div>
</div>{% endif %}
<table class="q">
  <tr>
    <th>Empleado</th><th>Días trab.</th><th>Hs planificadas</th><th class="c-est">Hs estimadas</th><th class="c-wrk">Hs trabajadas</th>
    <th class="c-tar">Desc. tardanzas</th><th>Hs a pagar</th>
    <th class="c-lic">Licencias / Vacac. / Inasist.</th><th class="c-hol">Feriados</th>
    <th class="c-mon">$ x hs</th><th class="c-mon">Bruto</th><th class="c-con">Consumos / adelantos</th><th class="c-net">Neto</th><th>Recibo</th>
  </tr>
  {% for r in rows %}
  <tr class="{{ 'row-lic' if r.on_leave else '' }}">
    <td class="emp">{{ r.employee }}</td>
    <td>{{ r.days_worked }}</td>
    <td>{{ r.planned }}</td>
    <td class="c-est {{ '' if r.est_txt != '00:00' else 'muted' }}">{{ r.est_txt }}</td>
    <td class="c-wrk">{{ r.payable }}</td>
    <td class="c-tar">{% if r.discount_due %}
      <b class="{{ 'bad' if r.discount_on else 'off' }}" style="font-size:16px;">-{{ r.discount_amount_txt }}</b>
      <span class="sub">{{ r.tardy_txt }}</span>
      {% if is_admin %}<form method="post" action="{{ url_for('attendance_pay_settings') }}" style="margin:0;">
        <input type="hidden" name="fin" value="{{ end }}"><input type="hidden" name="action" value="disc_toggle">
        <input type="hidden" name="uid" value="{{ r.uid }}">
        <label style="font-size:12px;"><input type="checkbox" onchange="this.form.submit()" {% if r.discount_on %}checked{% endif %}> aplicar</label>
      </form>{% elif not r.discount_on %}<div style="font-size:12px;">no se aplica</div>{% endif %}
    {% elif r.tardies %}-<span class="sub" style="color:#b42318;">{{ r.tardy_txt }}</span>
    {% else %}-{% endif %}</td>
    <td class="pay">{{ r.to_pay }}</td>
    <td class="c-lic">{% if r.lic_all|length > 1 %}<details><summary><b>{{ r.lic_big }}</b> <span class="sub" style="display:inline;">{{ r.lic_all|length }} conceptos</span></summary>
      {% for l in r.lic_all %}<span class="sub" style="color:#333;">{{ l.value }} · {{ l.label }}</span>{% endfor %}</details>
    {% elif r.lic_all %}<b style="font-size:15px;">{{ r.lic_all[0].value }}</b><span class="sub">{{ r.lic_all[0].label }}</span>
    {% else %}-{% endif %}</td>
    <td class="c-hol">{% if r.hol_lines %}{% for l in r.hol_lines %}<span class="sub" style="color:#333;font-size:13px;">{{ l.value }}</span><span class="sub">{{ l.label }}</span>{% endfor %}{% else %}-{% endif %}</td>
    <td class="c-mon">{{ r.rate_txt }}</td>
    <td class="c-mon">{{ r.gross|money }}</td>
    <td class="c-con">{% if r.cons_items %}<details><summary><b>{{ r.consumptions|money }}</b>{% for c in r.cons_items[:3] %}{% if 'adelanto' in c.item|lower %}<span class="cl adv">Adelanto {{ c.amount|money }}</span>{% else %}<span class="cl con">{{ c.item }} &middot; {{ c.amount|money }}</span>{% endif %}{% endfor %}{% if r.cons_items|length > 3 %}<span class="cl">+{{ r.cons_items|length - 3 }} m&aacute;s</span>{% endif %}</summary>
      <table>{% for c in r.cons_items %}<tr><td>{{ c.day }}</td><td>{{ c.item }}</td><td>{{ c.amount|money }}</td></tr>{% endfor %}</table>
    </details>{% else %}{{ r.consumptions|money }}{% endif %}</td>
    <td class="c-net">{{ r.net|money }}{% if r.adjust %}<span class="sub">incluye ajuste {{ r.adjust_txt }}</span>{% endif %}{% if r.est_days %}<span class="sub">{{ r.est_days }} d. estimado(s)</span>{% endif %}</td>
    <td><a href="{{ url_for('attendance_payslip', fin=end, uid=r.uid) }}">PDF</a></td>
  </tr>
  {% endfor %}
</table>
<h3 style="margin:22px 0 4px;">Quincena de cada uno</h3>
<div class="legend">
  <span class="qk k-ok">Trabajado</span><span class="qk k-tardy">Llegó tarde</span><span class="qk k-lic">Licencia o vacaciones</span>
  <span class="qk k-abs">Inasistencia</span><span class="qk k-hol">Feriado</span><span class="qk k-est">Estimado</span>
  <span class="qk k-pend">Sin confirmar</span><span class="qk k-off">Franco</span>
</div>
{% for r in rows %}
<details class="box" open style="margin:8px 0;">
  <summary><b>{{ r.employee }}</b> <span class="muted">· {{ r.to_pay }} a pagar · neto {{ r.net|money }}</span></summary>
  <table class="qc">
    <tr><th>Lun</th><th>Mar</th><th>Mié</th><th>Jue</th><th>Vie</th><th>Sáb</th></tr>
    {% for wk in r.calendar|batch(6) %}<tr>{% for c in wk %}
      <td class="k-{{ c.kind or 'future' }}"><b>{{ c.date.strftime('%d/%m') }}</b>
        {% if c.hours %}<div class="h">{{ c.hours }}</div>{% endif %}
        {% if c.times %}<div class="s" style="color:#666;">{{ c.times }}</div>{% endif %}
        {% for t in c.tags %}<div class="s">{{ t }}</div>{% endfor %}</td>
    {% endfor %}</tr>{% endfor %}
  </table>
</details>
{% endfor %}
<div class="legend">
  <b>Desc. tardanzas</b>: con 3 tardanzas o más en la quincena se descuenta ½ día (4:35) por cada 3. El admin puede destildar "aplicar" para no descontarlo esa quincena.
  <b>Hs a pagar</b> = Hs trabajadas − descuento por tardanzas.
  <b>Feriados</b>: "Paga x2" se trabaja y paga doble; "Feriado común" es medio turno y paga normal; "Cerrado" no se trabaja y paga la jornada del horario de ese día, sin confirmar nada.
  Las tardanzas cuentan desde la hora planificada + 5 min; una tardanza justificada con RP no cuenta.
  Las horas de más se pagan solo si están justificadas.
  <b>Bruto</b> = Hs a pagar × $ x hs. <b>Neto</b> = Bruto - consumos - adelantos (los adelantos se cargan como consumo).
</div>
</body>
</html>
"""

M_FORTNIGHT_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Mi quincena</title>
{{ mobile_css|safe }}
<style>.dr{padding:7px 0;border-bottom:1px solid #eee;} .dr .h{float:right;font-weight:800;}</style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <div class="title">Mi quincena</div>
      <div class="sub">{{ start_txt }} al {{ end_txt }} · pago sábado {{ end_txt }}</div>
      <div class="grid" style="grid-template-columns:1fr 1fr;margin:8px 0;">
        <a class="btn2" href="{{ url_for('m_my_fortnight', fin=prev_end) }}">&lt; Anterior</a>
        <a class="btn2" href="{{ url_for('m_my_fortnight', fin=next_end) }}">Siguiente &gt;</a>
      </div>
      {% for r in rows %}
        <div class="dr">Días trabajados <span class="h">{{ r.days_worked }}</span></div>
        <div class="dr">Horas a pagar <span class="h">{{ r.to_pay }}</span></div>
        <div class="dr">Tardanzas <span class="h">{{ r.tardies }}</span></div>
        <div class="dr">Descuento por tardanzas <span class="h">{{ r.discount_txt }}</span></div>
        <div class="dr">Vacaciones (días) <span class="h">{{ r.vacation }}</span></div>
        <div class="dr">Licencia paga (días) <span class="h">{{ r.leave }}</span></div>
        <div class="dr">Inasistencias <span class="h">{{ r.absences }}</span></div>
        <div class="dr">Valor hora <span class="h">{{ r.rate_txt }}</span></div>
        <div class="dr">Bruto <span class="h">{{ r.gross|money }}</span></div>
        <div class="dr">Consumos y adelantos <span class="h">{{ r.consumptions|money }}</span></div>
        {% if r.adjust %}<div class="dr">Ajuste quincena anterior <span class="h">{{ r.adjust_txt }}</span></div>{% endif %}
<div class="dr"><b>Neto</b> <span class="h">{{ r.net|money }}</span></div>
        <a class="btn2" style="margin-top:10px;" href="{{ url_for('m_my_payslip', fin=end) }}">Descargar mi recibo (PDF)</a>
        {% if r.pending %}<div class="muted" style="margin-top:6px;">{{ r.pending }} día(s) sin confirmar todavía.</div>{% endif %}
      {% endfor %}
      <div class="muted" style="margin-top:8px;">Es un cálculo previo. El encargado confirma el pago.</div>
      <div class="grid" style="margin-top:14px;">
        <a class="btn2" href="{{ url_for('m_my_hours') }}">Mis horas de la semana</a>
        <a class="btn2" href="{{ url_for('m_menu') }}">Volver al menú</a>
      </div>
    </div>
  </div>
</body>
</html>
"""

M_HOURS_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Mis horas</title>
{{ mobile_css|safe }}
<style>.dr{padding:8px 0;border-bottom:1px solid #eee;} .dr .h{float:right;font-weight:800;}</style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <div class="title">Mis horas</div>
      <div class="sub">Semana del {{ monday_txt }}</div>
      <div class="grid" style="grid-template-columns:1fr 1fr;margin:8px 0;">
        <a class="btn2" href="{{ url_for('m_my_hours', week=prev_week) }}">&lt; Anterior</a>
        <a class="btn2" href="{{ url_for('m_my_hours', week=next_week) }}">Siguiente &gt;</a>
      </div>
      {% for r in rows %}
        <div class="dr">
          <b>{{ r.label }}</b> <span class="h">{{ r.hours }}</span>
          <div class="muted">Previsto: {{ r.plan }}{% if r.marks %} · Marcado: {{ r.marks }}{% endif %}</div>
          {% if r.novelty %}<div class="muted">Novedad: {{ r.novelty }}</div>{% endif %}
        </div>
      {% endfor %}
      <div style="margin-top:10px;"><b>Total confirmado: {{ total }}</b></div>
      <div class="muted">Las horas se confirman cuando el encargado cierra la semana.</div>
      <div class="grid" style="margin-top:14px;">
        <a class="btn2" href="{{ url_for('m_attendance') }}">Marcar asistencia</a>
        <a class="btn2" href="{{ url_for('m_menu') }}">Volver al menú</a>
      </div>
    </div>
  </div>
</body>
</html>
"""


SCHEDULE_HTML = """
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>Horarios semanales</title>
{{ base_css|safe }}
<style>
  body{max-width:1500px;}
  .sch{width:100%;border-collapse:collapse;table-layout:fixed;}
  .sch th{position:sticky;top:0;background:#f4f4f4;z-index:1;padding:8px 6px;}
  .sch td{vertical-align:top;padding:6px;border:1px solid #e3e3e3;}
  .sch td.emp{width:150px;}
  .sch select{width:100%;font-size:.9em;}
  .t{display:flex;gap:2px;align-items:center;margin-top:3px;font-size:.8em;color:#555;}
  .t span{width:18px;}
  .t input{width:50%;min-width:0;font-size:.95em;}
  .times{font-size:.78em;color:#555;margin-top:4px;}
  .hol{background:#ffe3ec;}
  .draft{color:#9a5b00;font-weight:700;}
  .nav{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin:10px 0;}
  .copy{margin-top:6px;font-size:.8em;padding:4px 6px;cursor:pointer;}
  .back{display:inline-block;margin:6px 0 4px;padding:8px 14px;font-size:16px;font-weight:700;border:1px solid #bbb;border-radius:8px;background:#f4f4f4;color:#222;text-decoration:none;}
  .tpl{border-collapse:collapse;margin-top:8px;}
  .tpl td,.tpl th{border:1px solid #e3e3e3;padding:6px 8px;text-align:left;}
  .tpl input[type=time]{width:110px;}
</style>
</head>
<body>
<div class="top">
  <div>
    <h2 style="margin:0;">Horarios · Semana del {{ week_label }}</h2>
    <a class="back" href="{{ url_for('asistencia') }}">&larr; Volver a asistencia</a><div class="muted"><a href="{{ url_for('attendance_week', week=monday) }}">Carga semanal</a></div>
  </div>
</div>
<div class="nav">
  <a class="btn" href="{{ url_for('attendance_weekly_schedule', week=prev_week) }}">&lt; Semana anterior</a>
  <a class="btn" href="{{ url_for('attendance_weekly_schedule', week=this_week) }}">Esta semana</a>
  <a class="btn" href="{{ url_for('attendance_weekly_schedule', week=next_week) }}">Semana siguiente &gt;</a>
</div>
{% if msg %}<div class="box" style="border-color:#7ad2a4;background:#dff5e6;"><b>{{msg}}</b></div>{% endif %}
{% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{err}}</div>{% endif %}
{% if has_draft %}<div class="box draft">Hay días sin guardar: se muestran los de la semana anterior. Revisalos y tocá Guardar semana.</div>{% endif %}

<div class="box">
  Elegí el horario de cada día. Las horas se completan solas y las podés cambiar a mano.
  <b>Copiar lunes a la semana</b> repite el lunes de esa persona de martes a sábado.
  <b>1</b> = primer turno, <b>2</b> = segundo turno (vacío si es corrido). Los feriados se cargan desde la vista por día.
</div>

<form method="post" id="schform">
<input type="hidden" name="week" value="{{ monday }}">
<table class="sch">
  <tr>
    <th style="width:150px;">Empleado</th>
    {% for d in days %}<th class="{{ 'hol' if d.holiday else '' }}">{{ d.label }}{% if d.holiday %}<div class="muted">{{ d.holiday }}</div>{% endif %}</th>{% endfor %}
    <th style="width:70px;">Horas</th>
  </tr>
  {% for e in rows %}
  <tr data-emp="{{ e.id }}">
    <td class="emp"><b>{{ e.username }}</b><br>
      <button type="button" class="copy" onclick="copyMonday(this)">Copiar lunes a la semana</button>
    </td>
    {% for c in e.cells %}
    <td class="cell {{ 'hol' if c.holiday else '' }}">
      <select name="p_{{ e.id }}_{{ c.day }}" class="pick" onchange="pick(this)">
        {% for t in templates %}
          <option value="{{ t.id }}" {% if c.code == t.id|string %}selected{% endif %}>{{ t.name }}</option>
        {% endfor %}
        <option value="FRANCO" {% if c.code == 'FRANCO' %}selected{% endif %}>Franco</option>
        <option value="CUSTOM" {% if c.code == 'CUSTOM' %}selected{% endif %}>A mano</option>
      </select>
      <div class="t"><span>1</span><input type="time" name="i1_{{ e.id }}_{{ c.day }}" value="{{ c.i1 }}" oninput="manual(this)"><input type="time" name="o1_{{ e.id }}_{{ c.day }}" value="{{ c.o1 }}" oninput="manual(this)"></div>
      <div class="t"><span>2</span><input type="time" name="i2_{{ e.id }}_{{ c.day }}" value="{{ c.i2 }}" oninput="manual(this)"><input type="time" name="o2_{{ e.id }}_{{ c.day }}" value="{{ c.o2 }}" oninput="manual(this)"></div>
      <div class="times">{{ c.hours }}{% if c.draft %} <span class="draft">(sin guardar)</span>{% endif %}</div>
    </td>
    {% endfor %}
    <td><b>{{ e.total }}</b></td>
  </tr>
  {% endfor %}
</table>
<br>
<button class="btn" type="submit" name="action" value="save">Guardar semana</button>
<button class="btn" type="submit" name="action" value="copy_previous" onclick="return confirm('¿Copiar los horarios de la semana anterior? Reemplaza lo cargado en esta semana.')">Copiar semana anterior</button>
</form>

<h3 style="margin-top:28px;">Horarios guardados</h3>
<div class="muted">Aparecen en la lista de cada día. Borrar uno no cambia los días ya guardados.</div>
<table class="tpl">
  <tr><th>Nombre</th><th>Turno 1</th><th>Turno 2</th><th></th></tr>
  {% for t in templates %}
  <tr>
    <td>{{ t.name }}</td>
    <td>{{ t.in1 }} a {{ t.out1 }}</td>
    <td>{% if t.in2 %}{{ t.in2 }} a {{ t.out2 }}{% else %}-{% endif %}</td>
    <td>
      <form method="post" style="margin:0;" onsubmit="return confirm('¿Borrar el horario {{ t.name }}?')">
        <input type="hidden" name="week" value="{{ monday }}">
        <input type="hidden" name="tpl_id" value="{{ t.id }}">
        <button class="btn" type="submit" name="action" value="tpl_delete">Borrar</button>
      </form>
    </td>
  </tr>
  {% endfor %}
  <tr>
    <td><input form="tpladd" name="tpl_name" placeholder="Ej: Horario verano" maxlength="60" required></td>
    <td><input form="tpladd" type="time" name="tpl_in1" required> a <input form="tpladd" type="time" name="tpl_out1" required></td>
    <td><input form="tpladd" type="time" name="tpl_in2"> a <input form="tpladd" type="time" name="tpl_out2"></td>
    <td><button form="tpladd" class="btn" type="submit" name="action" value="tpl_add">+ Agregar horario</button></td>
  </tr>
</table>
<form method="post" id="tpladd"><input type="hidden" name="week" value="{{ monday }}"></form>
<p class="muted"><a href="{{ url_for('attendance_weekly_schedule_old', week=monday) }}">Pantalla anterior de horarios</a></p>

<script>
  var TPL = {{ templates_json|safe }};
  function inputs(td){ return td.querySelectorAll('input[type=time]'); }
  function pick(sel){
    var td = sel.closest('td'), v = sel.value, ins = inputs(td);
    if (v === 'CUSTOM') return;
    var t = TPL[v] || ['', '', '', ''];
    for (var i = 0; i < 4; i++) ins[i].value = t[i] || '';
  }
  function manual(inp){
    var td = inp.closest('td'), sel = td.querySelector('select.pick'), ins = inputs(td);
    var cur = [ins[0].value, ins[1].value, ins[2].value, ins[3].value].join('|');
    var found = 'CUSTOM';
    if (cur === '|||') found = 'FRANCO';
    for (var k in TPL) { if (TPL[k].join('|') === cur) { found = k; break; } }
    sel.value = found;
  }
  function copyMonday(btn){
    var cells = btn.closest('tr').querySelectorAll('td.cell');
    if (!cells.length) return;
    var src = cells[0], sv = src.querySelector('select.pick').value, si = inputs(src);
    for (var c = 1; c < cells.length; c++) {
      var di = inputs(cells[c]);
      if (c === 5 && sv !== 'FRANCO') {
        // Sábado: medio día. Mañana si el lunes empieza antes de las 12.
        var start = si[0].value || si[2].value || '';
        var half = start && start < '12:00' ? ['07:55', '13:00', '', ''] : ['15:55', '21:00', '', ''];
        for (var j = 0; j < 4; j++) di[j].value = half[j];
        manual(di[0]);
        continue;
      }
      cells[c].querySelector('select.pick').value = sv;
      for (var i = 0; i < 4; i++) di[i].value = si[i].value;
    }
  }
</script>
</body>
</html>
"""


def _parse_week(value, today: date) -> date:
    try:
        d = date.fromisoformat((value or "").strip()[:10])
    except ValueError:
        d = today
    return week_monday(d)


def register_attendance_quick_routes(
    app,
    *,
    db,
    login_required,
    mobile_login_required,
    mobile_current_user,
    render_template_string,
    request,
    redirect,
    url_for,
    Attendance,
    AttendanceMark,
    attendance_service,
    BASE_CSS,
    MOBILE_BASE_CSS,
    WeeklySchedule=None,
    AttendanceConsumption=None,
    current_user=None,
    find_user_by_pin=None,
    qr_secret="",
    qr_screen_key="",
):
    svc = attendance_service
    table_ready = {"ok": False}

    def _ensure_table():
        """Crea la tabla de marcas si falta.

        En Render la app arranca con gunicorn y no siempre pasa por init_db(),
        así que la tabla nueva se crea sola la primera vez que se usa.
        """
        if table_ready["ok"]:
            return
        AttendanceMark.__table__.create(bind=db.engine, checkfirst=True)
        table_ready["ok"] = True

    def _row(emp: str, d: date):
        return Attendance.query.filter_by(day=d, employee=emp).first()

    def _get_or_create_row(emp: str, d: date):
        row = _row(emp, d)
        if row is None:
            row = Attendance(day=d, employee=emp, mode="AUTO")
            db.session.add(row)
            db.session.flush()
        if row.group_code not in ("A", "B"):
            row.group_code = svc.group_for_employee_on_day(emp, d)
        return row

    def _marks(emp: str, d: date):
        return (
            AttendanceMark.query
            .filter_by(employee=emp, day=d)
            .order_by(AttendanceMark.marked_at.asc())
            .all()
        )

    def _day_info(emp: str, d: date):
        row = _row(emp, d)
        expected = svc.expected_times_for_employee(emp, d, row)
        layout = svc.turn_layout(expected)
        # Un día con solo consumos o notas (consumo aprobado desde el celular,
        # cambio de horario) sigue sin confirmar: falta saber si trabajó.
        has_payload = svc.attendance_has_stored_payload(row) and bool(
            any((getattr(row, f, None) or "").strip() for f in SLOT_FIELDS)
            or (getattr(row, "novelty", None) or "").strip()
        )
        return row, expected, layout, has_payload

    def _needs_reason(slot, expected, now) -> bool:
        """True si marca la salida despues de la hora del horario."""
        if not slot or not slot.endswith("_out"):
            return False
        planned = _to_min((expected or {}).get(slot))
        return planned is not None and now.hour * 60 + now.minute > planned

    def _mark(user, now, source: str, reason: str = ""):
        """Registra la próxima marca del día. Devuelve (slot, error)."""
        emp = (user.username or "").strip()
        today = now.date()
        _row0, expected, layout, _payload = _day_info(emp, today)
        slots = planned_slots(expected, layout)
        if not slots:
            return None, "Hoy no tenés horario cargado. Avisale al encargado."
        marks = _marks(emp, today)
        nxt = choose_slot(slots, [m.slot for m in marks], expected, now)
        if not nxt:
            return None, "La jornada de hoy ya está completa."
        if _needs_reason(nxt, expected, now) and not (reason or "").strip():
            return None, "Te quedaste mas tiempo: escribi el motivo para marcar la salida."
        reason = (reason or "").strip()[:200]
        last = marks[-1].marked_at if marks else None
        if not can_mark(last, now):
            return None, "Ya marcaste hace un momento. Esperá unos minutos."
        try:
            db.session.add(AttendanceMark(
                user_id=user.id,
                employee=emp,
                day=today,
                slot=nxt,
                marked_at=now.replace(second=0, microsecond=0),
                source=source,
            ))
            row = _get_or_create_row(emp, today)
            setattr(row, nxt, now.strftime("%H:%M"))
            if nxt.endswith("_in"):
                # La salida queda puesta a la hora del horario: no hace falta marcarla.
                out_slot = nxt.replace("_in", "_out")
                planned_out = (expected or {}).get(out_slot)
                if planned_out and not getattr(row, out_slot, None):
                    setattr(row, out_slot, planned_out)
            elif reason:
                old = (row.notes or "").strip()
                extra = f"{SLOT_LABELS[nxt]} {now.strftime('%H:%M')}: {reason}"
                row.notes = f"{old} | {extra}" if old else extra
            if (row.novelty or "") in ("Inasistencia", "Delivery"):
                row.novelty = None
            db.session.commit()
            return nxt, None
        except Exception as ex:  # noqa: BLE001
            db.session.rollback()
            return None, f"No se pudo guardar la marca: {ex}"

    # ------------------------------------------------------------------
    # PC: horarios semanales, un horario por día
    # ------------------------------------------------------------------
    review_ready = {"ok": False}

    def _review_table():
        if not review_ready["ok"]:
            AttendanceReview.__table__.create(bind=db.engine, checkfirst=True)
            review_ready["ok"] = True

    def _write_schedule(user_id: int, d: date, data: dict, emp: str = ""):
        att = _row(emp, d) if emp else None
        old_exp = svc.expected_times_for_employee(emp, d, att) if att is not None else None
        row = svc.weekly_schedule_for_user_day(user_id, d)
        if row is None:
            row = WeeklySchedule(employee_id=int(user_id), day=d)
            db.session.add(row)
        layout = (data.get("layout") or "").upper()
        if layout == "OFF" or not any(data.get(f) for f in ("morning_in", "afternoon_in")):
            layout = "OFF"
        row.layout = layout
        for field in ("morning_in", "morning_out", "afternoon_in", "afternoon_out"):
            setattr(row, field, (data.get(field) or None) if layout != "OFF" else None)
        if att is not None:
            db.session.flush()
            _sync_planned_times(emp, d, att, old_exp)
        return row

    def _sync_planned_times(emp: str, d: date, att, old_exp: dict):
        """Al cambiar el horario de un día ya cargado, las horas que puso el
        sistema (salida automática o 'Según horario') pasan al horario nuevo.
        Las marcas reales (QR o PIN) y las horas cargadas a mano no se tocan."""
        new_exp = svc.expected_times_for_employee(emp, d, att)
        marked = {m.slot for m in _marks(emp, d)}
        for field in SLOT_FIELDS:
            if field in marked:
                continue
            cur = (getattr(att, field, None) or "").strip()
            if cur and cur == ((old_exp or {}).get(field) or "").strip():
                setattr(att, field, (new_exp.get(field) or None))

    def _schedule_minutes(data: dict) -> int:
        if (data.get("layout") or "").upper() == "OFF":
            return 0
        return svc.planned_minutes_from_expected(data)

    # Horarios modelo que se crean la primera vez (el usuario puede agregar o borrar).
    DEFAULT_TEMPLATES = (
        ("Temprano Cortado", "07:25", "12:30", "16:55", "21:00"),
        ("Temprano Corrido", "07:25", "16:35", "", ""),
        ("Cortado", "07:55", "13:00", "16:55", "21:00"),
        ("Corrido", "07:55", "17:05", "", ""),
        ("Media jornada mañana", "07:55", "13:00", "", ""),
        ("Media jornada tarde", "15:55", "21:00", "", ""),
    )
    # Horarios que se suman una sola vez a bases que ya tenían la lista armada.
    EXTRA_TEMPLATES = (
        ("tpl_media_jornada_v1", ("Media jornada mañana", "Media jornada tarde")),
    )
    tpl_ready = {"ok": False}

    def _templates():
        if not tpl_ready["ok"]:
            ScheduleTemplate.__table__.create(bind=db.engine, checkfirst=True)
            if ScheduleTemplate.query.count() == 0:
                for i, (name, a, b, c, d) in enumerate(DEFAULT_TEMPLATES):
                    db.session.add(ScheduleTemplate(name=name, in1=a, out1=b, in2=c or None, out2=d or None, sort=i))
                db.session.commit()
            PaySetting.__table__.create(bind=db.engine, checkfirst=True)
            by_name = {t[0]: t for t in DEFAULT_TEMPLATES}
            for flag, names in EXTRA_TEMPLATES:
                if db.session.get(PaySetting, flag) is not None:
                    continue
                current = {t.name.casefold() for t in ScheduleTemplate.query.all()}
                top = max([t.sort for t in ScheduleTemplate.query.all()] or [0])
                for name in names:
                    if name.casefold() not in current:
                        top += 1
                        _n, a, b, c, d = by_name[name]
                        db.session.add(ScheduleTemplate(name=name, in1=a, out1=b, in2=c or None,
                                                        out2=d or None, sort=top))
                db.session.add(PaySetting(key=flag, value="1"))
                db.session.commit()
            tpl_ready["ok"] = True
        return ScheduleTemplate.query.order_by(ScheduleTemplate.sort.asc(), ScheduleTemplate.id.asc()).all()

    def _to_slots(i1: str, o1: str, i2: str, o2: str) -> tuple:
        """Horario guardado (formato WeeklySchedule) -> turno 1 / turno 2 de la pantalla."""
        return tuple((v or "").strip() for v in (i1, o1, i2, o2))

    def _cell_slots(data: dict) -> tuple:
        layout = (data.get("layout") or "").upper()
        mi, mo = data.get("morning_in") or "", data.get("morning_out") or ""
        ai, ao = data.get("afternoon_in") or "", data.get("afternoon_out") or ""
        if layout == "OFF" or not (mi or ai):
            return ("", "", "", "")
        if mi and ai:
            return _to_slots(mi, mo, ai, ao)
        if mi:
            return _to_slots(mi, mo, "", "")
        return _to_slots(ai, ao, "", "")  # solo tarde

    def _slots_to_data(i1: str, o1: str, i2: str, o2: str) -> dict:
        """Turno 1 / turno 2 de la pantalla -> horario a guardar. Valida las horas."""
        i1, o1, i2, o2 = _to_slots(i1, o1, i2, o2)
        if not any((i1, o1, i2, o2)):
            return {"layout": "OFF"}
        if not (i1 and o1):
            raise ValueError("Falta la entrada o la salida del turno 1.")
        if bool(i2) != bool(o2):
            raise ValueError("El turno 2 necesita entrada y salida (o dejalo vacío).")
        if i2:
            return svc.validate_schedule_times("CORTADO", i1, o1, i2, o2)
        if svc.time_to_min(i1) is not None and svc.time_to_min(i1) >= 14 * 60:
            # Turno solo de tarde: se guarda en los campos de la tarde, como antes.
            check = svc.validate_schedule_times("CORRIDO", i1, o1)
            return {"layout": "CORRIDO", "morning_in": "", "morning_out": "",
                    "afternoon_in": check["morning_in"], "afternoon_out": check["morning_out"]}
        return svc.validate_schedule_times("CORRIDO", i1, o1)

    def _detect_template(slots: tuple, templates) -> str:
        if not any(slots):
            return "FRANCO"
        for t in templates:
            if _to_slots(t.in1, t.out1, t.in2, t.out2) == slots:
                return str(t.id)
        return "CUSTOM"

    @app.route("/asistencia/horarios", methods=["GET", "POST"], endpoint="attendance_weekly_schedule")
    @login_required
    @manager_required
    def attendance_schedule_grid():
        today = local_today()
        monday = _parse_week(request.args.get("week") or request.form.get("week"), today)
        days = week_days(monday)
        users = svc.collaborators(include_inactive=False)
        templates = _templates()
        msg = request.args.get("msg")
        err = None

        if request.method == "POST":
            action = (request.form.get("action") or "save").strip()
            try:
                if action == "tpl_add":
                    name = (request.form.get("tpl_name") or "").strip()[:60]
                    if not name:
                        raise ValueError("Poné un nombre al horario.")
                    if any(t.name.casefold() == name.casefold() for t in templates):
                        raise ValueError(f"Ya existe un horario llamado {name}.")
                    data = _slots_to_data(request.form.get("tpl_in1"), request.form.get("tpl_out1"),
                                          request.form.get("tpl_in2"), request.form.get("tpl_out2"))
                    if data.get("layout") == "OFF":
                        raise ValueError("Cargá al menos el turno 1.")
                    s = _cell_slots(data)
                    db.session.add(ScheduleTemplate(name=name, in1=s[0], out1=s[1], in2=s[2] or None,
                                                    out2=s[3] or None,
                                                    sort=max([t.sort for t in templates] or [0]) + 1))
                    db.session.commit()
                    return redirect(url_for("attendance_weekly_schedule", week=monday.isoformat(),
                                            msg=f"Horario {name} agregado."))

                if action == "tpl_delete":
                    t = db.session.get(ScheduleTemplate, int(request.form.get("tpl_id") or 0))
                    if t is not None:
                        name = t.name
                        db.session.delete(t)
                        db.session.commit()
                        return redirect(url_for("attendance_weekly_schedule", week=monday.isoformat(),
                                                msg=f"Horario {name} borrado."))
                    return redirect(url_for("attendance_weekly_schedule", week=monday.isoformat()))

                if action == "copy_previous":
                    copied = 0
                    for u in users:
                        for d in days:
                            prev = svc.weekly_schedule_for_user_day(u.id, d - timedelta(days=7))
                            if prev is not None:
                                _write_schedule(u.id, d, svc._schedule_dict(prev), u.username)
                                copied += 1
                    db.session.commit()
                    return redirect(url_for("attendance_weekly_schedule", week=monday.isoformat(),
                                            msg=f"Se copiaron {copied} días de la semana anterior."))

                long_saturdays = []
                for u in users:
                    for d in days:
                        suffix = f"{u.id}_{d.isoformat()}"
                        if f"p_{suffix}" not in request.form:
                            continue
                        try:
                            data = _slots_to_data(
                                request.form.get(f"i1_{suffix}"), request.form.get(f"o1_{suffix}"),
                                request.form.get(f"i2_{suffix}"), request.form.get(f"o2_{suffix}"),
                            )
                        except ValueError as ex:
                            raise ValueError(f"{u.username} {DAY_NAMES[d.weekday()]} {d.strftime('%d/%m')}: {ex}")
                        _write_schedule(u.id, d, data, u.username)
                        if d.weekday() == 5 and _schedule_minutes(data) > svc.SATURDAY_MIN:
                            long_saturdays.append(u.username)
                db.session.commit()
                done = "Horarios guardados."
                if long_saturdays:
                    done += (" Ojo: el sábado de " + ", ".join(long_saturdays)
                             + " dura más de medio día. Si no es una excepción, elegí Media jornada mañana o Media jornada tarde.")
                return redirect(url_for("attendance_weekly_schedule", week=monday.isoformat(), msg=done))
            except Exception as ex:  # noqa: BLE001 - se muestra al usuario
                db.session.rollback()
                err = str(ex)

        holiday_labels = {
            "LABORABLE": "Feriado x2",
            "MEDIO_DIA": "Feriado común",
            "NO_LABORABLE": "Cerrado",
        }
        day_rows = []
        for d in days:
            hday = (svc.get_holiday_type(d) or "").upper().strip()
            day_rows.append({
                "label": f"{DAY_NAMES[d.weekday()]} {d.strftime('%d/%m')}",
                "holiday": holiday_labels.get(hday, ""),
            })

        rows = []
        has_draft = False
        for u in users:
            cells = []
            total = 0
            for d in days:
                draft = svc.weekly_schedule_draft(u, d)
                is_draft = draft.get("source") != "GUARDADO"
                has_draft = has_draft or is_draft
                slots = _cell_slots(draft)
                minutes = _schedule_minutes(draft)
                total += minutes
                cells.append({
                    "day": d.isoformat(),
                    "code": _detect_template(slots, templates),
                    "i1": slots[0], "o1": slots[1], "i2": slots[2], "o2": slots[3],
                    "hours": (svc.fmt_minutes(minutes) if minutes else "Franco")
                             + (" · Vacaciones" if svc.is_vacation(u.username, d) else ""),
                    "draft": is_draft,
                    "holiday": bool(day_rows[len(cells)]["holiday"]),
                })
            rows.append({
                "id": u.id,
                "username": u.username,
                "cells": cells,
                "total": svc.fmt_minutes(total),
            })

        return render_template_string(
            SCHEDULE_HTML,
            base_css=BASE_CSS,
            monday=monday.isoformat(),
            week_label=f"{monday.strftime('%d/%m/%Y')} al {(monday + timedelta(days=5)).strftime('%d/%m/%Y')}",
            prev_week=(monday - timedelta(days=7)).isoformat(),
            next_week=(monday + timedelta(days=7)).isoformat(),
            this_week=week_monday(today).isoformat(),
            days=day_rows,
            rows=rows,
            templates=templates,
            templates_json=json.dumps({str(t.id): list(_to_slots(t.in1, t.out1, t.in2, t.out2)) for t in templates}),
            has_draft=has_draft,
            msg=msg,
            err=err,
        )

    @app.route("/asistencia/horario-dia", methods=["POST"], endpoint="attendance_day_schedule")
    @login_required
    @manager_required
    def attendance_day_schedule():
        """Cambia el horario de un solo día desde el Detalle, con motivo obligatorio."""
        emp = (request.form.get("employee") or "").strip()
        d_txt = (request.form.get("d") or "").strip()
        back = url_for("attendance_detail", d=d_txt, employee=emp)
        try:
            d = date.fromisoformat(d_txt)
            user = svc.User.query.filter_by(username=emp, is_active=1).first()
            if user is None or emp not in svc.active_employee_names():
                raise ValueError("Colaborador inválido.")
            reason = (request.form.get("reason") or "").strip()[:150]
            if not reason:
                raise ValueError("Escribí el motivo del cambio de horario.")
            data = _slots_to_data(request.form.get("i1"), request.form.get("o1"),
                                  request.form.get("i2"), request.form.get("o2"))
            _templates()  # asegura la tabla de horarios guardados
            _write_schedule(user.id, d, data, emp)
            att = _get_or_create_row(emp, d)
            slots = _cell_slots(data)
            plan = "Franco" if not any(slots) else " / ".join(
                f"{a}-{b}" for a, b in ((slots[0], slots[1]), (slots[2], slots[3])) if a)
            me = current_user() if current_user else None
            who = f" por {me.username}" if me is not None else ""
            extra = f"Horario cambiado{who} a {plan}: {reason}"
            old = (att.notes or "").strip()
            att.notes = f"{old} | {extra}" if old else extra
            db.session.commit()
            return redirect(url_for("attendance_detail", d=d_txt, employee=emp, msg="Horario del día cambiado."))
        except Exception as ex:  # noqa: BLE001 - se muestra al usuario
            db.session.rollback()
            return redirect(url_for("attendance_detail", d=d_txt, employee=emp, err=str(ex))) if emp else redirect(back)

    # ------------------------------------------------------------------
    # PC: planilla semanal
    # ------------------------------------------------------------------
    @app.route("/asistencia/semana", methods=["GET", "POST"])
    @login_required
    def attendance_week():
        _ensure_table()
        today = local_today()
        monday = _parse_week(request.args.get("week") or request.form.get("week"), today)
        days = week_days(monday)
        employees = svc.active_employee_names()
        msg = request.args.get("msg")
        err = None

        if request.method == "POST" and (request.form.get("action") or "") == "confirm_past":
            me = current_user() if current_user else None
            if not svc_can_manage(me):
                return Response("Solo admin o supervisor.", status=403)
            try:
                d0 = date.fromisoformat((request.form.get("from") or "")[:10])
                d1 = min(date.fromisoformat((request.form.get("to") or "")[:10]), today - timedelta(days=1))
                if d0 > d1:
                    raise ValueError("El rango de fechas no es válido.")
                if (d1 - d0).days > 120:
                    raise ValueError("Elegí un rango de hasta 120 días.")
                done = 0
                d = d0
                while d <= d1:
                    if d.weekday() != 6:
                        for emp in employees:
                            row, expected, layout, has_payload = _day_info(emp, d)
                            slots = planned_slots(expected, layout)
                            if has_payload or not slots or _is_vacation(emp, d, row):
                                continue
                            row = _get_or_create_row(emp, d)
                            expected = svc.expected_times_for_employee(emp, d, row)
                            apply_quick_choice(row, "OK", expected, svc.turn_layout(expected))
                            done += 1
                    d += timedelta(days=1)
                db.session.commit()
                return redirect(url_for("attendance_week", week=monday.isoformat(),
                                        msg=f"Listo: {done} día(s) confirmados según horario."))
            except Exception as ex:  # noqa: BLE001
                db.session.rollback()
                err = str(ex)

        if request.method == "POST" and (request.form.get("action") or "") == "save_week":
            try:
                changed = 0
                validated = 0
                me = current_user() if current_user else None
                manager = svc_can_manage(me)
                _review_table()
                for emp in employees:
                    key = svc.emp_key(emp)
                    for d in days:
                        if d > today:
                            continue
                        if manager and request.form.get(f"v_{key}_{d.isoformat()}"):
                            if AttendanceReview.query.filter_by(employee=emp, day=d).first() is None:
                                db.session.add(AttendanceReview(employee=emp, day=d,
                                                                reviewed_by=me.username if me else None))
                                validated += 1
                        value = (request.form.get(f"c_{key}_{d.isoformat()}") or "").strip()
                        if not value or value == "KEEP":
                            continue
                        row, expected, layout, has_payload = _day_info(emp, d)
                        if not planned_slots(expected, layout) and value == "OK" and not has_payload:
                            continue  # franco: no hay nada que confirmar
                        row = _get_or_create_row(emp, d)
                        if value == "Examen" and (row.novelty or "") != "Examen":
                            svc.validate_exam(emp, d, attendance_id=row.id)
                        expected = svc.expected_times_for_employee(emp, d, row)
                        layout = svc.turn_layout(expected)
                        if apply_quick_choice(row, value, expected, layout) or not has_payload:
                            changed += 1
                db.session.commit()
                return redirect(url_for(
                    "attendance_week",
                    week=monday.isoformat(),
                    msg=f"Semana guardada. {changed} día(s) actualizados"
                        + (f", {validated} validado(s)." if validated else "."),
                ))
            except Exception as ex:  # noqa: BLE001 - se muestra al usuario
                db.session.rollback()
                err = str(ex)

        _review_table()
        reviewed = {(r.employee, r.day) for r in AttendanceReview.query.filter(
            AttendanceReview.day >= days[0], AttendanceReview.day <= days[-1]).all()}
        grid = []
        pending_total = 0
        for emp in employees:
            key = svc.emp_key(emp)
            cells = []
            total_min = 0
            pending = 0
            for d in days:
                row, expected, layout, has_payload = _day_info(emp, d)
                slots = planned_slots(expected, layout)
                marks = _marks(emp, d)
                hday = (svc.get_holiday_type(d) or "").upper().strip()
                future = d > today
                cell = {
                    "day": d.isoformat(),
                    "field": f"c_{key}_{d.isoformat()}",
                    "plan": plan_text(expected, layout),
                    "marks": len(marks),
                    "editable": False,
                    "show_detail": not future,
                    "choice": "OK",
                    "novelty": (getattr(row, "novelty", None) or ""),
                    "status": "",
                    "st_css": "",
                    "css": "",
                    "vfield": f"v_{key}_{d.isoformat()}",
                    "needs_review": False,
                    "reason": "",
                }
                if svc.is_half_shift_holiday_type(hday) or hday == "NO_LABORABLE":
                    cell["css"] = "cell-hol"
                on_vac = bool(slots) and _is_vacation(emp, d, row)
                if on_vac and not has_payload:
                    # Vacaciones cargadas en Configuración: no hace falta confirmar.
                    minutes = svc.planned_minutes_from_expected(expected)
                    if not future:
                        total_min += minutes
                    cell["status"] = f"{svc.fmt_minutes(minutes)} · Vacaciones"
                    cell["st_css"] = "st-nov"
                    cell["css"] = cell["css"] or "cell-vac"
                elif hday == "NO_LABORABLE" and slots and not has_payload:
                    minutes = svc.planned_minutes_from_expected(expected)
                    total_min += minutes
                    cell["status"] = f"{svc.fmt_minutes(minutes)} · Feriado, cerrado: paga normal"
                    cell["st_css"] = "st-nov"
                elif future and (getattr(row, "novelty", None) or "") == "Licencia paga":
                    cell["css"] = cell["css"] or "cell-vac"
                    cell["status"] = row.notes or "Licencia paga"
                    cell["st_css"] = "st-nov"
                elif future:
                    cell["css"] = cell["css"] or "cell-future"
                    cell["status"] = "Próximo"
                elif not slots and not has_payload:
                    cell["css"] = "cell-off"
                    cell["status"] = "Franco"
                    cell["show_detail"] = False
                else:
                    cell["editable"] = True
                    cell["choice"] = current_choice(row, has_payload)
                    if not has_payload:
                        pending += 1
                        cell["status"] = "Sin confirmar"
                        cell["st_css"] = "st-pend"
                    else:
                        calc = svc.compute_work_minutes_and_flags(row)
                        payable = int(calc.get("payable_min") or 0)
                        total_min += payable
                        warn = any(str(w).startswith("!") for w in calc.get("warnings") or [])
                        nov = "Vacaciones" if on_vac else (row.novelty or "").strip()
                        manual = bool(slots) and not marks and not nov
                        tardy = svc.day_tardy_minutes(row, expected) if not nov else 0
                        nov_txt = (row.notes or nov) if nov == "Licencia paga" else nov
                        cell["status"] = (
                            svc.fmt_minutes(payable)
                            + (f" · {nov_txt}" if nov else "")
                            + (f" · {tardy} min tarde" if tardy else "")
                            + (" · ✍ manual" if manual else "")
                        )
                        reasons = []
                        if tardy:
                            warn = True
                            reasons.append("llegó tarde")
                        missing = [s for s in missing_entries(slots, [m.slot for m in marks])
                                   if not (getattr(row, s, None) or "").strip()]
                        if missing:
                            # Marcó la salida sin la entrada: se paga según horario hasta que
                            # se cargue la hora real o el supervisor lo valide.
                            cell["status"] += " · falta marca de entrada"
                            warn = True
                            reasons.append("falta la entrada")
                        if warn and (emp, d) in reviewed:
                            warn = False
                            cell["status"] += " · ✔ validado"
                        cell["needs_review"] = warn
                        cell["reason"] = ", ".join(reasons)
                        cell["st_css"] = "st-warn" if warn else ("st-nov" if nov else "st-ok")
                cells.append(cell)
            pending_total += pending
            grid.append({
                "employee": emp,
                "cells": cells,
                "total": svc.fmt_minutes(total_min),
                "pending": pending,
            })

        return render_template_string(
            WEEK_HTML,
            base_css=BASE_CSS,
            monday=monday.isoformat(),
            monday_txt=monday.strftime("%d/%m/%Y"),
            prev_week=(monday - timedelta(days=7)).isoformat(),
            next_week=(monday + timedelta(days=7)).isoformat(),
            this_week=week_monday(today).isoformat(),
            days=[{"label": f"{DAY_NAMES[d.weekday()]} {d.strftime('%d/%m')}"} for d in days],
            grid=grid,
            choices=QUICK_CHOICES,
            pending=pending_total,
            past_from=(monday - timedelta(days=56)).isoformat(),
            past_to=(monday - timedelta(days=1)).isoformat(),
            msg=msg,
            err=err,
        )

    # ------------------------------------------------------------------
    # Celular: marcar entrada / salida
    # ------------------------------------------------------------------
    @app.route("/m/asistencia", methods=["GET", "POST"])
    @mobile_login_required
    def m_attendance():
        _ensure_table()
        u = mobile_current_user()
        emp = (u.username or "").strip()
        now = local_now()
        today = now.date()
        msg = request.args.get("msg")
        err = None

        if u.role != "user":
            err = "La marca de asistencia es solo para colaboradores."

        row, expected, layout, _has_payload = _day_info(emp, today)
        slots = planned_slots(expected, layout) if err is None else []
        marks = _marks(emp, today)
        nxt = choose_slot(slots, [m.slot for m in marks], expected, now)
        token = session.get("m_qr_token") or ""
        qr_ok = qr_token_valid(qr_secret, token, time.time())

        if request.method == "POST" and err is None:
            posted = (request.form.get("slot") or "").strip()
            if not qr_ok:
                err = "Escaneá el QR de la PC del local para marcar."
            elif posted != nxt:
                err = "Esa marca ya estaba hecha. Revisá la lista."
            else:
                slot, err = _mark(u, now, "QR", request.form.get("reason") or "")
                if slot:
                    session.pop("m_qr_token", None)
                    note = ""
                    if missing_entries(slots, [m.slot for m in marks] + [slot]):
                        note = " No marcaste la entrada: avisale al encargado."
                    return redirect(url_for(
                        "m_attendance",
                        msg=f"Listo: {SLOT_LABELS[slot].lower()} {now.strftime('%H:%M')}.{note}",
                    ))

        return render_template_string(
            M_ATT_HTML,
            mobile_css=MOBILE_BASE_CSS,
            u=u,
            today_txt=f"{DAY_NAMES[today.weekday()]} {today.strftime('%d/%m/%Y')}",
            now_txt=now.strftime("%H:%M"),
            plan=plan_text(expected, layout),
            slots=slots,
            next_slot=nxt,
            next_label=(SLOT_LABELS.get(nxt, "") or "").lower(),
            marks=[{"label": SLOT_LABELS.get(m.slot, m.slot), "time": m.marked_at.strftime("%H:%M")} for m in marks],
            qr_ok=qr_ok,
            ask_reason=_needs_reason(nxt, expected, now),
            msg=msg,
            err=err,
        )

    @app.route("/m/qr/<token>")
    def m_qr_scan(token):
        """Destino del QR: guarda el código y lleva a la pantalla de marca."""
        if not qr_token_valid(qr_secret, token, time.time()):
            session.pop("m_qr_token", None)
            return redirect(url_for("m_attendance", msg="El QR venció. Escanealo de nuevo."))
        session["m_qr_token"] = token
        return redirect(url_for("m_attendance"))

    # ------------------------------------------------------------------
    # PC del local: pantalla con el QR y marca con PIN
    # ------------------------------------------------------------------
    def _screen_allowed() -> bool:
        key = (request.args.get("k") or "").strip()
        if qr_screen_key and key and hmac.compare_digest(key, qr_screen_key):
            session["qr_screen"] = True
        if session.get("qr_screen"):
            return True
        return bool(current_user and current_user())

    def _public_base() -> str:
        proto = (request.headers.get("X-Forwarded-Proto") or request.scheme or "http").split(",")[0].strip()
        return f"{proto}://{request.host}"

    @app.route("/asistencia/qr")
    def attendance_qr_screen():
        _ensure_table()
        if not _screen_allowed():
            return redirect(url_for("login", next=request.full_path))
        # En la PC de desarrollo el celular no llega a 127.0.0.1: se ofrece el enlace para probar.
        host = (request.host or "").split(":")[0]
        test_link = (
            url_for("m_qr_scan", token=qr_token(qr_secret, time.time()))
            if host in ("127.0.0.1", "localhost")
            else ""
        )
        return render_template_string(
            QR_SCREEN_HTML,
            msg=request.args.get("msg"),
            err=request.args.get("err"),
            test_link=test_link,
        )

    @app.route("/asistencia/qr/svg")
    def attendance_qr_svg():
        if not _screen_allowed():
            return Response("", status=403)
        token = qr_token(qr_secret, time.time())
        url = _public_base() + url_for("m_qr_scan", token=token)
        svg = qr_svg(url)
        return Response(svg, mimetype="image/svg+xml", headers={"Cache-Control": "no-store"})

    @app.route("/asistencia/qr/pin", methods=["GET", "POST"])
    def attendance_qr_pin():
        _ensure_table()
        if not _screen_allowed():
            return redirect(url_for("login", next=request.full_path))
        if request.method == "POST":
            fails = int(session.get("qr_pin_fails") or 0)
            locked_until = float(session.get("qr_pin_lock") or 0)
            if locked_until > time.time():
                return redirect(url_for("attendance_qr_screen", err="Demasiados intentos. Esperá un minuto."))
            pin = (request.form.get("pin") or "").strip()
            user = find_user_by_pin(pin) if find_user_by_pin else None
            if user is None or user.role != "user":
                fails += 1
                session["qr_pin_fails"] = fails
                if fails >= 5:
                    session["qr_pin_lock"] = time.time() + 60
                    session["qr_pin_fails"] = 0
                return redirect(url_for("attendance_qr_screen", err="PIN incorrecto."))
            session["qr_pin_fails"] = 0
            now = local_now()
            slot, err = _mark(user, now, "PC_PIN", request.form.get("reason") or "")
            if slot:
                return redirect(url_for(
                    "attendance_qr_screen",
                    msg=f"{user.username}: {SLOT_LABELS[slot].lower()} {now.strftime('%H:%M')}",
                ))
            return redirect(url_for("attendance_qr_screen", err=f"{user.username}: {err}"))
        return redirect(url_for("attendance_qr_screen"))

    # ------------------------------------------------------------------
    # PC: resumen de la quincena (base para liquidar sueldos)
    # ------------------------------------------------------------------
    def _day_tardy(row, expected) -> int:
        if row is None or (row.novelty or "") in JUSTIFIED_NOVELTIES or (row.novelty or "") in ("Inasistencia", "Delivery"):
            return 0
        return svc.day_tardy_minutes(row, expected)

    # ------------------------------------------------------------------
    # Valor hora: base × (1 + 1% por año) × 1,20 si es supervisor
    # ------------------------------------------------------------------
    DEFAULT_BASE_RATE = 3079.0
    SENIORITY_PCT = 0.01
    SUPERVISOR_PCT = 0.20
    pay_ready = {"ok": False}

    def _pay_tables():
        if not pay_ready["ok"]:
            PayProfile.__table__.create(bind=db.engine, checkfirst=True)
            PaySetting.__table__.create(bind=db.engine, checkfirst=True)
            PayRaise.__table__.create(bind=db.engine, checkfirst=True)
            PayEstimate.__table__.create(bind=db.engine, checkfirst=True)
            pay_ready["ok"] = True

    def _base_rate(on: date | None = None) -> float:
        """Valor base inicial por los aumentos vigentes hasta la fecha."""
        _pay_tables()
        s = db.session.get(PaySetting, "hour_rate_base")
        try:
            base = float(s.value) if s else DEFAULT_BASE_RATE
        except ValueError:
            base = DEFAULT_BASE_RATE
        on = on or local_today()
        for rz in PayRaise.query.filter(PayRaise.effective <= on).order_by(PayRaise.effective.asc()).all():
            base *= 1 + (rz.percent or 0) / 100.0
        return base

    def _hire_dates() -> dict:
        _pay_tables()
        out = {}
        for s in PaySetting.query.filter(PaySetting.key.like("hire_%")).all():
            try:
                out[int(s.key[5:])] = date.fromisoformat(s.value)
            except ValueError:
                continue
        return out

    def _years_at(profile, hire: date | None, on: date) -> int:
        """Antiguedad completa a la fecha. Con fecha de ingreso se calcula sola."""
        if hire is not None and hire <= on:
            years = on.year - hire.year - ((on.month, on.day) < (hire.month, hire.day))
            return max(0, years)
        return int(getattr(profile, "seniority_years", 0) or 0)

    def _profiles() -> dict:
        _pay_tables()
        return {p.user_id: p for p in PayProfile.query.all()}

    def _rate(base: float, profile, years: int | None = None) -> float:
        if years is None:
            years = int(getattr(profile, "seniority_years", 0) or 0)
        sup = bool(getattr(profile, "is_supervisor", False))
        return float(round(base * (1 + SENIORITY_PCT * years) * (1 + SUPERVISOR_PCT if sup else 1)))

    def _money_txt(v: float) -> str:
        return "$ " + f"{round(v):,.0f}".replace(",", ".")

    def leave_label(notes) -> str:
        why = (notes or "").strip()
        why = why[len("Licencia:"):].strip() if why.startswith("Licencia:") else "Licencia paga"
        return (why.split("|")[0].strip() or "Licencia paga")[:30].capitalize()

    def _is_vacation(emp: str, d: date, row) -> bool:
        return bool(svc.is_vacation(emp, d) or (row is not None and (row.novelty or "") == "Vacaciones"))

    def _signed_money(v: int) -> str:
        return ("+" if v > 0 else "-" if v < 0 else "") + _money_txt(abs(v))

    def _estimate_result(e, u, profiles=None, hires=None):
        """Compara una estimacion (ya pagada) con lo real cargado del dia."""
        emp = (u.username or "").strip()
        _qs, qe = fortnight_for(e.day)
        res = {"id": e.id, "uid": u.id, "employee": emp, "day": e.day,
               "day_txt": e.day.strftime("%d/%m"), "est_min": int(e.minutes or 0),
               "est_txt": fmt_hours(e.minutes or 0), "status": e.status,
               "q_end": qe, "applies_end": qe + timedelta(days=14), "ready": False,
               "alert": False, "amount": 0, "cons": 0, "cons_items": []}
        row, _exp, _lay, has_payload = _day_info(emp, e.day)
        if not has_payload:
            return res
        profiles = profiles if profiles is not None else _profiles()
        hires = hires if hires is not None else _hire_dates()
        rate = _rate(_base_rate(qe), profiles.get(u.id), _years_at(profiles.get(u.id), hires.get(u.id), qe))
        real = int(svc.compute_work_minutes_and_flags(row).get("payable_min") or 0)
        items, cons = [], 0
        if row is not None and row.id and AttendanceConsumption is not None:
            for c in (AttendanceConsumption.query.filter_by(attendance_id=row.id)
                      .order_by(AttendanceConsumption.idx.asc()).all()):
                amt = int(c.amount or 0)
                if not amt and not c.item:
                    continue
                cons += amt
                items.append({"day": e.day.strftime("%d/%m"), "item": c.item or "consumo", "amount": amt})
        adj = compute_adjustment(int(e.minutes or 0), real, cons, rate)
        d = adj["diff_min"]
        res.update(adj)
        res.update(ready=True, real_min=real, real_txt=fmt_hours(real), cons_items=items,
                   diff_txt=("+" if d > 0 else "-" if d < 0 else "") + fmt_hours(abs(d)),
                   amount_txt=_signed_money(adj["amount"]), cons_txt=_money_txt(cons))
        return res

    def _prev_adjustments(u, start: date, end: date):
        """Ajustes de la quincena anterior que se aplican en la quincena que termina en `end`."""
        out = []
        for e in (PayEstimate.query
                  .filter(PayEstimate.user_id == u.id, PayEstimate.status == "OPEN",
                          PayEstimate.day < start, PayEstimate.day >= start - timedelta(days=14))
                  .order_by(PayEstimate.day.asc()).all()):
            r = _estimate_result(e, u)
            if r["ready"] and r["amount"] and r["applies_end"] == end:
                out.append(r)
        return out

    def _alert_count() -> int:
        """Ajustes con diferencia que todavia no se aplicaron ni se saldaron."""
        n = 0
        today = local_today()
        users = {u.id: u for u in svc.collaborators(include_inactive=True)}
        try:
            _pay_tables()
            for e in PayEstimate.query.filter_by(status="OPEN").all():
                u = users.get(e.user_id)
                if u is None:
                    continue
                r = _estimate_result(e, u)
                if r["ready"] and r["alert"] and r["applies_end"] >= today:
                    n += 1
        except Exception:  # noqa: BLE001
            db.session.rollback()
            return 0
        return n

    app.config["PAY_ALERTS_COUNT"] = _alert_count

    def _fortnight_rows(users, start: date, end: date, today: date):
        days = [start + timedelta(days=i) for i in range(13) if (start + timedelta(days=i)).weekday() != 6]
        base = _base_rate(end)
        profiles = _profiles()
        hires = _hire_dates()
        est_map = {(e.user_id, e.day): int(e.minutes or 0) for e in PayEstimate.query.filter(
            PayEstimate.day >= start, PayEstimate.day <= end).all()}
        rows = []
        pending_total = 0
        for u in users:
            emp = (u.username or "").strip()
            planned = payable = tardy_min = 0
            worked_days = rp = sick = exam = leave = absences = holiday_days = pending = vacation = 0
            consumptions = 0
            est_days = 0
            est_total = 0
            tardies = 0
            pending_days = []
            cons_items = []
            leave_by_reason = {}
            hol = {"LABORABLE": 0, "MEDIO_DIA": 0, "NO_LABORABLE": 0}
            cal = []
            for d in days:
                hday = (svc.get_holiday_type(d) or "").upper().strip()
                row, expected, layout, has_payload = _day_info(emp, d)
                slots = planned_slots(expected, layout)
                cell = {"date": d, "kind": "", "hours": "", "times": "", "tags": []}
                cal.append(cell)
                day_cons = 0
                if slots:
                    planned += svc.planned_minutes_from_expected(expected)
                est_min = est_map.get((u.id, d))
                if est_min is not None:
                    # Dia liquidado por adelantado: se paga lo estimado; la diferencia y los
                    # consumos reales se ajustan en la quincena siguiente.
                    payable += est_min
                    est_total += est_min
                    if est_min > 0:
                        worked_days += 1
                    est_days += 1
                    cell.update(kind="est", hours=svc.fmt_minutes(est_min), tags=["Estimado"])
                    continue
                if row is not None and row.id and AttendanceConsumption is not None:
                    for c in (AttendanceConsumption.query.filter_by(attendance_id=row.id)
                              .order_by(AttendanceConsumption.idx.asc()).all()):
                        amt = int(c.amount or 0)
                        if not amt and not c.item:
                            continue
                        consumptions += amt
                        day_cons += amt
                        cons_items.append({"day": d.strftime("%d/%m"), "item": c.item or "consumo", "amount": amt})
                if not has_payload:
                    if slots and _is_vacation(emp, d, row):
                        # Vacaciones cargadas en Configuración: se paga la jornada planificada.
                        vacation += 1
                        payable += svc.planned_minutes_from_expected(expected)
                        cell.update(kind="lic", hours=svc.fmt_minutes(svc.planned_minutes_from_expected(expected)),
                                    tags=["Vacaciones"])
                    elif slots and hday == "NO_LABORABLE":
                        # Local cerrado: no se trabaja y se paga la jornada del horario.
                        hol["NO_LABORABLE"] += 1
                        payable += svc.planned_minutes_from_expected(expected)
                        cell.update(kind="hol", hours=svc.fmt_minutes(svc.planned_minutes_from_expected(expected)),
                                    tags=["Feriado, cerrado"])
                    elif slots and d <= today:
                        pending += 1
                        pending_days.append(d.strftime("%d/%m"))
                        cell.update(kind="pend", tags=["Sin confirmar"])
                    elif not slots:
                        cell.update(kind="off", tags=["Franco"])
                    else:
                        cell.update(kind="future", times=plan_text(expected, layout))
                    if day_cons:
                        cell["tags"].append(_money_txt(day_cons))
                    continue
                calc = svc.compute_work_minutes_and_flags(row)
                payable += int(calc.get("payable_min") or 0)
                nov = (row.novelty or "").strip()
                if _is_vacation(emp, d, row):
                    vacation += 1
                elif int(calc.get("total_worked_min") or 0) > 0 and nov not in ("Inasistencia", "Delivery", "Examen", "Licencia paga"):
                    worked_days += 1
                if nov == "Razones particulares":
                    rp += int(row.novelty_minutes or 0)
                elif nov == "Enfermedad":
                    sick += int(row.novelty_minutes or 0)
                elif nov == "Examen":
                    exam += 1
                elif nov == "Licencia paga":
                    leave += 1
                    why = (row.notes or "").strip()
                    why = why[len("Licencia:"):].strip() if why.startswith("Licencia:") else "Licencia paga"
                    why = (why.split("|")[0].strip() or "Licencia paga")[:40]
                    leave_by_reason[why] = leave_by_reason.get(why, 0) + 1
                elif nov == "Inasistencia":
                    absences += 1
                if hday in hol and slots:
                    hol[hday] += 1
                if hday == "LABORABLE":
                    holiday_days += 1
                t = _day_tardy(row, expected)
                if t:
                    tardies += 1
                    tardy_min += t
                parts = [f"{a}-{b}" for a, b in ((row.morning_in, row.morning_out), (row.afternoon_in, row.afternoon_out))
                         if a or b]
                cell["hours"] = svc.fmt_minutes(int(calc.get("payable_min") or 0))
                cell["times"] = " / ".join(f"{(x or '?')}" for x in parts) or plan_text(expected, layout)
                if _is_vacation(emp, d, row):
                    cell["kind"] = "lic"
                    cell["tags"].append("Vacaciones")
                elif nov in ("Licencia paga", "Enfermedad", "Examen", "Razones particulares"):
                    cell["kind"] = "lic"
                    label = nov
                    if nov == "Licencia paga":
                        label = leave_label(row.notes)
                    elif row.novelty_minutes and nov in ("Enfermedad", "Razones particulares"):
                        label = f"{nov} {svc.fmt_minutes(int(row.novelty_minutes))}"
                    cell["tags"].append(label)
                elif nov == "Inasistencia":
                    cell["kind"] = "abs"
                    cell["tags"].append("Inasistencia")
                elif nov:
                    cell["tags"].append(nov)
                if t:
                    cell["kind"] = cell["kind"] or "tardy"
                    cell["tags"].append(f"Tarde {t} min")
                if hday == "LABORABLE":
                    cell["kind"] = cell["kind"] or "hol"
                    cell["tags"].append("Feriado x2")
                elif hday == "MEDIO_DIA":
                    cell["kind"] = cell["kind"] or "hol"
                    cell["tags"].append("Feriado común")
                cell["kind"] = cell["kind"] or "ok"
                if day_cons:
                    cell["tags"].append(_money_txt(day_cons))
            discount_due = (tardies // TARDIES_PER_DISCOUNT) * HALF_DAY_DISCOUNT_MIN
            discount_on = discount_due > 0 and db.session.get(PaySetting, f"nodisc_{u.id}_{end.isoformat()}") is None
            discount = discount_due if discount_on else 0
            to_pay_min = max(0, payable - discount)
            rate = _rate(base, profiles.get(u.id), _years_at(profiles.get(u.id), hires.get(u.id), end))
            gross = int(round(to_pay_min / 60 * rate))
            tardy_txt = (f"{tardies} tardanza{'s' if tardies != 1 else ''} ({tardy_min} min)" if tardies else "")
            lic_all = (
                ([{"value": f"{vacation} d", "label": "Vacaciones"}] if vacation else [])
                + ([{"value": f"{absences} d", "label": "Inasistencia"}] if absences else [])
                + ([{"value": svc.fmt_minutes(rp), "label": "Razones particulares"}] if rp else [])
                + ([{"value": svc.fmt_minutes(sick), "label": "Enfermedad"}] if sick else [])
                + ([{"value": f"{exam} d", "label": "Examen"}] if exam else [])
                + [{"value": f"{n} d", "label": why.capitalize()} for why, n in leave_by_reason.items()]
            )
            lic_days = vacation + absences + exam + sum(leave_by_reason.values())
            adjust_items = _prev_adjustments(u, start, end)
            adjust = sum(int(a["amount"]) for a in adjust_items)
            pending_total += pending
            rows.append({
                "employee": emp,
                "days_worked": worked_days,
                "planned": svc.fmt_minutes(planned),
                "payable": svc.fmt_minutes(payable),
                "tardies": tardies,
                "tardy_min": tardy_min,
                "uid": u.id,
                "discounts": discount_due // HALF_DAY_DISCOUNT_MIN if discount_on else 0,
                "discount_due": discount_due,
                "discount_due_txt": svc.fmt_minutes(discount_due) if discount_due else "",
                "discount_on": discount_on,
                "discount_txt": (f"−{svc.fmt_minutes(discount)}" if discount else "-"),
                "pending_days": pending_days,
                "cons_items": cons_items,
                "calendar": cal,
                "on_leave": bool(vacation or leave or sick or exam),
                "hol_lines": [
                    {"value": f"{n} d", "label": lbl} for key_, lbl in
                    (("LABORABLE", "Paga x2"), ("MEDIO_DIA", "Feriado común"), ("NO_LABORABLE", "Cerrado, paga normal"))
                    for n in [hol[key_]] if n
                ],
                "lic_lines": (
                    ([{"value": svc.fmt_minutes(rp), "label": "Razones particulares"}] if rp else [])
                    + ([{"value": svc.fmt_minutes(sick), "label": "Enfermedad"}] if sick else [])
                    + ([{"value": f"{exam} d", "label": "Examen"}] if exam else [])
                    + [{"value": f"{n} d", "label": why.capitalize()} for why, n in leave_by_reason.items()]
                ),
                "to_pay": svc.fmt_minutes(to_pay_min),
                "rp": svc.fmt_minutes(rp) if rp else "-",
                "sick": svc.fmt_minutes(sick) if sick else "-",
                "exam": exam or "-",
                "leave": leave or "-",
                "vacation": vacation or "-",
                "absences": absences or "-",
                "holiday_days": holiday_days or "-",
                "rate_txt": _money_txt(rate),
                "gross": gross,
                "consumptions": consumptions,
                "net": gross - consumptions + adjust,
                "adjust": adjust,
                "est_txt": svc.fmt_minutes(est_total),
                "discount_amount_txt": _money_txt(discount_due / 60 * rate) if discount_due else "",
                "tardy_txt": tardy_txt,
                "lic_all": lic_all,
                "lic_big": (f"{lic_days} d" if lic_days else "ver"),
                "adjust_txt": _signed_money(adjust) if adjust else "",
                "adjust_items": adjust_items,
                "est_days": est_days,
                "pending": pending or "-",
            })
        return rows, pending_total

    def _fortnight_period():
        try:
            ref = date.fromisoformat((request.args.get("fin") or "").strip()[:10])
        except ValueError:
            ref = local_today()
        return fortnight_for(ref)

    def _haberes_tabs(active: str, end: date) -> str:
        items = (("q", "Quincena", url_for("attendance_fortnight", fin=end.isoformat())),
                 ("e", "Estimación de Horas", url_for("attendance_liquidation", fin=end.isoformat())),
                 ("v", "Valor Hora / Aumentos", url_for("attendance_pay_values", fin=end.isoformat())))
        links = "".join(
            f'<a class="hb-t{" on" if k == active else ""}" href="{href}">{label}</a>' for k, label, href in items)
        return (
            "<style>.hb-bar{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin:6px 0 10px;}"
            ".hb-t{padding:9px 14px;border:1px solid #bbb;border-radius:8px;background:#f4f4f4;color:#222;"
            "text-decoration:none;font-weight:600;}.hb-t.on{background:#5a2ca0;border-color:#5a2ca0;color:#fff;}"
            ".hb-h{font-size:13px;color:#555;margin-right:6px;}</style>"
            f'<div class="hb-bar"><a class="hb-h" href="{url_for("home")}">&larr; Inicio</a>'
            f'<b class="hb-h">Liquidación de Haberes:</b>{links}</div>'
        )

    @app.route("/haberes", endpoint="haberes_home")
    @login_required
    def haberes_home():
        me = current_user() if current_user else None
        if not me or me.role != "admin":
            return redirect(url_for("attendance_fortnight"))
        end = fortnight_for(local_today())[1]
        try:
            alerts = _alert_count()
        except Exception:  # noqa: BLE001
            alerts = 0
        return render_template_string(HABERES_HOME_HTML, base_css=BASE_CSS, end=end.isoformat(), alerts=alerts,
                                      tabs=_haberes_tabs("", end))

    @app.route("/asistencia/valores", endpoint="attendance_pay_values")
    @login_required
    def attendance_pay_values():
        me = current_user() if current_user else None
        if not me or me.role != "admin":
            return Response("Solo administradores.", status=403)
        _start, end = _fortnight_period()
        users = svc.collaborators(include_inactive=False)
        raw_base = _base_rate(date(1900, 1, 1))
        base = _base_rate(end)
        profiles = _profiles()
        hires = _hire_dates()
        profile_rows = [{
            "id": u.id,
            "name": u.username,
            "hire": hires[u.id].isoformat() if u.id in hires else "",
            "years": _years_at(profiles.get(u.id), hires.get(u.id), end),
            "supervisor": bool(getattr(profiles.get(u.id), "is_supervisor", False)),
            "rate_txt": _money_txt(_rate(
                base, profiles.get(u.id), _years_at(profiles.get(u.id), hires.get(u.id), end))),
        } for u in users]
        raises = [{
            "id": x.id,
            "date": x.effective.strftime("%d/%m/%Y"),
            "percent": f"{x.percent:g}",
        } for x in PayRaise.query.order_by(PayRaise.effective.asc()).all()]
        return render_template_string(
            PAY_VALUES_HTML, base_css=BASE_CSS, end=end.isoformat(), tabs=_haberes_tabs("v", end),
            base_rate=(f"{raw_base:.2f}".rstrip("0").rstrip(".")), base_now_txt=_money_txt(base),
            profiles=profile_rows, raises=raises,
        )

    @app.route("/asistencia/quincena")
    @login_required
    def attendance_fortnight():
        today = local_today()
        start, end = _fortnight_period()
        me = current_user() if current_user else None
        is_admin = bool(me and me.role == "admin")
        # Sólo colaboradores activos. Un admin ve a todos; un colaborador, sólo la suya.
        # Para pagar a alguien dado de baja: restaurarlo, pagar y volver a eliminarlo.
        users = svc.collaborators(include_inactive=False)
        if not is_admin:
            users = [u for u in users if me and u.id == me.id]
        rows, pending_total = _fortnight_rows(users, start, end, today)

        return render_template_string(
            FORTNIGHT_HTML,
            base_css=BASE_CSS,
            start=start.isoformat(),
            end=end.isoformat(),
            start_txt=start.strftime("%d/%m/%Y"),
            end_txt=end.strftime("%d/%m/%Y"),
            prev_end=(end - timedelta(days=14)).isoformat(),
            next_end=(end + timedelta(days=14)).isoformat(),
            rows=rows,
            pending_total=pending_total,
            is_admin=is_admin,
            tabs=_haberes_tabs("q", end) if is_admin else "",
        )

    # ------------------------------------------------------------------
    # Liquidacion de Haberes: horas estimadas por adelantado y control
    # ------------------------------------------------------------------
    def _liq_admin(mode: str):
        me = (mobile_current_user() if mode == "m" else (current_user() if current_user else None))
        return me if me is not None and me.role == "admin" else None

    def _liq_urls(mode: str, end: date) -> dict:
        p = "m_" if mode == "m" else "attendance_"
        return {
            "page": url_for(p + "liquidation", fin=end.isoformat()),
            "save": url_for(p + "liquidation_save", fin=end.isoformat()),
            "settle": url_for(p + "liquidation_settle", fin=end.isoformat()),
            "prev": url_for(p + "liquidation", fin=(end - timedelta(days=14)).isoformat()),
            "next": url_for(p + "liquidation", fin=(end + timedelta(days=14)).isoformat()),
            "back": url_for("m_menu") + "#admin" if mode == "m" else url_for("asistencia"),
            "quincena": url_for("attendance_fortnight", fin=end.isoformat()),
        }

    def _liq_days(start: date):
        return [start + timedelta(days=i) for i in range(13) if (start + timedelta(days=i)).weekday() != 6]

    def _liq_page(mode: str):
        if _liq_admin(mode) is None:
            return Response("Solo administradores.", status=403)
        _ensure_table()
        _pay_tables()
        from sqlalchemy import and_, or_

        today = local_today()
        start, end = _fortnight_period()
        users = svc.collaborators(include_inactive=False)
        days = _liq_days(start)
        est = {(e.user_id, e.day): e for e in PayEstimate.query.filter(
            PayEstimate.day >= start, PayEstimate.day <= end).all()}
        dn = ("Lun", "Mar", "Mié", "Jue", "Vie", "Sáb")
        grid = []
        for u in users:
            emp = (u.username or "").strip()
            cells = []
            for d in days:
                row, expected, layout, has_payload = _day_info(emp, d)
                e = est.get((u.id, d))
                plan = svc.fmt_minutes(svc.planned_minutes_from_expected(expected)) if planned_slots(expected, layout) else ""
                cell = {"label": f"{dn[d.weekday()]} {d.strftime('%d/%m')}", "key": f"e_{u.id}_{d.strftime('%Y%m%d')}",
                        "plan": plan, "value": "", "state": "edit", "real": ""}
                if e is not None:
                    cell["value"] = fmt_hours(e.minutes)
                    if e.status == "SETTLED":
                        cell["state"] = "locked"
                elif has_payload:
                    calc = svc.compute_work_minutes_and_flags(row)
                    cell.update(state="real", real=svc.fmt_minutes(int(calc.get("payable_min") or 0)))
                cells.append(cell)
            grid.append({"employee": emp, "cells": cells,
                         "n_est": sum(1 for c in cells if c["state"] in ("edit", "locked") and c["value"])})

        users_by_id = {u.id: u for u in svc.collaborators(include_inactive=True)}
        profiles, hires = _profiles(), _hire_dates()
        ests = (PayEstimate.query.filter(or_(and_(PayEstimate.day >= start, PayEstimate.day <= end),
                                             and_(PayEstimate.status == "OPEN", PayEstimate.day < start)))
                .order_by(PayEstimate.day.asc(), PayEstimate.user_id.asc()).all())
        control = []
        for e in ests:
            u = users_by_id.get(e.user_id)
            if u is None:
                continue
            r = _estimate_result(e, u, profiles, hires)
            r["applies_txt"] = r["applies_end"].strftime("%d/%m/%Y")
            if not r["ready"]:
                r.update(state="wait", state_txt="Falta cargar el día real")
            elif e.status == "SETTLED":
                r.update(state="done", state_txt="Saldado" + (f" el {e.settled_on.strftime('%d/%m')}" if e.settled_on else ""))
            elif r["applies_end"] < today:
                r.update(state="done", state_txt=f"Incluido en la quincena del {r['applies_txt']}")
            elif r["alert"]:
                r.update(state="alert", state_txt=f"Se ajusta en la quincena del {r['applies_txt']}")
            else:
                r.update(state="ok", state_txt="Sin diferencias")
            control.append(r)
        alerts = [c for c in control if c["state"] == "alert"]
        urls = _liq_urls(mode, end)
        return render_template_string(
            LIQ_HTML,
            base_css=MOBILE_BASE_CSS if mode == "m" else BASE_CSS,
            mode=mode, urls=urls, grid=grid, control=control, alerts=alerts,
            tabs=(_haberes_tabs("e", end) if mode == "pc" else ""),
            start_txt=start.strftime("%d/%m/%Y"), end_txt=end.strftime("%d/%m/%Y"),
            msg=(request.args.get("msg") or "")[:300], err=(request.args.get("err") or "")[:600],
        )

    def _liq_save(mode: str):
        if _liq_admin(mode) is None:
            return Response("Solo administradores.", status=403)
        _ensure_table()
        _pay_tables()
        start, end = _fortnight_period()
        users = svc.collaborators(include_inactive=False)
        est = {(e.user_id, e.day): e for e in PayEstimate.query.filter(
            PayEstimate.day >= start, PayEstimate.day <= end).all()}
        changed, errs = 0, []
        for u in users:
            emp = (u.username or "").strip()
            for d in _liq_days(start):
                raw = request.form.get(f"e_{u.id}_{d.strftime('%Y%m%d')}")
                if raw is None:
                    continue
                cur = est.get((u.id, d))
                if cur is not None and cur.status == "SETTLED":
                    continue
                try:
                    mins = parse_hours(raw)
                except ValueError:
                    errs.append(f"{emp} {d.strftime('%d/%m')}: \"{raw.strip()[:12]}\" no es una cantidad de horas (ej. 9:10)")
                    continue
                if mins is None:
                    if cur is not None:
                        db.session.delete(cur)
                        changed += 1
                    continue
                if cur is None:
                    if _day_info(emp, d)[3]:
                        errs.append(f"{emp} {d.strftime('%d/%m')}: ya tiene horario real cargado")
                        continue
                    db.session.add(PayEstimate(user_id=u.id, day=d, minutes=mins, status="OPEN"))
                    changed += 1
                elif cur.minutes != mins:
                    cur.minutes = mins
                    changed += 1
        if errs:
            db.session.rollback()
            return redirect(_liq_urls(mode, end)["page"] + "&err=" + url_quote("; ".join(errs)))
        db.session.commit()
        return redirect(_liq_urls(mode, end)["page"] + "&msg=" + url_quote(
            f"Guardado ({changed} cambio(s))." if changed else "No había cambios."))

    def _liq_settle(mode: str):
        if _liq_admin(mode) is None:
            return Response("Solo administradores.", status=403)
        _pay_tables()
        _start, end = _fortnight_period()
        e = db.session.get(PayEstimate, int(request.form.get("id") or 0))
        if e is None:
            return redirect(_liq_urls(mode, end)["page"] + "&err=" + url_quote("No se encontró la estimación."))
        if (request.form.get("action") or "") == "reopen":
            e.status, e.settled_on = "OPEN", None
            msg = "Vuelve a la quincena siguiente."
        else:
            e.status, e.settled_on = "SETTLED", local_today()
            msg = "Ajuste saldado. No se incluye en la quincena siguiente."
        db.session.commit()
        return redirect(_liq_urls(mode, end)["page"] + "&msg=" + url_quote(msg))

    @app.route("/asistencia/liquidacion", endpoint="attendance_liquidation")
    @login_required
    def attendance_liquidation():
        return _liq_page("pc")

    @app.route("/asistencia/liquidacion/guardar", methods=["POST"], endpoint="attendance_liquidation_save")
    @login_required
    def attendance_liquidation_save():
        return _liq_save("pc")

    @app.route("/asistencia/liquidacion/saldar", methods=["POST"], endpoint="attendance_liquidation_settle")
    @login_required
    def attendance_liquidation_settle():
        return _liq_settle("pc")

    @app.route("/m/liquidacion", endpoint="m_liquidation")
    @mobile_login_required
    def m_liquidation():
        return _liq_page("m")

    @app.route("/m/liquidacion/guardar", methods=["POST"], endpoint="m_liquidation_save")
    @mobile_login_required
    def m_liquidation_save():
        return _liq_save("m")

    @app.route("/m/liquidacion/saldar", methods=["POST"], endpoint="m_liquidation_settle")
    @mobile_login_required
    def m_liquidation_settle():
        return _liq_settle("m")


    def _payslip_for(u, start, end):
        from services.payslip_service import build_payslip

        rows, _pending = _fortnight_rows([u], start, end, local_today())
        return build_payslip(rows[0], f"{start.strftime('%d/%m/%Y')} al {end.strftime('%d/%m/%Y')}",
                             end.strftime("%d/%m/%Y"))

    def _slip_name(u, end) -> str:
        safe = "".join(ch for ch in (u.username or "colaborador") if ch.isalnum()) or "colaborador"
        return f"Liquidacion_{safe}_{end.strftime('%Y-%m-%d')}.pdf"

    @app.route("/asistencia/quincena/recibo", endpoint="attendance_payslip")
    @login_required
    def attendance_payslip():
        me = current_user() if current_user else None
        start, end = _fortnight_period()
        uid = int(request.args.get("uid") or (me.id if me else 0))
        if me is None or (me.role != "admin" and me.id != uid):
            return Response("Solo administradores.", status=403)
        u = svc.User.query.get(uid)
        if u is None:
            return Response("Colaborador inexistente.", status=404)
        pdf = _payslip_for(u, start, end)
        return Response(pdf, mimetype="application/pdf",
                        headers={"Content-Disposition": f'attachment; filename="{_slip_name(u, end)}"'})

    @app.route("/asistencia/quincena/recibos.zip", endpoint="attendance_payslips_zip")
    @login_required
    def attendance_payslips_zip():
        import io
        import zipfile

        me = current_user() if current_user else None
        if me is None or me.role != "admin":
            return Response("Solo administradores.", status=403)
        start, end = _fortnight_period()
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            for u in svc.collaborators(include_inactive=False):
                z.writestr(_slip_name(u, end), _payslip_for(u, start, end))
        return Response(buf.getvalue(), mimetype="application/zip",
                        headers={"Content-Disposition": f'attachment; filename="Liquidaciones_{end.isoformat()}.zip"'})

    @app.route("/asistencia/quincena/valores", methods=["POST"])
    @login_required
    def attendance_pay_settings():
        me = current_user() if current_user else None
        if not me or me.role != "admin":
            return Response("Solo administradores.", status=403)
        _pay_tables()
        fin = (request.form.get("fin") or "").strip()[:10]
        action = (request.form.get("action") or "").strip()
        if action == "disc_toggle":
            uid = int(request.form.get("uid") or 0)
            key = f"nodisc_{uid}_{fin}"
            s = db.session.get(PaySetting, key)
            if s is None:
                db.session.add(PaySetting(key=key, value="1"))
            else:
                db.session.delete(s)
            db.session.commit()
            return redirect(url_for("attendance_fortnight", fin=fin))
        if action == "raise_add":
            try:
                eff = date.fromisoformat((request.form.get("raise_date") or "").strip())
                pct = float((request.form.get("raise_pct") or "").strip().replace(",", "."))
                if not -50 <= pct <= 500 or pct == 0:
                    raise ValueError
            except ValueError:
                return redirect(url_for("attendance_pay_values", fin=fin))
            db.session.add(PayRaise(effective=eff, percent=pct))
            db.session.commit()
            return redirect(url_for("attendance_pay_values", fin=fin))
        if action == "raise_del":
            rz = db.session.get(PayRaise, int(request.form.get("raise_id") or 0))
            if rz is not None:
                db.session.delete(rz)
                db.session.commit()
            return redirect(url_for("attendance_pay_values", fin=fin))
        raw = (request.form.get("base_rate") or "").strip().replace(",", ".")
        try:
            base = float(raw)
            if base <= 0:
                raise ValueError
        except ValueError:
            return redirect(url_for("attendance_pay_values", fin=fin))
        s = db.session.get(PaySetting, "hour_rate_base")
        if s is None:
            db.session.add(PaySetting(key="hour_rate_base", value=str(base)))
        else:
            s.value = str(base)
        profiles = _profiles()
        for u in svc.collaborators(include_inactive=False):
            try:
                years = max(0, min(60, int((request.form.get(f"years_{u.id}") or "0").strip() or 0)))
            except ValueError:
                years = 0
            sup = request.form.get(f"sup_{u.id}") == "1"
            hire_raw = (request.form.get(f"hire_{u.id}") or "").strip()
            hs = db.session.get(PaySetting, f"hire_{u.id}")
            try:
                hire_val = date.fromisoformat(hire_raw).isoformat() if hire_raw else ""
            except ValueError:
                hire_val = hs.value if hs else ""
            if hire_val:
                if hs is None:
                    db.session.add(PaySetting(key=f"hire_{u.id}", value=hire_val))
                else:
                    hs.value = hire_val
            elif hs is not None:
                db.session.delete(hs)
            p = profiles.get(u.id)
            if p is None:
                db.session.add(PayProfile(user_id=u.id, seniority_years=years, is_supervisor=sup))
            else:
                p.seniority_years = years
                p.is_supervisor = sup
        db.session.commit()
        return redirect(url_for("attendance_pay_values", fin=fin))

    @app.route("/m/quincena")
    @mobile_login_required
    def m_my_fortnight():
        _ensure_table()
        u = mobile_current_user()
        start, end = _fortnight_period()
        rows, _pending = _fortnight_rows([u], start, end, local_today())
        return render_template_string(
            M_FORTNIGHT_HTML,
            mobile_css=MOBILE_BASE_CSS,
            start_txt=start.strftime("%d/%m/%Y"),
            end_txt=end.strftime("%d/%m/%Y"),
            prev_end=(end - timedelta(days=14)).isoformat(),
            next_end=(end + timedelta(days=14)).isoformat(),
            end=end.isoformat(),
            rows=rows,
        )

    @app.route("/m/quincena/recibo", endpoint="m_my_payslip")
    @mobile_login_required
    def m_my_payslip():
        u = mobile_current_user()
        start, end = _fortnight_period()
        pdf = _payslip_for(u, start, end)
        return Response(pdf, mimetype="application/pdf",
                        headers={"Content-Disposition": f'attachment; filename="{_slip_name(u, end)}"'})

    @app.route("/m/mis-horas")
    @mobile_login_required
    def m_my_hours():
        _ensure_table()
        u = mobile_current_user()
        emp = (u.username or "").strip()
        today = local_today()
        monday = _parse_week(request.args.get("week"), today)
        rows = []
        total = 0
        for d in week_days(monday):
            row, expected, layout, has_payload = _day_info(emp, d)
            marks = _marks(emp, d)
            hours = "-"
            novelty = ""
            if has_payload:
                calc = svc.compute_work_minutes_and_flags(row)
                payable = int(calc.get("payable_min") or 0)
                total += payable
                hours = svc.fmt_minutes(payable)
                novelty = (row.novelty or "").strip()
            elif d <= today and planned_slots(expected, layout):
                hours = "Sin confirmar"
            rows.append({
                "label": f"{DAY_NAMES[d.weekday()]} {d.strftime('%d/%m')}",
                "plan": plan_text(expected, layout),
                "marks": " · ".join(m.marked_at.strftime("%H:%M") for m in marks),
                "hours": hours,
                "novelty": novelty,
            })
        return render_template_string(
            M_HOURS_HTML,
            mobile_css=MOBILE_BASE_CSS,
            monday_txt=monday.strftime("%d/%m/%Y"),
            prev_week=(monday - timedelta(days=7)).isoformat(),
            next_week=(monday + timedelta(days=7)).isoformat(),
            rows=rows,
            total=svc.fmt_minutes(total),
        )
