from __future__ import annotations

import os
from collections.abc import Callable
from functools import wraps
from typing import Any

from flask import (
    abort,
    current_app,
    redirect,
    render_template_string,
    request,
    send_from_directory,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

from extensions import db
from models import User


BackupCallback = Callable[[], Any]


def current_user():
    """Devuelve el usuario autenticado en la interfaz web principal."""
    user_id = session.get("user_id")
    return db.session.get(User, user_id) if user_id else None


def login_required(fn):
    """Protege rutas de la interfaz web principal."""
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not current_user():
            return redirect(url_for("login", next=request.path))
        return fn(*args, **kwargs)

    return wrapper


def admin_required(fn):
    """Restringe una ruta a usuarios administradores."""
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user()
        if not user or user.role != "admin":
            abort(403)
        return fn(*args, **kwargs)

    return wrapper


def register_core_routes(
    app,
    *,
    base_css: str,
    backup_callback: BackupCallback,
) -> None:
    """Registra autenticación, panel y rutas básicas en la app central."""
    LOGIN_HTML = """
    <!doctype html>
    <html lang="es">
    <head><meta charset="utf-8"><title>Login</title>
    """ + base_css + """
    <style>
      body{max-width:420px;}
      input,select,button{padding:10px;font-size:14px;width:100%;margin:6px 0}
      .card{border:1px solid #ddd;border-radius:12px;padding:16px;background:#fafafa}
      .err{color:#842029}
      .holiday-bg{background:#ffe3ec;}
      .holiday-bg table tr{background:#fff;}
    </style>
    </head>
    <body>
    <div class="card">
      <h2 style="margin-top:0">Ingresar</h2>
      {% if err %}<p class="err"><b>{{err}}</b></p>{% endif %}
      <form method="post">
        <label>Usuario</label>
        <select name="username" required>
          {% for u in users %}
            <option value="{{u}}">{{u}}</option>
          {% endfor %}
        </select>
        <label>Contrasena</label>
        <input type="password" name="password" required>
        <button class="btn">Entrar</button>
      </form>
      <p class="muted">Primera vez: configura tu contrasena.</p>
      <p><a href="{{ url_for('setup_password') }}">Configurar contrasena</a></p>
    </div>
    </body>
    </html>
    """

    SETUP_HTML = """
    <!doctype html>
    <html lang="es">
    <head><meta charset="utf-8"><title>Configurar contrasena</title>
    """ + base_css + """
    <style>
      body{max-width:480px;}
      input,select,button{padding:10px;font-size:14px;width:100%;margin:6px 0}
      .card{border:1px solid #ddd;border-radius:12px;padding:16px;background:#fafafa}
      .err{color:#842029}
      .ok{color:#0f5132}
      .holiday-bg{background:#ffe3ec;}
      .holiday-bg table tr{background:#fff;}
    </style>
    </head>
    <body>
    <div class="card">
      <h2 style="margin-top:0">Configurar contrasena</h2>
      {% if err %}<p class="err"><b>{{err}}</b></p>{% endif %}
      {% if msg %}<p class="ok"><b>{{msg}}</b></p>{% endif %}
      <form method="post">
        <label>Usuario</label>
        <select name="username" required>
          {% for u in users %}
            <option value="{{u}}">{{u}}</option>
          {% endfor %}
        </select>
        <label>Nueva contrasena</label>
        <input type="password" name="p1" required>
        <label>Confirmar contrasena</label>
        <input type="password" name="p2" required>
        <button class="btn">Guardar</button>
      </form>
      <p><a href="{{ url_for('login') }}">Volver a login</a></p>
    </div>
    </body>
    </html>
    """

    HOME_HTML = """

    <!doctype html>
    <html lang="es">
    <head>
      <meta charset="utf-8">
      <title>PORA - Panel</title>
      <link rel="manifest" href="/static/manifest.json">
      <meta name="theme-color" content="#000000">
      <link rel="icon" href="/static/icon-192.png">
      """ + base_css + """
      <style>
        body{max-width:1040px;background:#f6f3fb;}
        .hero{display:flex;justify-content:space-between;align-items:center;gap:14px;flex-wrap:wrap;
              background:linear-gradient(120deg,#5a2ca0 0%,#8b3fb8 55%,#d9822b 100%);color:#fff;
              border-radius:22px;padding:18px 20px;box-shadow:0 10px 30px rgba(90,44,160,.25);}
        .brand{display:flex;gap:16px;align-items:center;}
        .brand img{height:74px;border-radius:14px;box-shadow:0 4px 14px rgba(0,0,0,.25);border:3px solid rgba(255,255,255,.85);}
        .hero h1{margin:0;font-size:28px;letter-spacing:.3px;}
        .hero .hi{opacity:.92;font-size:14px;margin-top:2px;}
        .hero .role{display:inline-block;background:rgba(255,255,255,.22);border-radius:999px;padding:2px 10px;font-size:12px;
                    font-weight:700;margin-left:6px;}
        .hero .day{font-size:13px;opacity:.85;margin-top:4px;}
        .out{background:rgba(255,255,255,.18);color:#fff;border:1px solid rgba(255,255,255,.45);border-radius:999px;
             padding:8px 16px;text-decoration:none;font-weight:700;}
        .out:hover{background:rgba(255,255,255,.3);}
        .cards{display:grid;grid-template-columns:repeat(3,minmax(220px,1fr));gap:16px;margin-top:20px;}
        @media (max-width:820px){.cards{grid-template-columns:1fr 1fr;}}
        @media (max-width:540px){.cards{grid-template-columns:1fr;}}
        a.card{position:relative;display:flex;gap:14px;align-items:flex-start;border-radius:18px;padding:18px 16px;
               background:#fff;color:#1d1530;text-decoration:none;border:1px solid #ece6f6;overflow:hidden;
               box-shadow:0 2px 8px rgba(30,10,60,.06);transition:transform .15s,box-shadow .15s;}
        a.card:before{content:'';position:absolute;left:0;top:0;bottom:0;width:6px;background:var(--k);}
        a.card:hover{transform:translateY(-3px);box-shadow:0 10px 24px rgba(30,10,60,.14);}
        .ic{flex:0 0 auto;width:54px;height:54px;border-radius:16px;display:flex;align-items:center;justify-content:center;
            font-size:28px;background:var(--bg);}
        .t{font-size:18px;font-weight:800;margin:2px 0 5px;}
        .d{color:#5d5670;margin:0;font-size:13px;line-height:1.4;}
        .go{position:absolute;right:14px;bottom:12px;color:var(--k);font-weight:800;font-size:18px;opacity:0;transition:opacity .15s,right .15s;}
        a.card:hover .go{opacity:1;right:10px;}
        .holiday-bg{background:#ffe3ec;}
        .holiday-bg table tr{background:#fff;}
      </style>
    </head>
    <body>
      <div class="hero">
        <div class="brand">
          <img src="{{ url_for('static', filename='img/pora_logo.png') }}" alt="PORA">
          <div>
            <h1>PORA · Panel</h1>
            <div class="hi">Hola, <b>{{username}}</b><span class="role">{{role}}</span></div>
            <div class="day" id="hoy"></div>
          </div>
        </div>
        <a class="out" href="{{ url_for('logout') }}">Salir</a>
      </div>
      <script>
        (function(){var d=new Date(),s=d.toLocaleDateString('es-AR',{weekday:'long',day:'numeric',month:'long'});
          document.getElementById('hoy').textContent=s.charAt(0).toUpperCase()+s.slice(1);})();
      </script>

      <div class="cards">
        <a class="card" style="--k:#16a34a;--bg:#e8f7ee" href="{{ url_for('caja_index') }}">
          <div class="ic">💰</div><div><p class="t">Control de Caja</p>
          <p class="d">Turnos, cierres, edición, export e import.</p></div><span class="go">→</span>
        </a>

        <a class="card" style="--k:#2563eb;--bg:#e8effd" href="{{ url_for('asistencia') }}">
          <div class="ic">🕘</div><div><p class="t">Asistencia</p>
          <p class="d">Carga diaria, quincena, recibos y horarios.</p></div><span class="go">→</span>
        </a>

        {% if is_admin %}
        <a class="card" style="--k:#7c3aed;--bg:#f1ebfe" href="{{ url_for('attendance_liquidation') }}">
          <div class="ic">🧾</div><div><p class="t">Liquidación de Haberes</p>
          <p class="d">Estimar horas por adelantado y controlar diferencias.</p></div><span class="go"></span>
        </a>
        {% endif %}

        {% if show_pos %}
        <a class="card" style="--k:#d9822b;--bg:#fdf1e3" href="{{ url_for('pos_index') }}">
          <div class="ic">🛒</div><div><p class="t">Ventas</p>
          <p class="d">Mostrador: balanza, lector de códigos, favoritos y resumen del día.</p></div><span class="go">→</span>
        </a>
        {% endif %}

        <a class="card" style="--k:#8b5cf6;--bg:#f1ebfe" href="{{ url_for('m_login') }}">
          <div class="ic">📱</div><div><p class="t">PORA Mobile</p>
          <p class="d">La app del celular: marcar, producción, merma, quincena y adelantos.</p></div><span class="go">→</span>
        </a>

        {% if role == 'admin' %}
        <a class="card" style="--k:#db2777;--bg:#fde8f1" href="{{ url_for('admin_pin_mobile') }}">
          <div class="ic">🔐</div><div><p class="t">PIN Mobile</p>
          <p class="d">Asignar o cambiar el PIN de cada uno para la app.</p></div><span class="go">→</span>
        </a>
        {% endif %}

        <a class="card" style="--k:#0f766e;--bg:#e3f4f2" href="{{ url_for('wholesale_index') }}">
          <div class="ic">🚚</div><div><p class="t">Mayoristas</p>
          <p class="d">Clientes, productos, pedidos y entregas mayoristas.</p></div><span class="go">→</span>
        </a>

      </div>
    </body>
    </html>
    """

    @app.route("/health")
    def health():
        return "ok"

    @app.route("/favicon.ico")
    def favicon():
        return send_from_directory(
            os.path.join(current_app.static_folder, "img"),
            "favicon.ico",
        )

    @app.route("/login", methods=["GET", "POST"])
    def login():
        users = [
            user.username
            for user in User.query
            .filter_by(is_active=1)
            .order_by(User.username.asc())
            .all()
        ]
        err = None

        if request.method == "POST":
            username = (request.form.get("username") or "").strip()
            password = request.form.get("password") or ""
            user = User.query.filter_by(username=username, is_active=1).first()

            if not user or not user.password_hash:
                err = "Usuario no configurado. Configura tu contrasena primero."
            elif not check_password_hash(user.password_hash, password):
                err = "Contrasena incorrecta."
            else:
                session["user_id"] = user.id
                from routes.access_routes import log_access
                log_access(user, "PC", "LOGIN")
                destination = request.args.get("next") or url_for("home")
                return redirect(destination)

        return render_template_string(LOGIN_HTML, users=users, err=err)

    @app.route("/setup", methods=["GET", "POST"])
    def setup_password():
        users = [
            user.username
            for user in User.query
            .filter_by(is_active=1)
            .order_by(User.username.asc())
            .all()
        ]
        err = None
        msg = None

        if request.method == "POST":
            username = (request.form.get("username") or "").strip()
            password_1 = request.form.get("p1") or ""
            password_2 = request.form.get("p2") or ""

            if password_1 != password_2:
                err = "Las contrasenas no coinciden."
            elif len(password_1) < 4:
                err = "Contrasena demasiado corta (minimo 4)."
            else:
                user = User.query.filter_by(
                    username=username,
                    is_active=1,
                ).first()

                if not user:
                    err = "Usuario invalido."
                else:
                    user.password_hash = generate_password_hash(password_1)
                    db.session.commit()
                    backup_callback()
                    msg = "Contrasena guardada. Ya podes ingresar."

        return render_template_string(
            SETUP_HTML,
            users=users,
            err=err,
            msg=msg,
        )

    @app.route("/logout")
    def logout():
        session.pop("user_id", None)
        return redirect(url_for("login"))

    @app.route("/")
    @login_required
    def home():
        from services.pos_service import can_use_pos
        from services.roles import role_label

        user = current_user()
        return render_template_string(
            HOME_HTML,
            username=user.username,
            role=role_label(user),
            show_pos=can_use_pos(user),
            is_admin=(user.role == "admin"),
        )

    @app.route("/stock")
    @login_required
    def stock():
        return "<h2>Stock (en construccion)</h2><p><a href='/'>Volver</a></p>"
