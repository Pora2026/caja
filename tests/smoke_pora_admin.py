"""Prueba manual de la pestaña Admin de PORA Mobile (carga del día en PORÁ).

Uso: definir DATABASE_URL con una base temporal que tenga 'smoke' en el nombre.
PORÁ se simula: no hace falta tenerlo corriendo.
"""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import app as A  # noqa: E402
import services.pora_admin_client as C  # noqa: E402

calls = []
state = {"manual": {"real_cash_profit": 250000.0, "cash_opening_balance": 40208.0}, "expenses": []}


class R:
    def __init__(self, status, data):
        self.status_code, self._d = status, data

    def json(self):
        return self._d


def fake(method, url, json=None, headers=None, timeout=None):
    calls.append((method, url.split("/api/")[1], json))
    assert headers["Authorization"] == "Bearer tok"
    day = url.split("/days/")[1][:10]
    if method == "GET":
        return R(200, {"ok": True, "day": day, "status": "complete", "note": "",
                       "from_caja": {"shifts": {"MORNING": 185217.0, "AFTERNOON": 317319.0},
                                     "real_apps_pending": 31350.0, "daily_mercadopago": 413386.0, "daily_bna": 0.0,
                                     "daily_cash_withdrawn": 58000.0,
                                     "operating_cash_balance": 1300.0},
                       "manual": {k: state["manual"].get(k) for k in (
                           "real_cash_profit", "real_digital_profit", "real_apps_collected", "daily_bna_accredited",
                           "reserved_funds_balance", "cash_real_balance")},
                       "reserved_funds_previous": 80000.0, "expected_cash_balance": 145000.0, "cash_difference": -1200.0,
                       "opening_balance": 40208.0, "opening_from_previous": True, "no_expenses": state.get("no", False),
                       "reconciliation": {"explained_gap": -103634.0, "apps_effect": 112866.0,
                                          "operating_cash_change": -8000.0, "reserve_change": -280000.0,
                                          "bna_effect": 71500.0, "expected_cash": 46608.0, "real_balance": 88736.0,
                                          "unexplained": 42128.0, "unexplained_pct": 90.39,
                                          "unexplained_status": "Critico"},
                       "expenses": state["expenses"],
                       "categories": {"variable": [{"id": 1, "name": "Lorsani"}], "fixed": [{"id": 2, "name": "Alquiler"}]}})
    if method == "PUT" and url.endswith("/no-expenses"):
        state["no"] = json["value"]
        return R(200, {"ok": True})
    if method == "PUT":
        if json.get("daily_bna_accredited") is not None and json["daily_bna_accredited"] < 0:
            return R(400, {"ok": False, "error": "invalid_payload", "detail": "daily_bna_accredited no puede ser negativo."})
        state["manual"] = {k: v for k, v in json.items() if k != "note"}
        return R(200, {"ok": True})
    if method == "POST":
        state["expenses"].append({"id": 9, "kind": json["kind"], "category_id": json["category_id"],
                                  "category": "Lorsani", "amount": json["amount"], "note": json["note"]})
        return R(200, {"ok": True, "id": 9})
    if method == "DELETE":
        state["expenses"] = []
        return R(200, {"ok": True})
    raise AssertionError(method)


C.requests.request = fake
app = A.app
app.config.update(TESTING=True, PORA_SYNC_BASE_URL="https://pora.test", CAJA_SYNC_TOKEN="tok")
with app.app_context():
    A.init_db()
    A.db.create_all()
    aid = A.User.query.filter_by(role="admin").first().id
    uid = A.User.query.filter_by(role="user").first().id

m = app.test_client()
with m.session_transaction() as s:
    s[A.MOBILE_SESSION_KEY] = aid

t = m.get("/m/menu").get_data(as_text=True)
assert "t-admin" in t and 'data-t="admin"' in t and "Cargar el día en PORÁ" in t

# Domingo 27/12 -> sábado 26/12; flechas saltan el domingo.
t = m.get("/m/pora?d=2026-12-27").get_data(as_text=True)
assert "Sábado 26/12/2026" in t and "d=2026-12-28" in t and "d=2026-12-25" in t, t[:800]
assert "$ 185.217" in t and "$ 413.386" in t and 'value="250000"' in t and "$ 40.208" in t
assert 'name="cash_opening_balance"' not in t
assert "Resumen del día" in t and 'id="resumen" open' not in t
# PORÁ dice "complete" porque CAJA mandó los turnos, pero faltan datos y gastos.
assert ">completo<" not in t and "faltan 3 dato(s)" in t and "Gastos del día" in t and "sin cargar" in t
assert "Saldo esperado" in t and "$ 46.608" in t and "sigue el saldo anterior ($ 80.000)" in t
assert "Control del día" in t and "plata contada al cierre del día anterior" in t and "+ Entró hoy" in t
assert t.index("Control del día") < t.index("Acumulado del mes") < t.index("Brecha explicada")
assert "desde el 1° del mes" in t
assert "Brecha explicada" in t and "−$ 103.634" in t and "Apps $ 112.866 · Caja −$ 8.000 · Reservas −$ 280.000 · BNA $ 71.500" in t
assert "Diferencia sin explicar" in t and "$ 42.128" in t and "Crítico · 90,39% del saldo esperado" in t

t = m.post("/m/pora?d=2026-12-22", data={"action": "save", "real_cash_profit": "250.000",
                                          "real_digital_profit": "180.000,50", "daily_bna_accredited": "",
                                          "note": "ok"}).get_data(as_text=True)
assert "Guardado en PORÁ." in t, t[:800]
# Al guardar, el resumen aparece arriba y abierto.
assert 'id="resumen" open' in t and "Venta del día" in t and "$ 502.536" in t and "Ganancia real" in t
assert "$ 430.000" in t and t.index('id="resumen"') < t.index("Ganancia en efectivo</label>")
put = [c for c in calls if c[0] == "PUT"][-1]
assert put[1] == "v2/admin/days/2026-12-22"
assert put[2]["real_cash_profit"] == 250000 and put[2]["real_digital_profit"] == 180000.5
assert put[2]["daily_bna_accredited"] is None and put[2]["note"] == "ok" and "cash_real_balance" in put[2]
assert "cash_opening_balance" not in put[2]

# Ganancias negativas: botón ± y se mandan con signo.
assert t.count('class="sbt"') == 4 and 'data-for="f_real_cash_profit"' in t
assert 'data-for="f_daily_bna_accredited"' not in t and 'data-for="f_reserved_funds_balance"' not in t
t = m.post("/m/pora?d=2026-12-22", data={"action": "save", "real_cash_profit": "-12.500",
                                          "real_digital_profit": "-3000,5"}).get_data(as_text=True)
put = [c for c in calls if c[0] == "PUT"][-1]
assert put[2]["real_cash_profit"] == -12500 and put[2]["real_digital_profit"] == -3000.5, put
assert 'value="-12500"' in t

t = m.post("/m/pora?d=2026-12-22", data={"action": "save", "daily_bna_accredited": "-5"}).get_data(as_text=True)
assert "no puede ser negativo" in t
t = m.post("/m/pora?d=2026-12-22", data={"action": "save", "real_cash_profit": "mil"}).get_data(as_text=True)
assert "no es un importe válido" in t

# Sin gastos: se tilda y deja de contar como pendiente.
t = m.get("/m/pora?d=2026-12-22").get_data(as_text=True)
assert "Sin gastos" in t and 'id="g-none"' in t
before = t.count("sin cargar")
t = m.post("/m/pora?d=2026-12-22", data={"action": "no_expenses", "kind": "none", "value": "1"}).get_data(as_text=True)
assert "Marcado: hoy no hubo gastos." in t and "✔ sin gastos" in t and state["no"] is True
assert t.index("Marcado: hoy") > t.index('id="g-none"')
t = m.post("/m/pora?d=2026-12-22", data={"action": "no_expenses", "kind": "none", "value": "0"}).get_data(as_text=True)
assert "Se quitó la marca" in t and state["no"] is False

t = m.post("/m/pora?d=2026-12-22", data={"action": "add_expense", "kind": "variable", "category_id": "1",
                                          "amount": "25.000", "note": "F 1"}).get_data(as_text=True)
assert 'id="g-none"' not in t
assert "Gasto agregado: $ 25.000." in t and "Lorsani" in t and "F 1" in t
# Se queda en la sección de gastos: el aviso está ahí y no arriba.
assert 'action="/m/pora?d=2026-12-22#g-variable"' in t
assert t.index("Gasto agregado") > t.index('id="g-variable"')
t = m.post("/m/pora?d=2026-12-22", data={"action": "add_expense", "kind": "fixed", "category_id": "2",
                                          "amount": "0"}).get_data(as_text=True)
assert "mayor a 0" in t
t = m.post("/m/pora?d=2026-12-22", data={"action": "del_expense", "id": "9"}).get_data(as_text=True)
assert "Gasto borrado." in t and calls[-2][0] == "DELETE"

# PORÁ caído: se avisa, no se rompe.
def down(*a, **k):
    raise C.requests.ConnectionError("sin red")


C.requests.request = down
t = m.get("/m/pora?d=2026-12-22").get_data(as_text=True)
assert "No se pudo conectar con PORÁ" in t

# Colaborador: no ve la pestaña ni la página.
c = app.test_client()
with c.session_transaction() as s:
    s[A.MOBILE_SESSION_KEY] = uid
t = c.get("/m/menu").get_data(as_text=True)
assert "t-admin" not in t and 'data-t="admin"' not in t
assert c.get("/m/pora").status_code == 302
assert c.post("/m/pora", data={"action": "save"}).status_code == 403
print("smoke pora admin OK")
