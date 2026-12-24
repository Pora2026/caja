"""Extrae el JavaScript de la pantalla de ventas para revisarlo con `node --check`."""
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if "smoke" not in (os.environ.get("DATABASE_URL") or ""):
    raise SystemExit("Definir DATABASE_URL con una base temporal 'smoke'.")

import app as A  # noqa: E402

app = A.app
app.config["TESTING"] = True
with app.app_context():
    A.init_db()
    A.db.create_all()
    aid = A.User.query.filter_by(role="admin").first().id
c = app.test_client()
with c.session_transaction() as s:
    s["user_id"] = aid
c.post("/ventas/productos", data={"action": "seed"})
html = c.get("/ventas").get_data(as_text=True)
js = re.findall(r"<script>(.*?)</script>", html, re.S)[-1]
out = os.path.join(os.environ.get("KIROCREW_SCRATCH", "."), "pos_page.js")
open(out, "w", encoding="utf-8").write(js)
open(out.replace(".js", ".html"), "w", encoding="utf-8").write(html)
print(out)
