"""Rutas del aviso push: service worker, clave publica y alta del celular."""
from __future__ import annotations

import json

from flask import Response, abort, jsonify, redirect

M_MANIFEST = json.dumps({
    "id": "/m/menu",
    "name": "PORA Mobile",
    "short_name": "PORA",
    "start_url": "/m/menu",
    "scope": "/m/",
    "display": "standalone",
    "background_color": "#0f0f14",
    "theme_color": "#0f0f14",
    "icons": [
        {"src": "/static/m-icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any"},
        {"src": "/static/m-icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any"},
    ],
}, ensure_ascii=False)

from services.push_service import get_keys, push_to_users, save_subscription, send_test
from services.roles import can_manage_attendance

SW_JS = """
self.addEventListener('install', function () { self.skipWaiting(); });
self.addEventListener('activate', function (e) { e.waitUntil(self.clients.claim()); });
self.addEventListener('push', function (event) {
  var d = {};
  try { d = event.data ? event.data.json() : {}; } catch (e) {}
  event.waitUntil(self.registration.showNotification(d.title || 'PORA', {
    body: d.body || '',
    tag: 'pora-adelanto',
    renotify: true,
    data: { url: d.url || '/m/menu' }
  }));
});
self.addEventListener('notificationclick', function (event) {
  event.notification.close();
  var url = (event.notification.data && event.notification.data.url) || '/m/menu';
  event.waitUntil(self.clients.matchAll({ type: 'window', includeUncontrolled: true }).then(function (list) {
    for (var i = 0; i < list.length; i++) {
      if (list[i].url.indexOf('/m/') !== -1 && 'focus' in list[i]) { list[i].navigate(url); return list[i].focus(); }
    }
    return self.clients.openWindow(url);
  }));
});
"""


def register_push_routes(app, *, mobile_login_required, mobile_current_user, request):
    @app.route("/m/sw.js")
    def m_sw():
        return Response(SW_JS, mimetype="application/javascript", headers={"Cache-Control": "no-cache"})

    @app.route("/m/manifest.webmanifest")
    def m_manifest():
        """Manifiesto de la app del celular: permite 'Instalar' PORA Mobile."""
        return Response(M_MANIFEST, mimetype="application/manifest+json",
                        headers={"Cache-Control": "no-cache"})

    @app.route("/app")
    def m_app_shortcut():
        """Link corto para compartir con los colaboradores."""
        return redirect("/m/menu")

    @app.route("/m/push/key")
    @mobile_login_required
    def m_push_key():
        if not can_manage_attendance(mobile_current_user()):
            abort(403)
        return jsonify({"key": get_keys()[1]})

    @app.route("/m/push/subscribe", methods=["POST"])
    @mobile_login_required
    def m_push_subscribe():
        u = mobile_current_user()
        if not can_manage_attendance(u):
            abort(403)
        try:
            save_subscription(u.id, request.get_json(silent=True) or {})
        except ValueError as ex:
            return jsonify({"ok": False, "error": str(ex)}), 400
        return jsonify({"ok": True})

    @app.route("/m/push/test", methods=["POST"])
    @mobile_login_required
    def m_push_test():
        if not can_manage_attendance(mobile_current_user()):
            abort(403)
        results = send_test(mobile_current_user().id)
        if not results:
            return jsonify({"ok": False, "msg": "Este usuario no tiene celulares con avisos activados. Tocá 'Activar avisos'."})
        ok = sum(1 for _k, r in results if r == "ok")
        detail = ", ".join(f"{k}: {r}" for k, r in results)
        return jsonify({"ok": ok > 0, "msg": f"Enviado a {ok} de {len(results)} celular(es). {detail}"})
