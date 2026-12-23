"""Rutas del aviso push: service worker, clave publica y alta del celular."""
from __future__ import annotations

from flask import Response, abort, jsonify

from services.push_service import get_keys, push_to_admins, save_subscription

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

    @app.route("/m/push/key")
    @mobile_login_required
    def m_push_key():
        if mobile_current_user().role != "admin":
            abort(403)
        return jsonify({"key": get_keys()[1]})

    @app.route("/m/push/subscribe", methods=["POST"])
    @mobile_login_required
    def m_push_subscribe():
        u = mobile_current_user()
        if u.role != "admin":
            abort(403)
        try:
            save_subscription(u.id, request.get_json(silent=True) or {})
        except ValueError as ex:
            return jsonify({"ok": False, "error": str(ex)}), 400
        return jsonify({"ok": True})

    @app.route("/m/push/test", methods=["POST"])
    @mobile_login_required
    def m_push_test():
        if mobile_current_user().role != "admin":
            abort(403)
        push_to_admins("Prueba de aviso", "Los avisos de PORA funcionan en este celular.", "/m/menu")
        return jsonify({"ok": True})
