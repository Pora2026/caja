from __future__ import annotations

from datetime import date

from flask import Response, jsonify, redirect, render_template_string, request, url_for

from services.wholesale_service import WholesaleValidationError


def register_wholesale_routes(
    app,
    *,
    login_required,
    current_user,
    mobile_current_user,
    wholesale_service,
    BASE_CSS,
) -> None:
    WHOLESALE_CSS = """
    <style>
      body{max-width:1180px;}
      .wh-actions{display:flex;gap:8px;flex-wrap:wrap;align-items:center;}
      .wh-actions form{margin:0;}
      .wh-head{display:flex;justify-content:space-between;gap:14px;align-items:center;flex-wrap:wrap;}
      .wh-msg{padding:10px 12px;border-radius:10px;margin:12px 0;background:#dff5e6;border:1px solid #85d9a1;}
      .wh-err{padding:10px 12px;border-radius:10px;margin:12px 0;background:#ffe2d6;border:1px solid #ffad84;color:#7a2d00;}
      .wh-panel{border:1px solid #ddd;border-radius:14px;padding:16px;background:#fafafa;margin-top:14px;}
      .wh-table-wrap{overflow-x:auto;}
      .wh-form{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px 16px;}
      .wh-field label{display:block;font-size:12px;color:#555;margin-bottom:5px;font-weight:bold;}
      .wh-field input,.wh-field select,.wh-field textarea{width:100%;box-sizing:border-box;padding:10px;border:1px solid #bbb;border-radius:9px;background:#fff;font-size:14px;}
      .wh-field textarea{min-height:100px;resize:vertical;}
      .wh-span2{grid-column:1/-1;}
      .wh-state-off{opacity:.62;}
      .wh-mobile-list{display:none;}
      .wh-mobile-card{border:1px solid #ddd;border-radius:12px;padding:12px;background:#fff;margin:10px 0;}
      .wh-mobile-card p{margin:5px 0;}
      .wh-label{font-size:11px;color:#666;text-transform:uppercase;letter-spacing:.03em;}
      .wh-detail-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px 18px;}
      .wh-status{display:inline-block;padding:4px 9px;border-radius:999px;border:1px solid #bbb;font-size:12px;background:#fff;}
      .wh-item{display:grid;grid-template-columns:minmax(220px,1fr) minmax(110px,160px) 100px auto;gap:8px;align-items:end;margin:8px 0;}
      .wh-item select,.wh-item input{width:100%;box-sizing:border-box;padding:10px;border:1px solid #bbb;border-radius:9px;background:#fff;font-size:14px;}
      .wh-unit{padding:10px 6px;min-height:20px;}
      .wh-days{display:flex;gap:8px;flex-wrap:wrap;}
      .wh-day{border:1px solid #ccc;border-radius:10px;padding:9px 11px;background:#fff;}
      .wh-day input{margin-right:5px;}
      .wh-order-items{margin:8px 0 0;padding-left:18px;}
      .wh-order-items li{margin:4px 0;}
      @media(max-width:720px){
        body{margin:14px auto;padding:0 10px;}
        .wh-form,.wh-detail-grid{grid-template-columns:1fr;}
        .wh-span2{grid-column:auto;}
        .wh-desktop-table{display:none;}
        .wh-mobile-list{display:block;}
        .wh-actions .btn{padding:10px 12px;}
        .wh-head{align-items:flex-start;}
        .wh-item{grid-template-columns:1fr 105px;gap:7px;align-items:end;border:1px solid #ddd;border-radius:12px;padding:10px;background:#fff;}
        .wh-item .wh-product{grid-column:1/-1;}
        .wh-item .wh-unit{padding:10px 3px;}
        .wh-item .wh-remove{grid-column:1/-1;}
        .wh-item .wh-remove .btn{width:100%;box-sizing:border-box;text-align:center;}
      }
    </style>
    """

    ITEM_ROWS_JS = """
    <script>
    (function(){
      const box = document.getElementById('itemRows');
      const template = document.getElementById('itemTemplate');
      if(!box || !template) return;

      function updateUnit(row){
        const select = row.querySelector('select[name="product_id"]');
        const unit = row.querySelector('.wh-unit-value');
        if(!select || !unit) return;
        const option = select.options[select.selectedIndex];
        unit.textContent = option && option.dataset.unitLabel ? option.dataset.unitLabel : '-';
      }
      function wire(row){
        const select = row.querySelector('select[name="product_id"]');
        const remove = row.querySelector('.remove-item');
        if(select) select.addEventListener('change', function(){ updateUnit(row); });
        if(remove) remove.addEventListener('click', function(){
          row.remove();
          if(!box.querySelector('.wh-item')) addRow();
        });
        updateUnit(row);
      }
      function addRow(){
        const fragment = template.content.cloneNode(true);
        box.appendChild(fragment);
        wire(box.lastElementChild);
      }
      document.querySelectorAll('#itemRows .wh-item').forEach(wire);
      const add = document.getElementById('addItem');
      if(add) add.addEventListener('click', addRow);
      if(!box.querySelector('.wh-item')) addRow();
    })();
    </script>
    """

    def item_editor_html():
        return """
        <div class="wh-span2">
          <div class="wh-head"><div><b>Productos</b><div class="muted">Elegí el producto y cargá la cantidad. La unidad se toma del catálogo.</div></div><button class="btn" id="addItem" type="button">+ Agregar producto</button></div>
          <div id="itemRows">
            {% for item in item_rows %}
            <div class="wh-item">
              <div class="wh-product wh-field"><label>Producto</label><select name="product_id" required><option value="">Seleccionar...</option>{% for p in products %}<option value="{{p.id}}" data-unit-label="{{unit_label(p.unit)}}" {{'selected' if item.product_id|string == p.id|string else ''}}>{{p.name}}{{' (inactivo)' if not p.is_active else ''}}</option>{% endfor %}</select></div>
              <div class="wh-field"><label>Cantidad</label><input name="quantity" inputmode="decimal" value="{{item.quantity}}" placeholder="Ej: 8,5" required></div>
              <div><div class="wh-label">Unidad</div><div class="wh-unit wh-unit-value">-</div></div>
              <div class="wh-remove"><button class="btn remove-item" type="button">Quitar</button></div>
            </div>
            {% endfor %}
          </div>
          <template id="itemTemplate">
            <div class="wh-item">
              <div class="wh-product wh-field"><label>Producto</label><select name="product_id" required><option value="">Seleccionar...</option>{% for p in products %}<option value="{{p.id}}" data-unit-label="{{unit_label(p.unit)}}">{{p.name}}{{' (inactivo)' if not p.is_active else ''}}</option>{% endfor %}</select></div>
              <div class="wh-field"><label>Cantidad</label><input name="quantity" inputmode="decimal" placeholder="Ej: 8,5" required></div>
              <div><div class="wh-label">Unidad</div><div class="wh-unit wh-unit-value">-</div></div>
              <div class="wh-remove"><button class="btn remove-item" type="button">Quitar</button></div>
            </div>
          </template>
        </div>
        """

    INDEX_HTML = """
    <!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Mayoristas - PORA</title>{{ base_css|safe }}{{ wholesale_css|safe }}</head><body>
      <div class="wh-head"><div><h1 style="margin-bottom:4px;">Mayoristas</h1><div class="muted"><a href="{{url_for('home')}}"><- Volver al menu</a></div></div>
        <div class="wh-actions"><a class="btn" href="{{url_for('wholesale_customer_new')}}">+ Nuevo cliente</a><a class="btn" href="{{url_for('wholesale_order_new')}}">+ Nuevo pedido</a><a class="btn" href="{{url_for('wholesale_orders')}}">Pedidos</a><a class="btn" href="{{url_for('wholesale_products')}}">Productos</a></div></div>
      {% if msg %}<div class="wh-msg"><b>{{msg}}</b></div>{% endif %}

      <div class="wh-panel">
        <div class="wh-head"><div><h2 style="margin:0;">Próximas entregas</h2><div class="muted">Las alertas se activan automáticamente al entrar en la ventana operativa.</div></div></div>
        <div class="wh-table-wrap wh-desktop-table" style="margin-top:12px;"><table><tr><th>Entrega</th><th>Local</th><th>Pedido</th><th>Estado</th><th></th></tr>
        {% for o in upcoming %}<tr><td class="nowrap">{{o.delivery_at.strftime('%d/%m/%Y %H:%M')}}</td><td><b>{{o.customer.business_name}}</b></td><td>{% for i in o.items %}{{format_quantity(i.quantity)}} {{unit_label(i.unit)}} {{i.product.name}}{{'; ' if not loop.last else ''}}{% endfor %}</td><td><span class="wh-status">{{status_label(o.status)}}</span></td><td><a class="btn" href="{{url_for('wholesale_order_detail', order_id=o.id)}}">Ver</a></td></tr>{% endfor %}
        {% if not upcoming %}<tr><td colspan="5" class="muted">No hay entregas pendientes cargadas.</td></tr>{% endif %}</table></div>
        <div class="wh-mobile-list">{% for o in upcoming %}<div class="wh-mobile-card"><p><b>{{o.customer.business_name}}</b></p><p>{{o.delivery_at.strftime('%d/%m/%Y %H:%M')}} · {{status_label(o.status)}}</p><ul class="wh-order-items">{% for i in o.items %}<li>{{format_quantity(i.quantity)}} {{unit_label(i.unit)}} · {{i.product.name}}</li>{% endfor %}</ul><a class="btn" href="{{url_for('wholesale_order_detail', order_id=o.id)}}">Ver pedido</a></div>{% endfor %}{% if not upcoming %}<p class="muted">No hay entregas pendientes cargadas.</p>{% endif %}</div>
      </div>

      <div class="wh-panel">
        <div class="wh-head"><div><h2 style="margin:0;">Clientes mayoristas</h2><div class="muted">Clientes, recurrencias e historial de pedidos.</div></div><a class="btn" href="{{url_for('wholesale_index', inactive=0 if include_inactive else 1)}}">{{'Ocultar inactivos' if include_inactive else 'Mostrar inactivos'}}</a></div>
        <div class="wh-table-wrap wh-desktop-table" style="margin-top:12px;"><table><tr><th>Fecha</th><th>Local</th><th>Responsable</th><th>Contacto</th><th>Teléfono</th><th>Último pedido</th><th>Pedido recurrente</th><th></th></tr>
        {% for row in rows %}{% set c=row.customer %}<tr class="{{'wh-state-off' if not c.is_active else ''}}"><td>{{c.registered_on}}</td><td><b>{{c.business_name}}</b></td><td>{{c.responsible_name}}</td><td>{{c.contact_person or '-'}}</td><td>{% if c.phone %}<a href="tel:{{row.phone_digits}}">{{c.phone}}</a>{% else %}-{% endif %}</td><td>{{row.last_order.delivery_at.strftime('%d/%m/%Y') if row.last_order else '-'}}</td><td>{{'Sí' if row.has_recurring else 'No'}}</td><td><a class="btn" href="{{url_for('wholesale_customer_detail', customer_id=c.id)}}">Ver</a></td></tr>{% endfor %}
        {% if not rows %}<tr><td colspan="8" class="muted">Todavía no hay clientes cargados.</td></tr>{% endif %}</table></div>
        <div class="wh-mobile-list">{% for row in rows %}{% set c=row.customer %}<div class="wh-mobile-card {{'wh-state-off' if not c.is_active else ''}}"><p><b>{{c.business_name}}</b></p><p>{{c.responsible_name}} · {{c.contact_person or '-'}}</p>{% if c.phone %}<p><a href="tel:{{row.phone_digits}}">{{c.phone}}</a></p>{% endif %}<p><span class="chip">Recurrente: {{'Sí' if row.has_recurring else 'No'}}</span></p><p class="muted">Último pedido: {{row.last_order.delivery_at.strftime('%d/%m/%Y') if row.last_order else '-'}}</p><a class="btn" href="{{url_for('wholesale_customer_detail', customer_id=c.id)}}">Ver cliente</a></div>{% endfor %}</div>
      </div>
    </body></html>
    """

    CUSTOMER_FORM_HTML = """
    <!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>{{title}} - PORA</title>{{base_css|safe}}{{wholesale_css|safe}}</head><body>
      <div><h1>{{title}}</h1><div class="muted"><a href="{{back}}"><- Volver</a></div></div>{% if err %}<div class="wh-err"><b>{{err}}</b></div>{% endif %}
      <div class="wh-panel"><form method="post" class="wh-form"><div class="wh-field"><label>Fecha</label><input type="date" name="registered_on" value="{{values.registered_on}}" required></div><div class="wh-field"><label>Nombre del local</label><input name="business_name" value="{{values.business_name}}" maxlength="160" required></div><div class="wh-field"><label>Titular / responsable</label><input name="responsible_name" value="{{values.responsible_name}}" maxlength="120" required></div><div class="wh-field"><label>Persona de contacto</label><input name="contact_person" value="{{values.contact_person}}" maxlength="120"></div><div class="wh-field"><label>Teléfono</label><input name="phone" value="{{values.phone}}" maxlength="60" inputmode="tel"></div><div class="wh-field"><label>Dirección</label><input name="address" value="{{values.address}}" maxlength="250"></div><div class="wh-field wh-span2"><label>Notas</label><textarea name="notes">{{values.notes}}</textarea></div><div class="wh-span2 wh-actions"><button class="btn" type="submit">Guardar</button><a class="btn" href="{{back}}">Cancelar</a></div></form></div>
    </body></html>
    """

    CUSTOMER_DETAIL_HTML = """
    <!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>{{c.business_name}} - Mayoristas</title>{{base_css|safe}}{{wholesale_css|safe}}</head><body>
      <div class="wh-head"><div><h1 style="margin-bottom:4px;">{{c.business_name}}</h1><div class="muted"><a href="{{url_for('wholesale_index')}}"><- Volver a Mayoristas</a></div></div><div class="wh-actions">{% if c.is_active %}<a class="btn" href="{{url_for('wholesale_order_new', customer_id=c.id)}}">+ Nuevo pedido</a><a class="btn" href="{{url_for('wholesale_recurring_new', customer_id=c.id)}}">+ Pedido recurrente</a>{% endif %}<a class="btn" href="{{url_for('wholesale_customer_edit', customer_id=c.id)}}">Editar</a></div></div>
      {% if msg %}<div class="wh-msg"><b>{{msg}}</b></div>{% endif %}
      <div class="wh-panel wh-detail-grid"><div><div class="wh-label">Fecha</div><b>{{c.registered_on}}</b></div><div><div class="wh-label">Estado</div><b>{{'Activo' if c.is_active else 'Inactivo'}}</b></div><div><div class="wh-label">Titular / responsable</div><b>{{c.responsible_name}}</b></div><div><div class="wh-label">Persona de contacto</div><b>{{c.contact_person or '-'}}</b></div><div><div class="wh-label">Teléfono</div>{% if c.phone %}<a href="tel:{{phone_digits}}"><b>{{c.phone}}</b></a>{% else %}-{% endif %}</div><div><div class="wh-label">Dirección</div><b>{{c.address or '-'}}</b></div><div><div class="wh-label">Pedido recurrente</div><b>{{'Sí' if has_recurring else 'No'}}</b></div><div class="wh-span2"><div class="wh-label">Notas</div><div>{{c.notes or '-'}}</div></div></div>
      <div class="wh-actions" style="margin-top:12px;"><form method="post" action="{{url_for('wholesale_customer_state', customer_id=c.id)}}"><input type="hidden" name="active" value="{{0 if c.is_active else 1}}"><button class="btn" type="submit">{{'Desactivar cliente' if c.is_active else 'Restaurar cliente'}}</button></form>{% if phone_digits %}<a class="btn" href="https://wa.me/{{phone_digits}}" target="_blank" rel="noopener">WhatsApp</a>{% endif %}</div>

      <div class="wh-panel"><div class="wh-head"><div><h2 style="margin:0;">Pedidos recurrentes</h2><div class="muted">Cada plan puede tener distintos días, horario y productos.</div></div></div>
        {% for p in recurring_plans %}<div class="wh-mobile-card {{'wh-state-off' if not p.is_active else ''}}"><div class="wh-head"><div><b>{{recurring_days_text(p)}} · {{p.delivery_time.strftime('%H:%M')}}</b><div class="muted">{{'Activo' if p.is_active else 'Inactivo'}}</div></div><div class="wh-actions"><a class="btn" href="{{url_for('wholesale_recurring_edit', plan_id=p.id)}}">Editar</a><form method="post" action="{{url_for('wholesale_recurring_state', plan_id=p.id)}}"><input type="hidden" name="active" value="{{0 if p.is_active else 1}}"><button class="btn" type="submit">{{'Desactivar' if p.is_active else 'Restaurar'}}</button></form></div></div><ul class="wh-order-items">{% for i in p.items %}<li>{{format_quantity(i.quantity)}} {{unit_label(i.unit)}} · {{i.product.name}}</li>{% endfor %}</ul></div>{% endfor %}
        {% if not recurring_plans %}<p class="muted">No tiene pedidos recurrentes configurados.</p>{% endif %}
      </div>

      <div class="wh-panel"><div class="wh-head"><div><h2 style="margin:0;">Historial de pedidos</h2></div></div>
        <div class="wh-table-wrap wh-desktop-table" style="margin-top:10px;"><table><tr><th>Pedido</th><th>Entrega</th><th>Productos</th><th>Estado</th><th></th></tr>{% for o in orders %}<tr><td>{{o.order_date.strftime('%d/%m/%Y')}}</td><td>{{o.delivery_at.strftime('%d/%m/%Y %H:%M')}}</td><td>{% for i in o.items %}{{format_quantity(i.quantity)}} {{unit_label(i.unit)}} {{i.product.name}}{{'; ' if not loop.last else ''}}{% endfor %}</td><td>{{status_label(o.status)}}</td><td><a class="btn" href="{{url_for('wholesale_order_detail', order_id=o.id)}}">Ver</a></td></tr>{% endfor %}{% if not orders %}<tr><td colspan="5" class="muted">Todavía no hay pedidos.</td></tr>{% endif %}</table></div>
        <div class="wh-mobile-list">{% for o in orders %}<div class="wh-mobile-card"><p><b>Entrega {{o.delivery_at.strftime('%d/%m/%Y %H:%M')}}</b></p><p>{{status_label(o.status)}}</p><ul class="wh-order-items">{% for i in o.items %}<li>{{format_quantity(i.quantity)}} {{unit_label(i.unit)}} · {{i.product.name}}</li>{% endfor %}</ul><a class="btn" href="{{url_for('wholesale_order_detail', order_id=o.id)}}">Ver pedido</a></div>{% endfor %}</div>
      </div>
    </body></html>
    """

    PRODUCTS_HTML = """
    <!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Productos mayoristas</title>{{base_css|safe}}{{wholesale_css|safe}}</head><body>
      <div class="wh-head"><div><h1>Productos mayoristas</h1><div class="muted"><a href="{{url_for('wholesale_index')}}"><- Volver a Mayoristas</a></div></div><div class="wh-actions"><a class="btn" href="{{url_for('wholesale_product_new')}}">+ Agregar producto</a><a class="btn" href="{{url_for('wholesale_products', inactive=0 if include_inactive else 1)}}">{{'Ocultar inactivos' if include_inactive else 'Mostrar inactivos'}}</a></div></div>{% if msg %}<div class="wh-msg"><b>{{msg}}</b></div>{% endif %}
      <div class="wh-panel"><div class="wh-table-wrap wh-desktop-table"><table><tr><th>Producto</th><th>Unidad</th><th>Estado</th><th></th></tr>{% for p in products %}<tr class="{{'wh-state-off' if not p.is_active else ''}}"><td><b>{{p.name}}</b></td><td>{{unit_label(p.unit)}}</td><td>{{'Activo' if p.is_active else 'Inactivo'}}</td><td class="wh-actions"><a class="btn" href="{{url_for('wholesale_product_edit', product_id=p.id)}}">Editar</a><form method="post" action="{{url_for('wholesale_product_state', product_id=p.id)}}"><input type="hidden" name="active" value="{{0 if p.is_active else 1}}"><button class="btn" type="submit">{{'Desactivar' if p.is_active else 'Restaurar'}}</button></form></td></tr>{% endfor %}{% if not products %}<tr><td colspan="4" class="muted">Todavía no hay productos cargados.</td></tr>{% endif %}</table></div>
      <div class="wh-mobile-list">{% for p in products %}<div class="wh-mobile-card {{'wh-state-off' if not p.is_active else ''}}"><p><b>{{p.name}}</b></p><p>{{unit_label(p.unit)}} · {{'Activo' if p.is_active else 'Inactivo'}}</p><div class="wh-actions"><a class="btn" href="{{url_for('wholesale_product_edit', product_id=p.id)}}">Editar</a><form method="post" action="{{url_for('wholesale_product_state', product_id=p.id)}}"><input type="hidden" name="active" value="{{0 if p.is_active else 1}}"><button class="btn" type="submit">{{'Desactivar' if p.is_active else 'Restaurar'}}</button></form></div></div>{% endfor %}</div></div>
    </body></html>
    """

    PRODUCT_FORM_HTML = """
    <!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>{{title}}</title>{{base_css|safe}}{{wholesale_css|safe}}</head><body><div><h1>{{title}}</h1><div class="muted"><a href="{{url_for('wholesale_products')}}"><- Volver a Productos</a></div></div>{% if err %}<div class="wh-err"><b>{{err}}</b></div>{% endif %}<div class="wh-panel"><form method="post" class="wh-form"><div class="wh-field"><label>Producto</label><input name="name" value="{{values.name}}" maxlength="160" required></div><div class="wh-field"><label>Unidad predeterminada</label><select name="unit"><option value="KG" {{'selected' if values.unit=='KG' else ''}}>kg</option><option value="UNITS" {{'selected' if values.unit=='UNITS' else ''}}>unidades</option></select></div><div class="wh-span2 wh-actions"><button class="btn" type="submit">Guardar</button><a class="btn" href="{{url_for('wholesale_products')}}">Cancelar</a></div></form></div></body></html>
    """

    ORDER_FORM_HTML = """
    <!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>{{title}}</title>{{base_css|safe}}{{wholesale_css|safe}}</head><body>
      <div><h1>{{title}}</h1><div class="muted"><a href="{{back}}"><- Volver</a></div></div>{% if err %}<div class="wh-err"><b>{{err}}</b></div>{% endif %}
      {% if not customers %}<div class="wh-err"><b>Primero necesitás cargar al menos un cliente activo.</b></div>{% endif %}{% if not products %}<div class="wh-err"><b>Primero necesitás cargar al menos un producto activo.</b></div>{% endif %}
      <div class="wh-panel"><form method="post" class="wh-form"><div class="wh-field"><label>Cliente</label><select name="customer_id" required><option value="">Seleccionar...</option>{% for c in customers %}<option value="{{c.id}}" {{'selected' if values.customer_id|string==c.id|string else ''}}>{{c.business_name}} · {{c.responsible_name}}</option>{% endfor %}</select></div><div class="wh-field"><label>Fecha del pedido</label><input type="date" name="order_date" value="{{values.order_date}}" required></div><div class="wh-field"><label>Fecha de entrega</label><input type="date" name="delivery_date" value="{{values.delivery_date}}" required></div><div class="wh-field"><label>Hora pactada</label><input type="time" name="delivery_time" value="{{values.delivery_time}}" required></div><div class="wh-field"><label>Estado</label><select name="status">{% for code,label in editable_statuses %}<option value="{{code}}" {{'selected' if values.status==code else ''}}>{{label}}</option>{% endfor %}</select></div><div></div>""" + item_editor_html() + """<div class="wh-field wh-span2"><label>Observaciones</label><textarea name="notes">{{values.notes}}</textarea></div><div class="wh-span2 wh-actions"><button class="btn" type="submit" {{'disabled' if not customers or not products else ''}}>Guardar pedido</button><a class="btn" href="{{back}}">Cancelar</a></div></form></div>""" + ITEM_ROWS_JS + """
    </body></html>
    """

    ORDER_DETAIL_HTML = """
    <!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Pedido #{{o.id}}</title>{{base_css|safe}}{{wholesale_css|safe}}</head><body>
      <div class="wh-head"><div><h1>Pedido #{{o.id}}</h1><div class="muted"><a href="{{url_for('wholesale_customer_detail', customer_id=o.customer_id)}}"><- Volver al cliente</a></div></div><div class="wh-actions"><a class="btn" href="{{url_for('wholesale_order_edit', order_id=o.id)}}">Editar</a></div></div>{% if msg %}<div class="wh-msg"><b>{{msg}}</b></div>{% endif %}
      <div class="wh-panel wh-detail-grid"><div><div class="wh-label">Cliente</div><b>{{o.customer.business_name}}</b></div><div><div class="wh-label">Estado</div><span class="wh-status">{{status_label(o.status)}}</span></div><div><div class="wh-label">Fecha pedido</div><b>{{o.order_date.strftime('%d/%m/%Y')}}</b></div><div><div class="wh-label">Entrega pactada</div><b>{{o.delivery_at.strftime('%d/%m/%Y %H:%M')}}</b></div><div class="wh-span2"><div class="wh-label">Productos</div><ul class="wh-order-items">{% for i in o.items %}<li><b>{{format_quantity(i.quantity)}} {{unit_label(i.unit)}}</b> · {{i.product.name}}</li>{% endfor %}</ul></div><div class="wh-span2"><div class="wh-label">Observaciones</div>{{o.notes or '-'}}</div>{% if o.recurring_plan_id %}<div class="wh-span2"><span class="chip">Generado desde pedido recurrente</span></div>{% endif %}</div>
    </body></html>
    """

    ORDERS_HTML = """
    <!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Pedidos mayoristas</title>{{base_css|safe}}{{wholesale_css|safe}}</head><body>
      <div class="wh-head"><div><h1>Pedidos mayoristas</h1><div class="muted"><a href="{{url_for('wholesale_index')}}"><- Volver a Mayoristas</a></div></div><a class="btn" href="{{url_for('wholesale_order_new')}}">+ Nuevo pedido</a></div>
      <div class="wh-panel"><div class="wh-table-wrap wh-desktop-table"><table><tr><th>Pedido</th><th>Entrega</th><th>Local</th><th>Productos</th><th>Estado</th><th></th></tr>{% for o in orders %}<tr><td>{{o.order_date.strftime('%d/%m/%Y')}}</td><td>{{o.delivery_at.strftime('%d/%m/%Y %H:%M')}}</td><td><b>{{o.customer.business_name}}</b></td><td>{% for i in o.items %}{{format_quantity(i.quantity)}} {{unit_label(i.unit)}} {{i.product.name}}{{'; ' if not loop.last else ''}}{% endfor %}</td><td>{{status_label(o.status)}}</td><td><a class="btn" href="{{url_for('wholesale_order_detail', order_id=o.id)}}">Ver</a></td></tr>{% endfor %}{% if not orders %}<tr><td colspan="6" class="muted">Todavía no hay pedidos.</td></tr>{% endif %}</table></div><div class="wh-mobile-list">{% for o in orders %}<div class="wh-mobile-card"><p><b>{{o.customer.business_name}}</b></p><p>Entrega {{o.delivery_at.strftime('%d/%m/%Y %H:%M')}}</p><p>{{status_label(o.status)}}</p><ul class="wh-order-items">{% for i in o.items %}<li>{{format_quantity(i.quantity)}} {{unit_label(i.unit)}} · {{i.product.name}}</li>{% endfor %}</ul><a class="btn" href="{{url_for('wholesale_order_detail', order_id=o.id)}}">Ver pedido</a></div>{% endfor %}</div></div>
    </body></html>
    """

    RECURRING_FORM_HTML = """
    <!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>{{title}}</title>{{base_css|safe}}{{wholesale_css|safe}}</head><body>
      <div><h1>{{title}}</h1><div class="muted"><a href="{{back}}"><- Volver a {{customer.business_name}}</a></div></div>{% if err %}<div class="wh-err"><b>{{err}}</b></div>{% endif %}
      {% if not products %}<div class="wh-err"><b>Primero necesitás cargar al menos un producto activo.</b></div>{% endif %}
      <div class="wh-panel"><form method="post" class="wh-form"><div class="wh-field"><label>Cliente</label><input value="{{customer.business_name}}" disabled></div><div class="wh-field"><label>Hora de entrega</label><input type="time" name="delivery_time" value="{{values.delivery_time}}" required></div><div class="wh-span2"><div class="wh-label" style="margin-bottom:6px;">Días de entrega</div><div class="wh-days">{% for field,label in weekdays %}<label class="wh-day"><input type="checkbox" name="{{field}}" value="1" {{'checked' if values[field] else ''}}> {{label}}</label>{% endfor %}</div></div>""" + item_editor_html() + """<div class="wh-span2 wh-actions"><button class="btn" type="submit" {{'disabled' if not products else ''}}>Guardar recurrencia</button><a class="btn" href="{{back}}">Cancelar</a></div></form></div>""" + ITEM_ROWS_JS + """
    </body></html>
    """

    WHOLESALE_ALERTS_JS = r"""
(function(){
  'use strict';
  if (window.__poraWholesaleAlertsLoaded) return;
  window.__poraWholesaleAlertsLoaded = true;

  const API = '/mayoristas/api/alertas';
  const POLL_MS = 2 * 60 * 1000;
  const OVERDUE_REPEAT_MS = 5 * 60 * 1000;
  const STORAGE_ENABLED = 'pora_wh_sound_enabled';
  const STORAGE_SOUND = 'pora_wh_sound_model';
  const STORAGE_VOLUME = 'pora_wh_sound_volume';
  const SOUND_MODELS = [
    {id:'bell', label:'Campana'},
    {id:'double', label:'Doble tono'},
    {id:'short', label:'Beep corto'},
    {id:'triple', label:'Triple aviso'},
    {id:'soft', label:'Timbre suave'}
  ];
  const VOLUME_LEVELS = [
    {id:'low', label:'Bajo', gain:0.14},
    {id:'medium', label:'Medio', gain:0.28},
    {id:'high', label:'Alto', gain:0.50}
  ];

  let baseTitle = document.title || 'PORA';
  let audioContext = null;
  let authenticated = false;
  let pollingTimer = null;
  let pollingDisabled = false;
  let settingsBuilt = false;
  let notifiedLevels = new Map();
  let overdueLastPlayed = new Map();

  function el(tag, cls, text){
    const node = document.createElement(tag);
    if(cls) node.className = cls;
    if(text !== undefined && text !== null) node.textContent = text;
    return node;
  }

  function readEnabled(){
    const stored = window.localStorage.getItem(STORAGE_ENABLED);
    return stored === null ? true : stored === '1';
  }

  function writeEnabled(value){
    window.localStorage.setItem(STORAGE_ENABLED, value ? '1' : '0');
  }

  function readSoundModel(){
    const stored = window.localStorage.getItem(STORAGE_SOUND) || 'bell';
    return SOUND_MODELS.some(x => x.id === stored) ? stored : 'bell';
  }

  function writeSoundModel(value){
    const safe = SOUND_MODELS.some(x => x.id === value) ? value : 'bell';
    window.localStorage.setItem(STORAGE_SOUND, safe);
  }

  function readVolume(){
    const stored = window.localStorage.getItem(STORAGE_VOLUME) || 'high';
    return VOLUME_LEVELS.some(x => x.id === stored) ? stored : 'high';
  }

  function writeVolume(value){
    const safe = VOLUME_LEVELS.some(x => x.id === value) ? value : 'high';
    window.localStorage.setItem(STORAGE_VOLUME, safe);
  }

  function currentVolumeGain(){
    const level = VOLUME_LEVELS.find(x => x.id === readVolume());
    return level ? level.gain : 0.50;
  }

  function ensureAudioContext(){
    if(!readEnabled()) return null;
    const Ctx = window.AudioContext || window.webkitAudioContext;
    if(!Ctx) return null;
    if(!audioContext) audioContext = new Ctx();
    if(audioContext.state === 'suspended'){
      audioContext.resume().catch(()=>{});
    }
    return audioContext;
  }

  function tone(ctx, frequency, startOffset, duration, volume, type='sine'){
    const osc = ctx.createOscillator();
    const gain = ctx.createGain();
    const startAt = ctx.currentTime + startOffset;
    const stopAt = startAt + duration;
    osc.type = type;
    osc.frequency.setValueAtTime(frequency, startAt);
    gain.gain.setValueAtTime(0.0001, startAt);
    gain.gain.exponentialRampToValueAtTime(Math.max(volume, 0.0002), startAt + Math.min(0.025, duration / 3));
    gain.gain.exponentialRampToValueAtTime(0.0001, stopAt);
    osc.connect(gain);
    gain.connect(ctx.destination);
    osc.start(startAt);
    osc.stop(stopAt + 0.02);
  }

  function playPattern(model, level='URGENT'){
    if(!readEnabled()) return false;
    const ctx = ensureAudioContext();
    if(!ctx || ctx.state === 'suspended') return false;
    const boost = level === 'OVERDUE' ? 1.12 : 1;
    const v = Math.min(0.60, currentVolumeGain() * boost);

    if(model === 'double'){
      tone(ctx, 660, 0.00, 0.18, v, 'sine');
      tone(ctx, 880, 0.24, 0.22, v, 'sine');
    }else if(model === 'short'){
      tone(ctx, 900, 0.00, 0.16, v, 'square');
    }else if(model === 'triple'){
      tone(ctx, 720, 0.00, 0.12, v, 'triangle');
      tone(ctx, 720, 0.18, 0.12, v, 'triangle');
      tone(ctx, 900, 0.36, 0.18, v, 'triangle');
    }else if(model === 'soft'){
      tone(ctx, 523.25, 0.00, 0.28, v * 0.75, 'sine');
      tone(ctx, 659.25, 0.18, 0.34, v * 0.68, 'sine');
    }else{
      tone(ctx, 784, 0.00, 0.20, v, 'sine');
      tone(ctx, 1046.5, 0.16, 0.34, v * 0.85, 'sine');
    }

    if(level === 'OVERDUE'){
      const delay = 0.70;
      if(model === 'short'){
        tone(ctx, 900, delay, 0.16, v, 'square');
      }else{
        tone(ctx, 880, delay, 0.18, v, 'triangle');
        tone(ctx, 660, delay + 0.22, 0.24, v, 'triangle');
      }
    }
    return true;
  }

  function previewSound(){
    ensureAudioContext();
    playPattern(readSoundModel(), 'URGENT');
  }

  function ensureStyles(){
    if(document.getElementById('pora-wh-alert-style')) return;
    const style = document.createElement('style');
    style.id = 'pora-wh-alert-style';
    style.textContent = `
      #pora-wh-alerts{position:fixed;top:12px;right:12px;width:min(520px,calc(100vw - 24px));z-index:99999;display:flex;flex-direction:column;gap:10px;pointer-events:none}
      .pora-wh-alert{position:relative;pointer-events:auto;border:1px solid rgba(0,0,0,.18);border-radius:14px;padding:12px 14px;box-shadow:0 10px 30px rgba(0,0,0,.24);font-family:Arial,sans-serif;color:#111}
      .pora-wh-alert.upcoming{background:#fff4c2;border-color:#e6bf3c}
      .pora-wh-alert.urgent{background:#ffe0b5;border-color:#e89a32}
      .pora-wh-alert.overdue{background:#ffd2d2;border-color:#dc5a5a}
      .pora-wh-alert-title{font-size:15px;font-weight:800;margin-bottom:5px}
      .pora-wh-alert-main{font-size:14px;line-height:1.35}
      .pora-wh-alert-meta{font-size:12px;color:#555;margin-top:4px;line-height:1.35}
      .pora-wh-alert-actions{display:flex;gap:8px;flex-wrap:wrap;margin-top:10px}
      .pora-wh-alert-btn{appearance:none;border:1px solid #999;background:#fff;color:#111;border-radius:9px;padding:8px 11px;font-weight:700;font-size:13px;cursor:pointer;text-decoration:none}
      .pora-wh-alert-btn.primary{background:#111;color:#fff;border-color:#111}
      .pora-wh-alert-btn:disabled{opacity:.55;cursor:wait}
      #pora-wh-sound-control{position:fixed;right:12px;bottom:12px;z-index:100000;font-family:Arial,sans-serif}
      .pora-wh-sound-toggle{border:1px solid #999;border-radius:999px;padding:9px 12px;background:#fff;box-shadow:0 5px 18px rgba(0,0,0,.18);font-weight:700;cursor:pointer;color:#111}
      .pora-wh-sound-panel{display:none;position:absolute;right:0;bottom:46px;width:min(310px,calc(100vw - 24px));box-sizing:border-box;background:#fff;border:1px solid #bbb;border-radius:14px;padding:13px;box-shadow:0 10px 30px rgba(0,0,0,.24);color:#111}
      .pora-wh-sound-panel.open{display:block}
      .pora-wh-sound-title{font-weight:800;font-size:14px;margin-bottom:10px}
      .pora-wh-sound-row{display:flex;align-items:center;justify-content:space-between;gap:10px;margin:9px 0;font-size:13px}
      .pora-wh-sound-row select{min-width:150px;padding:7px;border:1px solid #aaa;border-radius:8px;background:#fff}
      .pora-wh-sound-preview{width:100%;border:1px solid #999;background:#f6f6f6;border-radius:9px;padding:8px 10px;font-weight:700;cursor:pointer;margin-top:8px}
      .pora-wh-sound-note{font-size:11px;color:#666;line-height:1.35;margin-top:8px}
      .pora-wh-alert-x{position:absolute;top:6px;right:8px;width:30px;height:30px;border:0;border-radius:50%;background:rgba(0,0,0,.12);color:#111;font-size:20px;line-height:28px;cursor:pointer;padding:0}.pora-wh-alert-x:hover{background:rgba(0,0,0,.25)}.pora-wh-alert-title{padding-right:34px}
@media(max-width:720px){#pora-wh-alerts{top:8px;right:8px;width:calc(100vw - 16px)}.pora-wh-alert{padding:12px}.pora-wh-alert-actions{display:grid;grid-template-columns:1fr 1fr}.pora-wh-alert-btn{text-align:center}#pora-wh-sound-control{right:8px;bottom:8px}.pora-wh-sound-panel{right:0;width:min(310px,calc(100vw - 16px))}}
    `;
    document.head.appendChild(style);
  }

  function updateSoundToggleLabel(){
    const button = document.querySelector('#pora-wh-sound-control .pora-wh-sound-toggle');
    if(!button) return;
    if(!readEnabled()){
      button.textContent = '🔇 Alertas sonoras';
      return;
    }
    const model = SOUND_MODELS.find(x => x.id === readSoundModel());
    button.textContent = `🔊 ${model ? model.label : 'Alertas sonoras'}`;
  }

  function ensureSoundSettings(){
    if(settingsBuilt || !authenticated) return;
    settingsBuilt = true;

    const wrap = el('div');
    wrap.id = 'pora-wh-sound-control';
    const toggle = el('button','pora-wh-sound-toggle');
    toggle.type = 'button';

    const panel = el('div','pora-wh-sound-panel');
    panel.appendChild(el('div','pora-wh-sound-title','Alertas sonoras de Mayoristas'));

    const enabledRow = el('label','pora-wh-sound-row');
    enabledRow.appendChild(el('span','', 'Activar sonidos'));
    const enabled = document.createElement('input');
    enabled.type = 'checkbox';
    enabled.checked = readEnabled();
    enabledRow.appendChild(enabled);
    panel.appendChild(enabledRow);

    const soundRow = el('label','pora-wh-sound-row');
    soundRow.appendChild(el('span','', 'Sonido'));
    const select = document.createElement('select');
    SOUND_MODELS.forEach(model => {
      const option = document.createElement('option');
      option.value = model.id;
      option.textContent = model.label;
      option.selected = model.id === readSoundModel();
      select.appendChild(option);
    });
    soundRow.appendChild(select);
    panel.appendChild(soundRow);

    const volumeRow = el('label','pora-wh-sound-row');
    volumeRow.appendChild(el('span','', 'Volumen'));
    const volumeSelect = document.createElement('select');
    VOLUME_LEVELS.forEach(level => {
      const option = document.createElement('option');
      option.value = level.id;
      option.textContent = level.label;
      option.selected = level.id === readVolume();
      volumeSelect.appendChild(option);
    });
    volumeRow.appendChild(volumeSelect);
    panel.appendChild(volumeRow);

    const preview = el('button','pora-wh-sound-preview','▶ Probar sonido');
    preview.type = 'button';
    panel.appendChild(preview);
    panel.appendChild(el('div','pora-wh-sound-note','El aviso de preparación de 8 h es visual. Al marcar En preparación se silencia hasta 15 min antes. El aviso de envío suena y, si vence sin confirmación, vuelve a sonar cada 5 min.'));

    toggle.addEventListener('click',()=>{
      ensureAudioContext();
      panel.classList.toggle('open');
    });
    enabled.addEventListener('change',()=>{
      writeEnabled(enabled.checked);
      select.disabled = !enabled.checked;
      volumeSelect.disabled = !enabled.checked;
      preview.disabled = !enabled.checked;
      updateSoundToggleLabel();
      if(enabled.checked){
        ensureAudioContext();
        previewSound();
      }
    });
    select.addEventListener('change',()=>{
      writeSoundModel(select.value);
      updateSoundToggleLabel();
      previewSound();
    });
    volumeSelect.addEventListener('change',()=>{
      writeVolume(volumeSelect.value);
      previewSound();
    });
    preview.addEventListener('click',()=>previewSound());
    document.addEventListener('click',(event)=>{
      if(!wrap.contains(event.target)) panel.classList.remove('open');
    });

    select.disabled = !enabled.checked;
    volumeSelect.disabled = !enabled.checked;
    preview.disabled = !enabled.checked;
    wrap.appendChild(toggle);
    wrap.appendChild(panel);
    document.body.appendChild(wrap);
    updateSoundToggleLabel();
  }

  function ensureBox(){
    let box = document.getElementById('pora-wh-alerts');
    if(!box){
      box = el('div');
      box.id = 'pora-wh-alerts';
      box.setAttribute('aria-live','assertive');
      document.body.appendChild(box);
    }
    return box;
  }

  function levelClass(level){
    if(level === 'OVERDUE') return 'overdue';
    if(level === 'URGENT') return 'urgent';
    return 'upcoming';
  }

  function levelIcon(level){
    if(level === 'OVERDUE') return '🔴';
    if(level === 'URGENT') return '🟠';
    return '🟡';
  }

  function maybePlaySounds(alerts){
    const currentIds = new Set();
    const now = Date.now();

    (alerts || []).forEach(a => {
      const id = String(a.order_id);
      currentIds.add(id);
      const notifiedLevel = notifiedLevels.get(id);

      if(a.level === 'URGENT' && notifiedLevel !== 'URGENT'){
        if(playPattern(readSoundModel(), 'URGENT')){
          notifiedLevels.set(id, 'URGENT');
        }
      }

      if(a.level === 'OVERDUE'){
        const last = overdueLastPlayed.get(id) || 0;
        if(notifiedLevel !== 'OVERDUE' || now - last >= OVERDUE_REPEAT_MS){
          if(playPattern(readSoundModel(), 'OVERDUE')){
            notifiedLevels.set(id, 'OVERDUE');
            overdueLastPlayed.set(id, now);
          }
        }
      }else{
        overdueLastPlayed.delete(id);
      }
    });

    Array.from(notifiedLevels.keys()).forEach(id => {
      if(!currentIds.has(id)) notifiedLevels.delete(id);
    });
    Array.from(overdueLastPlayed.keys()).forEach(id => {
      if(!currentIds.has(id)) overdueLastPlayed.delete(id);
    });
  }

  async function postAction(orderId, action, button){
    let endpoint;

    if(action === 'START_PREPARING'){
      endpoint = `/mayoristas/api/pedidos/${orderId}/en-preparacion`;
    }else if(action === 'CONFIRM_SENT'){
      endpoint = `/mayoristas/api/pedidos/${orderId}/confirmar-enviado`;
    }else if(action === 'CONFIRM_DELIVERED'){
      endpoint = `/mayoristas/api/pedidos/${orderId}/confirmar-entregado`;
    }else{
      throw new Error(`Acción mayorista desconocida: ${action}`);
    }
    if(button) button.disabled = true;
    try{
      const response = await fetch(endpoint, {method:'POST', credentials:'same-origin', headers:{'Accept':'application/json'}});
      const data = await response.json().catch(()=>({}));
      if(!response.ok){
        window.alert(data.error || 'No se pudo registrar la confirmación.');
      }
    }catch(err){
      window.alert('No se pudo conectar con PORÁ para registrar la confirmación.');
    }
    await refreshAlerts();
  }

  async function cancelOrder(orderId, button){
    if(!window.confirm('¿Cancelar este pedido? Esta acción detendrá sus alertas.')) return;
    if(button) button.disabled = true;
    try{
      const response = await fetch(`/mayoristas/api/pedidos/${orderId}/cancelar`, {
        method:'POST',
        credentials:'same-origin',
        headers:{'Accept':'application/json'}
      });
      const data = await response.json().catch(()=>({}));
      if(!response.ok){
        window.alert(data.error || 'No se pudo cancelar el pedido.');
      }
    }catch(err){
      window.alert('No se pudo conectar con PORÁ para cancelar el pedido.');
    }
    await refreshAlerts();
  }

  const DISMISS_KEY = 'pora_wh_dismissed';
  const DISMISS_MS = 30 * 60 * 1000;
  function readDismissed(){
    try{
      const raw = JSON.parse(window.localStorage.getItem(DISMISS_KEY) || '{}');
      const now = Date.now();
      Object.keys(raw).forEach(k => { if(now - raw[k] > DISMISS_MS) delete raw[k]; });
      return raw;
    }catch(e){ return {}; }
  }
  function dismissAlert(a){
    const raw = readDismissed();
    raw[`${a.order_id}:${a.level}`] = Date.now();
    window.localStorage.setItem(DISMISS_KEY, JSON.stringify(raw));
  }

  function render(alerts){
    const hidden = readDismissed();
    alerts = (alerts || []).filter(a => !hidden[`${a.order_id}:${a.level}`]);
    const box = ensureBox();
    box.replaceChildren();
    if(!alerts || !alerts.length){
      document.title = baseTitle;
      return;
    }
    document.title = `🔔 ${alerts.length} · ${baseTitle}`;

    alerts.forEach(a => {
      const card = el('div', `pora-wh-alert ${levelClass(a.level)}`);
      const closeBtn = el('button','pora-wh-alert-x','\u00d7');
      closeBtn.type = 'button';
      closeBtn.title = 'Cerrar este aviso por 30 minutos';
      closeBtn.setAttribute('aria-label','Cerrar aviso');
      closeBtn.addEventListener('click',()=>{ dismissAlert(a); card.remove(); if(!box.children.length){ document.title = baseTitle; } });
      card.appendChild(closeBtn);
      card.appendChild(el('div','pora-wh-alert-title',`${levelIcon(a.level)} ${a.title}`));
      const person = a.person_name ? ` · ${a.person_name}` : '';
      card.appendChild(el('div','pora-wh-alert-main',`${a.business_name}${person}`));
      card.appendChild(el('div','pora-wh-alert-meta',`Entrega pactada: ${a.delivery_label}`));
      if(a.items_summary){
        card.appendChild(el('div','pora-wh-alert-meta',a.items_summary));
      }
      const actions = el('div','pora-wh-alert-actions');
      if(a.action && a.action_label){
        const actionBtn = el('button','pora-wh-alert-btn primary',a.action_label);
        actionBtn.type = 'button';
        actionBtn.addEventListener('click',()=>postAction(a.order_id,a.action,actionBtn));
        actions.appendChild(actionBtn);
      }
      const modify = el('a','pora-wh-alert-btn','Modificar pedido');
      modify.href = `/mayoristas/pedidos/${a.order_id}/editar`;
      actions.appendChild(modify);

      const cancel = el('button','pora-wh-alert-btn','Cancelar pedido');
      cancel.type = 'button';
      cancel.addEventListener('click',()=>cancelOrder(a.order_id,cancel));
      actions.appendChild(cancel);

      const view = el('a','pora-wh-alert-btn','Ver pedido');
      view.href = `/mayoristas/pedidos/${a.order_id}`;
      actions.appendChild(view);
      card.appendChild(actions);
      box.appendChild(card);
    });
  }

  function stopPolling(){
    pollingDisabled = true;
    if(pollingTimer !== null){
      window.clearInterval(pollingTimer);
      pollingTimer = null;
    }
  }

  async function refreshAlerts(){
    if(pollingDisabled) return;
    try{
      const response = await fetch(API, {credentials:'same-origin', headers:{'Accept':'application/json'}});
      if(response.status === 401 || response.redirected){
        stopPolling();
        return;
      }
      if(!response.ok) return;
      authenticated = true;
      ensureSoundSettings();
      const data = await response.json();
      const alerts = data.alerts || [];
      maybePlaySounds(alerts);
      render(alerts);
    }catch(err){
      // Las alertas no deben interrumpir el uso normal de PORÁ por un fallo de red.
    }
  }

  function start(){
    ensureStyles();
    const unlockAudio = ()=>{
      ensureAudioContext();
      if(!pollingDisabled) window.setTimeout(refreshAlerts, 150);
    };
    document.addEventListener('pointerdown', unlockAudio, {once:true, passive:true});
    document.addEventListener('keydown', unlockAudio, {once:true});
    refreshAlerts();
    pollingTimer = window.setInterval(refreshAlerts, POLL_MS);
  }

  if(document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start);
  else start();
})();
"""

    def customer_values(source=None, customer=None):
        if source is not None:
            return {"registered_on": source.get("registered_on") or date.today().isoformat(), "business_name": source.get("business_name") or "", "responsible_name": source.get("responsible_name") or "", "contact_person": source.get("contact_person") or "", "phone": source.get("phone") or "", "address": source.get("address") or "", "notes": source.get("notes") or ""}
        if customer is not None:
            return {"registered_on": customer.registered_on.isoformat(), "business_name": customer.business_name or "", "responsible_name": customer.responsible_name or "", "contact_person": customer.contact_person or "", "phone": customer.phone or "", "address": customer.address or "", "notes": customer.notes or ""}
        return {"registered_on": date.today().isoformat(), "business_name": "", "responsible_name": "", "contact_person": "", "phone": "", "address": "", "notes": ""}

    def posted_items():
        product_ids = request.form.getlist("product_id")
        quantities = request.form.getlist("quantity")
        size = max(len(product_ids), len(quantities))
        return [{"product_id": product_ids[i] if i < len(product_ids) else "", "quantity": quantities[i] if i < len(quantities) else ""} for i in range(size)]

    def display_item_rows(items=None):
        rows = []
        for item in items or []:
            if isinstance(item, dict):
                rows.append({"product_id": item.get("product_id", ""), "quantity": item.get("quantity", "")})
            else:
                rows.append({"product_id": item.product_id, "quantity": wholesale_service.format_quantity(item.quantity)})
        return rows or [{"product_id": "", "quantity": ""}]

    def order_values(source=None, order=None, customer_id=None):
        if source is not None:
            return {"customer_id": source.get("customer_id") or customer_id or "", "order_date": source.get("order_date") or date.today().isoformat(), "delivery_date": source.get("delivery_date") or date.today().isoformat(), "delivery_time": source.get("delivery_time") or "", "status": source.get("status") or "PENDING", "notes": source.get("notes") or ""}
        if order is not None:
            return {"customer_id": order.customer_id, "order_date": order.order_date.isoformat(), "delivery_date": order.delivery_at.date().isoformat(), "delivery_time": order.delivery_at.strftime("%H:%M"), "status": order.status, "notes": order.notes or ""}
        return {"customer_id": customer_id or "", "order_date": date.today().isoformat(), "delivery_date": date.today().isoformat(), "delivery_time": "", "status": "PENDING", "notes": ""}

    def recurring_values(source=None, plan=None):
        if source is not None:
            result = {"delivery_time": source.get("delivery_time") or ""}
            for field, _ in wholesale_service.WEEKDAY_FIELDS:
                result[field] = bool(source.get(field))
            return result
        if plan is not None:
            result = {"delivery_time": plan.delivery_time.strftime("%H:%M")}
            for field, _ in wholesale_service.WEEKDAY_FIELDS:
                result[field] = bool(getattr(plan, field))
            return result
        result = {"delivery_time": ""}
        for field, _ in wholesale_service.WEEKDAY_FIELDS:
            result[field] = False
        return result

    def template_common():
        return dict(base_css=BASE_CSS, wholesale_css=WHOLESALE_CSS, unit_label=wholesale_service.unit_label, format_quantity=wholesale_service.format_quantity, status_label=wholesale_service.status_label)

    def alert_authenticated_user():
        user = current_user() if current_user else None
        if user:
            return user
        return mobile_current_user() if mobile_current_user else None

    def alert_auth_error():
        response = jsonify({"ok": False, "error": "Sesión no válida."})
        response.status_code = 401
        return response

    @app.route("/mayoristas/alerts.js")
    def wholesale_alerts_js():
        response = Response(WHOLESALE_ALERTS_JS, mimetype="application/javascript")
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.route("/mayoristas/api/alertas")
    def wholesale_alerts_api():
        if not alert_authenticated_user():
            return alert_auth_error()
        alerts = wholesale_service.get_active_alerts()
        response = jsonify({"ok": True, "alerts": alerts})
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.route("/mayoristas/api/pedidos/<int:order_id>/en-preparacion", methods=["POST"])
    def wholesale_mark_preparing_api(order_id):
        if not alert_authenticated_user():
            return alert_auth_error()
        try:
            order = wholesale_service.mark_preparing(order_id)
            return jsonify({"ok": True, "order_id": order.id, "status": order.status})
        except WholesaleValidationError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 400

    @app.route("/mayoristas/api/pedidos/<int:order_id>/cancelar", methods=["POST"])
    def wholesale_cancel_order_api(order_id):
        if not alert_authenticated_user():
            return alert_auth_error()
        try:
            order = wholesale_service.cancel_order(order_id)
            return jsonify({"ok": True, "order_id": order.id, "status": order.status})
        except WholesaleValidationError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 400

    @app.route("/mayoristas/api/pedidos/<int:order_id>/confirmar-enviado", methods=["POST"])
    def wholesale_confirm_sent_api(order_id):
        if not alert_authenticated_user():
            return alert_auth_error()
        try:
            order = wholesale_service.confirm_sent(order_id)
            return jsonify({"ok": True, "order_id": order.id, "status": order.status})
        except WholesaleValidationError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 400

    @app.route("/mayoristas/api/pedidos/<int:order_id>/confirmar-entregado", methods=["POST"])
    def wholesale_confirm_delivered_api(order_id):
        if not alert_authenticated_user():
            return alert_auth_error()
        try:
            order = wholesale_service.confirm_delivered(order_id)
            return jsonify({"ok": True, "order_id": order.id, "status": order.status})
        except WholesaleValidationError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 400

    @app.route("/mayoristas")
    @login_required
    def wholesale_index():
        include_inactive = request.args.get("inactive") == "1"
        return render_template_string(INDEX_HTML, **template_common(), rows=wholesale_service.list_customers(include_inactive=include_inactive), upcoming=wholesale_service.list_upcoming_orders(), include_inactive=include_inactive, msg=request.args.get("msg"))

    @app.route("/mayoristas/clientes/nuevo", methods=["GET", "POST"])
    @login_required
    def wholesale_customer_new():
        err = None; values = customer_values()
        if request.method == "POST":
            values = customer_values(request.form)
            try:
                row = wholesale_service.create_customer(**values)
                return redirect(url_for("wholesale_customer_detail", customer_id=row.id, msg="Cliente creado."))
            except WholesaleValidationError as exc: err = str(exc)
        return render_template_string(CUSTOMER_FORM_HTML, **template_common(), title="Nuevo cliente mayorista", values=values, err=err, back=url_for("wholesale_index"))

    @app.route("/mayoristas/clientes/<int:customer_id>")
    @login_required
    def wholesale_customer_detail(customer_id):
        customer = wholesale_service.get_customer(customer_id)
        return render_template_string(CUSTOMER_DETAIL_HTML, **template_common(), c=customer, phone_digits="".join(ch for ch in (customer.phone or "") if ch.isdigit()), recurring_plans=wholesale_service.list_recurring_plans(customer_id=customer.id, include_inactive=True), has_recurring=wholesale_service.customer_has_active_recurring(customer.id), recurring_days_text=wholesale_service.recurring_days_text, orders=wholesale_service.list_orders(customer_id=customer.id, limit=30), msg=request.args.get("msg"))

    @app.route("/mayoristas/clientes/<int:customer_id>/editar", methods=["GET", "POST"])
    @login_required
    def wholesale_customer_edit(customer_id):
        customer = wholesale_service.get_customer(customer_id); err = None; values = customer_values(customer=customer)
        if request.method == "POST":
            values = customer_values(request.form)
            try:
                wholesale_service.update_customer(customer.id, **values)
                return redirect(url_for("wholesale_customer_detail", customer_id=customer.id, msg="Cliente actualizado."))
            except WholesaleValidationError as exc: err = str(exc)
        return render_template_string(CUSTOMER_FORM_HTML, **template_common(), title="Editar cliente mayorista", values=values, err=err, back=url_for("wholesale_customer_detail", customer_id=customer.id))

    @app.route("/mayoristas/clientes/<int:customer_id>/estado", methods=["POST"])
    @login_required
    def wholesale_customer_state(customer_id):
        wholesale_service.set_customer_active(customer_id, active=request.form.get("active") == "1")
        return redirect(url_for("wholesale_customer_detail", customer_id=customer_id, msg="Estado actualizado."))

    @app.route("/mayoristas/productos")
    @login_required
    def wholesale_products():
        include_inactive = request.args.get("inactive") == "1"
        return render_template_string(PRODUCTS_HTML, **template_common(), products=wholesale_service.list_products(include_inactive=include_inactive), include_inactive=include_inactive, msg=request.args.get("msg"))

    @app.route("/mayoristas/productos/nuevo", methods=["GET", "POST"])
    @login_required
    def wholesale_product_new():
        err=None; values={"name":"","unit":"KG"}
        if request.method == "POST":
            values={"name":request.form.get("name") or "","unit":request.form.get("unit") or "KG"}
            try:
                wholesale_service.create_product(**values)
                return redirect(url_for("wholesale_products", msg="Producto creado."))
            except WholesaleValidationError as exc: err=str(exc)
        return render_template_string(PRODUCT_FORM_HTML, **template_common(), title="Nuevo producto mayorista", values=values, err=err)

    @app.route("/mayoristas/productos/<int:product_id>/editar", methods=["GET", "POST"])
    @login_required
    def wholesale_product_edit(product_id):
        product=wholesale_service.get_product(product_id); err=None; values={"name":product.name or "","unit":product.unit or "KG"}
        if request.method == "POST":
            values={"name":request.form.get("name") or "","unit":request.form.get("unit") or "KG"}
            try:
                wholesale_service.update_product(product.id, **values)
                return redirect(url_for("wholesale_products", msg="Producto actualizado."))
            except WholesaleValidationError as exc: err=str(exc)
        return render_template_string(PRODUCT_FORM_HTML, **template_common(), title="Editar producto mayorista", values=values, err=err)

    @app.route("/mayoristas/productos/<int:product_id>/estado", methods=["POST"])
    @login_required
    def wholesale_product_state(product_id):
        wholesale_service.set_product_active(product_id, active=request.form.get("active") == "1")
        return redirect(url_for("wholesale_products", inactive=1, msg="Estado del producto actualizado."))

    @app.route("/mayoristas/pedidos")
    @login_required
    def wholesale_orders():
        return render_template_string(ORDERS_HTML, **template_common(), orders=wholesale_service.list_orders())

    @app.route("/mayoristas/pedidos/nuevo", methods=["GET", "POST"])
    @login_required
    def wholesale_order_new():
        customer_id=request.args.get("customer_id") or ""; err=None; values=order_values(customer_id=customer_id); item_rows=display_item_rows()
        if request.method == "POST":
            values=order_values(request.form); item_rows=display_item_rows(posted_items())
            try:
                row=wholesale_service.create_order(**values, items=posted_items())
                return redirect(url_for("wholesale_order_detail", order_id=row.id, msg="Pedido creado."))
            except (WholesaleValidationError, ValueError) as exc: err=str(exc)
        customers=wholesale_service.WholesaleCustomer.query.filter_by(is_active=1).order_by(wholesale_service.WholesaleCustomer.business_name.asc()).all()
        products=wholesale_service.list_products()
        return render_template_string(ORDER_FORM_HTML, **template_common(), title="Nuevo pedido mayorista", values=values, item_rows=item_rows, customers=customers, products=products, editable_statuses=[(s,wholesale_service.status_label(s)) for s in ("PENDING","PREPARING","READY","CANCELLED")], err=err, back=url_for("wholesale_index"))

    @app.route("/mayoristas/pedidos/<int:order_id>")
    @login_required
    def wholesale_order_detail(order_id):
        return render_template_string(ORDER_DETAIL_HTML, **template_common(), o=wholesale_service.get_order(order_id), msg=request.args.get("msg"))

    @app.route("/mayoristas/pedidos/<int:order_id>/editar", methods=["GET", "POST"])
    @login_required
    def wholesale_order_edit(order_id):
        order=wholesale_service.get_order(order_id); err=None; values=order_values(order=order); item_rows=display_item_rows(order.items)
        if request.method == "POST":
            values=order_values(request.form); item_rows=display_item_rows(posted_items())
            try:
                wholesale_service.update_order(order.id, **values, items=posted_items())
                return redirect(url_for("wholesale_order_detail", order_id=order.id, msg="Pedido actualizado."))
            except (WholesaleValidationError, ValueError) as exc: err=str(exc)
        customers=wholesale_service.WholesaleCustomer.query.order_by(wholesale_service.WholesaleCustomer.business_name.asc()).all()
        products=wholesale_service.list_products(include_inactive=True)
        return render_template_string(ORDER_FORM_HTML, **template_common(), title=f"Editar pedido #{order.id}", values=values, item_rows=item_rows, customers=customers, products=products, editable_statuses=[(s,wholesale_service.status_label(s)) for s in ("PENDING","PREPARING","READY","CANCELLED")], err=err, back=url_for("wholesale_order_detail", order_id=order.id))

    @app.route("/mayoristas/clientes/<int:customer_id>/recurrentes/nuevo", methods=["GET", "POST"])
    @login_required
    def wholesale_recurring_new(customer_id):
        customer=wholesale_service.get_customer(customer_id); err=None; values=recurring_values(); item_rows=display_item_rows()
        if request.method == "POST":
            values=recurring_values(request.form); item_rows=display_item_rows(posted_items())
            try:
                wholesale_service.create_recurring_plan(customer_id=customer.id, delivery_time=request.form.get("delivery_time"), weekdays=request.form, items=posted_items())
                return redirect(url_for("wholesale_customer_detail", customer_id=customer.id, msg="Pedido recurrente creado."))
            except WholesaleValidationError as exc: err=str(exc)
        return render_template_string(RECURRING_FORM_HTML, **template_common(), title="Nuevo pedido recurrente", customer=customer, values=values, item_rows=item_rows, products=wholesale_service.list_products(), weekdays=wholesale_service.WEEKDAY_FIELDS, err=err, back=url_for("wholesale_customer_detail", customer_id=customer.id))

    @app.route("/mayoristas/recurrentes/<int:plan_id>/editar", methods=["GET", "POST"])
    @login_required
    def wholesale_recurring_edit(plan_id):
        plan=wholesale_service.get_recurring_plan(plan_id); customer=plan.customer; err=None; values=recurring_values(plan=plan); item_rows=display_item_rows(plan.items)
        if request.method == "POST":
            values=recurring_values(request.form); item_rows=display_item_rows(posted_items())
            try:
                wholesale_service.update_recurring_plan(plan.id, delivery_time=request.form.get("delivery_time"), weekdays=request.form, items=posted_items())
                return redirect(url_for("wholesale_customer_detail", customer_id=customer.id, msg="Pedido recurrente actualizado."))
            except WholesaleValidationError as exc: err=str(exc)
        return render_template_string(RECURRING_FORM_HTML, **template_common(), title="Editar pedido recurrente", customer=customer, values=values, item_rows=item_rows, products=wholesale_service.list_products(include_inactive=True), weekdays=wholesale_service.WEEKDAY_FIELDS, err=err, back=url_for("wholesale_customer_detail", customer_id=customer.id))

    @app.route("/mayoristas/recurrentes/<int:plan_id>/estado", methods=["POST"])
    @login_required
    def wholesale_recurring_state(plan_id):
        plan=wholesale_service.set_recurring_plan_active(plan_id, active=request.form.get("active") == "1")
        return redirect(url_for("wholesale_customer_detail", customer_id=plan.customer_id, msg="Estado de recurrencia actualizado."))
