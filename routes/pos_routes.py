"""Punto de venta del mostrador: balanza por cable, lector de códigos y botones rápidos."""
from __future__ import annotations

import io
import json
from datetime import date, timedelta

from flask import Response, jsonify, redirect, render_template_string, request, url_for

from extensions import db
from models.pos import PosCategory, PosProduct, PosSale, PosSaleItem, StockEntry
from services.attendance_quick_service import local_today
from services.product_stock_service import day_stock, qty_base
from services.pos_service import (
    RATE_LABELS,
    get_rates,
    set_rates,
    CHANNEL_PAYMENTS,
    CHANNELS,
    PAYMENTS,
    STOCK_UNITS,
    add_stock,
    can_use_pos,
    is_public,
    qty_txt,
    set_public,
    create_sale,
    day_summary,
    ensure_categories,
    ensure_tables,
    image_bytes,
    image_versions,
    members_of,
    save_image,
    find_by_scan,
    internal_barcode,
    load_seed,
    price_for,
    get_margin_g,
    sales_report,
    set_margin_g,
    set_prices,
    toggle_favorite,
    void_sale,
)
from services.roles import can_manage_attendance

POS_HTML = r"""
<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>Ventas - PORA</title>
{{ base_css|safe }}
<style>
  body{max-width:1400px;}
  .pos{display:grid;grid-template-columns:1.25fr 1fr;gap:14px;align-items:start;}
  @media (max-width:900px){.pos{grid-template-columns:1fr;}}
  .panel{border:1px solid #ddd;border-radius:14px;padding:12px;background:#fafafa;}
  .scale{display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;}
  .weight{font-size:30px;font-weight:800;letter-spacing:1px;margin-left:14px;vertical-align:middle;}
  .catalog{display:grid;grid-template-columns:200px 1fr;gap:12px;}
  @media (max-width:700px){.catalog{grid-template-columns:1fr;}}
  .cats{display:grid;grid-template-columns:1fr 1fr;gap:7px;align-content:start;}
  .ct{position:relative;border:2px solid transparent;border-radius:14px;overflow:hidden;cursor:pointer;background:#fff;
      box-shadow:0 1px 3px rgba(0,0,0,.12);aspect-ratio:1/1;display:flex;flex-direction:column;justify-content:flex-end;transition:transform .08s;}
  .ct:hover{transform:translateY(-1px);} .ct.on{border-color:#5a2ca0;box-shadow:0 0 0 3px #e4dbf7;}
  .ct .em{flex:1;display:flex;align-items:center;justify-content:center;font-size:34px;}
  .ct .nm{background:var(--k);color:#fff;font-weight:700;font-size:12.5px;text-align:center;padding:5px 3px;line-height:1.15;}
  .ct.img{background-size:cover;background-position:center;} .ct.img .em{visibility:hidden;}
  .prods .ph{display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;font-size:16px;}
  .gh{font-size:12px;font-weight:700;color:#666;text-transform:uppercase;letter-spacing:.5px;margin:10px 0 5px;}
  .items{display:grid;grid-template-columns:repeat(auto-fill,minmax(118px,1fr));gap:8px;}
  .it{position:relative;border-radius:12px;overflow:hidden;cursor:pointer;background:#fff;border:1px solid #e3e3e3;
      border-top:5px solid var(--k);min-height:78px;display:flex;flex-direction:column;justify-content:flex-end;
      box-shadow:0 1px 2px rgba(0,0,0,.06);user-select:none;}
  .it:active{transform:scale(.97);} .it:hover{border-color:var(--k);}
  .it .ti{padding:7px 8px 2px;font-size:13px;font-weight:600;line-height:1.2;}
  .it .pr{padding:0 8px 7px;font-size:12px;color:#555;}
  .it.img{min-height:132px;background-size:cover;background-position:center;}
  .it.img .lbl{background:rgba(255,255,255,.92);}
  .it.big .ti{font-size:17px;} .it.big{min-height:96px;}
  .xp{position:absolute;top:4px;right:4px;width:22px;height:22px;border-radius:50%;border:0;background:#b42318;color:#fff;
      font-size:12px;cursor:pointer;display:none;z-index:2;}
  .pm .xp{display:block;} .pm .ct,.pm .it{outline:2px dashed #5a2ca0;outline-offset:-2px;}
  .empty{padding:24px;text-align:center;color:#777;border:1px dashed #ccc;border-radius:12px;}
  .dot{display:inline-block;width:10px;height:10px;border-radius:50%;background:#bbb;margin-right:6px;}
  .dot.on{background:#1d7a46;}
  .kg-btns{display:grid;grid-template-columns:repeat(3,1fr);gap:8px;margin-top:8px;}
  .kg-btns button{padding:14px 6px;border-radius:12px;border:2px solid #5a2ca0;background:#fff;font-size:16px;font-weight:700;cursor:pointer;}
  .kg-btns button small{display:block;font-weight:400;font-size:12px;color:#555;}
  .kg-btns button:active{background:#f3efff;}
  .grams{display:flex;gap:6px;flex-wrap:wrap;align-items:center;margin-top:6px;font-size:13px;}
  .grams button{border:1px solid #bbb;background:#fff;border-radius:8px;padding:4px 10px;cursor:pointer;}
  .grams button.sel{border:2px solid #5a2ca0;background:#f3efff;}
  .grams input{width:80px;padding:4px;}
  .scan{width:100%;font-size:20px;padding:10px;border-radius:10px;border:2px solid #bbb;box-sizing:border-box;}
  .quick{display:grid;grid-template-columns:repeat(auto-fill,minmax(120px,1fr));gap:6px;margin-top:8px;}
  .quick button{padding:10px 6px;border-radius:10px;border:1px solid #ccc;background:#fff;cursor:pointer;font-size:13px;min-height:52px;}
  .quick button small{display:block;color:#666;font-size:11px;}
  .tabs{display:flex;gap:4px;flex-wrap:wrap;margin-bottom:8px;}
  .tabs button{padding:7px 10px;border-radius:10px 10px 0 0;border:1px solid #bbb;background:#eee;cursor:pointer;font-weight:700;}
  .tabs button.sel{background:#5a2ca0;color:#fff;border-color:#5a2ca0;}
  .tabs button .n{font-weight:400;font-size:11px;margin-left:4px;}
  .row2{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-bottom:8px;font-size:13px;}
  .chan{display:flex;gap:6px;flex-wrap:wrap;}
  .chan button{padding:7px 11px;border-radius:10px;border:1px solid #bbb;background:#fff;cursor:pointer;font-weight:700;}
  .chan button.sel{border:2px solid #5a2ca0;background:#f3efff;}
  .cart{width:100%;border-collapse:collapse;font-size:14px;}
  .cart td{padding:6px 4px;border-bottom:1px solid #e5e5e5;}
  .cart td.r{text-align:right;white-space:nowrap;}
  .cart button{border:1px solid #ccc;background:#fff;border-radius:6px;cursor:pointer;padding:2px 7px;}
  .total{display:flex;justify-content:space-between;font-size:26px;font-weight:800;margin:10px 0;}
  .pay{display:grid;grid-template-columns:1fr 1fr;gap:8px;}
  .pay button{padding:16px 6px;border-radius:12px;border:0;background:#5a2ca0;color:#fff;font-size:16px;font-weight:700;cursor:pointer;}
  .pay button:disabled{opacity:.45;cursor:default;}
  .pay button.bna{background:#1f5fa8;}
  .pay button.app{background:#c2410c;}
.pay button.int{background:#0f766e;}
.pay button.card{background:#0369a1;}
#disc-btn{display:none;width:100%;margin:6px 0;padding:9px;border-radius:10px;border:2px dashed #15803d;background:#fff;color:#15803d;font-weight:700;cursor:pointer;}
#disc-btn.show{display:block;}
#disc-btn.on{border-style:solid;background:#dcfce7;}
tr.disc td{color:#15803d;font-weight:700;}
.chan button.int{border-color:#0f766e;color:#0f766e;}
.chan button.int.sel{border:2px solid #0f766e;background:#e6f7f4;}
#consumer-box{display:none;margin-top:6px;padding:6px 8px;border-radius:10px;background:#e6f7f4;color:#134e48;font-size:13px;}
#consumer-box.on{display:block;}
  .msg{margin-top:8px;font-weight:700;min-height:20px;}
  .msg.err{color:#b42318;} .msg.ok{color:#1d7a46;}
  .results{border:1px solid #ddd;border-radius:10px;background:#fff;max-height:220px;overflow:auto;margin-top:4px;display:none;}
  .results div{padding:6px 10px;cursor:pointer;border-bottom:1px solid #eee;}
  .results div:hover{background:#f3efff;}
  .sum td{padding:3px 8px;font-size:13px;} .muted{color:#666;font-size:12px;}
  .raw{font-family:monospace;font-size:11px;color:#666;word-break:break-all;}
  .vhead{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;margin-bottom:12px;}
  .vtitle{display:flex;align-items:center;gap:10px;}
  .vtitle h2{margin:0;font-size:24px;}
  .vdate{background:#f3efff;color:#5a2ca0;border-radius:999px;padding:4px 10px;font-weight:700;font-size:13px;}
  .vback{display:inline-flex;align-items:center;justify-content:center;width:34px;height:34px;border-radius:50%;
         border:1px solid #ddd;background:#fff;color:#333;text-decoration:none;font-size:18px;}
  .vback:hover{background:#f3efff;border-color:#5a2ca0;color:#5a2ca0;}
  .vnav{display:flex;gap:6px;flex-wrap:wrap;}
  .vbtn{display:inline-flex;align-items:center;gap:6px;padding:7px 12px;border-radius:999px;border:1px solid #e2dcf0;
        background:#fff;color:#3b2a63;text-decoration:none;font-size:13px;font-weight:600;box-shadow:0 1px 2px rgba(0,0,0,.05);
        transition:background .12s,border-color .12s;}
  .vbtn span{font-size:15px;}
  .vbtn:hover{background:#f3efff;border-color:#5a2ca0;}
  .vbtn.main{background:#5a2ca0;border-color:#5a2ca0;color:#fff;}
  .vbtn.main:hover{background:#4a2386;}
  input[type=file]{display:none !important;}
  .pes{display:flex;gap:6px;flex-wrap:wrap;align-items:center;margin:6px 0 8px;font-size:13px;}
  .pes:empty{display:none;}
  .pes button{border:2px solid #d97706;background:#fff7ed;border-radius:10px;padding:6px 10px;font-size:15px;font-weight:800;cursor:pointer;}
  .pes button.sel{background:#d97706;color:#fff;}
  .pes button i{font-style:normal;font-weight:400;margin-left:6px;opacity:.7;}
  .pes button small{font-weight:600;font-size:12px;margin-left:4px;}
  .whint{font-size:14px;font-weight:700;margin-left:10px;vertical-align:middle;}
  .whint.ok{color:#1d7a46;} .whint.bad{color:#b42318;}
  .byamt{display:flex;gap:6px;align-items:center;flex-wrap:wrap;margin-top:6px;font-size:13px;}
  .byamt input{width:110px;padding:5px;font-size:15px;font-weight:700;}
  .byamt.on input{border:2px solid #1f5fa8;background:#eef5ff;}
  .fillh{color:#1f5fa8;font-weight:700;}
  .fav{position:absolute;top:3px;left:4px;z-index:3;border:0;background:transparent;font-size:18px;line-height:1;cursor:pointer;
       color:#c9c9c9;padding:2px;text-shadow:0 0 2px #fff;}
  .fav.on{color:#f59e0b;} .fav:hover{transform:scale(1.15);}
  .it .lbl{padding-top:6px;}
  .em-mode .it,.em-mode .ct{outline:2px dashed #1f5fa8;outline-offset:-2px;}
  .modal{position:fixed;inset:0;background:rgba(0,0,0,.55);display:none;align-items:center;justify-content:center;z-index:1000;}
  .modal.on{display:flex;}
  .mbox{background:#fff;border-radius:16px;padding:16px;width:min(380px,92vw);box-shadow:0 10px 40px rgba(0,0,0,.35);}
  .mbox h3{margin:0 0 8px;}
  .crop{width:300px;height:300px;margin:0 auto;position:relative;overflow:hidden;border-radius:14px;background:#eee;touch-action:none;cursor:grab;}
  .crop canvas{display:block;}
  .crop:after{content:'';position:absolute;inset:0;border:2px solid rgba(255,255,255,.9);border-radius:14px;pointer-events:none;
              box-shadow:inset 0 0 0 1px rgba(0,0,0,.2);}
  .mrow{display:flex;gap:8px;justify-content:flex-end;margin-top:12px;}
  .mbox label{display:block;font-size:13px;margin-top:8px;} .mbox input[type=text]{width:100%;padding:8px;font-size:16px;box-sizing:border-box;}
</style>
</head>
<body>
<div class="vhead">
  <div class="vtitle"><a class="vback" href="{{ url_for('home') }}" title="Volver al panel">&larr;</a>
    <h2>Ventas</h2><span class="vdate">{{ today_txt }}</span></div>
  <nav class="vnav">
    <a class="vbtn main" href="{{ url_for('pos_report') }}"><span>📊</span>Resumen del día</a>
    <a class="vbtn" href="{{ url_for('pos_cierre') }}"><span>🔒</span>Cierre de caja</a>
    <a class="vbtn" href="{{ url_for('pos_orders') }}"><span>📦</span>Pedidos{% if orders_pending %} ({{ orders_pending }}){% endif %}</a>
    {% if manager %}
    <a class="vbtn" href="{{ url_for('pos_apps') }}"><span>🛵</span>PedidosYa</a>
    <a class="vbtn" href="{{ url_for('pos_products') }}"><span>🏷️</span>Productos y precios</a>
    <a class="vbtn" href="{{ url_for('pos_labels') }}"><span>🖨️</span>Etiquetas</a>
    <a class="vbtn" href="{{ url_for('pos_stock') }}"><span>🥖</span>Producción</a>
    <a class="vbtn" href="{{ url_for('pos_waste') }}"><span>🔥</span>Merma</a>
    <a class="vbtn" href="{{ url_for('pos_count') }}"><span>📦</span>Conteo de stock</a>
    {% endif %}
  </nav>
</div>

{% if not products %}
<div class="box" style="border-color:#e6b45b;background:#fff4d6;">Todavía no hay productos cargados.
  {% if manager %}Entrá a <a href="{{ url_for('pos_products') }}">Productos y precios</a> y tocá "Cargar lista de productos".{% endif %}</div>
{% endif %}

<div class="pos">
 <div>
  <div class="panel">
    <div class="scale">
      <div><b>Balanza</b> <span id="sc-state"><span class="dot" id="sc-dot"></span>sin conectar</span>
        <span class="weight" id="weight">0 g</span><span class="whint" id="whint"></span></div>
      <div>
        <select id="baud" title="Velocidad del puerto"><option>9600</option><option>4800</option><option>2400</option><option>19200</option></select>
        <button class="btn" type="button" id="sc-connect">Conectar balanza</button>
      </div>
    </div>
    <div class="pes" id="pes"></div>
    <div class="raw" id="raw"></div>
    <input class="scan" id="scan" autocomplete="off" placeholder="Pasá el lector o escribí 212, café, coca...">
    <div class="results" id="results"></div>
  </div>

  <div class="panel catalog" style="margin-top:12px;">
    <div class="cats" id="cats"></div>
    <div class="prods">
      <div class="ph"><b id="cat-title"></b>
        {% if manager %}<span><label class="muted" style="cursor:pointer;margin-right:10px;"><input type="checkbox" id="price-mode"> ✏️ Editar precios</label>
        <label class="muted" style="cursor:pointer;"><input type="checkbox" id="photo-mode"> 📷 Cambiar fotos</label></span>{% endif %}</div>
      <div id="photo-help" class="muted" style="display:none;margin-bottom:6px;">Tocá una categoría o un producto para subirle una foto. Después la movés para centrarla. La ✕ la quita.</div>
      <div id="price-help" class="muted" style="display:none;margin-bottom:6px;">Tocá un producto para cambiarle el precio.</div>
      {% if manager %}<div class="muted" style="margin-bottom:6px;">Tocá la ☆ de un producto para sumarlo a Favoritos.</div>{% endif %}
      <div id="prods"></div>
    </div>
  </div>
 </div>
 <div class="panel">
  <div class="tabs" id="tabs"></div>
  <div class="row2">
    Atiende <select id="seller">{% for s in sellers %}<option>{{ s }}</option>{% endfor %}</select>
    <div class="chan" id="chan">
      {% for k, v in channels.items() if k != 'INT_LLEVAR' %}<button type="button" data-ch="{{ k }}" class="{{ 'int' if k.startswith('INT_') else '' }}">{{ '🍽 Consumo interno' if k == 'INT_LOCAL' else v }}</button>{% endfor %}
    </div>
  </div>
  <div id="consumer-box"><select id="int-mode"><option value="INT_LOCAL">En el local (al costo)</option><option value="INT_LLEVAR">Para llevar (20 % menos)</option></select>
    · De quién <select id="consumer"><option value="">Elegí</option>{% for s in sellers %}<option>{{ s }}</option>{% endfor %}</select>
    <span id="consumer-hint"></span></div>
  <table class="cart" id="cart"></table>
  <div class="total"><span>Total</span><span id="total">$ 0</span></div>
  <button type="button" id="disc-btn"></button>
  <div class="pay" id="pay"></div>
  <div class="msg" id="msg"></div>
  <hr>
  <b>Hoy</b> <span class="muted" id="sum-count"></span> · <a href="{{ url_for('pos_report') }}">ver resumen</a>
  <table class="sum" id="sum"></table>
  <details style="margin-top:8px;"{% if manager %} open{% endif %}><summary>Últimas ventas{% if manager %} (Anular){% endif %}</summary>
    <table class="cart" style="font-size:12px;">
      {% for s in last_sales %}
      <tr><td>{{ s.time }}</td><td>{{ s.seller }}</td><td>{{ s.channel }} · {{ s.payment }}</td><td class="r">{{ s.total }}</td>
        <td>{% if s.status == 'ANULADA' %}<span style="color:#b42318;">anulada</span>{% elif manager %}
          <form method="post" action="{{ url_for('pos_void') }}" style="margin:0;" onsubmit="var r=prompt('Motivo de la anulación', 'prueba');if(!r)return false;this.reason.value=r;">
            <input type="hidden" name="id" value="{{ s.id }}"><input type="hidden" name="reason"><button>Anular</button></form>{% endif %}</td></tr>
      {% endfor %}
    </table>
  </details>
 </div>
</div>

<div class="modal" id="crop-modal"><div class="mbox">
  <h3>Centrá la foto</h3><div class="muted" style="margin-bottom:8px;">Arrastrala con el dedo o el mouse. Con la barra la agrandás.</div>
  <div class="crop" id="crop"><canvas id="crop-cv" width="300" height="300"></canvas></div>
  <input type="range" id="crop-zoom" min="1" max="3" step="0.01" value="1" style="width:100%;margin-top:10px;">
  <div class="mrow"><button class="btn2" type="button" id="crop-cancel">Cancelar</button><button class="btn" type="button" id="crop-ok">Guardar foto</button></div>
</div></div>
<div class="modal" id="w-modal"><div class="mbox" style="text-align:center;">
  <h3 id="wm-title"></h3>
  <div style="display:grid;grid-template-columns:1fr 1fr;gap:8px;">
    <button class="btn" type="button" id="wm-real" style="padding:14px 6px;font-size:16px;"></button>
    <button class="btn" type="button" id="wm-round" style="padding:14px 6px;font-size:16px;"></button></div>
  <div class="mrow" style="justify-content:center;"><button class="btn2" type="button" id="wm-x">Volver a pesar</button></div>
</div></div>
<div class="modal" id="card-modal"><div class="mbox" style="text-align:center;">
  <h3>Mercado Pago: otro medio</h3>
  <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:8px;">
    <button class="btn" type="button" id="cm-transf" style="padding:14px 6px;font-size:16px;">Transferencia</button>
    <button class="btn" type="button" id="cm-deb" style="padding:14px 6px;font-size:16px;">Débito</button>
    <button class="btn" type="button" id="cm-cred" style="padding:14px 6px;font-size:16px;">Crédito</button></div>
  <div class="mrow" style="justify-content:center;"><button class="btn2" type="button" id="cm-x">Cancelar</button></div>
</div></div>
<div class="modal" id="price-modal"><div class="mbox">
  <h3 id="pm-name"></h3>
  <label><span id="pm-l1">Precio local</span><input type="text" id="pm-price" inputmode="numeric"></label>
  <label>PedidosYa / Rappi (vacío = no se vende por app)<input type="text" id="pm-apps" inputmode="numeric"></label>
  <div class="muted" id="pm-hint" style="margin-top:6px;"></div>
  <div class="mrow"><button class="btn2" type="button" id="pm-cancel">Cancelar</button><button class="btn" type="button" id="pm-ok">Guardar precio</button></div>
</div></div>
<script>
const PRODUCTS = {{ products_json|safe }};
const PAYMENTS = {{ payments_json|safe }};
const CH_PAY = {{ ch_pay_json|safe }};
const ME = {{ me_json|safe }};
const byId = {}; PRODUCTS.forEach(p => byId[p.id] = p);
const CATS = {{ cats_json|safe }};
const PHOTO_URL = {{ photo_url_json|safe }}, PHOTO_API = {{ photo_api_json|safe }};
const MARGIN_G = {{ margin_g }};
// Margen: si pasa del múltiplo de 100 g por hasta MARGIN_G gramos, se cobra el múltiplo. Nunca se cobra de más.
const chargeG = g => (g>=100 && g%100<=MARGIN_G) ? g-g%100 : g;
// Pasa el margen pero está más cerca del múltiplo de abajo: conviene sacar chipá.
const overMargin = g => g>=100 && g%100>MARGIN_G && g%100<=50;
const toTake = g => Math.max(1, Math.round((g%100)/16));
const gtxt = g => Math.round(g).toLocaleString('es-AR')+' g';
const $ = id => document.getElementById(id);
const esc = s => String(s).replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const imgOf = (kind, id, v) => `${PHOTO_URL}/${kind}/${id}?v=${v}`;
let curCat = Math.max(0, Math.min(+(localStorage.getItem('pos_cat')||0), CATS.length-1));
const photoMode = () => !!($('photo-mode') && $('photo-mode').checked);
const priceMode = () => !!($('price-mode') && $('price-mode').checked);
const MANAGER = {{ 'true' if manager else 'false' }};
const FAV_API = {{ fav_api_json|safe }}, PRICE_API = {{ price_api_json|safe }};
CATS.push({id:0, name:'Favoritos', emoji:'⭐', color:'#5a2ca0', img:null, members:[], groups:[], kg:[], fav:true});
if(curCat >= CATS.length) curCat = 0;
function shortName(p){
  let n = p.name.replace(/^Chipá congelado /i,'').replace(/^Cookie sin TACC /i,'').replace(/^Cookie /i,'')
                .replace(/^Sandwiches de miga de /i,'Miga ').replace(/^Chipá /i,'');
  return n.charAt(0).toUpperCase() + n.slice(1);
}
function renderCats(){
  const box=$('cats'); if(!box) return; box.innerHTML='';
  CATS.forEach((c,i)=>{ const d=document.createElement('div');
    d.className='ct'+(i===curCat?' on':'')+(c.img?' img':''); d.style.setProperty('--k', c.color);
    if(c.img) d.style.backgroundImage=`url("${imgOf('cat', c.id, c.img)}")`;
    d.innerHTML=`<div class="em">${esc(c.emoji||'')}</div><div class="nm">${esc(c.name)}</div>`+
      (c.img && c.id>0 ? `<button type="button" class="xp" data-xp="cat:${c.id}" title="Quitar foto">✕</button>` : '');
    d.onclick=(e)=>{ if(e.target.closest('.xp')) return;
      if(photoMode()){ if(c.id>0) pickPhoto('cat', c.id); else say('Esta categoría es automática: no lleva foto.', false); return; }
      showCat(i); };
    box.appendChild(d); });
}
function tile(p, c, attr, big){
  const pr=priceOf(p), price = pr==null ? 'sin precio' : (p.unit==='KG' ? money(pr/10)+' c/100 g' : money(pr));
  const bg = p.img ? ` style="--k:${c.color};background-image:url('${imgOf('prod', p.id, p.img)}')"` : ` style="--k:${c.color}"`;
  return `<div class="it${p.img?' img':''}${big?' big':''}" ${attr}="${p.id}"${bg} title="${esc(p.name)}">`+
    (p.img ? `<button type="button" class="xp" data-xp="prod:${p.id}" title="Quitar foto">✕</button>` : '')+
    (MANAGER ? `<button type="button" class="fav${p.fav?' on':''}" data-fav="${p.id}" title="${p.fav?'Sacar de':'Agregar a'} Favoritos">${p.fav?'★':'☆'}</button>` : '')+
    `<div class="lbl"><div class="ti">${esc(shortName(p))}</div><div class="pr">${price}</div></div></div>`;
}
function showCat(i){
  curCat=i; localStorage.setItem('pos_cat', i); renderCats();
  const c=CATS[i], box=$('prods'); if(!c||!box) return;
  if(c.fav){ const f=PRODUCTS.filter(p=>p.fav); c.kg=f.filter(p=>p.unit==='KG').map(p=>p.id);
    c.groups=[{name:'Favoritos', ids:f.filter(p=>p.unit!=='KG').map(p=>p.id)}]; }
  $('cat-title').textContent=(c.emoji?c.emoji+' ':'')+c.name;
  let h='';
  if(c.kg.length){
    h+=`<div class="grams">Sin balanza: ${[100,200,300,400,500].map(g=>`<button type="button" data-g="${g}" class="${presetG===g?'sel':''}">${g} g</button>`).join('')}
        <input id="manual-g" inputmode="numeric" placeholder="otro"> g</div>
        <div class="byamt" id="byamt">💲 Por importe: $ <input id="amount-in" inputmode="numeric" placeholder="ej. 4000">
          <span class="fillh" id="fillh"></span></div>
        <div class="muted" style="margin:4px 0 8px;">Poné el chipá en la balanza y tocá el tipo. Sin balanza, elegí los gramos y después el tipo.</div>
        <div class="items">${c.kg.map(id=>byId[id]?tile(byId[id], c, 'data-kg', true):'').join('')}</div>`;
  }
  const groups=c.groups.filter(g=>g.ids.some(id=>byId[id]));
  groups.forEach(g=>{
    if(groups.length>1 || c.kg.length) h+=`<div class="gh">${esc(g.name)}</div>`;
    h+=`<div class="items">${g.ids.filter(id=>byId[id]).map(id=>tile(byId[id], c, 'data-add')).join('')}</div>`;
  });
  if(!h && c.fav) h=`<div class="empty">Todavía no hay favoritos.`+(MANAGER?' Tocá la ☆ de un producto en cualquier categoría para sumarlo acá.':'')+`</div>`;
  if(!h) h=`<div class="empty">Todavía no hay productos en ${esc(c.name)}.`+
    ({{ 'true' if manager else 'false' }} ? ` Agregalos en <a href="{{ url_for('pos_products') }}">Productos y precios</a> con la categoría "${esc(c.members[0]||c.name)}".` : '')+`</div>`;
  box.innerHTML=h;
}
// ---- Fotos: se achican en el navegador (cuadrado de 360 px) y se guardan en la base ----
// Recorte: la foto se ve en un cuadrado; se arrastra para centrarla y la barra la agranda.
const CROP={img:null, kind:'', id:0, z:1, x:0, y:0, drag:null};
function cropBase(){ const im=CROP.img; return 300/Math.min(im.width, im.height); }
function cropClamp(){ const s=cropBase()*CROP.z, w=CROP.img.width*s, h=CROP.img.height*s;
  CROP.x=Math.min(0, Math.max(300-w, CROP.x)); CROP.y=Math.min(0, Math.max(300-h, CROP.y)); }
function cropDraw(){ cropClamp(); const s=cropBase()*CROP.z, g=$('crop-cv').getContext('2d');
  g.fillStyle='#fff'; g.fillRect(0,0,300,300); g.drawImage(CROP.img, CROP.x, CROP.y, CROP.img.width*s, CROP.img.height*s); }
function openCrop(img, kind, id){ Object.assign(CROP,{img, kind, id, z:1}); const s=cropBase();
  CROP.x=(300-img.width*s)/2; CROP.y=(300-img.height*s)/2; $('crop-zoom').value=1; $('crop-modal').classList.add('on'); cropDraw(); }
function closeCrop(){ $('crop-modal').classList.remove('on'); if(CROP.img && CROP.img.src.startsWith('blob:')) URL.revokeObjectURL(CROP.img.src); CROP.img=null; }
(function(){ const el=$('crop'); if(!el) return;
  el.addEventListener('pointerdown', e=>{ CROP.drag={x:e.clientX, y:e.clientY, ox:CROP.x, oy:CROP.y}; el.setPointerCapture(e.pointerId); });
  el.addEventListener('pointermove', e=>{ if(!CROP.drag||!CROP.img) return; CROP.x=CROP.drag.ox+e.clientX-CROP.drag.x; CROP.y=CROP.drag.oy+e.clientY-CROP.drag.y; cropDraw(); });
  el.addEventListener('pointerup', ()=>{ CROP.drag=null; });
  $('crop-zoom').oninput=()=>{ const nz=+$('crop-zoom').value, cx=150, cy=150, k=nz/CROP.z;
    CROP.x=cx-(cx-CROP.x)*k; CROP.y=cy-(cy-CROP.y)*k; CROP.z=nz; cropDraw(); };
  $('crop-cancel').onclick=closeCrop;
  $('crop-ok').onclick=async()=>{ const out=document.createElement('canvas'); out.width=out.height=360; const s=cropBase()*CROP.z*1.2;
    const g=out.getContext('2d'); g.fillStyle='#fff'; g.fillRect(0,0,360,360);
    g.drawImage(CROP.img, CROP.x*1.2, CROP.y*1.2, CROP.img.width*s, CROP.img.height*s);
    const kind=CROP.kind, id=CROP.id; closeCrop(); await sendPhoto(kind, id, out.toDataURL('image/jpeg', 0.82)); };
})();
let fileInp=null;
function pickPhoto(kind, id){
  if(!fileInp){ fileInp=document.createElement('input'); fileInp.type='file'; fileInp.accept='image/*'; fileInp.style.display='none'; document.body.appendChild(fileInp); }
  fileInp.value='';
  fileInp.onchange=()=>{ const f=fileInp.files[0]; if(!f) return; const img=new Image();
    img.onload=()=>openCrop(img, kind, id);
    img.onerror=()=>say('No pude leer esa imagen.', false);
    img.src=URL.createObjectURL(f); };
  fileInp.click();
}
async function sendPhoto(kind, id, data){
  try{
    const r=await fetch(PHOTO_API,{method:'POST',headers:{'Content-Type':'application/json'},credentials:'same-origin',
      body:JSON.stringify({kind, id, data})});
    const j=await r.json(); if(!j.ok){ say(j.error||'No se pudo guardar la foto.', false); return; }
    if(kind==='prod'){ byId[id].img=j.v; } else { CATS.forEach(c=>{ if(c.id===id) c.img=j.v; }); }
    showCat(curCat); say(data?'Foto guardada.':'Foto quitada.', true);
  }catch(e){ say('Sin conexión: la foto no se guardó.', false); }
}
function setModes(){ document.querySelector('.catalog').classList.toggle('pm', photoMode()); $('photo-help').style.display=photoMode()?'block':'none';
  document.querySelector('.catalog').classList.toggle('em-mode', priceMode()); $('price-help').style.display=priceMode()?'block':'none'; }
if($('photo-mode')) $('photo-mode').onchange=()=>{ if(photoMode()) $('price-mode').checked=false; setModes(); };
if($('price-mode')) $('price-mode').onchange=()=>{ if(priceMode()) $('photo-mode').checked=false; setModes(); };
// ---- Favoritos y precios ----
async function toggleFav(id){
  try{ const r=await fetch(FAV_API,{method:'POST',headers:{'Content-Type':'application/json'},credentials:'same-origin',body:JSON.stringify({id})});
    const j=await r.json(); if(!j.ok){ say(j.error||'No se pudo cambiar.', false); return; }
    byId[id].fav=j.on; showCat(curCat); say(j.on?'★ Agregado a Favoritos.':'Sacado de Favoritos.', true);
  }catch(e){ say('Sin conexión: no se cambió.', false); }
}
let pmId=0;
const fmtN = v => v==null ? '' : Math.round(v).toLocaleString('es-AR');
function openPrice(id){ const p=byId[id]; if(!p) return; pmId=id; $('pm-name').textContent=p.name;
  const kg=p.unit==='KG'; $('pm-l1').textContent = kg ? 'Precio local por kilo' : 'Precio local';
  $('pm-price').value=fmtN(p.price); $('pm-apps').value=fmtN(p.price_apps);
  $('pm-hint').textContent = kg ? 'Va por kilo. Ej.: $ 27.000 el kilo = $ 2.700 cada 100 g.' : '';
  $('price-modal').classList.add('on'); $('pm-price').focus(); $('pm-price').select(); }
if($('pm-cancel')){ $('pm-cancel').onclick=()=>$('price-modal').classList.remove('on');
  $('pm-ok').onclick=async()=>{ try{
      const r=await fetch(PRICE_API,{method:'POST',headers:{'Content-Type':'application/json'},credentials:'same-origin',
        body:JSON.stringify({id:pmId, price:$('pm-price').value, price_apps:$('pm-apps').value})});
      const j=await r.json(); if(!j.ok){ alert(j.error||'No se pudo guardar.'); return; }
      Object.assign(byId[pmId], {price:j.price, price_apps:j.price_apps}); $('price-modal').classList.remove('on');
      render(); say('Precio guardado: '+byId[pmId].name, true);
    }catch(e){ alert('Sin conexión: el precio no se guardó.'); } }; }
const money = v => '$ ' + Math.round(v).toLocaleString('es-AR');
// ---- Ventas en paralelo: cada pestaña es una venta abierta, guardada en esta PC ----
let tabs = []; let cur = 0; let tabSeq = 1;
try { const s = JSON.parse(localStorage.getItem('pos_tabs') || 'null');
  if (s && s.tabs && s.tabs.length) { tabs = s.tabs.map(t => ({...t, cart: (t.cart||[]).filter(l => byId[l.product_id])})); cur = Math.min(s.cur||0, tabs.length-1); tabSeq = s.seq || tabs.length+1; } } catch(e) {}
if (!tabs.length) tabs = [newTab()];
function newTab(){ return {name: 'Venta ' + (tabSeq++), seller: ME, channel: 'LOCAL', cart: []}; }
function T(){ return tabs[cur]; }
function persist(){ localStorage.setItem('pos_tabs', JSON.stringify({tabs, cur, seq: tabSeq})); }
let weightG = 0, scaleOn = false, presetG = 0;
function priceOf(p, ch){ ch = ch || T().channel;
  if(p.cat==='Delivery' && ch!=='LOCAL') return null;
  if(ch==='INT_LOCAL') return p.cost || null;
  if(ch==='INT_LLEVAR') return p.price ? Math.round(p.price*0.8) : null;
  return ch==='PEDIDOSYA'||ch==='RAPPI' ? p.price_apps : (ch==='MAYORISTA' ? (p.price_wholesale||p.price) : p.price); }
const isInt = ch => ch==='INT_LOCAL' || ch==='INT_LLEVAR';
const CASH_DISC = {{ cash_disc }};
function discOf(t){ if(!t.disc || t.channel!=='LOCAL') return 0;
  return Math.round(t.cart.reduce((a,l)=>a+(byId[l.product_id].cat==='Delivery'?0:(lineTotal(l, t.channel)||0)),0)*CASH_DISC/100); }
function say(t, ok){ const m=$('msg'); m.textContent=t; m.className='msg '+(ok?'ok':'err'); if(ok){setTimeout(()=>{if(m.textContent===t)m.textContent='';},2500);} }
function lineTotal(l, ch){ const p=byId[l.product_id], pr=priceOf(p, ch); if(pr==null) return null;
  if(p.unit==='KG' && l.amount) return l.amount;
  return p.unit==='KG' ? pr*l.weight_g/1000 : pr*l.qty; }
function tabTotal(t){ return t.cart.reduce((a,l)=>a+(lineTotal(l, t.channel)||0),0) - discOf(t); }
function renderTabs(){
  const box=$('tabs'); box.innerHTML='';
  tabs.forEach((t,i)=>{ const b=document.createElement('button'); b.className=i===cur?'sel':'';
    b.innerHTML=`${t.name}<span class="n">${t.cart.length?money(tabTotal(t)):'vacía'}</span>` + (tabs.length>1 && !t.cart.length ? ' ✕' : '');
    b.onclick=(e)=>{ if(i===cur && tabs.length>1 && !t.cart.length && e.offsetX > b.offsetWidth-22){ tabs.splice(i,1); cur=Math.max(0,cur-1); } else cur=i; render(); };
    box.appendChild(b); });
  const add=document.createElement('button'); add.textContent='+ Nueva venta'; add.onclick=()=>{ tabs.push(newTab()); cur=tabs.length-1; render(); };
  box.appendChild(add);
}
function render(){
  const t=T(); renderTabs();
  $('seller').value = t.seller; document.querySelectorAll('#chan button').forEach(b=>b.classList.toggle('sel', b.dataset.ch===t.channel || (isInt(t.channel) && b.dataset.ch==='INT_LOCAL')));
  if(isInt(t.channel)) $('int-mode').value=t.channel;
  $('consumer-box').classList.toggle('on', isInt(t.channel)); $('consumer').value = t.consumer || '';
  $('consumer-hint').textContent = t.channel==='INT_LOCAL' ? '· al costo · se descuenta del sueldo' : (t.channel==='INT_LLEVAR' ? '· 20 % menos · se descuenta del sueldo' : '');
  const tb=$('cart'); tb.innerHTML=''; let total=0, missing=false;
  t.cart.forEach((l,i)=>{
    const p=byId[l.product_id], lt=lineTotal(l); if(lt==null) missing=true; else total+=lt;
    const what = p.unit!=='KG' ? p.name
      : l.amount ? `${p.name} por ${money(l.amount)}${l.real_g?` (pesó ${gtxt(l.real_g)})`:''}`
      : `${p.name} ${gtxt(l.weight_g)}${l.real_g && l.real_g!==l.weight_g ? ` <span class="muted">(pesó ${gtxt(l.real_g)})</span>` : ''}${overMargin(l.weight_g) && l.real_g ? ' <span class="muted">(pasó el margen)</span>' : ''}${l.manual?' ✍':''}`;
    const qty = p.unit==='KG' ? '' : `<button data-q="${i}" data-d="-1">−</button> ${l.qty} <button data-q="${i}" data-d="1">+</button>`;
    tb.insertAdjacentHTML('beforeend', `<tr><td>${what}</td><td class="r">${qty}</td><td class="r">${lt==null?'sin precio':money(lt)}</td><td><button data-rm="${i}">✕</button></td></tr>`);
  });
  const disc=discOf(t); if(disc){ total-=disc; tb.insertAdjacentHTML('beforeend', `<tr class="disc"><td>Descuento ${CASH_DISC} % efectivo</td><td></td><td class="r">−${money(disc)}</td><td></td></tr>`); }
  const db=$('disc-btn'); db.classList.toggle('show', t.channel==='LOCAL' && t.cart.length>0); db.classList.toggle('on', !!t.disc && t.channel==='LOCAL');
  db.textContent = t.disc ? `🏷 Descuento ${CASH_DISC} % efectivo aplicado (tocá para sacarlo)` : `🏷 Aplicar descuento ${CASH_DISC} % efectivo`;
  $('total').textContent = money(total);
  const pay=$('pay'); pay.innerHTML='';
  CH_PAY[t.channel].forEach(k=>{ if(k==='MP_CRED'||k==='MP_TRANSF') return; const b=document.createElement('button'); b.textContent=(k==='MP_DEB'?'MP otro (transf. o tarjeta)':(k==='MP'?'Mercado Pago (QR)':PAYMENTS[k])); b.className=(k==='BNA'?'bna':(k==='PEDIDOSYA'||k==='RAPPI'?'app':(k==='CONSUMO'?'int':(k==='MP_DEB'?'card':'')))); b.disabled=!t.cart.length||missing||(isInt(t.channel)&&!t.consumer)||(!!disc&&k!=='EFECTIVO');
    b.onclick=()=>{ if(k==='MP_DEB'){ $('card-modal').classList.add('on'); return; } checkout(k); }; pay.appendChild(b); });
  if(missing) say(isInt(t.channel) ? 'Hay productos sin costo cargado para consumo interno.' : 'Hay productos sin precio para este canal.', false);
  showCat(curCat); persist();
}
function add(id, extra){ const p=byId[id]; if(!p) return; const cart=T().cart;
  if(p.unit==='KG'){ cart.push(Object.assign({product_id:id}, extra)); }
  else { const l=cart.find(x=>x.product_id===id); if(l) l.qty++; else cart.push({product_id:id, qty:1}); }
  render(); say('+ '+p.name+' ('+T().name+')', true); $('scan').focus();
}
function askWeight(pid, g, done){ const p=byId[pid], pr=priceOf(p)||0, r=g-g%100, m=$('w-modal');
  $('wm-title').textContent=`${shortName(p)} ${gtxt(g)}`;
  $('wm-real').innerHTML=`Peso real<br><b>${money(pr*g/1000)}</b>`;
  $('wm-round').innerHTML=`Peso redondo (${gtxt(r)})<br><b>${money(pr*r/1000)}</b>`;
  const close=()=>m.classList.remove('on');
  $('wm-real').onclick=()=>{ close(); done(g); }; $('wm-round').onclick=()=>{ close(); done(r); }; $('wm-x').onclick=close;
  m.classList.add('on'); }
function fillHint(){ const inp=$('amount-in'), out=$('fillh'); if(!inp||!out) return;
  const amt=parseInt((inp.value||'').replace(/\D/g,''),10), c=CATS[curCat];
  $('byamt').classList.toggle('on', amt>0);
  if(!(amt>0) || !c){ out.textContent=''; return; }
  out.textContent='Llená hasta: '+c.kg.map(id=>byId[id]).filter(p=>p&&priceOf(p)).map(p=>`${shortName(p)} ${gtxt(amt*1000/priceOf(p))}`).join(' · ')+'. Después tocá el tipo.'; }
document.addEventListener('input', e=>{ if(e.target && e.target.id==='amount-in') fillHint(); });
function setPreset(g){ presetG=g; document.querySelectorAll('[data-g]').forEach(b=>b.classList.toggle('sel', +b.dataset.g===g)); }
document.addEventListener('click', e=>{
  const xp=e.target.closest('[data-xp]'); if(xp){ e.stopPropagation(); const [kind,id]=xp.dataset.xp.split(':');
    if(confirm('¿Quitar esta foto?')) sendPhoto(kind, +id, ''); return; }
  const fv=e.target.closest('[data-fav]'); if(fv){ e.stopPropagation(); toggleFav(+fv.dataset.fav); return; }
  if(photoMode()){ const t=e.target.closest('[data-add],[data-kg]'); if(t){ pickPhoto('prod', +(t.dataset.add||t.dataset.kg)); return; } }
  if(priceMode()){ const t=e.target.closest('[data-add],[data-kg]'); if(t){ openPrice(+(t.dataset.add||t.dataset.kg)); return; } }
  const a=e.target.closest('[data-add]'); if(a){ add(+a.dataset.add); return; }
  const g=e.target.closest('[data-g]'); if(g){ setPreset(presetG===+g.dataset.g?0:+g.dataset.g); if($('manual-g')) $('manual-g').value=''; return; }
  const px=e.target.closest('[data-pesx]'); if(px){ pesadas.splice(+px.dataset.pesx,1); renderPes(); return; }
  const ps=e.target.closest('[data-pes]'); if(ps){ pesSel=+ps.dataset.pes; renderPes(); return; }
  const k=e.target.closest('[data-kg]'); if(k){
    let grams=weightG, manual=false, fromPes=-1;
    const typed=parseInt((($('manual-g')||{}).value||'').replace(/\D/g,''),10);
    if(typed>0){ grams=typed; manual=true; }
    else if(presetG>0){ grams=presetG; manual=true; }
    else if(pesadas.length){ fromPes=Math.min(pesSel, pesadas.length-1); grams=pesadas[fromPes]; }
    const amt=parseInt((($('amount-in')||{}).value||'').replace(/\D/g,''),10);
    if(amt>0){
      // Venta por importe: se cobra justo; si hay pesada o peso en la balanza, se guarda para control.
      if(manual){ grams=0; fromPes=-1; }
      if(fromPes>=0){ pesadas.splice(fromPes,1); pesSel=0; renderPes(); } else if(grams>0){ heldG=0; usedLive=true; }
      $('amount-in').value=''; fillHint(); presetG=0;
      add(+k.dataset.kg, {amount: amt, real_g: grams>0 ? grams : null}); return; }
    if(!(grams>0)){ say('No hay peso. Poné el producto en la balanza o elegí los gramos.', false); return; }
    const pid=+k.dataset.kg;
    const commit=(cg)=>{
      if(fromPes>=0){ pesadas.splice(fromPes,1); pesSel=0; renderPes(); }
      else if(!manual){ heldG=0; usedLive=true; }  // ya se usó: no la guardes otra vez al sacarla
      presetG=0; if($('manual-g')) $('manual-g').value='';
      add(pid, manual ? {weight_g: grams, manual} : {weight_g: cg, real_g: grams});
      say(`+ ${shortName(byId[pid])} ${gtxt(cg)} = ${money((priceOf(byId[pid])||0)*cg/1000)}`, true); };
    if(!manual && overMargin(grams)){ askWeight(pid, grams, commit); return; }
    commit(manual ? grams : chargeG(grams)); return; }
  const rm=e.target.closest('[data-rm]'); if(rm){ T().cart.splice(+rm.dataset.rm,1); render(); return; }
  const q=e.target.closest('[data-q]'); if(q){ const l=T().cart[+q.dataset.q]; l.qty+=(+q.dataset.d); if(l.qty<1) T().cart.splice(+q.dataset.q,1); render(); return; }
  const ch=e.target.closest('[data-ch]'); if(ch){ if(!(ch.dataset.ch==='INT_LOCAL' && isInt(T().channel))) T().channel=ch.dataset.ch; render(); }
});
$('seller').onchange=()=>{ T().seller=$('seller').value; render(); };
$('consumer').onchange=()=>{ T().consumer=$('consumer').value; render(); };
$('int-mode').onchange=()=>{ T().channel=$('int-mode').value; render(); };
$('disc-btn').onclick=()=>{ T().disc=!T().disc; render(); };
$('cm-deb').onclick=()=>{ $('card-modal').classList.remove('on'); checkout('MP_DEB'); };
$('cm-transf').onclick=()=>{ $('card-modal').classList.remove('on'); checkout('MP_TRANSF'); };
$('cm-cred').onclick=()=>{ $('card-modal').classList.remove('on'); checkout('MP_CRED'); };
$('cm-x').onclick=()=>$('card-modal').classList.remove('on');
// Lector de códigos: escribe el número y manda Enter.
$('scan').addEventListener('keydown', e=>{
  if(e.key!=='Enter') return; e.preventDefault();
  const v=$('scan').value.trim(); if(!v) return;
  let qty=1, code=v; const m=v.match(/^(\d+)\*(.+)$/); if(m){ qty=+m[1]; code=m[2]; }
  const p = PRODUCTS.find(x=>x.barcode===code) || PRODUCTS.find(x=>String(x.code)===code)
         || (code.length===13 && code[0]==='2' ? PRODUCTS.find(x=>x.code===+code.slice(1,6)) : null);
  $('scan').value=''; $('results').style.display='none';
  if(!p){ say('No encontré el código '+code+'.', false); return; }
  if(p.unit==='KG'){ const ci=CATS.findIndex(c=>c.kg.includes(p.id)); if(ci>=0 && ci!==curCat) showCat(ci);
    document.querySelector(`[data-kg="${p.id}"]`)?.click(); return; }
  for(let i=0;i<qty;i++) add(p.id);
});
$('scan').addEventListener('input', ()=>{
  const v=$('scan').value.trim().toLowerCase(), r=$('results');
  if(v.length<2 || /^\d+(\*\d*)?$/.test(v)){ r.style.display='none'; return; }
  const hits=PRODUCTS.filter(p=>p.name.toLowerCase().includes(v)).slice(0,12);
  r.innerHTML=hits.map(p=>`<div data-add="${p.id}">${p.code} · ${p.name} · ${priceOf(p)==null?'sin precio':(p.unit==='KG'?money(priceOf(p)/10)+' c/100 g':money(priceOf(p)))}</div>`).join('');
  r.style.display=hits.length?'block':'none';
});
async function checkout(pay){
  const t=T(); document.querySelectorAll('#pay button').forEach(b=>b.disabled=true);
  try{
    const r=await fetch('{{ url_for("pos_api_sale") }}',{method:'POST',headers:{'Content-Type':'application/json'},credentials:'same-origin',
      body:JSON.stringify({channel:t.channel, payment:pay, seller:t.seller, consumer:isInt(t.channel)?(t.consumer||''):'', cash_discount:!!(t.disc&&t.channel==='LOCAL'&&pay==='EFECTIVO'), items:t.cart})});
    const j=await r.json();
    if(!j.ok){ say(j.error||'No se pudo guardar.', false); render(); return; }
    const done=t.name; if(tabs.length>1){ tabs.splice(cur,1); cur=Math.max(0,cur-1); } else { tabs[0]=newTab(); }
    render(); say(done+' guardada: '+money(j.total)+' · '+PAYMENTS[pay], true); loadSummary();
  }catch(e){ say('Sin conexión: la venta no se guardó. Probá de nuevo.', false); render(); }
  $('scan').focus();
}
async function loadSummary(){
  const j=await (await fetch('{{ url_for("pos_api_summary") }}',{credentials:'same-origin'})).json();
  $('sum-count').textContent = `${j.count} venta(s) · ${money(j.total)}`+(j.by_payment.CONSUMO?` · consumo interno ${money(j.by_payment.CONSUMO)}`:'');
  $('sum').innerHTML = Object.entries(j.by_payment).filter(([k,v])=>v).map(([k,v])=>`<tr><td>${PAYMENTS[k]}</td><td style="text-align:right">${money(v)}</td></tr>`).join('');
}
// ---- Balanza por cable (Web Serial, Chrome o Edge en la PC) ----
let port=null, writer=null, poll=null, raw='';
$('baud').value = localStorage.getItem('pos_baud') || '9600';
function setScale(on, text){ scaleOn=on; $('sc-dot').className='dot'+(on?' on':''); $('sc-state').lastChild.textContent=text; }
// Pesadas: cuando sacan la bolsa y la balanza vuelve a 0, se guarda el último peso quieto.
// Así se puede llenar la bolsa con calma, embolsar y recién después tocar el tipo en la PC.
let pesadas=[], pesSel=0, lastG=0, steadySince=0, heldG=0, usedLive=false;
const ZERO_G=10, MIN_G=20, STEADY_MS=600;
function renderPes(){ const b=$('pes'); if(!b) return;
  if(pesSel>=pesadas.length) pesSel=0;
  b.innerHTML = pesadas.length ? 'Pesadas: '+pesadas.map((g,i)=>`<button type="button" data-pes="${i}" class="${i===pesSel?'sel':''}">${g.toLocaleString('es-AR')} g${chargeG(g)!==g?`<small>→ ${chargeG(g)}</small>`:''}${overMargin(g)?'<small>⚠</small>':''}<i data-pesx="${i}">✕</i></button>`).join('')+
    '<span class="muted">Tocá el tipo de chipá para cargar la marcada.</span>' : ''; }
function showWeight(kg){
  const g=Math.round(kg*1000), now=Date.now();
  if(g!==lastG){ lastG=g; steadySince=now; }
  if(g>=MIN_G && now-steadySince>=STEADY_MS) heldG=g;   // peso quieto
  if(g<=ZERO_G && usedLive){ usedLive=false; heldG=0; }
  if(g>=MIN_G && usedLive && now-steadySince>=STEADY_MS) heldG=0;
  if(g<=ZERO_G && heldG>=MIN_G){ pesadas.push(heldG); heldG=0; renderPes(); say('Pesada guardada: '+pesadas[pesadas.length-1].toLocaleString('es-AR')+' g', true); }
  weightG=g; $('weight').textContent=g.toLocaleString('es-AR')+' g';
  const h=$('whint'); if(h){ if(g<MIN_G){ h.textContent=''; h.className='whint'; }
    else if(overMargin(g)){ h.textContent=`⚠ Pasa ${g%100} g: sacá ${toTake(g)} chipá`; h.className='whint bad'; }
    else if(chargeG(g)!==g){ h.textContent=`✔ Se cobra ${gtxt(chargeG(g))}`; h.className='whint ok'; }
    else { h.textContent=''; h.className='whint'; } } }
async function openPort(p){
  port=p; await port.open({baudRate:+$('baud').value, dataBits:8, stopBits:1, parity:'none'});
  localStorage.setItem('pos_baud', $('baud').value);
  writer=port.writable.getWriter(); setScale(true,'conectada'); readLoop();
  // Systel: la PC manda ENQ (0x05) y la balanza responde con el peso en ASCII.
  poll=setInterval(()=>{ writer.write(new Uint8Array([5])).catch(()=>{}); }, 400);
}
async function readLoop(){
  const reader=port.readable.getReader(), dec=new TextDecoder();
  try{ while(true){ const {value,done}=await reader.read(); if(done) break;
    raw=(raw+dec.decode(value)).slice(-120); $('raw').textContent='Balanza dice: '+raw.replace(/[\x00-\x1f]/g,'·');
    const m=raw.match(/(\d{1,2}[.,]\d{3})(?!.*\d[.,]\d{3})/s); if(m) showWeight(parseFloat(m[1].replace(',','.')));
  } } catch(e){} finally { reader.releaseLock(); setScale(false,'desconectada'); clearInterval(poll); }
}
$('sc-connect').onclick=async()=>{
  if(!('serial' in navigator)){ say('Este navegador no conecta la balanza. Usá Chrome o Edge en la PC.', false); return; }
  try{ await openPort(await navigator.serial.requestPort()); }catch(e){ say('No se conectó: '+e.message, false); }
};
if('serial' in navigator){ navigator.serial.getPorts().then(ps=>{ if(ps.length) openPort(ps[0]).catch(()=>{}); }); }
render(); loadSummary(); $('scan').focus();
</script>
{{ reminder_js|safe }}
</body>
</html>
"""

REPORT_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><title>Resumen de ventas {{ day_txt }} - PORA</title>{{ base_css|safe }}
<style>
  body{max-width:1000px;}
  .kpis{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin:10px 0;}
  .kpi{border:1px solid #ddd;border-radius:12px;padding:10px;background:#fafafa;}
  .kpi b{display:block;font-size:22px;} .kpi span{font-size:12px;color:#666;}
  .two{display:grid;grid-template-columns:1fr 1fr;gap:14px;}
  @media (max-width:800px){.kpis{grid-template-columns:1fr 1fr;}.two{grid-template-columns:1fr;}}
  table.t{border-collapse:collapse;width:100%;font-size:14px;margin-bottom:8px;}
  .t th,.t td{padding:5px 8px;border-bottom:1px solid #e5e5e5;text-align:left;} .t .r{text-align:right;white-space:nowrap;}
  .t th{position:sticky;top:0;background:#fff;}
  .ok{color:#1d7a46;font-weight:700;} .bad{color:#b42318;font-weight:700;} .warn{color:#b45309;font-weight:700;}
  .note{background:#fff4d6;border:1px solid #e6b45b;border-radius:10px;padding:8px 10px;font-size:13px;margin:8px 0;}
  @media print{.noprint{display:none;} body{max-width:none;}}
</style></head>
<body>
<div class="noprint"><a href="{{ url_for('pos_index') }}">&larr; Volver a Ventas</a>
  <form method="get" style="display:inline;margin-left:10px;">Día <input type="date" name="d" value="{{ day }}"> <button class="btn">Ver</button></form>
  <button class="btn" type="button" onclick="window.print()">🖨 Imprimir / PDF</button></div>
<h2>Resumen de ventas · {{ day_txt }}</h2>
<div class="note">Informe de prueba: sale de las ventas cargadas en esta pantalla. Todavía no reemplaza al cierre de caja.
  Sirve para compararlo con el cierre y encontrar qué falta cargar.</div>

<div class="kpis">
  <div class="kpi"><b>{{ money(r.total) }}</b><span>Total vendido</span></div>
  <div class="kpi"><b>{{ r.count }}</b><span>Ventas</span></div>
  <div class="kpi"><b>{{ money(r.avg) }}</b><span>Ticket promedio</span></div>
  <div class="kpi"><b>{{ money(r.total - r.cost) }}</b><span>Ganancia bruta{% if r.cost_missing %} (faltan costos){% endif %}</span></div>
</div>

<h3>Ventas contra cierre de caja</h3>
<table class="t">
  <tr><th>Medio</th><th class="r">Ventas (pantalla)</th><th class="r">Cierre de caja (a mano)</th><th class="r">Diferencia</th></tr>
  {% for k in ['EFECTIVO','MP','BNA','PEDIDOSYA','RAPPI'] %}
    {% set a = r.mp_total if k == 'MP' else r.by_payment.get(k, 0) %}{% set b = r.caja.get(k, 0) %}{% set d = b - a %}
    <tr><td>{{ payments[k] }}{% if k == 'MP' %} (todo){% endif %}</td><td class="r">{{ money(a) }}</td><td class="r">{{ money(b) if r.has_caja else '—' }}</td>
      <td class="r {{ 'ok' if d == 0 else ('warn' if d > 0 else 'bad') }}">{% if r.has_caja %}{{ ('+' if d > 0 else '') ~ money(d) }}{% else %}—{% endif %}</td></tr>
  {% endfor %}
  {% set ta = r.total %}{% set tb = r.caja.values()|sum %}
  <tr><th>Total</th><th class="r">{{ money(ta) }}</th><th class="r">{{ money(tb) if r.has_caja else '—' }}</th>
    <th class="r {{ 'ok' if tb == ta else ('warn' if tb > ta else 'bad') }}">{% if r.has_caja %}{{ ('+' if tb > ta else '') ~ money(tb - ta) }}{% else %}—{% endif %}</th></tr>
</table>
<div class="muted" style="font-size:12px;">
  <span class="ok">0</span>: coincide · <span class="warn">+</span>: el cierre tiene más (ventas sin cargar en la pantalla) ·
  <span class="bad">−</span>: la pantalla tiene más (falta en el cierre o se anotó en otro medio).
  {% if not r.has_caja %}Ese día todavía no tiene cierre de caja.{% endif %}</div>

{% if r.mp.rows %}<h3>Mercado Pago: lo que descuenta (estimado)</h3>
<table class="t"><tr><th>Cobro</th><th class="r">Cobrado</th><th class="r">IIBB</th><th class="r">Cargo MP</th><th class="r">Te queda</th></tr>
  {% for m in r.mp.rows %}<tr><td>{{ payments[m.key] }}</td><td class="r">{{ money(m.gross) }}</td><td class="r">−{{ money(m.iibb) }}</td>
    <td class="r">−{{ money(m.fee) }}</td><td class="r">{{ money(m.net) }}</td></tr>{% endfor %}
  <tr><th>Total ({{ r.mp.pct }} %)</th><th class="r">{{ money(r.mp.gross) }}</th><th class="r">−{{ money(r.mp.iibb) }}</th>
    <th class="r">−{{ money(r.mp.fee) }}</th><th class="r">{{ money(r.mp.net) }}</th></tr>
</table>{% endif %}
{% if r.orders_money %}<div class="muted">📦 Señas y saldos de pedidos por encargo: <b>{{ money(r.orders_money) }}</b> (están en el total, por medio de pago).</div>{% endif %}
{% if r.cash_disc %}<div class="muted">🏷 Descuento en efectivo: <b>{{ money(r.cash_disc) }}</b> en {{ r.cash_disc_n }} venta(s).</div>{% endif %}

<div class="two">
  <div><h3>Por turno</h3>
    <table class="t"><tr><td>Mañana (antes de las 14)</td><td class="r">{{ money(r.by_turn.MORNING) }}</td></tr>
      <tr><td>Tarde</td><td class="r">{{ money(r.by_turn.AFTERNOON) }}</td></tr></table>
    <h3>Por canal</h3>
    <table class="t">{% for k, v in r.by_channel.items() %}<tr><td>{{ channels.get(k, k) }}</td><td class="r">{{ money(v) }}</td></tr>{% endfor %}
      {% if not r.by_channel %}<tr><td class="muted">Sin ventas.</td></tr>{% endif %}</table>
  </div>
  <div><h3>Por vendedor</h3>
    <table class="t"><tr><th>Quién</th><th class="r">Ventas</th><th class="r">Total</th></tr>
      {% for k, v in r.by_seller.items() %}<tr><td>{{ k }}</td><td class="r">{{ v.n }}</td><td class="r">{{ money(v.total) }}</td></tr>{% endfor %}</table>
  </div>
</div>

{% if r.internal %}<h3>🍽 Consumos internos</h3>
<div class="muted">No entran a la caja. Se descuentan del sueldo y bajan el stock.</div>
<table class="t"><tr><th>Hora</th><th>Quién</th><th>Dónde</th><th class="r">Importe</th></tr>
  {% for c in r.internal %}<tr><td>{{ hhmm(c.sale.created_at) }}</td><td>{{ c.who }}</td>
    <td>{{ 'En el local (costo)' if c.sale.channel == 'INT_LOCAL' else 'Para llevar (-20 %)' }}</td><td class="r">{{ money(c.sale.total) }}</td></tr>{% endfor %}
  <tr><th colspan="3">Total</th><th class="r">{{ money(r.internal_total) }}</th></tr>
</table>{% endif %}

<h3>Productos</h3>
<table class="t"><tr><th>Producto</th><th class="r">Cantidad</th><th class="r">Vendido</th><th class="r">Costo</th><th class="r">Ganancia</th></tr>
  {% for name, v in r.products %}<tr><td>{{ name }}</td>
    <td class="r">{% if v.g %}{{ '{:,}'.format(v.g).replace(',', '.') }} g{% else %}{{ v.qty }}{% endif %}</td>
    <td class="r">{{ money(v.total) }}</td><td class="r">{{ money(v.cost) if v.cost else '—' }}</td><td class="r">{{ money(v.total - v.cost) if v.cost else '—' }}</td></tr>{% endfor %}
  {% if not r.products %}<tr><td colspan="5" class="muted">Sin ventas ese día.</td></tr>{% endif %}
</table>
{% if r.manual_weights %}<div class="muted">✍ {{ r.manual_weights }} línea(s) con peso tipeado a mano, sin balanza.</div>{% endif %}
<div class="muted">🎁 Gramos de regalo por el margen: <b>{{ '{:,}'.format(r.gift_g).replace(',', '.') }} g</b> ({{ money(r.gift_value) }} a precio de venta).
  {% if r.by_amount %}· 💲 {{ r.by_amount }} venta(s) de chipá por importe.{% endif %}</div>

{% if manager and r.sales %}<h3>Ventas del día</h3>
<div class="muted">Para borrar una venta de prueba, tocá Anular. Deja de sumar en todo el resumen.</div>
<table class="t"><tr><th>Hora</th><th>Vendedor</th><th>Canal</th><th>Pago</th><th class="r">Total</th><th></th></tr>
  {% for s in r.sales %}<tr><td>{{ hhmm(s.created_at) }}</td><td>{{ s.seller }}</td><td>{{ channels.get(s.channel, s.channel) }}</td>
    <td>{{ payments.get(s.payment, s.payment) }}</td><td class="r">{{ money(s.total) }}</td>
    <td><form method="post" action="{{ url_for('pos_void') }}" style="margin:0;" onsubmit="var r=prompt('Motivo de la anulación', 'prueba');if(!r)return false;this.reason.value=r;">
      <input type="hidden" name="id" value="{{ s.id }}"><input type="hidden" name="reason"><input type="hidden" name="back" value="{{ day }}">
      <button style="background:#b42318;color:#fff;border:0;border-radius:8px;padding:4px 10px;cursor:pointer;">🗑 Anular</button></form></td></tr>{% endfor %}
</table>{% endif %}

{% if r.voided %}<h3>Anuladas</h3>
<table class="t"><tr><th>Hora</th><th>Vendedor</th><th class="r">Total</th><th>Anuló</th><th>Motivo</th></tr>
  {% for s in r.voided %}<tr><td>{{ hhmm(s.created_at) }}</td><td>{{ s.seller }}</td>
    <td class="r">{{ money(s.total) }}</td><td>{{ s.voided_by or '' }}</td><td>{{ (s.note or '').split('Anulada: ')[-1] }}</td></tr>{% endfor %}
</table>{% endif %}
</body></html>
"""

PRODUCTS_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><title>Productos - PORA</title>{{ base_css|safe }}
<style>
  body{max-width:1400px;} .t{width:100%;border-collapse:collapse;font-size:13px;}
  .t th{position:sticky;top:0;background:#f4f4f4;padding:6px;text-align:left;}
  .t td{padding:4px;border-bottom:1px solid #eee;} .t input{width:100%;box-sizing:border-box;padding:4px;}
  .t input.n{max-width:90px;text-align:right;} .cat td{background:#f3efff;font-weight:700;}
  .th{width:44px;height:44px;border-radius:8px;object-fit:cover;vertical-align:middle;background:#eee;display:inline-block;}
  .pb{border:1px solid #ccc;background:#fff;border-radius:6px;cursor:pointer;padding:3px 6px;}
</style></head>
<body>
<a href="{{ url_for('pos_index') }}">&larr; Volver a Ventas</a>
<h2>Productos y precios</h2>
{% if msg %}<div class="box" style="border-color:#7ad2a4;background:#dff5e6;"><b>{{ msg }}</b></div>{% endif %}
{% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{ err }}</div>{% endif %}
{% if is_admin %}<form method="post" class="box" style="margin:8px 0;"><input type="hidden" name="action" value="public">
  <label><input type="checkbox" name="on" value="1" {% if public %}checked{% endif %} onchange="this.form.submit()">
  Mostrar Ventas y Stock a supervisores y colaboradores</label>
  <span class="muted">{{ 'Hoy lo ven todos.' if public else 'Hoy lo ves solo vos.' }}</span></form>{% endif %}
<form method="post" class="box" style="margin:8px 0;"><input type="hidden" name="action" value="rates">
  <b>Descuentos (%)</b>
  {% for k, lbl in rate_labels.items() %}<label style="margin-left:10px;">{{ lbl }} <input name="rate_{{ k }}" value="{{ '%g'|format(rates[k]) }}" size="5"> %</label>{% endfor %}
  <button class="btn">Guardar</button>
  <div class="muted">Los cargos de MP van con IVA. La retención de IIBB sale del padrón de cada mes: miralo en un cobro de MP.</div></form>
<form method="post" class="box" style="margin:8px 0;"><input type="hidden" name="action" value="margin">
  <b>Margen del chipá por peso:</b> <input name="margin" value="{{ margin_g }}" size="3" inputmode="numeric"> g
  <button class="btn">Guardar</button>
  <div class="muted">Si la bolsa pasa del múltiplo de 100 g por hasta este margen, se cobra el múltiplo (ej.: 312 g se cobra 300 g).
  Si pasa más, el programa avisa "sacá 1 chipá". Nunca se cobra de más. Un chipá pesa unos 16 g.</div></form>
<h3>Categorías de la pantalla de venta</h3>
<div class="muted">Cada botón muestra los productos de las categorías que escribas en "Muestra", separadas por coma, en ese orden.
  La foto se ve en el botón. Sin foto, se ve el emoji con el color.</div>
<form method="post"><input type="hidden" name="action" value="cats">
<table class="t" style="margin:6px 0;">
  <tr><th>Orden</th><th>Foto</th><th>Emoji</th><th>Nombre</th><th>Color</th><th>Muestra</th><th>Activa</th></tr>
  {% for c in cat_rows %}
  <tr><td><input class="n" name="csort_{{ c.id }}" value="{{ c.sort }}" style="max-width:55px;"></td>
    <td style="white-space:nowrap;">{% if c.img %}<img class="th" src="{{ url_for('pos_photo', kind='cat', ref_id=c.id) }}?v={{ c.img }}">{% else %}<span class="th"></span>{% endif %}
      <button type="button" class="pb" data-photo="cat:{{ c.id }}">📷</button>{% if c.img %}<button type="button" class="pb" data-nophoto="cat:{{ c.id }}">✕</button>{% endif %}</td>
    <td><input name="cemoji_{{ c.id }}" value="{{ c.emoji or '' }}" maxlength="8" style="max-width:50px;"></td>
    <td><input name="cname_{{ c.id }}" value="{{ c.name }}" maxlength="40"></td>
    <td><input type="color" name="ccolor_{{ c.id }}" value="{{ c.color }}"></td>
    <td><input name="cmem_{{ c.id }}" value="{{ c.members }}" maxlength="400"></td>
    <td><input type="checkbox" name="cact_{{ c.id }}" {% if c.is_active %}checked{% endif %}></td></tr>
  {% endfor %}
  <tr><td><input class="n" name="csort_new" placeholder="100" style="max-width:55px;"></td><td class="muted">Nueva</td>
    <td><input name="cemoji_new" maxlength="8" style="max-width:50px;"></td><td><input name="cname_new" maxlength="40" placeholder="Nombre"></td>
    <td><input type="color" name="ccolor_new" value="#5a2ca0"></td><td><input name="cmem_new" maxlength="400" placeholder="Igual al nombre si lo dejás vacío"></td><td></td></tr>
</table>
<button class="btn">Guardar categorías</button>
</form>
<h3>Productos</h3>
<form method="post" style="display:inline;"><input type="hidden" name="action" value="seed">
  <button class="btn">{{ 'Cargar lista de productos' if not rows else 'Agregar los que falten de la lista (incluye Navidad)' }}</button></form>
<div class="muted" style="margin:6px 0 10px;">Precio de PedidosYa/Rappi: ya incluye la comisión. Por kilo para el chipá horneado.
  El código corto se tipea en la venta; el código de barras puede ser el de fábrica (escanealo en el campo) o el interno que arma el programa.</div>
<form method="post"><input type="hidden" name="action" value="save">
<table class="t">
  <tr><th>Código</th><th>Foto</th><th>Producto</th><th>Unidad</th><th>Costo</th><th>Local</th><th>PedidosYa / Rappi</th><th>Mayorista</th><th>Código de barras</th><th>⭐ Favorito</th><th>Stock en</th><th>Activo</th></tr>
  {% for r in rows %}
    {% if loop.first or r.category != rows[loop.index0 - 1].category %}<tr class="cat"><td colspan="12">{{ r.category }}</td></tr>{% endif %}
  <tr>
    <td>{{ r.code }}</td>
    <td style="white-space:nowrap;">{% if pimg.get(r.id) %}<img class="th" src="{{ url_for('pos_photo', kind='prod', ref_id=r.id) }}?v={{ pimg[r.id] }}">{% endif %}
      <button type="button" class="pb" data-photo="prod:{{ r.id }}" title="Subir foto">📷</button>{% if pimg.get(r.id) %}<button type="button" class="pb" data-nophoto="prod:{{ r.id }}" title="Quitar foto">✕</button>{% endif %}</td>
    <td><input name="name_{{ r.id }}" value="{{ r.name }}" maxlength="120"></td>
    <td>{{ 'kg' if r.unit == 'KG' else 'unidad' }}</td>
    <td><input class="n" name="cost_{{ r.id }}" value="{{ r.cost if r.cost is not none else '' }}"></td>
    <td><input class="n" name="price_{{ r.id }}" value="{{ r.price }}"></td>
    <td><input class="n" name="apps_{{ r.id }}" value="{{ r.price_apps if r.price_apps is not none else '' }}"></td>
    <td><input class="n" name="whole_{{ r.id }}" value="{{ r.price_wholesale if r.price_wholesale is not none else '' }}"></td>
    <td><input name="bar_{{ r.id }}" value="{{ r.barcode or '' }}" maxlength="20" style="max-width:150px;"></td>
    <td><input type="checkbox" name="quick_{{ r.id }}" {% if r.quick %}checked{% endif %}></td>
    <td style="white-space:nowrap;"><input type="checkbox" name="stk_{{ r.id }}" title="Aparece en la carga de producción" {% if r.in_stock %}checked{% endif %}>
      <select name="su_{{ r.id }}">{% for k, v in stock_units.items() %}<option value="{{ k }}" {% if r.stock_unit == k %}selected{% endif %}>{{ v }}</option>{% endfor %}</select></td>
    <td><input type="checkbox" name="act_{{ r.id }}" {% if r.is_active %}checked{% endif %}></td>
  </tr>
  {% endfor %}
</table>
{% if rows %}<button class="btn" style="margin-top:10px;">Guardar cambios</button>{% endif %}
</form>
<h3>Agregar producto</h3>
<form method="post" style="display:flex;gap:8px;flex-wrap:wrap;align-items:end;"><input type="hidden" name="action" value="add">
  <label>Categoría<br><input name="category" required list="cats"></label>
  <datalist id="cats">{% for c in categories %}<option value="{{ c }}">{% endfor %}</datalist>
  <label>Nombre<br><input name="name" required maxlength="120"></label>
  <label>Unidad<br><select name="unit"><option value="UNIT">Unidad</option><option value="KG">Kilo (balanza)</option></select></label>
  <label>Costo<br><input name="cost" style="width:80px;"></label>
  <label>Local<br><input name="price" required style="width:80px;"></label>
  <label>PedidosYa/Rappi<br><input name="apps" style="width:80px;"></label>
  <label>Mayorista<br><input name="whole" style="width:80px;"></label>
  <button class="btn">Agregar</button>
</form>
<script>
async function sendPhoto(kind, id, data){
  const r=await fetch({{ url_for('pos_api_photo')|tojson }},{method:'POST',headers:{'Content-Type':'application/json'},credentials:'same-origin',
    body:JSON.stringify({kind, id, data})});
  const j=await r.json(); if(!j.ok){ alert(j.error||'No se pudo guardar la foto.'); return; } location.reload();
}
document.addEventListener('click', e=>{
  const n=e.target.closest('[data-nophoto]'); if(n){ const [k,id]=n.dataset.nophoto.split(':'); if(confirm('¿Quitar esta foto?')) sendPhoto(k, +id, ''); return; }
  const b=e.target.closest('[data-photo]'); if(!b) return; const [kind,id]=b.dataset.photo.split(':');
  const inp=document.createElement('input'); inp.type='file'; inp.accept='image/*';
  inp.onchange=()=>{ const f=inp.files[0]; if(!f) return; const img=new Image();
    img.onload=()=>{ const s=Math.min(img.width,img.height), cv=document.createElement('canvas'); cv.width=cv.height=360;
      cv.getContext('2d').drawImage(img,(img.width-s)/2,(img.height-s)/2,s,s,0,0,360,360); sendPhoto(kind, +id, cv.toDataURL('image/jpeg',0.82)); };
    img.onerror=()=>alert('No pude leer esa imagen.'); img.src=URL.createObjectURL(f); };
  inp.click();
});
</script>
</body></html>
"""

STOCK_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><title>Producción - PORA</title>{{ base_css|safe }}
<style>.t{border-collapse:collapse;font-size:14px;} .t td,.t th{padding:5px 10px;border-bottom:1px solid #eee;text-align:left;}</style></head>
<body>
<a href="{{ url_for('pos_index') }}">&larr; Volver a Ventas</a>
<h2>Producción y stock del {{ day_txt }}</h2>
<form method="get" style="margin-bottom:10px;">Día <input type="date" name="d" value="{{ day }}"> <button class="btn">Ver</button></form>
<div class="muted">La cargan los chicos desde el celular, en PORA Mobile &rarr; "Cargar producción".</div>
<h3>Stock del día</h3>
<div class="muted">Queda = producido − vendido − merma − consumo interno. En rojo: se vendió más de lo cargado (falta cargar producción).</div>
<table class="t"><tr><th>Producto</th><th>Producido</th><th>Vendido</th><th>Merma</th><th>Consumo interno</th><th>Queda</th></tr>
{% for r in stock %}{% if loop.first or r.category != stock[loop.index0 - 1].category %}<tr><td colspan="6" style="background:#f6f3ff;"><b>{{ r.category }}</b></td></tr>{% endif %}
<tr><td>{{ r.name }}</td><td>{{ q(r.made, r.base) }}</td><td>{{ q(r.sold, r.base) }}</td><td>{{ q(r.waste, r.base) }}</td>
<td>{{ q(r.internal, r.base) }}</td><td style="{{ 'color:#b42318;' if r.neg else '' }}"><b>{{ q(r.left, r.base) }}</b>{% if r.skipped %} <small class="muted">({{ r.skipped }} carga(s) en otra unidad)</small>{% endif %}</td></tr>{% endfor %}
{% if not stock %}<tr><td colspan="6" class="muted">Sin producción ni ventas de productos propios.</td></tr>{% endif %}</table>
<h3>Detalle</h3>
<table class="t"><tr><th>Hora</th><th>Quién</th><th>Producto</th><th>Cantidad</th><th>Nota</th><th></th></tr>
{% for e in entries %}<tr><td>{{ e.time }}</td><td>{{ e.who }}</td><td>{{ e.what }}</td><td>{{ e.qty }}</td><td>{{ e.note }}</td>
<td><form method="post" style="margin:0;" onsubmit="return confirm('¿Borrar esta carga?');"><input type="hidden" name="action" value="delete">
<input type="hidden" name="id" value="{{ e.id }}"><button>Borrar</button></form></td></tr>{% endfor %}</table>
</body></html>
"""

LABELS_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><title>Etiquetas - PORA</title>{{ base_css|safe }}
<style>.t{border-collapse:collapse;font-size:13px;} .t td{padding:4px 8px;border-bottom:1px solid #eee;} .t input{width:60px;}</style></head>
<body>
<a href="{{ url_for('pos_index') }}">&larr; Volver a Ventas</a>
<h2>Etiquetas con código de barras</h2>
<div class="muted">Elegí cuántas etiquetas de cada producto. Sale una hoja A4 (3 x 8 por hoja) para imprimir en cualquier impresora.
Para lo que se vende suelto, imprimí 1 de cada uno y armá una planilla plastificada junto a la caja.</div>
<form method="post" action="{{ url_for('pos_labels_pdf') }}" target="_blank">
<label style="display:block;margin:8px 0;"><input type="checkbox" name="price" value="1" checked> Mostrar el precio en la etiqueta</label>
<table class="t">
  {% for r in rows %}
    {% if loop.first or r.category != rows[loop.index0 - 1].category %}<tr><td colspan="3"><b>{{ r.category }}</b></td></tr>{% endif %}
    <tr><td>{{ r.code }}</td><td>{{ r.name }}</td><td><input name="n_{{ r.id }}" inputmode="numeric" placeholder="0"></td></tr>
  {% endfor %}
</table>
<button class="btn" style="margin-top:10px;">Generar PDF</button>
</form>
</body></html>
"""


M_STOCK_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Producción</title>
{{ mobile_css|safe }}{{ extra_css|safe }}
<style>
  .acc summary .em{font-size:22px;margin-right:8px;}
  .acc{border-left:5px solid var(--k);}
  .pgrid label:has(input:checked){background:var(--k);border-color:var(--k);}
  .picked.on{background:rgba(217,130,43,.18);}
  .qq{display:flex;flex-wrap:wrap;gap:6px;margin-top:6px;}
  .qq button{flex:1;min-width:58px;padding:10px 6px;border-radius:12px;border:1px solid rgba(255,255,255,.2);background:#181824;color:#fff;font-size:15px;font-weight:700;}
  .qty-big{font-size:22px !important;font-weight:800;text-align:center;}
  .kv{display:flex;justify-content:space-between;gap:10px;padding:8px 0;border-bottom:1px solid rgba(255,255,255,.08);font-size:14px;}
</style></head>
<body><div class="wrap"><div class="card">
  <div style="margin-bottom:12px;"><a class="btn2" href="{{ url_for('m_menu') }}#produccion">&larr; Volver</a></div>
  <div class="title">🥖 Cargar producción</div>
  <div class="sub">Lo que vas haciendo: kilos, unidades o docenas.</div>
  {% if msg %}<div class="ok">{{ msg }}</div>{% endif %}
  {% if err %}<div class="err">{{ err }}</div>{% endif %}
  <form method="post" class="grid" autocomplete="off">
    <label>Producto</label>
    <div class="picked" id="picked">Tocá una categoría y elegí el producto</div>
    {% for g in pgroups %}
      <details class="acc" style="--k:{{ g.color }}" {% if loop.first %}open{% endif %}>
        <summary><span><span class="em">{{ g.emoji }}</span>{{ g.name }}</span><small>{{ g.prods|length }}</small></summary>
        <div class="pgrid">{% for p in g.prods %}<label><input type="radio" name="product_id" value="{{ p.id }}" data-u="{{ p.unit }}" data-n="{{ g.name }} · {{ p.short }}" required><span>{{ p.short }}</span></label>{% endfor %}</div>
      </details>
    {% endfor %}
    {% if not pgroups %}<div class="muted">No hay productos para cargar. El admin los marca en Productos y precios.</div>{% endif %}
    <label>Cantidad</label>
    <input name="qty" id="qty" class="qty-big" inputmode="decimal" required placeholder="0">
    <div class="qq" id="qq"></div>
    <div class="chips">{% for k, v in units.items() %}<label><input type="radio" name="unit" value="{{ k }}" {% if k == 'UNIT' %}checked{% endif %}>{{ v }}</label>{% endfor %}</div>
    <label>Nota (opcional)</label>
    <input name="note" maxlength="150" placeholder="Ej.: tanda de la mañana">
    <button class="btn" type="submit" style="margin-top:12px;">Guardar</button>
  </form>
  {% if stock %}<h3 style="margin-top:22px;">Lo que queda hoy</h3>
  <div class="muted">Producido menos vendido y merma.</div>
  {% for r in stock %}<div class="kv"><span>{{ r.name }}<br><small style="color:rgba(255,255,255,.5);">hecho {{ q(r.made, r.base) }} · vendido {{ q(r.sold + r.internal, r.base) }}{% if r.waste %} · merma {{ q(r.waste, r.base) }}{% endif %}</small></span>
    <b style="{{ 'color:#ff8f8f;' if r.neg else '' }}">{{ q(r.left, r.base) }}</b></div>{% endfor %}{% endif %}
  <h3 style="margin-top:22px;">Cargas de hoy</h3>
  {% for r in today_rows %}<div class="kv"><span>{{ r.time }} · {{ r.who }} · {{ r.what }}</span><b>{{ r.qty }}</b></div>{% endfor %}
  {% if not today_rows %}<div class="muted">Todavía no se cargó nada hoy.</div>{% endif %}
</div></div>
<script>
var Q={KG:['0,5','1','2','5'],UNIT:['1','6','12','24'],DOCENA:['1','2','3','6']};
function quick(){ var u=(document.querySelector('input[name=unit]:checked')||{}).value||'UNIT', b=document.getElementById('qq');
  b.innerHTML=(Q[u]||[]).map(function(v){return '<button type="button" data-v="'+v+'">'+v+'</button>';}).join(''); }
document.getElementById('qq').onclick=function(e){ var v=e.target.dataset&&e.target.dataset.v; if(v) document.getElementById('qty').value=v; };
document.querySelectorAll('input[name=unit]').forEach(function(r){ r.onchange=quick; });
document.querySelectorAll('input[name=product_id]').forEach(function(i){ i.onchange=function(){
  var r=document.querySelector('input[name=unit][value='+i.dataset.u+']'); if(r) r.checked=true; quick();
  var p=document.getElementById('picked'); p.textContent='✔ '+i.dataset.n; p.classList.add('on'); }; });
quick();
</script>
</body></html>
"""


def register_pos_mobile_routes(app, *, mobile_login_required, mobile_current_user, MOBILE_BASE_CSS):
    @app.route("/m/stock", methods=["GET", "POST"], endpoint="m_stock")
    @mobile_login_required
    def m_stock():
        ensure_tables()
        u = mobile_current_user()
        if not can_use_pos(u):
            return redirect(url_for("m_menu"))
        today = local_today()
        msg = err = None
        if request.method == "POST":
            try:
                e = add_stock(u, request.form.get("product_id"), request.form.get("qty"), request.form.get("unit"),
                              request.form.get("note"), today)
                msg = f"Guardado: {e.product_name} {qty_txt(e.qty, e.unit)}."
            except ValueError as ex:
                db.session.rollback()
                err = str(ex)
        from routes.production_routes import M_EXTRA_CSS

        rows = StockEntry.query.filter_by(day=today).order_by(StockEntry.created_at.desc()).limit(30).all()
        return render_template_string(
            M_STOCK_HTML, mobile_css=MOBILE_BASE_CSS, extra_css=M_EXTRA_CSS, pgroups=_production_groups(),
            units=STOCK_UNITS, msg=msg, err=err, stock=day_stock(today), q=qty_base,
            today_rows=[{"time": r.created_at.strftime("%H:%M"), "who": r.employee, "what": r.product_name,
                         "qty": qty_txt(r.qty, r.unit)} for r in rows])


def _production_groups() -> list[dict]:
    """Productos que se producen, agrupados como en la pantalla de Ventas (mismo orden, emoji y color)."""
    ensure_categories()
    products = PosProduct.query.filter_by(is_active=True, in_stock=True).order_by(PosProduct.code.asc()).all()
    by_cat = {}
    for p in products:
        by_cat.setdefault(p.category, []).append(p)
    used, out = set(), []
    prefixes = ("Chipá congelado ", "Chipá ", "Cookie sin TACC ", "Cookie ")
    for c in PosCategory.query.filter_by(is_active=True).order_by(PosCategory.sort.asc(), PosCategory.id.asc()).all():
        items = []
        for m in members_of(c):
            used.add(m)
            items += by_cat.get(m, [])
        if items:
            out.append({"name": c.name, "emoji": c.emoji or "📦", "color": c.color or "#5a2ca0", "prods": [_prod_btn(p, prefixes) for p in items]})
    rest = [p for p in products if p.category not in used]
    if rest:
        out.append({"name": "Otros", "emoji": "📦", "color": "#6b7280", "prods": [_prod_btn(p, prefixes) for p in rest]})
    return out


def _prod_btn(p, prefixes) -> dict:
    short = p.name
    for pre in prefixes:
        if short.lower().startswith(pre.lower()) and len(short) > len(pre):
            short = short[len(pre):]
            break
    short = short.strip().rstrip(".")
    return {"id": p.id, "short": short[:1].upper() + short[1:], "unit": p.stock_unit if p.stock_unit in STOCK_UNITS else "UNIT"}


def _hhmm(dt):
    return (dt - timedelta(hours=3)).strftime("%H:%M") if dt else ""


def _color(v):
    v = (v or "").strip()
    return v if len(v) == 7 and v.startswith("#") and all(ch in "0123456789abcdefABCDEF" for ch in v[1:]) else "#5a2ca0"


def _int_or_none(v):
    v = (v or "").replace(".", "").replace("$", "").strip()
    return int(v) if v.isdigit() else None


def register_pos_routes(app, *, login_required, current_user, BASE_CSS, attendance_service=None):

    def _me():
        return current_user() if current_user else None

    def _allowed():
        return can_use_pos(_me())

    def _reminder_js():
        from routes.orders_routes import reminder_script

        return reminder_script()

    def _orders_pending():
        from models.orders import PosOrder
        from services.orders_service import ensure_tables as ensure_order_tables

        ensure_order_tables()
        return PosOrder.query.filter_by(status="PENDIENTE").count()

    def _sellers(me):
        from models.user import User

        names = [u.username for u in User.query.filter_by(is_active=1).order_by(User.username.asc()).all()
                 if (u.username or "").strip()]
        if me is not None and me.username in names:
            names.remove(me.username)
            names.insert(0, me.username)
        return names

    def _sorted_products(active_only: bool):
        q = PosProduct.query
        if active_only:
            q = q.filter_by(is_active=True)
        return q.order_by(PosProduct.code.asc()).all()

    def _screen_categories(products):
        """Botones de categoría con sus productos, en el orden de la pantalla."""
        cimg = image_versions("cat")
        by_cat = {}
        for p in products:
            by_cat.setdefault(p.category, []).append(p)
        used, out = set(), []
        for c in PosCategory.query.filter_by(is_active=True).order_by(PosCategory.sort.asc(), PosCategory.id.asc()).all():
            groups, kg = [], []
            for m in members_of(c):
                used.add(m)
                items = by_cat.get(m, [])
                kg += [p.id for p in items if p.unit == "KG"]
                ids = [p.id for p in items if p.unit != "KG"]
                if ids:
                    rest = m[len(c.name):].strip() if m.lower().startswith(c.name.lower()) else m
                    groups.append({"name": (rest[:1].upper() + rest[1:]) if rest else m, "ids": ids})
            out.append({"id": c.id, "name": c.name, "emoji": c.emoji or "", "color": c.color or "#5a2ca0",
                        "img": cimg.get(c.id), "members": members_of(c), "groups": groups, "kg": kg})
        rest = [p for p in products if p.category not in used]
        if rest:
            out.append({"id": -1, "name": "Otros", "emoji": "📦", "color": "#6b7280", "img": None, "members": [],
                        "groups": [{"name": "Otros", "ids": [p.id for p in rest if p.unit != "KG"]}],
                        "kg": [p.id for p in rest if p.unit == "KG"]})
        return out

    @app.route("/ventas", endpoint="pos_index")
    @login_required
    def pos_index():
        ensure_tables()
        me = _me()
        if not _allowed():
            return redirect(url_for("home"))
        today = local_today()
        ensure_categories()
        products = _sorted_products(True)
        pimg = image_versions("prod")
        data = [{"id": p.id, "code": p.code, "name": p.name, "unit": p.unit, "price": p.price,
                 "price_apps": p.price_apps, "price_wholesale": p.price_wholesale, "barcode": p.barcode or "",
                 "img": pimg.get(p.id), "fav": bool(p.quick), "cost": p.cost, "cat": p.category}
                for p in products]
        cats = _screen_categories(products)
        last = (PosSale.query.filter_by(day=today).order_by(PosSale.id.desc()).limit(15).all())
        last_rows = [{"id": s.id, "time": _hhmm(s.created_at),
                      "seller": s.seller or "", "channel": CHANNELS.get(s.channel, s.channel),
                      "payment": PAYMENTS.get(s.payment, s.payment),
                      "total": "$ " + f"{s.total:,}".replace(",", "."), "status": s.status} for s in last]
        return render_template_string(
            POS_HTML, base_css=BASE_CSS, today_txt=today.strftime("%d/%m/%Y"), manager=can_manage_attendance(me),
            products=products, kg_products=[p for p in products if p.unit == "KG"],
            quick_products=[p for p in products if p.quick and p.unit != "KG"],
            channels=CHANNELS, products_json=json.dumps(data, ensure_ascii=False),
            payments_json=json.dumps(PAYMENTS, ensure_ascii=False),
            ch_pay_json=json.dumps({k: list(v) for k, v in CHANNEL_PAYMENTS.items()}), last_sales=last_rows,
            sellers=_sellers(me), me_json=json.dumps(me.username if me else "", ensure_ascii=False),
            cats_json=json.dumps(cats, ensure_ascii=False),
            photo_url_json=json.dumps(url_for("pos_index") + "/foto"),
            photo_api_json=json.dumps(url_for("pos_api_photo")),
            fav_api_json=json.dumps(url_for("pos_api_fav")), price_api_json=json.dumps(url_for("pos_api_price")),
            margin_g=get_margin_g(), cash_disc=f"{get_rates()['cash_disc']:g}",
            reminder_js=_reminder_js(), orders_pending=_orders_pending(),
        )

    @app.route("/ventas/foto/<kind>/<int:ref_id>", endpoint="pos_photo")
    @login_required
    def pos_photo(kind, ref_id):
        if not _allowed():
            return Response(status=403)
        raw = image_bytes(kind, ref_id) if kind in ("cat", "prod") else None
        if raw is None:
            return Response(status=404)
        return Response(raw, mimetype="image/jpeg", headers={"Cache-Control": "private, max-age=31536000"})

    @app.route("/ventas/api/foto", methods=["POST"], endpoint="pos_api_photo")
    @login_required
    def pos_api_photo():
        if not (_allowed() and can_manage_attendance(_me())):
            return jsonify({"ok": False, "error": "Solo admin o supervisor."}), 403
        payload = request.get_json(silent=True) or {}
        try:
            save_image(payload.get("kind") or "", int(payload.get("id") or 0), payload.get("data") or "")
        except (ValueError, TypeError) as ex:
            db.session.rollback()
            return jsonify({"ok": False, "error": str(ex)}), 400
        v = image_versions(payload.get("kind")).get(int(payload.get("id") or 0))
        return jsonify({"ok": True, "v": v})

    @app.route("/ventas/api/venta", methods=["POST"], endpoint="pos_api_sale")
    @login_required
    def pos_api_sale():
        me = _me()
        if not _allowed():
            return jsonify({"ok": False, "error": "Sin permiso."}), 403
        payload = request.get_json(silent=True) or {}
        seller = (payload.get("seller") or "").strip()
        if seller not in _sellers(me):
            seller = me.username if me else ""
        consumer = (payload.get("consumer") or "").strip()
        if consumer and consumer not in _sellers(me):
            return jsonify({"ok": False, "error": "Esa persona no existe."}), 400
        group_fn = getattr(attendance_service, "group_for_employee_on_day", None)
        try:
            sale = create_sale(payload, seller, local_today(), group_fn=group_fn)
            return jsonify({"ok": True, "id": sale.id, "total": sale.total})
        except ValueError as ex:
            db.session.rollback()
            return jsonify({"ok": False, "error": str(ex)}), 400

    @app.route("/ventas/api/resumen", endpoint="pos_api_summary")
    @login_required
    def pos_api_summary():
        if not _allowed():
            return jsonify({"ok": False}), 403
        return jsonify(day_summary(local_today()))

    @app.route("/ventas/api/favorito", methods=["POST"], endpoint="pos_api_fav")
    @login_required
    def pos_api_fav():
        if not (_allowed() and can_manage_attendance(_me())):
            return jsonify({"ok": False, "error": "Solo admin o supervisor."}), 403
        try:
            on = toggle_favorite(int((request.get_json(silent=True) or {}).get("id") or 0))
        except (ValueError, TypeError) as ex:
            db.session.rollback()
            return jsonify({"ok": False, "error": str(ex)}), 400
        return jsonify({"ok": True, "on": on})

    @app.route("/ventas/api/precio", methods=["POST"], endpoint="pos_api_price")
    @login_required
    def pos_api_price():
        if not (_allowed() and can_manage_attendance(_me())):
            return jsonify({"ok": False, "error": "Solo admin o supervisor."}), 403
        j = request.get_json(silent=True) or {}
        try:
            p = set_prices(int(j.get("id") or 0), j.get("price"), j.get("price_apps"))
        except (ValueError, TypeError) as ex:
            db.session.rollback()
            return jsonify({"ok": False, "error": str(ex)}), 400
        return jsonify({"ok": True, "price": p.price, "price_apps": p.price_apps})

    @app.route("/ventas/resumen", endpoint="pos_report")
    @login_required
    def pos_report():
        if not _allowed():
            return redirect(url_for("home"))
        try:
            day = date.fromisoformat((request.args.get("d") or "")[:10])
        except ValueError:
            day = local_today()
        r = sales_report(day)
        return render_template_string(REPORT_HTML, base_css=BASE_CSS, r=r, day=day.isoformat(),
                                      day_txt=day.strftime("%d/%m/%Y"), payments=PAYMENTS, channels=CHANNELS,
                                      money=lambda v: "$ " + f"{int(round(v or 0)):,}".replace(",", "."),
                                      manager=can_manage_attendance(_me()), hhmm=_hhmm)

    @app.route("/ventas/api/buscar", endpoint="pos_api_find")
    @login_required
    def pos_api_find():
        ensure_tables()
        if not _allowed():
            return jsonify({"ok": False}), 403
        p = find_by_scan(request.args.get("q") or "")
        if p is None:
            return jsonify({"ok": False}), 404
        return jsonify({"ok": True, "id": p.id, "name": p.name, "price": price_for(p, "LOCAL")})

    @app.route("/ventas/anular", methods=["POST"], endpoint="pos_void")
    @login_required
    def pos_void():
        me = _me()
        if not (_allowed() and can_manage_attendance(me)):
            return Response("Solo admin o supervisor.", status=403)
        sale = db.session.get(PosSale, int(request.form.get("id") or 0))
        if sale is not None:
            try:
                void_sale(sale, me.username, request.form.get("reason") or "")
            except ValueError:
                db.session.rollback()
        back = (request.form.get("back") or "")[:10]
        if back:
            return redirect(url_for("pos_report", d=back))
        return redirect(url_for("pos_index"))

    @app.route("/ventas/productos", methods=["GET", "POST"], endpoint="pos_products")
    @login_required
    def pos_products():
        ensure_categories()
        me = _me()
        if not (_allowed() and can_manage_attendance(me)):
            return redirect(url_for("pos_index"))
        msg = err = None
        if request.method == "POST":
            action = request.form.get("action") or ""
            try:
                if action == "rates":
                    set_rates(request.form)
                    msg = "Descuentos guardados."
                elif action == "margin":
                    msg = f"Margen guardado: {set_margin_g(request.form.get('margin'))} g."
                elif action == "public":
                    if me.role != "admin":
                        raise ValueError("Solo el admin cambia esto.")
                    set_public(bool(request.form.get("on")))
                    msg = "Ventas y Stock ahora " + ("los ven todos." if is_public() else "los ves solo vos.")
                elif action == "cats":
                    for c in PosCategory.query.all():
                        if f"cname_{c.id}" not in request.form:
                            continue
                        name = (request.form.get(f"cname_{c.id}") or "").strip()[:40]
                        if not name:
                            raise ValueError("Una categoría quedó sin nombre.")
                        c.name = name
                        c.sort = _int_or_none(request.form.get(f"csort_{c.id}")) or 0
                        c.emoji = (request.form.get(f"cemoji_{c.id}") or "").strip()[:8] or None
                        c.color = _color(request.form.get(f"ccolor_{c.id}"))
                        c.members = ",".join(m.strip() for m in (request.form.get(f"cmem_{c.id}") or "").split(",") if m.strip())[:400]
                        c.is_active = bool(request.form.get(f"cact_{c.id}"))
                    name = (request.form.get("cname_new") or "").strip()[:40]
                    if name:
                        if PosCategory.query.filter_by(name=name).first():
                            raise ValueError(f"Ya existe la categoría {name}.")
                        mem = ",".join(m.strip() for m in (request.form.get("cmem_new") or name).split(",") if m.strip())
                        db.session.add(PosCategory(name=name, sort=_int_or_none(request.form.get("csort_new")) or 999,
                                                   emoji=(request.form.get("cemoji_new") or "").strip()[:8] or None,
                                                   color=_color(request.form.get("ccolor_new")), members=mem[:400]))
                    db.session.commit()
                    msg = "Categorías guardadas."
                elif action == "seed":
                    new, upd = load_seed()
                    msg = f"Listo: {new} producto(s) agregados."
                    if upd:
                        msg += f" {upd} nombre(s) corregidos."
                elif action == "save":
                    for p in PosProduct.query.all():
                        if f"price_{p.id}" not in request.form:
                            continue
                        price = _int_or_none(request.form.get(f"price_{p.id}"))
                        if price is None:
                            raise ValueError(f"{p.name}: falta el precio local.")
                        p.name = (request.form.get(f"name_{p.id}") or p.name).strip()[:120]
                        p.cost = _int_or_none(request.form.get(f"cost_{p.id}"))
                        p.price = price
                        p.price_apps = _int_or_none(request.form.get(f"apps_{p.id}"))
                        p.price_wholesale = _int_or_none(request.form.get(f"whole_{p.id}"))
                        bar = (request.form.get(f"bar_{p.id}") or "").strip()
                        if bar and not bar.isdigit():
                            raise ValueError(f"{p.name}: el código de barras tiene que ser solo números.")
                        if bar and PosProduct.query.filter(PosProduct.barcode == bar, PosProduct.id != p.id).first():
                            raise ValueError(f"{p.name}: el código {bar} ya lo usa otro producto.")
                        p.barcode = bar or None
                        p.quick = bool(request.form.get(f"quick_{p.id}"))
                        p.in_stock = bool(request.form.get(f"stk_{p.id}"))
                        su = request.form.get(f"su_{p.id}") or p.stock_unit
                        p.stock_unit = su if su in STOCK_UNITS else "UNIT"
                        p.is_active = bool(request.form.get(f"act_{p.id}"))
                    db.session.commit()
                    msg = "Cambios guardados."
                elif action == "add":
                    cat = (request.form.get("category") or "Otros").strip()[:60]
                    same = PosProduct.query.filter_by(category=cat).order_by(PosProduct.code.desc()).first()
                    code = (same.code + 1) if same else (max([p.code for p in PosProduct.query.all()] or [0]) // 100 + 1) * 100 + 1
                    while PosProduct.query.filter_by(code=code).first():
                        code += 1
                    price = _int_or_none(request.form.get("price"))
                    if price is None:
                        raise ValueError("Falta el precio local.")
                    unit = "KG" if request.form.get("unit") == "KG" else "UNIT"
                    db.session.add(PosProduct(code=code, name=(request.form.get("name") or "").strip()[:120], category=cat,
                                              unit=unit, cost=_int_or_none(request.form.get("cost")), price=price,
                                              price_apps=_int_or_none(request.form.get("apps")),
                                              price_wholesale=_int_or_none(request.form.get("whole")),
                                              barcode=None if unit == "KG" else internal_barcode(code)))
                    db.session.commit()
                    msg = f"Producto agregado con el código {code}."
            except Exception as ex:  # noqa: BLE001
                db.session.rollback()
                err = str(ex)
        rows = sorted(_sorted_products(False), key=lambda p: (p.code // 100, p.code))
        cat_objs = PosCategory.query.order_by(PosCategory.sort.asc(), PosCategory.id.asc()).all()
        cimg = image_versions("cat")
        cat_rows = [{"id": c.id, "sort": c.sort, "emoji": c.emoji, "name": c.name, "color": c.color, "members": c.members,
                     "is_active": c.is_active, "img": cimg.get(c.id)} for c in cat_objs]
        cats = sorted({p.category for p in rows} | {m for c in cat_objs for m in members_of(c)})
        return render_template_string(PRODUCTS_HTML, base_css=BASE_CSS, rows=rows, categories=cats, msg=msg, err=err,
                                      public=is_public(), is_admin=(me.role == "admin"), stock_units=STOCK_UNITS, margin_g=get_margin_g(), rates=get_rates(), rate_labels=RATE_LABELS,
                                      cat_rows=cat_rows, pimg=image_versions("prod"))

    @app.route("/ventas/stock", methods=["GET", "POST"], endpoint="pos_stock")
    @login_required
    def pos_stock():
        ensure_tables()
        me = _me()
        if not (_allowed() and can_manage_attendance(me)):
            return redirect(url_for("pos_index"))
        if request.method == "POST" and request.form.get("action") == "delete":
            e = db.session.get(StockEntry, int(request.form.get("id") or 0))
            if e is not None:
                db.session.delete(e)
                db.session.commit()
        try:
            day = date.fromisoformat((request.args.get("d") or "")[:10])
        except ValueError:
            day = local_today()
        entries = StockEntry.query.filter_by(day=day).order_by(StockEntry.created_at.asc()).all()
        totals = {}
        for e in entries:
            k = (e.product_name, e.unit)
            totals[k] = totals.get(k, 0) + e.qty
        return render_template_string(STOCK_HTML, base_css=BASE_CSS, day=day.isoformat(), day_txt=day.strftime("%d/%m/%Y"),
                                      entries=[{"id": e.id, "time": e.created_at.strftime("%H:%M"), "who": e.employee,
                                                "what": e.product_name, "qty": qty_txt(e.qty, e.unit), "note": e.note or ""}
                                               for e in entries],
                                      totals=[{"what": k[0], "qty": qty_txt(v, k[1])} for k, v in sorted(totals.items())],
                                      stock=day_stock(day), q=qty_base)

    @app.route("/ventas/etiquetas", endpoint="pos_labels")
    @login_required
    def pos_labels():
        ensure_tables()
        if not (_allowed() and can_manage_attendance(_me())):
            return redirect(url_for("pos_index"))
        rows = [p for p in _sorted_products(True) if p.unit != "KG"]
        return render_template_string(LABELS_HTML, base_css=BASE_CSS, rows=rows)

    @app.route("/ventas/etiquetas.pdf", methods=["POST"], endpoint="pos_labels_pdf")
    @login_required
    def pos_labels_pdf():
        from reportlab.graphics import renderPDF
        from reportlab.graphics.barcode import createBarcodeDrawing
        from reportlab.lib.pagesizes import A4
        from reportlab.lib.units import mm
        from reportlab.pdfgen import canvas

        ensure_tables()
        if not (_allowed() and can_manage_attendance(_me())):
            return Response("Sin permiso.", status=403)
        show_price = bool(request.form.get("price"))
        items = []
        for p in _sorted_products(True):
            n = _int_or_none(request.form.get(f"n_{p.id}")) or 0
            if p.unit != "KG" and n > 0:
                if not p.barcode:
                    p.barcode = internal_barcode(p.code)
                items += [p] * min(n, 200)
        db.session.commit()
        buf = io.BytesIO()
        c = canvas.Canvas(buf, pagesize=A4)
        w, h = A4
        cols, rows_ = 3, 8
        lw, lh = (w - 14 * mm) / cols, (h - 20 * mm) / rows_
        for i, p in enumerate(items):
            k = i % (cols * rows_)
            if i and k == 0:
                c.showPage()
            x = 7 * mm + (k % cols) * lw
            y = h - 10 * mm - (k // cols + 1) * lh
            c.setStrokeColorRGB(0.8, 0.8, 0.8)
            c.rect(x + 1 * mm, y + 1 * mm, lw - 2 * mm, lh - 2 * mm)
            c.setFont("Helvetica-Bold", 8.5)
            c.drawString(x + 4 * mm, y + lh - 7 * mm, p.name[:38])
            if show_price:
                c.setFont("Helvetica-Bold", 11)
                c.drawRightString(x + lw - 4 * mm, y + lh - 13 * mm, "$ " + f"{p.price:,}".replace(",", "."))
            code = p.barcode or internal_barcode(p.code)
            kind = "EAN13" if len(code) == 13 else ("EAN8" if len(code) == 8 else "Code128")
            value = code[:12] if kind == "EAN13" else (code[:7] if kind == "EAN8" else code)
            d = createBarcodeDrawing(kind, value=value, barHeight=12 * mm, humanReadable=True, fontSize=8)
            scale = min(1.0, (lw - 10 * mm) / d.width)
            d.scale(scale, scale)
            renderPDF.draw(d, c, x + (lw - d.width * scale) / 2, y + 3 * mm)
            c.setFont("Helvetica", 7)
            c.drawString(x + 4 * mm, y + lh - 11 * mm, f"Cód. {p.code}")
        if not items:
            c.setFont("Helvetica", 12)
            c.drawString(20 * mm, h - 30 * mm, "No elegiste etiquetas.")
        c.save()
        return Response(buf.getvalue(), mimetype="application/pdf",
                        headers={"Content-Disposition": 'inline; filename="etiquetas.pdf"'})
