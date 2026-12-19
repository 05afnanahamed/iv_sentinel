import csv
import json
import os
import threading
import time
from datetime import datetime

from flask import Flask, jsonify, request, send_file
import paho.mqtt.client as mqtt

from db import DB
from alerts import Alerter

BROKER = "127.0.0.1"
PORT = 1883
STATUS_TOPIC = "ivsentinel/node01/status"
CURVE_TOPIC = "ivsentinel/node01/curve"
CMD_TOPIC = "ivsentinel/node01/cmd"
TELEMETRY_CSV = "telemetry_log.csv"
AUDIT_CSV = "audit_log.csv"
CURVES_JSONL = "curves_log.jsonl"
NAIVE_LOSS_THRESHOLD_PCT = 20.0
SOIL_DEBOUNCE_COUNT = int(os.getenv("SOIL_DEBOUNCE", "1"))
ALERT_COOLDOWN = int(os.getenv("ALERT_COOLDOWN", "0"))

PANEL_DROP_V = 0.50
LDR_SHADE_V = 0.60
LDR_BLACKOUT_V = 0.35
HIGH_TEMP_C = 32.5

TEL_HDR = [
    "ts", "seq", "st", "gate", "conf", "p_mw", "loss_pct", "ref_r", "ldr_r",
    "tp_c", "ta_c", "rh", "dm_c", "mis_pct", "ver", "source",
]
AUD_HDR = [
    "ts", "ticket_id", "event", "pb_mw", "pa_mw", "recovery_pct", "result", "note", "source",
]

ALERT_TEXT = {
    "HEALTHY": ("info", "Panel healthy. No maintenance required."),
    "SOILING_SUSPECTED": ("warning", "Dust suspected on the panel. A dry wipe is allowed."),
    "DEW_RISK_HOLD": ("warning", "Condensation risk. Wait until the panel dries before wiping."),
    "SHADE_DETECTED": ("critical", "Shadow over the panel. Do NOT clean; remove the obstruction."),
    "PROLONGED_SHADE": ("critical", "Prolonged shade/blackout detected. Check obstruction and irradiance."),
    "SERIES_RESISTANCE": ("critical", "Electrical contact fault suspected. Do NOT clean; inspect connectors and wiring."),
    "WIRING_OR_LOAD_FAULT": ("critical", "Wiring or load fault suspected. Do NOT clean; inspect wiring and load."),
    "UNCERTAIN": ("critical", "Measurement unstable. Re-scan before taking any action."),
}

REPLAY_ADV = {
    "HEALTHY": "Output normal. No maintenance required.",
    "SOILING_SUSPECTED": "Dust layer suspected. Dry wipe allowed.",
    "DEW_RISK_HOLD": "Condensation risk. Pause dry wipe until panel dries.",
    "SHADE_DETECTED": "Shadow/low light detected. Do NOT clean.",
    "PROLONGED_SHADE": "Prolonged shade/blackout detected. Inspect panel illumination.",
    "SERIES_RESISTANCE": "Electrical contact fault suspected. Inspect wiring.",
    "WIRING_OR_LOAD_FAULT": "Wiring or load fault. Inspect before cleaning.",
    "UNCERTAIN": "Unstable sweep. Re-scan before taking action.",
}

app = Flask(__name__)
lock = threading.Lock()
mqtt_client = None
replay_stop = threading.Event()

db = DB("ivsentinel.db")
alerter = Alerter(db, "alerts_config.json", cooldown_s=ALERT_COOLDOWN)

state = {
    "status": None,
    "curves": {"base": None, "before": None, "after": None, "cur": None},
    "active_ticket": None,
    "history": [],
    "automation": {
        "auto_mode": False,
        "soil_streak": 0,
        "naive_dispatches": 0,
        "smart_dispatches": 0,
        "avoided_dispatches": 0,
        "msgs_saved": 0,
        "last_event": "Waiting for telemetry...",
        "last_alert_id": 0,
        "mqtt_connected": False,
        "replaying": False,
    },
}


def _ensure_csv(path, hdr, legacy="mock"):
    rows = []
    if os.path.exists(path):
        with open(path, newline="") as f:
            rows = list(csv.reader(f))
    if not rows:
        rows = [hdr]
    elif rows[0][-1] != "source":
        n = len(hdr) - 1
        rows = [hdr] + [(r + [""] * n)[:n] + [legacy] for r in rows[1:]]
    else:
        return
    with open(path, "w", newline="") as f:
        csv.writer(f).writerows(rows)


def init_csvs():
    _ensure_csv(TELEMETRY_CSV, TEL_HDR)
    _ensure_csv(AUDIT_CSV, AUD_HDR)


def log_curve(c):
    with open(CURVES_JSONL, "a") as f:
        f.write(
            json.dumps(
                {**c, "ts": datetime.now().strftime("%Y-%m-%d %H:%M:%S")},
                separators=(",", ":"),
            )
            + "\n"
        )


def log_audit(ticket_id, event, pb=0, pa=0, rec=0.0, result="", note="", source="real"):
    ts = datetime.now().strftime("%H:%M:%S")
    row = {
        "ts": ts,
        "ticket_id": ticket_id,
        "event": event,
        "pb_mw": pb,
        "pa_mw": pa,
        "recovery_pct": rec,
        "result": result,
        "note": note,
        "source": source,
    }
    state["history"].insert(0, row)
    state["history"] = state["history"][:30]
    if source != "replay":
        with open(AUDIT_CSV, "a", newline="") as f:
            csv.writer(f).writerow([ts, ticket_id, event, pb, pa, rec, result, note, source])


def raise_alert(st, gate, source):
    if source == "replay":
        return
    level, msg = ALERT_TEXT.get(st, ("warning", "State changed."))
    text = "%s%s [%s]: %s" % ("[MOCK] " if source == "mock" else "", st, gate, msg)
    threading.Thread(
        target=alerter.send,
        args=(level, text),
        kwargs={"key": st},
        daemon=True,
    ).start()


def build_active_alerts(data: dict) -> list:
    if not isinstance(data, dict):
        return []
    alerts = dict(data.get("alerts") or {})
    panel_v = data.get("panel_voltage_V", data.get("panel_v"))
    ldr_v = data.get("ldr_voltage_V", data.get("ldr_v"))
    temp_c = data.get("tp_c", data.get("panel_temperature_C"))
    st = data.get("st", "")

    panel_drop = bool(alerts.get("panel_drop_detected")) or (
        isinstance(panel_v, (int, float)) and panel_v < PANEL_DROP_V
    )
    blackout = bool(alerts.get("blackout_detected")) or (
        isinstance(ldr_v, (int, float)) and ldr_v <= LDR_BLACKOUT_V
    )
    ldr_shade = (
        bool(alerts.get("ldr_shade_detected"))
        or blackout
        or (isinstance(ldr_v, (int, float)) and ldr_v < LDR_SHADE_V)
        or st in ("SHADE_DETECTED", "PROLONGED_SHADE")
    )
    high_temp = bool(alerts.get("high_temp_detected")) or (
        isinstance(temp_c, (int, float)) and temp_c > HIGH_TEMP_C
    )

    out = []
    if panel_drop:
        out.append({"code": "PANEL_DROP", "label": "PANEL DROP DETECTED (3s BEEP)", "tone": "crit"})
    if blackout:
        out.append({"code": "BLACKOUT", "label": "BLACKOUT DETECTED (LDR)", "tone": "crit"})
    elif ldr_shade:
        out.append({"code": "LDR_SHADE", "label": "LDR SHADE DETECTED", "tone": "warn"})
    if high_temp:
        out.append({"code": "HIGH_TEMP", "label": "HIGH TEMP DETECTED (>32.5C)", "tone": "warn"})
    return out


def handle_status(data, source=None):
    source = source or data.get("source", "real")
    if source not in ("real", "mock", "replay"):
        source = "real"
    data["source"] = source
    auto = state["automation"]
    prev_st = state["status"]["st"] if state["status"] else None
    data["active_alerts"] = build_active_alerts(data)
    state["status"] = data
    st = data.get("st", "UNCERTAIN")
    gate = data.get("gate", "REFUSE")
    loss = float(data.get("loss_pct") or 0.0)

    if source != "replay":
        with open(TELEMETRY_CSV, "a", newline="") as f:
            csv.writer(f).writerow([
                datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                data.get("seq"),
                st,
                gate,
                data.get("conf"),
                data.get("p_mw"),
                loss,
                data.get("ref_r"),
                data.get("ldr_r"),
                data.get("tp_c"),
                data.get("ta_c"),
                data.get("rh"),
                data.get("dm_c"),
                data.get("mis_pct"),
                data.get("ver"),
                source,
            ])

    expected_30s = int(data.get("up_s") or 0) // 30 + 1
    auto["msgs_saved"] = max(0, expected_30s - int(data.get("msg_n") or 0))

    if st != prev_st and st != "HEALTHY":
        auto["last_alert_id"] += 1
        auto["last_event"] = "ALERT: %s (%s)" % (st, gate)
        raise_alert(st, gate, source)
    elif st == "HEALTHY" and prev_st not in (None, "HEALTHY"):
        raise_alert(st, gate, source)

    if st != prev_st and loss >= NAIVE_LOSS_THRESHOLD_PCT and gate != "ALLOW":
        auto["naive_dispatches"] += 1
        auto["avoided_dispatches"] += 1

    if st == "SOILING_SUSPECTED" and gate == "ALLOW":
        auto["soil_streak"] += 1
        if auto["soil_streak"] >= SOIL_DEBOUNCE_COUNT and state["active_ticket"] is None:
            tid = "T-%04d" % (int(time.time()) % 10000)
            pb = int(data.get("pb_mw") or data.get("p_mw") or 0)
            state["active_ticket"] = {
                "id": tid,
                "pb_mw": pb,
                "ref_before": data.get("ref_r", 1.0),
                "opened_at": datetime.now().strftime("%H:%M:%S"),
            }
            if state["curves"]["cur"]:
                state["curves"]["before"] = state["curves"]["cur"]
            state["curves"]["after"] = None
            auto["smart_dispatches"] += 1
            auto["naive_dispatches"] += 1
            auto["last_event"] = "Ticket %s auto-opened (%d mW)" % (tid, pb)
            log_audit(tid, "AUTO_OPEN", pb=pb, note="Confirmed dry soiling", source=source)
            if auto["auto_mode"] and mqtt_client and source != "replay":
                mqtt_client.publish(CMD_TOPIC, json.dumps({"cmd": "AUTO_CLEAN_DRY_RUN"}))
                log_audit(tid, "AUTO_HOOK", pb=pb, note="Would trigger Phase 2 wiper relay", source=source)
    else:
        auto["soil_streak"] = 0

    if data.get("ver") is not None and state["active_ticket"] is not None:
        t = state["active_ticket"]
        pb = int(data.get("pb_mw") or t["pb_mw"] or 1)
        pa = int(data.get("pa_mw") or data.get("p_mw") or 0)
        rec = round((pa - pb) * 100.0 / max(pb, 1), 1)
        res = "MAINTENANCE_VERIFIED" if data["ver"] else "NO_VERIFIED_IMPROVEMENT"
        if state["curves"]["after"] is None and state["curves"]["cur"]:
            state["curves"]["after"] = state["curves"]["cur"]
        log_audit(
            t["id"],
            "AUTO_CLOSE",
            pb=pb,
            pa=pa,
            rec=rec,
            result=res,
            note=data.get("adv", ""),
            source=source,
        )
        auto["last_event"] = "%s: %s (%+.1f%%)" % (t["id"], res, rec)
        state["active_ticket"] = None


def _num(v, d=0.0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return d


def load_replay_events():
    ev = []
    if os.path.exists(CURVES_JSONL):
        with open(CURVES_JSONL) as f:
            for line in f:
                try:
                    c = json.loads(line)
                except ValueError:
                    continue
                if c.get("source") != "replay":
                    ev.append((c.get("ts", ""), 0, c))
    if os.path.exists(TELEMETRY_CSV):
        with open(TELEMETRY_CSV, newline="") as f:
            for r in csv.DictReader(f):
                if r.get("source") != "replay":
                    ev.append((r.get("ts", ""), 1, r))
    ev.sort(key=lambda e: (e[0], e[1]))
    return ev


def replay_worker():
    events = load_replay_events()
    with lock:
        a = state["automation"]
        state["status"] = None
        state["active_ticket"] = None
        state["history"] = []
        state["curves"] = {k: None for k in state["curves"]}
        for k in ("soil_streak", "naive_dispatches", "smart_dispatches", "avoided_dispatches", "msgs_saved"):
            a[k] = 0
        a["last_event"] = "REPLAY started" if events else "REPLAY: no logged rows found"
    n, t0, end = 0, None, "finished"
    try:
        for ts, kind, row in events:
            if replay_stop.is_set():
                end = "stopped"
                break
            if kind == 0:
                with lock:
                    tag = row.get("tag", "cur")
                    if tag in state["curves"]:
                        state["curves"][tag] = row
                continue
            n += 1
            try:
                dt = datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                dt = t0 or datetime.now()
            t0 = t0 or dt
            v = row.get("ver")
            d = {
                "id": "IV01",
                "seq": int(_num(row.get("seq"))),
                "up_s": int((dt - t0).total_seconds()),
                "st": row.get("st", "UNCERTAIN"),
                "gate": row.get("gate", "REFUSE"),
                "conf": _num(row.get("conf")),
                "p_mw": _num(row.get("p_mw")),
                "loss_pct": _num(row.get("loss_pct")),
                "ref_r": _num(row.get("ref_r")),
                "ldr_r": _num(row.get("ldr_r")),
                "tp_c": _num(row.get("tp_c")),
                "ta_c": _num(row.get("ta_c")),
                "rh": _num(row.get("rh")),
                "dm_c": _num(row.get("dm_c")),
                "mis_pct": _num(row.get("mis_pct")),
                "pb_mw": 0,
                "pa_mw": 0,
                "ver": None if v in (None, "", "None") else v == "True",
                "msg_n": n,
                "adv": REPLAY_ADV.get(row.get("st"), ""),
            }
            with lock:
                handle_status(d, "replay")
            if replay_stop.wait(2):
                end = "stopped"
                break
    finally:
        with lock:
            state["automation"]["replaying"] = False
            state["automation"]["last_event"] = "REPLAY %s (%d rows)" % (end, n)


def on_connect(client, userdata, flags, reason_code, properties):
    with lock:
        state["automation"]["mqtt_connected"] = not reason_code.is_failure
    if not reason_code.is_failure:
        client.subscribe([(STATUS_TOPIC, 0), (CURVE_TOPIC, 0)])


def on_disconnect(client, userdata, flags, reason_code, properties):
    with lock:
        state["automation"]["mqtt_connected"] = False


def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
    except Exception:
        return
    with lock:
        if state["automation"]["replaying"]:
            return
        payload.setdefault("source", "real")
        if msg.topic == STATUS_TOPIC:
            handle_status(payload)
        elif msg.topic == CURVE_TOPIC:
            tag = payload.get("tag", "cur")
            if tag in state["curves"]:
                state["curves"][tag] = payload
                log_curve(payload)


@app.route("/api/state")
def api_state():
    with lock:
        out = {
            "status": state["status"],
            "curves": state["curves"],
            "active_ticket": state["active_ticket"],
            "history": state["history"],
            "automation": dict(state["automation"]),
        }
    out["alerts"] = db.alerts(5)
    out["active_alerts"] = build_active_alerts(out["status"] or {})
    return jsonify(out)


@app.route("/api/cmd", methods=["POST"])
def api_cmd():
    body = request.get_json(silent=True) or {}
    cmd = str(body.get("cmd", "")).upper()
    with lock:
        if cmd == "TOGGLE_AUTO":
            state["automation"]["auto_mode"] = not state["automation"]["auto_mode"]
            mode = "ON (dry-run hook)" if state["automation"]["auto_mode"] else "OFF (manual verify)"
            state["automation"]["last_event"] = "Auto-mode: " + mode
            return jsonify({"ok": True, "auto_mode": state["automation"]["auto_mode"]})
        if cmd == "REPLAY":
            if state["automation"]["replaying"]:
                replay_stop.set()
                return jsonify({"ok": True, "replay": "stopping"})
            state["automation"]["replaying"] = True
            replay_stop.clear()
            threading.Thread(target=replay_worker, daemon=True).start()
            return jsonify({"ok": True, "replay": "started"})
        if cmd in ("VERIFY", "COMMISSION", "RESCAN"):
            if mqtt_client and not state["automation"]["replaying"]:
                mqtt_client.publish(CMD_TOPIC, json.dumps({"cmd": cmd}))
            state["automation"]["last_event"] = "Sent command: " + cmd
            return jsonify({"ok": True, "sent": cmd})
    return jsonify({"ok": False, "error": "Unknown command"}), 400


@app.route("/api/export/<which>")
def api_export(which):
    path = {"audit": AUDIT_CSV, "telemetry": TELEMETRY_CSV}.get(which)
    if not path or not os.path.exists(path):
        return jsonify({"ok": False, "error": "file not found"}), 404
    return send_file(path, as_attachment=True)


INDEX_HTML = r"""<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>IV-Sentinel</title><style>
:root{--bg:#060913;--panel:#0e1525;--panel2:#131d33;--line:#1e293b;--txt:#f8fafc;--mut:#94a3b8;--acc:#38bdf8;--ok:#16a34a;--warn:#d97706;--crit:#dc2626}
*{box-sizing:border-box}
body{font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:radial-gradient(circle at 50% -10%,#172a4d 0%,var(--bg) 58%);color:var(--txt);margin:0;padding:12px;min-height:100vh}
.wrap{max-width:740px;margin:0 auto}
.topbar{display:flex;justify-content:space-between;align-items:center;gap:8px;margin-bottom:10px;font-size:12px;color:var(--mut)}
.dot{display:inline-block;width:9px;height:9px;border-radius:50%;background:var(--crit);margin-right:6px;vertical-align:middle;box-shadow:0 0 8px currentColor}
.card{background:linear-gradient(180deg,rgba(16,24,42,.95),rgba(11,17,30,.96));border:1px solid var(--line);border-radius:16px;padding:14px;margin-bottom:10px;box-shadow:0 12px 28px rgba(0,0,0,.35)}
.hero{border-left:5px solid var(--acc)}
.hero h2{margin:8px 0 4px;font-size:24px;letter-spacing:.4px}
.badges{display:flex;flex-wrap:wrap;gap:6px;align-items:center}
.badge{padding:3px 10px;border-radius:999px;font-size:11px;font-weight:700;background:#334155;color:#fff;text-transform:uppercase}
.badge.real{background:#14532d;color:#86efac}
.alertbar{display:flex;flex-wrap:wrap;gap:6px;margin-top:10px}
.pill{padding:5px 10px;border-radius:9px;font-size:12px;font-weight:700;border:1px solid transparent}
.pill.warn{background:rgba(217,119,6,.2);border-color:#f59e0b;color:#fde68a}
.pill.crit{background:rgba(220,38,38,.24);border-color:#f87171;color:#fecaca}
.pill.ok{background:rgba(22,163,74,.18);border-color:#4ade80;color:#bbf7d0}
.grid{display:grid;grid-template-columns:repeat(3,1fr);gap:8px;margin-bottom:10px}
@media(max-width:520px){.grid{grid-template-columns:repeat(2,1fr)}}
.m{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:10px;text-align:center}
.m b{display:block;font-size:19px;color:#fff;font-variant-numeric:tabular-nums}.m span{font-size:11px;color:var(--mut)}
.m.na{opacity:.5}
.legend{display:flex;flex-wrap:wrap;gap:12px;font-size:11px;color:var(--mut);margin-top:8px}
.legend i{display:inline-block;width:12px;height:3px;vertical-align:middle;margin-right:4px;border-radius:2px}
.actions{display:flex;flex-wrap:wrap;gap:7px}
button{border:0;border-radius:10px;padding:10px 13px;font-weight:700;font-size:13px;color:#fff;background:#0284c7;cursor:pointer;transition:transform .08s ease,opacity .15s ease}
button:active{transform:scale(.97)}
.sec{font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:.7px;color:var(--mut);margin-bottom:7px}
.exports a{color:var(--acc);font-size:12px;margin-right:12px;text-decoration:none}
table{width:100%;font-size:12px;border-collapse:collapse}
th,td{padding:6px 5px;border-bottom:1px solid var(--line);text-align:left}
th{color:var(--mut);font-weight:600}
.flash{animation:fl .45s 8}
@keyframes fl{0%,100%{opacity:1}50%{opacity:.22}}
</style></head><body><div class="wrap">
  <div class="topbar">
    <div><span class="dot" id="dot"></span><span id="conn">Connecting...</span></div>
    <div class="exports">
      <a href="/api/export/telemetry">Telemetry CSV</a>
      <a href="/api/export/audit">Audit CSV</a>
    </div>
  </div>

  <div class="card hero" id="banner">
    <div class="badges">
      <span class="badge" id="srcBadge">WAITING</span>
      <span class="badge" id="gateBadge">-</span>
    </div>
    <h2 id="stTitle">Waiting for RA6E2...</h2>
    <div id="stAdv" style="font-size:13px;color:#cbd5e1">Connect bridge or start serial_bridge.py to stream telemetry.</div>
    <div class="alertbar" id="detAlerts"></div>
  </div>

  <div class="grid" id="metrics"></div>

  <div class="card">
    <div class="sec">I-V Curve &amp; Baseline Deviation</div>
    <svg id="plot" viewBox="0 0 360 190" style="width:100%;background:#050811;border:1px solid var(--line);border-radius:12px"></svg>
    <div class="legend">
      <span><i style="background:#4ade80"></i>Base</span>
      <span><i style="background:#f59e0b"></i>Before</span>
      <span><i style="background:#38bdf8"></i>After</span>
      <span><i style="background:#ffffff"></i>Now</span>
      <span><i style="background:rgba(248,113,113,.75)"></i>Deviation</span>
    </div>
  </div>

  <div class="card">
    <div class="sec">Controls</div>
    <div class="actions">
      <button onclick="sendCmd('VERIFY')">Verify Cleaning</button>
      <button onclick="sendCmd('RESCAN')" style="background:#475569">Rescan</button>
      <button onclick="sendCmd('COMMISSION')" style="background:#0f766e">Commission</button>
      <button onclick="sendCmd('TOGGLE_AUTO')" style="background:#7c3aed">Toggle Auto</button>
      <button onclick="sendCmd('REPLAY')" style="background:#334155">Replay</button>
      <button id="enb" onclick="enableAlerts()" style="background:#b45309">Enable Alerts</button>
    </div>
  </div>

  <div class="card"><div class="sec">Bridge &amp; Automation</div><div id="auto" style="font-size:13px;color:#cbd5e1"></div></div>
  <div class="card"><div class="sec">Active Ticket</div><div id="ticket" style="font-size:13px">none</div></div>
  <div class="card"><div class="sec">Ticket Log</div><div style="overflow-x:auto"><table id="log"></table></div></div>
  <div class="card"><div class="sec">Recent Alerts</div><div id="alerts" style="font-size:12px;color:#cbd5e1">none</div></div>
</div>
<script>
var COL={HEALTHY:'#16a34a',SOILING_SUSPECTED:'#d97706',DEW_RISK_HOLD:'#2563eb',SHADE_DETECTED:'#52525b',PROLONGED_SHADE:'#3f3f46',SERIES_RESISTANCE:'#dc2626',WIRING_OR_LOAD_FAULT:'#dc2626',UNCERTAIN:'#475569'};
var GCOL={IDLE:'#15803d',ALLOW:'#b45309',HOLD:'#1d4ed8',REFUSE:'#b91c1c'};
var SRC={real:'LIVE MEASURED',mock:'SIMULATED - MOCK',replay:'SIMULATED - REPLAY'};
var lastAlert=null, actx=null;
function esc(s){return String(s==null?'':s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}
function fx(v,d){return (v===undefined||v===null||v===''||Number.isNaN(Number(v)))?'-':Number(v).toFixed(d);}
function tone(delay){
  setTimeout(function(){
    if(!actx)return;
    var o=actx.createOscillator(),g=actx.createGain();
    o.type='square';o.frequency.value=880;g.gain.value=0.18;
    o.connect(g);g.connect(actx.destination);o.start();o.stop(actx.currentTime+0.25);
  },delay);
}
function enableAlerts(){
  try{actx=new (window.AudioContext||window.webkitAudioContext)();}catch(e){}
  tone(0);
  if(navigator.vibrate)navigator.vibrate(120);
  var b=document.getElementById('enb');b.innerText='Alerts ON';b.style.background='#15803d';
}
function alarm(){
  if(navigator.vibrate)navigator.vibrate([250,100,250]);
  tone(0);tone(380);
  var b=document.getElementById('banner');
  b.classList.remove('flash');void b.offsetWidth;b.classList.add('flash');
}
async function sendCmd(cmd){
  try{await fetch('/api/cmd',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({cmd:cmd})});}catch(e){}
}
function validCurve(c){return c&&Array.isArray(c.v_mv)&&Array.isArray(c.i_ma)&&c.v_mv.length&&c.v_mv.length===c.i_ma.length;}
function poly(c,col,mv,mi,dash){
  if(!validCurve(c))return '';
  var pts=c.v_mv.map(function(v,i){
    var x=38+(Number(v)/mv)*304;
    var y=156-(Number(c.i_ma[i])/mi)*136;
    return x.toFixed(1)+','+y.toFixed(1);
  }).join(' ');
  return '<polyline fill="none" stroke="'+col+'" stroke-width="2.2" '+(dash?'stroke-dasharray="4 3" ':'')+'points="'+pts+'"/>';
}
function deviationBand(base,cur,mv,mi){
  if(!validCurve(base)||!validCurve(cur))return '';
  var n=Math.min(base.v_mv.length,cur.v_mv.length);
  var top=[],bot=[];
  for(var i=0;i<n;i++){
    var x=(38+(Number(base.v_mv[i])/mv)*304).toFixed(1);
    var yb=(156-(Number(base.i_ma[i])/mi)*136).toFixed(1);
    var yc=(156-(Number(cur.i_ma[i])/mi)*136).toFixed(1);
    top.push(x+','+yb); bot.unshift(x+','+yc);
  }
  return '<polygon fill="rgba(248,113,113,.24)" points="'+top.concat(bot).join(' ')+'"/>';
}
function render(d){
  var s=d.status,a=d.automation||{};
  var dot=document.getElementById('dot');
  var dotCol=a.mqtt_connected?'#22c55e':'#f59e0b';
  dot.style.background=dotCol;dot.style.color=dotCol;
  document.getElementById('conn').innerText=a.mqtt_connected?'Bridge online | MQTT connected':'Bridge online | MQTT disconnected';
  if(lastAlert===null){lastAlert=a.last_alert_id||0;}
  else if((a.last_alert_id||0)>lastAlert){lastAlert=a.last_alert_id;alarm();}

  var det=d.active_alerts||[];
  document.getElementById('detAlerts').innerHTML=det.length
    ? det.map(function(x){return '<span class="pill '+esc(x.tone||'warn')+'">'+esc(x.label)+'</span>';}).join('')
    : '<span class="pill ok">NO SHADOW / DROP ALERT</span>';

  if(s){
    var src=s.source||'real';
    var banner=document.getElementById('banner');
    banner.style.borderLeftColor=COL[s.st]||'#38bdf8';
    var sb=document.getElementById('srcBadge');
    sb.className='badge '+(src==='real'?'real':'');
    sb.innerText=SRC[src]||src;
    var gb=document.getElementById('gateBadge');
    gb.style.background=GCOL[s.gate]||'#475569';
    gb.innerText=s.gate||'-';
    document.getElementById('stTitle').innerText=s.st||'UNKNOWN';
    document.getElementById('stAdv').innerText=s.adv||'';

    var tiles=[
      ['Power mW',fx(s.p_mw,0),false],['Loss %',fx(s.loss_pct,1),false],['Confidence',fx(s.conf,2),false],
      ['Panel C',fx(s.tp_c,1),false],['RH %',fx(s.rh,0),false],['LDR ratio',fx(s.ldr_r,2),false],
      ['Sweep ms',fx(s.sw_ms,0),false],['Offset mA',fx(s.az_ma,2),false],['Ambient C','N/A',true],
      ['Dew margin','N/A',true],['Mismatch %','N/A',true],['Ref ratio','N/A',true]
    ];
    document.getElementById('metrics').innerHTML=tiles.map(function(x){
      return '<div class="m'+(x[2]?' na':'')+'"><b>'+x[1]+'</b><span>'+x[0]+'</span></div>';
    }).join('');
  }

  var curves=d.curves||{};
  var cs=[curves.base,curves.before,curves.after,curves.cur].filter(validCurve);
  var mv=1,mi=1;
  cs.forEach(function(c){
    c.v_mv.forEach(function(v){if(Number(v)>mv)mv=Number(v);});
    c.i_ma.forEach(function(v){if(Number(v)>mi)mi=Number(v);});
  });
  mv*=1.05;mi*=1.12;
  document.getElementById('plot').innerHTML=
    '<line x1="38" y1="156" x2="344" y2="156" stroke="#334155"/>'+
    '<line x1="38" y1="16" x2="38" y2="156" stroke="#334155"/>'+
    deviationBand(curves.base,curves.cur,mv,mi)+
    poly(curves.base,'#4ade80',mv,mi,true)+
    poly(curves.before,'#f59e0b',mv,mi,false)+
    poly(curves.after,'#38bdf8',mv,mi,false)+
    poly(curves.cur,'#ffffff',mv,mi,false)+
    '<text x="40" y="174" fill="#94a3b8" font-size="10">0 - '+(mv/1000).toFixed(2)+' V</text>'+
    '<text x="6" y="24" fill="#94a3b8" font-size="10">'+Math.round(mi)+'mA</text>';

  document.getElementById('auto').innerText=
    'Auto: '+(a.auto_mode?'ON (dry-run)':'OFF')+
    ' | Avoided cleans: '+(a.avoided_dispatches||0)+
    ' | MQTT saved: '+(a.msgs_saved||0)+
    (a.replaying?' | REPLAY RUNNING':'')+
    ' | '+(a.last_event||'');
  var t=d.active_ticket;
  document.getElementById('ticket').innerText=t?(t.id+' opened '+t.opened_at+' at '+t.pb_mw+' mW'):'none';
  document.getElementById('log').innerHTML=
    '<tr><th>Time</th><th>Event</th><th>Before</th><th>After</th><th>Rec %</th><th>Result</th><th>Src</th></tr>'+
    (d.history||[]).map(function(h){
      return '<tr><td>'+esc(h.ts)+'</td><td>'+esc(h.event)+'</td><td>'+esc(h.pb_mw)+'</td><td>'+esc(h.pa_mw)+
      '</td><td>'+esc(h.recovery_pct)+'</td><td>'+esc(h.result)+'</td><td>'+esc(h.source)+'</td></tr>';
    }).join('');
  document.getElementById('alerts').innerHTML=(d.alerts||[]).map(function(x){
    return '<div>['+esc(x.level)+'] '+esc(x.text)+'</div>';
  }).join('')||'none';
}
async function tick(){
  try{
    var r=await fetch('/api/state');
    render(await r.json());
  }catch(e){
    var dot=document.getElementById('dot');
    dot.style.background='#ef4444';dot.style.color='#ef4444';
    document.getElementById('conn').innerText='API unreachable - check laptop IP / hotspot';
  }
}
setInterval(tick,1000);tick();
</script></body></html>"""


@app.route("/")
def index():
    return INDEX_HTML


if __name__ == "__main__":
    init_csvs()
    mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="flask_hub")
    mqtt_client.on_connect = on_connect
    mqtt_client.on_disconnect = on_disconnect
    mqtt_client.on_message = on_message
    mqtt_client.connect_async(BROKER, PORT, 60)
    mqtt_client.loop_start()
    app.run(host="0.0.0.0", port=5000, debug=False)
