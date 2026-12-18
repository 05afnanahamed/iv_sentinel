import csv
import json
import os
import threading
import time
from datetime import datetime
from flask import Flask, jsonify, request, send_file
import paho.mqtt.client as mqtt

from alerts import Alerter
from db import DB

BROKER = "127.0.0.1"
PORT = 1883
STATUS_TOPIC = "ivsentinel/node01/status"
CURVE_TOPIC = "ivsentinel/node01/curve"
CMD_TOPIC = "ivsentinel/node01/cmd"
TELEMETRY_CSV = "telemetry_log.csv"
AUDIT_CSV = "audit_log.csv"
CURVES_JSONL = "curves_log.jsonl"
DB_PATH = "ivsentinel.db"
ALERTS_CFG = "alerts_config.json"
NAIVE_LOSS_THRESHOLD_PCT = 20.0
SOIL_DEBOUNCE_COUNT = int(os.getenv("SOIL_DEBOUNCE", "1"))
ALERT_COOLDOWN_S = int(os.getenv("ALERT_COOLDOWN", "0"))

TEL_HDR = [
    "ts", "seq", "st", "gate", "conf", "p_mw", "loss_pct",
    "ref_r", "ldr_r", "tp_c", "ta_c", "rh", "dm_c", "mis_pct", "ver", "source"
]
AUD_HDR = [
    "ts", "ticket_id", "event", "pb_mw", "pa_mw", "recovery_pct", "result", "note", "source"
]

STATE_TEXT = {
    "HEALTHY": "Panel healthy. Output normal; no maintenance required.",
    "SOILING_SUSPECTED": "Dust or soiling suspected under normal light. Dry wipe allowed.",
    "DEW_RISK_HOLD": "Condensation or dew risk. Hold dry wipe until panel dries.",
    "SHADE_DETECTED": "Shadow or low light detected. Do NOT clean.",
    "SERIES_RESISTANCE": "Series resistance or contact fault suspected. Do NOT clean; inspect wiring.",
    "WIRING_OR_LOAD_FAULT": "Wiring or load fault suspected. Do NOT clean; inspect connections.",
    "UNCERTAIN": "Sweep unstable or low confidence. Re-scan before taking action.",
}

STATE_LEVEL = {
    "HEALTHY": "info",
    "SOILING_SUSPECTED": "warning",
    "DEW_RISK_HOLD": "warning",
    "SHADE_DETECTED": "critical",
    "SERIES_RESISTANCE": "critical",
    "WIRING_OR_LOAD_FAULT": "critical",
    "UNCERTAIN": "critical",
}

app = Flask(__name__)
lock = threading.Lock()
replay_stop = threading.Event()
mqtt_client = None
db = None
alerter = None

state = {
    "status": None,
    "curves": {"base": None, "before": None, "after": None, "cur": None},
    "active_ticket": None,
    "history": [],
    "automation": {
        "auto_mode": False,
        "replaying": False,
        "soil_streak": 0,
        "naive_dispatches": 0,
        "smart_dispatches": 0,
        "avoided_dispatches": 0,
        "msgs_saved": 0,
        "last_event": "Waiting for telemetry...",
        "last_alert_id": 0,
        "mqtt_connected": False,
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
        f.write(json.dumps({**c, "ts": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}, separators=(",", ":")) + "\n")


def log_audit(ticket_id, event, pb=0, pa=0, rec=0.0, result="", note="", source="real"):
    ts = datetime.now().strftime("%H:%M:%S")
    row = {
        "ts": ts, "ticket_id": ticket_id, "event": event, "pb_mw": pb, "pa_mw": pa,
        "recovery_pct": rec, "result": result, "note": note, "source": source
    }
    state["history"].insert(0, row)
    state["history"] = state["history"][:30]
    if source != "replay":
        with open(AUDIT_CSV, "a", newline="") as f:
            csv.writer(f).writerow([ts, ticket_id, event, pb, pa, rec, result, note, source])


def handle_status(data, source=None):
    source = source or data.get("source", "real")
    if source not in ("real", "mock", "replay"):
        source = "real"
    data["source"] = source
    auto = state["automation"]
    prev_st = state["status"]["st"] if state["status"] else None
    state["status"] = data
    st = data.get("st", "UNCERTAIN")
    gate = data.get("gate", "REFUSE")
    loss = float(data.get("loss_pct", 0.0))

    if source != "replay":
        with open(TELEMETRY_CSV, "a", newline="") as f:
            csv.writer(f).writerow([
                datetime.now().strftime("%Y-%m-%d %H:%M:%S"), data.get("seq"), st, gate,
                data.get("conf"), data.get("p_mw"), loss, data.get("ref_r"), data.get("ldr_r"),
                data.get("tp_c"), data.get("ta_c"), data.get("rh"), data.get("dm_c"),
                data.get("mis_pct"), data.get("ver"), source
            ])
        if db is not None:
            db.add_event(STATUS_TOPIC, json.dumps(data, separators=(",", ":")), source=source)

    expected_30s = int(data.get("up_s", 0) // 30) + 1
    auto["msgs_saved"] = max(0, expected_30s - int(data.get("msg_n", 0)))

    if st != prev_st and st != "HEALTHY":
        auto["last_alert_id"] += 1
        auto["last_event"] = f"ALERT: {st} ({gate})"
        if alerter is not None:
            level = STATE_LEVEL.get(st, "critical" if gate == "REFUSE" else "warning")
            msg_txt = data.get("adv") or STATE_TEXT.get(st, f"State: {st}")
            if st in ("SHADE_DETECTED", "SERIES_RESISTANCE", "WIRING_OR_LOAD_FAULT") and "Do NOT clean" not in msg_txt:
                msg_txt = f"{msg_txt} Do NOT clean."
            alerter.send(level, f"{st} [{gate}]: {msg_txt}", key=st)

    if st != prev_st and loss >= NAIVE_LOSS_THRESHOLD_PCT and gate != "ALLOW":
        auto["naive_dispatches"] += 1
        auto["avoided_dispatches"] += 1

    if st == "SOILING_SUSPECTED" and gate == "ALLOW":
        auto["soil_streak"] += 1
        if auto["soil_streak"] >= SOIL_DEBOUNCE_COUNT and state["active_ticket"] is None:
            tid = f"T-{int(time.time()) % 10000:04d}"
            pb = int(data.get("pb_mw") or data.get("p_mw") or 0)
            state["active_ticket"] = {
                "id": tid, "pb_mw": pb, "ref_before": data.get("ref_r", 1.0),
                "opened_at": datetime.now().strftime("%H:%M:%S")
            }
            if state["curves"]["cur"]:
                state["curves"]["before"] = state["curves"]["cur"]
            state["curves"]["after"] = None
            auto["smart_dispatches"] += 1
            auto["naive_dispatches"] += 1
            auto["last_event"] = f"Ticket {tid} auto-opened ({pb} mW)"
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
        log_audit(t["id"], "AUTO_CLOSE", pb=pb, pa=pa, rec=rec, result=res, note=data.get("adv", ""), source=source)
        auto["last_event"] = f"{t['id']}: {res} ({rec:+.1f}%)"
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
            st = row.get("st", "UNCERTAIN")
            d = {
                "id": "IV01", "seq": int(_num(row.get("seq"))), "up_s": int((dt - t0).total_seconds()),
                "st": st, "gate": row.get("gate", "REFUSE"),
                "conf": _num(row.get("conf")), "p_mw": _num(row.get("p_mw")),
                "loss_pct": _num(row.get("loss_pct")), "ref_r": _num(row.get("ref_r")),
                "ldr_r": _num(row.get("ldr_r")), "tp_c": _num(row.get("tp_c")),
                "ta_c": _num(row.get("ta_c")), "rh": _num(row.get("rh")),
                "dm_c": _num(row.get("dm_c")), "mis_pct": _num(row.get("mis_pct")),
                "pb_mw": 0, "pa_mw": 0, "ver": None if v in (None, "", "None") else v == "True",
                "msg_n": n, "adv": STATE_TEXT.get(st, "")
            }
            with lock:
                handle_status(d, "replay")
            if replay_stop.wait(2):
                end = "stopped"
                break
    finally:
        with lock:
            state["automation"]["replaying"] = False
            state["automation"]["last_event"] = f"REPLAY {end} ({n} rows)"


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
        return jsonify(state)


@app.route("/api/cmd", methods=["POST"])
def api_cmd():
    body = request.get_json(silent=True) or {}
    cmd = str(body.get("cmd", "")).upper()
    with lock:
        if cmd == "TOGGLE_AUTO":
            state["automation"]["auto_mode"] = not state["automation"]["auto_mode"]
            mode = "ON (dry-run hook)" if state["automation"]["auto_mode"] else "OFF (manual verify)"
            state["automation"]["last_event"] = f"Auto-mode: {mode}"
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
            state["automation"]["last_event"] = f"Sent command: {cmd}"
            return jsonify({"ok": True, "sent": cmd})
    return jsonify({"ok": False, "error": "Unknown command"}), 400


@app.route("/api/export/<which>")
def api_export(which):
    path = AUDIT_CSV if which == "audit" else TELEMETRY_CSV
    if not os.path.exists(path):
        return jsonify({"ok": False, "error": "file not found"}), 404
    return send_file(path, as_attachment=True)


@app.route("/")
def index():
    return """<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1">
<title>IV-Sentinel Offline</title><style>
*{box-sizing:border-box}
body{font-family:system-ui,-apple-system,sans-serif;background:#0b0f14;color:#f1f5f9;margin:0;padding:10px}
.card{background:#151c24;border:1px solid #26313d;border-radius:12px;padding:12px;margin-bottom:10px}
.top{display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap}
.badge{display:inline-block;padding:3px 9px;border-radius:999px;font-size:11px;font-weight:700;background:#64748b;color:#fff}
.badge.real{background:#15803d}
.gate{display:inline-block;padding:3px 9px;border-radius:6px;font-size:11px;font-weight:800;background:rgba(0,0,0,.35);color:#fff;border:1px solid rgba(255,255,255,.35)}
.banner{transition:background .2s}
.banner h2{margin:6px 0 4px;font-size:20px}
.flash{animation:fl .45s ease-in-out 4}
@keyframes fl{0%,100%{box-shadow:0 0 0 0 rgba(255,255,255,0)}50%{box-shadow:0 0 0 5px #facc15}}
.grid{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}
.m{background:#0d131a;border-radius:8px;padding:8px}
.m .k{font-size:10px;color:#94a3b8;text-transform:uppercase}
.m .v{font-size:15px;font-weight:700;margin-top:2px}
.btns{display:grid;grid-template-columns:repeat(2,1fr);gap:8px}
button{padding:12px;border:0;border-radius:10px;font-weight:700;font-size:14px;background:#0284c7;color:#fff;cursor:pointer}
.legend{display:flex;gap:10px;flex-wrap:wrap;font-size:11px;color:#cbd5e1;margin-bottom:6px}
.dot{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:4px}
table{width:100%;border-collapse:collapse;font-size:12px}
th,td{padding:6px 4px;border-bottom:1px solid #26313d;text-align:left}
th{color:#94a3b8;font-size:10px;text-transform:uppercase}
.meta{font-size:12px;color:#cbd5e1;line-height:1.45}
.links a{color:#38bdf8;margin-right:12px;font-size:12px;text-decoration:none}
</style></head><body>
<div class="card banner" id="banner">
  <div class="top"><span class="badge" id="srcBadge">WAITING</span><span class="gate" id="gateBadge">-</span></div>
  <h2 id="stTitle">Waiting for RA6E2...</h2>
  <div id="advText">-</div>
</div>
<div class="card">
  <div class="grid" id="metrics">
    <div class="m"><div class="k">Power</div><div class="v" id="m_p">-</div></div>
    <div class="m"><div class="k">Loss</div><div class="v" id="m_loss">-</div></div>
    <div class="m"><div class="k">Ref / LDR</div><div class="v" id="m_rl">-</div></div>
    <div class="m"><div class="k">Panel / Amb</div><div class="v" id="m_t">-</div></div>
    <div class="m"><div class="k">RH / DewM</div><div class="v" id="m_rh">-</div></div>
    <div class="m"><div class="k">Mis / Seq</div><div class="v" id="m_seq">-</div></div>
  </div>
</div>
<div class="card">
  <div class="legend">
    <span><i class="dot" style="background:#4ade80"></i>Base</span>
    <span><i class="dot" style="background:#f59e0b"></i>Before</span>
    <span><i class="dot" style="background:#38bdf8"></i>After</span>
    <span><i class="dot" style="background:#ffffff"></i>Current</span>
  </div>
  <svg id="plot" viewBox="0 0 320 160" style="width:100%;background:#090d12;border-radius:8px"></svg>
</div>
<div class="card">
  <div class="btns">
    <button onclick="sendCmd('VERIFY')">Verify Cleaning</button>
    <button onclick="sendCmd('RESCAN')" style="background:#475569">Rescan</button>
    <button onclick="sendCmd('TOGGLE_AUTO')" style="background:#7c3aed">Toggle Auto</button>
    <button onclick="sendCmd('REPLAY')" style="background:#52525b">Replay</button>
  </div>
</div>
<div class="card meta" id="auto">-</div>
<div class="card">
  <div class="top" style="margin-bottom:6px"><strong>Ticket & Audit Log</strong><span id="ticketBadge" class="badge">No active ticket</span></div>
  <table><thead><tr><th>Time</th><th>Ticket</th><th>Event</th><th>P_b→P_a</th><th>Result</th></tr></thead><tbody id="logBody"></tbody></table>
  <div class="links" style="margin-top:8px">
    <a href="api/export/audit">Download Audit CSV</a>
    <a href="api/export/telemetry">Download Telemetry CSV</a>
  </div>
</div>
<script>
const C={HEALTHY:'#15803d',SOILING_SUSPECTED:'#b45309',DEW_RISK_HOLD:'#1d4ed8',SHADE_DETECTED:'#52525b',SERIES_RESISTANCE:'#b91c1c',WIRING_OR_LOAD_FAULT:'#b91c1c',UNCERTAIN:'#6b7280'};
let lastAlert=null,audioCtx=null;
function beep(){
  try{
    audioCtx=audioCtx||new (window.AudioContext||window.webkitAudioContext)();
    if(audioCtx.state==='suspended')audioCtx.resume();
    const o=audioCtx.createOscillator(),g=audioCtx.createGain();
    o.type='sine';o.frequency.value=880;g.gain.value=0.12;
    o.connect(g);g.connect(audioCtx.destination);o.start();o.stop(audioCtx.currentTime+0.18);
  }catch(e){}
}
function triggerAlert(){
  if(navigator.vibrate)navigator.vibrate([180,90,180]);
  beep();
  const b=document.getElementById('banner');
  b.classList.remove('flash');void b.offsetWidth;b.classList.add('flash');
}
function poly(c,col,mv,mi){
  if(!c||!c.v_mv||!c.i_ma)return '';
  const pts=c.v_mv.map((v,i)=>((v/mv)*296+12).toFixed(1)+','+(146-(c.i_ma[i]/mi)*132).toFixed(1)).join(' ');
  return '<polyline fill="none" stroke="'+col+'" stroke-width="2.2" points="'+pts+'"/>';
}
async function sendCmd(cmd){
  await fetch('api/cmd',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({cmd})});
  tick();
}
async function tick(){
  try{
    const d=await (await fetch('api/state')).json();
    const s=d.status,a=d.automation;
    if(a&&typeof a.last_alert_id==='number'){
      if(lastAlert!==null&&a.last_alert_id>lastAlert)triggerAlert();
      lastAlert=a.last_alert_id;
    }
    if(s){
      const src=s.source||'real';
      const sb=document.getElementById('srcBadge');
      sb.className='badge '+src;
      sb.textContent=({real:'LIVE MEASURED',mock:'SIMULATED · MOCK',replay:'SIMULATED · REPLAY'}[src]||src);
      document.getElementById('gateBadge').textContent=s.gate||'-';
      document.getElementById('banner').style.background=C[s.st]||'#1e293b';
      document.getElementById('stTitle').textContent=s.st||'-';
      document.getElementById('advText').textContent=s.adv||'';
      document.getElementById('m_p').textContent=(s.p_mw??'-')+' mW';
      document.getElementById('m_loss').textContent=(s.loss_pct??'-')+'%';
      document.getElementById('m_rl').textContent=(s.ref_r??'-')+' / '+(s.ldr_r??'-');
      document.getElementById('m_t').textContent=(s.tp_c??'-')+' / '+(s.ta_c??'-')+'°';
      document.getElementById('m_rh').textContent=(s.rh??'-')+'% / '+(s.dm_c??'-')+'°';
      document.getElementById('m_seq').textContent=(s.mis_pct??'-')+'% #'+((s.seq)??'-');
    }
    const cs=[d.curves.base,d.curves.before,d.curves.after,d.curves.cur].filter(c=>c&&c.v_mv&&c.i_ma);
    let mv=1,mi=1;
    cs.forEach(c=>{mv=Math.max(mv,...c.v_mv);mi=Math.max(mi,...c.i_ma);});
    mv*=1.05;mi*=1.1;
    document.getElementById('plot').innerHTML=
      '<line x1="12" y1="146" x2="312" y2="146" stroke="#334155" stroke-width="1"/>'+
      '<line x1="12" y1="14" x2="12" y2="146" stroke="#334155" stroke-width="1"/>'+
      poly(d.curves.base,'#4ade80',mv,mi)+
      poly(d.curves.before,'#f59e0b',mv,mi)+
      poly(d.curves.after,'#38bdf8',mv,mi)+
      poly(d.curves.cur,'#ffffff',mv,mi);
    const t=d.active_ticket;
    const tb=document.getElementById('ticketBadge');
    tb.textContent=t?('Active: '+t.id+' ('+t.pb_mw+' mW)'):'No active ticket';
    tb.className='badge '+(t?'real':'');
    const rows=(d.history||[]).slice(0,8).map(r=>
      '<tr><td>'+r.ts+'</td><td>'+r.ticket_id+'</td><td>'+r.event+'</td><td>'+r.pb_mw+'→'+r.pa_mw+'</td><td>'+(r.result||r.note||'')+'</td></tr>'
    ).join('');
    document.getElementById('logBody').innerHTML=rows||'<tr><td colspan="5">No audit entries yet</td></tr>';
    document.getElementById('auto').textContent=
      'MQTT: '+(a.mqtt_connected?'UP':'DOWN')+' | Auto: '+(a.auto_mode?'ON (dry-run)':'OFF')+
      ' | Avoided cleans: '+a.avoided_dispatches+' | MQTT saved: '+a.msgs_saved+
      ' | '+a.last_event+(a.replaying?' | REPLAY RUNNING':'');
  }catch(e){}
}
setInterval(tick,1000);tick();
</script></body></html>"""


if __name__ == "__main__":
    init_csvs()
    db = DB(DB_PATH)
    alerter = Alerter(db, config_path=ALERTS_CFG if os.path.exists(ALERTS_CFG) else None, cooldown_s=ALERT_COOLDOWN_S)
    mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="flask_hub")
    mqtt_client.on_connect = on_connect
    mqtt_client.on_disconnect = on_disconnect
    mqtt_client.on_message = on_message
    mqtt_client.connect_async(BROKER, PORT, 60)
    mqtt_client.loop_start()
    app.run(host="0.0.0.0", port=5000, debug=False)