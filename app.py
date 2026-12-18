import csv
import json
import os
import threading
import time
from datetime import datetime
from flask import Flask, jsonify, request, send_file
import paho.mqtt.client as mqtt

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

TEL_HDR = [
    "ts", "seq", "st", "gate", "conf", "p_mw", "loss_pct",
    "ref_r", "ldr_r", "tp_c", "ta_c", "rh", "dm_c", "mis_pct", "ver", "source"
]
AUD_HDR = [
    "ts", "ticket_id", "event", "pb_mw", "pa_mw", "recovery_pct", "result", "note", "source"
]

REPLAY_ADV = {
    "HEALTHY": "Output normal. No maintenance required.",
    "SOILING_SUSPECTED": "Dust layer suspected. Dry wipe allowed.",
    "DEW_RISK_HOLD": "Condensation risk. Pause dry wipe until panel dries.",
    "SHADE_DETECTED": "Shadow/low light detected. Do NOT clean.",
    "SERIES_RESISTANCE": "Electrical contact fault suspected. Inspect wiring.",
    "WIRING_OR_LOAD_FAULT": "Wiring or load fault. Inspect before cleaning.",
    "UNCERTAIN": "Unstable sweep. Re-scan before taking action.",
}

app = Flask(__name__)
lock = threading.Lock()
replay_stop = threading.Event()
mqtt_client = None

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

    expected_30s = int(data.get("up_s", 0) // 30) + 1
    auto["msgs_saved"] = max(0, expected_30s - int(data.get("msg_n", 0)))

    if st != prev_st and st != "HEALTHY":
        auto["last_alert_id"] += 1
        auto["last_event"] = f"ALERT: {st} ({gate})"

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
            d = {
                "id": "IV01", "seq": int(_num(row.get("seq"))), "up_s": int((dt - t0).total_seconds()),
                "st": row.get("st", "UNCERTAIN"), "gate": row.get("gate", "REFUSE"),
                "conf": _num(row.get("conf")), "p_mw": _num(row.get("p_mw")),
                "loss_pct": _num(row.get("loss_pct")), "ref_r": _num(row.get("ref_r")),
                "ldr_r": _num(row.get("ldr_r")), "tp_c": _num(row.get("tp_c")),
                "ta_c": _num(row.get("ta_c")), "rh": _num(row.get("rh")),
                "dm_c": _num(row.get("dm_c")), "mis_pct": _num(row.get("mis_pct")),
                "pb_mw": 0, "pa_mw": 0, "ver": None if v in (None, "", "None") else v == "True",
                "msg_n": n, "adv": REPLAY_ADV.get(row.get("st"), "")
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
body{font-family:sans-serif;background:#111;color:#eee;margin:0;padding:12px}
.card{background:#1e1e1e;border-radius:10px;padding:12px;margin-bottom:10px}
button{padding:12px;border:0;border-radius:8px;font-weight:bold;margin:4px 4px 0 0;background:#0ea5e9;color:#fff}
.badge{display:inline-block;padding:2px 8px;border-radius:10px;font-size:12px;font-weight:bold;background:#6b7280;color:#fff}.badge.real{background:#14532d}
</style></head><body>
<div class="card" id="banner"><h2>Waiting for RA6E2...</h2></div>
<div class="card" id="metrics">-</div>
<div class="card"><svg id="plot" viewBox="0 0 320 160" style="width:100%;background:#0a0a0a;border-radius:6px"></svg></div>
<div class="card">
  <button onclick="sendCmd('VERIFY')">Verify Cleaning</button>
  <button onclick="sendCmd('RESCAN')" style="background:#475569">Rescan</button>
  <button onclick="sendCmd('TOGGLE_AUTO')" style="background:#8b5cf6">Toggle Auto</button>
  <button onclick="sendCmd('REPLAY')" style="background:#6b7280">Replay</button>
</div>
<div class="card" id="auto"></div>
<script>
const C={HEALTHY:'#15803d',SOILING_SUSPECTED:'#b45309',DEW_RISK_HOLD:'#1d4ed8',SHADE_DETECTED:'#52525b',SERIES_RESISTANCE:'#b91c1c',WIRING_OR_LOAD_FAULT:'#b91c1c',UNCERTAIN:'#6b7280'};
function poly(c,col,mv,mi){if(!c)return '';return '<polyline fill="none" stroke="'+col+'" stroke-width="2" points="'+c.v_mv.map((v,i)=>((v/mv)*300+10).toFixed(1)+','+(150-(c.i_ma[i]/mi)*135).toFixed(1)).join(' ')+'"/>';}
async function sendCmd(cmd){await fetch('/api/cmd',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({cmd})});}
async function tick(){
  try{
    const d=await (await fetch('/api/state')).json(); const s=d.status; const a=d.automation;
    if(s){
      const src=s.source||'real';
      document.getElementById('banner').style.background=C[s.st]||'#333';
      document.getElementById('banner').innerHTML='<span class="badge '+src+'">'+({real:'LIVE MEASURED',mock:'SIMULATED · MOCK',replay:'SIMULATED · REPLAY'}[src]||src)+'</span><h2>'+s.st+' ['+s.gate+']</h2><div>'+s.adv+'</div>';
      document.getElementById('metrics').innerText='P: '+s.p_mw+' mW | Loss: '+s.loss_pct+'% | Ref: '+s.ref_r+' | LDR: '+s.ldr_r+' | Tp: '+s.tp_c+'C | RH: '+s.rh+'% | DewM: '+s.dm_c+'C';
    }
    const cs=[d.curves.base,d.curves.before,d.curves.after,d.curves.cur].filter(Boolean);
    let mv=1,mi=1;
    cs.forEach(c=>{mv=Math.max(mv,...c.v_mv);mi=Math.max(mi,...c.i_ma);});
    mv*=1.05; mi*=1.1;
    document.getElementById('plot').innerHTML=poly(d.curves.base,'#4ade80',mv,mi)+poly(d.curves.before,'#f59e0b',mv,mi)+poly(d.curves.after,'#38bdf8',mv,mi)+poly(d.curves.cur,'#ffffff',mv,mi);
    document.getElementById('auto').innerText='Auto: '+(a.auto_mode?'ON (dry-run)':'OFF')+' | Avoided cleans: '+a.avoided_dispatches+' | MQTT saved: '+a.msgs_saved+' | '+a.last_event+(a.replaying?' | REPLAY RUNNING':'');
  }catch(e){}
}
setInterval(tick,1000); tick();
</script></body></html>"""


if __name__ == "__main__":
    init_csvs()
    mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="flask_hub")
    mqtt_client.on_connect = on_connect
    mqtt_client.on_disconnect = on_disconnect
    mqtt_client.on_message = on_message
    mqtt_client.connect_async(BROKER, PORT, 60)
    mqtt_client.loop_start()
    app.run(host="0.0.0.0", port=5000, debug=False)