import json
import threading
import time
import paho.mqtt.client as mqtt

BROKER = "127.0.0.1"
PORT = 1883
STATUS_TOPIC = "ivsentinel/node01/status"
CURVE_TOPIC = "ivsentinel/node01/curve"
CMD_TOPIC = "ivsentinel/node01/cmd"

BASE_V = [5400, 5310, 5180, 5090, 5050, 4920, 4830, 4650, 4570, 4330, 4150, 3870, 3770, 3510, 3150, 2900]
BASE_I = [0, 23, 49, 64, 70, 84, 91, 99, 102, 107, 110, 112, 113, 114, 114, 115]

SCENARIOS = [
    ("HEALTHY", "IDLE", 0.96, 430, 0.0, 0.99, 0.98, 33.1, 29.5, 55.0, 12.6, 1.2, 1.00, "Output normal. No maintenance required."),
    ("SOILING_SUSPECTED", "ALLOW", 0.91, 284, 34.0, 0.98, 0.96, 34.2, 29.5, 56.0, 13.5, 1.8, 0.66, "Dust layer suspected under normal light. Dry wipe allowed."),
    ("DEW_RISK_HOLD", "HOLD", 0.88, 290, 32.6, 0.97, 0.96, 26.8, 26.2, 92.0, 2.2, 1.9, 0.67, "Condensation risk. Pause dry wipe until panel dries."),
    ("SHADE_DETECTED", "REFUSE", 0.95, 140, 67.4, 0.34, 0.25, 31.0, 29.5, 56.0, 10.3, 2.1, 0.33, "Shadow/low light detected. Do NOT clean."),
    ("SERIES_RESISTANCE", "REFUSE", 0.89, 250, 41.9, 0.99, 0.98, 33.8, 29.5, 55.0, 13.3, 2.0, 0.58, "Electrical contact fault suspected. Inspect wiring."),
    ("UNCERTAIN", "REFUSE", 0.42, 310, 27.9, 0.82, 0.70, 33.0, 29.5, 55.0, 12.5, 9.4, 0.72, "Unstable sweep. Re-scan before taking action."),
]

state_lock = threading.Lock()
pending_cmd = None
seq = 0
msg_n = 0
start_ts = time.time()
last_soiling_pb = 0


def scale_curve(i_scale):
    return BASE_V[:], [int(round(i * i_scale)) for i in BASE_I]


def publish_status(client, row, pb_mw=0, pa_mw=0, ver=None):
    global seq, msg_n
    st, gate, conf, p_mw, loss_pct, ref_r, ldr_r, tp_c, ta_c, rh, dm_c, mis_pct, _, adv = row
    seq += 1
    msg_n += 1
    payload = {
        "id": "IV01", "seq": seq, "up_s": int(time.time() - start_ts),
        "st": st, "gate": gate, "conf": conf,
        "p_mw": p_mw, "p_base_mw": 430, "loss_pct": loss_pct,
        "ref_r": ref_r, "ldr_r": ldr_r,
        "tp_c": tp_c, "ta_c": ta_c, "rh": rh, "dm_c": dm_c,
        "mis_pct": mis_pct, "az_ma": 0.4, "sw_ms": 180,
        "pb_mw": pb_mw, "pa_mw": pa_mw, "ver": ver, "msg_n": msg_n,
        "adv": adv, "source": "mock",
    }
    client.publish(STATUS_TOPIC, json.dumps(payload, separators=(",", ":")))


def publish_curve(client, tag, i_scale):
    v_mv, i_ma = scale_curve(i_scale)
    client.publish(CURVE_TOPIC, json.dumps({"id": "IV01", "tag": tag, "v_mv": v_mv, "i_ma": i_ma, "source": "mock"}, separators=(",", ":")))


def on_connect(client, userdata, flags, reason_code, properties):
    if not reason_code.is_failure:
        client.subscribe(CMD_TOPIC)


def on_message(client, userdata, msg):
    global pending_cmd
    try:
        data = json.loads(msg.payload.decode("utf-8"))
        with state_lock:
            pending_cmd = data.get("cmd")
        print("Received cmd:", data)
    except Exception:
        pass


def main():
    global pending_cmd, last_soiling_pb
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="mock_iv01")
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(BROKER, PORT, 60)
    client.loop_start()
    time.sleep(1.0)
    publish_curve(client, "base", 1.0)

    idx = 0
    while True:
        with state_lock:
            cmd = pending_cmd
            pending_cmd = None
        if cmd == "VERIFY":
            pb = last_soiling_pb or 284
            pa = 421
            publish_curve(client, "after", 0.98)
            row = ("HEALTHY", "IDLE", 0.96, pa, 2.1, 0.98, 0.97, 33.4, 29.5, 55.0, 12.9, 1.3, 0.98,
                   f"Panel cleaned. Power recovered +{round((pa - pb) * 100 / pb, 1)}% (verified).")
            publish_status(client, row, pb_mw=pb, pa_mw=pa, ver=True)
            time.sleep(4)
            continue
        elif cmd == "COMMISSION":
            publish_curve(client, "base", 1.0)
            publish_status(client, SCENARIOS[0])
            time.sleep(3)
            continue
        elif cmd == "RESCAN":
            publish_curve(client, "cur", SCENARIOS[idx][12])
            publish_status(client, SCENARIOS[idx])
            time.sleep(2)
            continue

        row = SCENARIOS[idx]
        if row[0] == "SOILING_SUSPECTED":
            last_soiling_pb = row[3]
            publish_curve(client, "before", row[12])
        publish_curve(client, "cur", row[12])
        publish_status(client, row, pb_mw=last_soiling_pb if row[0] == "SOILING_SUSPECTED" else 0)
        print("Sent:", row[0], row[1])
        idx = (idx + 1) % len(SCENARIOS)
        time.sleep(4)


if __name__ == "__main__":
    main()