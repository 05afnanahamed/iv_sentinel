import argparse
import json
import sys
import threading
import time
import paho.mqtt.client as mqtt
import serial

BROKER = "127.0.0.1"
PORT = 1883
STATUS_TOPIC = "ivsentinel/node01/status"
CURVE_TOPIC = "ivsentinel/node01/curve"
CMD_TOPIC = "ivsentinel/node01/cmd"

PANEL_DROP_V = 0.50
LDR_SHADE_V = 0.60
LDR_BLACKOUT_V = 0.35
HIGH_TEMP_C = 32.5


def normalize_status(obj: dict) -> dict:
    obj.setdefault("source", "real")
    alerts = dict(obj.get("alerts") or {})

    panel_v = obj.get("panel_voltage_V", obj.get("panel_v"))
    ldr_v = obj.get("ldr_voltage_V", obj.get("ldr_v"))
    temp_c = obj.get("panel_temperature_C", obj.get("panel_c"))

    if "panel_drop_detected" not in alerts and isinstance(panel_v, (int, float)):
        alerts["panel_drop_detected"] = panel_v < PANEL_DROP_V
    if "ldr_shade_detected" not in alerts and isinstance(ldr_v, (int, float)):
        alerts["ldr_shade_detected"] = ldr_v < LDR_SHADE_V
    if "blackout_detected" not in alerts and isinstance(ldr_v, (int, float)):
        alerts["blackout_detected"] = ldr_v <= LDR_BLACKOUT_V
    if "high_temp_detected" not in alerts and isinstance(temp_c, (int, float)):
        alerts["high_temp_detected"] = temp_c > HIGH_TEMP_C

    obj["alerts"] = alerts

    if alerts.get("panel_drop_detected") and alerts.get("ldr_shade_detected"):
        obj["beep_source"] = "PANEL+LDR"
    elif alerts.get("panel_drop_detected"):
        obj["beep_source"] = "PANEL"
    elif alerts.get("blackout_detected") or alerts.get("ldr_shade_detected"):
        obj["beep_source"] = "LDR"
    elif alerts.get("high_temp_detected"):
        obj["beep_source"] = "TEMP"
    else:
        obj.setdefault("beep_source", "NONE")

    return obj


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("port", help="Serial port, e.g. COM5")
    ap.add_argument("--baud", type=int, default=115200)
    ap.add_argument("--broker", default=BROKER)
    ap.add_argument("--mqtt-port", type=int, default=PORT)
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    ser_lock = threading.Lock()
    ser_holder = {"ser": None}
    last_alert_sig = None

    def on_connect(client, userdata, flags, reason_code, properties):
        if not reason_code.is_failure:
            client.subscribe(CMD_TOPIC)
            print(f"MQTT connected -> subscribed {CMD_TOPIC}")

    def on_message(client, userdata, msg):
        if msg.topic != CMD_TOPIC:
            return
        try:
            line = msg.payload.decode("utf-8").strip()
            json.loads(line)
        except Exception as e:
            print("cmd json err:", e, file=sys.stderr)
            return

        with ser_lock:
            ser = ser_holder["ser"]
            if ser and ser.is_open:
                try:
                    ser.write((line + "\n").encode("utf-8"))
                    ser.flush()
                except Exception as e:
                    print("serial write err:", e, file=sys.stderr)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="serial_bridge_iv01")
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect_async(args.broker, args.mqtt_port, 60)
    client.loop_start()

    while True:
        try:
            with serial.Serial(args.port, args.baud, timeout=1) as ser:
                with ser_lock:
                    ser_holder["ser"] = ser
                print(f"Connected {args.port} @ {args.baud}")
                while True:
                    raw = ser.readline()
                    if not raw:
                        continue
                    text = raw.decode("utf-8", errors="replace").strip()
                    if not text.startswith("{"):
                        continue
                    try:
                        obj = json.loads(text)
                    except ValueError:
                        continue

                    if "v_mv" in obj:
                        obj.setdefault("source", "real")
                        client.publish(
                            CURVE_TOPIC,
                            json.dumps(obj, separators=(",", ":")),
                            qos=0,
                            retain=True,
                        )
                        if args.verbose:
                            print("CURVE pts:", len(obj["v_mv"]))
                    else:
                        obj = normalize_status(obj)
                        sig = (
                            obj["alerts"].get("panel_drop_detected"),
                            obj["alerts"].get("ldr_shade_detected"),
                            obj["alerts"].get("blackout_detected"),
                            obj["alerts"].get("high_temp_detected"),
                            obj.get("status"),
                        )
                        if sig != last_alert_sig or args.verbose:
                            last_alert_sig = sig
                            print("STATUS:", sig)
                        client.publish(
                            STATUS_TOPIC,
                            json.dumps(obj, separators=(",", ":")),
                            qos=1,
                            retain=True,
                        )
        except Exception as e:
            with ser_lock:
                ser_holder["ser"] = None
            print(f"Serial reconnect in 2s ({e})", file=sys.stderr)
            time.sleep(2)


if __name__ == "__main__":
    main()
