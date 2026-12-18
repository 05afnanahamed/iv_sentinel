import argparse
import json
import sys
import time
import paho.mqtt.client as mqtt
import serial

BROKER = "127.0.0.1"
PORT = 1883
STATUS_TOPIC = "ivsentinel/node01/status"
CURVE_TOPIC = "ivsentinel/node01/curve"
CMD_TOPIC = "ivsentinel/node01/cmd"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("port", help="Serial port, e.g. COM5")
    ap.add_argument("--baud", type=int, default=115200)
    ap.add_argument("--broker", default=BROKER)
    ap.add_argument("--mqtt-port", type=int, default=PORT)
    args = ap.parse_args()

    ser_holder = {"ser": None}

    def on_connect(client, userdata, flags, reason_code, properties):
        if not reason_code.is_failure:
            client.subscribe(CMD_TOPIC)

    def on_message(client, userdata, msg):
        ser = ser_holder["ser"]
        if ser and ser.is_open:
            try:
                line = msg.payload.decode("utf-8").strip()
                json.loads(line)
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
                    obj.setdefault("source", "real")
                    topic = CURVE_TOPIC if "v_mv" in obj else STATUS_TOPIC
                    client.publish(topic, json.dumps(obj, separators=(",", ":")))
        except Exception as e:
            ser_holder["ser"] = None
            print(f"Serial reconnect in 2s ({e})", file=sys.stderr)
            time.sleep(2)


if __name__ == "__main__":
    main()