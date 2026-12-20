"""launcher.py - one-click IV-Sentinel: embedded MQTT broker + Flask app."""
import asyncio
import os
import sys
import threading
import time

if getattr(sys, "frozen", False):
    os.chdir(os.path.dirname(sys.executable))

import paho.mqtt.client as mqtt
import app as iv

BROKER_CONFIG = {
    "listeners": {"default": {"type": "tcp", "bind": "0.0.0.0:1883"}},
    "sys_interval": 0,
    "auth": {"allow-anonymous": True, "plugins": ["auth_anonymous"]},
    "topic-check": {"enabled": False},
}


def run_broker():
    try:
        from amqtt.broker import Broker
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        broker = Broker(BROKER_CONFIG, loop)
        loop.run_until_complete(broker.start())
        print("Embedded MQTT broker running on port 1883")
        loop.run_forever()
    except Exception as e:
        print("Broker not started (is Mosquitto already running?):", e)


if __name__ == "__main__":
    threading.Thread(target=run_broker, daemon=True).start()
    time.sleep(2)
    iv.init_csvs()
    iv.mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="flask_hub")
    iv.mqtt_client.on_connect = iv.on_connect
    iv.mqtt_client.on_disconnect = iv.on_disconnect
    iv.mqtt_client.on_message = iv.on_message
    iv.mqtt_client.connect_async("127.0.0.1", 1883, 60)
    iv.mqtt_client.loop_start()
    print("IV-Sentinel running. Open http://192.168.137.1:5000 (laptop hotspot) or http://127.0.0.1:5000")
    iv.app.run(host="0.0.0.0", port=5000, debug=False)
