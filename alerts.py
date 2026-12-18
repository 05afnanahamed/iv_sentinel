"""
alerts.py - the message alert system. Turns a diagnosis change into a plain-language message and sends it.

Channels (each optional, configured in dashboard/alerts_config.json, which is NOT committed to git):
  console   always on: printed in the server window
  log       always on: saved in the database and shown on the dashboard
  telegram  a Telegram bot message to your phone (free; setup in README_DASHBOARD.md)
  email     SMTP (for example Gmail with an app password)
WhatsApp/SMS need paid third-party services and are not included.
"""
import json, smtplib, ssl, time, urllib.request
from email.message import EmailMessage
from pathlib import Path


def describe(state, isc_rel=None):
    """One sentence a caretaker can act on. Soiling includes an ESTIMATED loss from the current ratio."""
    if state == "soiling":
        loss = max(0, round((1 - (isc_rel or 1.0)) * 100)) if isc_rel else None
        extra = f" Estimated current down about {loss}% against the installation baseline." if loss is not None else ""
        return "Panel needs cleaning." + extra
    if state == "shading":
        return "Partial shading detected (a step in the I-V curve). Check for shade or an obstruction on the panels."
    if state == "series_r":
        return "Possible resistive connection fault (reduced slope near open circuit). Check connectors, terminals and wiring."
    if state == "undetermined":
        return "Output looks low but the cause cannot be determined (no usable reference cell reading)."
    if state == "healthy":
        return "Panel healthy: the curve matches the installation baseline."
    return f"State: {state}"


class Alerter:
    def __init__(self, db, config_path=None, cooldown_s=300):
        self.db, self.cooldown_s, self.cfg = db, cooldown_s, {}
        self.last_sent = {}
        if config_path and Path(config_path).exists():
            self.cfg = json.loads(Path(config_path).read_text())
            self.cooldown_s = self.cfg.get("cooldown_s", cooldown_s)

    def channels(self):
        ch = ["console", "log"]
        if self.cfg.get("telegram", {}).get("token"): ch.append("telegram")
        if self.cfg.get("email", {}).get("smtp_host"): ch.append("email")
        return ch

    def send(self, level, text, key=None, force=False):
        """key = what this alert is about (for example the state). The same key is not repeated within the cooldown."""
        now = time.time()
        if key and not force and now - self.last_sent.get(key, 0) < self.cooldown_s:
            return False
        if key: self.last_sent[key] = now
        used = ["console", "log"]
        print(f"[ALERT {level.upper()}] {text}")
        t = self.cfg.get("telegram", {})
        if t.get("token") and t.get("chat_id"):
            try:
                req = urllib.request.Request(f"https://api.telegram.org/bot{t['token']}/sendMessage",
                                             data=json.dumps({"chat_id": t["chat_id"], "text": f"IV-Sentinel: {text}"}).encode(),
                                             headers={"Content-Type": "application/json"})
                urllib.request.urlopen(req, timeout=10).read(); used.append("telegram")
            except Exception as e:
                print("telegram failed:", e)
        e = self.cfg.get("email", {})
        if e.get("smtp_host"):
            try:
                m = EmailMessage(); m["Subject"] = f"IV-Sentinel {level}"; m["From"] = e["from"]; m["To"] = e["to"]; m.set_content(text)
                with smtplib.SMTP_SSL(e["smtp_host"], e.get("smtp_port", 465), context=ssl.create_default_context(), timeout=15) as s:
                    s.login(e["user"], e["password"]); s.send_message(m)
                used.append("email")
            except Exception as ex:
                print("email failed:", ex)
        self.db.add_alert(level, text, used)
        return True
