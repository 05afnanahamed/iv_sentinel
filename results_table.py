import csv
import os
from datetime import datetime

TELEMETRY_CSV = "telemetry_log.csv"
AUDIT_CSV = "audit_log.csv"
NAIVE_LOSS_THRESHOLD_PCT = 20.0


def read_real_rows(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="", encoding="utf-8") as f:
        return [r for r in csv.DictReader(f) if r.get("source", "").strip().lower() == "real"]


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def main():
    tel = read_real_rows(TELEMETRY_CSV)
    aud = read_real_rows(AUDIT_CSV)

    if not tel and not aud:
        print("NO REAL DATA FOUND (only mock/replay or empty logs).")
        print("Refusing to print contest metrics from simulated rows.")
        print("\n| Contest Metric | Value | Source |")
        print("|---|---|---|")
        print("| Measured 16-pt fwd+rev sweep time | [TBD - no real rows] | telemetry_log.csv |")
        print("| Auto-zero current offset (0000 state) | [TBD - no real rows] | telemetry_log.csv |")
        print("| Post-wipe power recovery (proven) | [TBD - no real rows] | audit_log.csv |")
        print("| False cleaning dispatches avoided | [TBD - no real rows] | telemetry_log.csv |")
        print("| MQTT messages saved vs. 30 s polling | [TBD - no real rows] | telemetry_log.csv |")
        return

    # 1. Avoided dispatches & MQTT savings from real telemetry
    avoided = 0
    prev_st = None
    ts_list = []
    for r in tel:
        st = r.get("st", "")
        gate = r.get("gate", "")
        loss = _num(r.get("loss_pct")) or 0.0
        if st != prev_st and loss >= NAIVE_LOSS_THRESHOLD_PCT and gate != "ALLOW":
            avoided += 1
        prev_st = st
        ts_str = r.get("ts", "").strip()
        if ts_str:
            try:
                ts_list.append(datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S"))
            except ValueError:
                pass

    if len(ts_list) >= 2:
        up_s = max(1.0, (max(ts_list) - min(ts_list)).total_seconds())
        expected_30s = int(up_s // 30) + 1
        actual_msgs = len(tel)
        saved_pct = max(0.0, (expected_30s - actual_msgs) * 100.0 / expected_30s)
        mqtt_val = f"{saved_pct:.1f}% ({actual_msgs} vs {expected_30s} msgs)"
    else:
        mqtt_val = "[TBD - need >=2 real rows]"

    # 2. Optional columns if firmware/logger adds sw_ms or az_ma later
    sw_vals = [_num(r.get("sw_ms")) for r in tel if _num(r.get("sw_ms")) is not None]
    az_vals = [_num(r.get("az_ma")) for r in tel if _num(r.get("az_ma")) is not None]
    sw_str = f"{sum(sw_vals)/len(sw_vals):.1f} ms (avg, n={len(sw_vals)})" if sw_vals else "[TBD - add sw_ms to UART/CSV]"
    az_str = f"{sum(az_vals)/len(az_vals):.2f} mA (avg, n={len(az_vals)})" if az_vals else "[TBD - add az_ma to UART/CSV]"

    # 3. Proven recovery % from real audit_log.csv
    verified = [r for r in aud if r.get("event") == "AUTO_CLOSE" and r.get("result") == "MAINTENANCE_VERIFIED"]
    if verified:
        recs = [_num(r.get("recovery_pct")) for r in verified if _num(r.get("recovery_pct")) is not None]
        rec_str = f"+{sum(recs)/len(recs):.1f}% avg (n={len(recs)} verified)" if recs else "[TBD]"
    else:
        rec_str = "[TBD - no real verified ticket]"

    print(f"Real rows used: telemetry={len(tel)}, audit={len(aud)}\n")
    print("| Contest Metric | Value | Source |")
    print("|---|---|---|")
    print(f"| Measured 16-pt fwd+rev sweep time | {sw_str} | telemetry_log.csv (source=real) |")
    print(f"| Auto-zero current offset (0000 state) | {az_str} | telemetry_log.csv (source=real) |")
    print(f"| Post-wipe power recovery (proven) | {rec_str} | audit_log.csv (source=real) |")
    print(f"| False cleaning dispatches avoided | {avoided} | telemetry_log.csv (source=real) |")
    print(f"| MQTT messages saved vs. 30 s polling | {mqtt_val} | telemetry_log.csv (source=real) |")


if __name__ == "__main__":
    main()