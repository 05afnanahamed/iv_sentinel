"""db.py - the database (SQLite, one file, no server needed). Stores what the board reported and what we alerted."""
import json, sqlite3, threading, time

SCHEMA = """
CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, ts REAL, topic TEXT, state TEXT, kind TEXT, seq INTEGER,
    isc_rel REAL, ff_rel REAL, knees INTEGER, payload TEXT, source TEXT);
CREATE TABLE IF NOT EXISTS sweeps(id INTEGER PRIMARY KEY, ts REAL, label_true TEXT, light TEXT, setup TEXT, label_board TEXT,
    Voc REAL, Isc REAL, Pmax REAL, FF REAL, knees INTEGER, isc_ratio REAL, v_json TEXT, i_json TEXT, source TEXT);
CREATE TABLE IF NOT EXISTS alerts(id INTEGER PRIMARY KEY, ts REAL, level TEXT, text TEXT, channels TEXT);
"""


class DB:
    def __init__(self, path):
        self.lock = threading.Lock()
        self.c = sqlite3.connect(str(path), check_same_thread=False)
        self.c.row_factory = sqlite3.Row
        with self.lock:
            self.c.executescript(SCHEMA); self.c.commit()

    def _q(self, sql, args=()):
        with self.lock:
            return [dict(r) for r in self.c.execute(sql, args).fetchall()]

    def _x(self, sql, args=()):
        with self.lock:
            cur = self.c.execute(sql, args); self.c.commit(); return cur.lastrowid

    # ---- events (status messages from the board) ----
    def add_event(self, topic, payload_text, source="real", ts=None):
        try: j = json.loads(payload_text)
        except ValueError: j = {}
        return self._x("INSERT INTO events(ts,topic,state,kind,seq,isc_rel,ff_rel,knees,payload,source) VALUES(?,?,?,?,?,?,?,?,?,?)",
                       (ts or time.time(), topic, j.get("state", ""), j.get("kind", ""), j.get("seq"),
                        (j.get("isc_rel_x1000") or 0) / 1000.0, (j.get("ff_rel_x1000") or 0) / 1000.0, j.get("knees"),
                        payload_text, source))

    def events(self, limit=50): return self._q("SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,))
    def latest_event(self):
        r = self._q("SELECT * FROM events ORDER BY id DESC LIMIT 1"); return r[0] if r else None
    def count_events(self, since_ts=0): return self._q("SELECT COUNT(*) n FROM events WHERE ts>=?", (since_ts,))[0]["n"]
    def first_event_ts(self):
        r = self._q("SELECT MIN(ts) t FROM events"); return r[0]["t"] if r and r[0]["t"] else None

    # ---- sweeps (curves) ----
    def add_sweep(self, d):
        return self._x("INSERT INTO sweeps(ts,label_true,light,setup,label_board,Voc,Isc,Pmax,FF,knees,isc_ratio,v_json,i_json,source) "
                       "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                       (d.get("ts", time.time()), d.get("label_true", ""), d.get("light", ""), d.get("setup", ""), d.get("label_board", ""),
                        d.get("Voc"), d.get("Isc"), d.get("Pmax"), d.get("FF"), d.get("knees"), d.get("isc_ratio"),
                        json.dumps(d["v"]), json.dumps(d["i"]), d.get("source", "real")))

    def latest_sweep(self):
        r = self._q("SELECT * FROM sweeps ORDER BY id DESC LIMIT 1"); return r[0] if r else None
    def sweeps(self, limit=20):
        return self._q("SELECT id,ts,label_true,light,setup,label_board,Voc,Isc,Pmax,FF,knees,isc_ratio,source FROM sweeps ORDER BY id DESC LIMIT ?", (limit,))

    # ---- alerts ----
    def add_alert(self, level, text, channels):
        return self._x("INSERT INTO alerts(ts,level,text,channels) VALUES(?,?,?,?)", (time.time(), level, text, ",".join(channels)))
    def alerts(self, limit=30): return self._q("SELECT * FROM alerts ORDER BY id DESC LIMIT ?", (limit,))
