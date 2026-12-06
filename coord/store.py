"""SQLite-backed FIFO ticket queue shared by all coord processes. No daemon."""
import hashlib
import os
import sqlite3
import time
from pathlib import Path

from . import notify, procs

SCHEMA = """
CREATE TABLE IF NOT EXISTS resources(name TEXT PRIMARY KEY, capacity INTEGER NOT NULL DEFAULT 1);
CREATE TABLE IF NOT EXISTS tickets(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  resource TEXT NOT NULL,
  holder TEXT,
  pid INTEGER,
  pid_start INTEGER,
  note TEXT,
  state TEXT NOT NULL,          -- waiting | held | watching
  enqueued_at REAL NOT NULL,
  acquired_at REAL,
  heartbeat_at REAL NOT NULL,
  lease_s REAL
);
CREATE INDEX IF NOT EXISTS tickets_res ON tickets(resource, state, id);
"""


def db_path():
    env = os.environ.get("COORD_DB")
    if env:
        return Path(env)
    base = os.environ.get("LOCALAPPDATA") or os.path.join(Path.home(), ".local", "state")
    return Path(base) / "coord" / "coord.db"


class Store:
    def __init__(self, path=None):
        self.path = Path(path or db_path())
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.id = hashlib.sha1(str(self.path.resolve()).lower().encode()).hexdigest()[:10]
        self.con = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        self.con.row_factory = sqlite3.Row
        self.con.execute("PRAGMA journal_mode=WAL")
        self.con.executescript(SCHEMA)

    # -- transactions -------------------------------------------------------
    def _tx(self, fn):
        self.con.execute("BEGIN IMMEDIATE")
        try:
            out, wake = fn(self.con)
            self.con.execute("COMMIT")
        except BaseException:
            self.con.execute("ROLLBACK")
            raise
        for res in wake:
            self._wake(res)
        return out

    def _wake(self, res):
        ids = [r[0] for r in self.con.execute(
            "SELECT id FROM tickets WHERE resource=? AND state IN ('waiting','watching')", (res,))]
        notify.signal(self.id, ids)

    @staticmethod
    def _ensure(con, res):
        con.execute("INSERT OR IGNORE INTO resources(name) VALUES(?)", (res,))
        return con.execute("SELECT capacity FROM resources WHERE name=?", (res,)).fetchone()[0]

    @staticmethod
    def _stale(row, now):
        if row["lease_s"] and row["heartbeat_at"] + row["lease_s"] < now:
            return "lease expired"
        if not procs.alive(row["pid"], row["pid_start"]):
            return "process gone"
        return None

    def _reap(self, con):
        now = time.time()
        wake = set()
        for row in con.execute("SELECT * FROM tickets").fetchall():
            if self._stale(row, now):
                con.execute("DELETE FROM tickets WHERE id=?", (row["id"],))
                wake.add(row["resource"])
        return wake

    # -- operations ---------------------------------------------------------
    def enqueue(self, res, pid, holder=None, note=None, lease=None, state="waiting"):
        def fn(con):
            wake = self._reap(con)
            self._ensure(con, res)
            now = time.time()
            cur = con.execute(
                "INSERT INTO tickets(resource,holder,pid,pid_start,note,state,enqueued_at,heartbeat_at,lease_s)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (res, holder, pid, procs.start_time(pid) if pid else None, note, state, now, now, lease))
            return cur.lastrowid, wake
        return self._tx(fn)

    def try_grant(self, ticket):
        """Grant if this ticket is within capacity in FIFO order. Returns 'held', 'waiting' or None (gone)."""
        def fn(con):
            wake = self._reap(con)
            row = con.execute("SELECT * FROM tickets WHERE id=?", (ticket,)).fetchone()
            if row is None:
                return None, wake
            if row["state"] == "held":
                return "held", wake
            cap = self._ensure(con, row["resource"])
            held = con.execute("SELECT COUNT(*) FROM tickets WHERE resource=? AND state='held'",
                               (row["resource"],)).fetchone()[0]
            ahead = con.execute("SELECT COUNT(*) FROM tickets WHERE resource=? AND state='waiting' AND id<?",
                                (row["resource"], ticket)).fetchone()[0]
            if held + ahead < cap:
                now = time.time()
                con.execute("UPDATE tickets SET state='held', acquired_at=?, heartbeat_at=? WHERE id=?",
                            (now, now, ticket))
                return "held", wake
            return "waiting", wake
        return self._tx(fn)

    def is_free(self, res):
        def fn(con):
            wake = self._reap(con)
            cap = self._ensure(con, res)
            held = con.execute("SELECT COUNT(*) FROM tickets WHERE resource=? AND state='held'", (res,)).fetchone()[0]
            return held < cap, wake
        return self._tx(fn)

    def remove(self, ticket):
        def fn(con):
            row = con.execute("SELECT resource FROM tickets WHERE id=?", (ticket,)).fetchone()
            if row is None:
                return False, set()
            con.execute("DELETE FROM tickets WHERE id=?", (ticket,))
            return True, {row[0]}
        return self._tx(fn)

    def held_by(self, res, pid):
        return [r[0] for r in self.con.execute(
            "SELECT id FROM tickets WHERE resource=? AND state='held' AND pid=? ORDER BY id", (res, pid))]

    def heartbeat(self, ticket):
        def fn(con):
            n = con.execute("UPDATE tickets SET heartbeat_at=? WHERE id=?", (time.time(), ticket)).rowcount
            return n == 1, set()
        return self._tx(fn)

    def set_capacity(self, res, n):
        def fn(con):
            self._ensure(con, res)
            con.execute("UPDATE resources SET capacity=? WHERE name=?", (n, res))
            return None, {res}
        return self._tx(fn)

    def snapshot(self, res=None):
        """Read-only view; nothing is reaped. Stale tickets are flagged instead."""
        now = time.time()
        q = "SELECT name, capacity FROM resources" + (" WHERE name=?" if res else "") + " ORDER BY name"
        out = []
        for r in self.con.execute(q, (res,) if res else ()).fetchall():
            tickets = self.con.execute(
                "SELECT * FROM tickets WHERE resource=? AND state IN ('held','waiting')"
                " ORDER BY CASE state WHEN 'held' THEN 0 ELSE 1 END, id", (r["name"],)).fetchall()
            held, queue = [], []
            for t in tickets:
                d = {
                    "ticket": t["id"], "holder": t["holder"], "pid": t["pid"], "note": t["note"],
                    "since": t["acquired_at"] if t["state"] == "held" else t["enqueued_at"],
                    "age_s": round(now - (t["acquired_at"] or t["enqueued_at"]), 1),
                    "stale": self._stale(t, now),
                }
                (held if t["state"] == "held" else queue).append(d)
            out.append({"resource": r["name"], "capacity": r["capacity"], "held": held, "queue": queue})
        return out
