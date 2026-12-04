"""DOOMHOART - community ratings server (maps and mods).

Python standard library only: one file, SQLite database. Made for Railway (a volume mounted on /data keeps
the votes across restarts), runs the same on any PC: `python server.py` then http://localhost:8080/health

A file is identified by its key: lowercase file name + ":" + size in bytes (the same WAD has the same key on
every PC). Each launcher has a random id (voter); one vote per voter per file, which can be changed.

API (JSON):
  GET  /health                         -> {"ok": true, "files": n, "votes": n}
  POST /api/summary {"keys": [...]}    -> {"ratings": {key: {"avg": 4.3, "n": 12}}}   (max 3000 keys)
  GET  /api/file?key=...&voter=...     -> {"key", "name", "avg", "n", "hist": [n1..n5], "mine": {...}|null,
                                           "comments": [{"player", "stars", "comment", "date"}]}
  POST /api/vote {"key", "name", "kind", "game", "voter", "player", "stars": 1-5, "comment"}
                                       -> the same as /api/file
  POST /api/unvote {"key", "voter"}    -> the same as /api/file
  GET  /api/top?kind=wad|mod&limit=50  -> {"items": [{"key", "name", "kind", "game", "avg", "n"}]}
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

DB_PATH = os.environ.get("DB_PATH") or ("/data/voti.db" if os.path.isdir("/data") else "voti.db")
PORT = int(os.environ.get("PORT", "8080"))
MAX_BODY = 64 * 1024
KEY_RE = re.compile(r"^[^\x00-\x1f]{1,200}:\d{1,12}$")
VOTER_RE = re.compile(r"^[A-Za-z0-9_-]{16,64}$")
RATE = {}            # ip -> [timestamps] of votes, to slow down abuse
RATE_LOCK = threading.Lock()
VOTES_PER_MINUTE = 30

_local = threading.local()


def db() -> sqlite3.Connection:
    c = getattr(_local, "c", None)
    if c is None:
        c = sqlite3.connect(DB_PATH, timeout=10)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA journal_mode=WAL")
        _local.c = c
    return c


def init_db():
    d = os.path.dirname(os.path.abspath(DB_PATH))
    os.makedirs(d, exist_ok=True)
    c = db()
    c.executescript("""
    CREATE TABLE IF NOT EXISTS files (key TEXT PRIMARY KEY, name TEXT, kind TEXT, game TEXT, first_seen REAL);
    CREATE TABLE IF NOT EXISTS votes (
        key TEXT NOT NULL, voter TEXT NOT NULL, player TEXT, stars INTEGER NOT NULL, comment TEXT,
        created REAL, updated REAL, ip TEXT, PRIMARY KEY (key, voter));
    CREATE INDEX IF NOT EXISTS votes_key ON votes(key);
    """)
    c.commit()


def clean(s, n) -> str:
    s = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]", "", str(s or "")).strip()
    return s[:n]


def file_info(key: str, voter: str = "") -> dict:
    c = db()
    f = c.execute("SELECT name, kind, game FROM files WHERE key=?", (key,)).fetchone()
    rows = c.execute("SELECT voter, player, stars, comment, updated FROM votes WHERE key=? ORDER BY updated DESC",
                     (key,)).fetchall()
    hist = [0] * 5
    for r in rows:
        hist[r["stars"] - 1] += 1
    n = len(rows)
    mine = next(({"stars": r["stars"], "comment": r["comment"] or ""} for r in rows if voter and r["voter"] == voter), None)
    comments = [{"player": r["player"] or "Marine", "stars": r["stars"], "comment": r["comment"],
                 "date": time.strftime("%Y-%m-%d", time.gmtime(r["updated"] or 0)), "mine": bool(voter and r["voter"] == voter)}
                for r in rows if r["comment"]][:100]
    return {"key": key, "name": f["name"] if f else key.rsplit(":", 1)[0], "kind": f["kind"] if f else "",
            "game": f["game"] if f else "", "n": n, "avg": round(sum((i + 1) * h for i, h in enumerate(hist)) / n, 2) if n else 0,
            "hist": hist, "mine": mine, "comments": comments}


def summary(keys: list) -> dict:
    out = {}
    keys = [k for k in keys if isinstance(k, str) and KEY_RE.match(k)][:3000]
    c = db()
    for i in range(0, len(keys), 500):
        part = keys[i:i + 500]
        q = f"SELECT key, AVG(stars) a, COUNT(*) n FROM votes WHERE key IN ({','.join('?' * len(part))}) GROUP BY key"
        for r in c.execute(q, part):
            out[r["key"]] = {"avg": round(r["a"], 2), "n": r["n"]}
    return out


def too_fast(ip: str) -> bool:
    now = time.time()
    with RATE_LOCK:
        lst = [t for t in RATE.get(ip, []) if now - t < 60]
        if len(lst) >= VOTES_PER_MINUTE:
            RATE[ip] = lst
            return True
        lst.append(now)
        RATE[ip] = lst
        return False


class Handler(BaseHTTPRequestHandler):
    server_version = "DOOMHOART-voti/1"

    def log_message(self, fmt, *args):  # one short line per request
        print("%s %s" % (self.address_string(), fmt % args), flush=True)

    def _ip(self) -> str:
        fwd = self.headers.get("X-Forwarded-For", "")
        return (fwd.split(",")[0].strip() if fwd else self.client_address[0])[:64]

    def _send(self, code: int, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _body(self) -> dict:
        n = int(self.headers.get("Content-Length") or 0)
        if n <= 0 or n > MAX_BODY:
            raise ValueError("richiesta vuota o troppo grande")
        d = json.loads(self.rfile.read(n).decode("utf-8"))
        if not isinstance(d, dict):
            raise ValueError("JSON non valido")
        return d

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self):
        u = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        try:
            if u.path in ("/", "/health"):
                c = db()
                return self._send(200, {"ok": True, "service": "DOOMHOART voti",
                                        "files": c.execute("SELECT COUNT(DISTINCT key) FROM votes").fetchone()[0],
                                        "votes": c.execute("SELECT COUNT(*) FROM votes").fetchone()[0]})
            if u.path == "/api/file":
                key = q.get("key", "")
                if not KEY_RE.match(key):
                    return self._send(400, {"error": "chiave non valida"})
                voter = q.get("voter", "")
                return self._send(200, file_info(key, voter if VOTER_RE.match(voter) else ""))
            if u.path == "/api/top":
                kind = q.get("kind", "")
                lim = max(1, min(200, int(q.get("limit", "50") or 50)))
                minv = max(1, min(50, int(q.get("min", "2") or 2)))
                rows = db().execute(
                    "SELECT v.key, f.name, f.kind, f.game, AVG(v.stars) a, COUNT(*) n FROM votes v LEFT JOIN files f ON f.key=v.key "
                    "WHERE (?='' OR f.kind=?) GROUP BY v.key HAVING n>=? ORDER BY a DESC, n DESC LIMIT ?",
                    (kind, kind, minv, lim)).fetchall()
                return self._send(200, {"items": [{"key": r["key"], "name": r["name"], "kind": r["kind"], "game": r["game"],
                                                   "avg": round(r["a"], 2), "n": r["n"]} for r in rows]})
            return self._send(404, {"error": "non trovato"})
        except Exception as e:
            return self._send(500, {"error": str(e)[:200]})

    def do_POST(self):
        u = urlparse(self.path)
        try:
            d = self._body()
        except Exception as e:
            return self._send(400, {"error": str(e)[:200]})
        try:
            if u.path == "/api/summary":
                keys = d.get("keys") or []
                if not isinstance(keys, list):
                    return self._send(400, {"error": "keys deve essere una lista"})
                return self._send(200, {"ratings": summary(keys)})
            if u.path in ("/api/vote", "/api/unvote"):
                key, voter = str(d.get("key", "")), str(d.get("voter", ""))
                if not KEY_RE.match(key) or not VOTER_RE.match(voter):
                    return self._send(400, {"error": "file o votante non valido"})
                if too_fast(self._ip()):
                    return self._send(429, {"error": "troppi voti in poco tempo: riprova tra un minuto"})
                c = db()
                if u.path == "/api/unvote":
                    c.execute("DELETE FROM votes WHERE key=? AND voter=?", (key, voter))
                    c.commit()
                    return self._send(200, file_info(key, voter))
                try:
                    stars = int(d.get("stars"))
                except (TypeError, ValueError):
                    stars = 0
                if not 1 <= stars <= 5:
                    return self._send(400, {"error": "le stelle vanno da 1 a 5"})
                now = time.time()
                c.execute("INSERT INTO files(key, name, kind, game, first_seen) VALUES(?,?,?,?,?) "
                          "ON CONFLICT(key) DO UPDATE SET kind=COALESCE(NULLIF(excluded.kind,''), files.kind), "
                          "game=COALESCE(NULLIF(excluded.game,''), files.game)",
                          (key, clean(d.get("name"), 120) or key.rsplit(":", 1)[0], clean(d.get("kind"), 20),
                           clean(d.get("game"), 20), now))
                c.execute("INSERT INTO votes(key, voter, player, stars, comment, created, updated, ip) VALUES(?,?,?,?,?,?,?,?) "
                          "ON CONFLICT(key, voter) DO UPDATE SET player=excluded.player, stars=excluded.stars, "
                          "comment=excluded.comment, updated=excluded.updated, ip=excluded.ip",
                          (key, voter, clean(d.get("player"), 32) or "Marine", stars, clean(d.get("comment"), 500),
                           now, now, self._ip()))
                c.commit()
                return self._send(200, file_info(key, voter))
            return self._send(404, {"error": "non trovato"})
        except Exception as e:
            return self._send(500, {"error": str(e)[:200]})


def main():
    init_db()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"DOOMHOART voti: porta {PORT}, database {DB_PATH}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
