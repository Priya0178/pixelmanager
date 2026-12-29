"""One manager per shared database. Uploads remain owned by the leech bot."""
import re
import sqlite3
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

ID = re.compile(r"[A-Za-z0-9_-]{3,128}")
SOURCE = {"provider": "pixeldrain"}
FIELDS = dict(pixeldrain_id=1, name=1, size=1, sha256=1, available=1,
              verified_at=1, pixel_health=1)


def utcnow():
    return datetime.now(timezone.utc)


def connect(path, reader=False):
    db = sqlite3.connect(path, timeout=30, check_same_thread=not reader)
    db.row_factory = sqlite3.Row
    return db


class Index:
    def __init__(self, uploads, path):
        self.uploads = uploads
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.db = connect(path)
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS files(
                uid TEXT PRIMARY KEY, pid TEXT, name TEXT, size INTEGER, sha TEXT,
                available INTEGER, reason TEXT, due REAL, downloads INTEGER,
                bandwidth INTEGER, generation INTEGER);
            CREATE INDEX IF NOT EXISTS due_index ON files(due);
            CREATE INDEX IF NOT EXISTS pid_index ON files(pid);
            CREATE INDEX IF NOT EXISTS issues ON files(reason);
        """)
        self.since = None

    def sync(self, full=False):
        started = utcnow()
        query = SOURCE.copy()
        full = full or not self.since
        if not full:
            query["verified_at"] = {"$gte": self.since - timedelta(minutes=2)}
        generation = time.time_ns()
        rows = []
        for doc in self.uploads.find(query, FIELDS).batch_size(500):
            health = doc.get("pixel_health") or {}
            if health.get("version") != doc.get("verified_at") or health.get("id") != doc.get("pixeldrain_id"):
                health = {}
            pid = doc.get("pixeldrain_id", "")
            valid = (isinstance(pid, str) and ID.fullmatch(pid)
                     and isinstance(doc.get("size"), int) and doc["size"] > 0
                     and re.fullmatch("[0-9a-f]{64}", str(doc.get("sha256", ""))))
            rows.append((doc["_id"], pid if valid else "", doc.get("name", ""),
                         doc.get("size") if valid else 0, doc.get("sha256", ""),
                         int(bool(valid and doc.get("available"))),
                         health.get("reason", "") if valid else "invalid mapping",
                         health.get("due", 0) if valid else 1e15,
                         health.get("downloads", 0), health.get("bandwidth", 0), generation))
            if len(rows) == 500:
                self.store(rows)
                rows.clear()
        self.store(rows)
        if full:
            with self.db:
                self.db.execute("DELETE FROM files WHERE generation != ?", (generation,))
        self.since = started

    def store(self, rows):
        with self.db:
            self.db.executemany("INSERT OR REPLACE INTO files VALUES (?,?,?,?,?,?,?,?,?,?,?)", rows)

    def batch(self):
        return [r[0] for r in self.db.execute(
            "SELECT pid FROM files WHERE due<=? ORDER BY due LIMIT 100", (time.time(),))]

    def apply(self, ids, results, interval):
        now = time.time()
        for doc in self.uploads.find({**SOURCE, "pixeldrain_id": {"$in": ids}}, FIELDS):
            pid = doc["pixeldrain_id"]
            info = results.get(pid)
            prior = doc.get("pixel_health") or {}
            if prior.get("id") != pid or prior.get("version") != doc.get("verified_at"):
                prior = {}
            available = doc.get("available", False)
            reason = ""
            delay = interval
            if info is None:
                if prior.get("reason") == "missing once" and prior.get("due", 0) > now:
                    continue
                if prior.get("reason") in ("missing once", "not found"):
                    reason, available = "not found", False
                else:
                    reason, delay = "missing once", 600
            elif info.get("size") != doc.get("size") or info.get("hash_sha256") != doc.get("sha256"):
                reason, available = "size or hash mismatch", False
            elif info.get("abuse_type") or info.get("availability") == "unavailable_for_legal_reasons":
                reason, available = "blocked", False
            elif info.get("availability") or info.get("can_download") is False:
                # CAPTCHA and IP restrictions can be specific to this VPS.
                reason = "restricted on checker"
            else:
                available = True
            stats = info or prior
            health = dict(id=pid, version=doc.get("verified_at"), checked_at=utcnow(),
                          due=now + delay, reason=reason, downloads=stats.get("downloads", 0),
                          bandwidth=stats.get("bandwidth_used", stats.get("bandwidth", 0)))
            guard = {"_id": doc["_id"], "pixeldrain_id": pid, "provider": "pixeldrain",
                     "verified_at": doc.get("verified_at"), "sha256": doc.get("sha256")}
            update = {"pixel_health": health, "available": available}
            if self.uploads.update_one(guard, {"$set": update}).matched_count:
                with self.db:
                    self.db.execute("""UPDATE files SET available=?,reason=?,due=?,downloads=?,bandwidth=?
                        WHERE uid=? AND pid=? AND sha=?""",
                        (available, reason, health["due"], health["downloads"], health["bandwidth"],
                         doc["_id"], pid, doc.get("sha256")))
        # Removed and replaced rows will be reconciled during sync.
        with self.db:
            self.db.executemany("UPDATE files SET due=? WHERE pid=? AND due<=?",
                                [(now+600, pid, now) for pid in ids])


def parse_info(ids, status, body):
    if status == 404 and isinstance(body, dict) and body.get("value") == "not_found":
        return {}
    if status != 200:
        raise ValueError("metadata unavailable")
    rows = body if isinstance(body, list) else [body]
    if not rows:
        raise ValueError("empty result")
    out = {}
    for row in rows:
        if (not isinstance(row, dict) or row.get("id") not in ids
                or row.get("success") is False or not isinstance(row.get("size"), int)
                or not re.fullmatch("[0-9a-f]{64}", str(row.get("hash_sha256", "")))):
            raise ValueError("bad metadata")
        out[row["id"]] = row
    return out


def report(db, command):
    parts = command.split()
    cmd = parts[0].split("@")[0] if parts else ""
    if cmd == "/status":
        total, ok, due, issues = db.execute("""SELECT count(*),sum(available),
            sum(due<=?),sum(reason!='') FROM files""", (time.time(),)).fetchone()
        return (f"Pixeldrain · {total:,} mappings\nAvailable {ok or 0:,} · Unavailable {total-(ok or 0):,}"
                f"\nChecks due {due or 0:,} · Issues {issues or 0:,}")
    if cmd == "/stats":
        count, size, downloads, bandwidth = db.execute("""SELECT count(*),sum(bytes),sum(d),sum(b)
            FROM (SELECT max(size) bytes,max(downloads) d,max(bandwidth) b
            FROM files WHERE pid!='' AND available=1 GROUP BY pid)""").fetchone()
        return (f"Available Pixeldrain IDs {count:,}\nSize {(size or 0)/2**30:.2f} GiB"
                f"\nDownloads {downloads or 0:,} · Transfer {(bandwidth or 0)/2**30:.2f} GiB")
    if cmd == "/issues":
        page = int(parts[1]) if len(parts)>1 and re.fullmatch("[1-9][0-9]{0,6}",parts[1]) else 1
        rows = db.execute("""SELECT name,uid,reason FROM files WHERE reason!=''
            ORDER BY uid LIMIT 10 OFFSET ?""", ((page-1)*10,)).fetchall()
        return "\n\n".join(f"{r['name'][:90]} · {r['reason']}\n{r['uid']}" for r in rows) or "No issues on this page."
    if cmd == "/lookup" and len(parts)==2:
        row = db.execute("SELECT * FROM files WHERE uid=?", (parts[1],)).fetchone()
        if not row:
            return "Mapping not found."
        link = "https://pixeldrain.com/u/"+row["pid"] if row["available"] else "Unavailable"
        return f"{row['name'][:255]}\n{row['uid']}\n{link}\n{row['reason']}"
    return "/status · /stats · /issues [page]\n/lookup TELEGRAM_UNIQUE_ID\n/check · /sync"
