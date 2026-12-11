"""SQLite work queue with expiring leases, retries and idempotent submission."""
import argparse
from contextlib import closing
import hashlib
import json
import math
import sqlite3
import time
from uuid import uuid4


class Queue:
    def __init__(self, path, clock=time.time):
        self.path = path
        self.clock = clock
        with closing(self.connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS jobs (
                    id INTEGER PRIMARY KEY, key TEXT UNIQUE NOT NULL,
                    text TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'queued',
                    attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
                    run_at REAL NOT NULL, lease_until REAL, token TEXT,
                    result TEXT, error TEXT
                );
                CREATE INDEX IF NOT EXISTS queue_ready ON jobs(status, run_at, id);
            """)

    def connect(self):
        db = sqlite3.connect(self.path)
        db.row_factory = sqlite3.Row
        return db

    def submit(self, key, text, max_attempts=3):
        if not key.strip() or not 1 <= max_attempts <= 20:
            raise ValueError("Use a non-empty key and between 1 and 20 attempts.")
        with closing(self.connect()) as db, db:
            db.execute(
                """INSERT INTO jobs(key, text, max_attempts, run_at)
                   VALUES (?, ?, ?, ?) ON CONFLICT(key) DO NOTHING""",
                (key, text, max_attempts, self.clock()),
            )
            row = db.execute("SELECT id, text, max_attempts FROM jobs WHERE key=?", (key,)).fetchone()
            if row["text"] != text or row["max_attempts"] != max_attempts:
                raise ValueError("This key already belongs to a different submission.")
            return row["id"]

    def claim(self, seconds=30):
        if not math.isfinite(seconds) or seconds <= 0:
            raise ValueError("Lease duration must be positive and finite.")
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            db.execute("""
                UPDATE jobs SET status=CASE WHEN attempts>=max_attempts THEN 'failed' ELSE 'queued' END,
                    run_at=?, token=NULL, lease_until=NULL, error='Worker lease expired'
                WHERE status='running' AND lease_until<=?
            """, (now, now))
            row = db.execute("""
                UPDATE jobs SET status='running', attempts=attempts+1, token=?, lease_until=?
                WHERE id=(SELECT id FROM jobs WHERE status='queued' AND run_at<=?
                          ORDER BY run_at,id LIMIT 1)
                RETURNING id,text,attempts,token
            """, (uuid4().hex, now + seconds, now)).fetchone()
            return dict(row) if row else None

    def complete(self, job, result=None, error=None):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            delay = min(300, 2 ** job["attempts"])
            return db.execute("""
                UPDATE jobs SET
                    status=CASE WHEN ? IS NULL THEN 'done'
                        WHEN attempts>=max_attempts THEN 'failed' ELSE 'queued' END,
                    run_at=?, result=?, error=?, token=NULL, lease_until=NULL
                WHERE id=? AND token=? AND status='running' AND lease_until>?
            """, (error, now + delay, result, error, job["id"], job["token"], now)).rowcount == 1

    def list(self):
        with closing(self.connect()) as db:
            return [dict(row) for row in db.execute(
                "SELECT id,key,status,attempts,max_attempts,result,error FROM jobs ORDER BY id"
            )]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", default="queue.sqlite3")
    commands = parser.add_subparsers(dest="command", required=True)
    submit = commands.add_parser("submit")
    submit.add_argument("key")
    submit.add_argument("text")
    submit.add_argument("--attempts", type=int, default=3)
    worker = commands.add_parser("work")
    worker.add_argument("--once", action="store_true")
    commands.add_parser("list")
    args = parser.parse_args()
    queue = Queue(args.database)
    try:
        if args.command == "submit":
            print(queue.submit(args.key, args.text, args.attempts))
        elif args.command == "list":
            print(json.dumps(queue.list(), indent=2))
        else:
            while True:
                job = queue.claim()
                if job:
                    try:
                        digest = hashlib.sha256(job["text"].encode("utf-8")).hexdigest()
                    except UnicodeError as error:
                        queue.complete(job, error=str(error))
                    else:
                        queue.complete(job, result=digest)
                if args.once:
                    break
                if job is None:
                    time.sleep(0.25)
    except ValueError as error:
        parser.error(str(error))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
