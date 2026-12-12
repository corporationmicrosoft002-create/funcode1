from contextlib import contextmanager
import json
import sqlite3
from pathlib import Path
from time import time


SCHEMA = (
    """CREATE TABLE IF NOT EXISTS matches (
        id TEXT PRIMARY KEY, starts BIGINT NOT NULL, status TEXT NOT NULL, data TEXT NOT NULL
    )""",
    "CREATE INDEX IF NOT EXISTS matches_starts ON matches(starts)",
    """CREATE TABLE IF NOT EXISTS chats (
        id TEXT PRIMARY KEY, zone TEXT NOT NULL, minutes INTEGER NOT NULL DEFAULT 60,
        digest INTEGER NOT NULL DEFAULT 0
    )""",
    """CREATE TABLE IF NOT EXISTS subscriptions (
        chat TEXT NOT NULL, kind TEXT NOT NULL, subject TEXT NOT NULL, since BIGINT NOT NULL,
        PRIMARY KEY (chat, kind, subject)
    )""",
    """CREATE TABLE IF NOT EXISTS events (
        match_id TEXT NOT NULL, position INTEGER NOT NULL, happened BIGINT NOT NULL,
        text TEXT NOT NULL, PRIMARY KEY (match_id, position)
    )""",
    """CREATE TABLE IF NOT EXISTS sent (
        chat TEXT NOT NULL, key TEXT NOT NULL, sent_at BIGINT NOT NULL,
        PRIMARY KEY (chat, key)
    )""",
    """CREATE TABLE IF NOT EXISTS blocked (
        chat TEXT PRIMARY KEY
    )""",
    """CREATE TABLE IF NOT EXISTS round_states (
        game TEXT PRIMARY KEY, data TEXT NOT NULL, updated BIGINT NOT NULL DEFAULT 0
    )""",
    """CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY, value TEXT NOT NULL
    )""",
)


class WorkerAlreadyRunning(RuntimeError):
    pass


class Database:
    def __init__(self, url, path, *, own_source_only=False):
        self.postgres = bool(url)
        self.url = url
        self.path = path
        self.match_scope = " AND substr(id, 1, 2)='o-'" if own_source_only else ""
        self.in_transaction = False
        self.connection = self.connect()
        if self.postgres:
            self.acquire_worker_lock()
        for statement in SCHEMA:
            self.run(statement)
        identity = "BIGSERIAL PRIMARY KEY" if self.postgres else "INTEGER PRIMARY KEY AUTOINCREMENT"
        self.run(f"""CREATE TABLE IF NOT EXISTS match_events (
            cursor {identity}, match_id TEXT NOT NULL, position INTEGER NOT NULL,
            happened BIGINT NOT NULL, text TEXT NOT NULL, payload TEXT,
            UNIQUE (match_id, position)
        )""")
        self.run("CREATE INDEX IF NOT EXISTS match_events_cursor ON match_events(match_id, cursor)")
        self.run("INSERT INTO match_events (match_id, position, happened, text) "
                 "SELECT match_id, position, happened, text FROM events "
                 "WHERE NOT EXISTS (SELECT 1 FROM match_events m "
                 "WHERE m.match_id=events.match_id AND m.position=events.position) "
                 "ORDER BY happened, match_id, position ON CONFLICT DO NOTHING")

    def connect(self):
        if self.postgres:
            import psycopg

            return psycopg.connect(self.url, autocommit=True, connect_timeout=5)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.path, isolation_level=None)
        connection.execute("PRAGMA journal_mode=WAL")
        return connection

    def acquire_worker_lock(self):
        if not self.connection.execute("SELECT pg_try_advisory_lock(3127935217551)").fetchone()[0]:
            self.connection.close()
            raise WorkerAlreadyRunning("В этой базе уже запущен экземпляр бота.")

    def run(self, statement, *args):
        if not self.postgres:
            return self.connection.execute(statement, args)
        statement = statement.replace("?", "%s")
        import psycopg

        try:
            return self.connection.execute(statement, args)
        except (psycopg.OperationalError, psycopg.InterfaceError):
            if self.in_transaction:
                raise
            self.reconnect()
            return self.connection.execute(statement, args)

    def reconnect(self):
        self.connection.close()
        self.connection = self.connect()
        self.acquire_worker_lock()

    @contextmanager
    def atomic(self):
        if self.postgres:
            self.in_transaction = True
            try:
                with self.connection.transaction():
                    yield
            finally:
                self.in_transaction = False
            return
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.connection.commit()
        except BaseException:
            self.connection.rollback()
            raise

    def match(self, match_id):
        row = self.run("SELECT data FROM matches WHERE id=?" + self.match_scope, match_id).fetchone()
        return json.loads(row[0]) if row else None

    def matches(self, start, end):
        return [json.loads(row[0]) for row in self.run(
            "SELECT data FROM matches WHERE starts>=? AND starts<?" + self.match_scope + " ORDER BY starts, id",
            start, end
        )]

    def save_match(self, match):
        self.run(
            "INSERT INTO matches VALUES (?, ?, ?, ?) ON CONFLICT (id) DO UPDATE "
            "SET starts=excluded.starts, status=excluded.status, data=excluded.data",
            match["id"], match["starts"], match["status"], json.dumps(match),
        )

    def chat(self, chat, default_zone):
        self.run("INSERT INTO chats (id, zone) VALUES (?, ?) ON CONFLICT DO NOTHING", chat, default_zone)
        return self.run("SELECT zone, minutes, digest FROM chats WHERE id=?", chat).fetchone()

    def subscribe(self, chat, kind, subject, now):
        self.run("INSERT INTO subscriptions VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING",
                 chat, kind, subject, now)

    def unsubscribe(self, chat, kind, subject):
        self.run("DELETE FROM subscriptions WHERE chat=? AND kind=? AND subject=?", chat, kind, subject)

    def subscriptions(self, chat):
        return self.run(
            "SELECT kind, subject FROM subscriptions WHERE chat=? ORDER BY kind, subject", chat
        ).fetchall()

    def event(self, match_id, position, happened, message, payload):
        self.run("INSERT INTO match_events (match_id, position, happened, text, payload) VALUES (?, ?, ?, ?, ?) "
                 "ON CONFLICT (match_id, position) DO UPDATE SET payload=excluded.payload "
                 "WHERE match_events.payload IS NULL",
                 match_id, position, happened, message, json.dumps(payload))

    def event_feed(self, match_id, after, limit):
        return self.run("SELECT cursor, position, happened, text, payload FROM match_events "
                        "WHERE match_id=? AND cursor>? ORDER BY cursor LIMIT ?",
                        match_id, after, limit).fetchall()

    def sent(self, chat, key):
        return self.run("SELECT 1 FROM sent WHERE chat=? AND key=?", chat, key).fetchone() is not None

    def mark_sent(self, chat, key, now):
        self.run("INSERT INTO sent VALUES (?, ?, ?) ON CONFLICT DO NOTHING", chat, key, now)

    def get_meta(self, key):
        row = self.run("SELECT value FROM meta WHERE key=?", key).fetchone()
        return row[0] if row else None

    def set_meta(self, key, value):
        self.run("INSERT INTO meta VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value=excluded.value",
                 key, str(value))

    def round_state(self, game):
        row = self.run("SELECT data FROM round_states WHERE game=?", game).fetchone()
        return json.loads(row[0]) if row else {}

    def save_round_state(self, game, state):
        self.run("INSERT INTO round_states VALUES (?, ?, ?) ON CONFLICT (game) DO UPDATE "
                 "SET data=excluded.data, updated=excluded.updated", game, json.dumps(state), int(time()))

    def prune(self, now):
        cutoff = now - 7 * 86400
        history = now - 90 * 86400
        self.run("DELETE FROM sent WHERE sent_at<?", cutoff)
        self.run("DELETE FROM events WHERE happened<?", cutoff)
        self.run("DELETE FROM match_events WHERE happened<?", history)
        self.run("DELETE FROM round_states WHERE updated<?", history)
        self.run("DELETE FROM subscriptions WHERE kind IN ('rounds', 'remind') AND subject IN "
                 "(SELECT id FROM matches WHERE starts<?)", cutoff)
        self.run("DELETE FROM matches WHERE starts<?", history)
