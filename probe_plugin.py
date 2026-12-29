"""Workload for the normal Hermes plugin storage API. Never share an unlocked cursor."""
import os
import threading
import time

def register(ctx):
    from plugins.plugin_storage import plugin_db
    db = plugin_db("load-probe")
    lock = threading.Lock()
    db.execute("CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, sid TEXT, pid INTEGER, tid INTEGER, ts REAL)")
    db.commit()

    def observe(session_id="", **kwargs):
        with lock, db:
            db.execute("INSERT INTO events(sid,pid,tid,ts) VALUES(?,?,?,?)",
                       (session_id, os.getpid(), threading.get_ident(), time.time()))
            db.execute("SELECT id FROM events WHERE sid=? ORDER BY id DESC LIMIT 8", (session_id,)).fetchall()

    ctx.register_hook("pre_llm_call", observe)
    ctx.register_hook("post_llm_call", observe)
    ctx.on_unload(db.close)
