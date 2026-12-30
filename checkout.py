"""Observe shutdown just before the first read checkout, including an open-owner control."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gc
import json
import os
import platform
import sqlite3
import sys
import tempfile
import threading
import time
import weakref

out = Path(sys.argv[1])
out.mkdir(parents=True, exist_ok=True)
sandbox = tempfile.TemporaryDirectory(prefix="watch-before-")
root = Path(sandbox.name)
os.environ.update(HOME=str(root), USERPROFILE=str(root), HERMES_HOME=str(root),
                  HERMES_RUNTIME_DIR=str(root / "runtime"), HERMES_DISABLE_LAZY_INSTALLS="1")
sys.path.insert(0, str(Path.cwd()))
from persistence_assembly import open_persistence, profile_scope
from tests.tui_gateway.test_change_watcher_groups import _room_service, _room
from tui_gateway import server
from tui_gateway.hosted_room_service import live_room_services

def emit(event, **data):
    row = json.dumps(dict(event=event, ts=time.time(), pid=os.getpid(), **data))
    with (out / "events.jsonl").open("a", encoding="utf8") as f:
        print(row, file=f)
    print(row, flush=True)

def trial(pool, index, close):
    home = root / f"case-{index}"
    home.mkdir()
    scope = profile_scope(home=home)
    server._hermes_home = str(home)
    server._served_profile_homes = set()
    old = open_persistence(scope, eager=True)
    _room(old, "sample")
    service = _room_service(old)
    held = threading.Event()
    resume = threading.Event()
    state = {"close":close, "index":index, "reopens":0, "caught_closed_backend":False}
    ref = weakref.ref(old._bound_store().holder())

    def hook(frame, event, arg):
        if event == "exception" and frame.f_code.co_name == "_db_content_sig":
            if "SQLite backend used after close" in str(arg[1]):
                state["caught_closed_backend"] = True
        if event != "call":
            return hook if frame.f_code.co_name == "_db_content_sig" else None
        name = frame.f_code.co_name
        if name == "_reopen_after_close_locked" and frame.f_locals.get("self") is ref():
            state["reopens"] += 1
        if name == "_checkout_read_conn" and frame.f_locals["self"] is ref() and not held.is_set():
            parent = frame.f_back
            preparation = False
            while parent:
                if parent.f_code.co_name == "_prepare_profile":
                    preparation = True
                if parent.f_code.co_name == "_hosted_read":
                    state["phase"] = "setup" if preparation else "read"
                    held.set()
                    assert resume.wait(15)
                    break
                parent = parent.f_back
        return hook if name == "_db_content_sig" else None

    def watch():
        sys.settrace(hook)
        try:
            return server._groups_sig()
        finally:
            sys.settrace(None)

    # Let the initial file timestamp settle before the first pass.
    time.sleep(.15)
    future = pool.submit(watch)
    owner = old
    try:
        if not held.wait(8):
            future.result(2)
            raise AssertionError("did not enter checkout")
        if close:
            old.close()
            assert ref()._conn is None
            owner = open_persistence(scope, eager=True)
            assert owner._bound_store().holder() is not ref()
    finally:
        resume.set()
    first = future.result(timeout=15)
    state["first"] = "sample" in first
    state["original_connection_open"] = ref() is not None and ref()._conn is not None
    if close:
        del service
        gc.collect()
        service = _room_service(owner)
    assert [s for s in live_room_services() if s.db_path == service.db_path] == [service]
    state["retry"] = "sample" in server._groups_sig()
    time.sleep(.55)
    state["retry_after_tick"] = "sample" in server._groups_sig()
    # Diagnostic control: bypass a stale file stamp, leaving the reader unchanged.
    server._room_store_sig_cache.clear()
    state["uncached"] = "sample" in server._groups_sig()
    owner.close()
    del service, old, owner, future
    gc.collect()
    state["collected"] = ref() is None
    emit("trial", **state)
    assert state["uncached"]
    if not close:
        assert state["first"] and not state["reopens"] and not state["caught_closed_backend"]

emit("environment", python=sys.version.split()[0], sqlite=sqlite3.sqlite_version, os=platform.platform())
with ThreadPoolExecutor(1, thread_name_prefix="probe") as pool:
    for i in range(8):
        trial(pool, i, close=bool(i%2))
emit("finished")
sandbox.cleanup()
