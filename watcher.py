"""Targeted Windows watcher reproduction. Run with the Hermes test interpreter."""
import argparse
import collections
import contextlib
import faulthandler
import json
import os
from pathlib import Path
import platform
import sqlite3
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

parser = argparse.ArgumentParser()
parser.add_argument("--mode", choices=("stock", "no-fts", "no-cache"), default="stock")
parser.add_argument("--seconds", type=int, default=120)
parser.add_argument("--rounds", type=int, default=12)
parser.add_argument("--out", type=Path, required=True)
args = parser.parse_args()
args.out.mkdir(exist_ok=True, parents=True)
sandbox = tempfile.TemporaryDirectory(prefix="hermes-watcher-")
root = Path(sandbox.name)
home = root / "home"
home.mkdir()
os.environ.update(HOME=str(root), USERPROFILE=str(root), HERMES_HOME=str(home),
                  HERMES_RUNTIME_DIR=str(root / "runtime"), HERMES_DISABLE_LAZY_INSTALLS="1")
sys.path.insert(0, str(Path.cwd()))
from persistence_assembly import open_persistence, profile_scope
from persistence.sqlite import _holder
from tests.fixtures.storage_seed import seed_session
from tests.tui_gateway.test_change_watcher_groups import _room, _room_service
from tui_gateway import server
from gateway.hosted_room_driver import room_change_rows

def emit(event, **data):
    record = json.dumps(dict(event=event, ts=time.time(), pid=os.getpid(), **data))
    print(record, flush=True)
    with (args.out / "events.jsonl").open("a", encoding="utf8") as f:
        print(record, file=f)

def own(path):
    return open_persistence(profile_scope(home=path), eager=True)

def prepare(path):
    path.mkdir(parents=True, exist_ok=True)
    with contextlib.closing(own(path)) as st:
        seed_session(st, "sample", "cli", title="initial")
        _room(st, "room1")
    with contextlib.closing(sqlite3.connect(path / "state.db")) as db:
        assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert db.execute("SELECT count(*) FROM sqlite_schema WHERE type='index'").fetchone()[0] > 0

def check(path):
    with contextlib.closing(sqlite3.connect((path / 'state.db').as_uri() + '?mode=ro', uri=True)) as db:
        assert db.execute("PRAGMA quick_check").fetchall() == [("ok",)]
        assert db.execute("SELECT count(*) FROM sessions WHERE id='sample'").fetchone()[0] == 1

def close_trial(path, phase, pool):
    """Pause real SQLite prepares using an authorizer. Only close through Hermes."""
    st = own(path)
    service = _room_service(st) if phase == "group" else None
    paused = threading.Event()
    resume = threading.Event()
    events = []
    target = None

    def authorizer(action, *unused):
        if action == sqlite3.SQLITE_SELECT and not paused.is_set():
            events.append("preparing")
            paused.set()
            if not resume.wait(15):
                events.append("timeout")
                return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    def monitor(frame, event, method):
        nonlocal target
        if event != "c_call":
            return
        obj = getattr(method, "__self__", None)
        if method.__name__ == "close" and obj is target and target is not None:
            events.append("reader_close")
        if method.__name__ != "execute" or target is not None:
            return
        if phase == "first-fts" and frame.f_code.co_name == "_fts_table_probe":
            target = obj.connection
        if (phase == "group" and frame.f_code.co_name == "_read"
                and frame.f_code.co_filename.endswith("hosted_room_driver.py")):
            target = obj
        if target is not None:
            target.set_authorizer(authorizer)

    def read():
        sys.setprofile(monitor)
        try:
            if phase == "first-fts":
                sig, fallback = server._session_rows_sig(path / "state.db", None)
                return not fallback and sig[0] == "revision"
            rows, fallback = server._room_rows_sig(service.store, service.placement, path / "state.db", None)
            return not fallback and "room1" in rows
        finally:
            sys.setprofile(None)

    future = pool.submit(read)
    try:
        if not paused.wait(8):
            if future.done():
                future.result()
            raise AssertionError(("gate not reached", phase))
        st.close()
        events.append("profile_closed")
    finally:
        resume.set()
    assert future.result(timeout=15)
    assert events == ["preparing", "profile_closed", "reader_close"], events
    with contextlib.closing(own(path)) as next_store:
        assert next_store.sessions.get_title("sample") == "initial"

def install_control():
    # Diagnostic variants only. No changes to the upstream checkout or locks.
    if args.mode == "no-fts":
        original = _holder._fts_table_probe
        def skip_probe(holder, *a, **kw):
            if holder.read_only:
                counts["probe_skips"] += 1
                return False
            return original(holder, *a, **kw)
        _holder._fts_table_probe = skip_probe
    elif args.mode == "no-cache":
        original = _holder._connect_tracked_db
        def no_cache(*a, **kw):
            kw["cached_statements"] = 0
            counts["uncached_opens"] += 1
            return original(*a, **kw)
        _holder._connect_tracked_db = no_cache

counts = collections.Counter()
stop = threading.Event()

def stress():
    paths = [home] + [home / "profiles" / f"worker{i}" for i in range(1, 6)]
    for p in paths:
        prepare(p)
    server._hermes_home = str(home)
    server._served_profile_homes = set(paths[1:])
    with contextlib.ExitStack() as cleanup:
        stores = [cleanup.enter_context(contextlib.closing(own(p))) for p in paths]
        services = [_room_service(st) for st in stores]
        assert len(services) == 6
        install_control()
        def watch():
            threading.current_thread().name = "hermes-change-watcher"
            while not stop.is_set():
                # Bypass the mtime fast path for the cold-open test only.
                for p in paths:
                    sig, fallback = server._session_rows_sig(p / "state.db", None)
                    assert not fallback and sig[0] == "revision"
                    counts["cold_reads"] += 1
                sigs = server._sessions_sig()
                assert len(sigs) == 6 and all(x.sig and x.sig[0] == "revision" for x in sigs.values())
                server._seed_sessions_fingerprints(sigs)
                assert all(x.fingerprints and "sample" in x.fingerprints for x in sigs.values())
                assert "room1" in server._groups_sig()
                counts["passes"] += 1

        def writing():
            i = 0
            while not stop.is_set():
                st = stores[i % 6]
                title = f"revision-{i}"
                st.sessions.set_title("sample", title)
                assert st.sessions.get_title("sample") == title
                i += 1
                counts["writes"] = i
                stop.wait(.002)

        def reading(idx):
            i = idx
            while not stop.is_set():
                # Real holder timeout PRAGMAs on a WAL pool connection.
                st = stores[i % 6]
                assert st.maintenance.session_projection_revision() is not None
                assert "room1" in room_change_rows(st, placement="profile")
                counts[f"reader{idx}"] += 1
                i += 1
                stop.wait(.001)

        def cycling():
            # Repeatedly release the last owner on a seventh, independent profile.
            i = 0
            while not stop.is_set():
                with contextlib.closing(own(extra)) as st:
                    st.sessions.set_title("sample", f"cycle-{i}")
                i += 1
                counts["cycles"] = i
                stop.wait(.01)

        def cold_cycle():
            while not stop.is_set():
                sig, fallback = server._session_rows_sig(extra / "state.db", None)
                assert not fallback and sig[0] == "revision"
                counts["cycling_reads"] += 1
                stop.wait(.001)

        with ThreadPoolExecutor(7) as pool:
            start = time.monotonic()
            emit("stress_start", mode=args.mode, duration=args.seconds)
            futures = [pool.submit(watch), pool.submit(writing), pool.submit(cycling), pool.submit(cold_cycle)]
            futures.extend(pool.submit(reading, i) for i in range(3))
            try:
                while (remaining := start + args.seconds - time.monotonic()) > 0:
                    for f in futures:
                        if f.done():
                            f.result()
                            raise RuntimeError("worker stopped")
                    stop.wait(min(1, remaining))
                    if int(time.monotonic() - start) % 15 == 0:
                        emit("progress", counts=counts)
            finally:
                stop.set()
        for f in futures:
            f.result()
        emit("stress_end", elapsed=round(time.monotonic() - start, 3), counts=counts)
        assert all(counts[k] for k in ("passes","writes","cycling_reads","cycles","reader0","reader1","reader2"))
        if args.mode != "stock":
            assert counts["probe_skips" if args.mode == "no-fts" else "uncached_opens"] > 0
    for p in paths + [extra]:
        check(p)

emit("environment", mode=args.mode, python=sys.version.split()[0], sqlite=sqlite3.sqlite_version, os=platform.platform())
assert sys.version_info[:3] == (3,14,9) and sqlite3.sqlite_version == "3.53.1"
faulthandler.dump_traceback_later(args.seconds + 120, exit=True)
extra = root / "cycle"
prepare(extra)
with ThreadPoolExecutor(1) as readers:
    for phase in ("first-fts", "group"):
        for _ in range(args.rounds):
            close_trial(extra, phase, readers)
        emit("lifecycle", phase=phase, count=args.rounds, variant="stock")
stress()
faulthandler.cancel_dump_traceback_later()
emit("passed", integrity_checks=7)
sandbox.cleanup()
