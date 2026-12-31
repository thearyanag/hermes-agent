"""Benchmark a disposable checkout of upstream main, then the exact session watcher patch."""
import contextlib
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path
from unittest.mock import patch
import argparse
import json
import os
import platform
import random
import sqlite3
import statistics
import sys
import tempfile
import threading
import time

arg = argparse.ArgumentParser()
arg.add_argument('--out', type=Path, required=True)
arg.add_argument('--seconds', type=float, default=10)
args=arg.parse_args()
args.out.parent.mkdir(parents=True,exist_ok=True)
box=tempfile.TemporaryDirectory(prefix="reader-test-")
root=Path(box.name).resolve()
os.environ.update(HOME=str(root), USERPROFILE=str(root), HERMES_HOME=str(root/'profiles-base'),
                  HERMES_RUNTIME_DIR=str(root/'runtime'), HERMES_DISABLE_LAZY_INSTALLS="1")
sys.path.insert(0,str(Path.cwd()))
import persistence_assembly as pa
from persistence.sqlite import _holder, _registry
from persistence.core.errors import StoreReplaced
from tests.fixtures.storage_seed import seed_session
from tests.fixtures.storage_holder import raw_holder
from tui_gateway import server, change_notice_log as log
from hermes_cli.sqlite_safe_read import LiveConnectionError, offline_file_access, has_live_connection

def emit(event,**fields):
    row=json.dumps(dict(event=event,pid=os.getpid(),ts=time.time(),**fields))
    with args.out.open('a',encoding='utf8') as f:
        print(row,file=f)
    print(row,flush=True)

def setup(base, homes=()):
    server._hermes_home=str(base)
    server._served_profile_homes=set(homes)
    server._sessions_db_sig_cache={}
    server._reset_change_notice_state()

def open_store(home):
    home.mkdir(parents=True,exist_ok=True)
    return pa.open_persistence(pa.profile_scope(home=home),eager=True)

def seed(home,sid):
    st=open_store(home)
    seed_session(st,sid,'cli',title='initial')
    return st

def warm(st):
    holder=raw_holder(st)
    with holder._read_ctx(pooled_only=True) as conn:
        assert conn is not None and not conn.in_transaction
        conn.execute('SELECT 1').fetchone()
        return conn

def rev(path):
    val,failed=server._session_rows_sig(path,None)
    assert not failed and val[0]=='revision'
    return val[-1]

def reference(path):
    with pa.open_persistence_reader(path,patience_s=.05,record_init_error=False) as st:
        return st.maintenance.session_projection_revision()

def offline(path):
    try:
        with offline_file_access(path,what='rename'):
            return True
    except LiveConnectionError:
        return False

def lifecycle():
    for action in ('release','sweep','unserve'):
        for mode in ('stock','retained','pool'):
            base=root/f'{action}-{mode}'
            home=base/'profiles'/'satellite'
            path=home/'state.db'
            setup(base,[home])
            writer=seed(home,'chat')
            warm(writer)
            with ExitStack() as stack:
                if mode=='retained':
                    reader=stack.enter_context(pa.open_persistence_reader(path))
                    reader.maintenance.session_projection_revision()
                elif mode=='pool':
                    assert server._sessions_sig()['satellite'].sig[0]=='revision'
                else:
                    assert reference(path) is not None
                if action=='unserve':
                    server._served_profile_homes.clear()
                    assert 'satellite' not in server._sessions_sig()
                if action=='sweep':
                    assert pa.close_stores_under(home)==1
                writer.close()
                blocked=not offline(path)
                locked=None
                if os.name=='nt':
                    other=home/'trial-rename.db'
                    try:
                        path.rename(other)
                    except PermissionError:
                        locked=True
                    else:
                        other.rename(path)
                        locked=False
                emit('cleanup',action=action,mode=mode,blocked=blocked,windows_rename_blocked=locked)
                assert blocked==(mode=='retained')
                if mode!='retained':
                    assert not locked
            assert offline(path) and not has_live_connection(path)
            saved=home/'old.db'
            path.rename(saved)
            assert not path.exists()
            assert log.read_session_fingerprints(path)=={}
            with closing(seed(home,'replacement')) as newer:
                warm(newer)
                assert set(log.read_session_fingerprints(path))=={'replacement'}
                assert rev(path)==reference(path)
            assert offline(path)

def guards():
    home=root/'safety'
    setup(home)
    path=home/'state.db'
    with closing(seed(home,'first')) as owner:
        holder=raw_holder(owner)
        conn=warm(owner)
        prior=conn.execute('PRAGMA busy_timeout').fetchone()[0]
        with pa.open_session_watch(path,patience_s=.05) as methods:
            assert holder._thread_read_conn.conn is conn
            assert not hasattr(methods,'prune_sessions')
            assert methods.session_projection_revision()==reference(path)
        assert not conn.in_transaction and conn.execute('PRAGMA busy_timeout').fetchone()[0]==prior
        try:
            with pa.open_session_watch(path,patience_s=.05) as methods:
                methods.session_projection_revision()
                raise LookupError("controlled read failure")
        except LookupError:
            pass
        assert warm(owner) is conn
        assert _registry.stats()['total_refcounts']==1
        with holder._read_ctx(pooled_only=True) as current:
            assert current is conn
            current.execute('BEGIN')
            current.execute('SELECT count(*) FROM sessions').fetchall()
            with closing(sqlite3.connect(path)) as other,other:
                other.execute("UPDATE sessions SET title='other' WHERE id='first'")
            # A nested watch must see the fresh commit instead of the pinned snapshot.
            assert rev(path)==reference(path)
            assert current.in_transaction
            current.rollback()
        drained=threading.Event()
        release=threading.Event()
        def block():
            with holder._read_ctx(pooled_only=True) as live,holder._lock:
                assert live is not None
                drained.set()
                assert release.wait(8)
        expected=reference(path)
        with ThreadPoolExecutor(1) as pool:
            job=pool.submit(block)
            try:
                assert drained.wait(8)
                with patch.object(pa,'open_persistence_reader',wraps=pa.open_persistence_reader) as fresh:
                    assert rev(path)==expected and fresh.call_count==1
            finally:
                release.set()
            job.result()
        assert conn.execute('PRAGMA busy_timeout').fetchone()[0]==prior
        with closing(sqlite3.connect(path,timeout=.2)) as other:
            checkpoint=other.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
            assert checkpoint[0]==0,checkpoint
        emit('guards',timeout_restored=True,nested_snapshot_fresh=True,pool_exhausted_fallback=True,checkpoint=checkpoint)
    assert offline(path)
    with patch.object(pa,'open_persistence_reader',wraps=pa.open_persistence_reader) as fresh:
        assert rev(path)
        assert fresh.call_count==1
    assert offline(path)
    # A store outside WAL mode must not be read on the writer.
    home=root/'rollback'
    home.mkdir()
    (home/'config.yaml').write_text('database:\n  journal_mode: DELETE\n')
    with closing(seed(home,'delete-mode')) as other:
        assert not raw_holder(other)._wal_active
        with patch.object(pa,'open_persistence_reader',wraps=pa.open_persistence_reader) as fresh:
            assert rev(home/'state.db') and fresh.call_count==1
    emit('fallback',closed=True,rollback_journal=True)
    new_path=root/'missing'/'state.db'
    assert not new_path.exists()
    assert server._session_db_content_sig(new_path) is None
    assert not new_path.exists()
    # Fold a second writer into an idle database. A read from an unrelated profile
    # must never be used as a shortcut when this one has no live owner.
    with closing(open_store(root/'safety')) as store:
        warm(store)
        linked=home/'state.db'
        with patch.object(pa,'open_persistence_reader',wraps=pa.open_persistence_reader) as fresh:
            assert set(log.read_session_fingerprints(linked))=={'delete-mode'}
            assert fresh.call_count==1
    emit("isolation",missing_untouched=True,another_profile_fresh=True)


def foreground_capacity():
    """Hold seven reader leases. A foreground caller must still get the eighth."""
    home = root / 'pressure'
    with closing(seed(home,'sample')) as st:
        holder=raw_holder(st)
        cap=holder._read_budget.stats()['cap']
        ready=threading.Barrier(cap)
        stop=threading.Event()
        def occupy():
            with holder._read_ctx(pooled_only=True) as conn:
                assert conn is not None
                ready.wait(15)
                assert stop.wait(15)
        def foreground():
            with holder._read_ctx(pooled_only=True) as conn:
                return conn is not None
        with ThreadPoolExecutor(cap) as pool:
            tasks=[pool.submit(occupy) for _ in range(cap-1)]
            try:
                ready.wait(15)
                assert pool.submit(foreground).result(5)
                for mode, watch in [('stock',stock),('pool',pa.open_session_watch)]:
                    with watch(home/'state.db',patience_s=.05) as reader:
                        assert reader.session_projection_revision()
                        used=holder._read_budget.stats()['in_use']
                        acquired=pool.submit(foreground).result(5)
                        emit('headroom',mode=mode,cap=cap,used=used,immediate_foreground=acquired)
                        assert acquired and used==cap-1
            finally:
                stop.set()
                for f in tasks:
                    f.result()

def during_shutdown(forced):
    home=root/('forced' if forced else 'final-release')
    path=home/'state.db'
    st=seed(home,'before')
    holder=raw_holder(st)
    conn=warm(st)
    start=threading.Event()
    release=threading.Event()
    def pause(action,*unused):
        if action==sqlite3.SQLITE_SELECT and not start.is_set():
            start.set()
            if not release.wait(8):
                return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK
    conn.set_authorizer(pause)
    with ThreadPoolExecutor(1) as pool:
        job=pool.submit(rev,path)
        try:
            assert start.wait(8)
            if forced:
                assert pa.close_stores_under(home)==1
            st.close()
            pending=has_live_connection(path)
        finally:
            release.set()
        try:
            value=job.result(10)
        except StoreReplaced:
            assert forced
            result='discarded'
        else:
            assert not forced and value==reference(path)
            result='finished'
    assert offline(path) and not has_live_connection(path)
    assert not _registry.stats()['total_refcounts']
    emit('shutdown',forced=forced,live_during_read=pending,offline_after_return=True,result=result)

@contextmanager
def stock(path,*,patience_s):
    with pa.open_persistence_reader(path,patience_s=patience_s,record_init_error=False) as s:
        yield s.maintenance

def benchmark(cache_off):
    base=root/('off' if cache_off else 'default')
    homes=[base]+[base/'profiles'/f'worker{i}' for i in range(1,6)]
    setup(base,homes[1:])
    options={'stock':stock,'pool':pa.open_session_watch} if hasattr(pa,'open_session_watch') else {'main':None}
    samples=defaultdict(list)
    totals=defaultdict(Counter)
    rng=random.Random(545)
    original=_holder._connect_tracked_db
    oldprobe=_holder._fts_table_probe
    c=Counter()
    def connect(path,*a,**kw):
        if kw.get('uri') and 'mode=ro' in str(path):
            c['opens']+=1
        if cache_off and not kw.get('check_same_thread',True):
            kw['cached_statements']=0
        return original(path,*a,**kw)
    def probe(*a,**kw):
        c['fts']+=1
        return oldprobe(*a,**kw)
    with patch.object(_holder,'_connect_tracked_db',connect),patch.object(_holder,'_fts_table_probe',probe),ExitStack() as owned:
        stores=[owned.enter_context(closing(seed(h,f's{i}'))) for i,h in enumerate(homes)]
        for store in stores:
            warm(store)
        entries={}
        for name,selector in options.items():
            server._sessions_db_sig_cache={}
            with (patch.object(pa,'open_session_watch',selector) if selector else contextlib.nullcontext()):
                sig=server._sessions_sig()
                assert len(sig)==6
                server._seed_sessions_fingerprints(sig)
                entries[name]=(server._sessions_db_sig_cache,sig)
        for active in (6,1,0):
            # Let the filesystem's racy timestamp window expire.
            if active!=6:
                time.sleep(2.1)
            for i in range(56):
                for j,store in enumerate(stores[:active]):
                    store.sessions.set_title(f's{j}',f'round-{active}-{i}')
                order=list(options)
                rng.shuffle(order)
                result={}
                for name in order:
                    selector=options[name]
                    cache,before=entries[name]
                    server._sessions_db_sig_cache=cache
                    c.clear()
                    with (patch.object(pa,'open_session_watch',selector) if selector else contextlib.nullcontext()):
                        t=time.perf_counter_ns()
                        after=server._sessions_sig()
                        payload=server._sessions_changed_payload(before,after)
                        elapsed=(time.perf_counter_ns()-t)/1000
                    entries[name]=(cache,after)
                    if i>=4:
                        samples[active,name].append(elapsed)
                        totals[active,name].update(c)
                    updates=[] if payload is None else payload['changes']
                    result[name]=(after,sorted([{k:v for k,v in x.items() if k!='seq'} for x in updates],key=lambda x:x['profile']))
                if 'pool' in result:
                    assert result['stock']==result['pool']
                changes=result['pool' if 'pool' in result else 'main'][1]
                assert len(changes)==active, (active,i,changes)
                assert {sid for item in changes for sid in item.get('session_ids',[])}=={f's{j}' for j in range(active)}
        for (active,name),vals in samples.items():
            count=totals[active,name]
            emit('benchmark',statement_cache='off' if cache_off else 'default',active=active,mode=name,
                 n=len(vals),median_us=round(statistics.median(vals),1),p95_us=round(sorted(vals)[int(.95*len(vals))],1),
                 opens=count['opens'],fts=count['fts'])
            if name=='pool': assert count['opens']==0
            if name in ('stock','main') and active: assert count['opens']>0

def concurrent():
    home=root/'busy'
    setup(home)
    path=home/'state.db'
    with closing(seed(home,'busy')) as db:
        warm(db)
        stop=threading.Event()
        def writer():
            n=0
            while not stop.is_set():
                n+=1
                db.sessions.set_title('busy',str(n))
                stop.wait(.001)
            return n
        def read():
            done=0
            while not stop.is_set():
                assert db.sessions.get_title("busy")
                done+=1
                stop.wait(.001)
            return done
        def watch():
            count=0
            last=0
            while not stop.is_set():
                epoch=rev(path)[0]
                assert epoch>=last
                last=epoch
                assert set(log.read_session_fingerprints(path))=={'busy'}
                count+=1
            return count
        with ThreadPoolExecutor(5) as workers:
            tasks=[workers.submit(f) for f in (writer,watch,read,read,read)]
            stop.wait(args.seconds)
            stop.set()
            writes,scans,*queries=[f.result() for f in tasks]
        assert writes and scans and all(queries)
        assert rev(path)==reference(path)
        assert db.sessions.get_title('busy')==str(writes)
        assert _registry.stats()['total_refcounts']==1
    assert offline(path)
    with closing(sqlite3.connect(path)) as sql:
        assert sql.execute('PRAGMA quick_check').fetchall()==[('ok',)]
    emit('concurrency',seconds=args.seconds,writes=writes,scans=scans,queries=sum(queries),integrity=True)

emit('environment',os=platform.platform(),python=sys.version.split()[0],sqlite=sqlite3.sqlite_version)
if hasattr(pa,'open_session_watch'):
    lifecycle()
    guards()
    foreground_capacity()
    during_shutdown(False)
    during_shutdown(True)
benchmark(False)
benchmark(True)
concurrent()
assert not any(_registry.stats().values())
emit('passed',registry=_registry.stats())
box.cleanup()
