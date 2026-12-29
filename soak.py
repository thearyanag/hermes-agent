"""Run from an unmodified Hermes checkout with its test interpreter."""
import asyncio, argparse, faulthandler, collections, concurrent.futures, contextlib, json, os, platform
import shutil, sqlite3, subprocess, sys, threading, time
from pathlib import Path
from http.server import ThreadingHTTPServer

ROOT = Path.cwd()
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
parser = argparse.ArgumentParser()
parser.add_argument("--seconds", type=int, default=180)
parser.add_argument("--seed-mb", type=int, default=0)
parser.add_argument("--profiles", type=int, default=6)
parser.add_argument("--mode", choices=["plugin"], default="plugin")
parser.add_argument("--out",type=Path,required=True)
args=parser.parse_args()
out=args.out.resolve()
out.mkdir(parents=True,exist_ok=True)
base=(out.parent/"private"/"sandbox").resolve()
base.mkdir(parents=True,exist_ok=False,mode=0o700)
home=base/"state"
user=base/"user"
work=base/"work"
for p in (home,user,work):
    p.mkdir(mode=0o700)
os.environ.update(HOME=str(user), USERPROFILE=str(user), HERMES_HOME=str(home),
                  HERMES_DISABLE_LAZY_INSTALLS="1", PYTHONDONTWRITEBYTECODE="1")
from tests.gateway.fixtures.local_recovery_probe import Model, child_env, daemon
from tests.gateway.test_pre_command_in_gateway import _ProfileWire
from tests.gateway.test_unified_gateway_native_live import planned_stop

def emit(event,**fields):
    data = dict(event=event,ts=time.time(),**fields)
    if event!="progress" or fields.get("sample",0)%4==0:
        print(json.dumps(data),flush=True)
    with (out/"events.jsonl").open("a",encoding="utf8") as f:
        print(json.dumps(data),file=f)

def stats(path):
    with contextlib.closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as db:
        result = dict(check=db.execute("PRAGMA quick_check").fetchone()[0],
                      journal=db.execute("PRAGMA journal_mode").fetchone()[0],
                      bytes=path.stat().st_size)
        assert result["check"]=="ok",result
        return result

def seed_history(target):
    """Grow only the disposable primary profile through the real message store."""
    from persistence_assembly import open_persistence, profile_scope
    from persistence.conversation.messages import NewMessage
    from tests.fixtures.storage_seed import seed_session
    path=home/"state.db"
    with contextlib.closing(open_persistence(profile_scope(home=home))) as store:
        sid=seed_session(store,"history-probe","cli",archived=True)
        content="probe history read only " * 20000
        n=0
        with contextlib.closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as reader:
            while True:
                size=reader.execute("PRAGMA page_size").fetchone()[0]*reader.execute("PRAGMA page_count").fetchone()[0]
                if size>=target*1000000:
                    break
                assert n<4096
                store.messages.append_batch(sid,[NewMessage("tool",str(i)+" "+content,tool_name="fixture") for i in range(n,n+16)])
                n+=16
        store.sessions.end(sid,"closed")
    emit("seeded",size=size,messages=n)

def setup(peer):
    url=f"http://127.0.0.1:{peer.server_port}/v1"
    env=child_env()
    env.update(PYTHONUTF8="1", HOME=str(user),USERPROFILE=str(user),HERMES_HOME=str(home),PYTHONPATH=str(ROOT),
               OPENAI_API_KEY="loopback-only",OPENAI_BASE_URL=url,PYTHONUNBUFFERED="1",PYTHONFAULTHANDLER="1")
    homes=[home]+[home/"profiles"/f"worker{i}" for i in range(1,args.profiles)]
    for h in homes:
        h.mkdir(mode=0o700,exist_ok=True,parents=True)
        config={"gateway":{"multiplex_profiles":True},"model":{"provider":"custom","default":"probe-model","base_url":url},
                "auxiliary":{"title_generation":{"enabled":False}},"plugins":{"enabled":[]}}
        if args.mode=="plugin":
            p=h/"plugins"/"load-probe"
            p.mkdir(parents=True)
            (p/"plugin.yaml").write_text("name: load-probe\nversion: '1.0.0'\nprovides_hooks: [pre_llm_call, post_llm_call]\n")
            shutil.copyfile(HERE/"probe_plugin.py",p/"__init__.py")
            config["plugins"]["enabled"]=["load-probe"]
        (h/"config.yaml").write_text(json.dumps(config),encoding="utf8")
    if args.seed_mb:
        seed_history(args.seed_mb)
    (home/"scripts").mkdir()
    shutil.copyfile(HERE/"scan.py",home/"scripts"/"scan.py")
    subprocess.run([sys.executable,"-c","from cron.jobs import create_job; create_job(None,'every 1m',name='probe-scan',script='scan.py',no_agent=True,deliver='local',jitter_seconds=0)"],env=env,check=True,timeout=40)
    return homes,env

class RequestCounter:
    # The stock fixture retains full histories. Count requests without keeping them.
    def __init__(self):
        self.n=0
        self.lock=threading.Lock()
    def append(self, request):
        with self.lock:
            self.n+=1
    def __len__(self):
        return self.n

import psutil
from collections import deque
wire_lock = threading.Lock()

lock = threading.Lock()
recent = deque(maxlen=100)
active = {}
counts = collections.Counter()
workers = {}
stop = threading.Event()
segments = []



def record(idx, op, **fields):
    with lock:
        counts[op]+=1
        item = dict(lane=idx,op=op,ts=time.time(),**fields)
        if op in ("submit","accepted","terminal","rpc_error","kernel","rotate"):
            recent.append(item)
        active[idx] = item


def snapshot():
    with lock:
        return dict(counts=dict(counts),active=list(active.values()),recent=list(recent))


def wire_for(h):
    with wire_lock:
        w=_ProfileWire(home,descriptor,h)
    w.calls=deque(maxlen=100)
    return w


def close_wire(w):
    try:
        w.close()
    except Exception as exc:
        record(-1,"rpc_error",reason=type(exc).__name__)
        w.loop.call_soon_threadsafe(w.loop.stop)


def invoke(w, method, **kwargs):
    # Hermes RPC timeout is 30s. Bound the outer event-loop wait too.
    from tests.gateway.test_unified_gateway_native_live import ok
    return asyncio.run_coroutine_threadsafe(ok(w.ws,method,**kwargs),w.loop).result(90)


def writer(idx,h):
    w=wire_for(h)
    seq=0
    try:
        while not stop.is_set():
            if seq%(300 if args.seconds>=120 else 5)==0:
                if seq:
                    invoke(w,"session.detach",session_id=sid,subscription_id=ref["subscription_id"],end_reason="tui_shutdown")
                    record(idx,"rotate",seq=seq)
                ref=invoke(w,"session.create",request_id=f"probe-{idx}-{seq}",source=("gui","cli")[idx%2],
                           toolsets=[],cwd=str(work))
                sid=ref["session_id"]
                segment=dict(profile=idx//2,lane=idx,sid=sid,first=seq,count=0)
                with lock:
                    segments.append(segment)
                    workers[idx]=sid
            text=f"probe-{idx}-{seq}"
            record(idx,"submit",tag=text)
            ack=invoke(w,"prompt.submit",session_id=sid,input_id=text,text=text)
            record(idx,"accepted",tag=text,admission=ack["admission_id"])
            deadline=time.monotonic()+150
            while True:
                result=invoke(w,"prompt.receipt",session_id=sid,admission_id=ack["admission_id"])
                with lock:
                    counts["receipts"]+=1
                if result["status"]=="terminal":
                    assert result["outcome"]=="completed",(idx,seq,result["outcome"])
                    break
                assert result["status"]!="unknown" and time.monotonic()<deadline,(idx,seq,result["status"])
                time.sleep(.15)
            record(idx,"terminal",tag=text)
            seq+=1
            segment["count"]+=1
            # Short bursts alternate with paced traffic and quiet intervals.
            phase=(time.monotonic()-began)%600
            stop.wait((600-phase) if phase>565 else (.2 if phase<150 else 4.0))
    finally:
        close_wire(w)


def reader(profile,h):
    w=wire_for(h)
    idx=profile*2
    try:
        while not stop.is_set():
            with lock:
                sid=workers.get(idx)
            if not sid:
                stop.wait(.1)
                continue
            invoke(w,"session.transcript",session_id=sid,limit=15,order="latest")
            record(100+profile,"transcript")
            invoke(w,"session.list",scope="stored",limit=12)
            record(100+profile,"list")
            phase=(time.monotonic()-began)%600
            stop.wait(600-phase if phase>565 else (.2 if phase<150 else .75))
    finally:
        close_wire(w)


def kernel():
    from tools.code_kernel import execute_in_session_kernel, shutdown_all_kernels
    uri = (home / "state.db").as_uri() + "?mode=ro"
    code = f"""
import sqlite3, os, time, json
started = time.time()
with_db = sqlite3.connect({uri!r}, uri=True, timeout=5)
try:
    hits = with_db.execute("SELECT COUNT(*) FROM messages_fts_trigram WHERE messages_fts_trigram MATCH 'probe'").fetchone()[0]
    rows = with_db.execute("SELECT count(*) FROM messages").fetchone()[0]
finally:
    with_db.close()
print(json.dumps(dict(pid=os.getpid(), started=started, finished=time.time(), hits=hits, rows=rows)))
"""
    try:
        while not stop.is_set():
            raw=json.loads(execute_in_session_kernel(
                code, task_id="probe-kernel", mode="project", child_python=sys.executable,
                child_cwd=str(work), sandbox_tools=frozenset(), timeout=30, max_tool_calls=0,
                reset=False, is_interrupted=lambda: False))
            try:
                result=json.loads(raw["output"].strip().splitlines()[-1])
                assert result["rows"]>0
                record(200,"kernel",pid=result["pid"])
            except Exception:
                print(raw,file=sys.stderr,flush=True)
                result={"error":"kernel_failed"}
                record(200,"kernel_error")
            with (home/"kernel.jsonl").open("a",encoding="utf8") as f:
                print(json.dumps(result),file=f)
            stop.wait(60 if args.seconds>=120 else 5)
    finally:
        shutdown_all_kernels()


def latest(path):
    if not path.exists():
        return {}
    rows=path.read_text(encoding="utf8").splitlines()
    try:
        return json.loads(rows[-1]) if rows else {}
    except ValueError:
        return {}


def proc_stats(p):
    with p.oneshot():
        mem=p.memory_info()
        cpu=p.cpu_times()
        return dict(rss=mem.rss,private=getattr(mem,"private",None),threads=p.num_threads(),
                    handles=p.num_handles() if os.name=="nt" else p.num_fds(),
                    cpu_seconds=cpu.user+cpu.system,children=[c.pid for c in p.children()])


def check_data(homes):
    for i,h in enumerate(homes):
        info=stats(h/"state.db")
        n=0
        with contextlib.closing(sqlite3.connect((h/"state.db").as_uri()+"?mode=ro",uri=True)) as db:
            for seg in (s for s in segments if s["profile"]==i):
                received=db.execute("SELECT content FROM messages WHERE session_id=? AND role='assistant' ORDER BY id",(seg["sid"],)).fetchall()
                tags=[s[0].split()[0] for s in received if s[0] and s[0].startswith("RECOVERY_ACK_probe-")]
                expected=[f"RECOVERY_ACK_probe-{seg['lane']}-{k}" for k in range(seg["first"],seg["first"]+seg["count"])]
                assert tags==expected,(i,seg["lane"],seg["first"],len(tags),len(expected))
                n+=len(tags)
        path=h/"plugin-data"/"load-probe"/"data.db"
        with contextlib.closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as db:
            events,threads=db.execute("SELECT count(*),count(distinct tid) FROM events WHERE pid=?",(descriptor["pid"],)).fetchone()
        emit("profile",profile=i,turns=n,plugin_events=events,plugin_threads=threads,plugin=stats(path),**info)
        assert n and events and threads>1
    for kind in ("scan","kernel"):
        path=home/(kind+".jsonl")
        records=[json.loads(l) for l in path.read_text().splitlines()] if path.exists() else []
        successful=[x for x in records if "finished" in x]
        emit(kind,runs=len(records),ok=len(successful),pids=len({x["pid"] for x in successful}))
        if args.seconds>=120:
            assert successful,kind
        if kind=="kernel":
            assert successful and len(successful)==len(records)


def run_load(proc,homes,peer):
    global began
    process=psutil.Process(descriptor["pid"])
    if os.name=="nt":
        with contextlib.suppress(psutil.Error, OSError):
            emit("modules",names=sorted({Path(m.path).name for m in process.memory_maps()
                                         if m.path.lower().endswith((".dll",".pyd",".exe"))}))
    began=time.monotonic()
    deadline=began+args.seconds
    emit("traffic_start",pid=process.pid,started=process.create_time(),profiles=len(homes),
         writers=len(homes)*2,readers=len(homes),duration=args.seconds)
    faulthandler.dump_traceback_later(180,repeat=True)
    with concurrent.futures.ThreadPoolExecutor(3*len(homes)+1) as pool:
        jobs=[pool.submit(writer,i,h) for i,h in enumerate([h for h in homes for _ in range(2)])]
        jobs += [pool.submit(reader,i,h) for i,h in enumerate(homes)]
        jobs.append(pool.submit(kernel))
        try:
            sample=0
            while time.monotonic()<deadline:
                done,_=concurrent.futures.wait(jobs,timeout=min(15,max(0,deadline-time.monotonic())),return_when=concurrent.futures.FIRST_COMPLETED)
                for job in done:
                    job.result()
                    raise RuntimeError("worker exited early")
                faulthandler.dump_traceback_later(180,repeat=True)
                sample+=1
                data=snapshot()
                emit("progress",sample=sample,elapsed=round(time.monotonic()-began),counts=data["counts"],
                     gateway=proc_stats(process),driver=proc_stats(psutil.Process()),requests=len(peer.requests),
                     scan=latest(home/"scan.jsonl"),kernel=latest(home/"kernel.jsonl"),
                     state_bytes=(home/"state.db").stat().st_size,free=shutil.disk_usage(home).free)
                (out/"last_operations.json").write_text(json.dumps(data))
                if sample==1 and os.getenv("GITHUB_ACTIONS"):
                    print(f"::notice::Running {args.seconds}s on PID {process.pid}, first sample {data['counts']}",flush=True)
                assert proc.poll() is None
        except BaseException:
            (out/"last_operations.json").write_text(json.dumps(snapshot()))
            emit("interrupted",snapshot=snapshot(),exit_code=proc.poll())
            raise
        finally:
            stop.set()
    for job in jobs:
        job.result()
    faulthandler.cancel_dump_traceback_later()
    emit("traffic_end",elapsed=time.monotonic()-began,counts=dict(counts),requests=len(peer.requests),segments=len(segments))
    assert counts["submit"]==counts["terminal"] and counts["list"]>0


def recovery(homes,env):
    # Preserve pre-restart records first. Never resubmit uncertain turns.
    for h in homes:
        p=h/"state.db"
        try:
            with contextlib.closing(sqlite3.connect(p.as_uri()+"?mode=ro",uri=True)) as db:
                emit("before_restart",profile=h.name,status=db.execute("SELECT status,count(*) FROM session_admissions GROUP BY status").fetchall(),**stats(p))
        except sqlite3.Error as exc:
            emit("before_restart_error",reason=type(exc).__name__)
    with daemon(ROOT,home,env,barrier=False) as (proc,desc):
        emit("recovered_gateway",pid=desc["pid"],launcher=proc.pid)
        for h in homes:
            with contextlib.closing(sqlite3.connect((h/"state.db").as_uri()+"?mode=ro",uri=True)) as db:
                emit("after_restart",profile=h.name,status=db.execute("SELECT status,count(*) FROM session_admissions GROUP BY status").fetchall())
        time.sleep(10)
        emit("recovery_stop",exit_code=planned_stop(home,proc,desc))
        for h in homes:
            with contextlib.closing(sqlite3.connect((h/"state.db").as_uri()+"?mode=ro",uri=True)) as db:
                emit("after_drain",profile=h.name,status=db.execute("SELECT status,count(*) FROM session_admissions GROUP BY status").fetchall())


def gateway():
    global descriptor
    peer=ThreadingHTTPServer(("127.0.0.1",0),Model)
    peer.requests=RequestCounter()
    peer.blocked,peer.release=threading.Event(),threading.Event()
    threading.Thread(target=peer.serve_forever,daemon=True).start()
    proc=None
    unexpected=False
    try:
        homes,env=setup(peer)
        with daemon(ROOT,home,env,barrier=False) as (proc,descriptor):
            emit("gateway",pid=descriptor["pid"],launcher=proc.pid)
            try:
                run_load(proc,homes,peer)
            finally:
                if sys.exc_info()[0] is not None:
                    with contextlib.suppress(subprocess.TimeoutExpired):
                        proc.wait(timeout=5)
                unexpected=proc.poll() is not None
                if not unexpected:
                    code=planned_stop(home,proc,descriptor)
                    emit("stop",exit_code=code)
                    assert code==0
        check_data(homes)
    except BaseException as exc:
        emit("failure",error=type(exc).__name__,exit_code=proc.poll() if proc else None,snapshot=snapshot())
        for h in homes:
            try:
                path=h/"plugin-data"/"load-probe"/"data.db"
                with contextlib.closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as db:
                    emit("recent_hooks",profile=h.name,last=db.execute("SELECT pid,tid,ts,sid FROM events ORDER BY id DESC LIMIT 25").fetchall())
            except sqlite3.Error:
                pass
        if unexpected:
            shutil.copyfile(home/"restart.log",home/"before-restart.log")
            try:
                recovery(homes,env)
            except Exception as recovery_error:
                emit("recovery_failed",error=type(recovery_error).__name__)
        raise
    finally:
        peer.shutdown()
        peer.server_close()


emit("environment",os=platform.platform(),python=sys.version,sqlite=sqlite3.sqlite_version,mode=args.mode,seconds=args.seconds,pid=os.getpid())
if sys.platform=="win32":
    assert sys.version_info[:3]==(3,14,9) and sqlite3.sqlite_version=="3.53.1"
gateway()
emit("passed")
