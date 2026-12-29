"""Run from an unmodified Hermes checkout with its test interpreter."""
import argparse, collections, concurrent.futures, contextlib, json, os, platform
import shutil, sqlite3, subprocess, sys, tempfile, threading, time
from pathlib import Path
from http.server import ThreadingHTTPServer

ROOT = Path.cwd()
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
parser = argparse.ArgumentParser()
parser.add_argument("--seconds", type=int, default=180)
parser.add_argument("--seed-mb", type=int, default=0)
parser.add_argument("--profiles", type=int, default=6)
parser.add_argument("--mode", choices=["gateway","plugin","stores"], default="plugin")
parser.add_argument("--out",type=Path,required=True)
args=parser.parse_args()
out=args.out.resolve()
out.mkdir(parents=True,exist_ok=True)
tmp=tempfile.TemporaryDirectory(prefix="gwprobe-", ignore_cleanup_errors=True)
base=Path(tmp.name).resolve()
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

def stores():
    from gateway.platforms.api_server_response_store import ResponseStore
    from gateway.platforms.api_server_run_idempotency import RunIdempotencyStore
    responses = ResponseStore(db_path=str(home/"responses.db"))
    runs = RunIdempotencyStore(db_path=str(home/"runs.db"))
    assert runs.durable
    until=time.monotonic()+args.seconds
    def exercise(i):
        n=0
        while time.monotonic()<until:
            key=f"probe-{i}-{n%24}"
            data={"id":key,"value":n}
            responses.put(key,data)
            assert responses.get(key)==data
            result,record=runs.reserve("probe",key,key,key,{"status":"running"})
            assert result in ("created","reused") and record["run_id"]==key
            result,record=runs.lookup("probe",key,key)
            assert result=="reused" and record["run_id"]==key
            n+=1
        return n
    try:
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            cycles=list(pool.map(exercise,range(8)))
        assert min(cycles)>0
    finally:
        responses.close()
        runs.close()
    emit("stores",cycles=cycles,operations=sum(cycles)*4,db=[stats(home/name) for name in ("responses.db","runs.db")])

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
    env.update(HOME=str(user),USERPROFILE=str(user),HERMES_HOME=str(home),PYTHONPATH=str(ROOT),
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

def traffic(proc,desc,homes,peer):
    counters=collections.Counter()
    lock=threading.Lock()
    stop=threading.Event()
    sessions=[]
    def count(key):
        with lock:
            counters[key]+=1
    def writer(w,sid,idx):
        n=0
        while not stop.is_set():
            key=f"probe-{idx}-{n}"
            text=key+" "+("gateway storage activity "*10)
            ack=w.call("prompt.submit",session_id=sid,input_id=key,text=text)
            count("submits")
            deadline=time.monotonic()+65
            while True:
                receipt=w.call("prompt.receipt",session_id=sid,admission_id=ack["admission_id"])
                count("receipts")
                if receipt["status"]=="terminal":
                    assert receipt["outcome"]=="completed",(idx,n,receipt["outcome"])
                    break
                assert receipt["status"]!="unknown" and time.monotonic()<deadline,(idx,n,receipt["status"])
                time.sleep(.09)
            n+=1
            count("terminal")
        return n
    def reader(w,sid):
        while not stop.is_set():
            w.call("session.transcript",session_id=sid,limit=15,order="latest")
            count("transcripts")
            w.call("session.list",scope="stored",limit=12)
            count("lists")
            stop.wait(.12)
    with contextlib.ExitStack() as stack:
        for i,h in enumerate(homes):
            for lane in range(2):
                w=_ProfileWire(home,desc,h)
                stack.callback(w.close)
                idx=2*i+lane
                sid=w.call("session.create",request_id=f"probe-{idx}",source=("gui","cli")[lane],toolsets=[],cwd=str(work))["session_id"]
                sessions.append((w,sid,idx))
        viewers=[]
        for i,h in enumerate(homes):
            w=_ProfileWire(home,desc,h)
            stack.callback(w.close)
            viewers.append((w,sessions[2*i][1]))
        started=time.time()
        emit("traffic_start",pid=desc["pid"],profiles=len(homes),writers=len(sessions),readers=len(viewers))
        with concurrent.futures.ThreadPoolExecutor(len(sessions)+len(viewers)) as pool:
            writers=[pool.submit(writer,*a) for a in sessions]
            jobs=writers+[pool.submit(reader,*a) for a in viewers]
            try:
                deadline=time.monotonic()+args.seconds
                while time.monotonic()<deadline:
                    done,_=concurrent.futures.wait(jobs,timeout=min(15,max(0,deadline-time.monotonic())),return_when=concurrent.futures.FIRST_COMPLETED)
                    for job in done:
                        job.result()
                        raise RuntimeError("worker exited early")
                    emit("progress",counts=dict(counters),requests=len(peer.requests),process_exit=proc.poll())
                    assert proc.poll() is None
            finally:
                stop.set()
        for j in jobs:
            j.result()
        counts=[j.result() for j in writers]
        assert min(counts)>0 and counters["terminal"]==counters["submits"] and counters["lists"]>0
        emit("traffic_end",turns=counts,counts=dict(counters),requests=len(peer.requests))
        return started,time.time(),sessions,counts

def verify(homes,traffic_result,gateway_pid):
    start,end,sessions,counts=traffic_result
    for i,h in enumerate(homes):
        results=stats(h/"state.db")
        with contextlib.closing(sqlite3.connect((h/"state.db").as_uri()+"?mode=ro",uri=True)) as db:
            for _,sid,idx in sessions[2*i:2*i+2]:
                msgs=db.execute("SELECT content FROM messages WHERE session_id=? AND role='assistant'",(sid,)).fetchall()
                answers=[m[0].split()[0] for m in msgs if m[0] and m[0].startswith("RECOVERY_ACK_probe-")]
                assert sorted(answers)==sorted(f"RECOVERY_ACK_probe-{idx}-{k}" for k in range(counts[idx])),(idx,counts[idx],len(answers),str(msgs[-1:])[:120])
        if args.mode=="plugin":
            path=h/"plugin-data"/"load-probe"/"data.db"
            results['plugin']=stats(path)
            with contextlib.closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as db:
                events,threads=db.execute("SELECT count(*),count(distinct tid) FROM events WHERE ts BETWEEN ? AND ?",(start,end)).fetchone()
                assert events>0 and threads>1,(i,events,threads)
                assert {r[0] for r in db.execute("SELECT DISTINCT pid FROM events")}=={gateway_pid}
                results.update(plugin_events=events,plugin_threads=threads,plugin_pids=[r[0] for r in db.execute("SELECT DISTINCT pid FROM events")])
        emit("profile",profile=i,**results)
    scans=[json.loads(l) for l in (home/"scan.jsonl").read_text().splitlines()] if (home/"scan.jsonl").exists() else []
    emit("cron",scans=scans)
    if args.seconds>=120:
        assert any(s["started"]<end and s["finished"]>start and s["queries"]>0 for s in scans),"No scheduled scan during chats"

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

def gateway():
    peer=ThreadingHTTPServer(("127.0.0.1",0),Model)
    peer.requests=RequestCounter()
    peer.blocked,peer.release=threading.Event(),threading.Event()
    threading.Thread(target=peer.serve_forever,daemon=True).start()
    proc=None
    try:
        homes,env=setup(peer)
        with daemon(ROOT,home,env,barrier=False) as (proc,desc):
            emit("gateway",pid=desc["pid"],launcher=proc.pid)
            try:
                result=traffic(proc,desc,homes,peer)
            finally:
                if proc.poll() is None:
                    code=planned_stop(home,proc,desc)
                    emit("stop",exit_code=code)
                    assert code==0
        verify(homes,result,desc['pid'])
    except BaseException:
        emit("failure",exit_code=proc.poll() if proc else None)
        for path in (home/"restart.log",home/"logs"/"gateway.log"):
            if path.exists():
                lines=path.read_text(encoding="utf8",errors="replace").splitlines()
                for line in [s for s in lines if any(t in s.lower() for t in ("fatal","access violation","traceback","error","cron","load-probe"))][-14:]:
                    print(line[:280],flush=True)
        raise
    finally:
        peer.shutdown()
        peer.server_close()

emit("environment",os=platform.platform(),python=sys.version,sqlite=sqlite3.sqlite_version,mode=args.mode,seconds=args.seconds,pid=os.getpid())
if sys.platform=="win32":
    assert sys.version_info[:3]==(3,14,9) and sqlite3.sqlite_version=="3.53.1"
if args.mode=="stores":stores()
else:gateway()
emit("passed")
