"""Scheduled read-only activity on one disposable profile, in a separate interpreter."""
import json, os, sqlite3, time
from pathlib import Path

home = Path(__file__).resolve().parents[1]
started = time.time()
db = sqlite3.connect((home / "state.db").as_uri() + "?mode=ro", uri=True, timeout=5)
queries = 0
while time.time()-started < 4:
    db.execute("SELECT count(*) FROM messages_fts_trigram WHERE messages_fts_trigram MATCH 'probe'").fetchone()
    db.execute("SELECT count(*), sum(length(content)) FROM messages").fetchone()
    queries += 2
    time.sleep(0.01)
db.close()
with (home / "scan.jsonl").open("a", encoding="utf-8") as out:
    print(json.dumps(dict(pid=os.getpid(),started=started,finished=time.time(),queries=queries)),file=out)
print("Scheduled scan complete")
