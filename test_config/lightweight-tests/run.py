"""One baseline mirror, one live PCS process, chronological black-box evidence."""
import argparse
import hashlib
import importlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import tomllib
import urllib.error
import urllib.request
from contextlib import closing
from datetime import datetime, timezone

HERE = Path(__file__).resolve().parent
BASE = HERE.parent / "provider-benchmark"
APP = HERE.parents[1] / "dev/target/release/pcs-app.exe"


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def manifest(root):
    return {str(p.relative_to(root)): digest(p) for p in root.rglob("*") if p.is_file()}


def save(path, obj):
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")


def control_ports():
    with socket.socket() as public, socket.socket() as debug:
        public.bind(("127.0.0.1", 0))
        debug.bind(("127.0.0.1", 0))
        return public.getsockname()[1], debug.getsockname()[1]


class Session:
    def __init__(self, public_port, debug_port, folder, db):
        self.public_url = f"http://127.0.0.1:{public_port}"
        self.debug_url = f"http://127.0.0.1:{debug_port}"
        self.folder, self.db = folder, db
        self.events, self.anon_events, self.shared = [], [], {}
        self.started, self.stage, self.turns = time.monotonic(), "startup", []
        self.lock, self.threads = threading.Lock(), []
        self.sleep = time.sleep
        self.closing = False

    def log(self, name, **fields):
        record = {"t":round(time.monotonic()-self.started,3),"stage":self.stage,**fields}
        with self.lock:
            with (self.folder / (name+".jsonl")).open("a",encoding="utf-8") as f:
                f.write(json.dumps(record,ensure_ascii=False)+"\n")

    def request(self, path, body=None, auth=True, log=True):
        headers={"Content-Type":"application/json"}
        data=None if body is None else json.dumps(body,ensure_ascii=False).encode()
        url = self.debug_url if auth else self.public_url
        req=urllib.request.Request(url+path, data=data, headers=headers)
        opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with opener.open(req,timeout=50) as r:
                status,raw=r.status,r.read()
        except urllib.error.HTTPError as e:
            self.log("requests",path=path,auth=auth,request=body,status=e.code)
            raise
        obj=json.loads(raw) if raw else None
        if log:
            self.log("requests",path=path,auth=auth,request=body,status=status,response=obj)
        return obj

    def get(self,path,auth=True):
        return self.request(path,auth=auth)

    def post(self,path,body,auth=True):
        return self.request(path,body,auth=auth)

    def mark(self,label):
        obj=self.request("/api/v1/state",log=False)
        self.log("snapshots",label=label,state=obj)
        return obj

    def observe(self,auth):
        ready=threading.Event()
        def reader():
            url = self.debug_url if auth else self.public_url
            req=urllib.request.Request(url+"/api/v1/events/stream")
            stream="events-authorized" if auth else "events-public"
            try:
                opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
                with opener.open(req,timeout=35) as r:
                    ready.set()
                    event_type=""
                    for raw in r:
                        line=raw.decode().rstrip("\r\n")
                        if line.startswith("event:"):
                            event_type=line[6:].strip()
                        elif line.startswith("data:"):
                            obj=json.loads(line[5:].strip())
                            if event_type!="telemetry":
                                obj={event_type:obj}
                            (self.events if auth else self.anon_events).append(obj)
                            self.log(stream,event=obj)
                if not self.closing:
                    self.log(stream,observer_error="premature EOF")
            except Exception as ex:
                if not self.closing:
                    self.log(stream,observer_error=type(ex).__name__)
        thread=threading.Thread(target=reader,daemon=True)
        self.threads.append(thread)
        thread.start()
        if not ready.wait(6):
            raise RuntimeError("SSE subscription failed")

    def say(self,arena,text,integrity="PrincipalVerified",anchor=None):
        start=time.monotonic()
        index=len(self.events)
        body={"arena_key":arena,"content":text,"as_integrity":integrity}
        if anchor:
            body["sender_anchor"]=anchor
        seq=self.post("/api/v1/control/percept",body)["arena_seq"]
        last_terminal=None
        while True:
            window=self.events[index:]
            get=lambda key:[e[key] for e in window if key in e and e[key].get("arena_key")==arena]
            waves=[x for x in get("ConsciousWaveBroadcast") if x["trigger_seq"]==seq]
            ids={x["wave_id"] for x in waves}
            outcomes=[x for x in get("OutcomeVerified") if x["wave_id"] in ids]
            attention=[x for x in get("AttentionAssessed") if x["trigger_seq"]==seq]
            terminal=outcomes or (attention and not attention[-1]["passed"]) or (waves and not waves[-1]["action_ids"])
            if terminal and last_terminal is None:
                last_terminal=time.monotonic()
            if last_terminal and time.monotonic()-last_terminal>=1.0:
                break
            if time.monotonic()-start>45:
                break
            time.sleep(.15)
        segments=[x for x in get("SpeechSegmentDelivered") if x["arena_seq"]==seq]
        result={"seq":seq,"arena":arena,"events":window,"delivered":[x["text"] for x in segments],
                "outcomes":outcomes,"window_seconds":round(time.monotonic()-start,3)}
        self.turns.append({"stage":self.stage,"text":text,"integrity":integrity,"anchor":anchor,**result})
        self.log("turns",**self.turns[-1])
        return result


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--out",type=Path,required=True)
    args=parser.parse_args()
    out=args.out.resolve()
    out.mkdir(parents=True,exist_ok=False)
    original=manifest(BASE)
    result={"baseline":str(BASE),"binary_sha256":digest(APP),"began_utc":datetime.now(timezone.utc).isoformat(),"stages":{}}
    with tempfile.TemporaryDirectory(prefix="pcs-continuity-") as work:
        mirror=Path(work)
        runpy.run_path(str(BASE/"set-provider-tokens.py"))["restrict_directory"](mirror)
        shutil.copytree(BASE,mirror,dirs_exist_ok=True)
        result["mirror_verified"]=manifest(mirror)==original
        if not result["mirror_verified"]:
            raise RuntimeError("source changed during mirror")
        cfg=mirror/"config/runtime.toml"
        config=tomllib.loads(cfg.read_text(encoding="utf-8"))
        db=(mirror/config["sqlite_path"]).resolve()
        if not db.is_relative_to(mirror.resolve()):
            raise ValueError("database must belong to mirror")
        result["active_db_existed_at_start"]=db.exists()
        port, debug_port = control_ports()
        raw,count=re.subn(r'(?m)^bind_addr\s*=\s*"127\.0\.0\.1:\d+"',f'bind_addr = "127.0.0.1:{port}"',cfg.read_text(encoding="utf-8"))
        if count!=1:
            raise ValueError("expected one local control binding")
        cfg.write_text(raw,encoding="utf-8")
        s=Session(port,debug_port,out,db)
        with (out/"pcs-stdout.txt").open("wb") as stdout:
            proc=subprocess.Popen([APP,"--config",str(cfg.parent),"--local-debug-control",str(debug_port)],cwd=mirror,env={**os.environ,"RUST_LOG":"off"},stdin=subprocess.PIPE,stdout=stdout,stderr=subprocess.DEVNULL)
            result["pid"]=proc.pid
            save(out/"run.json", result)
            try:
                for i in range(100):
                    if proc.poll() is not None:
                        raise RuntimeError("PCS exited during startup")
                    try:
                        s.request("/api/v1/health",log=False)
                        break
                    except OSError:
                        s.sleep(.12)
                else:
                    raise RuntimeError("health unavailable")
                s.observe(True)
                s.observe(False)
                s.mark("baseline")
                for name in ("emotion","memory","recall","arenas"):
                    s.stage=name
                    print("START",name,flush=True)
                    s.mark(name+"-start")
                    try:
                        stage=importlib.import_module("cases."+name).run(s)
                    except Exception as ex:
                        import traceback
                        stage={"harness_error":type(ex).__name__,"location":[f"{Path(f.filename).name}:{f.lineno}" for f in traceback.extract_tb(ex.__traceback__)]}
                    result["stages"][name]=stage
                    s.mark(name+"-end")
                    save(out/(name+".json"),stage)
                    print("END",name, "ERROR" if "harness_error" in stage else "recorded",flush=True)
                s.stage="closing"
                s.sleep(3)
                s.mark("final")
            finally:
                s.closing=True
                try:
                    proc.communicate(b":quit\n",timeout=25)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    result["forced_shutdown"]=True
                for t in s.threads:
                    t.join(timeout=2)
                result["process_exit"]=proc.returncode
                result["turn_count"]=len(s.turns)
                save(out/"run.json",result)
        if db.is_file():
            import sqlite3
            with closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)) as source, closing(sqlite3.connect(out/"final-memory.sqlite3")) as target:
                source.backup(target)
        result["turn_count"]=len(s.turns)
    result["baseline_unchanged"]=manifest(BASE)==original
    result["finished_utc"]=datetime.now(timezone.utc).isoformat()
    save(out/"run.json",result)
    print("DONE",out,flush=True)

if __name__=="__main__":
    main()

