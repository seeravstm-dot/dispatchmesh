import argparse
import json
from pathlib import Path
import platform
import sqlite3
from time import perf_counter
from .scenario import NOW, chunks, stream
from .store import Store

def feed(store, rows, batch):
    totals=dict(inserted=0,duplicates=0,conflicts=0)
    for block in chunks(rows,batch):
        for key,count in store.ingest(block).items():
            totals[key]+=count
    return totals

def benchmark(root,n,shards,batch):
    root=Path(root)
    if root.exists() and any(root.iterdir()):
        raise ValueError("benchmark requires an empty data directory")
    start=perf_counter()
    initial=feed(Store(root,shards),stream(n//2),batch)
    midpoint=perf_counter()
    store=Store(root)
    resumed=feed(store,stream(n,True),batch)
    end=perf_counter()
    summary=store.summary(NOW,8)
    audited=store.audit()
    verified=perf_counter()
    counts=summary["counts"]
    assert initial["inserted"]==4*(n//2)
    assert resumed["inserted"]==4*(n-n//2)
    copies=(n+19)//20
    conflicts=(n+999)//1000
    assert resumed["duplicates"]==4*(n//2)+copies
    assert resumed["conflicts"]==counts["quarantined"]==conflicts
    assert counts["shipments"]==n and counts["journal_events"]==4*n
    assert all(r["integrity"]=="ok" and not r["head_mismatches"] and not r["orphan_heads"] for r in audited)
    return {
        "dataset":"synthetic, deterministic","python":platform.python_version(),"sqlite":sqlite3.sqlite_version,
        "shards":shards,"batch":batch,"partial":initial,"resume":resumed,"summary":summary,"audit":audited,
        "live_files_bytes":sum(p.stat().st_size for p in root.iterdir() if p.is_file()),
        "seconds":{"initial":round(midpoint-start,3),"replayed":round(end-midpoint,3),
                   "report_and_audit":round(verified-end,3),"end_to_end":round(verified-start,3)}
    }

def main():
    parser=argparse.ArgumentParser(prog="python -m dispatchmesh")
    cmd=parser.add_subparsers(dest="command",required=True)
    for name in ("benchmark","ingest","report","audit","shipment","serve","quarantine","rebuild"):
        p=cmd.add_parser(name)
        p.add_argument("--db",required=True)
        if name in ("benchmark","ingest"):
            p.add_argument("--shards",type=int)
            p.add_argument("--batch",type=int,default=5000)
        if name=="benchmark":p.add_argument("--shipments",type=int,default=10000)
        if name=="ingest":p.add_argument("input",type=Path)
        if name in ("report","shipment","serve"):p.add_argument("--as-of",type=int,default=NOW)
        if name=="shipment":p.add_argument("id")
        if name=="quarantine":p.add_argument("--limit",type=int,default=50)
        if name=="serve":p.add_argument("--port",type=int,default=8077)
    a=parser.parse_args()
    if a.command=="benchmark":
        if a.shipments<1:parser.error("shipments must be positive")
        result=benchmark(a.db,a.shipments,4 if a.shards is None else a.shards,a.batch)
    elif a.command=="ingest":
        with a.input.open(encoding="utf-8") as f:
            result=feed(Store(a.db,a.shards),(json.loads(line) for line in f if line.strip()),a.batch)
    else:
        if not (Path(a.db)/"layout.json").is_file():
            parser.error("data directory is not initialized")
        db=Store(a.db)
        if a.command=="serve":
            from .web import serve
            serve(db,a.as_of,a.port)
            return
        if a.command=="quarantine":result=db.quarantine(a.limit)
        if a.command=="rebuild":
            db.rebuild_heads()
            result={"rebuilt_shards":db.shards}
        if a.command=="report":result=db.summary(a.as_of)
        if a.command=="audit":
            result=db.audit()
            print(json.dumps(result,indent=2))
            return 1 if any(r["integrity"]!="ok" or r["head_mismatches"] or r["orphan_heads"] for r in result) else 0
        if a.command=="shipment":result=db.shipment(a.id,a.as_of)
    print(json.dumps(result,indent=2,ensure_ascii=False))
    return 0

if __name__=="__main__":
    raise SystemExit(main())
