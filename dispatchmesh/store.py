from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
import hashlib
import json
from itertools import groupby
from pathlib import Path
import re
import sqlite3

SOURCE = ("warehouse", "crm", "carrier")
STATUSES = ("created", "packed", "in_transit", "delivered", "cancelled")
PROGRESS = {state: i for i, state in enumerate(STATUSES[:-1])}
KEY = re.compile(r"[A-Za-z0-9._:-]{1,100}\Z")
SCHEMA = """
CREATE TABLE IF NOT EXISTS journal (
 shipment TEXT NOT NULL, source TEXT NOT NULL, seq INTEGER NOT NULL,
 event_id TEXT NOT NULL, status TEXT NOT NULL, happened INTEGER NOT NULL,
 due INTEGER NOT NULL, digest TEXT NOT NULL,
 PRIMARY KEY(shipment,source,event_id), UNIQUE(shipment,source,seq)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_heads (
 shipment TEXT NOT NULL, source TEXT NOT NULL, seq INTEGER NOT NULL,
 event_id TEXT NOT NULL, status TEXT NOT NULL, happened INTEGER NOT NULL,
 due INTEGER NOT NULL, PRIMARY KEY(shipment,source)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS conflicts (
 shipment TEXT NOT NULL, source TEXT NOT NULL, event_id TEXT NOT NULL,
 seq INTEGER NOT NULL, digest TEXT NOT NULL, reason TEXT NOT NULL,
 raw TEXT NOT NULL, PRIMARY KEY(shipment,source,event_id,seq,digest)
) WITHOUT ROWID;
"""
HEAD_SQL = """INSERT INTO source_heads VALUES(?,?,?,?,?,?,?)
ON CONFLICT(shipment,source) DO UPDATE SET seq=excluded.seq,
 event_id=excluded.event_id,status=excluded.status,happened=excluded.happened,due=excluded.due
 WHERE excluded.seq>source_heads.seq"""

@dataclass(frozen=True)
class Event:
    shipment: str
    source: str
    seq: int
    event_id: str
    status: str
    happened: int
    due: int

    @classmethod
    def parse(cls, raw):
        if not isinstance(raw,dict) or set(raw) != set(cls.__annotations__):
            raise ValueError("event schema mismatch")
        e=cls(**raw)
        if (not isinstance(e.shipment,str) or not KEY.fullmatch(e.shipment)
            or not isinstance(e.event_id,str) or not KEY.fullmatch(e.event_id)):
            raise ValueError("invalid shipment or event ID")
        if e.source not in SOURCE or e.status not in STATUSES:
            raise ValueError("invalid source or status")
        for name in ("seq","happened","due"):
            x=getattr(e,name)
            if type(x) is not int or not 0 < x <= (2**63-1 if name=="seq" else 253402300799):
                raise ValueError(f"invalid integer: {name}")
        return e

def _encode(e):
    return json.dumps(e.__dict__,sort_keys=True,separators=(",",":"))

class Store:
    def __init__(self,root,shards=None):
        self.root=Path(root)
        self.root.mkdir(parents=True,exist_ok=True)
        manifest=self.root/"layout.json"
        if manifest.exists():
            actual=json.loads(manifest.read_text())["shards"]
            if shards is not None and shards!=actual:
                raise ValueError("shard count is immutable for an existing directory")
            self.shards=actual
        else:
            self.shards=4 if shards is None else shards
            if type(self.shards) is not int or not 1<=self.shards<=256:
                raise ValueError("shards must be an integer from 1 to 256")
            try:
                with manifest.open("x") as out:
                    json.dump({"shards":self.shards},out)
            except FileExistsError:
                raise RuntimeError("initialize a new store with one process")
        for i in range(self.shards):
            with closing(self._db(i)) as db:
                db.execute("PRAGMA journal_mode=WAL")
                db.executescript(SCHEMA)

    def shard(self,shipment):
        return int.from_bytes(hashlib.blake2b(shipment.encode(),digest_size=8).digest(),"big")%self.shards

    def _db(self,i):
        return sqlite3.connect(self.root/f"partition-{i:03}.sqlite3",timeout=30)

    def ingest(self,events):
        groups=defaultdict(list)
        for raw in events:
            e=Event.parse(raw)
            groups[self.shard(e.shipment)].append(e)
        totals=dict(inserted=0,duplicates=0,conflicts=0)
        for i,events in groups.items():
            with closing(self._db(i)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                for e in events:
                    raw=_encode(e)
                    digest=hashlib.sha256(raw.encode()).hexdigest()
                    key=(e.shipment,e.source)
                    result=db.execute(
                        "INSERT OR IGNORE INTO journal VALUES(?,?,?,?,?,?,?,?)",
                        (*key,e.seq,e.event_id,e.status,e.happened,e.due,digest))
                    if result.rowcount:
                        db.execute(HEAD_SQL,(*key,e.seq,e.event_id,e.status,e.happened,e.due))
                        totals["inserted"]+=1
                    else:
                        old=db.execute("SELECT digest FROM journal WHERE shipment=? AND source=? AND event_id=?",(*key,e.event_id)).fetchone()
                        if old and old[0]==digest:
                            totals["duplicates"]+=1
                        else:
                            reason="event_id_changed" if old else "sequence_collision"
                            db.execute("INSERT OR IGNORE INTO conflicts VALUES(?,?,?,?,?,?,?)",
                                       (*key,e.event_id,e.seq,digest,reason,raw))
                            totals["conflicts"]+=1
        return totals

    def shipment(self, key, now):
        with closing(self._db(self.shard(key))) as db:
            rows=db.execute("SELECT source,status,happened,due,seq FROM source_heads WHERE shipment=? ORDER BY source",(key,)).fetchall()
        return classify(key,rows,now) if rows else None

    def timeline(self,key,limit=40):
        if not 1<=limit<=100:
            raise ValueError("timeline limit must be 1-100")
        with closing(self._db(self.shard(key))) as db:
            db.row_factory=sqlite3.Row
            entries=db.execute("""
                SELECT source,seq,event_id,status,happened,due FROM journal
                WHERE shipment=? ORDER BY happened DESC,source,seq DESC LIMIT ?
            """,(key,limit))
            return [dict(r) for r in entries]
    def summary(self, now, sample_limit=15):
        counts=defaultdict(int)
        examples=[]
        for i in range(self.shards):
            with closing(self._db(i)) as db:
                db.execute("BEGIN")
                cur=db.execute("SELECT shipment,source,status,happened,due,seq FROM source_heads ORDER BY shipment,source")
                for shipment, group in groupby(cur,lambda r:r[0]):
                    result=classify(shipment,[r[1:] for r in group],now)
                    counts["shipments"]+=1
                    counts[result["state"]]+=1
                    for f in result["flags"]:
                        counts[f]+=1
                    if result["flags"] and len(examples)<sample_limit:
                        examples.append(result)
                counts["journal_events"]+=db.execute("SELECT count(*) FROM journal").fetchone()[0]
                counts["quarantined"]+=db.execute("SELECT count(*) FROM conflicts").fetchone()[0]
        return {"as_of":now,"counts":dict(sorted(counts.items())),"examples":examples}

    def quarantine(self, sample_limit=50):
        if not 1 <= sample_limit <= 1000:
            raise ValueError("quarantine limit must be from 1 to 1000")
        result=[]
        for i in range(self.shards):
            with closing(self._db(i)) as db:
                db.row_factory=sqlite3.Row
                rows=db.execute("SELECT shipment,source,event_id,seq,reason,raw FROM conflicts ORDER BY shipment,source,event_id,seq LIMIT ?",(sample_limit-len(result),))
                result.extend({**dict(r),"shard":i} for r in rows)
            if len(result)>=sample_limit:
                break
        return result

    def rebuild_heads(self):
        for i in range(self.shards):
            with closing(self._db(i)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                db.execute("DELETE FROM source_heads")
                db.execute("""
                    INSERT INTO source_heads
                    SELECT j.shipment,j.source,j.seq,j.event_id,j.status,j.happened,j.due
                    FROM journal j JOIN (
                        SELECT shipment,source,max(seq) AS seq FROM journal GROUP BY shipment,source
                    ) latest USING(shipment,source,seq)
                """)
    def audit(self):
        result=[]
        for i in range(self.shards):
            with closing(self._db(i)) as db:
                db.execute("BEGIN")
                mismatch=db.execute("""
                    WITH latest AS (SELECT shipment,source,max(seq) AS newest
                    FROM journal GROUP BY shipment,source)
                    SELECT count(*) FROM latest l JOIN journal j
                    ON j.shipment=l.shipment AND j.source=l.source AND j.seq=l.newest
                    LEFT JOIN source_heads h ON h.shipment=l.shipment AND h.source=l.source
                    WHERE h.seq IS NULL OR j.seq!=h.seq OR j.event_id!=h.event_id
                     OR j.status!=h.status OR j.happened!=h.happened OR j.due!=h.due
                """).fetchone()[0]
                orphan=db.execute("""
                    SELECT count(*) FROM source_heads h LEFT JOIN journal j
                    ON j.shipment=h.shipment AND j.source=h.source AND j.seq=h.seq
                    WHERE j.seq IS NULL
                """).fetchone()[0]
                result.append({"shard":i,"integrity":db.execute("PRAGMA quick_check").fetchone()[0],
                               "head_mismatches":mismatch,"orphan_heads":orphan})
        return result

def classify(shipment,rows,now):
    by={r[0]:r for r in rows}
    authority=by.get("carrier") or by.get("warehouse") or by["crm"]
    state=authority[1]
    due=by.get("crm",authority)[3]
    flags=[]
    if len(by)<len(SOURCE):
        flags.append("missing_source")
    values={r[1] for r in rows}
    if len(values)>1:
        flags.append("status_divergence")
    if len({r[3] for r in rows})>1:
        flags.append("deadline_divergence")
    if "cancelled" in values and "delivered" in values:
        flags.append("terminal_conflict")
    if state=="delivered" and authority[2]>due:
        flags.append("late_delivery")
    if state not in {"delivered","cancelled"} and now>due:
        flags.append("overdue_open")
    return {"shipment":shipment,"state":state,"authority":authority[0],"due":due,"flags":flags,
            "sources":{r[0]:{"status":r[1],"happened":r[2],"seq":r[4]} for r in rows}}

