"""Deterministic, deliberately out-of-order synthetic logistics traffic."""
from dataclasses import asdict
from itertools import islice
from .store import Event

NOW=1_800_000_000

def stream(shipments,replay=False):
    for i in range(shipments):
        key=f"S{i:09}"
        due=NOW-5_000+i%10_000
        cancelled=i%17==0
        holds=i%13==0
        late=i%7==0
        state="in_transit" if holds else "delivered"
        rows=(
          Event(key,"carrier",2,"C2",state,due+(15 if late else -25),due),
          Event(key,"crm",1,"A1","cancelled" if cancelled else ("created" if i%11==0 else state),due-1500,due),
          Event(key,"warehouse",1,"W1","packed" if i%19==0 else state,due-1000,due),
          Event(key,"carrier",1,"C1","in_transit",due-1600,due),
        )
        for e in rows:
            yield asdict(e)
        if replay and i%20==0:
            yield asdict(rows[0])
        if replay and i%1000==0:
            bad=asdict(rows[0])
            bad["status"]="created"
            yield bad

def chunks(rows,size=5000):
    if size <=0:
        raise ValueError("batch size must be positive")
    it=iter(rows)
    while section:=list(islice(it,size)):
        yield section
