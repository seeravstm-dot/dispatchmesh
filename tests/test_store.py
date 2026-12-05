from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest
from dispatchmesh.__main__ import benchmark
from dispatchmesh.store import Store

def event(shipment="SHIP",source="carrier",seq=1,event_id="e1",status="in_transit",happened=90,due=100):
    return locals()

class StoreTest(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.store=Store(self.root,4)

    def test_reopen_duplicates(self):
        e=event()
        self.assertEqual(self.store.ingest([e])["inserted"],1)
        self.assertEqual(Store(self.root).ingest([e])["duplicates"],1)

    def test_late_events_cannot_regress_head(self):
        old=event()
        newer=event(seq=2,event_id="e2",status="delivered",happened=111)
        self.store.ingest([newer,old])
        s=self.store.shipment("SHIP",200)
        self.assertEqual(s["state"],"delivered")
        self.assertIn("late_delivery",s["flags"])

    def test_conflicting_payloads_quarantined_once(self):
        inputs=[event(),event(status="packed"),event(event_id="other")]
        self.assertEqual(self.store.ingest(inputs)["conflicts"],2)
        self.store.ingest(inputs)
        self.assertEqual(self.store.summary(200)["counts"]["quarantined"],2)
        self.assertEqual({r["reason"] for r in self.store.quarantine()},
                         {"event_id_changed","sequence_collision"})
        self.assertEqual(self.store.shipment("SHIP",200)["state"],"in_transit")

    def test_duplicate_key_scoped_to_source_and_shipment(self):
        cases=[event(),event(source="crm"),event(shipment="OTHER")]
        self.assertEqual(self.store.ingest(cases)["inserted"],3)

    def test_invalid_batch_does_not_write_valid_prefix(self):
        with self.assertRaises(ValueError):
            self.store.ingest([event(),event(seq=True)])
        self.assertIsNone(self.store.shipment("SHIP",100))

    def test_concurrent_ingest_once(self):
        with ThreadPoolExecutor(8) as pool:
            rows=list(pool.map(lambda _:self.store.ingest([event()]),range(40)))
        self.assertEqual(sum(r["inserted"] for r in rows),1)
        self.assertEqual(sum(r["duplicates"] for r in rows),39)

    def test_crm_due_and_terminal_conflicts(self):
        self.store.ingest([event(source="crm",status="cancelled",due=80),
                           event(status="delivered",happened=90)])
        s=self.store.shipment("SHIP",200)
        self.assertEqual(s["due"],80)
        self.assertIn("terminal_conflict",s["flags"])
        self.assertIn("deadline_divergence",s["flags"])
        self.assertIn("late_delivery",s["flags"])

    def test_active_deadline_boundary(self):
        self.store.ingest([event()])
        self.assertNotIn("overdue_open",self.store.shipment("SHIP",100)["flags"])
        self.assertIn("overdue_open",self.store.shipment("SHIP",101)["flags"])

    def test_projection_rebuild(self):
        self.store.ingest([event(),event(seq=2,event_id="e2",status="delivered")])
        expected=self.store.shipment("SHIP",100)
        with closing(self.store._db(self.store.shard("SHIP"))) as db, db:
            db.execute("UPDATE source_heads SET status='packed'")
        self.assertEqual(sum(r["head_mismatches"] for r in self.store.audit()),1)
        self.store.rebuild_heads()
        self.assertEqual(expected,self.store.shipment("SHIP",100))
        self.assertTrue(all(r["head_mismatches"]==0 for r in self.store.audit()))

    def test_fault_rolls_back_journal_and_projection_together(self):
        with closing(self.store._db(self.store.shard("SHIP"))) as db, db:
            db.execute("CREATE TRIGGER failure BEFORE INSERT ON source_heads BEGIN SELECT RAISE(ABORT,'forced'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.ingest([event()])
        self.assertEqual(self.store.summary(200)["counts"]["journal_events"],0)

    def test_manifest_locks_shard_count(self):
        with self.assertRaises(ValueError):
            Store(self.root,2)

    def test_benchmark_validates_counts(self):
        stats=benchmark(self.root/"bench",501,2,400)["summary"]["counts"]
        self.assertEqual(stats["journal_events"],2004)
        self.assertEqual(stats["quarantined"],1)

    def test_process_exit_discards_inflight_and_preserves_commits(self):
        import subprocess
        import sys
        fragment = """
from dispatchmesh.store import Store
from tests.test_store import event
import os, sys
s=Store(sys.argv[1])
s.ingest([event()])
db=s._db(s.shard("SHIP"))
db.execute("BEGIN IMMEDIATE")
db.execute("UPDATE source_heads SET status='cancelled'")
os._exit(97)
"""
        process=subprocess.run([sys.executable,"-c",fragment,str(self.root)],check=False)
        self.assertEqual(process.returncode,97)
        after=Store(self.root)
        self.assertEqual(after.shipment("SHIP",99)["state"],"in_transit")
        self.assertEqual(after.ingest([event()])["duplicates"],1)
        self.assertTrue(all(x["head_mismatches"]==0 for x in after.audit()))
