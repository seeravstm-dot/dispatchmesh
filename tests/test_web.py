import json
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
from urllib.request import urlopen
from urllib.error import HTTPError
from dispatchmesh.store import Store
from dispatchmesh.web import handler
from .test_store import event

class WebTest(unittest.TestCase):
    def test_console_and_read_only_api(self):
        with TemporaryDirectory() as root:
            s=Store(Path(root),1)
            s.ingest([event()])
            with ThreadingHTTPServer(("127.0.0.1",0),handler(s,200)) as server:
                t=Thread(target=server.serve_forever,daemon=True)
                t.start()
                base=f"http://127.0.0.1:{server.server_port}"
                def read(route):
                    with urlopen(base+route,timeout=3) as response:
                        return response.headers,response.read()
                try:
                    self.assertIn(b"DISPATCHMESH",read("/")[1])
                    self.assertIn(b"lookup",read("/app.js")[1])
                    self.assertIn("default-src 'none'",read("/")[0]["Content-Security-Policy"])
                    self.assertEqual(json.loads(read("/api/summary")[1])["counts"]["shipments"],1)
                    self.assertEqual(json.loads(read("/api/shipment?id=SHIP")[1])["shipment"],"SHIP")
                    self.assertEqual(json.loads(read("/api/timeline?id=SHIP")[1])["events"][0]["event_id"],"e1")
                    with self.assertRaises(HTTPError) as ex:
                        read("/api/shipment?id=unknown")
                    self.assertEqual(ex.exception.code,404)
                finally:
                    server.shutdown()
                    t.join()
