"""Read-only local console. The ingest interface is the CLI."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from threading import Lock
from time import monotonic
from urllib.parse import parse_qs, urlsplit
from .store import KEY

STATIC=Path(__file__).with_name("static")
ASSETS={"/":("index.html","text/html"),"/app.js":("app.js","text/javascript"),"/style.css":("style.css","text/css")}

def handler(store,as_of):
    lock=Lock()
    cached_until=0
    cached=None
    class Handler(BaseHTTPRequestHandler):
        def send(self,status,body,mime):
            self.send_response(status)
            self.send_header("Content-Type",mime+"; charset=utf-8")
            self.send_header("Content-Length",str(len(body)))
            self.send_header("X-Content-Type-Options","nosniff")
            self.send_header("Content-Security-Policy","default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
            self.send_header("Cache-Control","no-store")
            self.end_headers()
            self.wfile.write(body)
        def response(self,status,body):
            self.send(status,json.dumps(body,ensure_ascii=False).encode(),"application/json")
        def do_GET(self):
            nonlocal cached_until,cached
            target=urlsplit(self.path)
            if target.path in ASSETS:
                name,mime=ASSETS[target.path]
                return self.send(200,(STATIC/name).read_bytes(),mime)
            if target.path=="/api/health":
                return self.response(200,{"service":"DispatchMesh","mode":"read-only","shards":store.shards})
            if target.path=="/api/summary":
                with lock:
                    if monotonic()>=cached_until:
                        cached=store.summary(as_of)
                        cached_until=monotonic()+30
                    snapshot=cached
                return self.response(200,snapshot)
            if target.path in {"/api/shipment","/api/timeline"}:
                try:
                    ident=parse_qs(target.query,max_num_fields=4).get("id",[""])[0]
                except ValueError:
                    return self.response(400,{"error":"invalid query"})
                if not KEY.fullmatch(ident):
                    return self.response(400,{"error":"invalid id"})
                if target.path=="/api/timeline":
                    return self.response(200,{"shipment":ident,"events":store.timeline(ident)})
                result=store.shipment(ident,as_of)
                return self.response(200 if result else 404,result or {"error":"shipment not found"})
            return self.response(404,{"error":"not found"})
    return Handler

def serve(store,as_of,port):
    with ThreadingHTTPServer(("127.0.0.1",port),handler(store,as_of)) as server:
        print(f"DispatchMesh: http://127.0.0.1:{server.server_port}",flush=True)
        server.serve_forever()
