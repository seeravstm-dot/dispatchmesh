# DispatchMesh

DispatchMesh is a runnable reference implementation of shipment reconciliation across warehouse, CRM and carrier feeds. It preserves per-source event histories, holds conflicting payloads for review, prevents late arrivals from replacing newer versions, and surfaces overdue shipments in a local operator console.

Run from the repository root with Python 3.11+:

```sh
python -m dispatchmesh ingest --db local-data examples/shipments.jsonl
python -m dispatchmesh serve --db local-data
python -m unittest discover -v
```

Open http://127.0.0.1:8077 and inspect `EXAMPLE-01`. The CRM reports cancellation, while the carrier reports a late delivery; both signals remain visible. The repeat is ignored and the altered payload is quarantined.

A recorded single-machine benchmark processes 2,000,000 unique synthetic events for 500,000 shipments, ignores 1,025,000 repeats and isolates 500 conflicting inputs. Two recorded runs agree on every count, quarantine total and integrity check, and differ only in wall time: [Linux on NVMe](../benchmarks/local-2m.json) at 46.1 s and [a Windows laptop](../benchmarks/local-2m-windows.json) at 141.3 s. The spread is the disk, not the logic, which is why a figure here is quoted with the machine it came from. This is neither a client deployment nor a billion-event benchmark. See [the architecture](architecture.md) for consistency boundaries and a proposed production path.
