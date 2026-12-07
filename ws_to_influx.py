#!/usr/bin/env python3
"""
ws_to_influx.py — stream gNB WebSocket metrics → InfluxDB 3 Core.

Produces the same measurements as the ocudu Telegraf stack:
  ue          tags: rnti, pci         fields: all scalar UE stats
  cell        tags: pci               fields: all scalar cell_metrics
  event_list  (no tags)               fields: event type, rnti, slot
  cu_cp       (no tags)               fields: top-level cu-cp scalars
  ngaps       tags: amf_name          fields: flattened NGAP stats
  rrcs        tags: gnb_du_id         fields: flattened RRC stats
  ofh         tags: pci               fields: flattened OFH cell stats

Usage:
    python ws_to_influx.py [--ws localhost:8001] [--url http://localhost:8081] [--bucket ocudu]
"""

import sys, time, json, argparse, threading, queue, http.client as _http
from datetime import datetime, timezone
import urllib.parse as _parse
import websocket


# ── InfluxDB line-protocol helpers ────────────────────────────────────────────

def _escape_tag(v: str) -> str:
    return str(v).replace(',', r'\,').replace('=', r'\=').replace(' ', r'\ ')


def _field_val(v) -> str | None:
    if isinstance(v, bool):
        return 'true' if v else 'false'
    if isinstance(v, int):
        return f'{v}i'
    if isinstance(v, float):
        if v != v:          # NaN guard
            return None
        return repr(v)
    if isinstance(v, str):
        escaped = v.replace('\\', '\\\\').replace('"', '\\"')
        return f'"{escaped}"'
    return None


def _ts_ns(ts: str) -> int:
    try:
        dt = datetime.fromisoformat(ts)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1e9)
    except Exception:
        return int(time.time() * 1e9)


def _lp(measurement: str, tags: dict, fields: dict, ts: int) -> str | None:
    tag_str = ','.join(
        f'{_escape_tag(k)}={_escape_tag(v)}' for k, v in sorted(tags.items()) if v
    )
    field_parts = []
    for k, v in fields.items():
        fv = _field_val(v)
        if fv is not None:
            field_parts.append(f'{_escape_tag(k)}={fv}')
    if not field_parts:
        return None
    name = measurement + (',' + tag_str if tag_str else '')
    return f'{name} {",".join(field_parts)} {ts}'


def _flatten(obj: dict, prefix: str = '') -> dict:
    """Flatten nested dict to slash-separated keys (matches Telegraf field_name_expansion)."""
    out = {}
    for k, v in obj.items():
        key = f'{prefix}/{k}' if prefix else k
        if isinstance(v, dict):
            out.update(_flatten(v, key))
        elif not isinstance(v, list):
            out[key] = v
    return out


# ── Metric → line-protocol lines ─────────────────────────────────────────────

def msg_to_lines(msg: dict, ts: int, gnb_id: str = '') -> list[str]:
    lines = []
    g = {'gnb_id': gnb_id} if gnb_id else {}

    # ── cells (scheduler metrics) ─────────────────────────────────────────
    for cell in msg.get('cells', []):

        # UE records
        for ue in cell.get('ue_list', []):
            rnti = ue.get('rnti')
            pci  = ue.get('pci')
            if rnti is None:
                continue
            fields = {
                k: v for k, v in ue.items()
                if k not in ('rnti', 'pci') and not isinstance(v, (dict, list))
            }
            lp = _lp('ue', {**g, 'rnti': str(rnti), 'pci': str(pci)}, fields, ts)
            if lp:
                lines.append(lp)

        # Cell metrics
        cm  = cell.get('cell_metrics', {})
        pci = cm.get('pci', 0)
        fields = {
            k: v for k, v in cm.items()
            if k != 'pci' and not isinstance(v, (dict, list))
        }
        if fields:
            lp = _lp('cell', {**g, 'pci': str(pci)}, fields, ts)
            if lp:
                lines.append(lp)

        # Event list
        for ev in cell.get('event_list', []):
            fields = {k: v for k, v in ev.items() if not isinstance(v, (dict, list))}
            lp = _lp('event_list', {**g}, fields, ts)
            if lp:
                lines.append(lp)

    # ── cu-cp ─────────────────────────────────────────────────────────────
    cucp = msg.get('cu-cp', {})
    if cucp:
        # Top-level scalars (exclude ngaps and rrcs sub-trees)
        fields = {
            k: v for k, v in cucp.items()
            if k not in ('ngaps', 'rrcs') and not isinstance(v, (dict, list))
        }
        if fields:
            lp = _lp('cu_cp', {**g}, fields, ts)
            if lp:
                lines.append(lp)

        # NGAP entries
        ngaps_obj = cucp.get('ngaps', {})
        ngap_top = {
            k: v for k, v in ngaps_obj.items()
            if k != 'ngap' and not isinstance(v, (dict, list))
        }
        for ngap in ngaps_obj.get('ngap', []):
            amf = ngap.get('amf_name', 'unknown')
            fields = _flatten({k: v for k, v in ngap.items() if k != 'amf_name'})
            fields.update(ngap_top)
            lp = _lp('ngaps', {**g, 'amf_name': amf}, fields, ts)
            if lp:
                lines.append(lp)

        # RRC entries
        rrcs_obj = cucp.get('rrcs', {})
        rrc_top = {
            k: v for k, v in rrcs_obj.items()
            if k != 'du' and not isinstance(v, (dict, list))
        }
        for du in rrcs_obj.get('du', []):
            gnb_du_id = str(du.get('gnb_du_id', 0))
            fields = _flatten({k: v for k, v in du.items() if k != 'gnb_du_id'})
            fields.update(rrc_top)
            lp = _lp('rrcs', {**g, 'gnb_du_id': gnb_du_id}, fields, ts)
            if lp:
                lines.append(lp)

    # ── ru / ofh ──────────────────────────────────────────────────────────
    for cell in msg.get('ru', {}).get('ofh', {}).get('cells', []):
        pci    = cell.get('pci', 0)
        fields = _flatten({k: v for k, v in cell.items() if k != 'pci'})
        lp = _lp('ofh', {**g, 'pci': str(pci)}, fields, ts)
        if lp:
            lines.append(lp)

    # ── du (MAC DL latency per cell — present even without UEs) ──────────
    for dl_cell in msg.get('du', {}).get('du_high', {}).get('mac', {}).get('dl', []):
        pci    = dl_cell.get('pci', 0)
        fields = {k: v for k, v in dl_cell.items() if k != 'pci' and not isinstance(v, (dict, list))}
        if fields:
            lp = _lp('du_mac', {**g, 'pci': str(pci)}, fields, ts)
            if lp:
                lines.append(lp)

    # ── app_resource_usage (CPU/memory/power — always present) ────────────
    aru = msg.get('app_resource_usage', {})
    if aru:
        fields = {k: v for k, v in aru.items() if not isinstance(v, (dict, list))}
        if fields:
            lp = _lp('gnb_resources', {**g}, fields, ts)
            if lp:
                lines.append(lp)

    # ── du_low (PHY layer throughput/latency — always present) ────────────
    du_low = msg.get('du_low', {})
    if du_low:
        fields = _flatten(du_low)
        if fields:
            lp = _lp('du_low', {**g}, fields, ts)
            if lp:
                lines.append(lp)

    return lines


# ── Background InfluxDB writer thread ─────────────────────────────────────────
# The WebSocket callback puts lines into this queue (never blocks on InfluxDB).
# The writer thread drains it and makes HTTP calls via a persistent connection.

_write_queue: queue.Queue = queue.Queue(maxsize=2000)


def _writer_loop(host: str, port: int, path: str) -> None:
    conn: _http.HTTPConnection | None = None
    while True:
        # Drain up to 50 lines per batch (or wait up to 0.2s for the first)
        batch: list[str] = []
        try:
            batch.append(_write_queue.get(timeout=0.2))
        except queue.Empty:
            continue
        while len(batch) < 50:
            try:
                batch.append(_write_queue.get_nowait())
            except queue.Empty:
                break

        body = '\n'.join(batch).encode()
        for attempt in range(3):
            try:
                if conn is None:
                    conn = _http.HTTPConnection(host, port, timeout=5)
                conn.request('POST', path, body=body,
                             headers={'Content-Type': 'text/plain; charset=utf-8'})
                resp = conn.getresponse()
                resp.read()
                if resp.status >= 400:
                    print(f'[influx] HTTP {resp.status}', file=sys.stderr, flush=True)
                break
            except Exception as e:
                print(f'[influx] write error (attempt {attempt+1}): {e}',
                      file=sys.stderr, flush=True)
                try:
                    conn.close()
                except Exception:
                    pass
                conn = None
                time.sleep(0.5)


# ── WebSocket loop ────────────────────────────────────────────────────────────

def run(ws_addr: str, url: str, bucket: str, gnb_id: str = '') -> None:
    parsed  = _parse.urlparse(url)
    host    = parsed.hostname or 'localhost'
    port    = parsed.port or 8081
    path    = f'/api/v3/write_lp?db={_parse.quote(bucket)}&precision=nanosecond'
    print(f'[ws_to_influx] ws://{ws_addr} → {url}  bucket={bucket}  gnb_id={gnb_id!r}', flush=True)

    # Start background writer
    t = threading.Thread(target=_writer_loop, args=(host, port, path), daemon=True)
    t.start()

    def on_open(ws):
        ws.send(json.dumps({'cmd': 'metrics_subscribe'}))

    def on_message(_ws, message: str):
        try:
            data = json.loads(message)
        except json.JSONDecodeError:
            return
        if 'cmd' in data:
            return  # subscription ack
        ts_str = data.get('timestamp', '')
        ns     = _ts_ns(ts_str) if ts_str else int(time.time() * 1e9)
        for line in msg_to_lines(data, ns, gnb_id):
            try:
                _write_queue.put_nowait(line)
            except queue.Full:
                pass  # drop oldest if queue full rather than block

    def on_error(_ws, err):
        print(f'[ws_to_influx] ws error: {err}', file=sys.stderr, flush=True)

    ws_app = websocket.WebSocketApp(
        f'ws://{ws_addr}',
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
    )
    while True:
        ws_app.run_forever()
        time.sleep(1)


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(description='gNB WebSocket → InfluxDB 3 metrics bridge')
    ap.add_argument('--ws',     default='localhost:8001',       help='WebSocket host:port')
    ap.add_argument('--url',    default='http://localhost:8081', help='InfluxDB 3 base URL')
    ap.add_argument('--bucket', default='ocudu',                help='InfluxDB database/bucket')
    ap.add_argument('--gnb-id', default='gnb0',                 help='gNB ID tag value')
    args = ap.parse_args()
    run(args.ws, args.url, args.bucket, args.gnb_id)


if __name__ == '__main__':
    main()
