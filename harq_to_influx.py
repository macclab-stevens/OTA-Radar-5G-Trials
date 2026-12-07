#!/usr/bin/env python3
"""
harq_to_influx.py — tail gnb.log and stream DL HARQ slot ACK/NACK to InfluxDB 3.

Purpose
    Feed the Grafana "Slot Interference" dashboard with real-time DL HARQ
    outcomes per DL-TX slot, so radar jamming (20s on / 10s off, PRF 100 Hz)
    shows up as NACK bursts on the jammed slot(s).

Correlation logic (validated against analyze_harq.py)
    PHY PDSCH line carries the DL-TX slot, the HARQ process id and k1:
        [PHY ] [D] [168.13] PDSCH: rnti=0x4601 h_id=7 k1=5 ... tbs=5889
    The matching HARQ-ACK (k1 slots later, on a UL slot) carries the outcome:
        - HARQ-ACK: ue=0 rnti=0x4601 slot_rx=168.18 h_id=7 ack=1 tbs=5889
    h_id is reused every frame, so a (rnti, h_id) FIFO desyncs the moment a single
    PDSCH or ACK is missed (e.g. after the freshness skip), smearing one jammed
    slot onto a neighbour. Instead we match EXACTLY: a PDSCH at absolute slot
    (sfn*20 + slot) expects its ACK at (sfn*20 + slot + k1). We index buffered
    PDSCH by that expected absolute ACK-slot and, when the HARQ-ACK arrives at
    slot_rx, look it up directly — order-independent and desync-proof. Each
    ACK/NACK is then recorded against the DL slot it was sent on (0..19), NOT the
    UL slot the ACK arrived on. Unmatched ACKs are dropped (never guessed).

Measurement written
    harq_ack   tags: rnti   fields: ack(int 0/1/2), tbs(int), slot_sub(int 0-19), h_id(int)

Architecture (keeps up with a ~3 MB/s log without ever lagging)
    - Reader (main thread): always tails the live end of the file. If it ever
      falls behind by more than MAX_BACKLOG bytes it jumps forward to the end,
      trading completeness for freshness (this is a live monitor, not an archive).
    - Writer (background thread): drains a queue and POSTs to InfluxDB over a
      persistent HTTP connection. The reader never blocks on the network.
    - Single instance: a pidfile lock prevents two copies racing on one file.

Usage:
    python harq_to_influx.py [/path/to/gnb.log] [--url URL] [--bucket NAME] [--poll S]
"""

import sys, os, re, time, atexit, argparse, threading, queue
import http.client as _http
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
import urllib.parse as _parse

# ── Regex ─────────────────────────────────────────────────────────────────────
_RE_TS        = re.compile(r'^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+)')
# PHY PDSCH:  [168.13] PDSCH: rnti=0x4601 h_id=7 k1=5 ...   (sfn, slot, rnti, h_id, k1)
_RE_PDSCH     = re.compile(
    r'\[\s*(\d+)\.(\d+)\]\s+PDSCH:\s+rnti=(0x[0-9a-fA-F]+)\s+h_id=(\d+)\s+k1=(\d+)')
# HARQ-ACK:  - HARQ-ACK: ue=0 rnti=0x4601 slot_rx=168.18 h_id=7 ack=1 tbs=5889
_RE_HARQ_ACK  = re.compile(
    r'HARQ-ACK:.*?rnti=(0x[0-9a-fA-F]+)\s+slot_rx=(\d+)\.(\d+)\s+h_id=(\d+)\s+ack=(\d+)')
_RE_TBS       = re.compile(r'tbs=(\d+)')

# 20 slots per radio frame (30 kHz SCS); SFN wraps at 1024 frames.
_SLOTS_PER_FRAME = 20
_SFN_WRAP        = 1024 * _SLOTS_PER_FRAME

# Freshness vs completeness: if the reader is more than this many bytes behind the
# live end of the log, skip forward. 8 MB ≈ ~2.5 s of log at 3 MB/s.
MAX_BACKLOG = 8 * 1024 * 1024
# Cap on buffered (rnti, h_id) keys so a churning RNTI can't leak memory, and on
# expected-ACK entries per key so a PDSCH whose ACK never arrives can't pile up.
PDSCH_BUF_MAX = 4096
PER_KEY_MAX   = 64

_PIDFILE = '/tmp/harq_to_influx.pid'


# ── Single-instance lock ──────────────────────────────────────────────────────

def _acquire_singleton():
    """Refuse to start if another live instance holds the pidfile."""
    if os.path.exists(_PIDFILE):
        try:
            old = int(Path(_PIDFILE).read_text().strip())
            os.kill(old, 0)            # raises if pid is dead
            print(f'[harq_to_influx] already running as PID {old}; exiting.',
                  file=sys.stderr)
            sys.exit(1)
        except (ValueError, ProcessLookupError):
            pass                        # stale pidfile, take it over
        except PermissionError:
            print(f'[harq_to_influx] PID in {_PIDFILE} owned by another user; exiting.',
                  file=sys.stderr)
            sys.exit(1)
    Path(_PIDFILE).write_text(str(os.getpid()))
    atexit.register(lambda: os.path.exists(_PIDFILE) and os.remove(_PIDFILE))


# ── Helpers ───────────────────────────────────────────────────────────────────

def _tag(v: str) -> str:
    return v.replace(',', r'\,').replace('=', r'\=').replace(' ', r'\ ')


def _rnti_hex(v: str) -> str:
    """Normalise RNTI to lower-case hex (0x…) to match the gNB log / Grafana filter."""
    try:
        return hex(int(v, 16))
    except (ValueError, TypeError):
        return v


def _ts_to_ns(ts: str) -> int:
    try:
        dt = datetime.fromisoformat(ts)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1e9)
    except Exception:
        return int(time.time() * 1e9)


# ── Background InfluxDB writer ────────────────────────────────────────────────
# The reader puts line-protocol strings here; the writer drains and POSTs them so
# network latency never stalls log reading. On overflow we drop oldest (a live
# dashboard prefers fresh data over a backlog).

_write_q: queue.Queue = queue.Queue(maxsize=20000)


def _writer_loop(host: str, port: int, path: str) -> None:
    conn = None
    while True:
        batch = []
        try:
            batch.append(_write_q.get(timeout=0.25))
        except queue.Empty:
            continue
        # InfluxDB 3 Core blocks each write until its ~1 s WAL flush tick, so
        # throughput is (batch size) per second regardless of payload. Drain a
        # large batch each cycle so one POST carries a full second of events
        # (~1500) and the queue can't build a standing backlog.
        while len(batch) < 8000:
            try:
                batch.append(_write_q.get_nowait())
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
                print(f'[influx] write error (try {attempt+1}): {e}',
                      file=sys.stderr, flush=True)
                try:
                    conn.close()
                except Exception:
                    pass
                conn = None
                time.sleep(0.3)


def _enqueue(line: str) -> None:
    try:
        _write_q.put_nowait(line)
    except queue.Full:
        try:                            # drop oldest, keep newest
            _write_q.get_nowait()
            _write_q.put_nowait(line)
        except queue.Empty:
            pass


# ── Reader / parser ───────────────────────────────────────────────────────────

def tail_and_write(log_path: Path, poll_s: float) -> None:
    # (rnti, h_id) -> {expected_abs_ack_slot: dl_tx_slot}
    inflight  = defaultdict(dict)
    cur_ts    = None
    file_pos  = 0
    inode     = None

    def open_at_end():
        nonlocal file_pos, inode
        st = log_path.stat()
        inode = st.st_ino
        file_pos = st.st_size           # start at the live end — no backlog replay

    while not log_path.exists():
        time.sleep(poll_s)
    open_at_end()
    print(f'[harq_to_influx] tailing {log_path} from end (pos={file_pos})', flush=True)

    while True:
        try:
            st = log_path.stat()
        except FileNotFoundError:
            time.sleep(poll_s)
            continue

        # Rotation / truncation: new inode or file shrank -> re-anchor at end.
        if st.st_ino != inode or file_pos > st.st_size:
            print('[harq_to_influx] log rotated/truncated, re-anchoring at end', flush=True)
            open_at_end()
            cur_ts = None
            inflight.clear()
            time.sleep(poll_s)
            continue

        # Freshness guard: if we fell too far behind, skip toward the end.
        if st.st_size - file_pos > MAX_BACKLOG:
            skip_to = st.st_size - (MAX_BACKLOG // 8)   # keep a small recent tail
            print(f'[harq_to_influx] {st.st_size - file_pos} bytes behind, '
                  f'skipping forward to stay live', flush=True)
            file_pos = skip_to
            inflight.clear()            # correlation state is stale after a skip

        with open(log_path, errors='replace') as f:
            f.seek(file_pos)
            if file_pos != 0:
                f.readline()            # discard the partial line at the seek point
            for line in f:
                if line[:2] == '20':
                    m = _RE_TS.match(line)
                    if m:
                        cur_ts = m.group(1)

                # PDSCH (PHY): index DL-TX slot by the absolute slot its ACK is due.
                if 'PDSCH:' in line and '[PHY' in line:
                    m = _RE_PDSCH.search(line)
                    if m:
                        sfn      = int(m.group(1))
                        slot_sub = int(m.group(2))
                        rnti     = _rnti_hex(m.group(3))
                        h_id     = int(m.group(4))
                        k1       = int(m.group(5))
                        exp_ack  = (sfn * _SLOTS_PER_FRAME + slot_sub + k1) % _SFN_WRAP
                        if len(inflight) > PDSCH_BUF_MAX:
                            inflight.clear()
                        d = inflight[(rnti, h_id)]
                        d[exp_ack] = slot_sub
                        if len(d) > PER_KEY_MAX:    # ACK never came; drop oldest half
                            for old in sorted(d)[:PER_KEY_MAX // 2]:
                                del d[old]
                    continue

                # HARQ-ACK: match by expected absolute ACK-slot, then record outcome.
                if 'HARQ-ACK:' in line and 'slot_rx=' in line:
                    m = _RE_HARQ_ACK.search(line)
                    if m:
                        rnti    = _rnti_hex(m.group(1))
                        abs_rx  = (int(m.group(2)) * _SLOTS_PER_FRAME
                                   + int(m.group(3))) % _SFN_WRAP
                        h_id    = int(m.group(4))
                        ack     = int(m.group(5))
                        d = inflight.get((rnti, h_id))
                        if not d or abs_rx not in d:
                            continue                # unmatched ACK -> drop, never guess
                        slot_sub = d.pop(abs_rx)    # the DL-TX slot (0..19)
                        tbs_m = _RE_TBS.search(line)
                        tbs   = int(tbs_m.group(1)) if tbs_m else 0
                        ns = _ts_to_ns(cur_ts) if cur_ts else int(time.time() * 1e9)
                        _enqueue(
                            f'harq_ack,rnti={_tag(rnti)} '
                            f'ack={ack}i,tbs={tbs}i,slot_sub={slot_sub}i,h_id={h_id}i {ns}'
                        )
                    continue

            file_pos = f.tell()

        time.sleep(poll_s)


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(description='Tail gnb.log → InfluxDB 3 DL HARQ slot ACK/NACK')
    ap.add_argument('log',    nargs='?', default='/tmp/gnb.log', help='Path to gnb.log')
    ap.add_argument('--url',    default='http://localhost:8081', help='InfluxDB 3 base URL')
    ap.add_argument('--bucket', default='ocudu',                 help='InfluxDB database/bucket')
    ap.add_argument('--poll',   type=float, default=0.5,         help='Poll interval (seconds)')
    args = ap.parse_args()

    _acquire_singleton()

    parsed = _parse.urlparse(args.url)
    host   = parsed.hostname or 'localhost'
    port   = parsed.port or 8081
    path   = f'/api/v3/write_lp?db={_parse.quote(args.bucket)}&precision=nanosecond'

    t = threading.Thread(target=_writer_loop, args=(host, port, path), daemon=True)
    t.start()
    print(f'[harq_to_influx] writer → {args.url} bucket={args.bucket}', flush=True)

    tail_and_write(Path(args.log), args.poll)


if __name__ == '__main__':
    main()
