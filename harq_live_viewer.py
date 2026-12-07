#!/usr/bin/env python3
"""
HARQ Live Viewer — Streamlit dashboard for real-time and playback HARQ analysis.

Tabs:
  NACK Map      — per-slot NACK rate heatmap, minimap, bitrate timeline
  Resource Grid — PRB × slot grid coloured by channel type and outcome
  HARQ Processes— per-RNTI HARQ process activity over time

Usage:
    streamlit run harq_live_viewer.py -- /path/to/gnb.log
    streamlit run harq_live_viewer.py -- /path/to/gnb.log --live
"""

import sys
import re
from collections import defaultdict, deque
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

st.set_page_config(page_title="HARQ Live Viewer", layout="wide")

# ── Regex ──────────────────────────────────────────────────────────────────────
_RE_TS           = re.compile(r'^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+)')
_RE_PHY_PDSCH    = re.compile(r'\[\s*([\d.]+)\]\s+PDSCH:\s+rnti=(0x[0-9a-fA-F]+)')
_RE_PDSCH_FIELDS = re.compile(r'h_id=(\d+).*?k1=(\d+)')
_RE_PHY_PUSCH    = re.compile(r'\[\s*([\d.]+)\]\s+PUSCH:\s+rnti=(0x[0-9a-fA-F]+)')
_RE_PUSCH_FIELDS = re.compile(r'h_id=(\d+).*?tbs=(\d+).*?crc=(OK|KO|FAIL).*?sinr=([-\d.]+)dB')
_RE_PHY_PUCCH    = re.compile(r'\[\s*([\d.]+)\]\s+PUCCH:\s+rnti=(0x[0-9a-fA-F]+).*?format=(\d+)')
_RE_PUCCH_PRB1   = re.compile(r'prb1=(\d+)')
_RE_PUCCH_SINR   = re.compile(r'sinr=([-\d.]+)dB')
_RE_PUCCH_STATUS = re.compile(r'status=(valid|invalid)')
_RE_HARQ_ACK     = re.compile(
    r'HARQ-ACK:.*?rnti=(0x[0-9a-fA-F]+).*?slot_rx=([\d.]+).*?h_id=(\d+).*?ack=(\d+)')
_RE_PRB          = re.compile(r'prb=\[(\d+),\s*(\d+)\)')
_RE_MOD          = re.compile(r'mod=(\S+)')
_RE_TBS          = re.compile(r'tbs=(\d+)')
_RE_RV           = re.compile(r'rv=(\d+)')

# ── Colour palettes ────────────────────────────────────────────────────────────
BG, GRID, FG = '#111827', '#1f2937', '#d1d5db'

# NACK heatmap: green → yellow → red
NACK_CS = [[0, '#1a9641'], [0.001, '#a6d96a'], [0.20, '#fdae61'], [1.0, '#d73027']]

# Resource grid: 8 discrete categories
# Index: 0=empty  1=PDSCH-ACK  2=PDSCH-NACK  3=PDSCH-pend
#        4=PUSCH-OK  5=PUSCH-FAIL  6=PUCCH-valid  7=PUCCH-invalid
_RCOLORS = ['#1f2937', '#1d4ed8', '#dc2626', '#60a5fa',
            '#16a34a', '#ea580c', '#ca8a04', '#f87171']
N_RC = len(_RCOLORS)
# Linear stepped colorscale aligned to zmin=0 / zmax=N_RC-1
RES_CS = [[i / (N_RC - 1), c] for i, c in enumerate(_RCOLORS)]
RES_LABELS = ['empty', 'PDSCH-ACK', 'PDSCH-NACK', 'PDSCH-pend',
              'PUSCH-OK', 'PUSCH-FAIL', 'PUCCH-ok', 'PUCCH-invalid']

# HARQ process: 0=none, 1=ACK, 2=NACK
HARQ_CS = [[0, BG], [0.5, '#16a34a'], [1.0, '#dc2626']]


def _slot_abs(slot_id: str) -> int:
    """Convert 'frame.slot' string to absolute slot index (frame*20 + sub)."""
    try:
        f, s = slot_id.split('.')
        return int(f) * 20 + int(s)
    except (ValueError, AttributeError):
        return 0


def _parse_brate(s: str) -> float:
    s = s.strip()
    try:
        if s.endswith('Mbps'): return float(s[:-4])
        if s.endswith('kbps'): return float(s[:-4]) / 1e3
        if s.endswith('Gbps'): return float(s[:-4]) * 1e3
        if s.endswith('bps'):  return float(s[:-3]) / 1e6
        return float(s) / 1e6
    except ValueError:
        return 0.0


# ── Persistent parser state ────────────────────────────────────────────────────

@st.cache_resource
def _get_state(log_key: str) -> dict:
    return {
        # HARQ-ACK backtracking (→ records)
        'pdsch_buf':      defaultdict(deque),   # (rnti,h_id) → deque{slot,tx_time}
        'records':        [],                   # HARQ-ACK events (slot_id = DL TX)
        # Resource grid
        'grid_records':   [],                   # all PHY channel events with PRBs
        'pdsch_grid_buf': defaultdict(deque),   # (rnti,h_id) → deque of grid_record indices
        # PUCCH status lookahead
        'prev_pucch_idx': None,
        # Parser position
        'file_pos': 0,
        'cur_ts':   None,
    }


def ingest(log_path: Path, state: dict) -> int:
    """Read new lines, populate state['records'] and state['grid_records']."""
    if not log_path.exists():
        return 0

    n         = 0
    pbuf      = state['pdsch_buf']
    pgbuf     = state['pdsch_grid_buf']
    records   = state['records']
    grid      = state['grid_records']

    # On first open, tail from near the end so we don't parse gigabytes of history.
    _TAIL_BYTES = 2 * 1024 * 1024  # 2 MB look-back on first open
    if state['file_pos'] == 0:
        file_size = log_path.stat().st_size
        if file_size > _TAIL_BYTES:
            state['file_pos'] = file_size - _TAIL_BYTES

    with open(log_path, errors='replace') as f:
        f.seek(state['file_pos'])
        # Discard the partial first line (we may have landed mid-line)
        if state['file_pos'] != 0:
            f.readline()
        cur_ts      = state['cur_ts']
        pucch_idx   = state['prev_pucch_idx']

        for line in f:
            # Wall-clock timestamp (first field of timestamped lines)
            if line[:4].isdigit():
                m = _RE_TS.match(line)
                if m:
                    cur_ts = m.group(1)

            # ── PUCCH status continuation (indented, no timestamp) ──────────
            if pucch_idx is not None:
                if line.startswith('  '):
                    sm = _RE_PUCCH_STATUS.search(line)
                    if sm:
                        grid[pucch_idx]['outcome'] = sm.group(1)
                    continue
                else:
                    pucch_idx = None   # non-continuation → finalize

            # ── PHY PDSCH ───────────────────────────────────────────────────
            if '[PHY     ] [D]' in line and 'PDSCH:' in line:
                m = _RE_PHY_PDSCH.search(line)
                if m:
                    slot, rnti = m.group(1), m.group(2)
                    fm = _RE_PDSCH_FIELDS.search(line)
                    if fm:
                        h_id, k1 = int(fm.group(1)), int(fm.group(2))
                        prb_m    = _RE_PRB.search(line)
                        mod_m    = _RE_MOD.search(line)
                        tbs_m    = _RE_TBS.search(line)
                        rv_m     = _RE_RV.search(line)

                        # HARQ-backtrack buffer
                        pbuf[(rnti, h_id)].append(
                            {'slot': slot, 'tx_time': cur_ts})

                        # Resource-grid record (outcome filled by HARQ-ACK)
                        idx = len(grid)
                        grid.append({
                            'ts':        pd.Timestamp(cur_ts) if cur_ts else pd.NaT,
                            'abs_slot':  _slot_abs(slot),
                            'slot_id':   slot,
                            'channel':   'PDSCH',
                            'rnti':      rnti,
                            'h_id':      h_id,
                            'prb_start': int(prb_m.group(1)) if prb_m else 0,
                            'prb_end':   int(prb_m.group(2)) if prb_m else 1,
                            'mod':       mod_m.group(1) if mod_m else '',
                            'tbs':       int(tbs_m.group(1)) if tbs_m else 0,
                            'rv':        int(rv_m.group(1)) if rv_m else 0,
                            'outcome':   None,
                        })
                        pgbuf[(rnti, h_id)].append(idx)
                continue

            # ── PHY PUSCH ───────────────────────────────────────────────────
            if '[PHY     ] [D]' in line and 'PUSCH:' in line:
                m = _RE_PHY_PUSCH.search(line)
                if m:
                    slot, rnti = m.group(1), m.group(2)
                    fm = _RE_PUSCH_FIELDS.search(line)
                    prb_m = _RE_PRB.search(line)
                    if fm:
                        crc = fm.group(3)
                        grid.append({
                            'ts':        pd.Timestamp(cur_ts) if cur_ts else pd.NaT,
                            'abs_slot':  _slot_abs(slot),
                            'slot_id':   slot,
                            'channel':   'PUSCH',
                            'rnti':      rnti,
                            'h_id':      int(fm.group(1)),
                            'prb_start': int(prb_m.group(1)) if prb_m else 0,
                            'prb_end':   int(prb_m.group(2)) if prb_m else 1,
                            'mod':       '',
                            'tbs':       int(fm.group(2)),
                            'rv':        0,
                            'sinr':      float(fm.group(4)),
                            'outcome':   'OK' if crc == 'OK' else 'FAIL',
                        })
                continue

            # ── PHY PUCCH ───────────────────────────────────────────────────
            if '[PHY     ] [D]' in line and 'PUCCH:' in line:
                m = _RE_PHY_PUCCH.search(line)
                if m:
                    slot, rnti, fmt = m.group(1), m.group(2), int(m.group(3))
                    prb1_m  = _RE_PUCCH_PRB1.search(line)
                    sinr_m  = _RE_PUCCH_SINR.search(line)
                    prb1    = int(prb1_m.group(1)) if prb1_m else 0
                    idx     = len(grid)
                    grid.append({
                        'ts':        pd.Timestamp(cur_ts) if cur_ts else pd.NaT,
                        'abs_slot':  _slot_abs(slot),
                        'slot_id':   slot,
                        'channel':   'PUCCH',
                        'rnti':      rnti,
                        'h_id':      None,
                        'prb_start': prb1,
                        'prb_end':   prb1 + 1,
                        'mod':       f'F{fmt}',
                        'tbs':       0,
                        'rv':        0,
                        'sinr':      float(sinr_m.group(1)) if sinr_m else None,
                        'outcome':   'valid',   # refined by continuation line
                    })
                    pucch_idx = idx   # watch for status= on next lines
                continue

            # ── Scheduler HARQ-ACK ──────────────────────────────────────────
            if 'HARQ-ACK:' in line and 'slot_rx=' in line:
                m = _RE_HARQ_ACK.search(line)
                if m:
                    rnti    = m.group(1)
                    slot_rx = m.group(2)
                    h_id    = int(m.group(3))
                    ack     = int(m.group(4))

                    # Back-track to DL TX slot
                    dl_slot = slot_rx
                    tx_ts   = cur_ts
                    q = pbuf[(rnti, h_id)]
                    if q:
                        info    = q.popleft()
                        dl_slot = info['slot']
                        tx_ts   = info['tx_time']

                    # Update grid-record outcome for the corresponding PDSCH
                    gq = pgbuf[(rnti, h_id)]
                    if gq:
                        grid[gq.popleft()]['outcome'] = 'ACK' if ack else 'NACK'

                    tbs_m = _RE_TBS.search(line)
                    try:
                        sub = int(dl_slot.split('.')[1])
                    except (ValueError, IndexError):
                        continue

                    records.append({
                        'ts':       pd.Timestamp(tx_ts) if tx_ts else pd.NaT,
                        'slot_sub': sub,
                        'slot_id':  dl_slot,
                        'slot_rx':  slot_rx,
                        'h_id':     h_id,
                        'ack':      ack,
                        'rnti':     rnti,
                        'tbs':      int(tbs_m.group(1)) if tbs_m else None,
                    })
                    n += 1
                continue

        state['file_pos']      = f.tell()
        state['cur_ts']        = cur_ts
        state['prev_pucch_idx'] = pucch_idx
    return n


@st.cache_data(ttl=30)
def load_metrics(log_dir: str) -> pd.DataFrame | None:
    for csv in sorted(Path(log_dir).glob('*_metrics.csv')):
        try:
            df = pd.read_csv(csv, skipinitialspace=True)
            df.columns = df.columns.str.strip()
            if 'time' not in df.columns or 'total_dl_brate' not in df.columns:
                continue
            df['ts'] = pd.to_datetime(df['time'], errors='coerce')
            col  = df['total_dl_brate'].astype(str).str.strip()
            mask = col.ne('') & df['ts'].notna()
            df   = df[mask].copy()
            df['dl_mbps'] = col[mask].apply(_parse_brate)
            return df[df['dl_mbps'] >= 0.1][['ts', 'dl_mbps']].reset_index(drop=True)
        except Exception:
            continue
    return None


# ── Chart builders ─────────────────────────────────────────────────────────────

def _nack_grid(df: pd.DataFrame, t0: float, t1: float, bin_s: float) -> np.ndarray:
    n  = max(1, int((t1 - t0) / bin_s))
    z  = np.full((n, 20), np.nan)
    w  = df[(df['unix'] >= t0) & (df['unix'] < t1)].copy()
    if w.empty:
        return z
    w['bin'] = ((w['unix'] - t0) / bin_s).clip(0, n - 1).astype(int)
    for (b, s), g in w.groupby(['bin', 'slot_sub']):
        if 0 <= s < 20:
            z[b, s] = (g['ack'] == 0).sum() / len(g)
    return z


def build_nack_heatmap(df: pd.DataFrame, t0: float, t1: float, bin_s: float) -> go.Figure:
    z      = _nack_grid(df, t0, t1, bin_s)
    n      = z.shape[0]
    t0_ts  = pd.Timestamp(t0, unit='s')
    ylabels = [(t0_ts + pd.Timedelta(seconds=i * bin_s)).strftime('%H:%M:%S')
               for i in range(n)]
    fig = go.Figure(go.Heatmap(
        z=z, x=[str(i) for i in range(20)], y=ylabels,
        colorscale=NACK_CS, zmin=0, zmax=1,
        colorbar=dict(title=dict(text='NACK rate', font=dict(color=FG)),
                      tickformat='.0%', len=0.55, thickness=12, tickfont=dict(color=FG)),
        xgap=1.5, ygap=0.4,
        hovertemplate='Slot %{x}  %{y}<br>NACK: %{z:.1%}<extra></extra>',
    ))
    fig.update_layout(
        xaxis=dict(title='DL TX Slot', tickmode='linear', dtick=1, showgrid=False, color=FG),
        yaxis=dict(autorange='reversed', showgrid=False, color=FG),
        height=390, margin=dict(l=65, r=10, t=10, b=40),
        paper_bgcolor=BG, plot_bgcolor=BG, font=dict(color=FG),
        transition=dict(duration=250, easing='cubic-in-out'),
    )
    return fig


def build_minimap(df: pd.DataFrame, max_rows: int = 300):
    t0 = df['unix'].min();  t1 = df['unix'].max()
    if t1 == t0: t1 = t0 + 1
    bin_s = max(0.5, (t1 - t0) / max_rows)
    z = _nack_grid(df, t0, t1, bin_s)
    return z, t0, t1


def make_minimap_fig(z, t0, t1, view_t0, view_t1) -> go.Figure:
    n  = z.shape[0]
    dur = max(1.0, t1 - t0)
    y0  = max(-0.5, (view_t0 - t0) / dur * n - 0.5)
    y1  = min(n - 0.5, (view_t1 - t0) / dur * n - 0.5)
    fig = go.Figure(go.Heatmap(z=z, colorscale=NACK_CS, showscale=False,
                                zmin=0, zmax=1, xgap=0.3, ygap=0))
    fig.add_shape(type='rect', x0=-0.5, x1=19.5, y0=y0, y1=y1,
                  line=dict(color='white', width=1.5),
                  fillcolor='rgba(255,255,255,0.13)')
    fig.update_layout(margin=dict(l=0, r=0, t=0, b=0), height=390,
                      xaxis=dict(visible=False),
                      yaxis=dict(visible=False, autorange='reversed'),
                      paper_bgcolor=BG, plot_bgcolor=BG,
                      transition=dict(duration=250, easing='cubic-in-out'))
    return fig


def build_timeline(df: pd.DataFrame, t_min: float,
                   metrics: pd.DataFrame | None,
                   view_t0: float, view_t1: float) -> go.Figure:
    df = df.copy()
    df['s_bin'] = (df['unix'] - t_min).astype(int)
    nacks   = df[df['ack'] == 0].groupby('s_bin').size()
    totals  = df.groupby('s_bin').size()
    nack_pct = (nacks / totals * 100).fillna(0)
    t0_ts = pd.Timestamp(t_min, unit='s')
    nr_x  = t0_ts + pd.to_timedelta(nack_pct.index.astype(float), unit='s')
    vs, ve = pd.Timestamp(view_t0, unit='s'), pd.Timestamp(view_t1, unit='s')

    fig = make_subplots(specs=[[{'secondary_y': True}]])
    if metrics is not None:
        fig.add_trace(go.Scatter(x=metrics['ts'], y=metrics['dl_mbps'],
                                  name='DL Mbps', line=dict(color='#38bdf8', width=1.2),
                                  fill='tozeroy', fillcolor='rgba(56,189,248,0.10)'),
                      secondary_y=False)
    fig.add_trace(go.Scatter(x=nr_x, y=nack_pct.values,
                              name='NACK %', line=dict(color='#f87171', width=1.5)),
                  secondary_y=True)
    fig.add_vrect(x0=vs, x1=ve, fillcolor='rgba(255,255,255,0.06)',
                  line_width=1, line_color='rgba(255,255,255,0.3)')
    fig.update_layout(height=155, margin=dict(l=65, r=65, t=6, b=30),
                      paper_bgcolor=BG, plot_bgcolor=BG, font=dict(color=FG),
                      legend=dict(orientation='h', y=1.35, x=0, font=dict(size=11)),
                      xaxis=dict(showgrid=False, color=FG),
                      transition=dict(duration=250, easing='cubic-in-out'))
    fig.update_yaxes(title_text='DL Mbps', gridcolor=GRID, zerolinecolor=GRID,
                      color=FG, secondary_y=False)
    fig.update_yaxes(title_text='NACK %', range=[0, 100], showgrid=False,
                      color=FG, secondary_y=True)
    return fig


def build_resource_grid(grid_records: list, abs_slot_min: int, abs_slot_max: int,
                         rnti_filter: str | None = None) -> go.Figure | None:
    """PRB × slot heatmap coloured by channel type and outcome."""
    if not grid_records:
        return None

    df = pd.DataFrame(grid_records)
    df = df[df['abs_slot'].between(abs_slot_min, abs_slot_max)]
    if rnti_filter and rnti_filter != 'all':
        df = df[df['rnti'] == rnti_filter]
    if df.empty:
        return None

    n_slots  = abs_slot_max - abs_slot_min + 1
    max_prb  = max(int(df['prb_end'].max()), 51)  # at least 51 PRBs
    z        = np.zeros((max_prb, n_slots), dtype=float)
    text     = [[''] * n_slots for _ in range(max_prb)]

    def _color(row):
        ch, out = row['channel'], row['outcome']
        if ch == 'PDSCH':
            return {None: 3, 'ACK': 1, 'NACK': 2}.get(out, 3)
        if ch == 'PUSCH':
            return 4 if out == 'OK' else 5
        if ch == 'PUCCH':
            return 6 if out == 'valid' else 7
        return 0

    for _, row in df.iterrows():
        col = int(row['abs_slot']) - abs_slot_min
        ps  = int(row['prb_start'] or 0)
        pe  = min(int(row['prb_end'] or ps + 1), max_prb)
        c   = _color(row)
        tip = (f"{row['channel']} {row['rnti']} "
               f"prb=[{ps},{pe}) {row.get('mod','')} "
               f"tbs={row.get('tbs','')} {row.get('outcome','')}")
        for prb in range(ps, pe):
            if z[prb, col] < c:          # higher-priority outcome wins
                z[prb, col] = c
                text[prb][col] = tip

    # X axis: integer abs-slot values so Plotly never parses them as floats.
    # Tick labels use frame.subslot format with zero-padded subslot.
    x_ints = list(range(abs_slot_min, abs_slot_max + 1))
    step   = max(1, n_slots // 40)          # show ~40 ticks at most
    tick_abs = x_ints[::step]
    tick_txt = [f'{a // 20}.{a % 20:02d}' for a in tick_abs]

    N = N_RC
    fig = go.Figure(go.Heatmap(
        z=z, x=x_ints, y=list(range(max_prb)),
        text=text,
        hovertemplate='PRB %{y}<br>%{text}<extra></extra>',
        colorscale=RES_CS,
        zmin=0, zmax=N - 1,
        colorbar=dict(
            title=dict(text='Channel', font=dict(color=FG)),
            tickvals=list(range(N)),
            ticktext=RES_LABELS,
            tickfont=dict(color=FG),
            len=0.9, thickness=14,
        ),
        xgap=0.5, ygap=0,
    ))
    fig.update_layout(
        xaxis=dict(title='Slot (frame.sub)', tickangle=-55, showgrid=False, color=FG,
                   tickmode='array', tickvals=tick_abs, ticktext=tick_txt),
        yaxis=dict(title='PRB', showgrid=False, color=FG),
        height=560, margin=dict(l=55, r=140, t=10, b=70),
        paper_bgcolor=BG, plot_bgcolor=BG, font=dict(color=FG),
        transition=dict(duration=250, easing='cubic-in-out'),
    )
    return fig


def build_harq_process(records: list, t0_unix: float, t1_unix: float,
                        rnti_filter: str | None) -> go.Figure | None:
    """16 HARQ process IDs × absolute-slot, coloured ACK/NACK/none."""
    if not records:
        return None

    df = pd.DataFrame(records).dropna(subset=['ts'])
    df['unix'] = df['ts'].astype('int64') / 1e9
    df = df[(df['unix'] >= t0_unix) & (df['unix'] < t1_unix)]
    if rnti_filter and rnti_filter != 'all':
        df = df[df['rnti'] == rnti_filter]
    if df.empty:
        return None

    df['abs'] = df['slot_id'].apply(_slot_abs)
    a_min, a_max = df['abs'].min(), df['abs'].max()
    n_slots = a_max - a_min + 1

    # z: shape (16 h_ids, n_slots) — 0=none, 1=ACK, 2=NACK
    z    = np.zeros((16, n_slots))
    text = [[''] * n_slots for _ in range(16)]

    for _, row in df.iterrows():
        h  = int(row['h_id'])
        c  = int(row['abs']) - a_min
        if 0 <= h < 16 and 0 <= c < n_slots:
            val = 1 if row['ack'] else 2
            z[h, c] = val
            fr, sub = divmod(int(row['abs']), 20)
            text[h][c] = f"{fr}.{sub:02d} h_id={h} {'ACK' if row['ack'] else 'NACK'} rnti={row['rnti']}"

    # Integer x values to prevent Plotly from parsing 'frame.sub' strings as floats.
    x_ints  = list(range(a_min, a_max + 1))
    step    = max(1, n_slots // 40)
    tick_abs = x_ints[::step]
    tick_txt = [f'{a // 20}.{a % 20:02d}' for a in tick_abs]

    fig = go.Figure(go.Heatmap(
        z=z, x=x_ints, y=[f'h{i}' for i in range(16)],
        text=text,
        hovertemplate='%{text}<extra></extra>',
        colorscale=HARQ_CS,
        zmin=0, zmax=2, showscale=False,
        xgap=0.5, ygap=1.5,
    ))
    fig.update_layout(
        xaxis=dict(title='Slot (frame.sub)', tickangle=-55, showgrid=False,
                   color=FG, tickmode='array', tickvals=tick_abs, ticktext=tick_txt),
        yaxis=dict(title='HARQ process', showgrid=False, color=FG,
                   categoryorder='array',
                   categoryarray=[f'h{i}' for i in range(15, -1, -1)]),
        height=420, margin=dict(l=55, r=20, t=10, b=70),
        paper_bgcolor=BG, plot_bgcolor=BG, font=dict(color=FG),
        transition=dict(duration=250, easing='cubic-in-out'),
    )
    # Legend annotation
    for label, color, x in [('ACK', '#16a34a', 0.72), ('NACK', '#dc2626', 0.82)]:
        fig.add_annotation(x=x, y=1.04, xref='paper', yref='paper',
                           text=f'<b style="color:{color}">■</b> {label}',
                           showarrow=False, font=dict(size=13, color=FG))
    return fig


# ── App ────────────────────────────────────────────────────────────────────────

_SKIP_DIRS = {'/proc', '/sys', '/dev', '/run'}

@st.cache_data(ttl=15)
def _scan_logs(root: str) -> list[str]:
    """Return all *gnb.log (non-journal) paths under root, newest filename first."""
    found = []
    try:
        for p in Path(root).rglob('*gnb.log'):
            if 'journal' in p.name:
                continue
            if any(str(p).startswith(skip) for skip in _SKIP_DIRS):
                continue
            found.append(p)
    except (PermissionError, OSError):
        pass
    return [str(p) for p in sorted(found, key=lambda p: p.name, reverse=True)]


def main():
    argv     = sys.argv[1:]
    live_cli = '--live' in argv
    log_cli  = next((a for a in argv if not a.startswith('-')), '')

    # Default search root: parent dir of CLI log, or /home/eric/OTA
    # Avoid going above /home or /tmp to prevent scanning the whole filesystem
    if log_cli:
        parent = Path(log_cli).parent
        default_root = str(parent if parent != Path('/') else parent)
    else:
        default_root = '/home/eric/OTA'

    # ── Sidebar ──
    with st.sidebar:
        st.markdown('### HARQ Live Viewer')

        # ── File browser ──
        search_root = st.text_input('Search root', value=default_root,
                                    help='Folder to scan for gnb.log files')
        col_scan, col_reset = st.columns([1, 1])
        with col_scan:
            if st.button('Scan', use_container_width=True):
                st.cache_data.clear()   # force re-scan
        with col_reset:
            if st.button('Reset', use_container_width=True):
                st.cache_resource.clear()
                st.cache_data.clear()
                st.rerun()

        root_path = Path(search_root)
        log_filter = st.text_input('Filter logs', placeholder='e.g. run12, PDSCH, 20260612',
                                    help='Substring match on the full path')

        if root_path.is_dir():
            all_logs = _scan_logs(search_root)
        else:
            all_logs = []

        # Apply filter then cap at 200
        if log_filter.strip():
            filt = log_filter.strip().lower()
            log_list = [p for p in all_logs if filt in p.lower()]
        else:
            log_list = all_logs
        log_list = log_list[:200]

        if log_list:
            # Display label: last 3 path components
            def _short(p):
                parts = Path(p).parts
                return '/'.join(parts[-3:]) if len(parts) >= 3 else p

            labels = [_short(p) for p in log_list]
            try:
                default_idx = log_list.index(log_cli) if log_cli in log_list else 0
            except ValueError:
                default_idx = 0

            total_msg = (f'{len(all_logs)} total' if not log_filter.strip()
                         else f'{len([p for p in all_logs if log_filter.strip().lower() in p.lower()])} matched')
            sel_idx = st.selectbox(
                f'gnb.log ({total_msg}, showing {len(log_list)})',
                options=range(len(log_list)),
                format_func=lambda i: labels[i],
                index=default_idx,
            )
            log_input = log_list[sel_idx]
            st.caption(log_input)
        else:
            if all_logs:
                st.warning('No logs match that filter.')
            else:
                st.warning('No gnb.log files found — enter path manually.')
            log_input = st.text_input('gnb.log path (manual)', value=log_cli)

        st.markdown('---')
        live_mode  = st.toggle('Live (tail log)', value=live_cli)
        refresh_s  = st.slider('Refresh (s)', 0.2, 5.0, 1.0, 0.1, disabled=not live_mode)
        st.markdown('---')
        st.markdown('**NACK Map**')
        win_s  = st.slider('View window (s)', 10, 120, 30, 10)
        bin_s  = float(st.selectbox('Bin size (s)', [0.5, 1.0, 2.0, 5.0], index=1))
        st.markdown('---')
        st.markdown('**Resource Grid / HARQ**')
        grid_frames = st.slider('Grid window (frames)', 5, 200, 50, 5)

    if not log_input:
        st.info('Select or enter a gnb.log path in the sidebar.')
        return

    log_path = Path(log_input)
    if not log_path.exists():
        st.error(f'Not found: {log_path}')
        return

    # RNTI selectbox lives outside the fragment (fragments can't write to sidebar).
    # The fragment updates session_state['_rnti_opts'] as new RNTIs appear.
    _rnti_opts = st.session_state.get('_rnti_opts', ['all'])
    rnti_sel = st.sidebar.selectbox('RNTI filter', _rnti_opts, key='_rnti_sel')

    # ── Fragment: reruns only this block on the live timer ──
    @st.fragment(run_every=refresh_s if live_mode else None)
    def _content():
        state = _get_state(str(log_path))
        n_new = ingest(log_path, state)

        records      = state['records']
        grid_records = state['grid_records']

        badge = '🔴 Live' if live_mode else '⏸ Playback'
        st.caption(f'{badge}  ·  {len(records):,} HARQ-ACK  ·  '
                   f'{len(grid_records):,} PHY events  ·  {n_new:+,} new')

        if not records:
            st.info('No HARQ-ACK events parsed yet…')
            return

        # ── Shared metadata ──
        # Only rebuild the DataFrame when new data arrives; reuse cache otherwise.
        _df_key = '_harq_df'
        if n_new > 0 or _df_key not in st.session_state:
            df = pd.DataFrame(records).dropna(subset=['ts'])
            df['unix'] = df['ts'].astype('int64') / 1e9
            st.session_state[_df_key] = df
        df = st.session_state[_df_key]
        t_min, t_max = df['unix'].min(), df['unix'].max()
        dur = max(1.0, t_max - t_min)

        rnti_list = sorted(df['rnti'].dropna().unique().tolist())
        rnti_opts = ['all'] + rnti_list
        # Publish updated RNTI list for the sidebar widget on next full render
        if st.session_state.get('_rnti_opts') != rnti_opts:
            st.session_state['_rnti_opts'] = rnti_opts
        rnti_sel = st.session_state.get('_rnti_sel', 'all')

        metrics = load_metrics(str(log_path.parent))

        # ── Tabs ──
        tab_nack, tab_grid, tab_harq = st.tabs(
            ['NACK Map', 'Resource Grid', 'HARQ Processes'])

        # ───────────────────── Tab 1: NACK Map ──────────────────────────────────
        with tab_nack:
            if live_mode:
                view_t1 = t_max
                view_t0 = view_t1 - win_s
            else:
                pos = st.slider('Time position', 0.0, dur, dur, step=bin_s, format='%.0fs')
                view_t1 = t_min + pos
                view_t0 = view_t1 - win_s

            view_t0 = max(view_t0, t_min)
            view_t1 = min(view_t1, t_max)

            col_main, col_mini = st.columns([4, 1])
            mini_z, mt0, mt1 = build_minimap(df)

            with col_mini:
                st.caption('Overview')
                st.plotly_chart(make_minimap_fig(mini_z, mt0, mt1, view_t0, view_t1),
                                use_container_width=True, config={'displayModeBar': False})

            t0_s = pd.Timestamp(view_t0, unit='s').strftime('%H:%M:%S')
            t1_s = pd.Timestamp(view_t1, unit='s').strftime('%H:%M:%S')
            with col_main:
                st.markdown(f'**DL TX slot · NACK rate** &nbsp; `{t0_s} – {t1_s}`',
                            unsafe_allow_html=True)
                df_filt = df if rnti_sel == 'all' else df[df['rnti'] == rnti_sel]
                st.plotly_chart(build_nack_heatmap(df_filt, view_t0, view_t1, bin_s),
                                use_container_width=True, config={'displayModeBar': False})

            st.plotly_chart(build_timeline(df, t_min, metrics, view_t0, view_t1),
                            use_container_width=True, config={'displayModeBar': False})

        # ───────────────────── Tab 2: Resource Grid ──────────────────────────────
        with tab_grid:
            if grid_records:
                gdf = pd.DataFrame(grid_records).dropna(subset=['ts'])
                gdf['ts_unix'] = gdf['ts'].astype('int64') / 1e9
                g_tmin = gdf['ts_unix'].min()
                g_tmax = gdf['ts_unix'].max()
                g_dur  = max(1.0, g_tmax - g_tmin)

                g_pos = st.slider(
                    'Resource grid position',
                    0.0, g_dur, g_dur, step=0.5, format='%.1fs',
                    key='grid_pos',
                )
                g_center_unix = g_tmin + g_pos

                center_mask  = gdf['ts_unix'].between(g_center_unix - 0.1, g_center_unix + 0.1)
                center_slots = gdf.loc[center_mask, 'abs_slot']
                if center_slots.empty:
                    a_max = gdf['abs_slot'].max()
                    a_min = max(0, a_max - grid_frames * 20)
                else:
                    a_mid = int(center_slots.mean())
                    half  = (grid_frames * 20) // 2
                    a_min = max(0, a_mid - half)
                    a_max = a_min + grid_frames * 20

                fig_grid = build_resource_grid(
                    grid_records, a_min, a_max,
                    rnti_filter=rnti_sel if rnti_sel != 'all' else None,
                )
                if fig_grid:
                    legend_md = '  '.join(
                        f'<span style="color:{c}">■</span> {l}'
                        for c, l in zip(_RCOLORS[1:], RES_LABELS[1:])
                    )
                    st.markdown(legend_md, unsafe_allow_html=True)
                    st.plotly_chart(fig_grid, use_container_width=True,
                                    config={'displayModeBar': False})
                else:
                    st.info('No resource grid data in this window.')
            else:
                st.info('No PHY channel events parsed yet.')

        # ───────────────────── Tab 3: HARQ Processes ─────────────────────────────
        with tab_harq:
            if records:
                if live_mode:
                    hp_t1 = t_max
                    hp_t0 = hp_t1 - (grid_frames * 20 * 0.5e-3)
                else:
                    hp_pos = st.slider(
                        'HARQ view position',
                        0.0, dur, dur, step=0.5, format='%.1fs',
                        key='harq_pos',
                    )
                    hp_t1 = t_min + hp_pos
                    hp_t0 = hp_t1 - (grid_frames * 20 * 0.5e-3)
                hp_t0 = max(hp_t0, t_min)
                hp_t1 = min(hp_t1, t_max)

                fig_harq = build_harq_process(
                    records, hp_t0, hp_t1,
                    rnti_filter=rnti_sel if rnti_sel != 'all' else None,
                )
                if fig_harq:
                    st.plotly_chart(fig_harq, use_container_width=True,
                                    config={'displayModeBar': False})
                    df_w = df[(df['unix'] >= hp_t0) & (df['unix'] < hp_t1)]
                    if rnti_sel != 'all':
                        df_w = df_w[df_w['rnti'] == rnti_sel]
                    n_ack  = (df_w['ack'] == 1).sum()
                    n_nack = (df_w['ack'] == 0).sum()
                    c1, c2, c3 = st.columns(3)
                    c1.metric('ACK',  f'{n_ack:,}')
                    c2.metric('NACK', f'{n_nack:,}')
                    c3.metric('NACK rate', f'{100*n_nack/(n_ack+n_nack+1e-9):.1f}%')
                else:
                    st.info('No HARQ data in this window.')

    _content()


if __name__ == '__main__':
    main()
