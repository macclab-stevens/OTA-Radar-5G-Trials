#!/usr/bin/env python3
"""Runtime control of the custom scheduler table over the gNB remote-control WebSocket.

Needs remote_control enabled in the gNB config (ws://127.0.0.1:8001 by default) and custom_sched
runtime_control: true (the default).

Usage:
  custsched_ctl.py get                                   # print the current table
  custsched_ctl.py set custom_sched.yml                  # replace the table with the one of a YAML file
  custsched_ctl.py set table.json                        # ... or of a JSON file (same keys as the YAML)
  custsched_ctl.py set-slots 10 11 --entry '{"slot": 10, "rnti": "0x4601", "rbgs": [0, 1, 2]}'
                                                         # replace the entries of slots 10 and 11 only
  custsched_ctl.py mode hint                             # switch strict/hint, keeping the table
  custsched_ctl.py reset                                 # restore the table of the startup YAML
  custsched_ctl.py banner "HELLO 5G"                     # write text on the spectrum analyzer waterfall
  custsched_ctl.py banner --help                         # banner options (speed, backwards, resolution...)

Symbol ranges of runtime tables must be provisioned at startup: in the startup table or in extra_symbols.
"""
import argparse
import json
import math
import sys
import time

import websocket
import yaml

class CustSchedClient:
    """Sends custom_sched_* commands to the gNB remote-control server."""

    def __init__(self, addr="127.0.0.1:8001", cell=0, timeout=2.0):
        self.ws = websocket.create_connection(f"ws://{addr}", timeout=timeout)
        self.cell = cell

    def close(self):
        self.ws.close()

    def call(self, cmd, **fields):
        """Sends a command and returns its result. Raises RuntimeError with the gNB error message."""
        self.ws.send(json.dumps({"cmd": cmd, "cell": self.cell, **fields}))
        # Skip metrics or other pushed messages until the reply to this command arrives.
        while True:
            reply = json.loads(self.ws.recv())
            if reply.get("cmd") == cmd:
                break
        if "error" in reply:
            raise RuntimeError(reply["error"])
        return reply.get("result")

    def get(self):
        return self.call("custom_sched_get")

    def set(self, **table):
        """Replaces the table. Keys: mode, direction, period_slots, dl_table, ul_table. Left-out keys are kept."""
        return self.call("custom_sched_set", **table)

    def set_slots(self, slots, dl_table=None, ul_table=None):
        """Replaces the entries of the given slots only."""
        fields = {"slots": list(slots)}
        if dl_table is not None:
            fields["dl_table"] = dl_table
        if ul_table is not None:
            fields["ul_table"] = ul_table
        return self.call("custom_sched_set_slots", **fields)

    def reset(self):
        return self.call("custom_sched_reset")


def load_table_file(path):
    """Reads the custom_sched table of a YAML or JSON file."""
    with open(path) as f:
        data = json.load(f) if path.endswith(".json") else yaml.safe_load(f)
    # A full gNB YAML nests the table; a bare table file holds the keys directly.
    try:
        data = data["cell_cfg"]["scheduler"]["policy"]["custom_sched"]
    except (KeyError, TypeError):
        pass
    keys = ("mode", "direction", "period_slots", "dl_table", "ul_table")
    table = {k: data[k] for k in keys if k in data}
    # YAML reads 0x4601 as an integer, which the gNB accepts as is.
    return table


def print_table(result):
    print(f"version={result['version']} mode={result['mode']} direction={result['direction']} "
          f"period_slots={result['period_slots']}")
    for name in ("dl_table", "ul_table"):
        entries = sorted(result[name], key=lambda e: e["slot"])
        print(f"{name}: {len(entries)} entries")
        for e in entries:
            extra = " ".join(f"{k}={v}" for k, v in e.items() if k not in ("slot", "rnti"))
            print(f"  slot {e['slot']:5d}  {e['rnti']}  {extra}")



# ── banner: text on the spectrum analyzer waterfall ──────────────────────────────────────────────────────

BANNER_DOC = """banner: writes text on the spectrum analyzer waterfall by scheduling PDSCH row by row through the custom scheduler API.

Each letter is rendered from a TrueType font (DejaVu Sans Bold) onto a grid of RBs (frequency = x) by
waterfall rows (time = y), and each grid row is held in the DL slots for --lines-per-row analyzer sweeps.
Letters come one under the other, sent last letter first (U D U C O): the waterfall puts the newest line on top,
so it reads O C U D U from top to bottom (--backwards: the other way).

Resolution (--res):
  rb   (default) 51 columns, one per RB. A slot carries one contiguous grant (rb_start/nof_rbs), so a row with
       two strokes (the sides of an O) gives each stroke its own half of the DL slots. Every row uses the same
       split, so all strokes are equally bright: 10*log10(max strokes per row) dB below a full grant, -3 dB for
       OCUDU. Slots 0-1 are left out (SSB/SIB1 there would get the grant skipped).
  rbg  13 columns, one per RBG of 4 RBs (allocation type 0, any RBG pattern in every DL slot, full brightness).

Letter shape on screen: width = --cols RBs (~0.36 MHz each), height = --letter-rows x --lines-per-row waterfall
lines. With the analyzer at ANALYZER (one ~23 ms sweep per line) the default letter is 36 RBs (13 MHz) by 180
lines (~4 s): one letter fills a 200-line waterfall at the full 22 MHz view. Fewer lines per letter fit more
letters on screen but come out flatter; raise --letter-rows or --lines-per-row for taller letters.

Needs:
  - gNB with the custom scheduler, pdsch resource_allocation dynamic_switch, remote_control enabled,
  - one attached UE (--rnti) with a full DL buffer, e.g. iperf3 -c <UE IP> -u -b 100M -t 0,
  - spectrum_analyzer.py running (Run pressed). By default this script sets it to ANALYZER below.

Usage:
  custsched_ctl.py banner                    # loops OCUDU synced to the analyzer until Ctrl-C, then restores the table
  custsched_ctl.py banner "HI 5G" --no-loop  # other text, once
  custsched_ctl.py banner --backwards        # letters in reading order in time: reads U D U C O down the waterfall
  custsched_ctl.py banner --speed 5          # 5x faster; the analyzer view zooms out 5x to keep the letter shape
  custsched_ctl.py banner --dry-run          # print the expected waterfall
  custsched_ctl.py banner --res rbg          # coarse 13-column letters at full brightness
  custsched_ctl.py banner --no-sync --row-ms 70   # without the analyzer, fixed time per row
"""

ANALYZER_URL = "ws://127.0.0.1:8091/ws"
# Analyzer settings the banner is tuned for: the 20 MHz carrier in one 30.72 Msps capture (~23 ms per sweep),
# 15 kHz bins, average detector. Sent at start unless --no-configure-analyzer.
ANALYZER = {"start": 3399e6, "stop": 3421e6, "rate": 30.72e6, "fft": 2048, "avg": 160, "detector": "avg",
            "gain": 30.0, "usable": 0.75}
FONT_PATH = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"

# Cell of the base config: 51 RBs = 13 RBGs of 4 RBs (RBG 12 = RBs 48-50).
# DL slots of the 20-slot frame (7 DL + 1 special + 2 UL, twice).
NOF_RBS = 51
NOF_RBGS = 13
DL_SLOTS = list(range(0, 7)) + list(range(10, 17))
# DL slots shared out between the strokes of a row: all but 0-1, where SSB/SIB1 can collide with a grant and where
# the keep-alive grant goes.
MUX_SLOTS = [2, 3, 4, 5, 6, 10, 11, 12, 13, 14, 15, 16]
# Keep-alive: a small grant in slots 0-1 of every frame, through letters and blanks alike. Without it, after a
# couple of seconds with nothing scheduled (word spaces, the pause between loops) the first ~50 ms of the next
# letter came out with almost no data. It shows as a faint line at the carrier edge.
KEEPALIVE_SLOTS = [0, 1]
KEEPALIVE_RBS = "49-50"


class AnalyzerSync:
    """Follows the sweeps of spectrum_analyzer.py, to hold each row for a number of waterfall lines."""

    def __init__(self, url):
        try:
            self.ws = websocket.create_connection(url, timeout=5.0)
        except ConnectionRefusedError:
            raise SystemExit(f"Spectrum analyzer not reachable at {url}. Start it first:\n"
                             "  cd ~/MILCOM2026-Demo && sudo ./spectrum_analyzer.py\n"
                             "then press Run in the browser, or use --no-sync to pace by --row-ms.")
        self.sweep_s = None
        # The analyzer greets each client with an init message; it carries the NR carrier (centre, bandwidth).
        self.nr = None
        try:
            first = json.loads(self.ws.recv())
            if first.get("type") == "init":
                self.nr = first.get("nr")
        except (websocket.WebSocketTimeoutException, ValueError):
            pass

    def wait_sweeps(self, t_change, count, clean=False, timeout_s=10.0):
        """Waits for `count` sweeps that end after t_change (time.time() clock): `count` waterfall lines, the first
        of which mixes the old and new row. With clean=True only sweeps that started after t_change count."""
        got = 0
        deadline = time.time() + timeout_s
        while got < count:
            if time.time() > deadline:
                raise RuntimeError("no sweeps from the analyzer: is it running (Run pressed)?")
            msg = json.loads(self.ws.recv())
            if msg.get("type") != "sweep":
                continue
            self.sweep_s = msg["sweep_s"]
            # The analyzer stamps a sweep when it ends.
            if (msg["t"] - msg["sweep_s"] if clean else msg["t"]) >= t_change:
                got += 1

    def configure(self, params):
        """Sets the analyzer parameters (e.g. ANALYZER)."""
        self.ws.send(json.dumps({"type": "params", "params": params}))

    def display(self, **fields):
        """Sets display settings in every open analyzer page: merge = 'Line every' sweeps per waterfall line,
        view = [start_hz, stop_hz] display window (zoom), or None for the whole sweep."""
        self.ws.send(json.dumps({"type": "display", "display": fields}))

    def close(self):
        self.ws.close()


def render_glyphs(text, font_path, cols, rows):
    """One rows x cols boolean bitmap per character of text, all at the same scale: the tallest character spans
    `rows`, the widest `cols`, narrower ones are centred."""
    from PIL import Image, ImageDraw, ImageFont
    font = ImageFont.truetype(font_path, 400)
    chars = text.upper()
    boxes = {ch: font.getbbox(ch) for ch in set(chars) if not ch.isspace()}
    blank = [[False] * cols for _ in range(rows)]
    if not boxes:
        return [blank for _ in chars]
    top, bottom = min(b[1] for b in boxes.values()), max(b[3] for b in boxes.values())
    widest = max(b[2] - b[0] for b in boxes.values())
    glyphs = []
    for ch in chars:
        if ch not in boxes:
            glyphs.append(blank)
            continue
        x0, _, x1, _ = boxes[ch]
        img = Image.new("L", (x1 - x0, bottom - top), 0)
        ImageDraw.Draw(img).text((-x0, -top), ch, font=font, fill=255)
        w = max(1, round((x1 - x0) / widest * cols))
        px = img.resize((w, rows), Image.BOX).load()          # area average: a cell is on if half covered
        pad = (cols - w) // 2
        glyphs.append([[0 <= c - pad < w and px[c - pad, r] >= 128 for c in range(cols)] for r in range(rows)])
    return glyphs


def runs(units):
    """Contiguous runs of a sorted unit list, as (start, count)."""
    out = []
    for u in units:
        if out and u == out[-1][0] + out[-1][1]:
            out[-1][1] += 1
        else:
            out.append([u, 1])
    return [tuple(r) for r in out]


def slot_groups(k):
    """Splits MUX_SLOTS round-robin into k groups, one per stroke of a row."""
    return [MUX_SLOTS[i::k] for i in range(k)]


def parse_rb_range(text):
    """'49-50' or '50' -> (rb_start, nof_rbs); 'none' -> None."""
    if text.lower() == "none":
        return None
    a, _, b = text.partition("-")
    a, b = int(a), int(b or a)
    if not 0 <= a <= b < NOF_RBS:
        raise ValueError(f"RB range {text!r} must be within 0-{NOF_RBS - 1}")
    return a, b - a + 1


def banner_table(units, res, groups, rnti, mcs, keepalive=None):
    """Custom scheduler table that puts the given RBs (rb) or RBGs (rbg) on air for one row, letters in MUX_SLOTS,
    plus the keep-alive grant (rb_start, nof_rbs) in KEEPALIVE_SLOTS."""
    entries = []
    if res == "rbg":
        if units:
            entries = [{"slot": s, "rnti": rnti, "rbgs": units} for s in MUX_SLOTS]
    else:
        for (start, n), slots in zip(runs(units), groups):
            entries += [{"slot": s, "rnti": rnti, "rb_start": start, "nof_rbs": n} for s in slots]
    if keepalive:
        entries += [{"slot": s, "rnti": rnti, "rb_start": keepalive[0], "nof_rbs": keepalive[1]}
                    for s in KEEPALIVE_SLOTS]
    if mcs is not None:
        for e in entries:
            e["mcs"] = mcs
    entries.sort(key=lambda e: e["slot"])
    return {"mode": "strict", "direction": "dl", "period_slots": 20, "dl_table": entries}


SWEEP_S = 0.023                  # analyzer sweep period at ANALYZER settings (one waterfall line)
BASE_LETTER_ROWS = 60            # speed 1: 60 rows x 3 lines = 180 waterfall lines (~4 s) per letter
BASE_LINES_PER_ROW = 3
BASE_GAP_ROWS = 8
MIN_LETTER_ROWS = 12             # fewest rows that still render the font legibly
MAX_SPEED = BASE_LETTER_ROWS * BASE_LINES_PER_ROW / MIN_LETTER_ROWS   # 15: 12 rows of 1 line


def plan_speed(speed, letter_rows=None, lines_per_row=None, gap_rows=None):
    """Letter layout for a ticker speed: (letter_rows, sweeps_per_row, gap_rows, line_every, actual speed).

    speed <= 1: speed-1 layout, each waterfall line merges line_every = 1/speed sweeps (same shape, slower crawl).
    speed > 1: a letter gets 180/speed lines; rows keep 3 lines while that leaves 30+ rows (speed <= 2), then 2 lines
    while 20+ rows (speed <= 4.5), then 1 line. The caller zooms the view out by `speed` to keep the shape.
    With letter_rows or lines_per_row given, those are kept and speed > 1 only shortens rows (up to lines_per_row).
    """
    if not 0.01 <= speed <= MAX_SPEED:
        raise ValueError(f"--speed must be 0.01-{MAX_SPEED:g}: above that a letter has fewer than "
                         f"{MIN_LETTER_ROWS} rows and stops being readable")
    explicit = letter_rows is not None or lines_per_row is not None
    rows = BASE_LETTER_ROWS if letter_rows is None else letter_rows
    lpr = BASE_LINES_PER_ROW if lines_per_row is None else lines_per_row
    if rows < 5 or lpr < 1 or (gap_rows is not None and gap_rows < 0):
        raise ValueError("--letter-rows must be 5 or more, --lines-per-row 1 or more, --gap-rows 0 or more")
    gap_lines = BASE_GAP_ROWS * BASE_LINES_PER_ROW
    if speed <= 1:
        line_every = min(64, max(1, round(1 / speed)))
        gap = BASE_GAP_ROWS * BASE_LINES_PER_ROW // lpr if gap_rows is None else gap_rows
        return rows, lpr * line_every, gap, line_every, 1 / line_every
    if explicit:
        if speed > lpr:
            raise ValueError(f"--speed above {lpr} needs more than --lines-per-row {lpr}")
        spr = max(1, round(lpr / speed))
        gap = max(1, round(gap_lines / lpr)) if gap_rows is None else gap_rows
        return rows, spr, gap, 1, lpr / spr
    lines = BASE_LETTER_ROWS * BASE_LINES_PER_ROW / speed
    lpr = 3 if lines / 3 >= 30 else 2 if lines / 2 >= 20 else 1
    rows = max(MIN_LETTER_ROWS, round(lines / lpr))
    gap = max(1, round(gap_lines / speed / lpr)) if gap_rows is None else gap_rows
    return rows, lpr, gap, 1, BASE_LETTER_ROWS * BASE_LINES_PER_ROW / (rows * lpr)


def add_banner_args(p):
    p.add_argument("text", nargs="?", default="OCUDU", help="text to write (default OCUDU); quote it if it has spaces")
    p.add_argument("--backwards", action="store_true",
                   help="send the letters in reading order, so the waterfall (newest line on top) shows them reversed "
                        "from top to bottom; by default the last letter is sent first and the text reads top to bottom")
    p.add_argument("--speed", type=float, default=1.0,
                   help=f"ticker speed, 0.01-{MAX_SPEED:g}; 1 = one letter per ~4 s (180 waterfall lines). Below 1 "
                        "(0.5, 0.33, 0.25...) the analyzer merges 1/speed sweeps per waterfall line and rows are held "
                        "that much longer: same shape, slower crawl. Above 1 a letter gets 180/speed lines (fewer rows, "
                        "fewer lines per row) and the analyzer view zooms out by the same factor, so letters keep their "
                        "shape on screen, only smaller")
    p.add_argument("--auto-view", action=argparse.BooleanOptionalAction, default=True,
                   help="when synced and speed > 1, zoom the analyzer view out to --view-mhz x speed around the NR "
                        "carrier (default on); the whole sweep is shown again on exit")
    p.add_argument("--view-mhz", type=float, default=(ANALYZER["stop"] - ANALYZER["start"]) / 1e6,
                   help="view width at speed 1 that the letter shape is tuned for (default: the 22 MHz sweep)")
    p.add_argument("--rnti", default="any", help="RNTI of the UE, or any for whichever UE is attached")
    p.add_argument("--res", choices=["rb", "rbg"], default="rb",
                   help="columns: rb = 51 RBs (fine, strokes share the slots), rbg = 13 RBGs (coarse, full power)")
    p.add_argument("--cols", type=int, default=None,
                   help="letter width in columns (default 36 RBs with --res rb, 11 RBGs with --res rbg)")
    p.add_argument("--letter-rows", type=int, default=None, help="letter height in rows (default: from --speed)")
    p.add_argument("--lines-per-row", type=int, default=None,
                   help="analyzer sweeps (waterfall lines) per row when synced (default: from --speed)")
    p.add_argument("--gap-rows", type=int, default=None, help="blank rows after each letter (default: from --speed)")
    p.add_argument("--space-rows", type=int, default=None,
                   help="height of a space between words, and of the pause between loops, in rows "
                        "(default: a third of a letter)")
    p.add_argument("--keepalive", default=KEEPALIVE_RBS,
                   help=f"RBs of a small grant kept on air in slots {KEEPALIVE_SLOTS} the whole time, so the UE is never "
                        f"idle between letters (default {KEEPALIVE_RBS}, the top edge of the carrier; 'none' to drop it)")
    p.add_argument("--font", default=FONT_PATH, help="TrueType font file")
    p.add_argument("--mcs", type=int, default=None, help="fixed MCS of the grants (default: link adaptation)")
    p.add_argument("--mirror", action="store_true", help="flip left/right, if the waterfall shows high freq on the left")
    p.add_argument("--loop", action=argparse.BooleanOptionalAction, default=True,
                   help="repeat until Ctrl-C (default), or --no-loop to write the text once")
    p.add_argument("--sync", default=ANALYZER_URL,
                   help=f"spectrum_analyzer.py websocket to step rows on (default {ANALYZER_URL})")
    p.add_argument("--no-sync", dest="sync", action="store_const", const=None,
                   help="pace rows by --row-ms instead of the analyzer's sweeps")
    p.add_argument("--row-ms", type=float, default=70.0, help="time of a speed-1 row with --no-sync")
    p.add_argument("--configure-analyzer", action=argparse.BooleanOptionalAction, default=True,
                   help="when synced, set the analyzer to ANALYZER: 3399-3421 MHz, 30.72 Msps, fft 2048, avg 160, "
                        "average detector, gain 30 (default on)")
    p.add_argument("--dry-run", action="store_true", help="print the expected waterfall and exit (no gNB needed)")


def run_banner(args, error):
    """The banner subcommand. `error` reports a bad argument and exits (argparse's parser.error)."""
    width = NOF_RBS if args.res == "rb" else NOF_RBGS
    cols = args.cols or (36 if args.res == "rb" else 11)
    if not 3 <= cols <= width:
        error(f"--cols must be 3-{width} with --res {args.res}")
    if not args.text.strip():
        error("the text is empty")
    try:
        letter_rows, sweeps_per_row, gap_rows, line_every, speed = plan_speed(
            args.speed, args.letter_rows, args.lines_per_row, args.gap_rows)
    except ValueError as e:
        error(str(e))
    zoom = max(1.0, speed)                               # view zoom-out that keeps the letter shape
    # --no-sync: --row-ms is the time of a speed-1 row (BASE_LINES_PER_ROW sweeps); scale it per sweep held.
    row_ms = args.row_ms / BASE_LINES_PER_ROW * sweeps_per_row
    offset = (width - cols) // 2
    space_rows = max(1, letter_rows // 3) if args.space_rows is None else args.space_rows
    if space_rows < 0:
        error("--space-rows must be 0 or more")
    try:
        keepalive = parse_rb_range(args.keepalive)
    except ValueError as e:
        error(f"--keepalive: {e}")
    # Keep-alive RBs as display columns (RBs, or the RBGs holding them), to show them in the dry run.
    ka_units = set()
    if keepalive:
        ka_rbs = range(keepalive[0], keepalive[0] + keepalive[1])
        ka_units = set(ka_rbs) if args.res == "rb" else {rb // 4 for rb in ka_rbs}
        ka_units = {width - 1 - u for u in ka_units} if args.mirror else ka_units

    # Rows in display order: each letter top row first, then its blank gap rows; a space is space_rows blank rows.
    # A row is its list of RBs / RBGs.
    letters = []
    for ch, glyph in zip(args.text.upper(), render_glyphs(args.text, args.font, cols, letter_rows)):
        if ch.isspace():
            letters.append([[]] * space_rows)
            continue
        rows = []
        for bits in glyph:
            units = [offset + c for c, on in enumerate(bits) if on]
            rows.append(sorted(width - 1 - u for u in units) if args.mirror else units)
        letters.append(rows + [[]] * gap_rows)
    # Each letter goes out bottom row first, so it stands upright on a newest-on-top waterfall. Normally the last
    # letter goes first too, so the text reads top to bottom; --backwards sends the letters in reading order.
    order = letters if args.backwards else list(reversed(letters))
    sent = [r for rows in order for r in reversed(rows)]
    sent_text = args.text.upper() if args.backwards else args.text.upper()[::-1]

    strokes = max([len(runs(r)) for r in sent] + [1])
    if args.res == "rb" and strokes > len(MUX_SLOTS):
        raise SystemExit(f"a row has {strokes} strokes, more than the {len(MUX_SLOTS)} DL slots to share")
    groups = slot_groups(strokes)
    share = strokes if args.res == "rb" else 1           # rbg: one grant per slot carries every stroke
    level = f"{-10 * math.log10(share * len(DL_SLOTS) / len(MUX_SLOTS)):.1f} dB"
    view_hz = args.view_mhz * 1e6 * zoom
    if args.sync:
        pace = (f"{sweeps_per_row} analyzer sweeps, speed {speed:.3g}"
                + (f", waterfall line every {line_every} sweeps" if line_every > 1 else "")
                + (f", view zoomed out to {view_hz / 1e6:.0f} MHz" if zoom > 1 and args.auto_view else "")
                + (f", letters {zoom:.3g}x flatter: zoom the view out {zoom:.3g}x" if zoom > 1 and not args.auto_view
                   else ""))
    else:
        pace = f"{row_ms:.0f} ms"
    summary = (f"{args.text!r}: {len(letters)} letters of {cols}x{letter_rows} {args.res.upper()}s "
               f"({args.res} {offset}-{offset + cols - 1}), {len(sent)} rows of {pace}; "
               f"up to {strokes} strokes per row, level {level} vs. a full grant in every DL slot; "
               + (f"keep-alive RBs {args.keepalive} in slots {KEEPALIVE_SLOTS}" if keepalive else "no keep-alive"))

    def row_text(units):
        return "".join("#" if u in units else ":" if u in ka_units else "." for u in range(width))

    if args.dry_run:
        print(summary)
        if args.sync:
            lines = letter_rows * sweeps_per_row // line_every
            print(f"(one letter: {lines} waterfall lines, ~{letter_rows * sweeps_per_row * SWEEP_S:.1f} s; "
                  f"word space {space_rows * sweeps_per_row // line_every} lines)")
        print(f"(letters are sent {' '.join(sent_text)}, each bottom row first; the waterfall shows the last sent "
              f"on top, as below; ':' = keep-alive)")
        for units in reversed(sent):
            print(row_text(units))
        return

    client = CustSchedClient(args.addr, args.cell)
    sync = AnalyzerSync(args.sync) if args.sync else None
    if sync and args.configure_analyzer:
        sync.configure(ANALYZER)
        # Let the analyzer apply the new parameters before counting sweeps.
        sync.wait_sweeps(time.time() + 0.5, 2, clean=True)
    set_view = bool(sync and args.auto_view and zoom > 1)
    if sync:
        sync.display(merge=line_every)
        if set_view:
            centre = (sync.nr or {}).get("f") or (ANALYZER["start"] + ANALYZER["stop"]) / 2
            sync.display(view=[centre - view_hz / 2, centre + view_hz / 2])
    print("Writing " + summary)
    try:
        while True:
            t_next = time.monotonic()
            for i, units in enumerate(sent):
                t_change = time.time()
                client.set(**banner_table(units, args.res, groups, args.rnti, args.mcs, keepalive))
                set_ms = (time.time() - t_change) * 1000
                sweep = f" sweep={sync.sweep_s * 1000:.0f}ms" if sync and sync.sweep_s else ""
                print(f"\r  row {i + 1:4d}/{len(sent)}  " + row_text(units)
                      + f"  api={set_ms:.1f}ms{sweep}   ", end="", flush=True)
                if sync:
                    # The new table applies from the next slot after the reply, well under 1 ms.
                    sync.wait_sweeps(t_change, sweeps_per_row)
                else:
                    t_next += row_ms / 1000
                    time.sleep(max(0.0, t_next - time.monotonic()))
            # Between repeats: a word space, with only the keep-alive on air.
            client.set(**banner_table([], args.res, groups, args.rnti, args.mcs, keepalive))
            print()
            if not args.loop:
                break
            if sync:
                sync.wait_sweeps(time.time(), sweeps_per_row * space_rows)
            else:
                time.sleep(row_ms * space_rows / 1000)
    except KeyboardInterrupt:
        print()
    finally:
        client.reset()
        client.close()
        if sync:
            if line_every > 1:
                sync.display(merge=1)                        # back to one line per sweep
            if set_view:
                sync.display(view=None)                      # back to the whole sweep
            sync.close()
        print("Restored the startup table.")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--addr", default="127.0.0.1:8001", help="gNB remote-control address")
    ap.add_argument("--cell", type=int, default=0)
    sub = ap.add_subparsers(dest="op", required=True)
    sub.add_parser("get")
    p_set = sub.add_parser("set")
    p_set.add_argument("file", help="YAML or JSON file with the table")
    p_slots = sub.add_parser("set-slots")
    p_slots.add_argument("slots", type=int, nargs="+")
    p_slots.add_argument("--entry", action="append", default=[], help="DL entry as JSON; repeat for more entries")
    p_mode = sub.add_parser("mode")
    p_mode.add_argument("mode", choices=["strict", "hint"])
    sub.add_parser("reset")
    p_banner = sub.add_parser("banner", help="write text on the spectrum analyzer waterfall",
                              description=BANNER_DOC, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_banner_args(p_banner)
    args = ap.parse_args()

    if args.op == "banner":
        try:
            run_banner(args, p_banner.error)
        except RuntimeError as e:
            print(f"\nerror: {e}", file=sys.stderr)
            sys.exit(1)
        return

    client = CustSchedClient(args.addr, args.cell)
    try:
        if args.op == "get":
            print_table(client.get())
        elif args.op == "set":
            print(client.set(**load_table_file(args.file)))
        elif args.op == "set-slots":
            print(client.set_slots(args.slots, dl_table=[json.loads(e) for e in args.entry]))
        elif args.op == "mode":
            print(client.set(mode=args.mode))
        elif args.op == "reset":
            print(client.reset())
    except RuntimeError as e:
        print(f"gNB rejected the command: {e}", file=sys.stderr)
        sys.exit(1)
    finally:
        client.close()


if __name__ == "__main__":
    main()
