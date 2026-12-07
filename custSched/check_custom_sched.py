#!/usr/bin/env python3
"""Checks the PDSCH grants of a gNB log against the custom_sched DL table.

Usage: check_custom_sched.py [gnb_log] [custom_sched.yml]

Needs mac_level: debug in the gNB config, so that the log has the SCHED "Slot decisions" lines.
Only new transmissions (nrtx=0) of DRB data are checked. Grants that carry only SRBs (lcid 0-2) or MAC CEs
(lcid 33-63) are exempt, as the SRB slice keeps the fallback policy.

A grant fails the check when:
- the table does not list its UE in that slot (strict mode only),
- its RBs differ from the entry's rbgs or rb_start/nof_rbs, or its RB count differs from a nof_rbs-only entry,
- its MCS differs from the entry's mcs,
- its symbols differ from the entry's symbols.
"""
import collections
import os
import re
import sys

import yaml

LOG = sys.argv[1] if len(sys.argv) > 1 else "/tmp/gnb_custSched.log"
CFG = sys.argv[2] if len(sys.argv) > 2 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "custom_sched.yml")

# Cell of the base config: 20 MHz at 30 kHz SCS -> 51 RBs, 20 slots per frame. rbg_size config1 -> RBGs of 4 RBs.
SLOTS_PER_FRAME = 20
NOF_RBS = 51
RBG_SIZE = 4

HEADER_RE = re.compile(r"\[SCHED\s*\].*\[\s*(\d+)\.(\d+)\]\s+Slot decisions")
# rb= is "[a..b)" for contiguous grants and "{[a, b), [c, d)}" for RBG (type 0) grants.
PDSCH_RE = re.compile(
    r"-\s+UE PDSCH: ue=\d+ c-rnti=(0x[0-9a-fA-F]+).*?rb=(\[\d+\.\.\d+\)|\{[^}]*\}) symb=\[(\d+)\.\.(\d+)\)"
    r".*?mcs=(\d+).*?nrtx=(\d+)(.*)")
TYPE1_RE = re.compile(r"\[(\d+)\.\.(\d+)\)")
TYPE0_RE = re.compile(r"\[(\d+), (\d+)\)")
LCID_RE = re.compile(r"lcid=(\d+)")


def parse_rbs(field):
    """Returns the set of RBs of a log rb= field."""
    pattern = TYPE1_RE if field.startswith("[") else TYPE0_RE
    rbs = set()
    for start, stop in pattern.findall(field):
        rbs.update(range(int(start), int(stop)))
    return frozenset(rbs)


def fmt_rbs(rbs):
    """Formats a set of RBs as ranges, e.g. 0-11,28-39."""
    if not rbs:
        return "-"
    out, sorted_rbs = [], sorted(rbs)
    start = prev = sorted_rbs[0]
    for rb in sorted_rbs[1:] + [None]:
        if rb is None or rb != prev + 1:
            out.append(f"{start}-{prev}" if start != prev else f"{start}")
            start = rb
        prev = rb
    return ",".join(out)


def expected_rbs(entry):
    """Returns the RBs the entry fixes, or None when the entry does not fix their position."""
    if entry.get("rbgs"):
        rbs = set()
        for k in entry["rbgs"]:
            rbs.update(range(k * RBG_SIZE, min((k + 1) * RBG_SIZE, NOF_RBS)))
        return frozenset(rbs)
    if "rb_start" in entry:
        return frozenset(range(int(entry["rb_start"]), int(entry["rb_start"]) + int(entry["nof_rbs"])))
    return None


def load_table(path):
    with open(path) as f:
        cfg = yaml.safe_load(f)
    custom = cfg["cell_cfg"]["scheduler"]["policy"]["custom_sched"]
    period = int(custom.get("period_slots", 20))
    # table[slot][rnti] = entry. A UE listed twice in a slot keeps its first entry, like the scheduler.
    table = collections.defaultdict(dict)
    for entry in custom.get("dl_table", []):
        # "any" matches any UE that has no entry of its own in the slot; it is stored under key None.
        key = None if str(entry["rnti"]).lower() == "any" else int(str(entry["rnti"]), 0)
        table[int(entry["slot"])].setdefault(key, entry)
    return period, custom.get("mode", "strict"), table


def entry_desc(entry):
    parts = []
    if entry.get("rbgs"):
        parts.append(f"rbs={fmt_rbs(expected_rbs(entry))}")
    elif "rb_start" in entry:
        parts.append(f"rbs={fmt_rbs(expected_rbs(entry))}")
    elif "nof_rbs" in entry:
        parts.append(f"n={entry['nof_rbs']}")
    if "mcs" in entry:
        parts.append(f"mcs={entry['mcs']}")
    if entry.get("symbols"):
        parts.append(f"sym={entry['symbols'][0]}-{entry['symbols'][1] - 1}")
    return " ".join(parts)


def main():
    period, mode, table = load_table(CFG)

    per_slot = collections.defaultdict(collections.Counter)
    # Most frequent (RBs, MCS) seen per slot and UE, for the summary.
    seen_alloc = collections.defaultdict(collections.Counter)
    violations = collections.defaultdict(list)
    nof_grants = nof_retx = nof_srb = 0
    slot_idx = None
    with open(LOG, errors="replace") as f:
        for line in f:
            m = HEADER_RE.search(line)
            if m:
                sfn, slot = int(m.group(1)), int(m.group(2))
                slot_idx = (sfn * SLOTS_PER_FRAME + slot) % period
                continue
            m = PDSCH_RE.search(line)
            if not m or slot_idx is None:
                continue
            rnti = int(m.group(1), 16)
            rbs = parse_rbs(m.group(2))
            symbols = (int(m.group(3)), int(m.group(4)))
            mcs = int(m.group(5))
            nrtx = int(m.group(6))
            lcids = {int(x) for x in LCID_RE.findall(m.group(7))}
            nof_grants += 1
            if nrtx > 0:
                nof_retx += 1
                continue
            # SRBs (LCID 0-2) and MAC CEs (DL LCID 33-63, e.g. 61 = Timing Advance Command) go through the SRB slice.
            if lcids and all(l <= 2 or l >= 33 for l in lcids):
                nof_srb += 1
                continue
            per_slot[slot_idx][rnti] += 1
            seen_alloc[(slot_idx, rnti)][(rbs, mcs, symbols)] += 1

            entry = table[slot_idx].get(rnti, table[slot_idx].get(None))
            if entry is None:
                if mode == "strict":
                    violations["UE not listed in slot"].append((slot_idx, rnti, line.strip()))
                continue
            exp = expected_rbs(entry)
            if exp is not None and rbs != exp:
                violations["RBs differ from table"].append((slot_idx, rnti, line.strip()))
            elif exp is None and "nof_rbs" in entry and len(rbs) != int(entry["nof_rbs"]):
                violations["RB count differs from table"].append((slot_idx, rnti, line.strip()))
            if "mcs" in entry and mcs != int(entry["mcs"]):
                violations["MCS differs from table"].append((slot_idx, rnti, line.strip()))
            if entry.get("symbols") and symbols != tuple(int(x) for x in entry["symbols"]):
                violations["Symbols differ from table"].append((slot_idx, rnti, line.strip()))

    print(f"log={LOG}\ntable={CFG} mode={mode} period={period}")
    print(f"UE PDSCH grants: {nof_grants} (retx={nof_retx}, srb/ce-only={nof_srb})\n")
    print("slot | table                                   | new-tx DRB grants: rnti:count [most common rbs mcs]")
    for s in range(period):
        listed = "; ".join(f"{'any' if r is None else hex(r)} {entry_desc(e)}".strip() for r, e in table[s].items()) or "-"
        got = []
        for r, n in sorted(per_slot[s].items()):
            (rbs, mcs, sym), _ = seen_alloc[(s, r)].most_common(1)[0]
            got.append(f"{hex(r)}:{n} [rbs={fmt_rbs(rbs)} mcs={mcs} sym={sym[0]}-{sym[1] - 1}]")
        print(f"{s:4d} | {listed:39s} | {', '.join(got) or '-'}")
    print()
    if mode != "strict":
        print("Hint mode: unlisted UEs may take slots, so only RBs and MCS of listed UEs are checked.")
    if violations:
        total = sum(len(v) for v in violations.values())
        print(f"FAIL: {total} grants break the table.")
        for cause, items in violations.items():
            print(f"  {cause}: {len(items)}. First ones:")
            for slot, rnti, text in items[:3]:
                print(f"    slot={slot} rnti={hex(rnti)}: {text}")
        sys.exit(1)
    print("PASS: every new-tx DRB grant matches the UE, RBs, MCS and symbols of its table entry.")


if __name__ == "__main__":
    main()
