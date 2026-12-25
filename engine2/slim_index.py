"""Slim statewide search index for the Title tab.

The county shards (data/title/<county>.json) keep only the best-scoring rows
per county, so a zip-code or owner search in the dashboard could only see
~60K of the ~430K candidates. This module writes EVERY kept candidate as a
compact row, sharded by the first three digits of the zip code:

    data/title/all/zip206.json   {"generated_at": ..., "cols": [...], "rows": [[...], ...]}
    data/title/all/zips.json     {"21230": {"n": 192, "shard": "zip212"}, ...}

Columns (in order): account, zip, address, city, county, owner, owner2,
title_class, priority, assessed, equity, years_since_transfer, problem_count,
max_years_since_death, flags ("|"-joined), property_type, lat, lon.

Two entry points:
  * SlimIndex (used by title_scan while it iterates every candidate)
  * `python -m engine2.slim_index --from-shards` rebuilds the index from the
    existing county shards (partial, but lets the UI work before the next scan)
"""
import glob
import json
import os
import re
from collections import defaultdict

from engine2 import config

COLS = ["account", "zip", "address", "city", "county", "owner", "owner2", "cls", "priority", "assessed", "equity",
        "years", "problems", "death_years", "flags", "type"]
# flags are stored as a list of indexes into the shard's "flag_names" table (keeps the files small)
OUT = f"{config.OUTPUT_DIR}/all"


def _num(v):
    try:
        return round(float(v))
    except (TypeError, ValueError):
        return None


def slim_row(rec):
    p = rec.get("property") or {}
    z = re.sub(r"\D", "", str(p.get("zip_code") or ""))[:5]
    if len(z) != 5:
        z = "00000"
    dm = [m.get("years_since_death") or 0 for m in (p.get("death_matches") or []) if m.get("identity_confidence") != "LOW"]
    return [
        p.get("account_number") or rec.get("id"),
        z,
        p.get("property_address") or "",
        p.get("city") or "",
        p.get("county") or "",
        p.get("owner_name") or "",
        p.get("owner_name_2") or "",
        rec.get("title_class") or "",
        (rec.get("scores") or {}).get("priority", 0),
        _num(p.get("assessed_value")),
        _num(p.get("estimated_equity")),
        p.get("years_since_transfer") or 0,
        p.get("problem_count") or 0,
        max(dm) if dm else 0,
        list(rec.get("flags") or []),
        p.get("property_type") or "",
    ]


def shard_of(zip5):
    return f"zip{zip5[:3]}" if zip5 and zip5 != "00000" else "zip000"


class SlimIndex:
    def __init__(self):
        self.shards = defaultdict(list)
        self.zips = defaultdict(int)

    def add(self, rec):
        row = slim_row(rec)
        self.shards[shard_of(row[1])].append(row)
        self.zips[row[1]] += 1

    def write(self, dump, now):
        for name in glob.glob(f"{OUT}/zip*.json"):
            os.remove(name)
        for sh, rows in self.shards.items():
            rows.sort(key=lambda r: -(r[8] or 0))
            names = sorted({f for r in rows for f in r[14]})
            pos = {f: i for i, f in enumerate(names)}
            for r in rows:
                r[14] = [pos[f] for f in r[14]]
            dump(f"{OUT}/{sh}.json", {"generated_at": now, "cols": COLS, "flag_names": names, "rows": rows})
        dump(f"{OUT}/zips.json", {"generated_at": now, "total": sum(self.zips.values()),
                                   "zips": {z: {"n": n, "shard": shard_of(z)} for z, n in sorted(self.zips.items())}})
        return sum(len(r) for r in self.shards.values())


def from_shards():
    """Partial rebuild from the county shards already on disk (no SDAT index needed)."""
    from engine2.title_scan import _dump, _now
    idx = SlimIndex()
    seen = set()
    for fn in sorted(glob.glob(f"{config.OUTPUT_DIR}/*.json")):
        base = os.path.basename(fn)
        if base in ("summary.json", "people.json", "top.json"):
            continue
        for rec in json.load(open(fn, encoding="utf-8")).get("rows", []):
            if rec.get("id") in seen:
                continue
            seen.add(rec.get("id"))
            idx.add(rec)
    n = idx.write(_dump, _now())
    print(f"slim index: {n} rows in {len(idx.shards)} shards, {len(idx.zips)} zips (from county shards — partial until the next scan)")


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--from-shards", action="store_true")
    a = ap.parse_args()
    if a.from_shards:
        from_shards()
