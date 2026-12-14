"""
Firm watch: statewide SDAT search (licensed feed, owner + mailing address) for
parcels tied to the Chase, Chase & Hammerschlag / Zukerberg network.

Finds every Maryland parcel where:
  - the tax bill mails to a watched address (the firm's office, Bonita Woods' office), or
  - an owner name matches a watched person/LLC, or
  - any of the last three grantors is ZUKERBERG (PR sales), with today's owner + mailing.

Writes data/players/firm_watch.json. Run by .github/workflows/firm-watch.yml.
"""
import json
import logging
import os
import re
from datetime import datetime, timezone

import requests

from engine2 import config
from engine2.build_index import _get
from engine2.repeat_buyers import columns

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("firm_watch")

OUT = "data/players/firm_watch.json"

MAIL = ["%1190%NORTHERN%", "%SISTER PIERRE%", "%12210 BONITA%"]
OWNERS = ["%ZUKERBERG%", "%NOCHUMOWITZ%", "%HAMMERSCHLAG%", "CHASE I%", "CHASE HARRY%", "CHASE WILLIAM I%",
          "%BONITA WOODS%", "%ROSS ADAM%", "%GROUND RENT HOLD%", "%HIGHLAND INVESTORS CAPITAL%",
          "%DECORATIVE WOOD DESIGN%", "ADLER ROY%"]
GRANTORS = ["%ZUKERBERG%"]


def main():
    s = requests.Session()
    ds = config.DATASET_ID
    cols = columns(ds, s)
    log.info("cols found: %s", sorted(cols))
    url = f"https://opendata.maryland.gov/resource/{ds}.json"
    sel = ",".join(cols.values())
    inv = {v: k for k, v in cols.items()}
    hits = {}

    def run(label, field_alias, pat):
        f = cols.get(field_alias)
        if not f:
            log.warning("no column for %s", field_alias)
            return
        off = 0
        while True:
            rows = _get(url, {"$select": sel, "$where": f"upper({f}) like '{pat}'", "$limit": 5000, "$offset": off}, s) or []
            for r in rows:
                rec = {inv[k]: (v.strip() if isinstance(v, str) else v) for k, v in r.items() if k in inv}
                key = rec.get("acct")
                h = hits.setdefault(key, {**rec, "matched": []})
                h["matched"].append(f"{label}:{pat.strip('%')}")
            log.info("%s %s -> %d (offset %d)", label, pat, len(rows), off)
            if len(rows) < 5000:
                break
            off += 5000

    for p in MAIL:
        run("mail", "mail_addr", p)
    for p in OWNERS:
        run("owner1", "owner1", p)
        run("owner2", "owner2", p)
    for p in GRANTORS:
        for g in ("g1", "g2", "g3"):
            run(g, g, p)

    out = {"generated": datetime.now(timezone.utc).isoformat(), "dataset": ds,
           "count": len(hits), "rows": sorted(hits.values(), key=lambda r: (r.get("county") or "", r.get("addr") or ""))}
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(out, open(OUT, "w"), indent=1)
    log.info("wrote %d parcels", len(hits))


if __name__ == "__main__":
    main()
