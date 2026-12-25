"""
Scan the SDAT index for unresolved-title candidates and write dashboard shards.

  python -m engine2.title_scan            # uses .cache/sdat.sqlite
  python -m engine2.title_scan --index other.sqlite --limit 200000

Outputs (committed):
  data/title/summary.json          counts, code distributions, run info
  data/title/top.json              statewide top rows by research priority
  data/title/<county_slug>.json    top rows per county
  data/title/people.json           person_key -> accounts (one person, many parcels)
Also backfills lat/lon into data/leads.json properties by account number so the
obituary dashboard can show the same aerial panel.
"""

import argparse
import glob
import heapq
import json
import logging
import os
import re
import sqlite3
from collections import Counter, defaultdict
from datetime import datetime, timezone

from engine2 import config
from engine2.build_index import ALL_ALIASES
from engine2.death_index import DeathIndex
from engine2.score import score, title_class
from engine2.signals import analyze
from engine2.slim_index import SlimIndex

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("title_scan")

LEADS_PATH = "data/leads.json"


def slug(county):
    return re.sub(r"[^a-z0-9]+", "-", (county or "unknown").lower()).strip("-")


def _now():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _dump(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, path)


def code_distributions(db):
    out = {}
    for col in ("occupancy", "homestead", "condition"):
        rows = db.execute(f"SELECT {col}, COUNT(*) FROM parcels GROUP BY {col} ORDER BY 2 DESC LIMIT 25").fetchall()
        out[col] = [[k if k is not None else "", n] for k, n in rows]
    return out


def _previous_found_at():
    """account -> found_at from the last run's shards, so timestamps mean 'first seen'."""
    seen = {}
    if not os.path.isdir(config.OUTPUT_DIR):
        return seen
    for name in os.listdir(config.OUTPUT_DIR):
        if not name.endswith(".json") or name in ("summary.json", "people.json"):
            continue
        try:
            with open(os.path.join(config.OUTPUT_DIR, name), encoding="utf-8") as f:
                for rec in json.load(f).get("rows", []):
                    if rec.get("id") and rec.get("found_at"):
                        seen.setdefault(rec["id"], rec["found_at"])
        except (OSError, ValueError):
            continue
    return seen


def load_taxsale():
    """Merge data/distress/taxsale-*.json → {acct: record}; newest year wins.

    Each record also carries the set of years the account appeared in, so a
    parcel that keeps coming back can be scored as a repeat.
    """
    merged, suffix16, years = {}, {}, defaultdict(set)
    for path in sorted(glob.glob(f"{config.TAXSALE_DIR}/taxsale-*.json")):
        try:
            recs = json.load(open(path, encoding="utf-8")).get("records", {})
        except (OSError, ValueError):
            continue
        for k, v in recs.items():
            years[k].add(int(v.get("year") or 0))
            if k.startswith("16*"):
                suffix16[k[3:]] = v
            else:
                merged[k] = v
    for k, v in merged.items():
        v["years_listed"] = sorted(y for y in years[k] if y)
    for k, v in suffix16.items():
        v["years_listed"] = sorted(y for y in years["16*" + k] if y)
    log.info("tax-sale records: %d (+%d Montgomery by account)", len(merged), len(suffix16))
    return merged, suffix16


def tier_death_match(prop, flags):
    """Evidence tiers for the 1973-2014 death-index match.

    CONFIRMED    : a Register of Wills estate for this owner, a HIGH identity match, or all owners matched.
    CORROBORATED : MEDIUM identity match plus a hard signal (tax sale, vacant/code/water case, estate record)
                   or the softer trio: death recorded in the property's county + no homestead + absentee.
    UNVERIFIED   : a bare MEDIUM name match. Stays visible and searchable, but no longer scores like a dead
                   owner, is out of the deceased presets, and goes on the Land Records proof-of-life queue.
    DISPROVEN    : the SDAT record shows the "decedent" acting after the death date (ALIVE_EVIDENCE).
    """
    dm = prop.get("death_matches") or []
    if "ALIVE_EVIDENCE" in flags:
        for f in ("DECEASED_SOLE_OWNER_HIGH", "DECEASED_SOLE_OWNER_MEDIUM", "DECEASED_SOLE_OWNER_LOW", "ALL_OWNERS_DECEASED"):
            flags.discard(f)
        flags.add("DEATH_MATCH_DISPROVEN")
        prop["death_tier"] = "DISPROVEN"
        return
    if "DECEASED_SOLE_OWNER_MEDIUM" in flags:
        hard = bool(flags & {"TAX_SALE_SOLD", "TAX_SALE_STRUCK", "TAX_SALE_LISTED", "TAX_SALE_REPEAT", "VACANT_NOTICE", "CODE_VIOLATIONS",
                             "NUISANCE_CASE", "REPEAT_CODE_CASES", "ZERO_WATER_USAGE", "WATER_SHUTOFF", "FIRE", "RECEIVERSHIP",
                             "FORECLOSURE_REGISTRY", "DEMO_PERMIT", "PROBATE_NONE_FOUND", "PROBATE_CLOSED_STILL_TITLED",
                             "PROBATE_OPEN", "PROBATE_OPEN_STALE"})
        m = dm[0] if dm else {}
        same_county = bool(m) and (m.get("death_county_code") or "") == (prop.get("county_code") or "").zfill(2)
        soft = same_county and "NO_HOMESTEAD" in flags and "ABSENTEE" in flags
        if not (hard or soft):
            flags.discard("DECEASED_SOLE_OWNER_MEDIUM")
            flags.add("DECEASED_SOLE_OWNER_UNVERIFIED")
            prop["death_tier"] = "UNVERIFIED"
            return
        prop["death_tier"] = "CORROBORATED"
        return
    if prop.get("probate") or "DECEASED_SOLE_OWNER_HIGH" in flags or "ALL_OWNERS_DECEASED" in flags:
        prop["death_tier"] = "CONFIRMED"
    elif "DECEASED_SOLE_OWNER_LOW" in flags or "CO_OWNER_DECEASED" in flags:
        prop["death_tier"] = "WEAK"


class ProofOfLifeQueue:
    """Every death-matched owner the scan still believes, for the Land Records proof-of-life pass
    (tools/landrec_verify.js runs it in Ray's logged-in browser; results land in data/overrides/alive_auto.json)."""
    def __init__(self):
        self.rows = []

    def add(self, rec):
        p = rec["property"]
        if p.get("death_tier") not in ("CONFIRMED", "CORROBORATED", "UNVERIFIED"):
            return
        for m in p.get("death_matches") or []:
            if m.get("identity_confidence") == "LOW":
                continue
            o = next((o for o in p.get("owners") or [] if isinstance(o, dict) and o.get("normalized_name") == m.get("owner")), {})
            self.rows.append({"acct": p["account_number"], "cc": (p.get("county_code") or "").zfill(2), "county": p.get("county"),
                              "last": o.get("last_name") or "", "first": o.get("first_name") or "", "mi": o.get("middle_initial") or "",
                              "name": m.get("owner"), "death": m.get("death_date"), "tier": p.get("death_tier"),
                              "priority": rec["scores"]["priority"], "address": p.get("property_address")})

    def write(self, dump, now):
        self.rows.sort(key=lambda r: (-(r["priority"] or 0), r["acct"]))
        dump("data/verify/queue.json", {"generated_at": now, "count": len(self.rows), "rows": self.rows})
        return len(self.rows)


def load_alive():
    try:
        raw = json.load(open(config.ALIVE_OVERRIDES_PATH, encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    out = {k: set(v.get("names") or ["*"]) for k, v in raw.items() if not k.startswith("_")}
    try:   # results of the Land Records proof-of-life pass (tools/landrec_verify.js)
        auto = json.load(open("data/overrides/alive_auto.json", encoding="utf-8"))
        for k, v in auto.items():
            if k.startswith("_") or not v.get("alive"):
                continue
            out.setdefault(k, set()).update(v.get("names") or ["*"])
    except (OSError, ValueError):
        pass
    log.info("alive overrides: %d parcels", len(out))
    return out


def load_probate():
    """account -> [estate records]; a parcel can carry several (multi-generation)."""
    recs = {}
    for path in glob.glob(f"{config.PROBATE_DIR}/*.json"):
        try:
            data = json.load(open(path, encoding="utf-8"))
        except (OSError, ValueError):
            continue
        acct = os.path.splitext(os.path.basename(path))[0]
        if isinstance(data, dict) and "estates" in data:
            recs[acct] = data["estates"]
        elif isinstance(data, dict) and data.get("estate_number"):
            recs[acct] = [data]
    log.info("probate records (manual imports): %d parcels, %d estates",
             len(recs), sum(len(v) for v in recs.values()))
    return recs


DISTRESS_PATH = os.path.join(config.TAXSALE_DIR, "signals.json")


def load_distress():
    """account -> [signal records] written by engine2.distress_watch (fires, vacant
    notices, receivership, code cases, demo permits, foreclosure registry)."""
    try:
        data = json.load(open(DISTRESS_PATH, encoding="utf-8"))
    except (OSError, ValueError):
        log.info("distress signals: none (%s missing)", DISTRESS_PATH)
        return {}
    by = data.get("by_account") or {}
    log.info("distress signals: %d parcels, %d signals (generated %s)", len(by),
             sum(len(v) for v in by.values()), data.get("generated_at"))
    return by


def apply_distress(prop, flags, distress):
    if flags & {"POOR_CONDITION", "BELOW_AVG_CONDITION"} and "ABSENTEE" in flags:
        flags.add("NEGLECT_PROFILE")
    sigs = distress.get(prop["account_number"] or "")
    if not sigs:
        return
    for s in sigs:
        kind = s.get("kind")
        if kind == "FIRE":
            flags.add("FIRE" if s.get("precision") == "exact" else "FIRE_BLOCK")
            if s.get("cooling"):
                flags.add("FIRE_COOLING")
        elif kind in config.DISTRESS_HARD_POINTS:
            flags.add(kind)
            if kind == "WATER_SHUTOFF" and (s.get("shutoffs") or 0) >= 3:
                flags.add("WATER_SHUTOFF_CHRONIC")
    if "ZERO_WATER_USAGE" in flags and (prop.get("homestead_code") or "").strip():
        # Owner claims it as home and uses no MetCom water: almost always a private
        # well on a sewer-only account. Keep the signal visible but score it low.
        flags.discard("ZERO_WATER_USAGE")
        flags.add("ZERO_WATER_HOMESTEAD")
    kinds = {s.get("kind") for s in sigs if not (s.get("kind") == "ZERO_WATER_USAGE" and "ZERO_WATER_HOMESTEAD" in flags)}
    if len(kinds) >= 2:
        flags.add("STACKED_SIGNALS")
    prop["signals"] = sigs


PROBATE_FLAG = {"D3": "PROBATE_CLOSED_STILL_TITLED", "D2-S": "PROBATE_OPEN_STALE",
                "D2": "PROBATE_OPEN", "D1": "PROBATE_NONE_FOUND"}
KEEP = ("estate_number", "county", "status", "type", "decedent", "date_of_death", "date_opened",
        "date_closed", "will", "foreign_proceeding", "personal_reps", "interested_persons",
        "last_docket_activity", "days_since_last_docket", "death_to_probate_days",
        "title_class", "title_class_label", "imported_at", "source")


def apply_probate(prop, flags, probate):
    recs = probate.get(prop["account_number"] or "")
    if not recs:
        return
    out = []
    for rec in recs:
        f = PROBATE_FLAG.get(rec.get("title_class", ""))
        if f:
            flags.add(f)
        if rec.get("foreign_proceeding"):
            flags.add("FOREIGN_PROBATE")
        slim = {k: rec.get(k) for k in KEEP}
        slim["docket_entries"] = len(rec.get("docket") or [])
        out.append(slim)
    # Two or more estates on one parcel = the owner died, then an heir died
    if len({r.get("decedent") for r in out if r.get("decedent")}) > 1:
        flags.add("MULTI_GENERATION_ESTATES")
    prop["probate_estates"] = out
    prop["probate"] = out[0]


def apply_taxsale(prop, flags, taxsale, suffix16):
    acct = prop["account_number"] or ""
    rec = taxsale.get(acct)
    if not rec and acct.startswith("16") and acct[-8:] in suffix16:
        rec = suffix16[acct[-8:]]
    if not rec:
        return
    st = rec.get("status")
    yr = int(rec.get("year") or 0)
    current = yr >= datetime.now().year - 1
    if st in ("SOLD", "STRUCK", "LISTED") and current:
        # a live lien is hard, verified distress
        flags.add(f"TAX_SALE_{st}")
    elif st in ("SOLD", "STRUCK", "LISTED"):
        # an old sale with no newer listing was most likely redeemed or went void;
        # keep it as history, not as a current +50 hard signal
        flags.add("TAX_SALE_HISTORY")
    if len(rec.get("years_listed") or []) > 1:
        flags.add("TAX_SALE_REPEAT")
    prop["tax_sale"] = {k: rec.get(k) for k in ("year", "status", "face", "bid", "bidder", "owner", "source", "years_listed", "partial") if rec.get(k) is not None}


def scan(index_path=config.INDEX_PATH, limit=None, backfill=True):
    taxsale, suffix16 = load_taxsale()
    probate = load_probate()
    alive = load_alive()
    distress = load_distress()
    deaths = DeathIndex()
    try:
        deaths.load()
    except Exception as e:  # never let the death provider break the scan
        log.error("death index unavailable: %s", e)
        deaths = None
    previous = _previous_found_at()
    run_at = _now()
    db = sqlite3.connect(index_path)
    db.row_factory = sqlite3.Row
    meta = dict(db.execute("SELECT k, v FROM meta").fetchall())
    total_rows = int(meta.get("rows", 0) or 0)

    per_county = defaultdict(list)     # county_slug -> heap of (priority, seq, record)
    per_county_verified = defaultdict(list)  # rows with a verified distress record: never capped
    per_county_signal = defaultdict(list)    # signal-only rows (no title/tax-sale/probate record): capped separately
    slim = SlimIndex()
    pol = ProofOfLifeQueue()  # every kept candidate, for statewide zip/owner search (data/title/all)
    statewide = []
    people = defaultdict(list)
    flag_counts, class_counts, county_counts = Counter(), Counter(), Counter()
    scanned = kept = 0
    seq = 0

    have = {r[1] for r in db.execute("PRAGMA table_info(parcels)").fetchall()}
    cols = [a for a in ALL_ALIASES if a in have]
    missing_cols = [a for a in ALL_ALIASES if a not in have]
    if missing_cols:
        log.info("index lacks columns %s (added at the next index rebuild)", missing_cols)
    sql = f"SELECT {', '.join(cols)} FROM parcels"
    if limit:
        sql += f" LIMIT {int(limit)}"
    cur = db.execute(sql)
    while True:
        chunk = cur.fetchmany(20000)
        if not chunk:
            break
        for r in chunk:
            scanned += 1
            acct = r["acct"] or ""
            in_taxsale = acct in taxsale or (acct.startswith("16") and acct[-8:] in suffix16)
            res = analyze(dict(r), force=in_taxsale or acct in probate or acct in distress, deaths=deaths, alive=alive.get(acct))
            if not res:
                continue
            prop, flags, facts = res
            apply_taxsale(prop, flags, taxsale, suffix16)
            apply_probate(prop, flags, probate)
            apply_distress(prop, flags, distress)
            tier_death_match(prop, flags)
            prop["problem_stack"] = config.problem_stack(flags)
            prop["problem_count"] = len(prop["problem_stack"])
            s = score(prop, flags, facts)
            verified = s.get("distress_verified", False) or bool(prop.get("probate"))
            if s["priority"] < config.MIN_PRIORITY_TO_KEEP and not verified:
                continue
            code, label = title_class(flags, facts)
            rec = {
                "id": prop["account_number"],
                "lead_source": "DECEASED_PROPERTY_OWNER",
                "title_class": code,
                "title_class_label": label,
                "flags": sorted(flags),
                "scores": s,
                "property": prop,
                "found_at": previous.get(prop["account_number"], run_at),
            }
            kept += 1
            seq += 1
            slim.add(rec)
            pol.add(rec)
            for f in flags:
                flag_counts[f] += 1
            class_counts[code] += 1
            cs = slug(prop["county"])
            county_counts[prop["county"]] += 1
            for o in prop["owners"]:
                people[o["person_key"]].append(prop["account_number"])
            item = (s["priority"], seq, rec)
            signal_only = code == "X1" and not prop.get("tax_sale") and not prop.get("probate")
            if signal_only:
                # Baltimore City alone has ~11k open vacant notices; keep the best-scoring ones per county
                h = per_county_signal[cs]
                if len(h) < config.SIGNAL_ONLY_PER_COUNTY:
                    heapq.heappush(h, item)
                else:
                    heapq.heappushpop(h, item)
            elif verified:
                # verified-distress rows (tax sale etc.) bypass the per-county cap
                per_county_verified[cs].append(item)
            else:
                h = per_county[cs]
                if len(h) < config.PER_COUNTY_LIMIT:
                    heapq.heappush(h, item)
                else:
                    heapq.heappushpop(h, item)
            if len(statewide) < config.STATEWIDE_TOP_LIMIT:
                heapq.heappush(statewide, item)
            else:
                heapq.heappushpop(statewide, item)
        if scanned % 200000 < 20000:
            log.info("scanned %d, kept %d", scanned, kept)

    # Cross-link: same person on multiple parcels
    multi = {k: v for k, v in people.items() if len(set(v)) > 1}

    def finalize(heap):
        rows = [rec for _, _, rec in sorted(heap, key=lambda x: -x[0])]
        for rec in rows:
            accts = multi.get(next((o["person_key"] for o in rec["property"]["owners"]), None), [])
            rec["other_parcels_same_owner"] = sorted(set(a for a in accts if a != rec["id"]))[:10]
        return rows

    counties = {}
    for cs in set(per_county) | set(per_county_verified) | set(per_county_signal):
        rows = finalize(list(per_county.get(cs, [])) + per_county_verified.get(cs, []) + list(per_county_signal.get(cs, [])))
        counties[cs] = {"county": rows[0]["property"]["county"] if rows else cs, "count": len(rows),
                        "total_candidates": county_counts[rows[0]["property"]["county"]] if rows else 0}
        _dump(f"{config.OUTPUT_DIR}/{cs}.json", {"generated_at": _now(), "county": counties[cs]["county"], "rows": rows})
    _dump(f"{config.OUTPUT_DIR}/top.json", {"generated_at": _now(), "rows": finalize(statewide)})
    slim_rows = slim.write(_dump, _now())
    log.info("proof-of-life queue: %d owners", pol.write(_dump, _now()))
    log.info("slim search index: %d rows", slim_rows)
    _dump(f"{config.OUTPUT_DIR}/people.json", {"generated_at": _now(), "multi_parcel_owners": multi})

    summary = {
        "generated_at": _now(),
        "index_built_at": meta.get("built_at"),
        "index_rows": total_rows,
        "scanned": scanned,
        "candidates": kept,
        "searchable": slim_rows,
        "counties": counties,
        "flags": dict(flag_counts.most_common()),
        "classes": dict(class_counts.most_common()),
        "code_distributions": code_distributions(db),
        "presets": config.PRESETS,
        "config": {
            "min_priority": config.MIN_PRIORITY_TO_KEEP,
            "per_county_limit": config.PER_COUNTY_LIMIT,
            "stale_years": config.CANDIDATE_MIN_YEARS_SINCE_TRANSFER,
            "weights": config.PRIORITY_WEIGHTS,
        },
    }
    _dump(f"{config.OUTPUT_DIR}/summary.json", summary)
    log.info("done: scanned %d, candidates %d, counties %d", scanned, kept, len(counties))
    if backfill:
        backfill_leads_coords(db)
    db.close()
    return summary


def backfill_leads_coords(db):
    """Add lat/lon (and deed ref) to obituary-engine properties that lack them."""
    if not os.path.exists(LEADS_PATH):
        return
    with open(LEADS_PATH, encoding="utf-8") as f:
        store = json.load(f)
    changed = 0
    for lead in store.get("leads", []):
        for p in lead.get("properties", []):
            if p.get("lat") or not p.get("account_number"):
                continue
            row = db.execute("SELECT lat, lon, deed_liber, deed_folio, occupancy FROM parcels WHERE acct = ?",
                             (p["account_number"],)).fetchone()
            if row and row["lat"]:
                p["lat"], p["lon"] = row["lat"], row["lon"]
                p["deed_liber"], p["deed_folio"] = row["deed_liber"], row["deed_folio"]
                p["occupancy_code"] = row["occupancy"]
                changed += 1
    if changed:
        tmp = LEADS_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(store, f, ensure_ascii=False, indent=1)
        os.replace(tmp, LEADS_PATH)
        log.info("backfilled coordinates on %d obituary-lead properties", changed)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--index", default=config.INDEX_PATH)
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--no-backfill", action="store_true", help="skip writing lat/lon into data/leads.json")
    ap.add_argument("--backfill-only", action="store_true", help="only update data/leads.json coordinates")
    a = ap.parse_args()
    if a.backfill_only:
        _db = sqlite3.connect(a.index)
        _db.row_factory = sqlite3.Row
        backfill_leads_coords(_db)
        _db.close()
    else:
        scan(a.index, a.limit, backfill=not a.no_backfill)
