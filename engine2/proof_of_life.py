"""
Proof of life from Maryland Land Records.

Input : data/verify/landrec_results.json — what tools/landrec_verify.js produced in Ray's logged-in browser
        ({"<acct>|<owner>": {acct, cc, name, death, after_death:[index rows], ...}, ...}).
Output: data/overrides/alive_auto.json — parcels whose "dead" owner signed something after the index death date.
        title_scan.load_alive() merges it with the hand-kept alive.json, so the next scan drops those death matches
        (the lead stays in the tool as an ordinary stale/absentee candidate, just not a dead-owner lead).

Rules (conservative — the goal is to stop lying about living owners, not to invent new dead ones):
  ALIVE   if, after the death date, the owner is GRANTOR on a DEED, DEED OF TRUST, MORTGAGE, REFINANCE, HELOC/LINE OF CREDIT,
          POWER OF ATTORNEY or ASSIGNMENT OF RENTS row that does NOT mention an estate / personal representative /
          executor / trustee-in-foreclosure / tax sale. Those are things only a living signer does.
  DEAD    (not written here, just reported) if any later row says ESTATE / PERS REP / PR DEED / EXECUTOR — that is
          the estate conveying, which confirms the death.
  UNKNOWN if the only later rows are releases, liens, notices, lis pendens, substitute-trustee appointments,
          tax-sale certificates or judgments — paper that happens TO an owner, alive or dead.

Run:  python -m engine2.proof_of_life            (reads/writes the paths above)
"""
import json, os, re, sys
from datetime import date

IN_PATH = "data/verify/landrec_results.json"
OUT_PATH = "data/overrides/alive_auto.json"

ALIVE_TYPES = re.compile(r"\b(DEED OF TRUST|DEED|MORTGAGE|REFI|LINE OF CREDIT|HELOC|POWER OF ATTORNEY|POA|ASSIGNMENT OF RENTS|LEASE)\b", re.I)
DEATH_WORDS = re.compile(r"\b(ESTATE|PERS(ONAL)? REP|P\.?R\.?\b|EXECUT|EXECUTRIX|ADMINISTRAT|DECEASED|DEC'D|HEIRS?)\b", re.I)
PASSIVE_WORDS = re.compile(r"\b(RELEASE|SATISFACTION|CERTIFICATE OF SATISFACTION|LIEN|JUDGMENT|NOTICE|LIS PENDENS|SUBSTITUT|APPOINT|APPT|"
                           r"TAX SALE|TAX CERT|FORECLOS|TRUSTEE'?S? DEED|SHERIFF|WETLND|MAP|PLAT|ASSIGNMENT OF (DEED|MORTGAGE)|ASGN|"
                           r"MODIFICATION|AFFIDAVIT|CONDO|DECLARATION)\b", re.I)


def classify(rows):
    alive_rows, death_rows = [], []
    for r in rows or []:
        if DEATH_WORDS.search(r):
            death_rows.append(r)
            continue
        if re.search(r"\bASSIGN|\bASGN", r, re.I):
            continue   # an assignment of the loan is the lender's paper, even though the index lists the borrower as grantor
        if PASSIVE_WORDS.search(r) and not re.search(r"\bDEED OF TRUST\b", r, re.I):
            continue
        # only a row where the owner is the GRANTOR counts: they signed it. A grantee row after death can be a
        # release to a dead borrower's name or a same-named heir taking title.
        if ALIVE_TYPES.search(r) and re.search(r"\bGrantor:", r):
            alive_rows.append(r)
    if death_rows:
        return "DEAD", death_rows
    if alive_rows:
        return "ALIVE", alive_rows
    return "UNKNOWN", []


def main():
    try:
        results = json.load(open(IN_PATH, encoding="utf-8"))
    except (OSError, ValueError) as e:
        print(f"no results to ingest at {IN_PATH}: {e}")
        return 1
    try:
        out = json.load(open(OUT_PATH, encoding="utf-8"))
    except (OSError, ValueError):
        out = {}
    out["_note"] = ("Built by engine2.proof_of_life from the Land Records pass (tools/landrec_verify.js). "
                    "alive=true parcels lose their death match in the next title scan. Do not hand-edit; add hand findings to alive.json.")
    n_alive = n_dead = n_unk = 0
    for key, r in results.items():
        if key.startswith("_") or not isinstance(r, dict) or r.get("skipped"):
            continue
        verdict, ev = classify(r.get("after_death"))
        acct = r["acct"]
        entry = out.get(acct) or {"names": [], "evidence": [], "alive": False}
        if verdict == "ALIVE":
            n_alive += 1
            entry["alive"] = True
            if r["name"] not in entry["names"]:
                entry["names"].append(r["name"])
            entry["evidence"] = sorted(set(entry["evidence"] + [f"{r['name']} (index death {r['death']}): {x}" for x in ev[:4]]))
            entry["checked"] = r.get("checked") or date.today().isoformat()
            out[acct] = entry
        elif verdict == "DEAD":
            n_dead += 1
            entry.setdefault("death_confirmed", []).append({"name": r["name"], "rows": ev[:3]})
            out[acct] = entry
        else:
            n_unk += 1
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    json.dump(out, open(OUT_PATH, "w", encoding="utf-8"), indent=1)
    print(f"alive {n_alive} · death confirmed {n_dead} · no later signing {n_unk} → {OUT_PATH}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
