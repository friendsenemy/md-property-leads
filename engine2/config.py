"""
All tunable numbers for engine 2 live here. Nothing else in engine2/ should
hard-code a threshold or weight.
"""

# ── SDAT source ─────────────────────────────────────────────────────────────
DATASET_ID = "9xq5-z8s2"                 # licensed, owner names present
SOCRATA_BASE = "https://opendata.maryland.gov/resource"
PAGE_SIZE = 50000                        # Socrata max for SODA 2.1
REQUEST_TIMEOUT = 300
MAX_RETRIES = 5

# ── Index location (never committed) ────────────────────────────────────────
CACHE_DIR = ".cache"
INDEX_PATH = f"{CACHE_DIR}/sdat.sqlite"

# ── Output ──────────────────────────────────────────────────────────────────
OUTPUT_DIR = "data/title"
PER_COUNTY_LIMIT = 400        # rows kept per county shard
SIGNAL_ONLY_PER_COUNTY = 1200 # extra rows per county that have only a distress signal (vacant notice / fire / code) and no title defect
STATEWIDE_TOP_LIMIT = 1000    # rows in top.json
MIN_PRIORITY_TO_KEEP = 35     # below this a row is not written anywhere

# ── Eligibility ─────────────────────────────────────────────────────────────
MIN_ASSESSED_VALUE = 40000    # skip slivers, sheds, $5k lots
CANDIDATE_MIN_YEARS_SINCE_TRANSFER = 12   # stale-ownership candidates (absent an estate marker)

# ── Owner-occupancy / homestead codes as SDAT stores them ───────────────────
# 'H' = owner-occupied principal residence in SDAT's OOI field. Everything else
# (blank, 'N', other) is treated as not owner-occupied. The scan writes value
# counts to summary.json so this can be recalibrated against real data.
OWNER_OCCUPIED_CODES = {"H"}

# ── Title-complexity points (capped at 100) ─────────────────────────────────
TITLE_POINTS = {
    "ESTATE_IN_NAME": 45,      # "ESTATE OF", "EST OF", "ESTATE" in owner
    "HEIRS_IN_NAME": 45,       # "HEIRS OF", "HEIRS"
    "DECEASED_IN_NAME": 45,    # "DECEASED", "DEC'D", "DECD"
    "PERSONAL_REP": 35,        # "PERS REP", "PERSONAL REP", "P/R", "PR OF"
    "LIFE_ESTATE": 10,         # estate-planning deed: passes automatically at death; low complexity
    "CARE_OF": 10,             # "C/O" — someone else handles the mail
    "ET_AL": 15,               # "ET AL" — more owners than the record names
    "SURVIVING": 20,           # "SURV", "SURVIVING"
    "CONSERVATOR": 25,         # conservator / guardian / POA on title — owner incapacitated
    "TRUSTEE": 8,              # trust-held; deceased-trustee check is a later phase
    "MULTIPLE_INDIVIDUALS": 6,
    # stale ownership: points per full year past the candidate threshold
    "STALE_PER_YEAR": 1.5,
    "STALE_CAP": 35,
    # decades-old (or unrecorded) deed AND a tax lien sold/struck: the person on
    # the deed has stopped paying — the best free proxy for "owner gone"
    "STALE_AND_DELINQUENT": 20,
    # Death-index matches (MSA SE-151, 1973-2014). Points by identity confidence.
    "DECEASED_SOLE_OWNER_HIGH": 55,
    "DECEASED_SOLE_OWNER_MEDIUM": 35,
    "DECEASED_SOLE_OWNER_LOW": 12,
    "DECEASED_SOLE_OWNER_UNVERIFIED": 10,  # bare MEDIUM name match, nothing corroborates it: visible, not a dead-owner lead until verified
    "ALL_OWNERS_DECEASED": 60,       # every titled individual matched (any confidence ≥ MEDIUM)
    "CO_OWNER_DECEASED": 15,         # one of several owners; survivor may hold by entireties
    "DECADES_SINCE_DEATH_PER_YEAR": 1.0,  # extra per year since the (high/medium) death, capped below
    "DECADES_SINCE_DEATH_CAP": 20,
    # Probate records imported by hand (data/probate/<acct>.json)
    "PROBATE_CLOSED_STILL_TITLED": 45,   # D3: estate closed, decedent still on deed
    "PROBATE_OPEN_STALE": 35,            # D2-S
    "PROBATE_OPEN": 15,                  # D2: active administration — usually resolves itself
    "PROBATE_NONE_FOUND": 30,            # D1 confirmed: someone searched and found no estate
    "MULTI_GENERATION_ESTATES": 40,      # D6: owner died, then an heir died, title never moved
    "FOREIGN_PROBATE": 10,               # will/heirs are in another state's court file
}

# ── Distress: HARD evidence (official records) vs SOFT indicators ───────────
# distress = min(100, hard) + min(SOFT_CAP, soft). Soft alone can never make a
# row look distressed; it only nudges rows that already have a title signal.
DISTRESS_HARD_POINTS = {
    "TAX_SALE_SOLD": 50,          # lien sold to an investor at the county tax sale
    "TAX_SALE_STRUCK": 40,        # no bidder — county holds the lien, still delinquent
    "TAX_SALE_LISTED": 25,        # advertised for sale; outcome not published yet
    "TAX_SALE_REPEAT": 35,        # on the list in more than one year
    "TAX_SALE_HISTORY": 8,        # sold at tax sale in a past year, no current listing (likely redeemed/void)
    # Distress signals from engine2/distress_watch.py (data/distress/signals.json)
    "FIRE": 45,                   # MD State Fire Marshal residential fire release, matched to the parcel
    "FIRE_BLOCK": 20,             # fire release gave only "the 7400 block of" — several parcels possible
    "VACANT_NOTICE": 40,          # Baltimore City open Vacant Building Notice
    "RECEIVERSHIP": 40,           # Baltimore City receivership petition filed (city forcing a sale)
    "CONDEMNED": 45,              # unsafe / condemned (reserved)
    "CODE_VIOLATIONS": 25,        # open housing-code case (Montgomery)
    "CITY_WORK_ORDER": 30,        # Baltimore City open work order (board-up / clean / stabilize)
    "DEMO_PERMIT": 25,            # demolition / raze permit issued
    "FIRE_REPAIR_PERMIT": 15,     # permit whose case name says fire repair
    "FORECLOSURE_REGISTRY": 35,   # Prince George's Foreclosed Property Registry (lender took it back)
    "STALE_TAX_CERT": 30,         # sold at tax sale 2+ yrs ago, still delinquent, no redemption suit: void certificate, creditor asleep (engine2.creditor_watch)
    "ZOMBIE_DOT": 25,             # open deed of trust + taxes delinquent + no substitute trustee / foreclosure: the lender is not protecting its lien (engine2.creditor_watch)
    "ZERO_WATER_USAGE": 35,       # utility export: no water used for 3+ billing months on an improved parcel
    "WATER_SHUTOFF": 30,          # county utility shut off water service (PIA list); a one-off may still be off = possible vacancy
    "WATER_SHUTOFF_CHRONIC": 10,  # shut off 3+ quarterly cycles: reconnected each time, so occupied but chronically behind
    "NUISANCE_CASE": 20,          # open nuisance case (Charles: trash, overgrowth, junk vehicles, unsafe conditions)
    "ZONING_CASE": 10,            # open zoning case (Charles)
    "REPEAT_CODE_CASES": 20,      # three or more code cases at one parcel since 2020
    "STACKED_SIGNALS": 10,        # two or more different signal kinds on the same parcel
    "RETURNED_MAIL": 20,          # your own mail came back — set via lead status
    "OUT_OF_STATE": 20,           # tax bill mailed outside Maryland: decision-maker lives far away
}
DISTRESS_SOFT_POINTS = {
    "ABSENTEE": 10,
    "NO_HOMESTEAD": 5,
    "VACANT_LAND": 10,
    "OLD_STRUCTURE": 5,
    "POOR_CONDITION": 15,
    "BELOW_AVG_CONDITION": 8,
    "MAIL_MISMATCH": 8,
    "NEGLECT_PROFILE": 15,        # SDAT says poor / below-average condition AND the owner lives elsewhere
    "ZERO_WATER_HOMESTEAD": 5,    # zero water but the owner claims it as home: usually a private well (sewer-only account), not a vacancy
}
DISTRESS_SOFT_CAP = 30
DISTRESS_POINTS = {**DISTRESS_HARD_POINTS, **DISTRESS_SOFT_POINTS}   # kept for anything that iterates all flags

# Tax-sale records live in data/distress/taxsale-<year>.json (see docs). Newest
# year wins; TAX_SALE_LISTED_NOT_SOLD (redeemed before sale) is recorded but
# scores nothing.
TAXSALE_DIR = "data/distress"
PROBATE_DIR = "data/probate"
# Register of Wills Estate Search: automated lookups are allowed ONLY under the
# written permission dated 2026-10-15 (docs/register-of-wills-permission-2026-10-15.md).
# These limits are the ones promised in the request. Do not raise them without
# new written permission.
ROW_PERMISSION_DATE = "2026-10-15"
ROW_MAX_PEOPLE_PER_RUN = 30        # "a few dozen queries per day"
ROW_MAX_REQUESTS_PER_RUN = 90      # hard stop on all HTTP requests (search + detail pages)
ROW_DELAY_SECONDS = 6.0            # pause between requests
ROW_RECHECK_OPEN_DAYS = 30         # open estates re-checked at most every 30 days; one search per person otherwise
ROW_USER_AGENT = ("PagesOfPurpose-EstateLookup/1.0 (+mrdustinray@gmail.com; "
                  "authorized by MD Register of Wills 2026-10-15)")
ROW_PRIORITY_COUNTIES = ["charles", "calvert", "st-mary-s", "prince-george-s", "anne-arundel"]
# Owners we confirmed alive by hand (signed a recorded document after the death-index date).
# {account: {"names": ["FIRST M LAST", ...] or ["*"], "evidence": "..."}}
ALIVE_OVERRIDES_PATH = "data/overrides/alive.json"
OLD_STRUCTURE_YEAR = 1950
# CAMA dwelling grade/condition labels as SDAT stores them, e.g. "Low (1)",
# "Economy (2)", "Below Average (3)", "Average (4)". summary.json carries the
# live distribution; adjust here if a county uses different labels.
POOR_CONDITION_CODES = {"Low (1)", "Economy (2)", "Poor", "Very Poor", "Unsound"}
BELOW_AVERAGE_CONDITION_CODES = {"Below Average (3)"}

# ── Financial points (capped at 100) ────────────────────────────────────────
FINANCIAL = {
    "EQUITY_FULL_AT": 300000,   # equity >= this → 60 pts
    "EQUITY_FLOOR": 25000,      # equity below this → 0 pts
    "EQUITY_POINTS": 60,
    "VALUE_FULL_AT": 400000,    # assessed >= this → 25 pts
    "VALUE_POINTS": 25,
    "CONFIDENCE_POINTS": {"high": 15, "medium": 10, "low": 5, "unknown": 0},
}

# ── Research priority = weighted blend of the three ─────────────────────────
PRIORITY_WEIGHTS = {
    "title": 0.50,
    "financial": 0.25,
    "distress": 0.25,
}

# ── Owner classification vocab ──────────────────────────────────────────────
BUSINESS_MARKERS = (
    " LLC", " L L C", " INC", " CORP", " CO ", " COMPANY", " LP", " LLP", " LTD",
    " PARTNERS", " PARTNERSHIP", " HOLDINGS", " PROPERTIES", " INVESTMENTS",
    " ENTERPRISES", " GROUP", " DEVELOPMENT", " REALTY", " VENTURES", " CAPITAL",
    " HOMES", " BUILDERS", " ASSOCIATES", " BANK", " MORTGAGE", " FUND",
    " REAL ESTATE", " REAL EST ", " REALTY", " PTNSHP", " PTNRS", " PTRS", " LIMITED", " CORPORATION",
    " INDUSTRIES", " SERVICES", " STORES", " MARKET", " RESTAURANT", " MOTEL", " HOTEL", " APARTMENTS",
)
GOVERNMENT_MARKERS = (
    "STATE OF MARYLAND", "COUNTY COMMISSIONERS", "BOARD OF EDUCATION", "MAYOR AND CITY",
    "MAYOR & CITY", "CITY OF ", "COUNTY OF ", "TOWN OF ", "UNITED STATES", "HOUSING AUTHORITY",
    "DEPARTMENT OF", "DEPT OF", "COMMISSION", " AUTHORITY", "BOARD OF ", "MARYLAND NATIONAL",
    "PARK AND PLANNING", "SCHOOL", "PUBLIC WORKS",
)
NONPROFIT_MARKERS = (
    " CHURCH", " CONGREGATION", " MINISTRIES", " TEMPLE", " SYNAGOGUE", " MOSQUE", " PARISH",
    " DIOCESE", " ASSOCIATION", " ASSN", " FOUNDATION", " SOCIETY", " LODGE", " CEMETERY",
    " CLUB", " FIRE DEPT", " FIRE DEPARTMENT", " VOLUNTEER", " LEAGUE", " COUNCIL", " UNION",
    " HOA", " CONDOMINIUM", " CONDO", " COOPERATIVE", " HOMEOWNERS",
)
TRUST_MARKERS = (" TRUST", " TRUSTEE", " TRUSTEES", " TR ", " TRS ", " REV TR", " LIV TR", " FAMILY TR")
ESTATE_MARKERS = (" ESTATE", " EST OF", " EST ", " ESTATE OF", "ESTATE OF ", " HEIRS", " PERS REP",
                  " PERSONAL REP", " P/R", " PR OF", " DECEASED", " DEC'D", " DECD", " EXECUTOR",
                  " EXECUTRIX", " ADMINISTRATOR", " ADMINISTRATRIX")

# ── Problem stack: distinct KINDS of trouble on one parcel ──────────────────
# Each group counts once no matter how many of its flags fire, so a lead with a
# dead owner + tax sale + code case + poor condition = 4 problems. Out-of-state
# owner is the multiplier, not a problem itself.
PROBLEM_GROUPS = {
    "Owner deceased":        ["DECEASED_SOLE_OWNER_HIGH", "DECEASED_SOLE_OWNER_MEDIUM", "ALL_OWNERS_DECEASED", "CO_OWNER_DECEASED", "DECEASED_IN_NAME"],
    "Estate / heirs":        ["ESTATE_IN_NAME", "HEIRS_IN_NAME", "PERSONAL_REP", "LIFE_ESTATE", "PROBATE_CLOSED_STILL_TITLED", "PROBATE_OPEN_STALE", "PROBATE_OPEN", "PROBATE_NONE_FOUND", "MULTI_GENERATION_ESTATES", "FOREIGN_PROBATE"],
    "Tax sale":              ["TAX_SALE_SOLD", "TAX_SALE_STRUCK", "TAX_SALE_LISTED", "TAX_SALE_REPEAT", "STALE_TAX_CERT"],
    "Sleeping lender":       ["ZOMBIE_DOT"],
    "Code / nuisance":       ["CODE_VIOLATIONS", "NUISANCE_CASE", "ZONING_CASE", "REPEAT_CODE_CASES", "CITY_WORK_ORDER"],
    "Vacant":                ["VACANT_NOTICE", "ZERO_WATER_USAGE", "WATER_SHUTOFF", "RETURNED_MAIL", "VACANT_LAND"],
    "Fire / damage":         ["FIRE", "FIRE_BLOCK", "FIRE_REPAIR_PERMIT", "DEMO_PERMIT", "CONDEMNED"],
    "Poor condition":        ["POOR_CONDITION", "BELOW_AVG_CONDITION", "NEGLECT_PROFILE"],
    "Foreclosure / receivership": ["FORECLOSURE_REGISTRY", "RECEIVERSHIP"],
    "Messy title":           ["ET_AL", "MULTIPLE_INDIVIDUALS", "CONSERVATOR", "NO_RECORDED_TRANSFER", "SURVIVING"],
}


def problem_stack(flags):
    return [g for g, fs in PROBLEM_GROUPS.items() if any(f in flags for f in fs)]


# ── Presets shown in the dashboard (name → filter spec) ─────────────────────
PRESETS = [
    {"id": "out_of_state",   "label": "🌎 Out of State Owner", "any_flags": ["OUT_OF_STATE"], "sort": "problems"},
    {"id": "out_of_state_1", "label": "🌎 Out of State + Any Problem", "any_flags": ["OUT_OF_STATE"], "min_problems": 1, "sort": "problems"},
    {"id": "out_of_state_2", "label": "🌎 Out of State + 2 or More Problems", "any_flags": ["OUT_OF_STATE"], "min_problems": 2, "sort": "problems"},
    {"id": "out_of_state_3", "label": "🌎 Out of State + 3 or More Problems", "any_flags": ["OUT_OF_STATE"], "min_problems": 3, "sort": "problems"},
    {"id": "stack_3",        "label": "Problem Stack: 3+ problem types (any owner)", "min_problems": 3, "sort": "problems"},
    # Lien-buy play (Logan/Ellis): old liens on non-homestead, absentee parcels with real equity are
    # worth buying from the holder; check each one's owners on Case Search (judgments) and Land Records.
    {"id": "lien_buy",       "label": "💰 Lien-Buy Candidates (no homestead, absentee, $100K+ equity, dead owner / tax sale / out of state)", "flags": ["NO_HOMESTEAD", "ABSENTEE"], "min_equity": 100000, "any_flags": ["DECEASED_SOLE_OWNER_HIGH", "DECEASED_SOLE_OWNER_MEDIUM", "ALL_OWNERS_DECEASED", "CO_OWNER_DECEASED", "ESTATE_IN_NAME", "HEIRS_IN_NAME", "OUT_OF_STATE", "TAX_SALE_SOLD", "TAX_SALE_STRUCK", "TAX_SALE_LISTED", "TAX_SALE_REPEAT"], "sort": "equity"},
    {"id": "estate_named",   "label": "Estate / Heirs in Owner Name", "any_flags": ["ESTATE_IN_NAME", "HEIRS_IN_NAME", "DECEASED_IN_NAME", "PERSONAL_REP"]},
    {"id": "life_estate",    "label": "Life Estate (heirs pre-named)", "any_flags": ["LIFE_ESTATE"]},
    {"id": "poor_condition", "label": "Poor / Below-Avg Condition",   "any_flags": ["POOR_CONDITION", "BELOW_AVG_CONDITION"]},
    {"id": "stale_absentee", "label": "Owned 25+ yrs, Absentee",      "min_years_since_transfer": 25, "flags": ["ABSENTEE"]},
    {"id": "stale_40",       "label": "Owned 40+ yrs",                "min_years_since_transfer": 40},
    {"id": "high_equity",    "label": "High Equity + Estate Signal",  "min_equity": 200000, "any_flags": ["ESTATE_IN_NAME", "HEIRS_IN_NAME", "DECEASED_IN_NAME", "PERSONAL_REP", "LIFE_ESTATE"]},
    {"id": "vacant_lot",     "label": "Vacant Lot + Estate Signal",   "flags": ["VACANT_LAND"], "any_flags": ["ESTATE_IN_NAME", "HEIRS_IN_NAME", "DECEASED_IN_NAME"]},
    {"id": "multi_gen",      "label": "Multi-Generation (owner + heir died)", "any_flags": ["MULTI_GENERATION_ESTATES"]},
    {"id": "probate_known",  "label": "Probate Record Attached",         "any_flags": ["PROBATE_CLOSED_STILL_TITLED", "PROBATE_OPEN_STALE", "PROBATE_OPEN", "PROBATE_NONE_FOUND"]},
    {"id": "deceased_owner", "label": "Deceased Owner (death index)", "any_flags": ["DECEASED_SOLE_OWNER_HIGH", "DECEASED_SOLE_OWNER_MEDIUM", "ALL_OWNERS_DECEASED"]},
    {"id": "deceased_unverified", "label": "⚠️ Unverified Death Match (name only — on the proof-of-life queue)", "any_flags": ["DECEASED_SOLE_OWNER_UNVERIFIED"]},
    {"id": "deceased_disproven",  "label": "✅ Owner Alive (death match disproven by the record)", "any_flags": ["DEATH_MATCH_DISPROVEN"]},
    {"id": "deceased_10y",   "label": "Owner Dead 10+ yrs, Still on Title", "any_flags": ["DECEASED_SOLE_OWNER_HIGH", "DECEASED_SOLE_OWNER_MEDIUM", "ALL_OWNERS_DECEASED"], "min_years_since_death": 10},
    {"id": "deceased_taxsale","label": "Deceased Owner + Tax Sale",   "any_flags": ["DECEASED_SOLE_OWNER_HIGH", "DECEASED_SOLE_OWNER_MEDIUM", "ALL_OWNERS_DECEASED", "CO_OWNER_DECEASED"], "any_flags2": ["TAX_SALE_SOLD", "TAX_SALE_STRUCK", "TAX_SALE_LISTED"]},
    {"id": "tax_sale",       "label": "Tax Sale + Title Signal",      "any_flags": ["TAX_SALE_SOLD", "TAX_SALE_STRUCK", "TAX_SALE_LISTED"]},
    {"id": "tax_sale_estate","label": "Tax Sale + Estate on Title",   "any_flags": ["TAX_SALE_SOLD", "TAX_SALE_STRUCK", "TAX_SALE_LISTED"], "any_flags2": ["ESTATE_IN_NAME", "HEIRS_IN_NAME", "DECEASED_IN_NAME", "PERSONAL_REP", "CONSERVATOR"]},
    {"id": "signals",        "label": "🔥 Distress Signal (fire / vacant / code)", "any_flags": ["FIRE", "FIRE_BLOCK", "VACANT_NOTICE", "RECEIVERSHIP", "CODE_VIOLATIONS", "NUISANCE_CASE", "ZONING_CASE", "REPEAT_CODE_CASES", "CITY_WORK_ORDER", "DEMO_PERMIT", "FIRE_REPAIR_PERMIT", "FORECLOSURE_REGISTRY", "ZERO_WATER_USAGE", "WATER_SHUTOFF"]},
    {"id": "fire",           "label": "🔥 Fire-Damaged (Fire Marshal release)", "any_flags": ["FIRE", "FIRE_BLOCK"]},
    {"id": "signal_estate",  "label": "Distress Signal + Estate / Deceased Owner", "any_flags": ["FIRE", "FIRE_BLOCK", "VACANT_NOTICE", "RECEIVERSHIP", "CODE_VIOLATIONS", "CITY_WORK_ORDER", "DEMO_PERMIT", "FORECLOSURE_REGISTRY"], "any_flags2": ["ESTATE_IN_NAME", "HEIRS_IN_NAME", "DECEASED_IN_NAME", "PERSONAL_REP", "LIFE_ESTATE", "DECEASED_SOLE_OWNER_HIGH", "DECEASED_SOLE_OWNER_MEDIUM", "ALL_OWNERS_DECEASED", "CO_OWNER_DECEASED"]},
    {"id": "signal_taxsale", "label": "Distress Signal + Tax Sale",      "any_flags": ["FIRE", "FIRE_BLOCK", "VACANT_NOTICE", "RECEIVERSHIP", "CODE_VIOLATIONS", "CITY_WORK_ORDER", "DEMO_PERMIT", "FORECLOSURE_REGISTRY"], "any_flags2": ["TAX_SALE_SOLD", "TAX_SALE_STRUCK", "TAX_SALE_LISTED"]},
    {"id": "stacked",        "label": "Stacked: 2+ Signal Kinds",       "any_flags": ["STACKED_SIGNALS"]},
    {"id": "charles_code",   "label": "Charles Co. Code / Nuisance Case", "any_flags": ["CODE_VIOLATIONS", "NUISANCE_CASE", "ZONING_CASE", "REPEAT_CODE_CASES"]},
    {"id": "neglect",        "label": "Neglect Profile (poor condition + absentee)", "any_flags": ["NEGLECT_PROFILE"]},
    {"id": "zero_water",     "label": "💧 Zero Water / Water Shut Off (utility records)", "any_flags": ["ZERO_WATER_USAGE", "ZERO_WATER_HOMESTEAD", "WATER_SHUTOFF"]},
    {"id": "creditor_asleep", "label": "😴 Creditor Asleep (void tax cert / sleeping lender)", "any_flags": ["STALE_TAX_CERT", "ZOMBIE_DOT"]},
    {"id": "zero_water_estate", "label": "Water Off + Estate / Deceased / Tax Sale", "any_flags": ["ZERO_WATER_USAGE", "ZERO_WATER_HOMESTEAD", "WATER_SHUTOFF"], "any_flags2": ["ESTATE_IN_NAME", "HEIRS_IN_NAME", "DECEASED_IN_NAME", "PERSONAL_REP", "LIFE_ESTATE", "DECEASED_SOLE_OWNER_HIGH", "DECEASED_SOLE_OWNER_MEDIUM", "ALL_OWNERS_DECEASED", "CO_OWNER_DECEASED", "TAX_SALE_SOLD", "TAX_SALE_STRUCK", "TAX_SALE_LISTED"]},
    {"id": "top",            "label": "Highest Research Priority",    "sort": "priority"},
]


# ── Dirt Deals (engine2/land_watch.py) — raw land with development potential ─
# Cody Bjugan's LDP play: off-market acreage a homebuilder would want once it is
# approved for houses. Points are additive and capped at 100.
_LAND_BUILDERS = [
    "NVR INC", "RYAN HOMES", "NV HOMES", "LENNAR", "D R HORTON", "DR HORTON", "TOLL BROTHERS", "TOLL MD",
    "TOLL LAND", "PULTE", "RICHMOND AMERICAN", "STANLEY MARTIN", "DAN RYAN", "KB HOME", "VAN METRE",
    "WINCHESTER HOMES", "BEAZER", "DRB GROUP", "CARUSO HOMES", "CRAFTMARK", "LGI HOMES", "SCHELL BROTHERS",
    "MARRICK", "WILLIAMSBURG HOMES", "BALLENGER", "BRIGHTVIEW", "CHRISTOPHER COMPANIES", "MI HOMES",
    "M I HOMES", "MERITAGE", "HOVNANIAN", "CENTEX", "MARONDA", "STANLEY PARTNERS", "ELM STREET DEVELOPMENT",
]
LAND = {
    "MIN_ACRES": 5,                 # smallest parcel worth a builder's time
    "PER_COUNTY_LIMIT": 250,        # rows kept per county
    "MIN_SCORE": 45,                # below this a parcel is not written
    "RADIUS_MILES": 1.5,            # "new homes nearby" radius
    "NEW_HOME_YEARS": 4,            # homes built in the last N years count as builder activity
    "BUILDER_RADIUS_MILES": 3.0,
    "BUILDER_YEARS": 3,
    "BUILDER_POINTS": 10,
    "LONG_HELD_YEARS": 25,
    "REZONED_YEARS": 6,
    "RECENT_SALE_YEARS": 3,         # sold this recently = a developer may already have it
    # legal descriptions that mean "not a buildable parcel"
    "SKIP_LEGAL": ("OPEN SPACE", "OPEN SP", "OUTLOT", "OUT LOT", "STORMWATER", "STORM WATER", " SWM", "FOREST CONSERVATION",
                   "FOREST RETENTION", "COMMON AREA", "COMMON ELEMENT", "RECREATION AREA", "BUFFER", "CEMETERY", "RIGHT OF WAY"),
    # Septic Growth Tier group -> points. Tier II (sewer planned) beats Tier I:
    # growth is coming and today's price is still a septic price.
    "TIER_POINTS": {"1": 30, "2": 35, "3": 5, "sewer_no_tier": 25, "none": 5},
    "TIER_RURAL_ZONED_POINTS": 12,  # Tier I/II on the map but zoned rural / very-low density
    # MDP generalized zoning (substring match, first hit wins — order matters)
    "ZONE_POINTS": [("RURAL LOW", 0), ("RURAL MEDIUM", 4), ("RURAL HIGH", 8), ("VERY LOW", 5),
                    ("LOW DENSITY", 15), ("MEDIUM DENSITY", 25), ("HIGH DENSITY", 25), ("MIXED USE", 22),
                    ("COMMERCIAL", 5), ("INDUSTRIAL", 0)],
    # rough gross homes per acre by generalized zone, for the "rough yield" column
    "DENSITY": [("RURAL LOW", 0.05), ("RURAL MEDIUM", 0.2), ("RURAL HIGH", 0.5), ("VERY LOW", 0.5),
                ("LOW DENSITY", 1.5), ("MEDIUM DENSITY", 4), ("HIGH DENSITY", 6), ("MIXED USE", 5),
                ("COMMERCIAL", 0), ("INDUSTRIAL", 0)],
    # SDAT county zoning codes that usually mean rural / agricultural / conservation
    "RURAL_ZONE_CODES": __import__("re").compile(r"^(A|AG|AC|AR|AP|ARR|RC|RR|RCD|WCD|RCA|RA|RPD|R-?A|OS|FC|RCO|AGR|RUR|RURAL|CON)\b"),
    "SEPTIC_MAX_DENSITY": 0.5,      # Tier III: about one septic lot per 2 acres at best
    "NET_DEVELOPABLE": 0.7,         # roads, stormwater, setbacks
    "SIZE_POINTS": [(100, 12), (25, 15), (10, 10), (5, 5)],
    "NEW_HOME_POINTS": [(50, 15), (15, 10), (5, 5)],
    "BUILDERS": _LAND_BUILDERS,
    "BUILDER_LABELS": {"NVR INC": "NVR (Ryan Homes)", "NV HOMES": "NVR (NVHomes)", "D R HORTON": "D.R. Horton",
                       "DR HORTON": "D.R. Horton", "TOLL MD": "Toll Brothers", "TOLL LAND": "Toll Brothers",
                       "M I HOMES": "M/I Homes", "MI HOMES": "M/I Homes"},
    # owners whose land is not for sale to us: builders/developers already on it, government, churches etc.
    "SKIP_OWNERS": tuple(" " + b for b in _LAND_BUILDERS) + GOVERNMENT_MARKERS + NONPROFIT_MARKERS
                   + (" DEVELOPMENT", " BUILDERS", " HOMES INC", " HOMES LLC", " COMMUNITIES", " LAND CONSERVANCY",
                      " CONSERVATION", "NATURE CONSERVANCY"),
}
