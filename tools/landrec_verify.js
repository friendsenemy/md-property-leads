/*
 * Land Records proof-of-life pass.
 *
 * Paste into the console of a LOGGED-IN tab on https://landrec.msa.maryland.gov (any page).
 * It reads data/verify/queue.json from the dashboard, runs one grantor/grantee name search per
 * death-matched owner in that property's county, and records every instrument dated AFTER the
 * index death date. A deed, deed of trust, refinance or release signed by the "decedent" after
 * the death date means the death match is wrong — the owner is alive (or it is a same-name person).
 *
 * Output: window.__POL_RESULTS (also printed as JSON at the end). Save it as
 * data/verify/landrec_results.json and run  python -m engine2.proof_of_life  to produce
 * data/overrides/alive_auto.json, which the next title scan applies.
 *
 * Pace: one search every ~2.5 s. Stops cleanly if the site throttles (no retries, no tricks).
 *
 * Usage:   __POL.run({county: "BC", limit: 150})          // one county (site code), first 150 queue rows
 *          __POL.run({limit: 400})                        // all counties, queue order (priority desc)
 *          __POL.stop()                                   // stop after the current search
 *          copy(JSON.stringify(window.__POL_RESULTS))     // copy results
 */
(function () {
  const SITE = {  // SDAT county code -> Land Records site code
    "01": "AL", "02": "AA", "03": "BC", "04": "BA", "05": "CV", "06": "CA", "07": "CR", "08": "CE", "09": "CH",
    "10": "DO", "11": "FR", "12": "GA", "13": "HA", "14": "HO", "15": "KE", "16": "MO", "17": "PG", "18": "QA",
    "19": "SM", "20": "SO", "21": "TA", "22": "WA", "23": "WI", "24": "WO",
  };
  const QUEUE_URL = "https://pagesofpurposellc.com/md-property-leads/data/verify/queue.json";
  const PACE_MS = 2500;
  let stopFlag = false;

  function splitAddress(addr) {
    // "1601 BEASON ST" -> {no:"1601", street:"BEASON"} (street name without the suffix; the site matches on it)
    const m = (addr || "").trim().match(/^(\d+[A-Z]?)\s+(?:[NSEW]\s+)?([A-Z' ]+?)(?:\s+(ST|AVE|RD|DR|LN|CT|TER|PL|WAY|BLVD|PKWY|HWY|CIR|SQ|ALY|PIKE|RUN|HTS))?$/i);
    return m ? { no: m[1], street: m[2].trim() } : null;
  }

  // Baltimore City indexes by address, which ties every instrument to THIS parcel (no same-name risk).
  async function searchAddress(cid, addr) {
    const a = splitAddress(addr);
    if (!a) return { error: "unparseable address" };
    const f = document.createElement("iframe");
    f.style.display = "none";
    document.body.appendChild(f);
    await new Promise((r) => { f.onload = r; f.src = "/Pages/Search.aspx?cid=" + cid; });
    const g = (k) => f.contentDocument.getElementById("body_" + k);
    if (!g("btnSubmit")) { f.remove(); return { error: "no search form (logged out or throttled)" }; }
    const base = { tbRefBook: "", tbRefPage: "", tbjtnvBook: "", tbjtnvPage: "", tbLastName: "", tbFirstName: "",
                   tbMiddleName: "", tbHouseNo: a.no, tbAddressSearchStreet: a.street };
    for (const [k, v] of Object.entries(base)) if (g(k)) g(k).value = v;
    if (g("ddlSortByID")) g("ddlSortByID").value = "2";
    await new Promise((r) => { f.onload = r; g("btnSubmit").click(); });
    const body = f.contentDocument.body.innerText;
    const rows = [...f.contentDocument.querySelectorAll("tr")]
      .map((t) => t.innerText.replace(/\s+/g, " ").trim())
      .filter((x) => /^\d{4}-\d{2}-\d{2}/.test(x));
    const tot = (body.match(/Displaying \d+ records of \d+|No matches/) || [""])[0];
    f.remove();
    return { tot, rows, by: "address" };
  }

  async function search(cid, last, first, mi) {
    const f = document.createElement("iframe");
    f.style.display = "none";
    document.body.appendChild(f);
    await new Promise((r) => { f.onload = r; f.src = "/Pages/Search.aspx?cid=" + cid; });
    const g = (k) => f.contentDocument.getElementById("body_" + k);
    if (!g("btnSubmit")) { f.remove(); return { error: "no search form (logged out or throttled)" }; }
    const base = { tbRefBook: "", tbRefPage: "", tbjtnvBook: "", tbjtnvPage: "", tbLastName: last, tbFirstName: first,
                   tbMiddleName: mi || "", tbHouseNo: "", tbAddressSearchStreet: "" };
    for (const [k, v] of Object.entries(base)) if (g(k)) g(k).value = v;
    if (g("ddlFirstName")) g("ddlFirstName").value = "Begins";
    if (g("ddlLastName")) g("ddlLastName").value = "Is";
    if (g("ddlSortByID")) g("ddlSortByID").value = "2";   // newest first — the proof-of-life rows come first
    await new Promise((r) => { f.onload = r; g("btnSubmit").click(); });
    const body = f.contentDocument.body.innerText;
    const rows = [...f.contentDocument.querySelectorAll("tr")]
      .map((t) => t.innerText.replace(/\s+/g, " ").trim())
      .filter((x) => /^\d{4}-\d{2}-\d{2}/.test(x));
    const tot = (body.match(/Displaying \d+ records of \d+|No matches/) || [""])[0];
    f.remove();
    if (/Please Select a County|Session|timed out|Log ?in/i.test(body) && !rows.length && !tot) return { error: "logged out?" };
    return { tot, rows };
  }

  function instrumentsAfter(rows, deathDate) {
    // row: "YYYY-MM-DD  TYPE  BOOK/PAGE  GRANTOR ... GRANTEE ..."  — keep rows dated after the death
    return rows.filter((r) => r.slice(0, 10) > deathDate);
  }

  async function run(opts) {
    opts = opts || {};
    stopFlag = false;
    const res = await fetch(QUEUE_URL + "?t=" + Date.now());
    const queue = (await res.json()).rows || [];
    let rows = queue;
    if (opts.county) rows = rows.filter((r) => SITE[r.cc] === opts.county);
    if (opts.tier) rows = rows.filter((r) => r.tier === opts.tier);
    if (opts.limit) rows = rows.slice(0, opts.limit);
    const out = (window.__POL_RESULTS = window.__POL_RESULTS || {});
    let n = 0;
    for (const r of rows) {
      if (stopFlag) break;
      const key = r.acct + "|" + r.name;
      if (out[key]) continue;
      const cid = SITE[r.cc];
      if (!cid || !r.last) { out[key] = { acct: r.acct, name: r.name, skipped: "no county/last name" }; continue; }
      let s = cid === "BC" && r.address ? await searchAddress(cid, r.address) : { error: "n/a" };
      if (s.error || /No matches/.test(s.tot || "")) s = await search(cid, r.last, r.first, "");   // address not indexed → name search
      if (s.error) { console.warn("STOP:", s.error); out["_error"] = s.error; break; }
      // name search: keep only rows naming this owner (last + first); address search already ties rows to the parcel
      // keep only rows naming THIS owner ("LAST, FIRST…"): a spouse's refinance is not this owner's proof of life
      const nm = (r.last + ", " + (r.first || "").split(" ")[0]).toUpperCase();
      const mine = s.rows.filter((x) => x.toUpperCase().includes(nm));
      const after = instrumentsAfter(mine, r.death);
      out[key] = { acct: r.acct, cc: r.cc, name: r.name, death: r.death, tier: r.tier, address: r.address,
                   searched: s.tot, by: s.by || "name", after_death: after.slice(0, 12), alive: after.length > 0,
                   checked: new Date().toISOString().slice(0, 10) };
      n++;
      console.log(`${n}/${rows.length} ${r.name} (${r.death}) → ${after.length ? "ALIVE? " + after.length + " instruments after death" : "none after death"}  [${s.tot}]`);
      await new Promise((rr) => setTimeout(rr, PACE_MS));
    }
    console.log("done", n, "searched. copy(JSON.stringify(window.__POL_RESULTS))");
    return out;
  }

  window.__POL = { run, stop: () => { stopFlag = true; }, search, SITE };
  console.log("Land Records proof-of-life helper loaded. __POL.run({county:'BC', limit:150})");
})();
