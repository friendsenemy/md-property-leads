/* Title Leads tab — Engine 2 (property-first, statewide).
   Reads data/title/summary.json, then one county shard or top.json at a time.
   Status + notes live in localStorage under their own key, same as engine 1. */
const TITLE_LS_KEY = "md_title_leads_local_v1";

const TitleApp = {
    summary: null,
    rows: [],
    local: {},
    usps: {},
    // Statewide search index (data/title/all/*.json): every kept candidate, sharded by zip prefix.
    // The county shards only hold the top-scoring rows, so a zip/owner search reads these instead.
    slim: { zips: null, shards: {}, loading: 0 },
    extraRows: [],          // slim rows matching the current search that are not in this.rows
    searchSeq: 0,
    state: { scope: "top", preset: "", search: "", minPriority: 0, status: "all", vacantOnly: false, sort: "priority", dir: -1, page: 1, perPage: 25 },

    async init() {
        await Findings.load();
        this.loadLocal();
        this.bindEvents();
        await this.loadSummary();
        await this.loadUsps();
        await this.loadScope();
    },

    async loadUsps() {
        try {
            const r = await fetch(`data/usps/vacancy.json?t=${Date.now()}`, { cache: "no-store" });
            if (r.ok) this.usps = (await r.json()).results || {};
        } catch { this.usps = {}; }
    },

    async loadSummary() {
        try {
            const r = await fetch(`data/title/summary.json?t=${Date.now()}`, { cache: "no-store" });
            if (!r.ok) throw new Error(r.status);
            this.summary = await r.json();
        } catch {
            this.summary = null;
            document.getElementById("titleEmptyTitle").textContent = "No title scan yet";
            document.getElementById("titleEmptyText").textContent =
                "Run the “Title Scan (Engine 2)” workflow on GitHub once. It pulls all Maryland parcels and takes about an hour the first time.";
            document.getElementById("titleEmpty").style.display = "block";
            return;
        }
        const sel = document.getElementById("titleScope");
        const counties = Object.entries(this.summary.counties || {}).sort((a, b) => a[1].county.localeCompare(b[1].county));
        sel.innerHTML = `<option value="top">All Maryland — top ${this.summary.config.per_county_limit ? "" : ""}priority</option>` +
            counties.map(([slug, c]) => `<option value="${slug}">${this.esc(c.county)} (${c.total_candidates.toLocaleString()})</option>`).join("");
        const presets = document.getElementById("titlePresets");
        presets.innerHTML = `<button class="filter-btn active" data-preset="">All</button>` +
            (this.summary.presets || []).map((p) => `<button class="filter-btn" data-preset="${p.id}">${this.esc(p.label)}</button>`).join("");
        presets.querySelectorAll(".filter-btn").forEach((b) => b.addEventListener("click", () => {
            presets.querySelectorAll(".filter-btn").forEach((x) => x.classList.remove("active"));
            b.classList.add("active"); this.state.preset = b.dataset.preset; this.state.page = 1;
            const spec = (this.summary.presets || []).find((p) => p.id === b.dataset.preset);
            if (spec && spec.sort) { this.state.sort = spec.sort; this.state.dir = -1; }
            this.render();
        }));
        const s = this.summary;
        document.getElementById("titleRunInfo").innerHTML =
            `Scan: ${this.fmtDT(s.generated_at)} · ${Number(s.index_rows || 0).toLocaleString()} parcels indexed · ${Number(s.candidates || 0).toLocaleString()} candidates`;
        document.getElementById("tstatCandidates").textContent = Number(s.candidates || 0).toLocaleString();
        this.loadZips();
        document.getElementById("tstatEstate").textContent = Number((s.classes || {}).E1 || 0 + 0).toLocaleString();
        const est = ["E1", "E2", "E3", "E4", "E5", "D1", "D4", "D5"].reduce((n, k) => n + ((s.classes || {})[k] || 0), 0);
        document.getElementById("tstatEstate").textContent = est.toLocaleString();
        document.getElementById("tstatCounties").textContent = Object.keys(s.counties || {}).length;
        const F = s.flags || {};
        const sig = ["FIRE", "FIRE_BLOCK", "VACANT_NOTICE", "RECEIVERSHIP", "CODE_VIOLATIONS", "NUISANCE_CASE", "ZONING_CASE", "REPEAT_CODE_CASES", "CITY_WORK_ORDER", "DEMO_PERMIT", "FIRE_REPAIR_PERMIT", "FORECLOSURE_REGISTRY", "ZERO_WATER_USAGE", "ZERO_WATER_HOMESTEAD", "WATER_SHUTOFF", "STALE_TAX_CERT", "ZOMBIE_DOT"].reduce((n, k) => n + (F[k] || 0), 0);
        const el = document.getElementById("tstatSignals");
        if (el) { el.textContent = sig.toLocaleString(); document.getElementById("tstatSignalsSub").textContent = `${(F.FIRE || 0) + (F.FIRE_BLOCK || 0)} fire · ${F.VACANT_NOTICE || 0} vacant · ${F.STACKED_SIGNALS || 0} stacked`; }
    },

    async loadScope() {
        if (!this.summary) return;
        const file = this.state.scope === "top" ? "top.json" : `${this.state.scope}.json`;
        try {
            const r = await fetch(`data/title/${file}?t=${Date.now()}`, { cache: "no-store" });
            const j = await r.json();
            if (this.state.scope === "top") await Zoning.loadUpside(); else await Zoning.loadCounty(this.state.scope);
            this.rows = (j.rows || []).map((x) => this.decorate(x));
        } catch { this.rows = []; }
        this.state.page = 1;
        this.render();
    },

    decorate(r) {
        const p = r.property || {};
        return Object.assign(r, {
            _priority: r.scores.priority,
            _vac: this.vacancy(r),
            _equity: p.estimated_equity != null ? parseFloat(p.estimated_equity) : null,
            _assessed: parseFloat(p.assessed_value) || 0,
            _years: p.years_since_transfer || 0,
            _search: `${(Zoning.get(p.account_number) || {}).zone || ""} ${(Zoning.get(p.account_number) || {}).upside ? "zoning-upside builder" : ""} ${(Zoning.getFuture(p.account_number) || {}).upside ? `future-${(Zoning.getFuture(p.account_number) || {}).upside.toLowerCase()} ${(Zoning.getFuture(p.account_number) || {}).plan || ""}` : ""} ${p.owner_name} ${p.owner_name_2} ${p.property_address} ${p.city} ${p.zip_code} ${p.county} ${r.title_class} ${(r.flags || []).join(" ")} ${(p.signals || []).map((x) => `${x.kind} ${x.source} ${x.detail || ""}`).join(" ")}`.toLowerCase(),
        });
    },

    // ─── Local status/notes ───
    loadLocal() { try { this.local = JSON.parse(localStorage.getItem(TITLE_LS_KEY) || "{}"); } catch { this.local = {}; } },
    saveLocal() { try { localStorage.setItem(TITLE_LS_KEY, JSON.stringify(this.local)); } catch {} },
    statusOf(r) { const s = SharedNotes.get(r.id); if (s) return s.status || "new"; return (this.local[r.id] && this.local[r.id].status) || "new"; },
    notesOf(r)  { const s = SharedNotes.get(r.id); if (s) return s.notes || "";   return (this.local[r.id] && this.local[r.id].notes) || ""; },
    _sharedHook: document.addEventListener("mdpl:notes-loaded", () => { try { if (TitleApp.rows.length) TitleApp.render(); } catch {} }),

    bindEvents() {
        document.getElementById("titleScope").addEventListener("change", (e) => { this.state.scope = e.target.value; this.loadScope().then(() => this.runSearch()); });
        let t;
        document.getElementById("titleSearch").addEventListener("input", (e) => {
            clearTimeout(t); t = setTimeout(() => { this.state.search = e.target.value.trim().toLowerCase(); this.state.page = 1; this.runSearch(); }, 250);
        });
        const slider = document.getElementById("titleMinPriority");
        slider.addEventListener("input", (e) => {
            this.state.minPriority = parseInt(e.target.value, 10) || 0;
            document.getElementById("titleMinPriorityVal").textContent = this.state.minPriority;
            this.state.page = 1; this.render();
        });
        document.querySelectorAll("#titleStatusFilters .filter-btn").forEach((b) => b.addEventListener("click", () => {
            document.querySelectorAll("#titleStatusFilters .filter-btn").forEach((x) => x.classList.remove("active"));
            b.classList.add("active"); this.state.status = b.dataset.status; this.state.page = 1; this.render();
        }));
        document.querySelectorAll("#titleTable th[data-sort]").forEach((th) => th.addEventListener("click", () => {
            const k = th.dataset.sort;
            if (this.state.sort === k) this.state.dir *= -1; else { this.state.sort = k; this.state.dir = -1; }
            this.render();
        }));
        document.getElementById("titlePrev").addEventListener("click", () => { if (this.state.page > 1) { this.state.page--; this.render(); } });
        document.getElementById("titleNext").addEventListener("click", () => { this.state.page++; this.render(); });
        document.getElementById("titleExport").addEventListener("click", () => this.exportCSV());
        const vo = document.getElementById("titleVacantOnly");
        if (vo) vo.addEventListener("change", (e) => { this.state.vacantOnly = e.target.checked; this.state.page = 1; this.render(); });
    },

    presetMatch(r, preset) {
        if (!preset) return true;
        const spec = (this.summary.presets || []).find((p) => p.id === preset);
        if (!spec) return true;
        const flags = new Set(r.flags || []);
        if (spec.flags && !spec.flags.every((f) => flags.has(f))) return false;
        if (spec.any_flags && !spec.any_flags.some((f) => flags.has(f))) return false;
        if (spec.any_flags2 && !spec.any_flags2.some((f) => flags.has(f))) return false;
        if (spec.min_years_since_transfer && r._years < spec.min_years_since_transfer) return false;
        if (spec.min_equity && !(r._equity >= spec.min_equity)) return false;
        if (spec.min_problems && !((r.property.problem_count || 0) >= spec.min_problems)) return false;
        if (spec.min_years_since_death &&!((r.property.death_matches || []).some((m) => m.years_since_death >= spec.min_years_since_death && m.identity_confidence !== "LOW"))) return false;
        return true;
    },

    filtered() {
        const s = this.state;
        const pool = s.search ? this.rows.concat(this.extraRows) : this.rows;
        return pool.filter((r) =>
            r._priority >= s.minPriority &&
            (!s.vacantOnly || r._vac.tier === "high") &&
            this.presetMatch(r, s.preset) &&
            (s.status === "all" || this.statusOf(r) === s.status) &&
            (!s.search || r._search.includes(s.search)));
    },

    sorted(rows) {
        const k = this.state.sort, d = this.state.dir;
        const val = (r) => ({
            priority: r._priority, vacancy: r._vac.score ?? -1, title: r.scores.title_complexity, equity: r._equity ?? -1, assessed: r._assessed,
            years: r._years, county: r.property.county || "", owner: r.property.owner_name || "", cls: r.title_class,
            problems: (r.property.problem_count || 0) * 1000 + r._priority,
        })[k];
        return rows.slice().sort((a, b) => { const x = val(a), y = val(b); return (x > y ? 1 : x < y ? -1 : 0) * d; });
    },

    render() {
        const rows = this.sorted(this.filtered());
        const pages = Math.max(1, Math.ceil(rows.length / this.state.perPage));
        if (this.state.page > pages) this.state.page = pages;
        const start = (this.state.page - 1) * this.state.perPage;
        const page = rows.slice(start, start + this.state.perPage);
        const tbody = document.getElementById("titleBody");
        const empty = document.getElementById("titleEmpty");
        if (!page.length) {
            tbody.innerHTML = ""; empty.style.display = "block";
            if (this.rows.length) { document.getElementById("titleEmptyTitle").textContent = "No matches"; document.getElementById("titleEmptyText").textContent = "Loosen the preset, priority, or search."; }
        } else {
            empty.style.display = "none";
            tbody.innerHTML = page.map((r) => {
                const p = r.property, st = this.statusOf(r);
                return `<tr data-id="${this.esc(r.id)}">
                    <td><span class="prio prio-${this.tier(r._priority)}">${r._priority}</span></td>
                    <td>${this.vacBadge(r._vac)}</td>
                    <td class="property-cell">
                        <div class="address">${this.esc(p.property_address || "N/A")}${p.city ? `, ${this.esc(p.city)}` : ""}</div>
                        <div class="meta">${Findings.chip(p.account_number)}${Zoning.chip(p.account_number)}${Zoning.futureChip(p.account_number)}${r._slim ? '<span class="chip" title="From the statewide search index — scored below this county\'s top set; open for the summary and SDAT link">Σ</span> ' : ""}${this.esc(p.property_type || "")}${r.other_parcels_same_owner && r.other_parcels_same_owner.length ? ` • owner on +${r.other_parcels_same_owner.length} parcels` : ""}</div>
                    </td>
                    <td class="name-cell" style="font-family:var(--font-mono); font-size:0.8rem">${this.esc(p.owner_name)}${p.owner_name_2 ? `<div style="color:var(--text-secondary); font-size:0.72rem">${this.esc(p.owner_name_2)}</div>` : ""}${this.notesOf(r) ? '<span class="note-badge" title="Has notes">✎</span>' : ""}</td>
                    <td><span class="cls cls-${r.title_class[0]}" title="${this.esc(r.title_class_label)}">${r.title_class}</span> <span class="flags">${this.flagChips(r.flags)}</span></td>
                    <td class="county-cell">${this.esc(p.county)}</td>
                    <td class="date-cell">${p.transfer_date && p.transfer_date !== "0000.00.00" ? this.esc(p.transfer_date.slice(0, 4)) + ` <span class="yrs">(${r._years}y)</span>` : "N/A"}</td>
                    <td class="value-cell">$${r._assessed.toLocaleString()}</td>
                    <td class="equity-cell">${App.equityBadge(p)}</td>
                    <td><span class="status-badge ${st}">${st.toUpperCase()}</span></td>
                </tr>`;
            }).join("");
            tbody.querySelectorAll("tr").forEach((tr) => tr.addEventListener("click", () => this.open(tr.dataset.id)));
        }
        const total = rows.length;
        document.getElementById("titlePageInfo").textContent = total ? `Showing ${start + 1}–${Math.min(start + this.state.perPage, total)} of ${total} properties${this.state.search && this.extraRows.length ? ` (${this.extraRows.length.toLocaleString()} from the statewide index)` : ""}` : "No properties";
        document.getElementById("titlePrev").disabled = this.state.page <= 1;
        document.getElementById("titleNext").disabled = this.state.page >= pages;
    },

    open(id) {
        const r = this.rows.find((x) => x.id === id) || this.extraRows.find((x) => x.id === id);
        if (!r) return;
        if (r._slim) return this.openSlim(r);
        const p = r.property, sc = r.scores;
        const money = (v) => (v != null && v !== "" && !isNaN(parseFloat(v))) ? "$" + parseFloat(v).toLocaleString() : "N/A";
        const list = (arr) => arr && arr.length ? `<ul class="reasons">${arr.map((x) => `<li>${this.esc(x)}</li>`).join("")}</ul>` : '<span style="color:var(--text-dim)">—</span>';
        const owners = (p.owners || []).map((o) => this.esc(o.normalized_name)).join(", ");
        document.getElementById("modalBody").innerHTML = `
            ${Findings.block(p.account_number)}
            <div class="detail-section">
                <h3>Property</h3>
                <div class="detail-row"><span class="label">Address</span><span class="value" style="font-weight:600">${this.esc(p.property_address)}, ${this.esc(p.city)} ${this.esc(p.zip_code)}</span></div>
                <div class="detail-row"><span class="label">County</span><span class="value" style="color:var(--purple)">${this.esc(p.county)}</span></div>
                ${Zoning.row(p.account_number)}
                ${Zoning.futureRow(p.account_number)}
                <div class="detail-row"><span class="label">Account #</span><span class="value" style="font-family:var(--font-mono)">${this.esc(p.account_number)}</span></div>
                <div class="detail-row"><span class="label">Type</span><span class="value">${this.esc(p.property_type)}${p.year_built ? ` · built ${this.esc(p.year_built)}` : ""}${p.square_footage ? ` · ${this.esc(p.square_footage)} sq ft` : ""}</span></div>
                <div class="detail-row"><span class="label">Assessed</span><span class="value" style="color:var(--green); font-family:var(--font-mono)">${money(p.assessed_value)} <span style="color:var(--text-dim)">(${money(p.land_value)} land / ${money(p.improvement_value)} impr)</span></span></div>
                <div class="detail-row"><span class="label">Last Transfer</span><span class="value" style="font-family:var(--font-mono)">${this.esc(p.transfer_date)} ${p.sale_price && p.sale_price !== "0" ? "· " + money(p.sale_price) : "· $0 (non-sale)"}${p.grantor ? ` · from ${this.esc(p.grantor.replace(/\s+/g, " "))}` : ""}</span></div>
                <div class="detail-row"><span class="label">Deed</span><span class="value" style="font-family:var(--font-mono)">Liber ${this.esc(p.deed_liber || "?")} / Folio ${this.esc(p.deed_folio || "?")}</span></div>
                <div class="detail-row"><span class="label">Occupancy</span><span class="value">${p.occupancy_code === "H" ? "Owner-occupied" : "Not owner-occupied"} · code ${this.esc(p.occupancy_code || "—")} · homestead ${this.esc(p.homestead_code || "none")}${p.condition_code ? ` · condition ${this.esc(p.condition_code)}` : ""}</span></div>
                ${p.legal_description ? `<div class="detail-row"><span class="label">Legal</span><span class="value" style="font-size:0.8rem">${this.esc(p.legal_description)}</span></div>` : ""}
            </div>
            <div class="detail-section">
                <h3>Owner</h3>
                <div class="detail-row"><span class="label">On Record</span><span class="value" style="font-family:var(--font-mono)">${this.esc(p.owner_name)}${p.owner_name_2 ? `<br>${this.esc(p.owner_name_2)}` : ""}</span></div>
                <div class="detail-row"><span class="label">Type</span><span class="value">${this.esc(p.owner_type)}${owners ? ` — ${owners}` : ""}</span></div>
                ${r.other_parcels_same_owner && r.other_parcels_same_owner.length ? `<div class="detail-row"><span class="label">Same owner also on</span><span class="value" style="font-family:var(--font-mono); font-size:0.8rem">${r.other_parcels_same_owner.map(this.esc).join(", ")}</span></div>` : ""}
                ${p.mailing_address ? `<div class="detail-row"><span class="label">Mailing</span><span class="value">${this.esc([p.mailing_address, p.mailing_city, p.mailing_zip].filter(Boolean).join(", "))}${p.mailing_state && p.mailing_state !== "MD" ? ` <span class="chip chip-hard">🌎 OUT OF STATE${p.mailing_state.length === 2 && p.mailing_state !== "??" ? " (" + this.esc(p.mailing_state) + ")" : ""}</span>` : ""}</span></div>` : ""}
            </div>
            ${(p.problem_stack || []).length ? `<div class="detail-section">
                <h3>Problem Stack — ${p.problem_count} problem type${p.problem_count === 1 ? "" : "s"}${p.mailing_state && p.mailing_state !== "MD" ? " · 🌎 owner out of state" : ""}</h3>
                <div>${p.problem_stack.map((g) => `<span class="chip chip-hard">${this.esc(g)}</span>`).join(" ")}</div>
            </div>` : ""}
            <div class="detail-section">
                <h3>Title Signals — ${r.title_class}: ${this.esc(r.title_class_label)}</h3>
                <div class="score-grid">
                    <div><div class="score-label">Research Priority</div><div class="score-val prio-${this.tier(sc.priority)}">${sc.priority}</div></div>
                    <div><div class="score-label">Title Complexity</div><div class="score-val">${sc.title_complexity}</div>${list(sc.reasons.title)}</div>
                    <div><div class="score-label">Financial</div><div class="score-val">${sc.financial}</div>${list(sc.reasons.financial)}</div>
                    <div><div class="score-label">Distress</div><div class="score-val">${sc.distress}</div>${list(sc.reasons.distress)}</div>
                    <div><div class="score-label">Likely Vacant</div><div class="score-val">${this.vacBadge(r._vac)} <span style="font-size:0.8rem; color:var(--text-secondary)">${this.esc(r._vac.label)}</span></div>${list(r._vac.reasons)}</div>
                </div>
                <div class="aerial-note" style="margin-top:6px">Vacancy is a likelihood built from public records (homestead credit, owner-occupancy code, where tax bills go, deaths, tax sales, code cases). Confirm with Street View history, a drive-by or a skip trace before telling anyone a house is empty.</div>
                <div style="margin-top:8px">${this.flagChips(r.flags)}</div>
                <div class="aerial-note" style="margin-top:10px">Deaths 1973–2014 checked automatically. Probate: look the decedent up on the Register of Wills estate search, copy the page, and use Actions → “Import Probate Record” to attach it here.</div>
            </div>
            ${(p.probate_estates || (p.probate ? [p.probate] : [])).length ? `<div class="detail-section">
                <h3>Probate — Register of Wills${(p.probate_estates || []).length > 1 ? ` · ${p.probate_estates.length} estates on this parcel` : ""}</h3>
                ${(p.probate_estates || [p.probate]).map((pb) => `<div style="margin-bottom:12px; padding:10px; background:var(--bg-card); border-radius:var(--radius); border:1px solid ${pb.status === "CLOSED" ? "rgba(255,69,58,0.35)" : "var(--border)"};">
                    <div class="detail-row"><span class="label">Estate</span><span class="value" style="font-family:var(--font-mono)">#${this.esc(pb.estate_number)} · ${this.esc(pb.county)} County · <b style="color:${pb.status === "CLOSED" ? "var(--red)" : "var(--yellow)"}">${this.esc(pb.status)}</b>${pb.foreign_proceeding ? ` · <span class="chip chip-hard">FOREIGN PROCEEDING — will &amp; heirs filed out of state</span>` : ""}</span></div>
                    <div class="detail-row"><span class="label">Decedent</span><span class="value" style="font-weight:600">${this.esc(pb.decedent)} · died ${this.esc(pb.date_of_death)} · ${this.esc(pb.will)}</span></div>
                    <div class="detail-row"><span class="label">Opened / closed</span><span class="value" style="font-family:var(--font-mono)">${this.esc(pb.date_opened || "—")} → ${this.esc(pb.date_closed || "open")}${pb.death_to_probate_days != null ? ` · opened ${pb.death_to_probate_days} days after death` : ""}</span></div>
                    <div class="detail-row"><span class="label">Last docket</span><span class="value">${this.esc(pb.last_docket_activity || "—")}${pb.days_since_last_docket != null ? ` (${Math.round(pb.days_since_last_docket / 365)} yrs ago)` : ""} · ${pb.docket_entries} entries</span></div>
                    ${(pb.personal_reps || []).map((pr) => `<div class="detail-row"><span class="label">Personal rep</span><span class="value" style="font-weight:600">${this.esc(pr.name)}${pr.address ? ` <span style="font-weight:400; color:var(--text-secondary)">— ${this.esc(pr.address)}</span>` : ""}</span></div>`).join("")}
                    ${(pb.interested_persons || []).filter((x) => x.role !== "PERSONAL_REP").length ? `<div class="detail-row"><span class="label">Heirs / parties</span><span class="value">${pb.interested_persons.filter((x) => x.role !== "PERSONAL_REP").map((x) => `${this.esc(x.name)} <span class="chip">${this.esc(x.role.replace(/_/g, " ").toLowerCase())}</span>`).join("<br>")}</span></div>` : ""}
                    <div class="detail-row"><span class="label">Classification</span><span class="value"><span class="cls cls-D">${this.esc(pb.title_class)}</span> ${this.esc(pb.title_class_label)}</span></div>
                </div>`).join("")}
                <div class="aerial-note">Imported by hand from the Register of Wills estate search. A parcel with more than one estate means the owner died and then an heir died — the chain of title has to clear both.</div>
            </div>` : ""}
            ${(p.death_matches || []).length ? `<div class="detail-section">
                <h3>Death Record Match — Maryland death index 1973–2014</h3>
                ${p.death_tier ? `<div class="detail-row"><span class="label">Evidence tier</span><span class="value"><span class="prio prio-${p.death_tier === "CONFIRMED" ? "high" : p.death_tier === "CORROBORATED" ? "mid" : "low"}">${p.death_tier}</span> <span style="color:var(--text-dim); font-size:0.78rem">${{CONFIRMED: "estate record, all owners matched, or a high-confidence identity match", CORROBORATED: "medium identity match plus a hard signal (tax sale, vacant/code case, no homestead + absentee in the death county)", UNVERIFIED: "name match only — nothing in the record backs it up; on the Land Records proof-of-life queue. Treat the owner as ALIVE until verified", DISPROVEN: "the record shows the owner acting after the death date — NOT a dead-owner lead", WEAK: "low-confidence or co-owner match only"}[p.death_tier] || ""}</span></span></div>` : ""}
                ${p.death_matches.map((m) => `
                <div style="margin-bottom:10px; padding:10px; background:var(--bg-card); border-radius:var(--radius); border:1px solid var(--border);">
                    <div class="detail-row"><span class="label">Owner</span><span class="value" style="font-weight:600">${this.esc(m.owner)}${m.record_middle ? ` <span style="color:var(--text-dim)">(record: ${this.esc(m.record_middle)})</span>` : ""}</span></div>
                    <div class="detail-row"><span class="label">Died</span><span class="value" style="font-family:var(--font-mono)">${this.esc(m.death_date)} · ${m.years_since_death} yrs ago${m.age_at_death ? ` · age ${m.age_at_death}` : ""}</span></div>
                    <div class="detail-row"><span class="label">Identity confidence</span><span class="value"><span class="prio prio-${m.identity_confidence === "HIGH" ? "high" : m.identity_confidence === "MEDIUM" ? "mid" : "low"}">${m.identity_confidence}</span> <span style="color:var(--text-dim); font-size:0.78rem">${m.identity_points} pts · ${m.same_name_deaths_statewide} Marylanders with this name died 1973–2014 · ${m.candidates_after_filters} plausible</span></span></div>
                    <div class="detail-row"><span class="label">Death record</span><span class="value" style="font-size:0.78rem">${this.esc(m.source)} · cert ${this.esc(m.certificate)} · county ${this.esc(m.death_county_code)}</span></div>
                    ${(m.alive_evidence || []).length ? `<div class="detail-row"><span class="label" style="color:var(--green,#2e9e5b)">Alive evidence</span><span class="value" style="font-size:0.8rem">${m.alive_evidence.map((e) => this.esc(e)).join("<br>")}</span></div>` : ""}
                </div>`).join("")}
                <div class="aerial-note">Identity is inferred from name, middle initial, county and age vs. deed date. Verify before contact. Deaths after 2014 are not in this index.</div>
            </div>` : ""}
            ${p.tax_sale ? `<div class="detail-section">
                <h3>Tax Sale — verified county record</h3>
                <div class="detail-row"><span class="label">Status</span><span class="value" style="color:var(--red); font-weight:700">${{SOLD: "LIEN SOLD to investor — foreclosure of right of redemption possible after the statutory wait", STRUCK: "UNSOLD — county holds the lien; still delinquent", LISTED: "ADVERTISED for sale — results not yet published", LISTED_NOT_SOLD: "Advertised but not in sale results — likely redeemed before sale"}[p.tax_sale.status] || this.esc(p.tax_sale.status)}</span></div>
                ${p.tax_sale.face != null ? `<div class="detail-row"><span class="label">Taxes / face</span><span class="value" style="font-family:var(--font-mono)">$${Number(p.tax_sale.face).toLocaleString()}</span></div>` : ""}
                ${p.tax_sale.bid != null ? `<div class="detail-row"><span class="label">Winning bid</span><span class="value" style="font-family:var(--font-mono)">$${Number(p.tax_sale.bid).toLocaleString()}</span></div>` : ""}
                ${p.tax_sale.bidder ? `<div class="detail-row"><span class="label">Lien buyer</span><span class="value">${this.esc(p.tax_sale.bidder)}</span></div>` : ""}
                ${p.tax_sale.owner ? `<div class="detail-row"><span class="label">Name on tax record</span><span class="value" style="font-family:var(--font-mono)">${this.esc(p.tax_sale.owner)}</span></div>` : ""}
                <div class="detail-row"><span class="label">Source</span><span class="value" style="font-size:0.78rem">${this.esc(p.tax_sale.source || "")} · ${this.esc(String(p.tax_sale.year || ""))}</span></div>
            </div>` : ""}
            <div class="detail-section">
                <h3>Estimated Equity</h3>
                ${App.equityDetails(p)}
            </div>
            ${this.signalsPanel(p)}
            <div class="detail-section">
                <h3>Imagery</h3>
                ${Aerial.panel(p, r.id)}
            </div>`;
        Aerial.bind(document.getElementById("modalBody"));
        const sel = document.getElementById("leadStatusSelect"), notes = document.getElementById("leadNotes");
        sel.value = this.statusOf(r); notes.value = this.notesOf(r);
        SharedNotes.footer(r.id);
        document.getElementById("saveLeadBtn").onclick = () => {
            this.local[r.id] = { status: sel.value, notes: notes.value, updated: new Date().toISOString() };
            this.saveLocal();
            SharedNotes.save("title", r.id, sel.value, notes.value, `${r.property.property_address || ""}, ${r.property.city || ""} — ${r.property.owner_name || ""}`);
            App.closeModal(); this.render();
        };
        document.getElementById("modalOverlay").classList.add("active");
    },

    // ─── Statewide search over every candidate ───
    async loadZips() {
        if (this.slim.zips) return this.slim.zips;
        try {
            const r = await fetch(`data/title/all/zips.json?t=${Date.now()}`, { cache: "no-store" });
            this.slim.zips = r.ok ? await r.json() : { zips: {}, total: 0 };
        } catch { this.slim.zips = { zips: {}, total: 0 }; }
        const el = document.getElementById("titleRunInfo");
        if (el && this.slim.zips.total) el.innerHTML += ` · search covers ${Number(this.slim.zips.total).toLocaleString()} (every candidate, all zips)`;
        return this.slim.zips;
    },
    async loadShard(name) {
        if (this.slim.shards[name]) return this.slim.shards[name];
        try {
            const r = await fetch(`data/title/all/${name}.json?t=${Date.now()}`, { cache: "no-store" });
            if (!r.ok) return (this.slim.shards[name] = []);
            const j = await r.json();
            const C = {}; (j.cols || []).forEach((c, i) => C[c] = i);
            const names = j.flag_names || [];
            this.slim.shards[name] = (j.rows || []).map((a) => this.decorateSlim(a, C, names));
        } catch { this.slim.shards[name] = []; }
        return this.slim.shards[name];
    },
    decorateSlim(a, C, names) {
        const g = (k) => a[C[k]];
        const flags = (g("flags") || []).map((i) => typeof i === "number" ? names[i] : i).filter(Boolean);
        const dy = g("death_years") || 0;
        const p = {
            account_number: g("account"), zip_code: g("zip") === "00000" ? "" : g("zip"), property_address: g("address"), city: g("city"), county: g("county"),
            owner_name: g("owner"), owner_name_2: g("owner2") || "", assessed_value: g("assessed"), estimated_equity: g("equity"),
            years_since_transfer: g("years") || 0, problem_count: g("problems") || 0, property_type: g("type") || "",
            death_matches: dy ? [{ years_since_death: dy, identity_confidence: "MEDIUM" }] : [], signals: [], owners: [],
        };
        const r = { id: g("account"), _slim: true, lead_source: "DECEASED_PROPERTY_OWNER", title_class: g("cls") || "?", title_class_label: "summary row — full record not in the top set",
            flags, scores: { priority: g("priority") || 0, title_complexity: 0, financial: 0, distress: 0, reasons: { title: [], financial: [], distress: [] } }, property: p, other_parcels_same_owner: [] };
        return this.decorate(r);
    },
    countyShards: {},
    async fullRecord(r) {
        const slug = Object.keys((this.summary || {}).counties || {}).find((k) => this.summary.counties[k].county === r.property.county);
        if (!slug) return null;
        if (!this.countyShards[slug]) {
            try {
                const x = await fetch(`data/title/${slug}.json?t=${Date.now()}`, { cache: "no-store" });
                const j = x.ok ? await x.json() : { rows: [] };
                const m = {}; (j.rows || []).forEach((row) => m[row.id] = row);
                this.countyShards[slug] = m;
            } catch { this.countyShards[slug] = {}; }
        }
        const rec = this.countyShards[slug][r.id];
        return rec ? this.decorate(JSON.parse(JSON.stringify(rec))) : null;
    },
    shardsFor(q) {
        const Z = (this.slim.zips || {}).zips || {};
        if (/^\d{5}$/.test(q)) return [Z[q] ? Z[q].shard : `zip${q.slice(0, 3)}`];
        if (/^\d{3}$/.test(q)) return [`zip${q}`];
        return [...new Set(Object.values(Z).map((z) => z.shard))];
    },
    async runSearch() {
        const q = this.state.search, seq = ++this.searchSeq;
        this.extraRows = [];
        if (!q) { this.render(); return; }
        await this.loadZips();
        const shards = this.shardsFor(q);
        this.render();
        const info = document.getElementById("titlePageInfo");
        if (info) info.textContent = `Searching ${/^\d{3,5}$/.test(q) ? "zip " + q : "all " + Number(this.slim.zips.total || 0).toLocaleString() + " candidates"}…`;
        const have = new Set(this.rows.map((r) => r.id));
        const county = this.state.scope === "top" ? "" : ((this.summary.counties[this.state.scope] || {}).county || "");
        const found = [];
        for (const sh of shards) {
            const rows = await this.loadShard(sh);
            if (seq !== this.searchSeq) return;   // a newer search started
            for (const r of rows) {
                if (have.has(r.id)) continue;
                if (county && r.property.county !== county) continue;
                if (/^\d{5}$/.test(q) ? r.property.zip_code === q : r._search.includes(q)) found.push(r);
            }
        }
        if (seq !== this.searchSeq) return;
        this.extraRows = found;
        this.state.page = 1;
        this.render();
    },
    async openSlim(r) {
        // The full record may still exist in the county shard (just not in the statewide top set): use it if so.
        const full = await this.fullRecord(r);
        if (full) { Object.assign(r, full, { _slim: false }); return this.open(r.id); }
        const p = r.property;
        const money = (v) => (v != null && v !== "" && !isNaN(parseFloat(v))) ? "$" + parseFloat(v).toLocaleString() : "N/A";
        const acct = p.account_number || "";
        document.getElementById("modalBody").innerHTML = `
            ${Findings.block(acct)}
            <div class="aerial-note" style="margin-bottom:10px">Summary row from the statewide search index. This parcel scored below the county's top set, so the full record (deed, death match details, equity math, signals) isn't loaded here — the SDAT and Land Records links below have it.</div>
            <div class="detail-section">
                <h3>Property</h3>
                <div class="detail-row"><span class="label">Address</span><span class="value" style="font-weight:600">${this.esc(p.property_address)}, ${this.esc(p.city)} ${this.esc(p.zip_code)}</span></div>
                <div class="detail-row"><span class="label">County</span><span class="value" style="color:var(--purple)">${this.esc(p.county)}</span></div>
                ${Zoning.row(acct)}
                ${Zoning.futureRow(acct)}
                <div class="detail-row"><span class="label">Account #</span><span class="value" style="font-family:var(--font-mono)">${this.esc(acct)}</span></div>
                <div class="detail-row"><span class="label">Type</span><span class="value">${this.esc(p.property_type || "—")}</span></div>
                <div class="detail-row"><span class="label">Assessed</span><span class="value" style="color:var(--green); font-family:var(--font-mono)">${money(p.assessed_value)}</span></div>
                <div class="detail-row"><span class="label">Est. equity</span><span class="value" style="font-family:var(--font-mono)">${money(p.estimated_equity)}</span></div>
                <div class="detail-row"><span class="label">Years since transfer</span><span class="value">${this.esc(p.years_since_transfer || "—")}</span></div>
            </div>
            <div class="detail-section">
                <h3>Owner</h3>
                <div class="detail-row"><span class="label">On Record</span><span class="value" style="font-family:var(--font-mono)">${this.esc(p.owner_name)}${p.owner_name_2 ? `<br>${this.esc(p.owner_name_2)}` : ""}</span></div>
                ${(p.death_matches || []).length ? `<div class="detail-row"><span class="label">Death index</span><span class="value">owner matched a Maryland death ${p.death_matches[0].years_since_death} yrs ago (verify)</span></div>` : ""}
            </div>
            <div class="detail-section">
                <h3>Title Signals — ${this.esc(r.title_class)}</h3>
                <div class="score-grid"><div><div class="score-label">Research Priority</div><div class="score-val prio-${this.tier(r._priority)}">${r._priority}</div></div>
                <div><div class="score-label">Likely Vacant</div><div class="score-val">${this.vacBadge(r._vac)}</div></div></div>
                <div style="margin-top:8px">${this.flagChips(r.flags)}</div>
            </div>
            <div class="detail-section">
                <h3>Imagery</h3>
                ${Aerial.panel(p, r.id)}
            </div>`;
        Aerial.bind(document.getElementById("modalBody"));
        const sel = document.getElementById("leadStatusSelect"), notes = document.getElementById("leadNotes");
        sel.value = this.statusOf(r); notes.value = this.notesOf(r);
        SharedNotes.footer(r.id);
        document.getElementById("saveLeadBtn").onclick = () => {
            this.local[r.id] = { status: sel.value, notes: notes.value, updated: new Date().toISOString() };
            this.saveLocal();
            SharedNotes.save("title", r.id, sel.value, notes.value, `${p.property_address || ""}, ${p.city || ""} — ${p.owner_name || ""}`);
            App.closeModal(); this.render();
        };
        document.getElementById("modalOverlay").classList.add("active");
    },

    signalsPanel(p) {
        const sigs = p.signals || [];
        if (!sigs.length) return "";
        const icon = { FIRE: "🔥", VACANT_NOTICE: "🏚", RECEIVERSHIP: "🏛", CODE_VIOLATIONS: "⚠", NUISANCE_CASE: "⚠", ZONING_CASE: "📐", ZERO_WATER_USAGE: "💧", ZERO_WATER_HOMESTEAD: "💧", WATER_SHUTOFF: "🚱", REPEAT_CODE_CASES: "⚠", CITY_WORK_ORDER: "🧹", DEMO_PERMIT: "🧱", FIRE_REPAIR_PERMIT: "🔥", FORECLOSURE_REGISTRY: "📋", STALE_TAX_CERT: "😴", ZOMBIE_DOT: "🧟" };
        const kinds = new Set(sigs.map((x) => x.kind));
        const rows = sigs.map((x) => {
            const prec = x.precision === "block" ? ` · <span style="color:var(--yellow)">block-level match (${x.candidates} parcels on that block — confirm address)</span>` : (x.candidates > 1 ? ` · <span style="color:var(--yellow)">${x.candidates} parcels share this address — confirm unit</span>` : "");
            const cool = x.kind === "FIRE" && x.cooling ? ` · <span style="color:var(--text-dim)">${x.days_since}d ago — wait for the 30-day cooling window before contact</span>` : (x.kind === "FIRE" && x.days_since != null ? ` · ${x.days_since}d ago` : "");
            const loss = x.loss ? ` · est. loss $${Number(x.loss).toLocaleString()}` : "";
            return `<div class="detail-row" style="align-items:flex-start"><span class="label">${icon[x.kind] || "•"} ${this.esc((x.kind || "").replace(/_/g, " "))}</span>
                <span class="value" style="font-size:0.82rem"><b>${this.esc(x.date || "undated")}</b> — ${this.esc(x.source)}${loss}${cool}${prec}
                ${x.detail ? `<div style="color:var(--text-secondary); margin-top:2px">${this.esc(x.detail)}</div>` : ""}
                ${x.address && x.address !== x.matched_address ? `<div style="color:var(--text-dim); font-size:0.75rem">reported as "${this.esc(x.address)}"</div>` : ""}
                ${x.url ? `<a href="${this.esc(x.url)}" target="_blank" rel="noopener" style="font-size:0.75rem">source record ↗</a>` : ""}</span></div>`;
        }).join("");
        return `<div class="detail-section">
            <h3>Distress Signals (${sigs.length}${kinds.size > 1 ? ` · ${kinds.size} kinds stacked` : ""})</h3>
            <div style="font-size:0.75rem; color:var(--text-dim); margin-bottom:6px">Public agency records matched to this parcel by address. An old record does not mean the property is vacant or damaged today — verify before you say so to an owner.</div>
            ${rows}</div>`;
    },

    exportCSV() {
        const rows = this.sorted(this.filtered());
        if (!rows.length) { alert("Nothing to export with the current filters."); return; }
        const H = ["Priority", "Vacancy Score", "Vacancy", "Title Class", "Flags", "Owner on Record", "Owner 2", "Owner Type", "Address", "City", "Zip", "County", "Account #",
            "Property Type", "Assessed", "Land", "Improvement", "Year Built", "Sq Ft", "Occupancy", "Homestead", "Condition",
            "Last Transfer", "Sale Price", "Years Since Transfer", "Deed Liber", "Deed Folio", "Est. Equity", "Equity %", "Equity Confidence",
            "Title Score", "Financial Score", "Distress Score", "Tax Sale Status", "Tax Sale Bid", "Lien Buyer", "Death Match Owner", "Death Date", "Age at Death", "Identity Confidence", "Estates", "Decedents", "Estate Status", "Personal Rep", "PR Address", "Heirs / Parties", "Signals", "Signal Dates", "Signal Sources", "Lat", "Lon", "Status", "Notes"];
        const q = (v) => { const s = String(v == null ? "" : v); return /^=".*"$/.test(s) ? s : `"${s.replace(/"/g, '""')}"`; };
        const lines = [H.join(",")];
        rows.forEach((r) => { const p = r.property; lines.push([
            r._priority, r._vac.score ?? "", r._vac.label, r.title_class, (r.flags || []).join("|"), p.owner_name, p.owner_name_2, p.owner_type, p.property_address, p.city, p.zip_code, p.county, `="${p.account_number || ""}"`,
            p.property_type, p.assessed_value, p.land_value, p.improvement_value, p.year_built, p.square_footage, p.occupancy_code, p.homestead_code, p.condition_code,
            p.transfer_date, p.sale_price, p.years_since_transfer, p.deed_liber, p.deed_folio, p.estimated_equity, p.equity_percent, p.equity_confidence,
            r.scores.title_complexity, r.scores.financial, r.scores.distress, p.tax_sale ? p.tax_sale.status : "", p.tax_sale ? p.tax_sale.bid : "", p.tax_sale ? p.tax_sale.bidder : "", (p.death_matches || []).map((m) => m.owner).join("; "), (p.death_matches || []).map((m) => m.death_date).join("; "), (p.death_matches || []).map((m) => m.age_at_death).join("; "), (p.death_matches || []).map((m) => m.identity_confidence).join("; "), (p.probate_estates || []).map((x) => x.estate_number).join("; "), (p.probate_estates || []).map((x) => `${x.decedent} d.${x.date_of_death}`).join("; "), (p.probate_estates || []).map((x) => x.status).join("; "), (p.probate_estates || []).flatMap((x) => (x.personal_reps || []).map((y) => y.name)).join("; "), (p.probate_estates || []).flatMap((x) => (x.personal_reps || []).map((y) => y.address)).join("; "), (p.probate_estates || []).flatMap((x) => (x.interested_persons || []).filter((y) => y.role !== "PERSONAL_REP").map((y) => `${y.name} (${y.role})`)).join("; "), (p.signals || []).map((x) => x.kind).join("; "), (p.signals || []).map((x) => x.date || "").join("; "), (p.signals || []).map((x) => x.url || x.source).join("; "), p.lat, p.lon, this.statusOf(r), this.notesOf(r),
        ].map(q).join(",")); });
        const blob = new Blob([lines.join("\r\n")], { type: "text/csv;charset=utf-8;" });
        const a = document.createElement("a");
        a.href = URL.createObjectURL(blob);
        a.download = `md-title-leads-${this.state.scope}-${new Date().toISOString().slice(0, 10)}.csv`;
        document.body.appendChild(a); a.click(); a.remove();
        setTimeout(() => URL.revokeObjectURL(a.href), 1000);
    },

    // ─── Vacancy likelihood ───
    // Combines public-record signals already on each lead. No outside data, no cost.
    // It is a likelihood, not proof: confirm with a drive-by, Street View history or a skip trace.
    vacancy(r) {
        const p = r.property || {}, f = new Set(r.flags || []);
        const res = /^R|RESIDENTIAL|TOWN ?HOUSE|CONDO|APARTMENT|DWELLING/i.test(p.property_type || "");
        if (f.has("VACANT_LAND")) return { score: null, tier: "lot", label: "Vacant lot", reasons: ["No building to occupy"] };
        if (!res) return { score: null, tier: "na", label: "n/a", reasons: ["Not residential, so occupancy codes don't apply"] };
        let s = 0; const why = [];
        const add = (pts, txt) => { s += pts; why.push(`${txt} (${pts > 0 ? "+" : ""}${pts})`); };
        if (f.has("VACANT_NOTICE")) add(60, "City vacant-building notice on record");
        if (f.has("CONDEMNED")) add(50, "Condemned");
        if (f.has("RETURNED_MAIL")) add(30, "Mail returned undeliverable");
        if (f.has("FIRE")) add(25, "Fire at the property");
        if (f.has("CITY_WORK_ORDER")) add(15, "City had to clean or board it");
        if (f.has("ZERO_WATER_USAGE")) add(30, "Zero water use for months (utility records)");
        if (f.has("WATER_SHUTOFF")) add(f.has("WATER_SHUTOFF_CHRONIC") ? 35 : 25, f.has("WATER_SHUTOFF_CHRONIC") ? "Water shut off every quarterly cycle — occupied but chronically behind (county utility)" : "Water service shut off by the county — may still be off (possible vacancy)");
        else if (f.has("ZERO_WATER_HOMESTEAD")) add(3, "Zero water, but owner claims it as home (likely a private well)");
        if (f.has("NUISANCE_CASE")) add(12, "Nuisance case (grass, trash, open structure)");
        if (f.has("REPEAT_CODE_CASES")) add(10, "Repeat code cases");
        else if (f.has("CODE_VIOLATIONS")) add(6, "Code case");
        const dead = f.has("ALL_OWNERS_DECEASED") || f.has("DECEASED_SOLE_OWNER_HIGH") || f.has("DECEASED_SOLE_OWNER_MEDIUM");
        if (dead) {
            add(25, "Every owner on title is deceased");
            const ysd = Math.max(0, ...(p.death_matches || []).filter((m) => m.identity_confidence !== "LOW").map((m) => m.years_since_death || 0));
            if (ysd >= 3) add(10, `${ysd} years since death with no transfer`);
        }
        if (f.has("PROBATE_CLOSED_STILL_TITLED") || f.has("PROBATE_NONE_FOUND")) add(5, "No one has taken title through an estate");
        const home = (p.occupancy_code || "").toUpperCase() === "H", hs = !!(p.homestead_code || "").trim();
        if (f.has("NO_HOMESTEAD")) add(15, "No one claims it as a primary home (no homestead credit)");
        if (!home) add(10, "SDAT: not owner-occupied");
        if (f.has("OUT_OF_STATE")) add(15, `Tax bills mailed out of state${p.mailing_state && p.mailing_state.length === 2 && p.mailing_state !== "??" ? " (" + p.mailing_state + ")" : ""}`);
        else if (f.has("MAIL_MISMATCH")) add(10, "Tax bills mailed somewhere else");
        else if (f.has("CARE_OF")) add(5, "Tax bills sent in care of someone");
        if (f.has("TAX_SALE_SOLD") || f.has("TAX_SALE_STRUCK")) add(10, "Taxes unpaid (tax sale)");
        if (f.has("TAX_SALE_REPEAT")) add(5, "Repeat tax sale");
        if (f.has("POOR_CONDITION")) add(8, "Poor condition");
        else if (f.has("BELOW_AVG_CONDITION")) add(4, "Below-average condition");
        if (home && hs) add(-35, "Owner claims it as home (homestead credit on file)");
        else if (home) add(-10, "SDAT lists it as owner-occupied");
        const u = (this.usps || {})[r.id];
        if (u && u.found && u.vacant === "Y") add(40, `USPS: carrier flags it VACANT (checked ${String(u.checked).slice(0, 10)})`);
        else if (u && u.found && u.no_stat === "Y") add(10, `USPS: "no-stat" — carrier isn't delivering here (could be long-vacant, or mail goes to a PO box) (checked ${String(u.checked).slice(0, 10)})`);
        else if (u && u.found && u.vacant === "N" && u.dpv === "Y") add(-15, `USPS: mail is being delivered (checked ${String(u.checked).slice(0, 10)})`);
        else if (u && !u.found) why.push(`USPS: address not found in their system (checked ${String(u.checked).slice(0, 10)})`);
        const score = Math.max(0, Math.min(100, s));
        const tier = score >= 60 ? "high" : score >= 35 ? "mid" : "low";
        return { score, tier, usps: u && u.vacant === "Y", label: tier === "high" ? "Likely vacant" : tier === "mid" ? "Possibly vacant" : "Likely occupied", reasons: why };
    },
    vacBadge(v) {
        if (v.score == null) return `<span class="vac vac-${v.tier}" title="${this.esc(v.reasons.join("; "))}">${this.esc(v.label)}</span>`;
        return `<span class="vac vac-${v.tier}" title="${this.esc(v.label + ": " + v.reasons.join("; "))}">${v.score}${v.usps ? ' <b class="vac-usps">USPS</b>' : ""}</span>`;
    },

    tier(n) { return n >= 70 ? "high" : n >= 50 ? "mid" : "low"; },
    flagChips(flags) {
        const nice = { ESTATE_IN_NAME: "Estate", HEIRS_IN_NAME: "Heirs", DECEASED_IN_NAME: "Deceased", PERSONAL_REP: "Pers. Rep", LIFE_ESTATE: "Life Estate",
            CARE_OF: "C/O", ET_AL: "Et Al", SURVIVING: "Surviving", CONSERVATOR: "Conservator/POA", TRUSTEE: "Trustee",
            NO_RECORDED_TRANSFER: "No Deed on Record", PROBATE_CLOSED_STILL_TITLED: "ESTATE CLOSED, STILL TITLED", MULTI_GENERATION_ESTATES: "OWNER + HEIR BOTH DIED", FOREIGN_PROBATE: "Foreign Probate", PROBATE_OPEN_STALE: "ESTATE OPEN (stale)", PROBATE_OPEN: "Estate Open", PROBATE_NONE_FOUND: "NO ESTATE FOUND", DECEASED_SOLE_OWNER_HIGH: "OWNER DECEASED (high)", DECEASED_SOLE_OWNER_MEDIUM: "Owner Deceased (med)", DECEASED_SOLE_OWNER_LOW: "Owner Deceased? (low)", DECEASED_SOLE_OWNER_UNVERIFIED: "Death Match UNVERIFIED", DEATH_MATCH_DISPROVEN: "Owner ALIVE (match disproven)", ALIVE_EVIDENCE: "Alive Evidence", ALL_OWNERS_DECEASED: "ALL OWNERS DECEASED", CO_OWNER_DECEASED: "Co-owner Deceased", TAX_SALE_SOLD: "TAX LIEN SOLD", TAX_SALE_STRUCK: "TAX SALE: UNSOLD", TAX_SALE_LISTED: "TAX SALE LISTED", TAX_SALE_REPEAT: "REPEAT TAX SALE", TAX_SALE_HISTORY: "Past Tax Sale", RETURNED_MAIL: "Returned Mail", MULTIPLE_INDIVIDUALS: "Co-owners", STALE_OWNERSHIP: "Stale",
            FIRE: "🔥 FIRE", FIRE_BLOCK: "🔥 Fire (block)", FIRE_COOLING: "cooling <30d", VACANT_NOTICE: "🏚 VACANT NOTICE", RECEIVERSHIP: "🏛 RECEIVERSHIP", CODE_VIOLATIONS: "⚠ CODE CASE", CITY_WORK_ORDER: "🧹 CITY WORK ORDER", DEMO_PERMIT: "🧱 DEMO PERMIT", FIRE_REPAIR_PERMIT: "🔥 Fire Repair Permit", FORECLOSURE_REGISTRY: "📋 FORECLOSED (registry)", STALE_TAX_CERT: "😴 CREDITOR ASLEEP (void tax cert)", ZOMBIE_DOT: "🧟 SLEEPING LENDER (open DOT, no foreclosure)", STACKED_SIGNALS: "⚡ STACKED", NUISANCE_CASE: "⚠ NUISANCE CASE", ZERO_WATER_USAGE: "💧 ZERO WATER", ZERO_WATER_HOMESTEAD: "💧 Zero water (homestead - likely well)", WATER_SHUTOFF: "🚱 WATER SHUT OFF", WATER_SHUTOFF_CHRONIC: "🚱 shut off every quarter (late payer)", ZONING_CASE: "Zoning Case", REPEAT_CODE_CASES: "⚠ REPEAT CODE CASES", NEGLECT_PROFILE: "🏚 Neglect Profile",
            ABSENTEE: "Absentee", NO_HOMESTEAD: "No Homestead", VACANT_LAND: "Vacant Lot", OLD_STRUCTURE: "Pre-1950", POOR_CONDITION: "Poor Cond.", BELOW_AVG_CONDITION: "Below-Avg Cond.", MAIL_MISMATCH: "Mail ≠ Site", OUT_OF_STATE: "🌎 OUT OF STATE" };
        const strong = new Set(["ESTATE_IN_NAME", "HEIRS_IN_NAME", "DECEASED_IN_NAME", "PERSONAL_REP", "LIFE_ESTATE", "CONSERVATOR", "DECEASED_SOLE_OWNER_HIGH", "DECEASED_SOLE_OWNER_MEDIUM", "ALL_OWNERS_DECEASED", "CO_OWNER_DECEASED"]);
        const hard = new Set(["MULTI_GENERATION_ESTATES", "TAX_SALE_SOLD", "TAX_SALE_STRUCK", "TAX_SALE_LISTED", "TAX_SALE_REPEAT", "RETURNED_MAIL", "VACANT_NOTICE", "CONDEMNED", "CODE_VIOLATIONS", "FIRE", "RECEIVERSHIP", "CITY_WORK_ORDER", "DEMO_PERMIT", "FORECLOSURE_REGISTRY", "STALE_TAX_CERT", "ZOMBIE_DOT", "STACKED_SIGNALS", "NUISANCE_CASE", "REPEAT_CODE_CASES", "ZERO_WATER_USAGE", "WATER_SHUTOFF", "PROBATE_CLOSED_STILL_TITLED", "PROBATE_OPEN_STALE", "PROBATE_OPEN", "PROBATE_NONE_FOUND", "OUT_OF_STATE"]);
        return (flags || []).map((f) => `<span class="chip ${strong.has(f) ? "chip-strong" : hard.has(f) ? "chip-hard" : ""}">${nice[f] || f}</span>`).join(" ");
    },
    fmtDT(s) { const d = new Date(s); return isNaN(d) ? (s || "") : d.toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" }); },
    esc(s) { return s == null ? "" : String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c])); },
};
