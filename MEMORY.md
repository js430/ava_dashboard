# MEMORY.md
Decision log for ava_dashboard. Read this at the start of every session.

---

## 2026-12-01 — Restocks shows ava_bot's forecast, premium members only (replaces the odds meters)

Jeffrey asked to replace round 3's simple odds meters (weeks with a restock per time of day) with the bot's real restock forecast, hidden completely from anyone without the premium roles. He chose: **the bot saves a forecast for every store each night** (rejected: the dashboard copying the bot's formula — two copies to keep in step; reading `prediction_cache` — only filled when someone asks in Discord, and no longer written since ava_bot 10e6ac5). Who sees it: **premium Discord roles only** (plus admins) — not regional viewers, paid web accounts, demo or guests.
- Bot side: new bot-owned table `restock_forecasts`, logged in `ava_bot/MEMORY.md` (2026-12-01, branch `claude/nightly-forecasts`); columns in `Reference/data-system.md`.
- `/api/restock-forecasts` uses `get_current_user` (refuses demo, which includes regional viewers), and the index route passes `show_forecast = allowed_regions(request) is None`, so the panel isn't even on the page for anyone else. If the table doesn't exist yet the API answers `ready: false` and the panel says the forecast isn't ready.
- Panel: one day at a time (◀ day ▶, starts on today), the area's stores, narrowed to your picked locations, highest chance first, top 6. "Usually in the morning, most often 7am–8am" — the hour is left out when the bot's busiest hour falls outside its busiest time of day, so the line never contradicts itself.
- Replaces the round 3 "Odds of a restock" decision below (`{% if max_position > 1 %}` gate and the client-side weeks count are gone).

---

## 2026-11-30 — Region Map round 3: game-inspired pieces (branch ui-region-map)

Jeffrey asked for more distinctive pieces drawn from the first three Pokémon generations' games (influence only, no art/names). From a canvas of 16 (claude.ai/artifact/MLXJUkiBq15E3KkztHcetg, page "round3") he picked 11, all built:
- **Time of day look:** Morning / Day / Night in the top bar and in More. Defaults to Day; "Follow my clock" is opt-in (morning 5–10, day 10–18, night 18–5). Stored in `localStorage.theme` / `themeAuto`; every page's pre-paint script reads both.
- **Restocks:** area map with towns + info strip, an area sign when you switch area, "How far back" ◀ ▶ arrows, and **restock odds meters**. Odds are only for tiers with more than one week of history (`{% if max_position > 1 %}`, the same server-side gate as the history control) — Jeffrey: "lower tiers should not see odds meters".
- **Binder view** on Card tracker and the sample tracker: a second view, **List stays the default**; ticking/removing cards stays in the list. Shared script `static/js/binder.js`. No card images (the tracker API has none), so pockets show game, score, price and 7-day change.
- **Alerts setup:** one contact card per alert ("Calls you about …") — Jeffrey chose one contact per alert over grouping.
- **Yes / No prompt** (`rmConfirm` in `shell.js`) replaces `confirm()` on **member pages only** (card tracker, catalog, alerts, portfolios, tips — 17 calls). Staff pages (auto-delete rules, tracker admin) keep the browser's own prompt. Escape or clicking away means No; No starts selected.
- **Phone game switcher** (◀ name ▶) on Catalog and This week, phones only — it clicks the page's own game buttons. Card tracker has no game button row (games are a filter there), so none was added.
- **Meter bars** for card tracker space left and, on the Grading calculator, **photo scans left today** (guests and demo accounts only — the sessions the scan API meters). The count never reached the page before, so Jeffrey approved a small server change: a read-only `_guest_scans_left(ip)` (the smaller of the per-IP and global allowances; never takes a scan), passed to the page as `guest_scans_left` and returned as `scans_left` on a guest's successful scan. On errors the page counts down itself (403 = no change, 429 = 0, anything else = one used, matching `_guest_scan_take`). Display only — `_guest_scan_take` is still the gate.
- **Signpost headings** on Store status and This week.
- Rejected / not built: field notes box, head-to-head, card index entry, member card / stamps, "Spotted!" pop-up.

---

## 2026-11-30 — New look for the whole dashboard: "Region Map" (branch ui-region-map)

**Why:** Jeffrey felt the old look read as a stereotypical AI-made app. Round 1 offered three directions (A/B/C mockups); he rejected all three and asked for something smoother and easier to read, taking influence from Pokémon region maps like Kanto. **Chosen: Region Map** — cream paper background, navy ink, one rounded font (Nunito, self-hosted), the main sections drawn as stops on a dashed route across the top, soft area colours for NOVA / DC / MD / RVA / Tidewater, and a double-bordered "frame" for callouts. Mockups: claude.ai/artifact/MLXJUkiBq15E3KkztHcetg (page "region"). No Pokémon art, names, sprites or fonts — influence only.

- **Shipped as one big release** (Jeffrey picked "B: one big release" over a page-by-page rollout behind a flag).
- **One shared nav** `templates/_nav.html` + `_head.html` (+ `_pubbar.html` for the signed-out pages) included by every page, instead of ~20 copy-pasted headers. Chosen over a `base.html` with `{% block %}`s: includes drop into the existing pages without restructuring each one, so the risk of breaking a page's scripts is lower. The nav keeps every old gate exactly (`is_admin`, `is_mod`, `session.mod/all_mods`, `inventory_access`, `region_limited`, guest/demo/sample); Analytics now sits in the admin-only Staff tabs (its route was already admin-only).
- **Shared stylesheet** `static/css/region.css` holds colour tokens for day and night; page styles were converted to those tokens by script, so class names and JS hooks did not change.
- **Night mode is back** (button in the top bar, and in "More" on phones). It had been hidden on purpose in 3aa046b ("dark mode disabled for now"); the new design has a full, checked night palette, so this **reverses that hide** — flagged to Jeffrey.
- **Phones:** below 860px the route becomes a bottom tab bar with a "More" sheet.
- **CSP unchanged.** Font, CSS and JS are self-hosted under `/static`; nothing external added.
- Rejected: A/B/C from round 1 (see above); a base-template rewrite (more churn for the same result); Pokémon-styled pixel fonts or sprites (copyright, and harder to read).

---

## 2026-11-24 — Weekly QA pass (security scan + break-testing), first run and fixes

**Weekly job:** Claude desktop scheduled task `ava-dashboard-weekly-qa`, Sundays 10:00 local, runbook `.claude/qa/README.md` (gitignored, never deployed). Chosen over a cloud routine (can't reach a local Postgres/test app or the browser pane) and GitHub Actions (deterministic only, no exploratory testing). Cost: it runs only while the desktop app is open. Each run tests `origin/main` in a new worktree `qa/weekly-<date>`, fixes small things there, never commits or pushes, and writes `.claude/qa/reports/<date>/SUMMARY.md`. Testing = five Sonnet subagents (free tiers, paid accounts, members, staff, browser/mobile) against the real app on a throwaway Postgres with synthetic data and outbound network blocked (`.claude/qa/harness`).

**First run (by hand):** pip-audit clean; no access leaks across 156 routes × 10 tiers. Fixes (uncommitted on `weekly-movers` when written; apply cleanly to main):
- **Role re-check no longer skips Discord sessions carrying a leftover `guest` flag.** `/guest` used to set it on Discord sessions and `/callback` never cleared it, so "continue as guest" then Discord login switched the re-check off for good (the cookie slides on every response). Now `/callback` pops `guest`, `/guest` only sets it with no Discord user, and `RoleRefreshMiddleware` keys on the Discord user alone. **Revises the 2026-11-09 "skips … guest" rule** for that both-flags case only; `tests/test_role_refresh.py` updated (55/55).
- Global 400s instead of 500s: unreadable JSON (`json.JSONDecodeError`), values Postgres refuses (`asyncpg DataError`: int overflow, NUL, out-of-range dates), and missing referenced rows (`ForeignKeyViolationError`). Rate-limit 429 now `{"detail": plain English}` (slowapi's `{"error": …}` was invisible to pages).
- `/docs`, `/redoc`, `/openapi.json` turned off (published every route, admin ones too).
- Tips photos must decode as JPEG/PNG/GIF/WebP and are stored under their real type; `_is_int_id` (JSON `true` is not id 1) on tracker tools; inventory price must be finite; `portfolios.MAX_MONEY` = NUMERIC(12,2) max; map links http(s) only; Discord-unreachable login page; admin nav gated on Monitor Alerts and Raffle on Network.
- **Open decisions** (see that run's SUMMARY.md): Render's `X-Real-IP` trust, made-up cards in shared `tracked_cards`, Stripe billing portal, wrong-typed JSON bodies per route, terms gate on APIs, paid-account nav.

---

## 2026-11-17 — Weekly movers page `/weekly` (branch weekly-movers)

Jeffrey chose **B: tracked cards + the whole catalog** (rejected A: tracked
cards only — too few cards to make the lists interesting; C: live API polls —
cost and rate limits for data the app already stores). Defaults taken without
an answer, all changeable: **members only** (same gate as the Card Tracker),
**no Discord post yet**, thresholds as `WEEKLY_*` env-overridable constants in
`weekly_report.py` ($3 floor, 15% under the 90-day median, 40% spike,
3 weeks falling, 45-day new release, top 15 per list).

- **Two new dashboard-owned tables** (ava_bot never reads them):
  `catalog_price_weekly` (one price per catalog card per Monday-week, because
  `catalog_cards` only holds today's price; kept 26 weeks) and
  `weekly_reports` (the built lists, denormalized).
- **Lists:** risers, fallers, "worth watching" (steady climb, not a spike),
  "below its usual price" (≥15% under the 90-day median while the 3-month
  trend isn't sliding), "cooling off" (3 weekly drops, a big jump on little
  history, or a tracked new release easing). Wording describes what happened;
  never buy/sell advice, and the page says so.
- **The report for week W covers the week that just ENDED** (Mon W-7 to
  Sun W-1, measured as of Sun 23:59:59 UTC). Rejected "as of now": on a
  Monday the catalog's current-week row is a few hours old and One Piece
  isn't repriced yet, so nearly every catalog card would show no move. W-1's
  catalog row is final once W begins, so a rebuild later in the week gives the
  same answer.
- **Schedule:** every 3 h capture the catalog's fresh prices into this week's
  row (fresh = priced within 3 days, One Piece 9); build the report once from
  Monday 12:00 UTC. Admin "Rebuild this week" button for a manual run.
- **Same-source rule kept:** tracked series go through
  `card_scoring.select_scoring_series`; catalog weeks compare only points with
  the newest point's `price_source`, and a missing week means no comparison
  (never a longer span).
- **Tracked wins over catalog:** a catalog row that maps to a tracked card
  (`source_id`, or Pokémon `tcgplayer_id` + language) is skipped; the tracked
  row borrows its image.
- **`change_pct` is stored in percent** (18.0 = +18%), like
  `card_scores.momentum_*`; the pure functions work in fractions.
  `below_usual` rows store the usual price in `price_then` and the gap in
  `change_pct`.
- **Pokémon catalog cards only appear when their set was refreshed recently**
  (catalog Pokémon prices are only as fresh as the set's last refresh), so
  most Pokémon catalog movement comes from tracked cards. Watch this after the
  first few weeks.
- **Bug caught by the backfill test, fixed:** with the "week that just ended"
  rule, the live capture's NEW-week row made every catalog card look newer
  than the report's week, so all catalog cards were skipped. The catalog query
  now stops at the report's week (`w.week <= cur`) and `_catalog_points(upto=)`
  drops later weeks before picking the price source. Regression check in the
  integration test.

### Backfill: past weeks from the APIs we already use (`weekly_backfill.py`)

Jeffrey chose **A: APIs only** (rejected B: also TCGCSV's daily archives for
Gundam — a new 7z/PPMd dependency and ~55 MB download for one game; C: wait
~5 weeks). Checked live 2026-11-17:

- **One Piece** — OPTCG `/cards/{id}/price-history` (`optcg.fetch_price_history`):
  weekly points back to April 2026, the same series as the catalog. 1 request
  per card, through the shared limiter; budget 1,200 cards/day of the
  1,800 cap. Some weeks are missing for some cards (e.g. OP05-119 has no
  week of 2026-11-09); a missing week simply isn't compared.
- **Pokémon** — PPT includeHistory (`fetch_ppt_price_history`, the tracker's
  Backdate call; `pokemonpricetracker-history` is already the same scoring
  family as live PPT). 2 credits per card; budget 2,500 cards/day and it stops
  when PPT reports fewer than 6,000 credits left (`WEEKLY_BACKFILL_PPT_RESERVE`).
- **Riftbound** — TCGGO `/history-prices` (`riftbound.fetch_history`), up to
  6 requests per card; budget 200 cards/day of the 2,500/day plan (now up
  to 10 requests and 150 cards/day for the 6-month window — see below).
- **Not covered:** Lorcana (Lorcast has no history; TCGplayer matched
  Lorcast on only 474 of 816 printings, so mixing would invent small moves)
  and Gundam (history only in TCGCSV archives). They fill in on their own.

Rules: only cards ≥ $3 whose current `price_source` is the series the API
serves (One Piece/Riftbound `tcgplayer`, Pokémon `pokemonpricetracker`) and
not mapped to a tracked card; most valuable first. Each week stores the LAST
point of that Monday-week under the catalog row's current price_source; never
the current week, never over an existing week (ON CONFLICT DO NOTHING). Each
card is fetched once (`catalog_history_backfill`, dashboard-owned); errors
retry after 7 days; a 429/quota stops that game until the next pass. Runs
every 3 h from 15 min after start; when it adds weeks and this week's report
exists, the report is rebuilt. `WEEKLY_BACKFILL=0` turns it off; per-game
budgets are `WEEKLY_BACKFILL_{OP,PPT,RIFTBOUND}_PER_DAY`.

### 1 month / 3 months / 6 months (same day)

Jeffrey chose **A: a period switch for risers and fallers only** (rejected
B: longer versions of watch / below usual / cooling — new rules to tune and
word, ~4× the stored rows; C: compute any range on demand — scans months of
prices for every card on every page load).

- Stored with the weekly report as extra lists `risers_1m`, `fallers_1m`,
  `_3m`, `_6m` (`weekly_report.PERIODS`, no schema change). 1 week still shows
  all five lists; the longer periods show only risers and fallers.
- **Periods are in weeks** (4 / 13 / 26) before the report's week. "Then" is
  the newest price at or before that point, at most 1 week older (1 month) or
  2 weeks older (3 and 6 months) — a missing week doesn't drop a card, a much
  older price never stands in. No anchor → the card isn't on that list.
- Retention 26 → 30 weeks; tracked snapshot lookback 120 → 200 days.
- **Backfill 16 → 28 weeks.** Cards already done with 16 weeks
  (`catalog_history_backfill.window_weeks`, default 16 for old rows) are
  fetched once more, after never-fetched cards. OPTCG now asks `range=1y`;
  Riftbound reads up to 10 pages (budget 200 → 150 cards/day); PPT stays at
  180 days (the longest the tracker's Backdate has used on this plan), so
  Pokémon catalog cards reach ~25 weeks and their 6-month list fills in a week
  or two later.
- Still limited: Lorcana and Gundam (no backfill) need 3 / 6 months of live
  data; One Piece cards tracked from JustTCG (90 days) miss the 6-month list.

## 2026-11-16 — Oversized uploads get a 413, not a 500

Jeffrey chose **B: subclass the size-limit library.** A body over
`MAX_REQUEST_BODY_BYTES` (default 10 MB) now gets **413** with
`{"detail": "That upload is too large. Please try a smaller photo or file."}`.

- **Root cause (reproduced on FastAPI 0.162 / Starlette 1.10):**
  `content-size-limit-asgi` raises its error from inside the body read.
  Our three `BaseHTTPMiddleware` classes (security headers, CSRF, role
  re-check) run every body read inside an anyio task group, so the error
  surfaced as an `ExceptionGroup`. Starlette picks handlers by the
  exception's own class, matched nothing, and returned 500. On routes with a
  typed body (`payload: dict`, Pydantic models) FastAPI caught the wrapped
  error first and returned **400 "There was an error parsing the body"**. The
  old comment claiming `RequestTooLarge` already gave a 413 was wrong.
- **Fix (`main.BodySizeLimitMiddleware`):** subclasses
  `ContentSizeLimitMiddleware`, keeps its byte counting (`receive_wrapper`),
  flags the request when the limit trips, holds back whatever the app then
  tries to send (the 400 or the error), and sends the 413 itself. Any other
  error still goes up as before (500). If a response had already started
  before the limit tripped, the error is re-raised and the connection drops.
- **Unchanged:** the limit, and that it counts real bytes as they arrive.
  Content-Length is never trusted (a test sends a false one). Reading stops
  at the first chunk over the limit.
- **The 413 skips the inner middleware**, so it carries only
  `X-Content-Type-Options: nosniff`, not the full security-header set. The
  old 500 carried none.
- **Rejected:** A, our own middleware replacing the dependency (same result,
  more new code, and a dependency removal). C, rewriting the three
  `BaseHTTPMiddleware` classes as pure ASGI (touches security code for an
  error code; FastAPI's 400 would remain; any future `BaseHTTPMiddleware`
  brings the bug back). Not done: an early reject on a declared oversized
  Content-Length (offered, not chosen).
- **Verified:** `tests/test_body_limit.py`, 12 checks, run on Python 3.12
  (3.11 wouldn't start on the build machine) against the real app; the same
  test fails 6 checks on the old code. **Not verified:** under uvicorn on
  Railway/Render, or the scanner page's handling of a 413 in a browser.
## 2026-11-16 — Traffic monitoring: request log + admin-only `/admin/traffic` (branch traffic-monitoring)

**Hosting, confirmed:** the app runs on **Render** (live headers `rndr-id`,
`x-render-origin-server`; `www` is a CNAME to `ava-dashboard.onrender.com`),
behind Render's own Cloudflare edge (DNS is at Google Domains, so there is no
Cloudflare account of ours). The maintainer says **the database is on Render
too** now. CLAUDE.md, README and code comments that say Railway are stale.
data-system.md updated.

**Jeffrey chose A: a full request log** (over B, Render log streams to an
outside service or moving DNS onto our own Cloudflare, and C, logging only
429s/403s/bot-looking requests). Dashboard-only, no ava_bot change.
- **Tables** (dashboard-owned, `traffic.ensure_traffic_schema` at startup, one
  statement at a time): `traffic_requests` (one row per request, kept
  `TRAFFIC_RAW_DAYS`=14 days) and `traffic_hourly` (totals, 400 days).
- **Overhead:** a pure ASGI middleware added LAST (outermost, so it also sees
  CSRF 403s and size-limit responses). It only appends a tuple to an
  in-memory deque. `run_flusher` COPYs the buffer every 5 s. `run_maintenance`
  rebuilds hourly totals every 10 min (the last 48 h on its first run after a
  restart) and deletes old rows in 20k batches once a day. The request path
  never waits on the DB. Skips `/static/`, `/health`, `/favicon`.
- **Disk is bounded:** at most 5000 buffered rows and `TRAFFIC_LOG_DAILY_CAP`
  (200000) saved per UTC day. Anything over is dropped and counted in
  `traffic_hourly.dropped`. Drop counts live in memory until the next
  10-minute run, so a crash can lose up to ~10 minutes of them.
- **Privacy:** no full IPs and no query strings are stored. The IP is kept as
  an HMAC hash (16 hex chars) keyed by `TRAFFIC_IP_KEY`, or derived from
  SESSION_SECRET when that isn't set, plus its /24 (IPv4) or /48 (IPv6)
  network. Rotating SESSION_SECRET changes every hash, so old and new rows
  no longer match. The page notes the retention periods.
- **Page:** `/admin/traffic`, `/admin/traffic/api?window=1h|24h|7d` and
  `/admin/traffic/ip/{hash}`, all checking `ADMIN_USER_IDS`. It shows:
  - totals, requests over time, unusually busy hours (more than 3× the
    7-day median hour and over 200 requests), and 90 days of daily totals
  - busiest visitors and busiest signed-out visitors, apps/browsers, pages,
    and recent 403/429s
  - a visitor drill-down
  - an **IP check** panel with the admin's own `X-Real-IP` /
    `X-Forwarded-For` / `CF-Connecting-IP` / `True-Client-IP` / socket peer.
  
  "Traffic" was added to the Admin Tools menu in all 16 templates.
- **IP trust, open question:** `get_real_ip` trusts `X-Real-IP`, then the
  left-most `X-Forwarded-For` entry. That was written for Railway's edge. On
  Render it is unverified whether a client-sent `X-Real-IP` is overwritten. If
  it isn't, guests can dodge the per-IP rate limits and fake their address in
  this log. Use the IP check panel, and a request sent with a made-up
  `X-Real-IP`, to find out. `get_real_ip` and the rate limiter were NOT
  changed here.
- **Rejected:** BaseHTTPMiddleware (an extra task per request), a DB write
  per request (latency and pool pressure), and storing full IPs.
- **Verified:**
  - tests/test_traffic.py: 117/117 on a throwaway Postgres 18, Python 3.12.
  - The page in a browser against the real app with 7 days of synthetic
    traffic including a spike: charts, tables, drill-down, IP check panel, no
    console errors.
  - Real lifespan: the tables are created and the buffer is saved at shutdown.
- **Not verified:** on Render, Render's Postgres version (the percentile and
  LATERAL SQL ran on 18 only), real traffic volume and its disk use, and dark
  mode/phone layout.
- **Existing, not touched:** a request body over `MAX_REQUEST_BODY_BYTES`
  comes back as 500, not the intended 413. It is also logged as 500.

---

## 2026-11-16 — Lorcana, Gundam and One Piece in Portfolios and the Card Tracker

Jeffrey chose **A: per-card switch.** All three games are now
`catalog_picker=True` and `priced_from_catalog=True`; Lorcana and Gundam also
became `tracker=True`. They're added by catalog row (`catalog_id` → `source_id`)
and priced by copying the catalog's price into `price_snapshots`, once per card
per UTC day: `card_tracker.run_catalog_snapshots(pool, game)`. It runs at the
end of each game's sync, on the 3-hourly sweep, in the nightly refresh, and on
add/import. No API calls. Riftbound keeps its own `run_riftbound_snapshots`
(history backfill, Cardmarket split).

**THE ONE-SOURCE RULE for One Piece.** One Piece cards tracked before this
(no `source_id`) stay on JustTCG. Both JustTCG One Piece queries in `run_ingest`
now require `source_id IS NULL`. The catalog job prices only rows with a
`source_id`. **Nothing links an existing One Piece row to the catalog:** both
"linked a row tracked before it had one" paths (`/api/card-tracker/portfolio/add`,
`/api/portfolios/resolve-card`) skip One Piece entirely, which is stricter than
"only rows with a JustTCG id". So a card never changes source mid-series (the
2026-07-27 trap). Consequence: an old JustTCG row and a new catalog row for the
same physical card can coexist, because the two sources name cards differently.
**Rejected:** C, a full One Piece cutover (alt arts share a number, so old rows
can't be matched reliably, and momentum would restart), and B, leaving One
Piece out.

**Sources and staleness:** `lorcana-lorcast` and `gundam-tcgplayer` are copied
only if priced within 36 h. `optcg` is copied only if priced within 216 h,
because One Piece prices change weekly, so its daily snapshots repeat a price
for up to 7 days. Each is its own `card_scoring.SOURCE_FAMILIES` family. One
Piece's `optcg` blends the API's per-card sources (tcgplayer, dotgg, ebay,
positional) into one family. The scoring series is the API's own number,
wherever it came from.

**Side effects of `priced_from_catalog` for One Piece:**
- The Grading Calculator and Tracker Management's set import now read One
  Piece from `catalog_cards`, not optcgapi.com.
- Grading guests get the Catalog's One Piece window (the newest 3 booster
  sets); the baked `_guest_visible_one_piece_sets` list is unused.
- The raw quote is labelled "TCGplayer market price" only when the row's
  `price_source` is tcgplayer. Otherwise it's `catalog_optcg`, set directly so
  eBay asking prices can't outrank it.
- Collectr matching now searches all catalog-picker games.

Lorcana and Gundam stay off grading, set import and the scanner. No sealed
prices for any of the three: cards only.

**Verified:** an integration test on a throwaway Postgres 18 covered the real
schema functions, each game priced from its own row (a Lorcana foil
separately), unpriced and stale rows skipped, the 100 h One Piece price
copied, legacy One Piece and Riftbound untouched, idempotent per day, and both
real JustTCG One Piece SELECTs seeing only the legacy card. **Not verified:**
the full app under Python 3.11, the pages in a browser, and the
Grading-Calculator One Piece scan flow.

---

## 2026-11-15 — Catalog search: a name and a number together

Jeffrey asked for "Pikachu 25" and "Monkey.D.Luffy OP11" to work in the
Catalog's search box, and chose **approach B**: split the search into words,
and match number-shaped words as card numbers.

- **Before:** the whole phrase was one piece of text that had to appear in
  the name or in the number, so any name-plus-number search found nothing.
- **Now (`catalog._search_term_clause`):** each word of a search has to match
  the card — its name contains the word, OR its number matches it. Commas
  still mean "either of these searches", and Exclude still negates the lot.
  The one function feeds the card list, the totals, the filter counts, the
  CSV export and the portfolio card picker, and the guest set limit is
  applied on top as before.
- **A number-shaped word is matched as a number, not as loose text**
  (`catalog._number_word`), which is what keeps "Pikachu 25" from also
  returning 125 and 250:
  - Pokemon and Lorcana: the part before the slash, ignoring case and
    leading zeros ("25" = "025" = "25/102"; "TG03" = "tg3"). "25/102" also
    needs the total to agree unless the stored number has none.
  - One Piece and Gundam: "OP11" / "OP-11" / "OP1" means every card numbered
    OP11-xxx (OP01-xxx); "OP11-040" / "op11040" is that number; "P-084" a
    promo; a bare "040" any number ending -040. A pasted print suffix
    (_p1) is ignored. The match is on the card's NUMBER, not its set, so a
    reprint filed under a later set is found.
  - Riftbound and any other word: loose text against the number, as before.
- **No fallback step.** The plan was "if the number reading finds nothing,
  fall back to plain text". Because a word passes when EITHER the name
  contains it or the number matches, that case is already covered in one
  query ("Porygon 2" finds Porygon2; "Blaine's Quiz #1" finds itself), with
  no second query and no extra parameter threaded through the callers.
- **Side effects, accepted:** words can match in any order and need not be
  adjacent; "monkey d luffy" now finds "Monkey.D.Luffy"; a lone "25" in
  Pokemon now means number 25 rather than any number containing 25.
- **"OP11" alone** keeps meaning "every card numbered OP11-xxx", not "the
  OP-11 set" — the set picker covers that.
- **Rejected:** A (words only, loose numbers: "Pikachu 25" returns 125, 250
  too) and C (a stored, indexed search-number column: a schema change on the
  table ava_bot also reads, plus a backfill, for speed nobody has asked for).
  Also rejected: retrying "SWSH039" as plain "39" when nothing matches — it
  would make "Charizard TG03" return card number 3.
- **Speed:** the number comparison is an expression, so it can't use the
  trigram index; it rides on the name word's index when there is one. A
  lone number scans the game's rows, which short searches already did.
- **Not verified:** the SQL has not been run in Postgres (no database on the
  build machine); `tests/test_catalog_search.py` checks the SQL's shape and
  runs 40 queries through the same rules in Python. How Pokemon numbers are
  actually stored ("25", "025", "25/102", promo prefixes) was never seen —
  the rule handles all three plain forms, but a promo stored as "039" will
  not be found by "SWSH039".
## 2026-11-15 — Gundam in the Catalog, from TCGCSV (tcgcsv.com)

Jeffrey asked for a Gundam Card Game tab starting from gcgapi.com, then chose
to check TCGCSV once gcgapi.com's gaps were known. TCGCSV checked out live and
is the **single source**.

- **Rejected: gcgapi.com.** Free, keyless, one file with all 2,205 prints, but
  no prices and no TCGplayer ids at all, and its pictures are links to
  Bandai's site (`www.gundam-gcg.com`), which sends
  `Cross-Origin-Resource-Policy: same-site` — the header that broke the One
  Piece pictures. **Rejected:** gcgapi.com cards joined to TCGCSV prices
  (matching its `_p1`/`_p2` prints to TCGplayer's product names is
  unreliable, and the pictures would still be blocked unless relayed through
  our own server, which was already rejected for One Piece).
- **TCGCSV, checked live 2026-11-15:** a free, keyless daily copy of
  TCGplayer's catalogue. Gundam is category 86: 28 sets with release dates.
  In the three sets sampled (GD06, GD01, promos) every card had a picture
  and a TCGplayer id, and all but 12 promos had a market price.
- **TCGCSV's rules, all followed:** sync at most once a day, read
  `/last-updated.txt` first and pull only when it changed, custom User-Agent,
  100 ms between requests, never call it from a visitor-facing page. A run is
  one small request when nothing changed, about 58 otherwise (set list + two
  per set), 0.25 s apart. **The admin button runs the same check and does not
  override any of this.**
- **User-Agent:** defaults to the neutral `CardCatalogSync/1.0`. TCGCSV asks
  for one that names the application and may block generic ones, so
  `GUNDAM_USER_AGENT` should be set on Railway. Not set by this change.
- **Scope: Catalog only**, like One Piece and Lorcana: `catalog=True,
  tracker=False`. No "+ Track", no sealed tab data (TCGCSV does list sealed
  product in each set; it is skipped for now).
- **One catalog row per TCGplayer product.** Every print (alternate art,
  promo, prize card) is its own product with its own name ("Gundam
  (GD01-001) (LR++)"), stored as given. `card_number` is TCGplayer's Number
  (a reprint keeps its original number, so GD02-129 can sit in set GD06),
  `rarity` its Rarity, `source_id` and `tcgplayer_id` the product id,
  `version` the finish when it isn't Normal ("Holofoil"). Each product had
  exactly one finish in the sample; a second finish would get its own row.
- **Price = TCGplayer's `marketPrice` only.** No fallback to low/mid/high
  asking prices: on rare promos they are far from the market price.
  `price_source` is `tcgplayer`.
- `set_id` is the set code (TCGplayer's abbreviation: GD01, ST01, GCG-PR),
  falling back to the numeric group id. Picker groups: booster packs (GDnn),
  extra boosters (EBnn), starter decks (STnn), promos & other.
- **Guest window:** newest 3 released, stocked booster packs
  (`GUEST_GUNDAM_VISIBLE_SETS`). Fails closed.
- **Images:** `tcgplayer-cdn.tcgplayer.com`, already in the CSP for Pokemon —
  **no CSP change.** Stored as TCGCSV gives them (200 px wide). A sharper
  400 px version exists at the same host and loaded for the one card tried;
  not used because it wasn't checked across sets.
- `catalog.number_sort_key` now treats Gundam numbers like One Piece's
  (reads the number after the set code).
- **Not verified:** nothing here has run against a database or in the app.
  Only the parsing was run, against the three saved sets (602 cards, no
  duplicate ids or identities).

---

## 2026-11-15 — Lorcana in the Catalog, from Lorcast (lorcast.com)

Jeffrey asked for a Lorcana tab starting from lorcana-api.com, then chose
**Lorcast as the single source** once both were checked live.

- **Rejected: lorcana-api.com.** Free and one call, but it has no prices and
  no TCGplayer ids at all, no promos, almost no Enchanted / Epic / Iconic
  cards, and no data change since 2026-08-10 (a set behind). **Rejected:**
  lorcana-api.com cards joined to Lorcast prices (two sources, an untested
  join, and it would still miss the promos and Enchanted cards).
- **Lorcast, checked live 2026-11-15:** no key; 27 sets with real release
  dates, promo and special sets included; every card in the three sets
  sampled had a TCGplayer id and a picture, and nearly all had a price. It
  asks for 50-100 ms between requests and for data to be kept 24h; prices
  change once a day.
- **Scope: Catalog only, like One Piece.** `Game("lorcana", catalog=True)` and
  nothing else: no portfolio or tracker picker, grading, set import or
  scanner. No "+ Track" button.
- **New `Game.tracker` flag (default True), False for Lorcana.** The Card
  Tracker's game pickers listed every game in the registry, so a
  catalog-only game would have appeared there and been priced down the One
  Piece path. `card_tracker.VALID_GAMES` is now the games with `tracker`, so
  the add-a-card routes refuse Lorcana, and the two tracker pickers skip it.
- **Sync (`lorcana.py`, `main._run_lorcana_sync`):** daily, about 28 requests
  (set list + one per set), 0.25 s apart, stops on a 429. Each set is fetched
  at most once per 24h (`LORCANA_SYNC_EVERY_H`, cannot go below 24). "Due" is
  read from `api_cache` (api = `lorcast`), the same table One Piece uses, so
  browsing never calls Lorcast. **The admin button re-reads the set list but
  does not re-fetch a set fetched in the last day** — prices can't have
  changed, and Lorcast asks for the gap. No key, so the sync is on unless
  `LORCANA_SYNC_DISABLED` is set.
- **Normal and foil are separate catalog rows**, told apart by `version` (""
  and "Foil"), each with its own price. The foil row's `source_id` is the
  Lorcast card id + `_f`, because the page keys rows by `source_id`. A card
  with only a foil price (Enchanted, most promos) has just the foil row.
  **Rejected:** one row with both prices in `printing_prices` (Pokemon's way):
  the "Variant prices" toggle and variant filter are Pokemon-only on the page,
  and a foil price kept there can't be sorted or filtered by price.
- `catalog.clear_prices_not_in` (new): after a set is written, rows of that
  set whose id wasn't in the response have their price cleared, so a finish
  that lost its price doesn't keep showing an old one. It does nothing on an
  empty response.
- `card_name` is "Name - Subtitle" ("Ariel - On Human Legs"); `set_id` is
  Lorcast's set code ("1", "14", "P1"); `card_number` is the collector number.
- **Guest window:** newest 3 released, stocked main sets
  (`GUEST_LORCANA_VISIBLE_SETS`); numbered set codes are main sets, lettered
  ones are promos. Fails closed.
- **Images:** `image_uris.digital.normal` on `cards.lorcast.io` only (https,
  checked before storing); that host was added to the CSP `img-src`, nothing
  else changed. Its response carries no header stopping other sites from
  showing it. Not confirmed in a real browser.
- **Open: Ravensburger's Community Code Policy has not been read.** Lorcast
  says it uses the card content under that policy and "is expressly
  prohibited from charging" for access. Whether a guest limit and a paid tier
  on our side conflict with it is undecided.
- **Not verified:** nothing here has run against a database or in the app
  (no FastAPI or Postgres on the build machine). Only the parsing was run,
  against three saved Lorcast sets (216, 242 and 41 cards; no duplicate ids
  or identities).

---

## 2026-11-15 — One Piece in the Catalog, from the OPTCG API (opbindr.com)

Jeffrey chose **approach A: Catalog only.** One Piece gets `catalog=True` and
a weekly sync (`optcg.py`, `main._run_one_piece_sync`). It does NOT get
`priced_from_catalog`: the Card Tracker, set import and Grading Calculator keep
JustTCG / optcgapi.com exactly as before. **Rejected for now:** B (tracker on
catalog prices too) because scoring must never mix two price sources (the
2026-07-27 trap) and existing tracked OP cards would need a cutover; C (live
per-card lookups) because browsing must never trigger a vendor call.

**The API (checked live, not just the README):** `/cards/index` is one ~2.2 MB
request with every card's price and languages, but no set, image or TCGplayer
id. Those come from `/sets/{id}/cards`, one request per set (61 sets). Key in
env `OPTCG_API_KEY`, sent only server-side as `X-API-Key`. The API refuses
browser calls from other sites anyway.

**Request budget, Jeffrey's rules:**
- `/cards/index` (and `/sets`) cached in Postgres (`api_cache`) for **7+ days**.
  `INDEX_TTL_DAYS` can be raised by env but never below 7, and **the admin
  "Update now" button does not bypass it**: it only re-fetches sets.
- Caps **50/min, 1,800/day** (API: 60 / 2,000), env `OPTCG_MAX_PER_MIN` /
  `OPTCG_MAX_PER_DAY`. The daily count is in `api_request_counts`, bumped
  atomically BEFORE each request. If the count can't be written, the request
  isn't sent. Also stops for the UTC day when `X-RateLimit-Remaining-Day` < 200,
  and on any 429 until `Retry-After`.
- A set's cards are re-fetched only when it's new, its `card_count` changes,
  or every 28 days (`OPTCG_SET_REFRESH_DAYS`), tracked in `api_cache`
  `set_card_counts` / `set_fetched_at` (not `refreshed_at`, which the weekly
  price update bumps). Bootstrap is ~63 requests; a normal week is 2.
- **Attribution:** "Powered by OPTCG API" linked to https://opbindr.com at the
  bottom of the Catalog whenever One Piece is selected.

**Data decisions that will look odd:**
- English only: cards whose `langs` lack "en" are skipped (392 today).
- Prints become `version` labels ("Alternate Art", "Alternate Art 2", "Manga
  Art", "Reprint"), numbered over the WHOLE index, English prints only, so a
  label never depends on which sets were fetched. `card_number` is the base id
  (`OP01-120`); `source_id` is the full id (`OP01-120_p1`).
- No release dates exist in the API. Set order is approximated:
  boosters → extra/premium → starters → promos, then `pack_id` descending.
  The guest window is the newest 3 stocked booster sets
  (`GUEST_ONE_PIECE_VISIBLE_SETS`).
- `price_source` is stored as the API gives it (tcgplayer, dotgg, ebay,
  `positional`). `positional` is undocumented; we show it like any other price.
- **Images: always the API's public proxy, `BASE/images/{card id}`
  (`optcg.image_url`), never the `image_url` the API's rows carry.** Those rows
  point at Bandai's `en.onepiece-cardgame.com`, which sends
  `Cross-Origin-Resource-Policy: same-site`. Browsers refuse to show those
  images on our site: confirmed in a browser on 2026-11-15, Bandai's image
  failed and the proxy's loaded. The proxy needs no key (so it spends none of
  our budget), sends `Access-Control-Allow-Origin: *`, caches for a day, and the
  README allows embedding it. 35 of 35 sampled English cards had an image.
  `optcg.repoint_images` rewrites any stored non-proxy URL at the start of
  every sync and on every app start, with no requests. The start-up run was
  added later on 2026-11-15: the sync-only version left pictures broken after
  the deploy because no sync was due, so the rewrite never ran. **Rejected for
  that fix:** pressing the admin sync button (re-fetches every set, spending
  the daily request allowance) and running it in the scheduler ahead of the
  "due" check (3 minutes late after a restart, same result otherwise). The CSP `img-src` lists only the proxy host, not
  Bandai's. **Rejected:** proxying images through our own server (our bandwidth,
  no gain over a public proxy that allows any site), and keeping Bandai's URLs
  with a fallback (they fail for nearly every card). Not used yet: set box art
  (`/images/set/{id}?kind=box`); the catalog shows no set images.

**New `Game.catalog_picker` flag:** "cards a portfolio / Tracker Management
can add from the catalog". Pokemon and Riftbound are True, One Piece False, so
turning on One Piece's catalog didn't silently add it to the Portfolios picker,
Tracker Management's add-a-card dropdown or Collectr matching (an OP card added
that way would never price). `/api/portfolios/resolve-card` refuses One Piece
in plain English. The Catalog's "+ Track" button is hidden for One Piece:
a catalog row would merge alt arts into one tracked card.

**New dashboard-owned tables:** `api_request_counts`, `api_cache`. ava_bot
never reads them.

**Verified:** pure-function tests against saved live responses, and an
integration test that ran main.py's real sync code on a throwaway Postgres 18
with a fake API. It covered bootstrap = 63 requests, a second run = 0, force
= sets only, 6.9 vs 7.0 days, a changed set re-fetched alone, the index
price overwriting a stale price, the guest window and the daily cap.
**Not verified:** the full app under Python 3.11 (not installed locally), the
page in a browser, and a live sync against the real API (6 live requests spent
probing on 2026-11-15).

---

## 2026-10-31 — Catalog search indexes (pg_trgm) now created at startup

Follows the entry below. `catalog.ensure_catalog_search_indexes()` runs at
startup as its OWN step (not in CATALOG_SCHEMA): `CREATE EXTENSION IF NOT
EXISTS pg_trgm`, then GIN trigram indexes `idx_catalog_cards_name_trgm` and
`idx_catalog_cards_number_trgm`. It never raises: if pg_trgm is unavailable or
refused, it logs a warning and search runs unindexed, as before. It also
warns about an INVALID leftover index (an interrupted
`CREATE INDEX CONCURRENTLY`), which `IF NOT EXISTS` would otherwise skip
forever.

**Plain CREATE INDEX at startup, not CONCURRENTLY:** seconds on this table,
and a failed CONCURRENTLY build leaves an invalid index. It blocks writes to
catalog_cards (never reads) while it builds. Creating them by hand in pgAdmin
first, with CONCURRENTLY and the same names, makes the startup step a no-op.

**Shared DB note:** `CREATE EXTENSION` is database-wide. pg_trgm only adds
functions/operators and is a "trusted" extension (Postgres 13+), so it can't
affect ava_bot. The indexes are on catalog_cards, which only this app writes.

**Not verified:** the success path. The local test Postgres has no pg_trgm,
so only the refused path, the invalid-index warning and SQL syntax were
tested; the live result is confirmed with EXPLAIN in pgAdmin.

---

## 2026-10-31 — Catalog: faster live search, Tally drawer, Trade calculator

**Search: 6 sequential queries -> 2 concurrent.** `query_cards` ran the page,
the total and four facet counts one after another, each a full round trip —
and the database is now on another host (app on Render, DB on Railway). The
total and facets are folded into ONE statement (`_one_statement`: each part a
scalar subquery, placeholders shifted by `_renumber`, facet rows returned via
`json_agg`), run alongside the page query on a second pooled connection. Same
SQL, same results: verified identical on 54 filter combinations against a
real Postgres with ~58k synthetic cards. 2 connections per search (pool max
is 10). **The facet rule (each facet ignores its own filter) is unchanged.**

**The remaining cost is the search itself:** every part does
`ILIKE '%term%'` on name and number, a full scan (~70-120 ms each on 58k rows
locally). The fix is a pg_trgm GIN index on `card_name` and `card_number`.
Not added in code yet: pg_trgm wasn't available to test against locally.
If it's created by hand in pgAdmin, add it to the schema afterwards — in its
own guarded step, NOT inside CATALOG_SCHEMA, whose DDL loop has no
per-statement error handling (see the 2026-08-03 incident).

**Page: cancel stale searches.** Each keystroke's request aborts the one
still in flight (AbortController), and a response is ignored if a newer one
started, so "pik" can't overwrite "pikachu". Results stay on screen (dimmed
only if a reload takes >150 ms) instead of flashing "Loading…". Search box
debounce 150 ms (was 250), Enter searches immediately.

**Quick tally is now a drawer,** closed on every page load, opened from a
"Tally · N · $X" button in the tab row. Its old open/closed sessionStorage
key is gone.

**Trade calculator** (third catalog tab, members only — guests get no tab,
no buttons): "+ Trade" on Singles grid/list and Sealed rows asks "your side"
or "their side". localStorage key `catalogTrade` — on this device, never sent
to the server. Values are market-price SNAPSHOTS from when added (like the
tally), editable per line; a card with several printings can switch printing.
Summary: each side's total, the difference, and % measured against your
side. **Rejected for now:** server-saved/shareable trades (new table + API)
and live re-pricing (needs a price-by-ids endpoint).

---

## 2026-10-27 — Security dependency updates: Starlette 1.x, FastAPI 0.162, Pillow 13

**Decided:** patched every dependency with a known advisory (pip-audit: 95
entries -> 0). Pillow 11.2.1 -> 13.0.0, Starlette 0.37.2 -> 1.10.0 (which
forces FastAPI 0.111.0 -> 0.162.0), Jinja2 3.1.4 -> 3.1.6, python-dotenv
1.0.1 -> 1.2.4. Everything else stays pinned where it was: no advisories, and
smaller is safer. There is no Node or PHP in this repo or in ava_bot (no
package.json/composer.json/.php), and the two CDN scripts (Chart.js 4.4.1,
vis-network 9.1.9) have no OSV advisories. ava_bot's requirements audit clean.

**Starlette 1.x removed `TemplateResponse(name, {"request": request})`.** Every
page 500'd until all 28 calls passed `request` first. Always use
`templates.TemplateResponse(request, "page.html", {...})`. The new form also
works on old Starlette, so the change was safe on its own.

**Python must stay >= 3.11.** Pillow 13 and Starlette >= 1.8 require it; the
Dockerfile's `python:3.11-slim` satisfies that. Don't downgrade the image.

**FastAPI no longer pulls in python-multipart.** The app never parses forms
(uploads arrive as base64 JSON), so it is simply gone. If a route ever adds
`Form`/`UploadFile`/`request.form()`, add `python-multipart` explicitly.

**Uploads: Pillow now only decodes JPEG/PNG/GIF/WEBP** (`_PILLOW_FORMATS` in
`_compress_card_image`). The `ALLOWED_MEDIA_TYPES` check reads the sender's own
data-URL label, so a file labelled JPEG could still reach Pillow's PSD/TIFF/FPX
decoders, which is where most of the Pillow CVEs live. Anything else is now a
400 "Unsupported image type", and the scan route lets that through instead of
reporting it as an AI-service failure.

**Verified against the real app** (fake DB + faked Discord login, Python
3.11): all 69 GET routes behave identically old vs new; security headers,
CSRF, cookie flags, static files and 404 unchanged; 12 rendered pages
byte-identical; rate limiter, JSON writes, Texas regional access (65 checks)
and image handling pass; uvicorn boots and serves with the Dockerfile's flags.
**Not verified:** a live Postgres, real Discord/Stripe/Anthropic calls.

---

## 2026-10-10 — Regional viewers: Texas roles see the dashboard, map and status for TX only

**Decided:** holders of the Texas, Houston, Austin and Dallas roles who are
NOT members can use `/`, `/map` and `/status`, limited to `TX`, with the
restock lookback of the Active role (`ACTIVE_ROLE_ID`, default
1493352786761613443, via `LOOKBACK_ROLE_WEEKS`). Mapping is
`REGION_ACCESS_ROLES` (`role_id:REGION`, `|` for several), defaulting to those
four roles -> TX, so another state is a Railway edit.

**They stay `is_demo()` sessions — the design is fail-closed.** Only the
three pages and their six APIs (`/api/regions`, `/api/restocks`,
`/api/locations`, `/api/map`, `/api/preferences` GET/POST, `/api/status`)
use the new `get_dashboard_user`; each must limit itself with
`allowed_regions()` / `check_region()`. Every other member page and API still
refuses them. **Rejected:** making them members with a region filter on top —
that opens every member page unless each is individually blocked. **Never
switch another endpoint to `get_dashboard_user` without adding the region
limit to it.**

**The filter is server-side because `/api/restocks` returns every region and
the page filters by state.** For regional viewers it's an inner join with
`l.state = ANY(...)`, so restocks not matched to a store (which the page
labels VA) are excluded. Their joins never match by a store name two
locations share, even before ava_bot's `location_id` exists (Arlington VA vs
Arlington TX). Members' queries are unchanged.

**Precedence:** member (or admin) beats a Texas role; the deny list beats
both. `session["regions"]` is cleared at every login, so access ends at the
next login after the role is removed — the same session-lifetime caveat as
every other role check here.

**Not verified:** never run against live Postgres or real Discord. Covered
by an end-to-end test of the real app (faked login, recording fake DB, real
sessions/CSRF): 65 checks across the TX viewer, a member with a TX role, a
plain non-member, a deny-listed TX holder, and every SQL variant parsed as
Postgres with and without `location_id`.

---

## 2026-10-05 — Dashboard/map state buttons: fixed list, no "Other"

**Decided:** the state buttons on the dashboard (`index.html`) and store map
(`map.html`) are exactly VA, DC, MD, PA, FL, IL, TX, from `STATE_GROUPS` in
each template. VA holds `VA` (NOVA), `CVA`, `TW` and `WVA` (Western VA); MD
holds `Charm`, `CMD`, `SEMD`, `WMD`; the rest are one region each. This mirrors
ava_bot's `AREAS` -> `REGIONS` -> state map in `constants.py`.

**The "Other" fallback was removed.** It used to collect any region code not
in `STATE_GROUPS`, which is why PA/TX/FL/IL showed up as "Other". PA wasn't in
the requested list but was kept, by the maintainer's call: the bot runs PA as
a live state, and without "Other" its locations would have had no button.

**Consequence: a new state is a two-file edit here.** When the bot adds an
area, add its code to `STATE_LABELS` in main.py (or the API rejects it) and to
`STATE_GROUPS` in BOTH `index.html` and `map.html`, or it has no button. A
code outside `STATE_GROUPS` is hidden on purpose, never bucketed.

---

## 2026-09-29 — Auto-delete rules editor (`/auto-delete-rules`): dashboard writes rows, bot owns the table

**Decided:** a mod-only page to manage For Sale auto-delete rules, under Admin
Tools. It reads/writes `forum_auto_delete_rules`, which **`ava_bot` creates,
migrates and enforces** — this repo never issues CREATE/ALTER for it (the
hand-off spec was explicit: two apps altering one table drift apart). If the
table isn't there yet the API returns a plain-English 503 instead of a stack
trace. Built from the bot-side hand-off spec (artifact linked in the PR).
Not yet run against a real database — see "Not verified" below.

**Gate is `require_server_mod` (admins + `MOD_ROLE_IDS`), not the wider
`all_mods` group.** Same door as Tracker Management. A rule silently deletes
members' listings, so it belongs behind the narrower mod gate; role managers
who can see the invite network can't use it. The nav link is shown only when
`session["mod"]` is set (admins carry that flag too), so a role manager never
sees a link that would 403.

**Tag list is an env-overridable constant, not read from Discord.** The
forum's tags live only in the bot's code, and this app has no Discord bot
token. `DEFAULT_TAGS` (the 8 the spec lists) with an `AUTO_DELETE_TAGS`
override — the same pattern as `MONITOR_CHANNELS`. **Rejected:** free-text
tags (one misspelling and a rule quietly matches nothing) and adding a bot
token here just for this. If the forum gains a tag, it's a Railway edit here.

**Times are typed and read as Eastern on the server, stored UTC.** The browser
sends wall-clock strings and `parse_eastern()` applies `America/New_York`, so
the stored instant never depends on the mod's own timezone. Default end is
11:59 PM: sellers are told the end time is when they can relist, and the live
rules end at 5:49 PM, so someone told "October 16" who posts that morning
gets removed again.

**Validation refuses what the bot would silently skip** (group with no
"must contain" word, blank term, unknown/blank tag, end <= start). The
softer cases are warnings the mod confirms: very short words, a redundant
group, an end time already past. Redundancy is checked more strictly than the
spec's wording: group B is redundant only if its "all" words include A's *and*
it excludes at least everything A excludes — otherwise a `30th` group with
`none: [birthday]` would wrongly flag a `30th`+`ditto` group that still
catches "30th ditto birthday".

**Old `keyword` rows show as one group and convert on save.** Saving writes
`conditions` and leaves `keyword` and `created_by` alone (the bot only reads
`keyword` when `conditions` is empty).

**End now vs Delete.** End now only applies to a rule that's live right now
(setting end to "now" on a scheduled one would land before its start) and keeps
history; Delete removes the row. Neither restores posts already removed, and
the page says so.

**Not verified:** never run against live Postgres or the real bot. Exercised
with a mock server that reuses the real `validate()`/`rule_json()` and the
page's own JS (31 checks on the matcher, sentence, Eastern conversion and
warnings), plus a browser pass at desktop and phone width in light and dark.
Column names come from the hand-off spec, not a live `pg_dump`. The
`data-system.md` contract in the vault doesn't list this table yet.

---

## 2026-08-04 — Catalog: grid view with card images, from PPT's own image URLs

**Decided:** `/catalog` gets a list/grid toggle. Grid tiles show the card
image, pulled from `catalog_cards.image_url`, which is populated from the
`imageCdnUrl*` fields PokemonPriceTracker already returns on every `/cards`
row — the same "already in a payload we're billed for" trick as `raw_price`.

**Those URLs point at `tcgplayer-cdn.tcgplayer.com`, and that was a real
decision, not an oversight.** I checked TCGplayer's Terms of Service and API
Terms first: the API Terms forbid "copy, reproduce, distribute, republish,
download, **display**… any part of the Site" without API access, and
separately forbid obtaining Site content "from a third-party." On a plain
reading that covers hotlinking their CDN. **The maintainer's call was to
proceed on the basis that the PPT API is a paid product and these URLs are a
documented field of it** — a defensible position, and materially different
from the alternative I had been considering (reverse-engineering TCGplayer's
URL pattern from `tcgplayer_id`). If TCGplayer ever objects or changes the
scheme, the fix is a re-stock, because we store PPT's field rather than
constructing the URL. **Do not "optimise" this into building URLs from
tcgplayer_id** — that would forfeit both that fallback and the rationale.

**`_ppt_image_url()` validates before storing.** https only, hostname must be
in `PPT_IMAGE_HOSTS`, credentials rejected outright. Parsed with `urlsplit`,
not string-sliced: a hand-rolled `split("@")` reads
`https://tcgplayer-cdn…@evil.com/x` backwards and accepts the wrong host.
This value is written to the DB and later rendered as an `<img src>` for
every visitor, so a surprise value in the vendor feed must not be able to put
an arbitrary origin into the page. Ten forms are covered by tests.
**`PPT_IMAGE_HOSTS` and the CSP `img-src` entry must change together.**

**`image_url` is COALESCEd on conflict, not overwritten.** A later response
that omits the image must not blank one already stored — only a real URL
replaces a real URL. Rows cached before this ship NULL and show a "No image
yet" placeholder until their set is re-stocked or refreshed; a missing image
is obvious, a wrong one isn't.

**Grid mode hides only the column-label row and `<tbody>`, keeping the table
in the DOM.** The filter controls live in the table's `<thead>` — moving them
would mean maintaining a second copy for this view, and hiding the whole
table would silently strip every filter on switching views. Verified filters
stay usable, and that filtering while in grid mode re-renders tiles.

**Fixed 5:7 aspect box + `loading="lazy"`.** Without the reserved box a
lazy-loaded grid reflows continuously while scrolling. Note for future
browser testing: **lazy images never load in the preview pane** because it
doesn't composite, so the intersection observer never fires — that is a
harness artifact, not a bug. Confirmed by flipping 8 tiles to `eager` and
watching all 8 load at 288x400.

**Not verified:** never run against live Postgres, and no card in the DB has
an image yet — existing rows need a re-stock/refresh to populate. Japanese
image coverage is unknown until JP sets are stocked.

---

## 2026-08-03 — Incident: the flagged constraint-rename risk actually hit

The live-DB risk called out in the 2026-08-02 "language column" entry below
materialized in production: `ensure_card_tracker_schema` started throwing
`DuplicateTableError` on every call after the first. Root cause was more
specific than "wrong constraint name" — the DO block's exception handler
caught `duplicate_object` (42710), but a duplicate **constraint name**
surfaces as `duplicate_table` (42P07), because a UNIQUE constraint's backing
index is itself a relation. Caught the wrong SQLSTATE class entirely.

**Real consequence, not just log noise:** `ensure_card_tracker_schema`'s DDL
loop has no per-statement try/except, so the exception aborted the whole
loop. Everything positioned after the constraint swap in
`CARD_TRACKER_SCHEMA` — `user_tracked_cards`, and `card_tracker_prefs`
(added in the *same* deploy that already had this bug live) — silently
never got created. And because this ran through `/api/card-tracker/refresh`
(the manual button + the 11pm scheduler) *before* `sync_watchlist`/
`run_ppt_ingest`/`run_ingest`/`run_scoring`, every one of those was skipped
too. `run_ingest` (One Piece pricing) has no other caller, so One Piece
prices were likely stale for as long as this was live. Pokemon pricing was
fine — the 3-hourly sweep calls `run_ppt_ingest` directly, bypassing
`/refresh` entirely.

**Fixed**: catch both `duplicate_object` and `duplicate_table`, and moved
the constraint swap to the END of `CARD_TRACKER_SCHEMA` — so this exact
failure mode can only ever block itself now, never the tables everything
else depends on. Self-healing on the next run, no manual migration needed
(`card_tracker_prefs` finally gets created the moment this deploys, since
it's now ordered before the risky statement).

**Lesson for next time a constraint gets renamed by guessed name**: don't
assume the exception class from first principles — a "duplicate X" error's
SQLSTATE depends on what kind of database object X's *backing structure*
actually is, not what you called it in the DDL. When in doubt, put the
risky statement last in a DDL list, not first.

## 2026-08-02 — Card tracker: tracked_cards gets a language column

**Decided:** `tracked_cards` now has `language TEXT NOT NULL DEFAULT 'english'`,
and its uniqueness widened from `(game, name, set_name, card_number)` to
include `language`. Driven by the portfolio search labeling English/Japanese
cards (catalog_cards already distinguishes them as separate PPT products) —
without this, adding a Japanese printing with the same name/set/number as an
already-tracked English one would have silently linked to the wrong card's
price history.

**Live-DB risk, flagged rather than hidden:** widening the constraint means
dropping the old one first, and the drop targets a **guessed** constraint
name (`tracked_cards_game_name_set_name_card_number_key`, Postgres's default
auto-naming for an unnamed inline `UNIQUE(...)` — never verified against the
actual production DB, since this session had no DB credentials to check
with). If the guess is wrong, the fix fails LOUD, not silent: every insert
into `tracked_cards` would start throwing "no unique constraint matches ON
CONFLICT" until someone finds and drops the real constraint by hand.
**If cards stop saving after this deploys, check `pg_constraint` for
`tracked_cards`'s actual unique constraint name first** — that's the likely
cause.

**Language now threaded through the whole pricing pipeline**, not just
search/add — `resolve_tcgplayer_ids`'s catalog match, `run_ppt_ingest`'s
nightly price fetch and search fallback, and both backdate paths all pass
`language` now. Skipping this would have meant a Japanese card saves fine
but silently never prices correctly (defaults to English at the PPT call).

## 2026-08-02 — Card tracker: opened to all paid members, one portfolio each

**Decided:** The card tracker moved from a single admin-only shared list to
per-member portfolios. Access is now gated by `get_current_user` (the same
dependency that splits the real dashboard from `/sample`) instead of
`require_admin` — any member with the paid premium role gets in, not just
`ADMIN_USER_IDS`. Each member can track up to `MAX_USER_PORTFOLIO_CARDS`
(100) cards of their own, added/removed via new
`/api/card-tracker/portfolio/*` routes.

**Data model — shared catalog, per-user membership, NOT per-user data.**
`tracked_cards`/`price_snapshots`/`card_scores` stay exactly as they were: one
row per card, shared by everyone. A new join table, `user_tracked_cards
(user_id, card_id)`, is the only per-member data. If two members track the
same Charizard, PPT is billed once a day, not twice — this was the deciding
factor over giving each member fully separate rows, given how tightly this
codebase already guards the shared PPT/JustTCG credit budget (see
`card_tracker.py`'s module docstring).

**Rejected: wiping existing data.** The initial ask was "clear out
everything," but on confirmation the actual want was to keep it — all
cards tracked before this change were linked to Discord user
`96718322170597376`'s new portfolio via a one-time migration insert (run by
hand against the live DB, deliberately NOT baked into the app's idempotent
startup schema — a specific Discord user ID has no business running on every
future deploy).

**Two queries now filter to `EXISTS (SELECT 1 FROM user_tracked_cards ...)`**
(`_MISSING_TODAY_SQL`, `_COVERAGE_SQL`, and the free-resolve query in
`resolve_tcgplayer_ids`, all in `card_tracker.py`) — a catalog row nobody
actually tracks (an old `watchlist.py` seed, or the last member who dropped
it) stops costing a credit every day. This is new: before per-user
portfolios existed, every row in `tracked_cards` was implicitly "wanted" by
whoever curated the admin list.

**`MAX_TRACKED_CARDS` raised 400 → 3000.** Sized against the PPT **API plan**
(20,000 credits/day) specifically — steady-state cost is ~1 credit/card/day,
so 3,000 cards is ~15% of the daily budget, leaving room for the catalog
backfill and grading calculator sharing the same PPT key. **If the PPT plan
ever changes, re-check this number** — it's not a generic default, it's
sized to this specific account's tier.

**Admin-only tools stay admin-only, not opened to members**: rematch,
reset-history, manual Backdate (30/60/180d), and bulk "Import a set" all
still require `ADMIN_USER_IDS`, now living behind a "Full Catalog" view
toggle admins can switch to (default view for everyone, including admins, is
"My Portfolio"). Deliberate: keeps every PPT/JustTCG-credit-spending trigger
in a small trusted group even as the member base — and therefore aggregate
portfolio size — grows. A member's own "Add a card" (free catalog search) is
the only way a regular member's action can spend credits, and only when the
card is genuinely new to the whole shared catalog — auto-backdated the same
way any first-time-resolved card already is (see the auto-backdate entry
directly below).

## 2026-08-02 — Card tracker: new cards auto-backdate 180 days on first resolve

**Decided:** The moment a tracked Pokemon card gets a `tcgplayer_id` for the
first time (free catalog match in `resolve_tcgplayer_ids`, or the paid-search
fallback in `run_ppt_ingest`), it now also gets an automatic 180-day PPT
`includeHistory` pull — the same call the manual admin "Backdate" button
makes, just automatic and unconditional. Reasoning: a brand-new card's graph
used to be a single flat point until someone remembered to click Backdate;
this makes every new card useful immediately.

**Cost is real and NOT gated by a confirm dialog**, unlike the manual
action: +2 PPT credits per newly-resolved card, no admin sign-off. Capped at
`AUTO_BACKDATE_RUN_CAP` (25) per ingest run, shared across both resolve
paths — importing/adding a whole set at once can't burn the day's credit
budget in one sweep. Cards beyond the cap still get today's live price
normally; they just don't get history until the next sweep's cap resets, or
a manual backdate.

**Shared helper**: `_backdate_one_card` (fetch + idempotent insert for one
card) backs both the manual `run_ppt_backdate` and the automatic
`auto_backdate_new_card` — same PPT call, same day-skip logic, so the two
paths can't drift apart.

## 2026-07-30 — Catalog: Japanese sets, as a multi-select alongside English

**Decided:** The catalog browses English and/or Japanese, via two independent
checkboxes (English ticked by default). Both can be on at once — they are
separate datasets shown together, not a display toggle, because PPT prices
the two printings as different products (`price_sources.CardRef.key()`
already includes language for exactly this reason).

**The DB needed nothing.** `catalog_cards` has had `language` in its unique
index and every query since it was built; it was simply never exposed. The
work was making `language` a LIST end-to-end rather than a single string.

**Three traps, all closed and tested:**

1. **An empty or unknown language must never become "no language filter"** —
   that would silently merge both printings into one list.
   `catalog._norm_languages()` always returns a non-empty allow-listed list,
   and the WHERE clause is always `language = ANY(...)`, so the single- and
   multi-language cases take one code path.
2. **Facets group by `(set_id, language)`, not `set_id` alone.** A set id
   present in both languages would otherwise collapse into one row with a
   summed count — two genuinely different products merged. Verified against a
   fixture where `SV: 151` exists in both.
3. **The frontend still keys the set filter on `set_id` alone**, so the two
   facet rows are merged back into ONE picker option (counts summed, EN/JP
   badge only when a set is single-language). Left split, they'd render as
   duplicate-looking entries that both toggle the same filter. Selecting that
   option correctly returns both printings — which is what "that set" means
   when both languages are ticked.

**Language is a SCOPE, not a facet.** The "a facet never applies its own
filter" rule still holds for set/rarity, but language applies to *both* facet
queries — it selects the dataset rather than filtering within it.

**Unticking the last language is refused** rather than showing an empty
catalog. The server would fall back to English anyway, so an empty selection
would make the UI lie about what it's showing.

**Stocking is per-language and deliberately separate from browsing.** The
admin panel has its own language dropdown; "stock the Japanese sets I'm
missing" is a different question from "show me Japanese cards". Stocked-ness
is per `(set_id, language)` — a set stocked in English says nothing about its
Japanese printing. The bulk backfill buttons and the in-process
`_catalog_known_empty` / `_catalog_refreshed_sets` trackers are all
language-keyed for the same reason: one language's misses must not suppress
the other's retries.

**The startup seed stays English-only** (`CATALOG_SEED_LANGUAGES`, default
`english`). It runs unattended on every deploy and seeding a language costs
real credits, so Japanese is stocked deliberately from the admin panel; set
the env var to `english,japanese` to opt in.

**The nightly price sweep DOES cover both**, because a stocked Japanese set
whose prices never refresh would go stale forever. They share the one daily
credit budget — the existing reserve/stop guard bounds total spend, so this
spreads the budget rather than doubling it.

### Found while testing — pre-existing, NOT from this change

Three suites were already failing on `main` before this work (confirmed by
stashing). Fixtures repaired; one is a real open question:

- **`trainer_kits` is now an unreachable era group.** Commit `e008919`
  ("fix era grouping for dash- and space-separated set names") added bare-space
  release-code matching for names like `XY Base Set` — which also catches
  *every* real Trainer Kit name, since they all begin with an era code.
  `XY Trainer Kit: Sylveon & Noivern` → `xy`, `EX Trainer Kit Latias` → `ex`,
  and so on for BW/HGSS/SM/DP. Only the bare string `Trainer Kit` still
  reaches the group. Recorded current behaviour in the test rather than
  silently "fixing" either side — **decide whether Trainer Kits should group
  by era (then drop the dead group from `ERA_ORDER`) or stay standalone
  (then the keyword rule needs to run before the prefix match).**
- `fetch_ppt_card_prices` gained a third return value (`daily_remaining`);
  a test stub still returned two.
- Templates now read `request.session` directly (the inventory nav gate), so
  a fixture passing `request={}` no longer renders.

---

## 2026-07-30 — Inventory: sports-card pick tool, admin-only, unrelated to restocks

**Decided:** `/inventory` — a standalone sports-card inventory / eBay pick
tool for one seller (a friend of the maintainer's), built as a page on this
dashboard for deploy convenience. `inventory.py` + `inv_*` tables. **Unrelated
to the restock-tracking data this app otherwise reads** — no join, no shared
meaning, just sharing this app's DB and Discord auth because it's convenient.
Admin-only (`require_admin`), like the card tracker — this is single-seller
tooling, not a member-facing feature, so it does NOT follow the newer
guest-open pattern `/catalog` and `/grading-calculator` use.

**Core design (from the requester's own spec, not derived here): SKU-as-
address.** eBay's Custom Label (SKU) field rides along on the sold order and
packing slip for free. Make the SKU the storage bin code, and the pick
location arrives with the sale — no lookup, no sync, no DB hit at pick time.
Bin-level addressing, not slot-level: a bin holds ~25 cards with no internal
order, so pulling one doesn't require renumbering the rest. A bin's SKU is
therefore **shared by every card in it** — deliberate, not a bug; eBay's
Custom Label has no uniqueness requirement.

**Bin occupancy is COMPUTED, never a stored counter.**
`COUNT(cards WHERE bin_id = X AND status IN ('available','listed','sold'))`.
That's what makes "free the bin slot on `picked`, not on `sold`" free: a
status change is what the COUNT sees, with nothing to keep in sync and no way
for a counter to drift from the cards table. Verified directly: 2 cards
marked `sold` still occupy their bin (occupied=2); marking one `picked` drops
it to 1 with no other write.

**Status transitions are enforced in code, not a DB CHECK constraint** —
`inventory.validate_transition()` / `_TRANSITIONS` — specifically so a
rejected move gets an actionable message ("can't move available -> picked;
allowed: listed, sold, at_grader, on_consignment") instead of a generic
constraint failure. `shipped` is terminal; `sold`→`picked`→`shipped` cannot be
skipped; `returned` re-enters only via `available` ("restow as new" — no
attempt to reconstruct the old address).

**Fill pointer is sequential-fill per zone, auto-creating a bin when the zone
is full.** `assign_bin()`: lowest-seq active bin under capacity wins; if none,
create the next bin in sequence at the default capacity. Verified: fills
bin 1 to capacity before touching bin 2; once every bin in a zone is full,
creates a new one; two zones (`STD`, `PREM`) fill completely independently.
Zones seeded once at startup (`DEFAULT_ZONES`) and never overwritten on
redeploy, so a seller who renames a zone later isn't silently reverted.

**NOT built, and nothing here fakes it:** eBay OAuth + Sell Inventory API
sync, photo intake through a vision model, checklist-database resolution
(year+set+number → canonical fields), Fulfillment API polling for the pick
queue. Intake is manual entry. `needs_location` and `cant_find` are real
flags with working queries and UI, but nothing populates `needs_location`
yet — that's the seam an eBay poller would write into, per the design notes
("listings created outside the tool ... drop anything without a valid
location SKU into a Needs Location inbox").

**Every status change is logged to `inv_events`, append-only.** An audit
trail for "where did this go" is cheap to write now and expensive to
reconstruct later if skipped.

**Not yet verified:** never run against live Postgres. The transition table
and the fill-pointer are unit-tested against a fake pool (12 legal + 6 illegal
transition cases; 6 fill-pointer scenarios including the sold/picked
occupancy behavior); the routes and real asyncpg queries are not.

**2026-07-30, same day:** opened `/inventory` to a second Discord role
(`INVENTORY_ROLE_IDS`, default `1528530585960710338`) without widening
`require_admin`. New `require_inventory_access()` gate, separate from
`require_admin`, checking a session flag (`inventory_access`) set at login
alongside the existing `mod` / `all_mods` flags — same pattern, own role set.
**Deliberately not reusing or extending `require_admin`**: that function
gates the card tracker too, and this role must open only the pick tool.
Verified the two gates diverge correctly for a non-admin holder of the role
(opens `require_inventory_access`, `require_admin` still False) before
wiring all 7 inventory API routes plus the page route to the new gate.

**Nav link added to the 11 templates carrying the real Nexus Playground
dropdown**, gated on `request.session.get('inventory_access', False)` read
directly in Jinja rather than a new per-route context variable — `request`
is already passed to every `TemplateResponse`, and the flag already covers
admins (`role OR is_admin_user`, set once at login), so one condition serves
both cases. Deliberately reading the session in the template instead of
touching 16 route handlers' context dicts individually, given how much of
`main.py` has changed outside this session — a template-only diff was the
safer edit. **Skipped `sample*.html`, `guest_home.html`, `landing.html`** on
purpose: those are demo/anonymous surfaces that never go through the real
Discord role flow, and they already omit the Tracker link for the same
reason — Inventory follows that existing precedent rather than setting a new
one. Verified against real `request.session`-shaped objects in three states
(flag True, flag False, key absent entirely) that the link shows only when
access is actually granted and never raises on a missing key.

---

## 2026-07-27 — Card tracker: Pokémon prices move to PPT, resolved free off the catalog

**Decided:** The nightly ingest is split by game. **Pokémon** prices come from
PokemonPriceTracker (`run_ppt_ingest`); **One Piece** stays on JustTCG
(`run_ingest`, now filtered to `game = 'one_piece'`). One raw-price snapshot
per card per day, into `price_snapshots` as before.

**Resolution is now free, and that's the main win.** `catalog_cards` already
holds `tcgplayer_id` for every card in a stocked set, so `resolve_tcgplayer_ids`
matches tracked cards against **local rows** — replacing JustTCG's
search-per-card pass, which was the ingest's most expensive step (55-call
budget, paced at 10/min) *and* its main source of wrong matches. Pricing is
then pinned by `tcgPlayerId`, so there is no name/set matching at request time
at all. `fetch_ppt_card_prices` deliberately omits `includeEbay`: that flag
bills a second credit per card for graded data the tracker doesn't store, so
this is 1 credit per card.

**Side effect worth knowing:** One Piece now has the entire JustTCG budget to
itself instead of competing with several hundred Pokémon cards.

**THE TRAP — scoring must never span two sources.** `card_scoring` computes
momentum from `price_mid`. JustTCG's "mid" and PPT's "market" are different
estimators of the same thing, so a naive switch makes momentum report the
change of ruler as a price move. Measured on synthetic data: **31.0% vs 0.77%**
for the same card. `card_scoring.select_scoring_series()` groups snapshots by
source family and scores only one — preferring the newest family once it has
≥2 points, falling back to the largest otherwise. `justtcg` and
`justtcg-history` are one family (same estimator); `pokemonpricetracker` is
its own. Old snapshots stay in the DB and still draw on the graph; they just
don't feed momentum. **If you add a third price source, add it to
`SOURCE_FAMILIES` or momentum will silently break again.**

**Unresolvable Pokémon cards get no price, deliberately.** A card whose set
isn't stocked yet is reported, not fetched from JustTCG as a fallback — that
fallback is exactly what would mix two estimators into one series. The fix is
to stock its set on `/catalog`, after which it resolves on the next run.

**`match_catalog_row` refuses to guess.** A *disagreeing* card number is
disqualifying, not merely lower-scoring: a set holds several printings of the
same name, and picking the wrong one would track the wrong card's price for
months without any visible symptom. Ambiguous matches return None.

**Budget:** `TRACKER_PPT_RUN_CAP` (default 150) bounds credits per run, and a
429 backs off then stops cleanly, same rule as the catalog backfill. PPT's
budget is shared with the catalog and the grading calculator and **has already
been seen 429ing**, so this takes a bounded slice rather than assuming it's
free. Watch `ppt_credits` in the refresh summary.

**Guarantee: one price per Pokémon card per UTC day.** `run_ppt_ingest` is
**gap-filling, not a scheduled batch** — it prices only cards with no snapshot
for the current UTC day, and a sweep runs every 3h
(`TRACKER_SWEEP_INTERVAL_S`) plus shortly after boot.

**Idempotence is what makes this affordable, and it is the property to
preserve.** A card already priced today is skipped, so eight passes a day cost
the same credits as one — which is why the sweep can recover from a restart,
a mid-run 429, or a transient per-card error within hours instead of never.
Anything that makes a run re-price already-covered cards silently multiplies
the daily spend by the sweep count.

**Ordering is neediest-first** (`last_priced ASC NULLS FIRST`). The first
version used `ORDER BY id LIMIT n`, which re-priced the same first N every
night and would never have reached cards beyond the cap at all — a silent
permanent gap once the list exceeded 150. UTC is the day boundary, matching
the JustTCG history backfill's existing dedupe, so the two can't disagree
about what "today" is.

**Resolution never leaves a card stranded:** catalog first (free), then a
one-time PPT search (`resolve_ppt_tcgplayer_id`, ~5 credits, capped at
`TRACKER_PPT_RESOLVE_CAP` per run) for cards whose set isn't stocked. Reuses
`_ppt_pick_card` rather than a second matcher.

**What can still break the guarantee, and it's arithmetic:** if tracked cards
exceed PPT's daily credit allowance, no scheduling fixes it. Coverage is
therefore reported as a number (`priced_today` / `tracked_total` /
`missing_today`) in the refresh summary and on the tracker page — a shortfall
must be visible, not a silent hole in the history.

**Pokémon has NO history backfill.** JustTCG returns price history so a missed
One Piece day self-heals; `fetch_ppt_card_prices` returns current price only.
A Pokémon day missed entirely is permanently lost — which is precisely why the
sweep exists rather than a single nightly run.

**Unverified:** never run against the live DB or a real PPT key. The matcher
and the series selector are unit-tested; the ingest path is not.

---

## 2026-07-26 — Card catalog: local cache filled free off the grading calculator

**Decided:** New `/catalog` page — browse/filter every card the dashboard has
seen by set, rarity and raw market price. Backed by a new dashboard-owned
table `catalog_cards` (`catalog.py`, `CREATE TABLE IF NOT EXISTS` at startup,
same convention as the card tracker). Reads never touch a vendor.

**The finding that shaped the whole design:** PPT's `/cards` response already
carries `prices.market` and `rarity` for **every** card, and
`price_sources.fetch_ppt_set_cards` was already paying for that call (billed
per card) to drive the grading calculator's picker — then discarding the
price. `fetch_pokemonpricetracker` reads raw from exactly that field. So a
whole set's raw prices cost **zero extra credits**; they were being thrown
away. `_ppt_raw_price()` was added and the price threaded onto the existing
card dicts (additive — the picker ignores the new key).

**Filling is lazy, never member-triggered.** `/api/grading-calculator/set-cards`
upserts its result into `catalog_cards` on the way past, so browsing the
calculator stocks the catalog for free. Plus an admin-only `POST
/api/catalog/stock` for seeding sets deliberately. **A member browsing
/catalog can never cause a vendor call** — `/api/catalog/cards` is a pure DB
read. That's the point: "every holo under $50 across all sets" spans ~36,000
cards, and at 1 credit/card a full upfront backfill is unaffordable. The
catalog stocks itself from real usage instead.

**Seeded with the newest 20 sets** (`CATALOG_BACKFILL_SETS`, env-tunable, 0
disables) by a background task at startup, so the page isn't empty on day one.
Everything older arrives lazily.

**The seed slices BEFORE filtering out already-stocked sets, and that order is
load-bearing.** `catalog.select_backfill_window()` takes the newest N *then*
drops what's cached. The obvious alternative — "the next N sets nobody has
stocked" — walks further back through the catalog on every call, and since
Railway redeploys on every push and the in-process PPT cache dies with the
process, that would re-spend ~4,000 credits on **every deploy, forever**.
Slicing first pins a fixed window: first boot pays once, every later boot is a
no-op, and a newly released set enters the window on its own. This is covered
by tests (the redeploy no-op, the new-release case, and that a set pushed out
of the bottom of the window is never re-fetched) — if you change that
function, keep those properties.

**The seed stops after 3 consecutive FAILED REQUESTS — not 3 empty sets.**
The first version aborted on empties, and it tripped immediately in
production against a perfectly healthy API. The newest sets are exactly the
ones PPT most often has no data for yet, so "the newest 20" is the window
most likely to contain empty sets — the abort condition and the window
selection were in direct conflict.

`_ppt_get` already knew the difference; `fetch_ppt_set_cards` was throwing it
away. Added `fetch_ppt_set_cards_detailed()` returning `(cards, status)`,
with `fetch_ppt_set_cards` kept as a thin list-returning wrapper so the
pickers are untouched. Empty sets are now skipped and the run continues; only
real request failures count toward the abort.

**Then production showed a THIRD outcome: HTTP 429.** The first fix
classified it as `error`, which was still wrong — a 429 means "later", not
"never". `_ppt_get` now returns the response on a non-200 as well (it was
returning `None`, which erased the status code), so status is `ok` / `empty` /
`error` / **`rate_limited`**:

- `rate_limited` — retried in place with a doubling wait
  (`CATALOG_BACKFILL_RATE_WAIT_S`, default 30s, 2 retries). Still throttled
  after that stops the run **cleanly**; the button resumes from where it
  stopped, and already-stocked sets are skipped, so nothing is paid twice.
- 429s log `Retry-After`, `X-RateLimit-Daily-Remaining` and
  `X-API-Calls-Consumed`. **That's the line to read**: it's what separates a
  short per-minute throttle (waiting fixes it) from the daily cap being spent
  (nothing helps until it resets).

A rate-limited set is never cached, so the retry genuinely re-requests it.

**Empty sets are never cached and never stocked, which makes this
self-healing.** They stay outside `catalog_cards`, so they remain in the
newest-N window and get retried on the next boot — and an empty result costs
no per-card credits, so those retries are nearly free. A set stocks itself
whenever PPT finally publishes it, with no intervention.

**Two selection functions, and they must not be swapped.**
`select_backfill_window` (newest N, slice-then-filter) is the *automatic*
startup path and is idempotent across redeploys. `select_next_unstocked`
(walk the whole catalog, no window) backs the admin **"Stock 5 more sets"**
button — each press takes the next 5 uncached sets and marches further back
into older ones. That rolling behaviour is exactly what makes it unsafe for
startup and correct for a button: one press, one bounded batch, a person
choosing to spend the credits. Both are covered by tests that assert the
distinction.

**The button needs `_catalog_known_empty` or it stalls.** Since empty sets
are never written to `catalog_cards`, "the next 5 unstocked" would return the
same empty sets on every press and never advance. Empties are remembered
in-process and excluded. Deliberately NOT persisted: a redeploy clears it, so
a set that had no data last week gets another try — which is what should
happen once PPT publishes it. There's a test that removes the skip set purely
to prove the stall is real.

**Rejected:** a full nightly sync of all ~180 sets (blows the credit budget —
verify the actual quota in the `X-RateLimit-Daily-Remaining` log line before
anyone revisits this); on-demand fetching from the catalog page (a member
typing in a price filter would spend credits); client-side filtering (can't
answer cross-set questions without holding every set in the browser).

**Pokémon-only on purpose.** One Piece's catalog source (optcgapi) returns
rarity but **no prices at all**, so OP cards would sit in a price-filtered
table with nothing to filter on. `CATALOG_GAME = "pokemon"` in `main.py`; the
table's `game` CHECK still permits `one_piece` so adding it later is a code
change, not a migration.

**Two schema details that will look wrong if you skim them:**
- `rarity` is part of the unique index. One Piece prints alt-art/manga
  variants under the *same name and number* — without rarity in the key those
  collapse into one row and a variant silently vanishes. Costs nothing for
  Pokémon; correct for when OP is wired up.
- A refresh takes the new response as truth: a card that no longer reports a
  price has its cached price **cleared**, not left to look current.
  `priced_at` is set only when a price is actually stored, so it always
  describes the number next to it.

**Freshness is honest, not live.** Prices are captured when a set was last
stocked. The page says so, and a blank price renders as "no price", never
`$0` — those mean different things and conflating them would misprice a card.

**Card names link out, and the link gate fails closed.** TCGplayer when the
id is trustworthy, otherwise an eBay *search* URL — so every row is clickable
and none can point at the wrong product. Both are built from data already in
the table: no API call, no credits, and no CSP change (`img-src` doesn't
govern `<a href>`, and there's no `form-action` rule).

The trap: `catalog_cards.tcgplayer_id` was NOT reliably a TCGplayer id.
`fetch_ppt_set_cards` populated it via
`_first(row, "tcgPlayerId", "tcgplayerId", "id")` — falling back to **PPT's
own id**, which points at a different product entirely. A naive
`tcgplayer.com/product/<id>` link would have sent people to buy the wrong
card. Fixed at the source with an additive `tcgplayer_id_verified` flag
(true only when the value came from a real TCGplayer field); the `id`
fallback is deliberately preserved because the price lookup already depends
on it. `catalog.tcgplayer_url()` requires the flag **and** a numeric id, and
returns None otherwise. eBay is a search, not a listing: listing ids go stale
as items sell, and resolving live ones costs an API call per card, which a
50-row page can't afford.

`tcgplayer_verified` shipped after the table existed, so it needs the
`ALTER TABLE ... ADD COLUMN IF NOT EXISTS` in `CATALOG_SCHEMA` —
`CREATE TABLE IF NOT EXISTS` will not add a column to a live table. Rows
cached before it default to FALSE and simply get the eBay fallback until
they're re-stocked, which is the safe direction.

**eBay links carry Partner Network tracking, from config not code.**
`EBAY_AFFILIATE_PARAMS` holds the EPN query string verbatim
(`mkcid=…&mkrid=…&campid=…&toolid=…&mkevt=1`). Deliberately opaque: EPN has
changed its link format over time and the rotation id is site-specific, so
hardcoding a parameter set would be a guess that silently stops earning once
stale. Nothing to redeploy when EPN changes it, and no campaign id in git.

**It fails closed to a plain link.** Unset, malformed, or yielding no usable
pairs → the ordinary eBay search, logged as a warning. A broken campaign
string costs revenue; it must never cost a member a working link. `_nkw` is
refused from the affiliate string because it carries the search terms — one
slipping through would send every card to the same page.

`rel="sponsored"` and the on-page disclosure appear **only** when tracking is
actually configured (`catalog.ebay_affiliate_enabled()` → template flag).
Declaring a link sponsored when it isn't would be false, and disclosure is an
EPN/FTC obligation, so both track the real setting rather than being
hardcoded.

**TCGplayer links are NOT affiliate.** Only the eBay fallback is monetised —
and note that as sets get re-stocked and `tcgplayer_verified` fills in, the
eBay share of clicks shrinks. If monetisation matters, TCGplayer's own
program is where the volume ends up.

**Sets in the filter are grouped by era** (`card_eras.py`), newest series
first, from TCGplayer's "Every Pokémon TCG Set in Order" (read 2026-07-28) —
all 128 English expansions plus the promo/misc groups.

**New sets mostly classify themselves, which is the point.** Three passes, in
order: an explicit name in `SET_ERAS`; then an **era prefix** on the name —
PokemonPriceTracker labels sets `"SWSH: Crown Zenith"`, `"ME: Ascended
Heroes"`, so next year's release lands in the right era with no edit here;
then keyword rules for promos / McDonald's / POP / Trainer Kits. Anything
still unmatched goes to **"Other" rather than being guessed** — a set filed
under the wrong era is worse than one in a visible catch-all.

Names match loosely (case, spacing and punctuation stripped), so
`Scarlet & Violet—151`, `Scarlet & Violet 151` and `SV: 151` all resolve to
the same era. Subsets (Trainer Gallery, Shiny Vault, Galarian Gallery,
Classic Collection) are listed with their parent's era so they don't scatter.

**Promos are a standalone group, and that rule runs FIRST.** "SWSH Black Star
Promos" belongs with the other promos, not inside Sword & Shield — it isn't a
main-series expansion. The promo check happens before the name lookup and the
prefix rule precisely so a series name in the title (or an `SV:` prefix)
can't drag it back into that series. Energies are *not* promos and stay with
their era.

**An era header is itself a checkbox: ticking it selects every set in that
era.** It operates on the sets *currently visible*, so with a search active it
takes only the matches — selecting sets the user can't see would produce a
filter they can't explain. The header shows indeterminate when only some of
its sets are picked, and `toggleEra` updates the child boxes in place rather
than re-rendering, because a re-render resets the list's scroll position out
from under the cursor.

**Set and rarity narrow each other (faceted filtering), and one rule makes it
work: a facet's own counts NEVER apply its own selection.** Rarity option
counts are computed with the set/price/search filters applied but NOT the
rarity filter; set counts the mirror. Apply a facet to itself and picking one
rarity would collapse the rarity list to just that rarity — no way to add a
second. `catalog._facet_counts()` runs two queries per page request rather
than reusing `_build_filters` uniformly, specifically to hold that asymmetry.

Counts ride along on the existing `/api/catalog/cards` response
(`with_facets=True`) instead of a second round-trip, so the options can never
disagree with the rows actually shown — no separate "did the facets refresh
yet" state to get out of sync.

**A selected option that now matches zero cards stays listed, at 0.** Dropped
instead, and a rarity that only existed in a set you just deselected becomes
permanently stuck on — the filter, still active, with no control left to turn
it off. `applyFacets()` re-adds any selected value missing from the response
before rendering.

**Picker option ownership moved to `applyFacets()`, and `loadFacets()` no
longer sets `pickerData[key].options`.** Two writers would race — the global
list (from `/facets`) landing after the cross-filtered one (from `/cards`)
would silently undo the narrowing on every keystroke. `loadFacets()` still
owns coverage stats, era order and the admin stock picker.

**The picker panel is larger on desktop** (`min-width: 900px`: 330px wide,
480px list vs. 250×240 on mobile) and `positionPicker()` now shrinks the list
to fit a short window rather than letting the panel run off-screen — measured
against the CSS max-height fresh on every open, so a shrink from a previous
short window doesn't linger after the browser is resized taller.

**`ERA_ORDER` lives only in `card_eras.py`.** The API ships `era_order` and
`era_labels` to the client rather than the template mirroring the list — one
place to edit when a new series starts.

**Images were considered and deferred.** CSP already allows
`https://images.pokemontcg.io`, so that source needs no security change — but
catalog rows come from PPT (set ids are *names*) while pokemontcg.io needs
set *codes* (`swsh12pt5`), the same id-space mismatch behind the
set-cards fallback bug. `grading_sets.py` holds real pokemontcg.io ids and
could bridge both. TCGplayer's image CDN would need an `img-src` addition.
Worth checking the existing `set-cards first row keys` log line first: if PPT
returns an image URL directly, images become as cheap as links.

**Security:** `ORDER BY` resolves through the `SORT_COLUMNS` allowlist
(unknown keys fall back to the default) — same rule as the raffle wheel's
`_pick_col`. Everything else is parameterized, including ILIKE patterns,
whose `%`/`_` are escaped so typed text can't become a wildcard. Page and
read APIs are member-gated; `/api/catalog/stock` is `require_admin` because
it spends credits.

**Nav:** this is an **11th** template carrying the copy-pasted nav dropdown
(see the 2026-07-23 entry). The `Card Catalog` link was added to all 10
existing templates in the same change, per that entry's rule. Extracting a
shared base template is still the real fix and still wasn't attempted.

**Cross-repo:** additive only — one new dashboard-owned table, no bot-owned
table touched. Log in data-system.md's ownership table.

---

## 2026-07-23 — Nav: "Admin Tools" dropdown, click-to-open, duplicated per template

**Decided:** The four admin-only nav links collapse into one `Admin Tools`
dropdown holding **Visitor Log** (renamed from "Admin"), **Contributors**, and
**Network**. Raffle stays a top-level button. Opens on **click**, closes on
outside-click or Esc (`toggleNavGroup` / `closeNavGroups`, ~15 lines appended
before `</body>` in each template).

**Why click, not hover:** hover doesn't exist on touch, the nav already wraps on
phones, and a hover menu sitting next to "Log out" pops open on the way past.
Rejected: pure-CSS `:hover` (cleanest diff, unusable on mobile) and native
`<details>` (free a11y, but fiddly popup positioning and browser-inconsistent).

**Duplicated across 10 templates on purpose.** There is no Jinja base template
in this repo — every page is standalone with its own inlined `<style>`. The
dropdown CSS/markup/JS is therefore copy-pasted into all 10. **If you change the
dropdown, change it in all 10** (`status, card_tracker, map, contributors,
raffle_wheel, invite_network, scan, analytics, admin, index`). Extracting a
shared base template is the real fix; not attempted here.

**Three template quirks that will look like bugs in the diff:**
- `admin.html` and `analytics.html` do **not** wrap the group in
  `{% if is_admin %}` — their routes (`main.py`) never pass `is_admin`, so a
  guard would hide the menu on the pages it belongs to. Matches how their nav
  links were already hardcoded.
- `invite_network.html` has an `{% else %}` branch with a standalone Network
  link: `/invite-network` is viewable by non-admin `all_mods` users, who would
  otherwise lose the link by it moving inside an admin-only group.
- `scan.html` is dark-by-default with a `html[data-theme="light"]` override —
  inverted from every other template, so it needs its own colour block.
- `index.html` uses `.logout`-classed links in `.header-right`, not `.nav`.

**Mobile:** menu is `right: 0` anchored (nav sits at the right edge on desktop);
each template's media query flips it to `left: 0` so a wrapped nav row doesn't
push the 150px panel off-screen left.

---

## 2026-07-23 — Card tracker: detail panel above the table, 7/14/30/90-day graph range

**Decided:** The card detail panel moved above the main table (was below), and
the price graph got a 7/14/30/90-day range toggle defaulting to 30.

**90 days is pursued two ways, on the assumption neither is reliable alone.**

*Ask the source for more.* JustTCG's `priceHistoryDuration` accepts
7d/30d/90d/180d/1y and **defaults to 7d** — so a request that fails to carry the
parameter silently returns a week, which is what we were seeing. Fixed in
`justtcg.py`: duration is now `HISTORY_DURATION` (env `JUSTTCG_HISTORY_DURATION`,
default `90d`) and history is requested **three ways at once** —
`priceHistoryDuration` and `include_price_history` on the query string, plus
`include_price_history: true` on each batch body item (the field their SDK
documents on `BatchLookupItem`). The query string alone appears to be ignored on
the batch POST. Unverified against a live key — `_log_history_depth()` logs the
returned point count every run precisely so a regression to ~7 is visible
instead of silent.

*Accumulate regardless.* **Nothing has ever deleted snapshots** — the only
`DELETE FROM price_snapshots` statements are the two admin buttons — so each
nightly ingest adds a day and the window fills in over ~3 months even if the
source only ever hands back a week. Deliberately did NOT add a retention/prune
job; rows older than 90 days are kept.

**Backfill now runs every ingest, not just on a card's first fetch.** It inserts
only calendar days (UTC) the card doesn't already have, so it is idempotent
without a unique index on (card_id, day) — and it self-heals two things the old
first-fetch-only version could not: nights the scheduler didn't fire, and cards
permanently stuck on a 7-day history from before this fix. Costs no extra API
calls (same requests, bigger payload). Rejected adding a unique constraint:
existing rows may already contain same-day duplicates from manual refreshes, so
the migration could fail on live data.

**Graph collapses to one point per calendar day** (`dailySeries`). A manual
"Refresh prices" can add several snapshots to a day on top of the scheduled
nightly one, which would otherwise show as a jagged multi-point day. Last
snapshot of a day wins.

**Range windows step by calendar days, not `n * 86400000`.** A fixed 24h step
drops a point from the window across a DST change — caught by a test, fixed with
`setDate()`. Same trap applies to any future date-window code here.

**Gaps are surfaced, not hidden.** The note under the graph counts days in the
span with no price ("5 days in that stretch have no price yet") so a nightly
ingest that stopped landing is visible instead of looking like a smooth line.
The scheduler is an in-process asyncio loop (`main.py`), so a Railway restart
near 11pm silently skips that day. No startup catch-up was added on purpose —
Railway redeploys on every push and each catch-up would spend JustTCG's 100/day
free-tier budget.

**Range filtering is client-side.** `/api/card-tracker/history` already returns
every snapshot for a card in one response, so switching range trims the array
already in memory — no extra request, no JustTCG budget. Rejected adding a
`days` query param: it would spend a round-trip per toggle for data already
sent.

**The window is anchored to the card's newest snapshot, not to `now`.** A card
whose prices haven't refreshed in weeks still draws a line on the 7-day view
instead of going blank. Trade-off: the "last 7 days" label is relative to the
data, not the calendar — the note under the graph says which.

**Score and momentum chips still use full history** regardless of range; they're
computed server-side in `card_scoring.score_card`. The explainer text under the
graph says so explicitly, so nobody reads a 7-day graph and expects the 30d
momentum number to track it.

---

## 2026-07-11 — Card tracker (trial): dashboard-owned tables, startup-ensure DDL

**Decided:** The card profit-potential tracker's three tables (`tracked_cards`,
`price_snapshots`, `card_scores`) are **dashboard-owned** and created via
`CREATE TABLE IF NOT EXISTS` at app startup (`card_tracker.py`, called from the
lifespan) and by the ingest script. Watchlist lives in `watchlist.py` (config,
not DB). Page access reuses the existing `MOD_ROLE_IDS` session-mod flag +
admins — regional mods get access by adding their role ID to `MOD_ROLE_IDS`
in Railway (comma-separated), no code change.

**Why:** Neither repo has a migration system; startup-ensure matches ava_bot's
own convention and finally puts dashboard-owned DDL in code (the older gap
flagged 2026-06-21 still stands for the three auth tables). Env-var gating
avoids hardcoding a role ID that only Railway knows.

**Rejected:** A manual one-shot migration script (fresh deploys would 500 until
run); a separate TRACKER_ROLE_IDS env (more knobs than the trial warrants —
revisit if mod-tier access ever needs to diverge from sample-preview access).

**Cross-repo note:** additive only — new tables, no changes to bot-owned
tables. Logged in data-system.md ownership table.

---

## 2026-06-21 — Established the shared-DB cross-repo contract

**Decided:** Documented that `ava_dashboard` and `ava_bot` share one Railway PostgreSQL database, with the contract written up at `E:\Obsidian\claude brain\Reference\data-system.md`. The bot owns/writes the data tables; this app mostly reads them and owns only `terms_acceptance`, `dashboard_sessions`, `user_preferences`.

**Why:** A schema change in the bot (rename/drop/retype a column) can break this app silently in production, because nothing in the bot's path tests the dashboard. The contract makes that coupling explicit.

**Found during setup:** Several tables this app depends on — `locations`, `plusones`, `manual_points`, `active_informants`, plus the three this app writes — have **no `CREATE TABLE` in either repo**. Their schema lives only in the live DB. `locations` is the highest-risk (maps + restock joins depend on it). TODO: run `pg_dump --schema-only` and backfill these definitions into whichever repo should own them.

**Rule going forward:** Additive changes (nullable column, new table) are safe. Destructive changes to a shared table require grepping `ava_dashboard/main.py` for the table/column first, and updating both repos in the same change.

---

## 2026-08-10 — Paid subscriptions via a non-Discord account entry point

**Decided:** Added a standalone email-based account system (`billing.py` +
`/signin`, `/account`, `/api/billing/*`) with Stripe subscriptions and a
7-day card-required trial. Entitlement unlocks the two Nexus Playground
tools (Grading Calculator, Card Catalog) at full tier — nothing else.

**The load-bearing invariant:** a paid account NEVER gets `session["user"]`.
It gets `session["account_id"]`. Every Discord-gated route reads
`session["user"]`, so all of them stay closed *by construction* rather than
by remembering to add a check. A subscriber's user dict is
`{"id": None, "guest": False, "account": True}` — no Discord id to be
mistaken for a member, and `guest: False` because full access is the thing
they bought. Access is opt-in per page via `_viewer_context(allow_account=)`,
which only the two Playground pages pass.

**Why Stripe hosted Checkout:** card details never reach this server, which
keeps us out of PCI scope. Do not replace it with an embedded card form.

**Why the webhook is CSRF-exempt:** it's server-to-server, so no cookie
exists to double-submit. Its HMAC signature *is* its authentication, and it
is mandatory — an unset `STRIPE_WEBHOOK_SECRET` returns 503 rather than
degrading to "trust anything". Stripe is the source of truth;
`acct_subscriptions` is a mirror written only by the verified webhook.

**Entitlement requires status AND an unexpired `current_period_end`**, so a
missed cancellation webhook can't grant access forever. `past_due` (a failed
payment) does not entitle.

**Event ordering:** `customer.subscription.created` can arrive before
`checkout.session.completed`, when no customer link exists yet and the
subscription would be dropped as "unknown customer". `checkout.session.completed`
therefore re-fetches the subscription from Stripe after linking.

**Rejected:** Discord-linked paid roles (defeats the purpose — the ask was a
non-Discord entry point); passwords (a credential to store, leak and reset,
for no gain over a single-use emailed link); trial without a card (converts
far worse and invites throwaway-email abuse); granting subscribers
`session["user"]` with a synthetic id (one missed check anywhere would sell
the entire restock dashboard for the price of a Playground membership).

**New env vars — the feature is inert until these are set:**
`STRIPE_SECRET_KEY`, `STRIPE_PRICE_ID`, `STRIPE_WEBHOOK_SECRET`,
`STRIPE_TRIAL_DAYS` (default 7), `RESEND_API_KEY`, `LOGIN_EMAIL_FROM`.

**Cross-repo note:** additive only — three new `acct_*` tables, no bot-owned
table touched.

---

## 2026-08-10 — Card Tracker included in the paid subscription

**Decided:** A subscription now also opens `/card-tracker` and its seven
own-portfolio endpoints (`portfolio`, `portfolio/search`, `portfolio/add`,
`portfolio/remove`, `prefs` GET+POST, `history`) via a new
`get_member_or_subscriber` dependency. Every `require_admin` tracker tool
(`list`, `refresh`, `rematch`, `reset-history`, `remove`, `backdate`,
`import/*`) is unchanged. The 250-card cap applies to subscribers too.

**Why:** the Stripe product description sells the tracker; shipping it
behind a Discord gate would misdescribe what people are paying for.

**How a subscriber owns a portfolio:** `user_tracked_cards.user_id` is a
BIGINT holding Discord ids. A subscriber's row is keyed by their
`acct_accounts.id` in the same column. This is safe because that table's
`CHECK (id < 1000000000000000)` sits ~11x below the smallest real Discord
snowflake (~1.1e16), so the ranges cannot overlap and every existing query
works untouched. That constraint is now load-bearing for portfolio
ownership, not just tidiness — do not raise it.

**Revises the earlier entry:** the subscriber user dict was
`{"id": None, ...}`; it is now `{"id": <account id>, ...}`. The
session["user"] invariant is unchanged and still the real gate — the
dashboard, map, analytics and inventory stay closed by construction.
`is_admin`/`is_mod` on the tracker page are now explicitly gated on a
Discord session existing first, so a local id is never compared against
ADMIN_USER_IDS.

**Rejected:** read-only tracker access for subscribers (much weaker than
what's being sold); a synthetic Discord-shaped id (invents collision risk
the CHECK constraint already rules out); a separate subscriber portfolio
table (duplicates every tracker query for no benefit).

**Cross-repo note:** none — `user_tracked_cards` is owned by this repo
(`card_tracker.py`), not the bot.

---

## 2026-08-10 — Buy-now option, and one trial per account

**Decided:** Checkout offers two paths — start the free trial, or subscribe
immediately and be billed today. A returning customer who has already used
a trial is only offered the paid path.

**Why the eligibility check exists:** Stripe grants a trial on EVERY
Checkout Session that passes `trial_period_days`. It has no built-in
one-trial-per-customer rule, so without this someone could cancel and
re-subscribe indefinitely and never pay. `billing.account_has_used_trial()`
answers it from our own mirror (`acct_subscriptions.trial_end IS NOT NULL`),
which is the reason `trial_end` is mirrored at all.

**The security shape:** the browser flag is `skip_trial` — a DECLINE, never
a request. The server computes
`bool(STRIPE_TRIAL_DAYS) and not declined and not already_used`. A hostile
body can only cost the sender their own trial, never grant one.

**Fails closed:** a DB error or missing account in the eligibility check
returns "used", so a hiccup costs one person a free trial rather than
opening unlimited ones.

**When not granting a trial, `trial_period_days` is omitted entirely** —
not set to 0, which Stripe rejects.

**Public pages still advertise the trial unconditionally.** Landing and
guest-home visitors are anonymous, so eligibility is unknowable there;
`/account` is where the offer is corrected once we know who they are.

**Rejected:** trusting a browser-supplied `trial` flag (a repeat-trial
hole); checking eligibility against Stripe's API per checkout (a network
round-trip for something our own mirror already answers).

---

## 2026-08-19 — Custom portfolios with cost basis, plus sealed product

**Decided:** New `portfolios.py` module owning `portfolios`,
`portfolio_lots` and `sealed_products`. Up to 5 portfolios per person and
500 distinct items across all of them. The Card Tracker watchlist is
unchanged and still works exactly as before.

**Why lots, not one row per card:** `user_tracked_cards` is
`PRIMARY KEY (user_id, card_id)` — a watchlist with no quantity and no
price. Cost basis needs per-purchase rows, because buying the same card
twice at different prices on different dates is two facts, and averaging
them destroys the information a return is computed from.

**Data captured per lot:** quantity, condition/grade, price paid each,
fees+shipping, purchase date, bought-from, plus sale date / sale price /
selling fees for closed positions, and notes. Fees are included in cost
basis deliberately — a return that ignores shipping flatters every eBay
purchase. Grade matters because raw vs PSA 10 is a different asset.

**Money is Decimal end to end**, NUMERIC in the DB, serialized with str()
not float(). Floats would put rounding error into someone's ROI.

**Unpriced is not zero.** Sealed product has no price source today, so
those lots report as unpriced and are excluded from market value; the
unrealized percent divides by the basis of PRICED lots only. Counting an
unpriced item's cost with no value would show a loss that isn't real.

**THE COST PROPERTY (explicitly requested):** a lot references the SHARED
`tracked_cards` catalog, never a private copy, and card_tracker's
`_MISSING_TODAY_SQL` / `_COVERAGE_SQL` now match "on any watchlist OR in
any portfolio". A card in the tracker and in five members' portfolios is
priced ONCE per day. The 500-item cap counts distinct items, not lots, for
the same reason. `ensure_card_tracker_schema` now also creates the
portfolio tables, because the cron scripts call only that function and the
ingest query would otherwise hit a missing relation.

**Sealed product — UNRESOLVED:** PokemonPriceTracker's documented v2
endpoints are `/cards` and `/sets` only. Whether it serves sealed product
is **unconfirmed** — the API key lives only on Railway, so it could not be
probed. Rather than write speculative client code, sealed SKUs are seeded
per set from the existing set list (Booster Box / ETB / Booster Bundle),
admin-triggered and idempotent. Prices stay blank, per the decision to
build it and leave prices blank. If a sealed endpoint exists, the upgrade
is filling `ppt_product_id` and adding a sealed branch to
`current_prices()`.

**Rejected:** extending `tracked_cards` with a `kind` column (its UNIQUE
key includes card_number, so sealed rows collide on empty string, and the
scoring formulas assume single cards); a generic `assets` table (rewrites
the shared catalog every existing tracker query depends on); 250 items per
portfolio (would multiply nightly ingest cost fivefold).

**Cross-repo note:** additive only — three new tables, no bot-owned table
touched. `card_tracker.py`'s two cost-control queries were widened.

---

## 2026-08-19 — Tracker Management page (admins + server mods)

**Decided:** New `/tracker-admin` page under Admin Tools, gated by a new
`require_server_mod` (ADMIN_USER_IDS **or** `session["mod"]` from
MOD_ROLE_IDS). It holds three jobs: add/re-seed a single card, import a
whole set, and seed sealed product per set.

**Why server mods and not `all_mods`:** the all_mods group exists to open
the invite network to role managers. Every action on this page either
spends PokemonPriceTracker credits or writes to a catalogue every member
reads, so it follows the narrower MOD_ROLE_IDS set. A role manager reaches
/invite-network but not this page.

**What moved:** the set-import panel and its ~119 lines of JS came off
`/card-tracker`. `_require_tracker_admin` widened from admin-only to
admins + server mods to match the page it now lives on. Sealed seeding
moved off curl-only (`require_admin`) onto this page's gate.

**What did NOT move:** every destructive global tool — reset-history,
refresh, rematch, remove, the full shared catalog list — stays
`require_admin`. Seeding and importing are additive; wiping history is not.

**Pokemon only**, confirmed with the user: PokemonPriceTracker is the only
price API, so the single-card search sends `game: "pokemon"` and the sealed
seeder reads only `game='pokemon'` sets. The set importer still offers One
Piece because it uses the free catalog APIs, not PPT.

**Nav:** the link sits inside the Admin Tools menu on all 14 templates
carrying that menu, shown to whoever can open the menu. The route is the
real gate — a link that 403s is as bad as a page nobody can find.

**Rejected:** putting these controls on /admin (that page is
ADMIN_USER_IDS-only and mods need these); leaving set import on the card
tracker page (the ask was to consolidate).

---

## 2026-08-19 — Positions, FIFO partial sales, and estimated cost

**Decided:** The holdings table now groups by ITEM (a "position"): one row
per item with total held, weighted-average cost, value and gain,
expandable to show every individual purchase with its price, date and
source. Lots remain the source of truth; a position is a view over them,
never a stored total that could drift.

**Selling is FIFO with automatic lot splitting.** You sell N units of a
position; the oldest purchase is consumed first, and when the sale is
smaller than that purchase the lot SPLITS — the sold units become their
own closed lot carrying the original price, date and source, and the rest
stays open.

**Why not weighted average (the user's first instinct):** it works and is
simpler, but it blends purchases permanently, so once units are sold you
can no longer tell how a specific buy performed. Worked example given to
the user — 1 @ $119.99 (March) + 2 @ $142.50 +$11.20 fees (July), sell one
at $175: FIFO realizes $55.01, weighted average $36.27, specific-July
$26.90. All defensible; FIFO keeps per-purchase records intact and
produces the same grouped UI.

**Fee arithmetic is exact, not approximate.** Purchase fees follow the
units they were paid on ($11.20 over 2 units -> $5.60/$5.60), and selling
fees are split across consumed lots with the LAST share absorbing the
rounding remainder. Verified that parts always sum back to the original
total — a cent leaking per partial sale is how a portfolio stops
reconciling.

**Sale runs in one transaction with `FOR UPDATE`** on the item's lots: a
split writes two rows, and two concurrent sales could otherwise oversell.

**A purchase with no date sorts LAST in the FIFO queue**, not first — an
unknown date must not jump ahead of a purchase we can actually date.

**Blank price paid defaults to market price** (from the shared
price_snapshots history, so no API call), and the row is flagged
`cost_is_estimated` and labelled in the UI. BLANK and ZERO are kept
distinct: blank means "I don't remember", zero means "it was free" (pack
pull, gift). Collapsing them would either erase free pulls or invent a
cost for them. Editing in a real number clears the flag; leaving it blank
on an edit keeps what's there rather than re-estimating over a correction.
Sealed has no price source, so its cost stays 0 and is NOT labelled an
estimate — there is nothing to estimate from.

**Rejected:** weighted-average cost basis (above); specific-lot selection
(more accurate still, but an extra choice per sale — it is a superset of
FIFO and can be added later without rework); a separate sales table
(splitting lots keeps one source of truth).

**Not advice:** which cost-basis method suits someone's tax records varies
by jurisdiction; the user was told to ask someone qualified rather than
given a recommendation.

---

## 2026-08-19 — Sealed product comes from the price API, per set

**Decided:** Removed the generator that created the same three SKUs
(Booster Box / ETB / Bundle) for every set. It invented products that were
never printed and missed ones that were. Sealed product is now imported
from PokemonPriceTracker's own per-set listing.

**The endpoint is still UNVERIFIED**, so the design fails loudly rather
than guessing: the path is env-configurable
(`POKEMONPRICETRACKER_SEALED_PATH`, default `/sealed,/sealed-products,
/products`), candidates are tried in order with a 404 moving to the next,
and the parser reads several candidate key names per field. Nothing is
written without a human seeing it — Look up returns the parsed products
AND a raw sample, and the Save button stays disabled until a successful
look-up.

**Import re-fetches server-side** rather than trusting a product list
posted by the browser: this writes to a catalogue every member picks from.

**Sealed can now carry a price.** `sealed_products.market_price` +
`price_updated_at`, filled from the API record when it has one.
`current_prices()` and `latest_unit_price()` both read it, so sealed
holdings can be valued and a blank "price paid" can default from it. A
product the API never priced stays None and reports as unpriced, never
zero.

**Deletion (`/api/portfolios/sealed/purge`) is ADMIN-only**, stricter than
the rest of the sealed tools, because `portfolio_lots.sealed_id` is
ON DELETE CASCADE — deleting a product someone holds deletes their
holding. Default mode is "unused", which spares anything a member holds.
"all" requires a dry run showing the damage, a confirm dialog, and the
typed phrase DELETE ALL SEALED, and logs at warning level.

**Rejected:** writing speculative client code against an assumed response
shape (hence preview-first); keeping the generic generator as a fallback
(a button that creates known-wrong data is a foot-gun, not a safety net).

---

## 2026-08-19 — pokemontcg.io flakiness, and a broken import panel

**Diagnosis:** the "Couldn't fetch the set list: 500" error was NOT our
bug. Measured from this machine: **8 of 10 identical requests to
api.pokemontcg.io failed** (instant 500s and Cloudflare 502s), while the 2
that succeeded took 7-17 seconds. It is a free service and goes down for
stretches. Isolating individual query params was a red herring — the same
request both succeeded and failed minutes apart.

**Fixes for the outage:** `set_import._pokemon_get()` retries 4 times with
linear backoff, retrying only 5xx/transport errors (a 4xx means the request
itself is wrong). `api_import_sets` caches a successful set list for 6h and
serves the EXPIRED cache during an outage, flagged `stale` with its age, so
the panel keeps working. Only a cold cache produces an error, and that
message now explains it's an upstream outage instead of printing a raw
exception and URL at the user.

**A bug of mine, found while investigating:** when the set-import panel was
moved to /tracker-admin its JS was REWRITTEN rather than moved, and it did
not match the API at all — it sent `set_name` where the route reads
`set_id`, sent a list of card rows where the route takes
`exclude_numbers` (card numbers to leave OUT), read `c.already` where the
response has `already_tracked`, and never populated the rarity filter from
`data.rarities`. The panel could not have worked.

**Why nothing caught it:** no test compared the page's payload to the keys
the route reads. `test_importpanel.py` now extracts the body keys each
route reads via AST and asserts the page sends them.

**Rule going forward:** when moving UI between pages, move the JS verbatim
first and refactor after — a rewrite silently drops the contract.

---

## 2026-08-20 — Sealed import: real endpoint, and the SHARED API budget

**Confirmed from production logs:** the sealed endpoint is
**`/sealed-products`**. `/sealed` 404s every time. Candidate order was
wrong, so every set cost two calls — a bulk run of 60 sets spent 60 calls
discovering the same 404. `/sealed-products` is now first, and a working
path is cached for the process so it is never re-probed.

**THE BIG ONE — one key, one budget.** `POKEMONPRICETRACKER_API_KEY` is
shared with the catalog backfill, the grading calculator and the nightly
tracker ingest. A bulk sealed import drove `daily-remaining` to **0**,
which starves all of them. Guards added:
  * `PPT_DAILY_RESERVE` (50) — bulk import stops while that many calls
    remain, leaving them for the features members use.
  * `daily_exhausted` is now a distinct status from `rate_limited`: a
    minute window clears in seconds, a daily allowance does not.
  * `Retry-After` is read and surfaced.
  * `PPT_SEALED_LIMIT` dropped to 25 — their own tip says a bigger limit
    costs more calls per request.

**Most sets have no sealed product** (old sets, promos, Japanese-only), and
each empty answer costs a call. New `sealed_set_checks` table records what
was asked and what was found; a bulk run skips sets found EMPTY within
`SEALED_EMPTY_CHECK_TTL_DAYS` (30). Sets that DID have product are always
re-checked, since that is how prices refresh. The skip list fails OPEN — an
unreadable log means check everything, never skip everything.

**Rule:** any new feature that calls PokemonPriceTracker shares this budget.
Bulk operations must respect the reserve and be resumable, not
fire-and-forget.

---

## 2026-08-20 — Sealed candidate sets come from the price API, newest first

**Why the bulk import found almost nothing:** the candidate list was
`SELECT DISTINCT set_name FROM catalog_cards ... ORDER BY set_name` —
alphabetical. A run therefore started on ADV Expansion Pack, ADV-P
Promotional cards, Alternate Art Promos, Aqua Deck Kit… vintage, promo and
Japanese-only sets that have no sealed product at all. The daily allowance
was spent before reaching the modern sets (Prismatic Evolutions and
friends) where product actually exists. 60 sets checked, 1 product found.

**Fix (the user's suggestion, and it was right):** use the same source the
card catalog uses — `price_sources.fetch_ppt_sets()`. One call, cached a
day, and it gives PPT's OWN set names, so there is no name-matching
guesswork between what we ask and what it knows. Critically it also carries
**release dates**, and `fetch_ppt_sets` already sorts newest first.

**Bulk runs now:** newest first, with a **year floor** (default 2020) so
vintage sets are excluded outright, and sets previously checked and found
empty are skipped. Falls back to stocked catalog sets if /sets is
unreachable, rather than showing an empty dropdown.

**Lesson:** when two features talk to the same API, they should share the
same identifiers from the same source. The catalog had the right set list
all along; the sealed import invented its own from a derived table.

---

## 2026-08-20 — Prepaid credits: opt-in overage on the sealed import

**Decided:** `daily-remaining=0` is no longer a hard stop. The account has
prepaid credits, so a bulk sealed import can continue past the included
daily allowance — but ONLY after an explicit confirmation that states what
will run and what it will cost.

**The shape:**
  * `fetch_ppt_sealed(..., allow_over_quota=False)` — default is still to
    stop. `daily_exhausted` is returned unless the caller opted in.
  * Opting in also lifts `PPT_DAILY_RESERVE`, because that reserve exists to
    protect the tracker and catalog from a bulk run, and paying for the
    overage is precisely what makes that unnecessary.
  * The per-minute window is NEVER bypassed — nothing can buy past it. The
    opt-in just means waiting out each `Retry-After` and resuming.
  * The confirm names: sets checked so far, products added, sets still to
    check, and "up to N credit(s)".
  * Paid runs log at WARNING with `PAID_OVERAGE=True`.

**Resumption is client-side and bounded**: a run continues in rounds,
waiting out each minute limit with a visible countdown, capped at 40 rounds
and stopping if a round makes no progress. Long-held server requests were
rejected — they time out and give no feedback while money is being spent.

**Rule:** any future bulk operation against a paid API follows this shape —
default stop, explicit opt-in, cost stated before it runs, and a bounded
resumable loop rather than one long request.

---

## 2026-08-20 — /tracker-admin loaded but ran nothing: two JS syntax errors

**Symptom:** `GET /tracker-admin 200 OK` followed by no API calls at all,
while `/inventory` and `/tips` fired theirs normally in the same log. The
page rendered; its JavaScript never executed.

**Cause — two syntax errors, both mine, both shipped:**
1. `let impRows` declared TWICE — once in the top state block, once in the
   import panel JS I added later.
2. A `\n\n` escape inside a `confirm()` string turned into REAL newlines,
   leaving the string unterminated. This happened twice in the file.

The newline damage came from writing template code through a **bash
heredoc**, which collapses `\n` to a literal newline. The same mangling had
already corrupted two test files earlier in the session; that should have
been the signal to stop editing JS through heredocs.

**Why nothing caught it:** the existing smoke check counted braces and
looked for duplicate FUNCTION names. Balanced braces and unique function
names say nothing about whether the file parses.

**Fix:** `check_js.py` renders every template and runs `node --check` on
each inline `<script>`. Verified by injecting BOTH real bugs and confirming
each is caught. The local Node is 12, so `??` and `?.` are rewritten before
checking — otherwise a genuine error hides behind an old parser's
limitation. 22 templates, 0 errors.

**Rules going forward:**
  * Never write JavaScript through a bash heredoc — use the Write tool.
  * A page returning 200 proves nothing about whether its JS runs. Check for
    the requests it should make on load.

---

## 2026-08-20 — Sealed products parsed but showed no price

**Symptom:** a Paldea Evolved look-up returned every product with the right
name and type, and "no price" on all of them — though the price exists in
the API.

**Cause:** the price extractor was a flat list of key names
(`prices.market`, `marketPrice`, …). Of eight realistic shapes it handled
three. It also fed the raw value straight to `Decimal()`, so a display
string like `"$129.99"` raised and read as *absent*.

**Fix — search instead of guess.** `find_price()` walks the record for any
price-shaped key, ranking `market` above a generic `price` above `mid`, and
preferring shallower matches so a current price beats a historical one.
Explicitly rejected: `low`, `high`, `min`, `max`, ids, quantities, percent
changes and graded (`psa`/`bgs`/`cgc`) prices. A price-shaped PARENT lends
its meaning to a generic leaf, so `{"marketPrice": {"amount": 129.99}}`
reads correctly while `{"quantity": {"amount": 5}}` does not. Currency
symbols and thousands separators are stripped before parsing. Depth is
capped at 4 and long lists are sampled, so a big payload can't hang it.

**The deeper failure was the blind spot, not the parser.** The raw record
was shown ONLY when nothing parsed at all — so a partial mis-parse (names
right, prices missing) was invisible. It is now shown on every look-up in a
collapsible block, the preview returns a `priced` count, and the server logs
the first record's keys (and the whole record when nothing prices).

**Rule:** when consuming an API whose shape isn't documented to us, surface
the raw record on EVERY response, not just on total failure. Partial
successes are the ones that hide.

---

## 2026-08-20 — Adding a lot 500'd: an alias RETURNING can't see

**Symptom:** `asyncpg.exceptions.UndefinedTableError: missing FROM-clause
entry for table "l"` on every attempt to add an item to a portfolio.

**Cause:** `LOT_COLUMNS` was written as `l.id, l.portfolio_id, …` for
`list_lots`, which joins `portfolio_lots l` alongside tracked_cards and
sealed_products. The same constant was then reused in
`INSERT … RETURNING {LOT_COLUMNS}` and `UPDATE … RETURNING {LOT_COLUMNS}`.
**RETURNING has no FROM clause**, so the alias does not exist there. Adding
a lot had been broken since the feature shipped.

**Fix:** one field tuple, two rendered lists — `LOT_COLUMNS` (aliased, for
the joined SELECT) and `LOT_COLUMNS_BARE` (unqualified, for RETURNING).

**Why nothing caught it:** the tests have no database, so SQL is never
executed. Template rendering, AST checks and money math all passed while a
core write path was dead.

**New check — `check_sql.py`:** parses every SQL literal across
portfolios/billing/catalog/card_tracker/inventory/main, resolves f-string
placeholders from module constants, works out which aliases each statement
DECLARES (including subquery and LATERAL aliases after a closing paren) and
reports any it USES without declaring. 198 statements, 0 problems.
Verified by re-introducing the production bug and confirming it is caught.

**Rule:** a SQL fragment written for one statement shape cannot be reused in
another without checking the aliases still resolve. Prefer building
column lists from a field tuple over hand-writing them twice.

---

## 2026-08-20 — "Record the sale" 500'd: a date column bound a string

**Symptom:** `asyncpg.exceptions.DataError: invalid input for query argument
$2: '2026-08-21' ('str' object has no attribute 'toordinal')`.

**Cause:** `sold_on` and `purchased_on` reached date columns as the strings
an `<input type="date">` posts. **asyncpg binds by TYPE, and the `::date`
casts in the SQL do not help** — the parameter is already typed by the time
the value is bound. `add_lot` and `update_lot` had the same latent bug: any
lot saved WITH a purchase date would have failed identically.

**Fix:** `to_date()` converts once, in `validate_lot` and at the top of
`sell_from_position`, so nothing downstream holds a date-shaped string. It
accepts `YYYY-MM-DD` and full ISO timestamps, and returns None for junk
rather than raising — an unparseable date should not stop someone recording
a purchase.

**This is the SECOND execution-only SQL bug in a row** (the first was the
RETURNING alias). Both shipped because the tests have no database.

**New check — `test_dbtypes.py`:** a stub connection that records every
query and validates arguments against the parameter types the SQL declares,
which is what the driver does minus the network. It runs `add_lot`,
`update_lot` and `sell_from_position` for real. Verified by feeding it both
production bugs and confirming each is caught.

**Rule:** any value that reaches a typed column must be converted in Python
first. A `::date` cast in the SQL is documentation, not coercion.

---

## 2026-08-20 — Schema audit: no further table bugs found

After two execution-only SQL bugs, swept the whole repo rather than waiting
for a third. `check_schema.py` builds the schema from the **imported** DDL
constants (ACCOUNT_SCHEMA, PORTFOLIO_SCHEMA, …) and audits every SQL literal
for:
  1. INSERT/UPDATE columns no CREATE/ALTER declares
  2. qualified references (`p.price_mid`) against the aliased table's columns
  3. ON CONFLICT targets with no matching UNIQUE key
  4. INSERT column count vs VALUES count
  5. highest `$N` vs arguments passed, and gaps in the sequence

**Result: 233 statements across 7 modules, 0 problems.** Verified by
injecting all five fault classes and confirming each is caught.

Tables with no DDL in this repo (`terms_acceptance`, `restock_reports`,
`locations`, …) are SKIPPED, not guessed at — the bot owns them, and a false
alarm there would train everyone to ignore the tool.

**Five initial "findings" were all bugs in the checker**, worth recording so
the next person doesn't "fix" working code:
  * DDL split across adjacent string literals is one string at RUNTIME but
    two in the source — hence reading imported constants, not source text.
  * `VALUES ([^)]*)` stops at the first `)` inside `NOW()`.
  * A column-level `UNIQUE` (`email_lower TEXT NOT NULL UNIQUE`) has no
    parentheses and the parenthesised pattern misses it.

**Bash heredocs mangled escapes a THIRD time here** — `\b` became a literal
backspace byte (0x08) inside a regex, which silently never matched. Combined
with the earlier `\n` damage in template JS and test files: do not write code
containing escapes through a heredoc. Use the Write tool.

---

## 2026-08-20 — Catalog gains a sealed tab; nav renamed to "Catalog"

**Decided:** `/catalog` now has two tabs — Singles (unchanged) and Sealed
product. Sealed is **list only**, as asked: sealed boxes photograph much the
same as each other, so a grid of near-identical cartons scans worse than a
list. Columns: Product, Set, Type, Market price. Filters: free text, set,
type. The chosen tab is remembered in localStorage.

**Adding to a portfolio from the Catalog:** members and subscribers get an
"Add to portfolio" control that lists THEIR portfolios and asks for
quantity, price paid and date. A single portfolio preselects itself; someone
with none is told to create one rather than shown an empty box. Leaving the
price blank uses market price flagged as an estimate — the behaviour
`add_lot` already had.

**Guests browse but cannot add.** `api_portfolio_sealed` moved from
`get_member_or_subscriber` to `get_current_user_or_guest`, because the
Catalog page itself is open to guests and they would otherwise get a 401 on
the new tab. It is read-only catalogue data. Everything that WRITES
(`api_portfolio_lot_add`) stays members-and-subscribers, and the add control
is not rendered for guests at all.

**Also:** the sealed endpoint now returns `market_price` (the list needs the
column) and its limit cap rose from 50 to 500, since it was originally sized
for a type-ahead.

**Renamed** the nav dropdown entry from "Card Catalog" to "Catalog" across
18 templates, plus the page's own heading and title — the page is no longer
cards-only, so the old heading was simply inaccurate. Left alone:
`account.html` and `guest_home.html` still say "Card Catalog" in marketing
copy listing the tools; renaming those is a copy decision, not a nav one.

---

## 2026-08-20 — Sealed import silently truncated every large set

**Symptom:** products missing from certain sets after a successful import.

**Cause: no pagination.** `fetch_ppt_sealed` made ONE request with
`limit=25` and kept whatever came back, reporting "ok". A set with forty
sealed products imported twenty-five and looked complete. Worse, this was a
regression I introduced: the limit was 100 until the budget work dropped it
to 25, which turned an occasional truncation into a routine one.

**Fix:** walk pages by `offset` until a short page arrives, capped at
`PPT_SEALED_MAX_PAGES` (12 x 25 = 300 products/set) so a misbehaving
endpoint that always returns a full page cannot loop forever spending
credits. A throttled walk now RETURNS the pages it already fetched, and the
import saves them rather than discarding credits already spent.

**Second bug found while fixing it:** an empty first page fell through to
`not_found`, so a set with genuinely no sealed product was indistinguishable
from a wrong endpoint. Now tracked with an `answered` flag: 200 with zero
rows is "empty", no 200 at all is "not_found".

**Re-running picks up the missing products** — only sets recorded with
`found = 0` are skipped, so any set that imported partially is re-checked.

**Other reasons a set can still be missing, none of them bugs:**
  * the bulk run's year floor (default 2020) excludes older sets;
  * One Piece sealed is never fetched — the seeding and the candidate set
    list are both Pokemon-only, by decision;
  * products Collectr files under "Miscellaneous Cards & Products" have no
    real set to fetch by.

---

## 2026-08-20 — The sealed skip list was poisoned, hiding most sets

**Symptom:** "missing a ton of sets, most in fact — it seems to be skipping
most."

**Cause:** the bulk import called `record_sealed_check(set, 0)` for ANY
non-ok status, not only for a genuine empty. During the stretch when
`/sealed` was tried first and 404'd on every request (status `not_found`),
that wrote "this set has no sealed product" for hundreds of sets. The
30-day skip then honoured those false entries on every later run, so the
sets were never looked at again — including after the endpoint order and
pagination were fixed.

**Fix:** only `status == "empty"` records a zero. `not_found`, `error`,
`rate_limited` and `daily_exhausted` all mean "we could not tell" and now
record nothing.

**The existing rows were already wrong**, so a "Re-check skipped sets"
control was added (`POST /api/portfolios/sealed/forget-checks`, server mod).
It deletes ONLY `sealed_set_checks` rows with `found = 0` — no product, no
portfolio, no holding is touched, and rows recording real product survive.

**Order of operations to recover:** Re-check skipped sets, then run the
look-up again. The pagination fix means large sets now import whole.

**Process note:** a bash heredoc mangled `\n` inside JS for the FOURTH time
in this session, and `check_js.py` caught it within seconds. That tool has
now paid for itself; the standing rule not to write escape-bearing code
through a heredoc still applies.

---

## 2026-08-20 — The Catalog's sealed tab was capped at 300 and showed few sets

**Symptom:** "only 300 products and only certain sets."

**Two bugs, one visible:**
  1. The page asked the type-ahead endpoint for `limit=300` and rendered
     whatever came back — the alphabetically first 300 rows of
     `ORDER BY set_name, name`.
  2. Worse and less obvious: the set and type dropdowns were built **from
     those 300 rows**, so only sets appearing in that slice were offered.
     Filtering to a set beyond the cap was impossible, which is why it looked
     like most sets were missing rather than merely truncated.

**Fix:** new `/api/portfolios/sealed/browse` for the tab. Filters by set,
type and text **in SQL**; returns a `total`; and returns the full set and
type lists from `GROUP BY` over the whole table so the dropdowns are complete
regardless of which page is on screen. The page shows "showing N of M" with a
Load more control, so a partial list can never read as the whole catalogue.

The type-ahead endpoint (`/api/portfolios/sealed`) is left alone — a browse
and a type-ahead want different things, and two callers already depended on
its list-shaped response.

**Pattern worth remembering:** deriving filter options from the current page
is a silent failure. The list looks plausible, the filter looks populated,
and the missing data is invisible.

---

## 2026-08-20 — "Add an item" picks a set first, then narrows

**Changed:** the Add panel on /portfolios no longer opens with a bare
free-text search. For BOTH cards and sealed it now offers a **set dropdown**,
an **optional second filter** (rarity for cards, product type for sealed),
and an optional name contains box.

**Why:** searching the whole catalog by name required knowing the exact name
and hoping. Picking the set you are holding turns it into a list you can
scan, and the second filter cuts a 400-card set down to something readable.

**Where each list comes from:**
  * card sets and rarities — `/api/catalog/facets` (guest-readable, already
    powers the Catalog's own filters)
  * sealed sets and types — `/api/portfolios/sealed/browse`
  * card rows — `/api/catalog/cards?sets=&rarities=&search=`
  * sealed rows — the browse endpoint with the same filters

All filtering is server-side. The stale-response sequence guard from the old
type-ahead was kept — a slow reply must not repaint a newer selection.

**Removed with it:** the two separate search boxes (`cardSearch`,
`sealedSearch`), their result panes, and a DUPLICATE `setKind()` that the
replacement had left behind. `check_js` caught the duplicate immediately.

---

## 2026-08-20 — Cost defaults, sale-price shortcuts, more purchase sources

**Retail cost defaults for sealed**, set by the user: Elite Trainer Box $60,
Mini Tin $10, Booster Box $161, Booster Bundle $25, Booster Pack $5. Held in
`portfolios.DEFAULT_SEALED_COST` as Decimals.

Used two ways:
  * the add form PREFILLS "price paid" when a product of that type is
    picked, so the number is seen and accepted rather than guessed. It only
    fills an EMPTY box, never overwriting something typed.
  * server-side, a blank price now falls back to the type default FIRST and
    market price second. Sealed is usually bought at or near retail, and
    market drifts a long way from it. Either fallback is still flagged
    `cost_is_estimated`, because nobody confirmed the figure.

A type with no default falls through to market price exactly as before, and
an explicit `0` still means free — blank and zero stay distinct.

**Sale-price shortcuts:** 75% / 80% / 85% buttons on the sell panel that
compute from the position's market price, plus an "Other" that clears the box
and focuses it. Picking one shows the basis ("80% of $161.00 market") and
refreshes the gain preview; typing by hand drops the highlight, because the
number is no longer a percentage of anything once edited. With no market
price the percentages are disabled rather than silently wrong.

**Bought from** gained "Local seller" and "Social media (FBM, X)" — the
examples are in the label so the category is obvious. Still a datalist, not a
locked dropdown: the field is free text and anything can be typed.

---

## 2026-08-20 — The cost prefill shipped broken: a silent no-op replace

**Symptom:** "I don't see these changes" — the add form still showed a blank
price for a Booster Box.

**Cause, and it is a process failure not a design one:** the edit that made
`chosenItem` carry `productType` was applied with a plain string replace and
NO assertion. The anchor no longer matched (the picker had been rewritten in
the same session), so it silently did nothing. Every other piece was in
place — the browse row carried `product_type`, `applyDefaultCost()` existed,
`showChosen()` called it — but the one link that copied the field across was
missing, so the lookup was always `undefined`.

**The tests did not catch it** because they asserted the PIECES existed, not
that they connected. `test_costdefaults.py` now walks the whole chain:
browse row -> runPick mapping -> choosePicked -> chosenItem -> the lookup ->
showChosen calling it -> both routes passing `default_costs`.

**Also fixed while here:** "Buy more" from an existing position now prefills
too, and the Catalog's own add-to-portfolio panel uses the same defaults.

**Standing rule, restated because it keeps biting:** never use a string
replace on source without asserting the anchor matched, and verify after
writing. Four separate silent no-ops this session.

---

## 2026-08-20 — Sale % shortcuts were only on the Sell panel

**Symptom:** "where are the preset buttons for % of market to sell" — they
existed, but on the SELL panel (opened by the Sell button on a position
row), not on the add/edit form's "If you've sold it" section, which is where
someone recording a past sale looks first.

**Fix:** the same 75 / 80 / 85 / Other buttons on the form's sale price. The
market price to work from comes from whichever route reached the form:
  * adding from the picker — the browse row's `market_price`
  * editing a lot — the lot's `unit_price`
  * "Buy more" on a position — the position's `unit_price`
All three now set it, verified by simulating each path.

**Second bug in the same screenshot:** editing a lot showed "Filled in with
the usual retail price" above a figure that came from the member's own saved
lot. The note was left over from a previous add and is now cleared in
`editLot`.

**Rounding note:** the browser and Python disagree on an exact half-cent
(212.50 x 85% = 180.625 -> JS 180.63, Python 180.62). It does not matter —
this is a suggested price the member can edit, and what is stored is what the
form submits — but tests should avoid tie values rather than encode one
engine's answer.

---

## 2026-08-20 — Collectr import shipped: paste, not link

**Status before:** `collectr_import.py` was committed but had NO routes and
NO UI. It was unreachable. Flagged at the time, then overtaken by other work.

**Why it cannot be a link.** Measured, not assumed: a server-side GET of a
share URL returns 81KB containing **zero holdings** — no "Qty:", no product
names. Collectr renders everything client-side from
`api-v2.getcollectr.com`, which answers **401** without the app's own auth
header. Extracting that header from their bundle would be circumventing an
access control and is refused. So the text the member can see is the only
complete source we can legitimately read.

**What shipped:** an "Import from Collectr" button on each portfolio opening
a paste box. `read_any()` sniffs showcase text vs CSV. Preview shows what
matched and what was skipped, with the reason; nothing is written until the
member confirms.

**The import re-matches server-side** from the pasted text rather than
trusting ids from the browser — this writes to someone's holdings, and a
hand-edited payload could otherwise attach any catalog row at any quantity.

**Imported lots leave `unit_cost` blank on purpose**, so the retail default
for the type (or market price) fills it and it is flagged as an estimate.
The showcase shows current value, never what was paid.

**Parser detail worth keeping:** blocks are cut on the "Qty: n" line and read
backwards to the "$" value line. Page furniture above the first item (menus,
the totals strip, sort/filter controls) is discarded by cutting at the LAST
chrome line rather than trying to recognise every one. A bare money line must
NOT be treated as chrome — an item's own value line is the anchor.

---

## 2026-09-11 — Restock alert preferences: `/monitor-alerts-setup`

**Decided:** A member page where people choose which products ping them when
Zephyr posts a restock. This app writes rows to `product_subscriptions`; the
bot that reads them and sends the pings **does not exist yet** and is a
separate feature in `ava_bot`. Additive to Zephyr's own role pings, which are
untouched.

**CROSS-REPO: `ava_dashboard` creates and owns a table `ava_bot` will read.**
That is new — until now this app only owned tables the bot ignores
(`terms_acceptance`, `dashboard_sessions`, `user_preferences`). The DDL lives
in `monitor_alerts.py` on the usual startup-ensure pattern. **The vault
contract at `Reference/data-system.md` still needs this added** — it could
not be edited from this session (the vault wasn't on `--add-dir`).

**Schema deviates from the handoff spec in three ways, deliberately:**
- **`tcg TEXT` dropped, `channel_ids BIGINT[]` added.** Scoping to the
  monitor channel a restock posts in is exact. The proposed game taxonomy was
  a guess at how Zephyr names products, and the list it came from was defined
  for the For Sale forum tags — a different feature. Jeffrey's call: pick the
  channel, type the keyword.
- **`store_filter` dropped entirely** (revised same day, see below).
- **`dedupe_key` added** — a normalized signature (keyword lowercased,
  channels and stores sorted) with `UNIQUE (user_id, dedupe_key)`. Duplicates
  are refused by the index, not by a read-then-write, so two fast clicks
  can't both land. The bot can ignore this column.

**EMPTY ARRAY MEANS "ANY", NOT "NONE".** `channel_ids = '{}'` is every
monitor channel; `stores = '{}'` is every store. This is the one piece of
meaning the bot must share — a matcher treating empty as "matches nothing"
would silently kill most alerts, since most are unfiltered.

**No per-user cap** (explicit call). Payload sizes are still bounded —
keyword length, array lengths — but that is input validation, not a limit on
how many alerts someone may keep.

**`last_matched_at` is the bot's column.** This app only ever reads it, and
the page shows "Not matched yet" until the matcher exists. **The mockup's
"matches this week" stat was dropped**: the schema holds one overwritten
timestamp, so that number has no source and would have been invented.

**Gated on `get_current_user`, which 403s role-less "sample" sessions.** An
alert targets a Discord user id in a premium monitor channel, so one saved by
an account without the role could never fire. Paying subscribers are excluded
for the same reason — no Discord id to ping.

**Channel list comes from `MONITOR_CHANNELS` env** as `id:Label` pairs,
matching how every other Discord id here is configured (`REQUIRED_ROLE_ID`,
`MOD_ROLE_IDS`, `INVENTORY_ROLE_IDS`). Not yet populated — until it is, the
page says so and an alert watches every channel. **Store list is queried live
from `locations.store_type`**, never hardcoded, so a new chain appears on its
own; `locations` still has no CREATE TABLE in either repo, so that query
deliberately mirrors the one the map already runs.

**REVISED THE SAME DAY, after seeing it run:**
- **The store filter is gone.** Zephyr's monitor channels ARE the stores —
  one channel per retailer — so a separate store filter asked the same
  question twice and could contradict the channel it sat next to. The
  `stores TEXT[]` column is no longer in the DDL. A table already created
  keeps the column (NOT NULL DEFAULT `'{}'`, so inserts omitting it succeed);
  it is deliberately NOT auto-dropped, since a startup hook should not drop
  columns. Clean up by hand with
  `ALTER TABLE product_subscriptions DROP COLUMN IF EXISTS stores;`
- **Direct message delivery removed as a choice.** Every alert is a channel
  ping. `delivery` is no longer read from the request — a hand-crafted
  `delivery: "dm"` is ignored rather than honoured, or the UI would be
  offering less than the API accepts. The column and its CHECK stay, so
  turning DMs back on is a UI change rather than a migration.
- **A blank "only under" stores 9999.00 rather than NULL**
  (`DEFAULT_MAX_PRICE_USD`), so every alert carries a real number and the
  bot never special-cases a missing cap. Rows written before this may still
  hold NULL, so the matcher should tolerate both.
- **Channels render one per row** with checkboxes, not wrapping chips — 26
  of them wrapped was unreadable.
- **`match_all BOOLEAN` added** — "alert me for everything", a checkbox under
  the keyword box. An explicit column, NOT a sentinel: an empty keyword would
  already match everything through `strpos(x, '') > 0`, which is true but far
  too easy to break by accident, and `'*'` would collide with a real product
  name. When it is set the keyword is blanked rather than kept, so no row
  carries a word that has no effect. It is part of `dedupe_key`, so a
  wildcard and a keyword alert with the same filters don't collide.

**Nav: main nav, not the "Nexus Playground" dropdown.** That group is the
card-tools suite the subscription sells; this is a Discord-member restock
feature and belongs next to Map and Status.

---

## 2026-10-05 — Restock joins use ava_bot's `location_id`; PA/TX/FL regions

Cross-repo change (decision logged in ava_bot MEMORY.md, "Store identity: `location_id` on activity records"). ava_bot now writes `location_id` (-> locations.id) on restock_reports and command_logs, so two regions can each have an "Arlington" Target without their history mixing.

- The four restock/command-log joins to `locations` (admin regional contributors leaderboard ×2, /api/restocks, the store map's restock query) go through `_restock_locations_join` / `_cmdlog_locations_join`: by id when the row has one; id-less rows (older records, online) match by name only when that name belongs to a single location, so an old record of a shared name isn't counted for both regions. Plain equality joins (no OR) so Postgres can hash-join.
- **Deploy-order safe:** `_location_ids_ready` checks information_schema for the columns (re-checked every 10 min until present) and uses the original name-only joins until the bot has added them — following this repo's "never assume a column exists" rule.
- `STATE_LABELS` / `VALID_REGIONS` gain PA (Pennsylvania), TX (Texas), FL (Florida) — those regions were rejected with 400 before. Rejected deriving the list from `SELECT DISTINCT state` for now: the labels are display text the bot doesn't store.

## 2026-10-20 — Auto-delete rule editor: "*" gaps and dashes

Cross-repo change (decision logged in ava_bot MEMORY.md, "Auto-delete rules: "*" gaps and dashes as spaces"). The bot now reads a "*" between words as up to 3 other words within one line or list item, and dashes as spaces.

- `term_problem()` refuses what the bot would skip: a "*" with no word on one side, or a term that's only dashes. Saved terms get canonical `a * b` spacing (`_gap_spacing`). `_read_conditions` marks stored rules with such terms unusable, matching the bot.
- "Test a post" (templates/auto_delete_rules.html) mirrors the bot: `norm` turns dashes into spaces, `postText` keeps line breaks, `contains` builds the same gap regex (`GAP_CHAR` excludes space, newline, NUL and `, ; / | + & •`). The chip input rejects bad "*" placement immediately; the short-word warning checks each side of a "*". The hint explains "*" and dashes.
- Parity: 6,000 random posts/terms gave identical results here and in the bot; both refuse the same terms.

## 2026-10-24 — Online restock channel renamed: `retailers-online-restocks`

Cross-repo change (decision logged in ava_bot MEMORY.md, "Batch 2 of the code review"). The bot's online restock channel was renamed from `online-restock-information` to `retailers-online-restocks`. `restock_reports.channel_name` holds the channel's name when the restock was saved, so online restocks since the rename slipped past every "leave out online channels" filter. Jeffrey: add the new name everywhere.
- All 5 `channel_name NOT IN (...)` lists in main.py now also leave out `retailers-online-restocks`; the old name stays for older rows.
- Same change in the bot (daily summary, all 9 leaderboard queries), so both still leave out the same channels.

## 2026-10-31 — Lighter watermark on phones and tablets

Members said the username watermark drowned out the dashboard on mobile. On small or touch screens (width under 768px, or `(hover: none) and (pointer: coarse)`), `drawWatermark` on the Dashboard, Map and Status pages now:
- spaces names by their measured width + 44px, rows 64px apart, every other row shifted half a step (was a fixed 72x48px grid, so names ran into each other);
- draws at 20% (light) / 14% (dark), down from 50% / 30%.

Desktop is unchanged (only mobile was asked). Text stays 12px so a cropped screenshot still shows a readable name, which is the watermark's job (leak tracing, Terms section 8). Rejected: smaller text (harder to read in a leaked screenshot) and fewer copies (a cropped card could miss the name).

## 2026-10-31 — Riftbound in the catalog, sealed tab and portfolios

Riftbound (Riot's League of Legends TCG) sits alongside Pokémon, from TCGGO's "Riftbound Prices API" on RapidAPI (`riftbound.py`, key `RIFTBOUND_API_KEY`). Same tables as Pokémon, `game = 'riftbound'`: catalog_cards, sealed_products, tracked_cards/price_snapshots. Jeffrey chose each of these:

- **Main price: TCGplayer's market price; Cardmarket's 7-day average where TCGplayer has none.** `price_source` records which (`tcgplayer` / `cardmarket`). His first pick was Cardmarket's 7-day average, made when the docs suggested only European prices; changed once live data showed TCGplayer prices and ids on most cards (352 of 354 in Origins).
- **Pro plan ($9.90/mo, 2,500 requests/day), whole game refreshed daily.** `per_page` is ignored (always 20), so a full pass is ~95 requests. Rejected: free plan (100/day) with every card refreshed every other day.
- **`version` is part of catalog_cards' identity.** Same name + number + rarity exists twice as different versions (Ezreal 082b V.3/V.4). New unique index `idx_catalog_cards_identity_v2`; the old one is dropped (built first, so the table is never without one). Rejected: folding version into rarity (the rarity filter would fill with "Showcase · V.3" combinations).
- **Full portfolio support**, not catalog-only.

How it works / why:
- **The API's TCGplayer figure is TCGplayer's US price divided by a fixed 1.17**, though labelled EUR — 17 of 20 cards matched TCGplayer's own market price at exactly 1.17x. Multiplied back by 1.17 (`RIFTBOUND_TCGPLAYER_USD_PER_EUR`, in case TCGGO changes it). Rejected: today's ECB rate, which read 4-5% low. Cardmarket figures are real euros and use the day's ECB rate (Frankfurter, no key).
- **Daily sync, "due" read from the DB** (`_run_riftbound_sync`): a set is re-fetched once its rows are 20h old, so redeploys never re-spend requests and a cut-short run resumes where it stopped. Admin "Update Riftbound now" forces it.
- **Portfolio prices cost nothing extra**: a tracked card's daily snapshot is copied from its catalog row, joined on the new `source_id` (TCGGO's card id) — never re-matched by name. History comes from `/history-prices` once per newly tracked card (capped 25/run). Snapshot sources `riftbound-tcgplayer` / `riftbound-cardmarket` are separate scoring families.
- **tracked_cards' unique key has no version**, so when two catalog versions share name + number in a set, rarity and version are folded into the tracked card's number ("082b (Showcase · V.4 - Showcase)"). Rejected: changing tracked_cards' unique key, which every Pokémon insert path's ON CONFLICT depends on.
- **Riftbound adds send the catalog row id; the server reads the card from it** (`_riftbound_add_fields`) and ignores client-sent names.
- Pokémon's retail defaults for sealed (`DEFAULT_SEALED_COST`) are not applied to Riftbound; a blank price falls back to market value.
- The admin sealed **purge is now Pokémon-only** — `portfolio_lots.sealed_id` cascades, so a purge would have destroyed members' Riftbound holdings.
- **CSP `img-src` gains `https://images.tcggo.com`** (images only; URLs checked against that host before they're stored, like PPT_IMAGE_HOSTS).
- The `game` CHECKs on the three tables are widened at startup by `catalog.widen_game_check`: the constraint is looked up rather than its name guessed, and drop + add share a transaction (race-tested: 6 concurrent boots x 15 trials, 0 failures).

API doc mismatches: `per_page` ignored; history is `/history-prices`, not `/riftbound/history-prices`, and has no 7-day average; many rows have empty `rarity` (taken from `version` instead).

Not included: the grading calculator and Tracker Management's set import stay Pokémon-only.

Shared DB: ava_bot's card_identifier reads catalog_cards with `game = 'pokemon'`, so new rows, columns and the index swap don't affect it. Recorded in data-system.md, which didn't list catalog_cards as bot-read before.

## 2026-11-01 — Guest catalog window: Pokémon 4 sets, Riftbound 3 main sets

Guests and role-less Discord members (the guest tier) see a smaller slice of the Catalog. Jeffrey's call:
- **Pokémon: newest 4 main sets** (`GUEST_CATALOG_VISIBLE_SETS`, was 8). This partly reverses the earlier widening from 3 to 8, whose reason was that a cold visitor's first search often landed on a hidden set and read as broken. 4 is a deliberate trade toward keeping more behind the premium role.
- **Riftbound: newest 3 main sets**, its own setting (`GUEST_RIFTBOUND_VISIBLE_SETS`) so the two never move together. Today that's Radiance, Vendetta and Unleashed.
- **"Main set" for Riftbound excludes promos, collections and bundles** (`riftbound.is_main_set`, a word match on the set name). Without it the T1 2025 Worlds Champion Collection and Secret Garden Bundle would take two of the three slots. The set picker uses the same rule, so those two now sit under "Promos & extras".

Unchanged: the window counts only sets that are released and stocked (same as Pokémon), and the Sealed tab has no guest limit for either game. The Grading Calculator's guest window stays at 5 sets, now wider than the Catalog's.

## 2026-11-01 — Riftbound in the Grading Calculator and Tracker Management; game registry; 1.17 watch

Jeffrey asked for Riftbound in the Grading Calculator and Tracker Management, prep for One Piece's catalog, and a monthly euro-rate update. His choices:

- **Watch the API's TCGplayer number instead of a monthly rate update.** The Cardmarket conversion already uses the ECB rate, refreshed every 6 hours. The fixed piece is the 1.17 the API divides TCGplayer's dollar price by. Each sync fetches every due set *before* writing, compares each card's new API figure with the dollar price stored last time, and if the catalog shifted as one, the number changed: it's recorded in `price_factor_changes` (new, dashboard-owned) and used from then on (`riftbound.detect_factor_change`, `main._check_riftbound_factor`). The test is a *spike*: on an ordinary day many cards keep exactly yesterday's price; when the number changes, that spike moves to a new percentage and nothing stays put. A market rally spreads out instead of spiking. Tested on synthetic catalogs down to 20% of cards unmoved. Rejected: a monthly ECB rate (the API doesn't use it, so prices would read 4-5% low today) and a monthly check against TCGplayer's own price (the only source found is their website's internal endpoint, unofficial and likely against their terms). Known blind spot: a change smaller than 1% isn't caught, and a move where literally every card changed by the same amount would be read as the API's number.
- **Game registry (`games.py`), not a generic refresh job.** One list of games and their features. Allowed-game checks, every page's game picker, the scanner's game names, and the add / import / grading paths for games priced from their catalog read from it. Riftbound's daily sync stays Riftbound-specific: designing a generic sync around one API's shape would be a guess until One Piece's API is chosen. Rejected: a checklist only (One Piece would still touch every place Riftbound did).
- **Imported Riftbound cards are priced even when nobody holds them.** Pokémon prices only referenced cards because each price costs a PPT credit; a Riftbound price is a free copy from the catalog, so `run_riftbound_snapshots` no longer filters on "referenced". History lookups still cost requests and stay capped at 25 cards per run.

How it works:
- **Grading Calculator:** Riftbound sets and cards come from catalog_cards (no API cost). The ungraded price is the catalog's (TCGplayer market, or the Cardmarket fallback), outranking eBay's asking price. Graded prices are eBay asking prices only: the Riftbound API's graded field is empty on every card seen, and PPT's sold prices and population are Pokémon-only. eBay is searched as "Riftbound <name> <code>" — listings rarely carry the API's set names. Guests get the Catalog's Riftbound window (3 main sets), checked against the card's real set, and need a card the catalog holds.
- **Photo scanner:** the prompt now knows Riftbound. Its cards print a set code ("OGN-066/298"), not a set name, so a scan is placed by its number first (`/api/grading-calculator/find-card`). Matching the scanned set name would guess between "Origins Main Set", "Origins: Promos" and "Origins Proving Grounds".
- **Tracker Management:** the Riftbound set import reads catalog_cards. There's no 250-card cap (that guards a bad external response), and cards to leave out are sent by catalog id, because versions share a number. The single-card search has a game picker. Riftbound cards still count toward MAX_TRACKED_CARDS, though they cost no PPT credits.
- **Reset history** on a Riftbound card now re-pulls its history at the next sweep (`card_tracker.forget_riftbound_history`). Before, it waited for a redeploy.

## 2026-11-02 — Monitor alerts: exception words ("but not if the name contains")

Cross-repo change (linked from ava_bot MEMORY.md, "Product alerts: 'but not if the name contains' words"). Jeffrey asked for "match all except xyz, in regex".

**Decided: plain exception words, not regex.** A comma-separated box under the keyword. Any one word in the product name stops the alert. Matching works like the keyword: case-insensitive, anywhere in the name. It applies to keyword alerts and "everything" alerts alike (his call), so "151" except "japanese, jp" pings for English 151 only.
- Rejected **regex**: most members don't know it, a typo silently matches nothing or everything, Postgres's flavour differs from what people copy off regex sites, and a bad pattern runs against every restock for every alert in the bot's matcher.
- Rejected **the auto-delete rules' "*" gap**: it can't be done in the bot's single SQL match query without moving matching into Python. It can be added later if members ask for word-order patterns.

How:
- `exclude_keywords TEXT[] NOT NULL DEFAULT '{}'` on `product_subscriptions`, added by BOTH apps' startup ALTERs. Either may create the table, and the bot's matcher reads it.
- `monitor_alerts.parse_excludes` takes a list or one comma string, drops case-insensitive duplicates, and applies the keyword's 2-100 character rule, up to 20 words. It **refuses a word that's part of the keyword** ("151 booster" except "booster" would never fire), the kind of mistake that otherwise looks like a broken bot.
- `dedupe_key` appends `not:<sorted words>` only when there are exceptions, so existing alerts keep their stored keys.
- Bot: `NOT EXISTS (SELECT 1 FROM unnest(exclude_keywords) x WHERE x <> '' AND strpos(lower($1), lower(x)) > 0)`. The `x <> ''` guard matters because `strpos(anything, '') > 0` is true.
- Tested against Postgres with the bot's query read from its file: "151 except japanese, jp" skips "Pokemon 151 Japanese Booster Box" and "SV 151 Booster Box (JP)" and still matches "Pokemon Mini Tin 151".
- **Deploy order:** the bot first or together. Exceptions saved before the bot's update would be ignored, and the member would still be pinged.

## 2026-11-09 — Dashboard picks up Discord role changes (member_roles re-check, branch claude/role-refresh)

Cross-repo with ava_bot (decision logged there, "Dashboard access follows Discord roles"). Access used to be computed only in the OAuth callback and frozen in the 7-day cookie, so new Monitor/Intel buyers saw the sample until re-login and lapsed members kept premium for up to 7 days.
- `_apply_member_roles(session, user, role_ids)` holds all the role rules; the OAuth callback and the re-check both use it, so they can't drift. Rules unchanged.
- `session["roles_at"]` is set at login (just before the Discord role fetch). `RoleRefreshMiddleware` (added just before SessionMiddleware so it runs inside it) reads `member_roles` (bot-owned) for logged-in Discord users; if `updated_at > roles_at` it re-applies roles. in_guild FALSE = no roles (ADMIN_USER_IDS keep admin). No row = session unchanged. Pre-deploy sessions (no roles_at) re-check once.
- ~30 s per-user cache (max 5000), one shared in-flight query per user; skips static/health/guest/anonymous. Table missing → logged once, check paused 10 min; other DB errors → paused 60 s; a failed check never changes the session.
- Deny-listed non-member on re-check → signed out (login refuses them with the restricted message). Chosen over a sample session because login gives deny-listed users no sample access.
- "Refresh my access": `/refresh-access?next=` goes back through Discord login; the validated local return path rides in the HMAC-signed OAuth state (old 3-part states still verify). Link sits under the "Get Intel or Monitor role" button on the 4 sample pages.
- Rejected: a FastAPI dependency (access is read from the session in templates and routes without a user dependency); calling Discord per request/timer; shorter cookie.
- Tested: 54 checks (tests/test_role_refresh.py, local Postgres); cross-checked against the bot's real upsert. Not tested in a browser or against live Discord/Whop.

## 2026-11-20 — Photo scanner reads Lorcana and Gundam (branch claude/scan-lorcana-gundam)

Cross-repo with ava_bot ("card ID reads the shared catalog", logged there). The bot's card identifier is moving to the shared catalog for One Piece, Riftbound, Lorcana and Gundam, and the website scanner should recognise the same games.
- **Scanner prompt** now knows `lorcana` and `gundam`. Lorcana: number before the slash ("123/204 • EN" -> "123"), name as "Title - Subtitle" to match how lorcana.py stores it. Gundam: the printed code as is ("GD01-001"), name without code or rarity. Rules and output keys for existing games are untouched.
- **games.py:** `scan_name` added for both, so `from_scan` maps them.
- **find-card** (`/api/grading-calculator/find-card`) handles Lorcana's quirks: numbers restart in every set, so the name narrows the search before the 25-row cap; leading zeros are ignored; the normal print is chosen over the foil (foil is its own row). Other games' matching is unchanged.
- **On the page:** the Grading Calculator is the only place with the scanner, and grading is still off for Lorcana and Gundam (not enabled, deliberately). A Lorcana or Gundam scan fills the name, set and number boxes and says "Scanned a Lorcana card — this calculator covers ..., so nothing was auto-matched." No grading was switched on.
- Not done: Gundam reprints keep their original number in a later set, so find-card finds two sets and answers "no single match"; and two prints of one Gundam number in the same set pick the first row. Left as is until the bot or page needs better.
- Tests: tests/test_scan_games.py (real Postgres in its own schema, mocked Anthropic client).

## 2026-11-30 — "This week" open to free users, limited to the newest sets (branch weekly-nav-access)

The This week page was members and paying accounts only, and only the Card Tracker and Catalog menus linked to it. Request: link it from every page, and give free users the same set limits as the Catalog.
- **Access now matches /catalog.** Members and paying accounts see every set. Guests (/guest) and role-less Discord accounts see the guest tier. Nobody signed in still goes to sign-in. The demo redirect to /sample-card-tracker is gone. Discord users now get the same terms check as the Catalog.
- **Free tier = the Catalog's guest set ceiling, per game** (`_catalog_guest_ceiling`, Pokémon English + Japanese). `_weekly_guest_rows` in main.py keeps only rows whose Catalog card is in an allowed set, takes the first 15 of each list and re-ranks them from 1. Rows with no Catalog card behind them (some tracked cards) are left out, since they can't be placed in a set. If the set lookup fails, free users see nothing rather than everything.
- **Chosen: B "Deeper lists".** `weekly_report.STORE_SIZE` (env `WEEKLY_STORE_SIZE`, default 100) rows are stored per list, and `LIST_SIZE` (15) stays the display size. Members get rank ≤ 15. Free users get the first 15 from their sets, so their lists stay full.
  - Rejected **A**, filtering the stored top 15: free lists would often be nearly empty, because the biggest moves are often in older sets.
  - Rejected **C**, a separate stored guest report: two builds to keep in step, for no gain over filtering at read time.
- **Free users get no "Cards I track"** (they have no tracker), no rebuild button, and the Catalog's guest nav. They also get a note that the lists cover the newest sets only, with a sign-in link for guests and the role link for role-less accounts.
- **Nav:** "This week" sits after Tracker in every Nexus Playground menu (21 templates), and there's a tile on guest_home. landing.html has no menu, so it's unchanged.
- Reports built before this change hold only 15 rows per list, so free users' lists for those weeks are short until the week is rebuilt ("Rebuild this week", admin) or the next Monday build runs.
- Tests (scratchpad, local Postgres): it_weekly (44 checks, store depth); it_weekly_tiers (41 checks, real app + sessions for member, paying account, role-less, guest and signed-out users); it_backfill (22); unit tests (41). Checked in the browser at desktop and phone width.

## 2026-12-01 — Round 4: one shared set of controls, "C · Framed" (branch ui-controls-framed)

Request: redesign the buttons and interaction controls. Three directions were drawn on the design canvas (page "Round 4 · Buttons and controls"); the user picked **C · Framed**.
- **Chosen: C · Framed.** Pill buttons and fields wearing the Field notes double outline (a 2px border plus an inner hairline). Hover lifts a button 1px; keyboard focus adds the yellow `--hl` halo *and* keeps the blue `--link` outline, since the halo alone has too little contrast on the cream background. Not-ready buttons go dashed and grey.
  - Rejected **A · Press buttons** (outlined, with a solid edge underneath): too heavy for the busy filter bars on Restocks, Catalog and Card tracker.
  - Rejected **B · Menu cursor** (flat, with the menu pointer on hover): the lightest, but buttons don't read as clickable until you point at them, and On/Off pairs instead of switches would have meant markup changes on every settings form.
- **One place for the look.** The "Controls" section at the end of `static/css/region.css` now styles `.btn` and its variants, `.btn-group`/`.view-toggle`/`.rm-viewswitch`/`.seg` (pick one), `.cat-tab`, `.clear-filters-btn`, text fields, drop-downs, tick boxes, round choices and sliders. 22 templates lost their own copies (191 edits, made by a script that checked each one matched exactly once). Pages keep only layout rules (widths, margins).
- **Plain `.btn` is now the outlined one everywhere; `.btn-primary` is filled.** Five pages (catalog, grading_calculator, inventory, tips, monitor_alerts) used plain `.btn` as the filled button, so their plain buttons got `btn-primary` added in the markup to keep the same emphasis. The picker's "Cancel" on the catalog was left outlined on purpose.
- **Fields and tick boxes use `:where()`** so they have zero specificity: any page rule for a special field (a price box inside a table, the table-header filters, the chip-entry box) still wins. Those dense table controls were left compact on purpose.
- **Sizes:** `--ctl-h` 40px desktop / 44px phones, `--ctl-h-sm` 34px / 40px for compact buttons (`.btn-sm`, toolbar buttons). This is a deliberate step down from the canvas's 44px-everywhere, because 44px controls made the desktop filter bars too tall; phones still get 44px.
- **Tick boxes are drawn by the stylesheet** (`appearance: none`) so they match in all three looks. The tick scales with the box, so page sizes still work. Rules that set `width: auto` on tick boxes were changed to real sizes, because an `appearance: none` box with auto width has no size. `[hidden]` is guarded for every class that now gets a display value.
- **Not changed:** `terms.html` (the gate page keeps its own accept/decline buttons and their enable logic), page-specific icon buttons (`.icon-btn`, `.link-btn`, `.scan-icon-btn`), and the auto-delete tag chips. No CSP, header, route, role or admin check was touched. `region.css` is now `?v=5`.
- Checked in the browser: Restocks, Catalog (Day and Night), Alerts and Grading calculator (Night) at desktop width; This week, Map and Inventory at phone width. A script measured every control on 11 pages (Catalog, This week, Alerts, Card tracker, Grading calculator, Tips, Inventory, Portfolios, Auto-delete rules, Tracker admin, Raffle wheel) and found no zero-size tick boxes or squashed buttons. Fixes from that pass: the catalog row actions got a tighter table size, map tracks hug their buttons on phones, and hint text uses regular weight so it does not look typed. Tests: traffic 117/117, body_limit 12/12, role_refresh 55/55, scan_games 26/26, catalog_search 40/40. The verify matrix matches the baseline.
