import os
import io
import csv
import time
import math
import hmac
import asyncio
import hashlib
import secrets
import logging
import httpx
import asyncpg
import re
import json
import base64
from decimal import Decimal
from datetime import datetime, timedelta
from contextlib import asynccontextmanager
from zoneinfo import ZoneInfo
from collections import defaultdict
from urllib.parse import urlsplit
from fastapi import FastAPI, Request, HTTPException, Depends
from fastapi.responses import HTMLResponse, RedirectResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.sessions import SessionMiddleware
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.exceptions import HTTPException as StarletteHTTPException
from slowapi import Limiter
from slowapi.errors import RateLimitExceeded
from anthropic import AsyncAnthropic
from PIL import Image
from dotenv import load_dotenv
from content_size_limit_asgi import ContentSizeLimitMiddleware

from card_tracker import (ensure_card_tracker_schema, sync_watchlist, run_ingest,
                          run_ppt_ingest, run_scoring, MAX_TRACKED_CARDS,
                          run_ppt_backdate, BACKDATE_DAY_CHOICES, BACKDATE_MAX_CARDS,
                          VALID_GAMES, MAX_USER_PORTFOLIO_CARDS, auto_backdate_new_card,
                          refresh_one_card, TRACKER_COLUMN_KEYS, DEFAULT_VISIBLE_COLUMNS,
                          run_riftbound_snapshots, catalog_card_identity,
                          catalog_set_identities, forget_riftbound_history,
                          run_catalog_snapshots, run_all_catalog_snapshots,
                          catalog_snapshot_games)
import card_scoring
import set_import
import price_sources
import grading_roi
import grading_tiers
import grading_sets
import catalog
import card_eras
import population
import inventory
import billing
import collectr_import
import portfolios
import tips
import monitor_alerts
import auto_delete_rules
import riftbound
import optcg
import lorcana
import gundam
import games
import traffic
import weekly_report
import weekly_backfill

load_dotenv()

logger = logging.getLogger("dashboard")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s"
)


class _RedactSecretsFilter(logging.Filter):
    """Strip API keys out of logged URLs.

    httpx logs every request line at INFO including the full query string, so
    a vendor that authenticates via a query param (?t=<token>, ?key=<key>)
    would otherwise write its own credential into the logs on every call. No
    currently-wired vendor does this (PPT and eBay both use an Authorization
    header), but it's cheap insurance against the next one that does.
    """
    _PATTERN = re.compile(r"([?&](?:t|token|key|api_key|apikey)=)[^&\s\"']+",
                          re.IGNORECASE)

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            msg = record.getMessage()
        except Exception:
            return True
        if "=" in msg:
            redacted = self._PATTERN.sub(r"\1<redacted>", msg)
            if redacted != msg:
                record.msg = redacted
                record.args = ()
        return True


for _noisy in ("httpx", "httpcore"):
    logging.getLogger(_noisy).addFilter(_RedactSecretsFilter())

def get_real_ip(request: Request) -> str:
    """Real client IP behind Railway's proxy.

    Railway's edge sets X-Real-IP to the true client address (it matches the
    left-most X-Forwarded-For entry). Both are populated by the edge from the
    actual connection, so a client cannot forge them past it. Fall back to the
    left-most X-Forwarded-For entry, then the socket peer.
    """
    real_ip = request.headers.get("X-Real-IP")
    if real_ip and real_ip.strip():
        return real_ip.strip()
    forwarded_for = request.headers.get("X-Forwarded-For")
    if forwarded_for:
        parts = [p.strip() for p in forwarded_for.split(",") if p.strip()]
        if parts:
            return parts[0]
    return request.client.host if request.client else "unknown"


# ---- Card tracker: daily scheduled ingest (11pm America/New_York) ----
# In-process asyncio loop rather than a separate Railway cron service or a
# new scheduler dependency — this app is a single long-lived web dyno, so a
# sleep-until-next-run loop started at startup is the lowest-friction option
# and needs nothing new in requirements.txt.
CARD_TRACKER_SCHEDULE_HOUR = 23    # 11pm, America/New_York
CARD_TRACKER_SCHEDULE_MINUTE = 0

def _seconds_until_next_tracker_run() -> float:
    eastern = ZoneInfo("America/New_York")
    now = datetime.now(eastern)
    target = now.replace(hour=CARD_TRACKER_SCHEDULE_HOUR, minute=CARD_TRACKER_SCHEDULE_MINUTE,
                         second=0, microsecond=0)
    if target <= now:
        target += timedelta(days=1)
    return (target - now).total_seconds()

async def _card_tracker_daily_scheduler(app: FastAPI) -> None:
    while True:
        wait_s = _seconds_until_next_tracker_run()
        logger.info("Card tracker: next scheduled ingest in %.0f min (11pm America/New_York)",
                    wait_s / 60)
        await asyncio.sleep(wait_s)
        st = _tracker_refresh_state(app)
        if st["running"]:
            logger.warning("Card tracker: skipping scheduled ingest — a refresh "
                           "(manual or scheduled) is already running")
            continue
        st.update(running=True, started_at=datetime.utcnow().isoformat() + "Z",
                  finished_at=None, result=None, error=None)
        logger.info("Card tracker: starting scheduled daily ingest")
        await _run_tracker_refresh(app)


# ---- Card tracker: gap-filling price sweep ----
# The nightly ingest alone cannot guarantee a price per card per day: this is
# an in-process scheduler, so a Railway restart near 11pm silently skips that
# night, and a rate limit part-way through drops whatever came after it.
#
# The sweep closes both holes. run_ppt_ingest only prices cards with NO
# snapshot for the current UTC day, so running it repeatedly is idempotent and
# costs nothing extra — a card already priced today is skipped. Eight passes a
# day therefore cost the same credits as one, while recovering from restarts,
# throttles and transient per-card failures within hours instead of never.
CARD_SWEEP_INTERVAL_S = float(os.getenv("TRACKER_SWEEP_INTERVAL_S", str(3 * 3600)))
# Let the app finish booting (and the catalog backfill get a head start) before
# spending any quota.
CARD_SWEEP_START_DELAY_S = float(os.getenv("TRACKER_SWEEP_START_DELAY_S", "90"))


async def _snapshot_catalog_game(pool, game: str) -> int:
    """Today's price for one game's catalog-priced tracked cards (Lorcana,
    Gundam, One Piece), copied from the catalog, then re-score if any were
    added. Never raises: the callers are syncs and sweeps that have other work
    to finish. Returns how many snapshots were added."""
    try:
        added = (await run_catalog_snapshots(pool, game))["snapshots"]
        if added:
            await run_scoring(pool)
        return added
    except Exception:
        logger.exception("Catalog snapshots failed for %s", game)
        return 0


async def _card_price_sweep(app: FastAPI) -> None:
    """Fill today's price gaps, then re-score if anything was added."""
    pool = app.state.db
    result = await run_ppt_ingest(pool)
    # Riftbound's daily price is copied from the catalog (no per-card calls),
    # so this costs nothing unless a card is tracked for the first time and
    # needs its history. Here so a card added mid-day is priced within a sweep.
    try:
        rb = await run_riftbound_snapshots(pool)
    except Exception:
        logger.exception("Price sweep: Riftbound snapshots failed")
        rb = {"snapshots": 0, "backdated": 0}
    # Lorcana, Gundam and One Piece (cards added from the catalog) are copied
    # from the catalog the same way, free. Own try/except: one game's failure
    # must not stop the others or the re-score below.
    try:
        cat = await run_all_catalog_snapshots(pool)
    except Exception:
        logger.exception("Price sweep: catalog snapshots failed")
        cat = {"snapshots": 0, "by_game": {}}
    if result["snapshots"] or rb["snapshots"] or rb["backdated"] or cat["snapshots"]:
        # Scores are pure DB math — no quota — so keep them in step with the
        # prices the sweep just added rather than waiting for the nightly.
        await run_scoring(pool)
    return result


async def _card_price_sweep_scheduler(app: FastAPI) -> None:
    await asyncio.sleep(CARD_SWEEP_START_DELAY_S)
    while True:
        try:
            st = _tracker_refresh_state(app)
            if st["running"]:
                logger.info("Price sweep: a refresh is running — skipping this pass")
            else:
                result = await _card_price_sweep(app)
                logger.info("Price sweep: %d new snapshot(s), %d/%d Pokemon card(s) "
                            "priced today", result["snapshots"],
                            result["priced_today"], result["total"])
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Price sweep failed — retrying next interval")
        await asyncio.sleep(CARD_SWEEP_INTERVAL_S)


# "This week" report: every few hours, keep the catalog's weekly price rows
# current and build the week's lists once they are due (Monday afternoon UTC
# onward, once per week). Reads only data the app already stores.
WEEKLY_REPORT_START_DELAY_S = 10 * 60
WEEKLY_REPORT_INTERVAL_S = 3 * 60 * 60


async def _weekly_report_scheduler(app: FastAPI) -> None:
    await asyncio.sleep(WEEKLY_REPORT_START_DELAY_S)
    while True:
        try:
            captured = await weekly_report.capture_catalog_week(app.state.db)
            logger.info("Weekly report: %s catalog price(s) captured", captured)
            if await weekly_report.report_due(app.state.db):
                summary = await weekly_report.generate_report(app.state.db)
                logger.info("Weekly report: built week %s (%s row(s))",
                            summary.get("week"), summary.get("rows"))
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Weekly report failed — retrying next interval")
        await asyncio.sleep(WEEKLY_REPORT_INTERVAL_S)


# Past weeks for the catalog's weekly prices, from the price APIs we already
# use (One Piece, Pokémon, Riftbound), so the catalog lists don't take weeks
# to fill in. Each card is fetched once, within per-game daily budgets (see
# weekly_backfill). When a pass adds weeks and this week's report already
# exists, it's rebuilt so the new history shows up.
WEEKLY_BACKFILL_START_DELAY_S = 15 * 60


async def _weekly_backfill_scheduler(app: FastAPI) -> None:
    await asyncio.sleep(WEEKLY_BACKFILL_START_DELAY_S)
    while True:
        try:
            summary = await weekly_backfill.run_backfill(app.state.db)
            if summary.get("weeks"):
                this_week = weekly_report.week_start(datetime.utcnow())
                if await weekly_report.latest_week(app.state.db) == this_week:
                    rebuilt = await weekly_report.generate_report(app.state.db)
                    logger.info("Weekly backfill: rebuilt week %s (%s row(s))",
                                rebuilt.get("week"), rebuilt.get("rows"))
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Weekly backfill failed — retrying next interval")
        await asyncio.sleep(WEEKLY_REPORT_INTERVAL_S)


@asynccontextmanager
async def lifespan(app: FastAPI):
    secret = os.getenv("SESSION_SECRET", "")
    if not secret or len(secret) < 32:
        raise RuntimeError("SESSION_SECRET env var must be set and at least 32 characters long")
    # application_name labels this app's connections in Postgres's own logs
    # and pg_stat_activity (app=ava_dashboard), so they can be told apart
    # from the bot's — both share the one database.
    app.state.db = await asyncpg.create_pool(
        DATABASE_URL, min_size=2, max_size=10,
        server_settings={"application_name": "ava_dashboard"})
    try:
        await ensure_card_tracker_schema(app.state.db)
    except Exception:
        logger.exception("Card tracker schema ensure failed — /card-tracker may be unavailable")
    try:
        await catalog.ensure_catalog_schema(app.state.db)
        # Before anything prices a Riftbound card — the nightly sweep's
        # history lookups use it too, not only the sync.
        await _load_riftbound_factor(app.state.db)
    except Exception:
        logger.exception("Catalog schema ensure failed — /catalog may be unavailable")
    try:
        # Its own step: the One Piece API's request counter and cache tables.
        await optcg.ensure_optcg_schema(app.state.db)
    except Exception:
        logger.exception("One Piece schema ensure failed — the One Piece sync may be unavailable")
    try:
        # Its own step: Lorcana's cached set list lives in the same cache table.
        await lorcana.ensure_lorcana_schema(app.state.db)
    except Exception:
        logger.exception("Lorcana schema ensure failed — the Lorcana sync may be unavailable")
    try:
        # Its own step: Gundam's cached set list lives in the same cache table.
        await gundam.ensure_gundam_schema(app.state.db)
    except Exception:
        logger.exception("Gundam schema ensure failed — the Gundam sync may be unavailable")
    # Move stored One Piece pictures onto the image proxy on every start, not
    # only when a sync is due: a sync can be weeks away, and until it runs the
    # old links fail in the browser. One UPDATE, no API requests, never raises.
    moved = await optcg.repoint_images(app.state.db)
    if moved > 0:
        logger.info("Startup: moved %d One Piece card image(s) to the image proxy", moved)
    # Its own step, after the table exists: can be refused (logged inside)
    # without costing anything but search speed. Never raises.
    if await catalog.ensure_catalog_search_indexes(app.state.db):
        logger.info("Catalog search indexes ready")
    try:
        # After the catalog and tracker schemas: it reads both.
        await weekly_report.ensure_weekly_schema(app.state.db)
        await weekly_backfill.ensure_backfill_schema(app.state.db)
    except Exception:
        logger.exception("Weekly report schema ensure failed — /weekly may be unavailable")
    try:
        await population.ensure_population_schema(app.state.db)
    except Exception:
        logger.exception("Population schema ensure failed — grading calculator population "
                         "reports may be unavailable")
    try:
        await inventory.ensure_inventory_schema(app.state.db)
    except Exception:
        logger.exception("Inventory schema ensure failed — /inventory may be unavailable")
    try:
        await tips.ensure_tips_schema(app.state.db)
    except Exception:
        logger.exception("Tips schema ensure failed — /tips may be unavailable")
    try:
        await billing.ensure_billing_schema(app.state.db)
    except Exception:
        logger.exception("Billing schema ensure failed — paid accounts may be unavailable")
    try:
        await monitor_alerts.ensure_monitor_alerts_schema(app.state.db)
    except Exception:
        logger.exception("Monitor alerts schema ensure failed — "
                         "/monitor-alerts-setup may be unavailable")
    try:
        # Its own step: the request log. If this fails the site still runs;
        # rows just can't be saved until the tables exist.
        await traffic.ensure_traffic_schema(app.state.db)
    except Exception:
        logger.exception("Traffic schema ensure failed — /admin/traffic may be unavailable")
    scheduler_task = asyncio.create_task(_card_tracker_daily_scheduler(app))
    # Background, never awaited: seeding the catalog must not delay startup or
    # take the app down if PPT is unreachable.
    catalog_backfill_task = asyncio.create_task(_catalog_backfill_startup(app))
    # Same reasoning: geocoding is an external call and shouldn't block boot,
    # or take the app down if Google Geocoding is unreachable/not yet enabled.
    tips_geocode_backfill_task = asyncio.create_task(_tips_geocode_backfill_startup(app))
    # Runs shortly after boot, which is also the catch-up for a night the
    # 11pm ingest missed because the process restarted.
    price_sweep_task = asyncio.create_task(_card_price_sweep_scheduler(app))
    catalog_price_sweep_task = asyncio.create_task(_catalog_price_sweep_scheduler(app))
    # Checks every couple of hours, fetches only what's past its daily age.
    riftbound_sync_task = asyncio.create_task(_riftbound_sync_scheduler(app))
    # Weekly: the One Piece card list is cached for 7+ days by design.
    one_piece_sync_task = asyncio.create_task(_one_piece_sync_scheduler(app))
    # Daily: Lorcast asks for its data to be kept at least 24 hours.
    lorcana_sync_task = asyncio.create_task(_lorcana_sync_scheduler(app))
    # Daily: TCGCSV is rebuilt once a day and asks for one sync a day.
    gundam_sync_task = asyncio.create_task(_gundam_sync_scheduler(app))
    # Traffic log: copies the in-memory request buffer into the database every
    # few seconds, and keeps the hourly totals and old-row clean-up going.
    traffic_flush_task = asyncio.create_task(traffic.run_flusher(app))
    traffic_maintenance_task = asyncio.create_task(traffic.run_maintenance(app))
    # Every few hours: weekly catalog prices, then the week's lists when due.
    weekly_report_task = asyncio.create_task(_weekly_report_scheduler(app))
    weekly_backfill_task = asyncio.create_task(_weekly_backfill_scheduler(app))
    try:
        yield
    finally:
        scheduler_task.cancel()
        catalog_backfill_task.cancel()
        tips_geocode_backfill_task.cancel()
        price_sweep_task.cancel()
        catalog_price_sweep_task.cancel()
        riftbound_sync_task.cancel()
        one_piece_sync_task.cancel()
        lorcana_sync_task.cancel()
        gundam_sync_task.cancel()
        traffic_flush_task.cancel()
        traffic_maintenance_task.cancel()
        weekly_report_task.cancel()
        weekly_backfill_task.cancel()
        # Save whatever is still buffered before the pool goes away. Never raises.
        await traffic.flush_now(app.state.db)
        await app.state.db.close()


# No /docs, /redoc or /openapi.json: they published every route, admin ones
# included, to anyone. Nothing in the app or its pages uses them.
app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

# ---- Static assets ----
# Brand assets (favicon, app icons, the Open Graph banner). Self-hosted, which
# the existing CSP already allows via img-src 'self' — no security change.
# Mounted only if the directory exists: StaticFiles raises on a missing
# directory, and a branding folder must never be able to stop the app booting.
# Absolute origin for Open Graph tags. og:image MUST be absolute — a relative
# path is silently ignored by unfurl crawlers — and request.base_url can't be
# trusted here because Railway terminates TLS at the proxy, so it can report
# http://. Env-overridable so a custom domain is config, not a code change.
PUBLIC_BASE_URL = os.getenv(
    "PUBLIC_BASE_URL", "https://www.nexuscardco.com").rstrip("/")
# Length of the free trial Stripe applies to a new subscription. A card is
# still collected up front, so the trial converts on its own when it ends.
STRIPE_TRIAL_DAYS = int(os.getenv("STRIPE_TRIAL_DAYS", "7"))

OG_TITLE = "Nexus Card Co — Restock Dashboard"
OG_DESCRIPTION = ("Historical restock data, store maps, card prices and analytics "
                  "for the TCG community, built around our Discord server.")

# link-unfurl bots (Discord, Slack, etc.) never carry a session cookie, so
# every protected page's normal 302-to-login chain runs all the way through
# to Discord's own OAuth authorize page — and the crawler renders THAT
# page's branding ("Discord — Group Chat That's All Fun & Games") instead of
# ours. login_redirect_or_preview() below intercepts known preview bots and
# hands back our own OG tags directly instead of redirecting them, so a
# shared dashboard link always previews as Nexus Card Co. Real visitors are
# unaffected — they still get the normal redirect to Discord OAuth.
LINK_PREVIEW_BOT_MARKERS = ("discordbot", "slackbot", "twitterbot", "facebookexternalhit",
                           "telegrambot", "whatsapp", "linkedinbot", "skypeuripreview",
                           "vkshare", "redditbot", "embedly")

def _is_link_preview_bot(request: Request) -> bool:
    ua = (request.headers.get("user-agent") or "").lower()
    return any(marker in ua for marker in LINK_PREVIEW_BOT_MARKERS)

def login_redirect_or_preview(request: Request, title: str = None, description: str = None):
    """Drop-in replacement for RedirectResponse("/login") on any route gated
    behind a Discord session. A detected link-preview bot gets our own OG
    tags rendered directly (no redirect followed); anyone else gets the
    normal login redirect, unchanged."""
    if _is_link_preview_bot(request):
        return templates.TemplateResponse(request, "og_preview.html", {
            "request": request,
            "base_url": PUBLIC_BASE_URL,
            "og_title": title or OG_TITLE,
            "og_description": description or OG_DESCRIPTION,
            "og_url": f"{PUBLIC_BASE_URL}{request.url.path}",
        })
    return RedirectResponse("/login")

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
if os.path.isdir(STATIC_DIR):
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
else:
    logger.warning("No static/ directory — brand assets will 404")

# ---- Rate limiter ----
def rate_limit_key(request: Request) -> str:
    """Key an authenticated request on its Discord user id — stable regardless
    of IP — rather than get_real_ip(). Railway's edge header behavior
    (X-Real-IP / X-Forwarded-For) isn't guaranteed trustworthy in every
    deployment/rollout state, so a limit keyed on IP alone can be bypassed by
    rotating the header on every request; a real Discord identity can't be
    rotated the same way. Guests have no identity yet, so they still fall
    back to IP here — the guest tier's actual cost control against IP
    spoofing is the scan endpoint's own global + per-IP daily counters
    (_guest_scan_take), not this rate limiter.
    """
    user = request.session.get("user")
    if user and user.get("id"):
        return f"user:{user['id']}"
    # A paid account is an identity too — one that costs money to rotate, so
    # it's a better key than a spoofable IP header. It also stops a
    # subscriber's usage counting against everyone else on the same NAT.
    account_id = request.session.get("account_id")
    if account_id:
        return f"acct:{account_id}"
    return f"ip:{get_real_ip(request)}"

limiter = Limiter(key_func=rate_limit_key)
app.state.limiter = limiter


async def _rate_limited(request: Request, exc: RateLimitExceeded):
    """Same 429 as slowapi's own handler, but worded for people and under
    "detail", which is the field every page shows. slowapi's {"error": ...}
    reply was invisible to the pages ("Something went wrong")."""
    return JSONResponse(
        {"detail": "You're doing that too often. Please wait a few minutes and try again."},
        status_code=429)


app.add_exception_handler(RateLimitExceeded, _rate_limited)


# ---- Bad input that used to surface as a 500 ----
# A body that isn't JSON (request.json()), or a value Postgres refuses (an id
# past the int range, a NUL character in text, a date out of range) is the
# sender's mistake, not a server fault. Answer 400 in plain English and log a
# one-line warning instead of a traceback.
BAD_INPUT_MESSAGE = "Some of what was sent isn't valid. Check it and try again."


async def _bad_json(request: Request, exc: json.JSONDecodeError):
    logger.warning("Unreadable JSON body on %s %s", request.method, request.url.path)
    return JSONResponse({"detail": BAD_INPUT_MESSAGE}, status_code=400)


async def _bad_db_value(request: Request, exc: asyncpg.exceptions.DataError):
    logger.warning("Database refused a value on %s %s: %s", request.method,
                   request.url.path, str(exc)[:200])
    return JSONResponse({"detail": BAD_INPUT_MESSAGE}, status_code=400)


app.add_exception_handler(json.JSONDecodeError, _bad_json)
app.add_exception_handler(asyncpg.exceptions.DataError, _bad_db_value)
# e.g. liking a tip that doesn't exist, or a photo for a missing module.
app.add_exception_handler(asyncpg.exceptions.ForeignKeyViolationError, _bad_db_value)

# ---- Security headers ----
class SecurityHeadersMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request, call_next):
        response = await call_next(request)
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
        response.headers.setdefault("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
        response.headers.setdefault("Permissions-Policy", "geolocation=(), camera=(), microphone=()")
        response.headers.setdefault("Content-Security-Policy",
            "default-src 'self'; "
            "script-src 'self' 'unsafe-inline' https://maps.googleapis.com https://maps.gstatic.com "
            "https://unpkg.com https://cdnjs.cloudflare.com; "
            "style-src 'self' 'unsafe-inline' https://unpkg.com; "
            # tcgplayer-cdn: card images for the catalog's grid view. The URLs
            # are stored exactly as PokemonPriceTracker returns them
            # (price_sources._ppt_image_url, which accepts only https on this
            # host) — this entry and PPT_IMAGE_HOSTS must stay in step.
            # images.tcggo.com: Riftbound card images, same arrangement with
            # riftbound.IMAGE_HOSTS (https on that host only, checked before
            # the URL is stored). Images only — no script or connect access.
            # optcg-api.arjunbansal-ai.workers.dev: One Piece card images come
            # from the OPTCG API's public image proxy, same arrangement with
            # optcg.IMAGE_HOSTS (https on that host only, checked before the URL
            # is stored). Bandai's own host blocks other sites via CORP, so it
            # isn't used.
            # cards.lorcast.io: Lorcana card images, same arrangement with
            # lorcana.IMAGE_HOSTS (https on that host only, checked before the
            # URL is stored).
            # Gundam card images are on tcgplayer-cdn.tcgplayer.com too
            # (gundam.IMAGE_HOSTS), so they need no entry of their own.
            "img-src 'self' data: blob: https://cdn.discordapp.com https://images.pokemontcg.io "
            "https://tcgplayer-cdn.tcgplayer.com https://images.tcggo.com "
            "https://optcg-api.arjunbansal-ai.workers.dev https://cards.lorcast.io "
            "https://api.scryfall.com https://db.ygoprodeck.com https://www.optcgapi.com "
            "https://maps.googleapis.com https://maps.gstatic.com https://assets.pokemon.com; "
            "connect-src 'self' https://maps.googleapis.com; "
            "font-src 'self' data:; "
            # frame-src back to 'none' — Tips, Tricks, and Guide's locations
            # used to embed Google's Maps Embed iframe per-location; that's
            # gone now in favor of one Maps JavaScript API map per module
            # (script-src/connect-src above), so nothing needs framing at all.
            "frame-ancestors 'none'; frame-src 'none'; "
            "object-src 'none'; base-uri 'self';"
        )
        return response

# ---- CSRF (double-submit cookie) ----
# Defense-in-depth: a security review found no working CSRF exploit today —
# every state-changing route reads a JSON body, which forces a CORS
# preflight on any cross-origin fetch, and there's no CORS allowlist
# configured at all, so the browser already blocks the real request before
# it's sent. This is the second layer in case either of those ever changes
# (a future CORS addition, a legacy browser, a same-site subdomain
# compromise). No server-side token storage needed: cross-origin JS can't
# read OR set this app's cookies (same-origin policy), so a forged request
# simply has no way to produce a header that matches the cookie. The cookie
# is minted client-side by static/csrf.js, which also attaches it as a
# header to every same-origin fetch automatically — no template needed to
# know this exists.
CSRF_COOKIE_NAME = "csrf_token"
CSRF_HEADER_NAME = "X-CSRF-Token"
CSRF_SAFE_METHODS = {"GET", "HEAD", "OPTIONS", "TRACE"}
# Paths exempt from CSRF because the caller is a server, not a browser, and so
# can't hold our token. EVERY path here must carry its own authentication —
# the Stripe webhook authenticates by HMAC signature
# (billing.verify_webhook_signature), which is the only thing standing between
# a stranger with this URL and a free subscription. Do not add a path here
# unless it independently proves who is calling.
CSRF_EXEMPT_PATHS = {"/api/billing/webhook"}

class CSRFMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        if (request.method not in CSRF_SAFE_METHODS
                and request.url.path not in CSRF_EXEMPT_PATHS):
            cookie_token = request.cookies.get(CSRF_COOKIE_NAME)
            header_token = request.headers.get(CSRF_HEADER_NAME)
            if not cookie_token or not header_token or not secrets.compare_digest(
                    # Bytes: compare_digest raises on non-ASCII strings.
                    cookie_token.encode("utf-8", "surrogatepass"),
                    header_token.encode("utf-8", "surrogatepass")):
                return JSONResponse(
                    {"detail": "Missing or invalid CSRF token. Reload the page and try again."},
                    status_code=403)
        return await call_next(request)

# ---- Discord role re-check (shared member_roles table) ----
# Access (member / mod / regions / ...) is worked out from Discord roles at
# login and kept in the 7-day session cookie. ava_bot keeps member_roles up to
# date (Whop grants and removes Monitor/Intel roles), and this middleware
# re-applies a user's roles whenever that table says they changed after the
# session last looked. Contract (the bot creates the table):
#   member_roles(user_id BIGINT PRIMARY KEY, role_ids BIGINT[] NOT NULL,
#                in_guild BOOLEAN NOT NULL, updated_at TIMESTAMPTZ NOT NULL)
# with updated_at moving ONLY when a member's roles or membership change.
#
# Middleware rather than a Depends: access is read straight from the session in
# many places (templates, is_demo, require_*, allowed_regions) and not every
# route has a user dependency, so a dependency would miss some. It must sit
# INSIDE SessionMiddleware (request.session), so it is added just before it —
# add_middleware puts the newest one outermost.
#
# Failure policy: any problem (table missing, DB down) leaves the session as it
# is. A missing table disables the check and retries every ROLE_TABLE_RETRY_S.
ROLE_CACHE_TTL_S = 30
ROLE_CACHE_MAX = 5000
ROLE_TABLE_RETRY_S = 600
ROLE_ERROR_RETRY_S = 60
ROLE_CHECK_SKIP_PREFIXES = ("/static/", "/health", "/favicon")
# user_id -> (expires_at monotonic, (updated_at epoch seconds, role_ids, in_guild) | None)
_role_cache: "dict[int, tuple[float, tuple | None]]" = {}
_role_inflight: "dict[int, asyncio.Future]" = {}
_role_check = {"disabled_until": 0.0, "missing_logged": False}


async def _fetch_member_roles(pool, user_id: int):
    """One member_roles lookup, cached ~ROLE_CACHE_TTL_S per user. Returns
    (updated_at epoch seconds, [role id strings], in_guild), None when the bot
    has no row for them, or the string "skip" when the check is off/failed."""
    now = time.monotonic()
    if now < _role_check["disabled_until"]:
        return "skip"
    hit = _role_cache.get(user_id)
    if hit and hit[0] > now:
        return hit[1]
    pending = _role_inflight.get(user_id)
    if pending is not None:          # parallel requests share one query
        return await asyncio.shield(pending)
    fut = asyncio.get_running_loop().create_future()
    _role_inflight[user_id] = fut
    result = "skip"
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT role_ids, in_guild, updated_at FROM member_roles "
                "WHERE user_id = $1", user_id)
        if _role_check["missing_logged"]:
            logger.info("member_roles table is now available — role re-check enabled")
            _role_check["missing_logged"] = False
        result = (None if row is None else
                  (row["updated_at"].timestamp(),
                   [str(r) for r in row["role_ids"]], bool(row["in_guild"])))
        if len(_role_cache) >= ROLE_CACHE_MAX:
            for k in [k for k, v in _role_cache.items() if v[0] <= now] or \
                     [next(iter(_role_cache))]:
                _role_cache.pop(k, None)
        _role_cache[user_id] = (now + ROLE_CACHE_TTL_S, result)
    except asyncpg.UndefinedTableError:
        _role_check["disabled_until"] = now + ROLE_TABLE_RETRY_S
        if not _role_check["missing_logged"]:
            _role_check["missing_logged"] = True
            logger.warning("member_roles table not found — role re-check is off; "
                           "retrying every %d min", ROLE_TABLE_RETRY_S // 60)
    except Exception:
        _role_check["disabled_until"] = now + ROLE_ERROR_RETRY_S
        logger.exception("member_roles lookup failed — role re-check paused for %ds",
                         ROLE_ERROR_RETRY_S)
    finally:
        _role_inflight.pop(user_id, None)
        fut.set_result(result)
    return result


class RoleRefreshMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        path = request.url.path
        if "session" in request.scope and not path.startswith(ROLE_CHECK_SKIP_PREFIXES):
            session = request.session
            user = session.get("user")
            pool = getattr(request.app.state, "db", None)
            # Keyed on the Discord user alone: a leftover "guest" flag on a
            # Discord session must not switch the re-check off.
            if user and user.get("id") and pool is not None:
                try:
                    found = await _fetch_member_roles(pool, int(user["id"]))
                    if (isinstance(found, tuple)
                            and found[0] > session.get("roles_at", 0)):
                        _, role_ids, in_guild = found
                        # Left the server -> no roles at all (admins still keep
                        # their ADMIN_USER_IDS access, as at login).
                        _apply_member_roles(session, user, role_ids if in_guild else [])
                        if "user" in session:      # not signed out by the deny list
                            session["roles_at"] = found[0]
                        else:
                            logger.info("Deny-listed user %s signed out by role re-check",
                                        user.get("id"))
                except Exception:
                    logger.exception("Role re-check failed — session left unchanged")
        return await call_next(request)


app.add_middleware(SecurityHeadersMiddleware)
app.add_middleware(CSRFMiddleware)
app.add_middleware(RoleRefreshMiddleware)   # before SessionMiddleware = inside it
app.add_middleware(
    SessionMiddleware,
    secret_key=os.getenv("SESSION_SECRET"),
    max_age=60 * 60 * 24 * 7,   # 7 day session
    https_only=os.getenv("HTTPS_ONLY", "true").lower() != "false",
    same_site="lax",            # "lax" required for OAuth redirect flow
)


REQUEST_TOO_LARGE_MESSAGE = "That upload is too large. Please try a smaller photo or file."


class RequestTooLarge(StarletteHTTPException):
    """ContentSizeLimitMiddleware instantiates its exception_cls with a single
    positional message string (bytes read vs. limit). That text goes to the
    log; the visitor gets REQUEST_TOO_LARGE_MESSAGE. Still an HTTPException
    so that, if it ever reaches FastAPI's handlers unwrapped, it is a 413."""
    def __init__(self, message: str):
        super().__init__(status_code=413, detail=REQUEST_TOO_LARGE_MESSAGE)
        self.log_message = message


class BodySizeLimitMiddleware(ContentSizeLimitMiddleware):
    """ContentSizeLimitMiddleware that answers its own limit error with a 413.

    The library raises RequestTooLarge from inside the body read (receive),
    and nothing on the way back up turns that into a 413:
      - our BaseHTTPMiddleware classes run every receive() inside an anyio
        task group, so the error comes out wrapped in an ExceptionGroup, which
        matches no Starlette handler -> 500;
      - on a route with a typed body, FastAPI catches the wrapped error while
        parsing and answers 400 "There was an error parsing the body".
    So this layer notes when its own limit trips (byte counting is still the
    library's), holds back whatever the app then tries to send, swallows the
    resulting error, and sends the 413 itself.
    """

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        counted_receive = self.receive_wrapper(receive)   # library's byte count
        too_large = False
        response_started = False

        async def receive_flagging():
            nonlocal too_large
            try:
                return await counted_receive()
            except RequestTooLarge:
                too_large = True
                raise

        async def send_unless_too_large(message):
            nonlocal response_started
            if too_large and not response_started:
                return          # the app's 400/500 for the aborted read; 413 below
            if message["type"] == "http.response.start":
                response_started = True
            await send(message)

        try:
            await self.app(scope, receive_flagging, send_unless_too_large)
        except Exception:
            if not too_large or response_started:
                raise           # unrelated error, or too late to send a 413
        if not too_large or response_started:
            return
        logger.warning("Request body over the %d-byte limit on %s %s",
                       self.max_content_size, scope.get("method"), scope.get("path"))
        response = JSONResponse({"detail": REQUEST_TOO_LARGE_MESSAGE},
                                status_code=413,
                                headers={"X-Content-Type-Options": "nosniff"})
        await response(scope, receive, send)


MAX_REQUEST_BODY_BYTES = int(os.getenv("MAX_REQUEST_BODY_BYTES", str(10 * 1024 * 1024)))
# Global, every route — not just the photo scanner. A client-supplied
# Content-Length header was never authoritative (it can be false or absent
# entirely with chunked transfer-encoding); this counts actual bytes off the
# ASGI receive stream as they arrive and aborts before the body is fully
# buffered, regardless of what the request claims about its own size.
app.add_middleware(BodySizeLimitMiddleware,
                   max_content_size=MAX_REQUEST_BODY_BYTES,
                   exception_cls=RequestTooLarge)
# Added LAST on purpose: add_middleware puts the newest one outermost, so the
# traffic log also sees requests the inner layers answer on their own (413 from
# the size limit, CSRF 403s). It only appends to an in-memory buffer.
app.add_middleware(traffic.TrafficLogMiddleware, ip_getter=get_real_ip)

templates = Jinja2Templates(directory="templates")
# Every page's game pickers are built from the one registry (games.py).
templates.env.globals["GAMES"] = games.for_templates()

# ---- Config ----
DATABASE_URL             = os.getenv("DATABASE_URL")
DISCORD_CLIENT_ID        = os.getenv("DISCORD_CLIENT_ID")
DISCORD_CLIENT_SECRET    = os.getenv("DISCORD_CLIENT_SECRET")
DISCORD_REDIRECT_URI     = os.getenv("DISCORD_REDIRECT_URI")
DISCORD_GUILD_ID         = os.getenv("DISCORD_GUILD_ID")
REQUIRED_ROLE_IDS        = {r.strip() for r in os.getenv("REQUIRED_ROLE_ID", "").split(",") if r.strip()}
DENY_ROLE_IDS            = {r.strip() for r in os.getenv("DENY_ROLE_IDS", "").split(",") if r.strip()}
# Server-mod role(s): may preview the /sample page even as full members.
MOD_ROLE_IDS             = {r.strip() for r in os.getenv("MOD_ROLE_IDS", "1406753334051737631").split(",") if r.strip()}
# all_mods: role-management group. A SEPARATE, broader set used only to open the
# invite-network page beyond admins. It is deliberately NOT MOD_ROLE_IDS — adding
# a role here does not grant any of the mod-only pages (those stay on MOD_ROLE_IDS).
ALL_MODS_ROLE_IDS        = {r.strip() for r in os.getenv("ALL_MODS_ROLE_IDS", "1481770294367748228,1406753334051737631").split(",") if r.strip()}
# Separate from every other role set on purpose: grants ONLY /inventory (the
# single-seller pick tool), not the card tracker or any admin page. Someone
# with this role but not an admin must not gain require_admin's wider reach.
INVENTORY_ROLE_IDS       = {r.strip() for r in os.getenv("INVENTORY_ROLE_IDS", "1528530585960710338").split(",") if r.strip()}
GOOGLE_MAPS_API_KEY      = os.getenv("GOOGLE_MAPS_API_KEY", "")
ANTHROPIC_API_KEY        = os.getenv("ANTHROPIC_API_KEY", "")
# Reused across requests instead of constructing a client per scan.
anthropic_client = AsyncAnthropic(api_key=ANTHROPIC_API_KEY) if ANTHROPIC_API_KEY else None
ACTIVE_INFORMANT_ROLE_ID = os.getenv("ACTIVE_INFORMANT_ROLE_ID", "")
ADMIN_USER_IDS           = {
    int(uid) for uid in os.getenv("ADMIN_USER_IDS", "").split(",") if uid.strip()
}
# Where a demo/no-role Discord account goes to get the community role — the
# sample pages' existing "Get premium access" CTA, and now also the Nexus
# Playground guest-tier disclaimers extended to demo accounts.
DEMO_UPGRADE_URL = os.getenv("DEMO_UPGRADE_URL", "https://whop.com/avatcg")
# The community server itself — shown on the landing page's access-tiers breakdown.
DISCORD_INVITE_URL = os.getenv("DISCORD_INVITE_URL", "https://discord.gg/paRbvUmtVS")

# LOOKBACK_ROLE_WEEKS: comma-separated role_id:max_position pairs.
# Positions 1-8 = weeks, 9-12 = 3m/4m/5m/6m (91/120/150/180 days).
# Users get the highest tier that matches any of their roles. Default = 1.
LOOKBACK_ROLE_WEEKS: dict[str, int] = {}
for _pair in os.getenv("LOOKBACK_ROLE_WEEKS", "").split(","):
    _pair = _pair.strip()
    if ":" in _pair:
        _rid, _pos = _pair.split(":", 1)
        try:
            LOOKBACK_ROLE_WEEKS[_rid.strip()] = int(_pos.strip())
        except ValueError:
            pass

STATE_LABELS = {
    "VA":   "NOVA",
    "CVA":  "CVA",
    "DC":   "DC",
    "WMD":  "Western MD",
    "CMD":  "Central MD",
    "SEMD": "South-Eastern MD",
    "Charm":"Charm MD",
    "TW":   "Tidewater",
    "WVA":  "Western VA",
    "PA":   "Pennsylvania",
    "TX":   "Austin",
    "DAL":  "Dallas",
    "HOU":  "Houston",
    "FL":   "Florida",
    "IL":   "Illinois",
    "CO":   "Colorado",
}
VALID_REGIONS = frozenset(STATE_LABELS.keys())

# ---- Regional viewers ----
# REGION_ACCESS_ROLES: role_id:REGION pairs, comma separated; one role may list
# several regions with "|" (e.g. "123:FL|TX"). A holder WITHOUT the member role
# may use the dashboard, map and status pages, but only for those regions, and
# as if they held ACTIVE_ROLE_ID (its restock lookback). Everything else stays
# at the non-member level: they remain is_demo() sessions, so every other
# member page and API keeps refusing them. Defaults: the Texas state and city
# roles -> TX. A member, or an admin, who also holds one keeps full access.
REGION_ACCESS_ROLES: dict[str, frozenset] = {}
for _pair in os.getenv(
        "REGION_ACCESS_ROLES",
        "1556394043506688121:TX,1557528075674067046:TX,"
        "1557526579926663338:TX,1557526527128768572:TX").split(","):
    _rid, _, _codes = _pair.strip().partition(":")
    _ok = frozenset(c.strip() for c in _codes.split("|") if c.strip() in VALID_REGIONS)
    if _rid.strip() and _ok:
        REGION_ACCESS_ROLES[_rid.strip()] = _ok
    elif _pair.strip():
        logger.warning("REGION_ACCESS_ROLES: skipping %r — needs role_id:REGION "
                       "with a known region code", _pair.strip()[:60])
ACTIVE_ROLE_ID = os.getenv("ACTIVE_ROLE_ID", "1493352786761613443").strip()


def allowed_regions(request: Request):
    """None means every region (a member or admin). Otherwise the only region
    codes this session may see — empty for an ordinary non-member, so a falsy
    result always means "no live data". Read from the session, which login
    sets; a role change takes effect at the next login, as for every role."""
    if not is_demo(request):
        return None
    return frozenset(r for r in request.session.get("regions") or ()
                     if r in VALID_REGIONS)


def check_region(request: Request, region: str) -> None:
    """403 when a regional viewer asks for a region outside their access."""
    allowed = allowed_regions(request)
    if allowed is not None and region not in allowed:
        raise HTTPException(status_code=403,
                            detail="Your access doesn't include that region.")

# ---- Store identity (shared DB with ava_bot) ----
# ava_bot stores `location_id` (-> locations.id) on restock_reports and
# command_logs so two regions can each have e.g. an "Arlington" Target without
# their history mixing. Joins use it when present; rows without one (older
# records, online callouts) match by name, but only when that name belongs to
# a single location. Until the bot has added the column, the original
# name-only joins are used — so this app can deploy before or after the bot.
_LOCATION_ID_STATE = {"ready": False, "checked_at": 0.0}
_LOCATION_ID_RECHECK_S = 600


async def _location_ids_ready(conn) -> bool:
    if _LOCATION_ID_STATE["ready"]:
        return True
    now = time.monotonic()
    if _LOCATION_ID_STATE["checked_at"] and now - _LOCATION_ID_STATE["checked_at"] < _LOCATION_ID_RECHECK_S:
        return False
    _LOCATION_ID_STATE["checked_at"] = now
    try:
        n = await conn.fetchval(
            "SELECT COUNT(DISTINCT table_name) FROM information_schema.columns "
            "WHERE column_name = 'location_id' AND table_name IN ('restock_reports', 'command_logs')"
        )
    except Exception:
        return False
    _LOCATION_ID_STATE["ready"] = (n == 2)
    return _LOCATION_ID_STATE["ready"]


_UNIQUE_LOCATION_NAMES = (
    "(SELECT LOWER(TRIM(store_type)) AS st, LOWER(TRIM(location)) AS loc, MIN(id) AS id "
    "FROM locations GROUP BY 1, 2 HAVING COUNT(*) = 1)"
)


def _restock_locations_join(ids_ready: bool, kind: str = "JOIN") -> str:
    """JOIN from restock_reports (alias rr) to locations (alias l)."""
    if not ids_ready:
        return (
            f"{kind} locations l "
            "ON LOWER(TRIM(l.location)) = LOWER(TRIM(rr.location)) "
            "AND LOWER(TRIM(l.store_type)) = LOWER(TRIM(rr.store_name))"
        )
    return (
        f"LEFT JOIN {_UNIQUE_LOCATION_NAMES} lu ON rr.location_id IS NULL "
        "AND lu.st = LOWER(TRIM(rr.store_name)) AND lu.loc = LOWER(TRIM(rr.location)) "
        f"{kind} locations l ON l.id = COALESCE(rr.location_id, lu.id)"
    )


def _cmdlog_locations_join(ids_ready: bool, kind: str = "JOIN") -> str:
    """JOIN from command_logs (alias cl, location = "location|store") to locations (l)."""
    if not ids_ready:
        return (
            f"{kind} locations l "
            "ON LOWER(TRIM(l.location)) = LOWER(TRIM(SPLIT_PART(cl.location, '|', 1))) "
            "AND LOWER(TRIM(l.store_type)) = LOWER(TRIM(SPLIT_PART(cl.location, '|', 2)))"
        )
    return (
        f"LEFT JOIN {_UNIQUE_LOCATION_NAMES} lu ON cl.location_id IS NULL "
        "AND lu.loc = LOWER(TRIM(SPLIT_PART(cl.location, '|', 1))) "
        "AND lu.st = LOWER(TRIM(SPLIT_PART(cl.location, '|', 2))) "
        f"{kind} locations l ON l.id = COALESCE(cl.location_id, lu.id)"
    )


# Region-limited reads (regional viewers) never match a record by a name that
# two locations share, even before the bot has added location_id — otherwise
# e.g. an Arlington, VA Target's history could land on an Arlington, TX Target.
def _restock_locations_join_strict(ids_ready: bool) -> str:
    if ids_ready:
        return _restock_locations_join(True)
    return (f"JOIN {_UNIQUE_LOCATION_NAMES} lu ON lu.st = LOWER(TRIM(rr.store_name)) "
            "AND lu.loc = LOWER(TRIM(rr.location)) JOIN locations l ON l.id = lu.id")


def _cmdlog_locations_join_strict(ids_ready: bool) -> str:
    if ids_ready:
        return _cmdlog_locations_join(True)
    return (f"JOIN {_UNIQUE_LOCATION_NAMES} lu "
            "ON lu.loc = LOWER(TRIM(SPLIT_PART(cl.location, '|', 1))) "
            "AND lu.st = LOWER(TRIM(SPLIT_PART(cl.location, '|', 2))) "
            "JOIN locations l ON l.id = lu.id")

# ---- Card Scanner Constants ----
MAX_IMAGE_BYTES = 3 * 1024 * 1024 + 500_000  # ~3.5 MB raw
MAX_DIMENSION   = 2048

EXTRACT_PROMPT = (
    "You are reading a trading card game card image. Extract the following and return "
    "ONLY a valid JSON object with no extra text, markdown, or code fences:\n\n"
    "{\n"
    '  "game": "one of: pokemon, magic, yugioh, one piece, riftbound, lorcana, gundam, other",\n'
    '  "name": "the card name exactly as printed — see formatting rules below",\n'
    '  "number": "the card number as printed (e.g. 045, OP01-001), without the set total — null if not visible",\n'
    '  "set": "the set or expansion name if visible, otherwise null",\n'
    '  "is_sp": false,\n'
    '  "is_manga": false,\n'
    '  "is_alt_art": false,\n'
    '  "promo_stamp": null\n'
    "}\n\n"
    "For the game field: use 'magic' for Magic: The Gathering, 'yugioh' for Yu-Gi-Oh!, "
    "'one piece' for One Piece TCG, 'pokemon' for Pokemon TCG, 'riftbound' for Riftbound "
    "(the League of Legends trading card game), 'lorcana' for Disney Lorcana, 'gundam' for the "
    "Gundam Card Game, or 'other' for anything else.\n\n"
    "For a Riftbound card, the number is printed at the bottom with a set code, like "
    "'OGN-066/298': return it as 'OGN-066', without the total.\n\n"
    "For a Lorcana card, the collector number is printed at the bottom-left like '123/204 • EN • 1'. "
    "Return only the number before the slash, as '123', without the total and without the language "
    "code. Enchanted and other cards numbered past the set total (e.g. '205/204') still return just "
    "'205'. The name is the bold title PLUS the subtitle printed under it, joined with ' - ' "
    "(e.g. 'Elsa - Spirit of Winter'); a card with no subtitle is just its title.\n\n"
    "For a Gundam Card Game card, the card number is a code like 'GD01-001' or 'ST01-001' "
    "printed at the bottom: return it exactly as printed. The name is the card's title only, "
    "without the code or rarity.\n\n"
    "promo_stamp: if the card artwork has a retailer or event stamp printed over it "
    "(e.g. 'GameStop', 'Target', 'Walmart', 'Best Buy', 'PAX', 'Pokemon Center'), set this "
    "to the stamp name as a string. Otherwise null. "
    "IMPORTANT: ignore any such stamp when reading the card name, number, set, and game — "
    "the stamp is not part of the card identity.\n\n"
    "=== ONE PIECE VARIANT DETECTION (set the relevant fields to true) ===\n\n"
    "is_sp — Special Parallel. True if ANY of these are visible on the card:\n"
    "  • A small 'SP' box or label printed to the left of the card number at the bottom (e.g. 'SP EB03-053').\n"
    "  • A circular stamp near the top-right corner containing the kanji '特' and/or the word 'SPECIAL'.\n"
    "The card will have normal full-color artwork. Either indicator alone is sufficient.\n\n"
    "is_manga — Manga Art. True if the card artwork is composed of manga comic panels, "
    "including speech bubbles, panel borders, screentone shading, or manga page layouts. "
    "The artwork looks like pages from the One Piece manga rather than a standard card illustration.\n\n"
    "is_alt_art — Alternate Art. True if there is a ★ (star) symbol printed above or next to "
    "the rarity designation in the bottom-right corner of the card.\n\n"
    "These three variants are independent — a card can be manga only, alt art only, SP only, or any combination.\n\n"
    "=== POKEMON NAME FORMATTING ===\n"
    "- GX cards: always use a hyphen → 'Mewtwo-GX', 'Charizard-GX'\n"
    "- EX cards: always use a hyphen → 'Charizard-EX', 'Darkrai-EX'\n"
    "- Mega/M EX cards: format as 'M [Name]-EX' → 'M Charizard-EX', 'M Rayquaza-EX'\n"
    "- V / VMAX / VStar / VUnion cards: always use a hyphen → 'Charizard-V', 'Charizard-VMAX'\n"
    "- ex (lowercase, modern era): no hyphen, lowercase → 'Charizard ex'\n\n"
    "The card number is usually at the bottom in a format like '5/62' or '192/165' or 'OP01-001'.\n"
    "For Pokemon cards, return the FULL number as printed including the set total (e.g. '5/62', '192/165'). "
    "Do NOT strip the slash or the total — both parts are needed to identify the exact set.\n\n"
    "=== POKEMON PROMO CARDS ===\n"
    "Some Pokemon cards are promos. You can tell because:\n"
    "  • A ★ (black star) symbol appears in the bottom-left OR bottom-right corner next to the card number.\n"
    "  • The card number uses a prefix-number format: 'SWSH260', 'XY77', 'XY-P123', 'SM-P456', 'SV-P789', 'BW-P45'.\n"
    "  • There is NEVER a slash in a promo number. 'XY77' is correct. 'XY/77' is WRONG. '77' alone is WRONG.\n"
    "IMPORTANT: Return the full promo number exactly as printed — prefix AND digits together (e.g. 'XY77', 'SWSH260'). "
    "Do NOT split it into a fraction. Do NOT drop the prefix. "
    "The ★ symbol and regulation mark letter (e.g. 'F', 'D', 'E') near the number are NOT part of the number — "
    "ignore them when reading the number field.\n\n"
    "For One Piece cards, if 'SP' appears immediately before the card number (e.g. 'SP EB03-053'), include the SP prefix "
    "in the number field exactly as printed (e.g. number: 'SP EB03-053') AND set is_sp to true."
)


# The type check before this only reads the upload's own data-URL label, which
# the sender controls, so Pillow must enforce the same four formats itself.
# Otherwise a "JPEG" that is really a PSD/TIFF/FPX reaches those decoders.
_PILLOW_FORMATS = ("JPEG", "PNG", "GIF", "WEBP")


def _compress_card_image(data: bytes) -> tuple[bytes, str]:
    try:
        img = Image.open(io.BytesIO(data), formats=_PILLOW_FORMATS).convert("RGB")
    except Exception:
        raise HTTPException(status_code=400, detail="Unsupported image type")
    w, h = img.size
    if w > MAX_DIMENSION or h > MAX_DIMENSION:
        img.thumbnail((MAX_DIMENSION, MAX_DIMENSION), Image.LANCZOS)
    quality = 85
    while quality >= 30:
        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=quality, optimize=True)
        compressed = buf.getvalue()
        if len(compressed) <= MAX_IMAGE_BYTES:
            return compressed, "image/jpeg"
        quality -= 10
    return compressed, "image/jpeg"


async def _claude_identify(client: AsyncAnthropic, image_bytes: bytes, media_type: str) -> dict:
    import asyncio
    if len(image_bytes) > MAX_IMAGE_BYTES:
        image_bytes, media_type = _compress_card_image(image_bytes)
    b64_image = base64.standard_b64encode(image_bytes).decode("utf-8")

    last_err = None
    for attempt in range(3):
        try:
            response = await client.messages.create(
                model="claude-sonnet-4-6",
                max_tokens=256,
                messages=[{
                    "role": "user",
                    "content": [
                        {"type": "image", "source": {"type": "base64", "media_type": media_type, "data": b64_image}},
                        {"type": "text", "text": EXTRACT_PROMPT},
                    ],
                }],
            )
            break
        except Exception as e:
            last_err = e
            if "overloaded" in str(e).lower() or "529" in str(e):
                logger.warning(f"Claude API overloaded, retry {attempt + 1}/3")
                await asyncio.sleep(2 ** attempt)
            else:
                raise
    else:
        raise last_err

    text = response.content[0].text.strip()
    if text.startswith("```"):
        parts = text.split("```")
        text = parts[1].lstrip("json").strip() if len(parts) > 1 else text
    return json.loads(text)


DISCORD_API = "https://discord.com/api/v10"
# Base OAuth URL — state is appended dynamically in /login to prevent CSRF
DISCORD_OAUTH_BASE_URL = (
    f"https://discord.com/oauth2/authorize"
    f"?client_id={DISCORD_CLIENT_ID}"
    f"&redirect_uri={DISCORD_REDIRECT_URI}"
    f"&response_type=code"
    f"&scope=identify+guilds.members.read"
)

# Scan endpoint — allowed image MIME types for Claude Vision
ALLOWED_MEDIA_TYPES = frozenset({"image/jpeg", "image/png", "image/gif", "image/webp"})

# Guests get free but metered access to the photo scanner, since it's the one
# call in Nexus Playground that spends real Claude API money per request
# (~1-1.5 cents/scan at current Sonnet pricing). Capped per-IP per-day rather
# than per-session: a session (cookie) resets the moment a guest clears it,
# so it can't carry a cost control on its own. In-process like the catalog
# backfill's trackers — a redeploy resets it, which is the generous direction.
GUEST_SCAN_DAILY_LIMIT = int(os.getenv("GUEST_SCAN_DAILY_LIMIT", "5"))
# Independent backstop: bounds TOTAL guest-scan spend across every guest
# combined, regardless of source IP. The per-IP cap above only holds if the
# client's IP is trustworthy (see get_real_ip / rate_limit_key) — Railway's
# edge header behavior isn't guaranteed to hold across every deployment and
# rollout state, so this is the real ceiling on worst-case daily Anthropic
# spend if IP-keying is ever defeated: default 500/day * ~1-1.5c ≈ $5-7.50.
GUEST_SCAN_GLOBAL_DAILY_LIMIT = int(os.getenv("GUEST_SCAN_GLOBAL_DAILY_LIMIT", "500"))
_guest_scan_counts: dict[str, tuple[str, int]] = {}
_guest_scan_global_count = ["", 0]   # [day, count] — mutable holder, no `global` needed


def _guest_scan_take(ip: str) -> tuple[bool, str]:
    """Consume one of today's guest scans for `ip`, checked against both the
    per-IP cap and the global cap. Returns (allowed, reason) — reason is ""
    when allowed, else "global" or "per_ip" for the caller's error message.
    The global cap is checked first since it's the one that still holds even
    if `ip` isn't a trustworthy key at all.
    """
    today = datetime.utcnow().date().isoformat()

    if _guest_scan_global_count[0] != today:
        _guest_scan_global_count[0] = today
        _guest_scan_global_count[1] = 0
    if _guest_scan_global_count[1] >= GUEST_SCAN_GLOBAL_DAILY_LIMIT:
        return False, "global"

    day, count = _guest_scan_counts.get(ip, (today, 0))
    if day != today:
        count = 0
    if count >= GUEST_SCAN_DAILY_LIMIT:
        return False, "per_ip"

    _guest_scan_counts[ip] = (today, count + 1)
    _guest_scan_global_count[1] += 1
    return True, ""


def _guest_scans_left(ip: str) -> int:
    """How many guest scans `ip` has left today, for the page's meter. Read
    only — never takes a scan. The smaller of the per-IP and global
    allowances, so the meter reads 0 when either cap would refuse the next
    scan. Display only: _guest_scan_take is still the actual gate."""
    today = datetime.utcnow().date().isoformat()
    day, count = _guest_scan_counts.get(ip, (today, 0))
    per_ip_left = GUEST_SCAN_DAILY_LIMIT - (count if day == today else 0)
    global_used = _guest_scan_global_count[1] if _guest_scan_global_count[0] == today else 0
    global_left = GUEST_SCAN_GLOBAL_DAILY_LIMIT - global_used
    return max(0, min(per_ip_left, global_left))

# ---- OAuth state helpers (stateless HMAC — no session cookie required) ----
# This avoids browser SameSite/ITP issues where the session cookie is not sent
# after a cross-site OAuth redirect round-trip.
def _oauth_secret() -> bytes:
    return os.getenv("SESSION_SECRET", "").encode()

# 10 minutes comfortably covers a real login (Discord's consent screen plus
# slow typing), while keeping a validly-signed state from staying usable
# indefinitely — same reasoning as SCAN_TOKEN_MAX_AGE_S below, which this was
# missing until a security review flagged the gap.
OAUTH_STATE_MAX_AGE_S = int(os.getenv("OAUTH_STATE_MAX_AGE_S", str(10 * 60)))

def make_oauth_state(next_path: str | None = None) -> str:
    """Return a signed state token: '<timestamp>.<nonce>.<hmac-sha256-hex>'.
    With *next_path* (already checked by _safe_next_path) it is
    '<timestamp>.<nonce>.<next-b64>.<hmac>' and the signature covers the path,
    so the page to return to survives the Discord round-trip without a cookie
    and cannot be swapped for another."""
    ts = str(int(time.time()))
    nonce = secrets.token_hex(24)
    msg = f"{ts}.{nonce}"
    if next_path:
        msg += "." + base64.urlsafe_b64encode(next_path.encode()).decode().rstrip("=")
    sig = hmac.new(_oauth_secret(), msg.encode(), hashlib.sha256).hexdigest()
    return f"{msg}.{sig}"

def verify_oauth_state(state: str | None) -> bool:
    """Return True iff *state* carries a valid, non-expired HMAC signature."""
    if not state or state.count(".") not in (2, 3):
        return False
    try:
        msg, sig = state.rsplit(".", 1)
        ts = msg.split(".", 1)[0]
        expected = hmac.new(_oauth_secret(), msg.encode(), hashlib.sha256).hexdigest()
        if not secrets.compare_digest(sig, expected):
            return False
        return (time.time() - int(ts)) <= OAUTH_STATE_MAX_AGE_S
    except Exception:
        return False

def oauth_state_next(state: str | None) -> str | None:
    """The return path carried by a state token, re-checked as local. Call only
    after verify_oauth_state(state) is True."""
    if not state or state.count(".") != 3:
        return None
    try:
        raw = state.split(".")[2]
        raw += "=" * (-len(raw) % 4)
        return _safe_next_path(base64.urlsafe_b64decode(raw).decode())
    except Exception:
        return None

# ---- Scan-page proof token (lightweight anti-automation friction) ----
# Not a CAPTCHA — no external service or account to provision. A signed,
# short-lived token minted only when the Grading Calculator page itself
# renders, which the client echoes back on /scan. A script hitting /scan
# directly (never having rendered the page) has no valid token to send.
# Reuses SESSION_SECRET like the OAuth state token above, with a distinct
# purpose tag baked into the signed message so one token can never be
# replayed as the other. Deliberately reusable within its window (not
# single-use) — a real guest scanning several cards in one visit shouldn't
# need to reload between each one; the actual per-scan cost control is
# _guest_scan_take above, not this token.
SCAN_TOKEN_MAX_AGE_S = int(os.getenv("SCAN_TOKEN_MAX_AGE_S", str(30 * 60)))

def make_scan_token() -> str:
    ts = str(int(time.time()))
    sig = hmac.new(_oauth_secret(), f"scan.{ts}".encode(), hashlib.sha256).hexdigest()
    return f"{ts}.{sig}"

def verify_scan_token(token: str | None) -> bool:
    if not token or "." not in token:
        return False
    try:
        ts, sig = token.split(".", 1)
        expected = hmac.new(_oauth_secret(), f"scan.{ts}".encode(), hashlib.sha256).hexdigest()
        if not secrets.compare_digest(sig, expected):
            return False
        return (time.time() - int(ts)) <= SCAN_TOKEN_MAX_AGE_S
    except Exception:
        return False

# ---- Helpers ----
def is_demo(request: Request) -> bool:
    """True if the session belongs to a role-less 'sample' viewer. Missing flag
    (pre-existing member sessions) defaults to full access."""
    return request.session.get("member", True) is False

def get_current_user(request: Request):
    user = request.session.get("user")
    if not user:
        raise HTTPException(status_code=401, detail="Not authenticated")
    # Sample/demo viewers never reach live-data endpoints.
    if is_demo(request):
        raise HTTPException(status_code=403, detail="Live data requires the member role.")
    return user


def get_dashboard_user(request: Request):
    """get_current_user, but also lets a regional viewer through. ONLY for the
    APIs behind the dashboard, map and status pages, and each of those must
    limit its results with allowed_regions()/check_region()."""
    user = request.session.get("user")
    if not user:
        raise HTTPException(status_code=401, detail="Not authenticated")
    if is_demo(request) and not allowed_regions(request):
        raise HTTPException(status_code=403, detail="Live data requires the member role.")
    return user


def get_current_discord_user(request: Request):
    """Any real Discord identity — full member OR role-less demo account —
    but not an anonymous guest. For features open to the whole Discord
    regardless of paid role (Tips, Tricks, and Guide), unlike get_current_user (members
    only, blocks demo) or get_current_user_or_guest (also allows anonymous
    guests)."""
    user = request.session.get("user")
    if not user:
        raise HTTPException(status_code=401, detail="Sign in with Discord to use this.")
    return user

# ---- Guest access (Nexus Playground only) ----
# A guest is a visitor with NO Discord identity at all — distinct from
# `is_demo`, which is a Discord-authenticated member without the community
# role. Guests exist only to reach Grading Calculator + Card Catalog, plus the
# read-only Card Tracker sample (require_trial_viewer). They never get a
# tracker portfolio of their own — that needs an owner, so it takes either a
# Discord member or a paid account (get_member_or_subscriber). Every other
# route still requires real Discord auth. Session-only, no DB row — clearing
# cookies or hitting /logout ends it, same as any other session flag.
GUEST_USER = {"id": None, "username": "Guest", "avatar": None, "guest": True}


def is_guest(request: Request) -> bool:
    return bool(request.session.get("guest"))


async def get_current_user_or_guest(request: Request):
    """Like `get_current_user`, but a guest session — OR a role-less Discord
    ("demo"/"sample") session — also passes, both at the guest tier.

    A demo session's real user dict is returned (not the anonymous
    GUEST_USER placeholder) with `guest: True` added, so every existing
    guest-tier restriction downstream (they all key off `user.get("guest")`)
    applies to demo accounts automatically, while logging/audit still sees
    their real Discord identity.

    Only wired into the Grading Calculator and Card Catalog APIs — every
    other endpoint keeps `get_current_user`, which still closes the door on
    both guest and demo sessions; the main dashboard stays members-only.
    """
    user = request.session.get("user")
    if user:
        if is_demo(request):
            return {**user, "guest": True}
        return user
    # A paying (or trialing) local account gets FULL access to the subscriber
    # tools, but carries no Discord identity. `guest: False` is the whole
    # point: no scan cap, no truncated set list.
    #
    # `id` is the LOCAL account id, not a Discord one. That's safe — and
    # deliberate — because acct_accounts.id is capped by a CHECK constraint at
    # below 1e15 while the smallest real Discord snowflakes are ~1.1e16, so the
    # two ranges cannot overlap. It lets a subscriber own rows in
    # user_tracked_cards (a BIGINT keyed by Discord id today) with every
    # existing query untouched. See billing.MAX_LOCAL_ACCOUNT_ID.
    #
    # This id is NOT a membership: session["user"] is still never set, so every
    # Discord-gated route stays closed. Never add this id to ADMIN_USER_IDS
    # comparisons as though it were a Discord id.
    if await account_has_access(request):
        return {"id": current_account_id(request),
                "username": request.session.get("account_email", "Member"),
                "avatar": None, "guest": False, "account": True}
    if is_guest(request):
        return GUEST_USER
    raise HTTPException(status_code=401, detail="Not authenticated")


async def get_member_or_subscriber(request: Request):
    """A full Discord member OR a paying local account — but NOT a guest and
    NOT a demo/role-less Discord account.

    Backs the Card Tracker's own-portfolio endpoints, which a subscription
    includes. Strictly narrower than get_current_user_or_guest: there is no
    guest tier here, because a portfolio needs an owner.

    The subscriber's `id` is their local account id, which is safe to store
    alongside Discord ids in user_tracked_cards — see
    get_current_user_or_guest for why the two ranges can't collide.
    """
    user = request.session.get("user")
    if user:
        # Demo accounts are Discord-authenticated but role-less; they get the
        # read-only trial portfolio, not a real one.
        if is_demo(request):
            raise HTTPException(status_code=403,
                                detail="Live data requires the member role.")
        return user
    if await account_has_access(request):
        return {"id": current_account_id(request),
                "username": request.session.get("account_email", "Member"),
                "avatar": None, "guest": False, "account": True}
    raise HTTPException(status_code=401, detail="Not authenticated")


async def _viewer_context(request: Request, user, allow_account: bool = False) -> dict:
    """Common template vars for a page open to full members, guests (no
    Discord identity), and demo/role-less Discord accounts — the latter two
    both render as the guest tier (`is_guest: True`) here. `user` is the
    session's Discord user dict, or None for a guest.

    This only backs the two Nexus Playground pages, which extend guest-tier
    access to demo accounts — the main dashboard's `is_demo` check (redirect
    to /sample) is untouched and lives in its own routes.
    """
    # Subscriber branch first, and it returns before the `int(user["id"])`
    # admin lookup below — a local account has no Discord id to cast.
    if user is not None and user.get("account"):
        return {"username": user["username"], "avatar": None, "user_id": None,
                "is_admin": False, "is_mod": False, "is_guest": False,
                "is_subscriber": True, "upgrade_url": DEMO_UPGRADE_URL}
    if user is None:
        # `allow_account` is opt-in per page: only the two Nexus Playground
        # pages sell access. The sample Card Tracker is a Discord upsell, and
        # a subscriber there must still see the guest-tier pitch.
        if allow_account and await account_has_access(request):
            return {"username": request.session.get("account_email", "Member"),
                    "avatar": None, "user_id": None, "is_admin": False,
                    "is_mod": False, "is_guest": False, "is_subscriber": True,
                    "upgrade_url": DEMO_UPGRADE_URL}
        return {"username": GUEST_USER["username"], "avatar": None, "user_id": None,
                "is_admin": False, "is_mod": False, "is_guest": True,
                "upgrade_url": DEMO_UPGRADE_URL}
    if is_demo(request):
        return {"username": user["username"], "avatar": user.get("avatar"),
                "user_id": user["id"], "is_admin": False, "is_mod": False, "is_guest": True,
                "upgrade_url": DEMO_UPGRADE_URL}
    return {"username": user["username"], "avatar": user.get("avatar"),
            "user_id": user["id"], "is_admin": int(user["id"]) in ADMIN_USER_IDS,
            "is_mod": request.session.get("mod", False), "is_guest": False,
            "upgrade_url": DEMO_UPGRADE_URL}

async def terms_current(request: Request, user: dict) -> bool:
    """Return True if user accepted terms within the last 30 days."""
    if request.session.get("terms_accepted"):
        return True
    async with request.app.state.db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT accepted_at FROM terms_acceptance WHERE user_id = $1",
            int(user["id"])
        )
    if row and row["accepted_at"] > datetime.now(ZoneInfo("UTC")) - timedelta(days=30):
        request.session["terms_accepted"] = True
        return True
    return False

def _get_max_position(roles: list[str]) -> int:
    """Return the max slider position (1-12) for a user based on their Discord roles.
    Values above 12 are treated as full access (12). Use any value >= 12 in
    LOOKBACK_ROLE_WEEKS to mean 'unlimited / full history'."""
    best = 1  # default minimum for anyone who passes the access check
    for role_id in roles:
        if role_id in LOOKBACK_ROLE_WEEKS:
            best = max(best, LOOKBACK_ROLE_WEEKS[role_id])
    return min(best, 12)  # clamp to valid slider range


_ACCESS_SESSION_KEYS = ("user", "member", "mod", "all_mods", "inventory_access",
                        "max_position", "regions", "roles_at")


def _apply_member_roles(session, user: dict, member_roles) -> bool:
    """Work out and store a Discord user's access from their role ids (strings).
    The ONE place these rules live — used by the login callback and by the
    role re-check, so they cannot drift.

    Returns False when the user is on the deny list and is not an admin or a
    member: their access keys are removed from the session (signed out) and
    nothing is granted. Login refuses them with a message; the re-check just
    signs them out, and the next login shows the same message. Signed-out was
    chosen over a sample session because the deny list means "no sample
    access" at login, and the re-check must not be more generous than login."""
    roles = set(member_roles)
    is_admin_user = int(user["id"]) in ADMIN_USER_IDS
    denied = bool(DENY_ROLE_IDS & roles)
    # Same as check_discord_role: a deny-listed role means no member status.
    is_member = (bool(REQUIRED_ROLE_IDS & roles) and not denied) or is_admin_user

    if not is_member and denied:
        for key in _ACCESS_SESSION_KEYS:
            session.pop(key, None)
        return False

    session["user"] = {
        "id": user["id"],
        "username": user["username"],
        "avatar": user.get("avatar")
    }
    session["member"] = is_member
    session["mod"] = bool(MOD_ROLE_IDS & roles) or is_admin_user
    session["all_mods"] = bool(ALL_MODS_ROLE_IDS & roles) or is_admin_user
    session["inventory_access"] = bool(INVENTORY_ROLE_IDS & roles) or is_admin_user
    # Regional viewers: only for non-members (a member already sees every
    # region). Always cleared first, so access ends once the role is gone.
    session.pop("regions", None)
    region_access = sorted({code for rid in roles
                            for code in REGION_ACCESS_ROLES.get(rid, ())})
    if is_member:
        session["max_position"] = _get_max_position(list(roles))
    elif region_access:
        session["regions"] = region_access
        session["max_position"] = _get_max_position(list(roles) + [ACTIVE_ROLE_ID])
    else:
        session.pop("max_position", None)
    return True


_NEXT_BLOCKED_PREFIXES = ("/login", "/logout", "/callback", "/refresh-access")


def _safe_next_path(value: str | None) -> str | None:
    """A same-site path to return to after login, or None. Only plain paths
    starting with a single "/" pass: no scheme, host, "//", backslashes or
    control characters, and never the login/logout pages themselves."""
    if not value or len(value) > 300 or not value.startswith("/"):
        return None
    if value.startswith("//") or "\\" in value or any(ord(c) < 32 or ord(c) == 127 for c in value):
        return None
    parts = urlsplit(value)
    if parts.scheme or parts.netloc:
        return None
    if parts.path.rstrip("/").lower().startswith(_NEXT_BLOCKED_PREFIXES):
        return None
    return value



async def check_discord_role(access_token: str) -> tuple[bool, dict, list[str]]:
    """Returns (has_role, user_info, member_roles)"""
    async with httpx.AsyncClient() as client:
        user_resp = await client.get(
            f"{DISCORD_API}/users/@me",
            headers={"Authorization": f"Bearer {access_token}"}
        )
        if user_resp.status_code != 200:
            return False, {}, []
        user = user_resp.json()

        member_resp = await client.get(
            f"{DISCORD_API}/users/@me/guilds/{DISCORD_GUILD_ID}/member",
            headers={"Authorization": f"Bearer {access_token}"}
        )
        if member_resp.status_code != 200:
            return False, user, []

        member = member_resp.json()
        roles = member.get("roles", [])
        # Deny list takes priority — blocked even if they have an allowed role
        if DENY_ROLE_IDS & set(roles):
            return False, user, roles
        has_role = bool(REQUIRED_ROLE_IDS & set(roles))

        return has_role, user, roles

def _extract_latlng(maps_url: str):
    """
    Pull lat/lng from a full Google Maps URL.
    Handles:
      - /maps/place/.../@38.123,-77.456,...
      - /maps?q=38.123,-77.456
    Returns (lat, lng) floats or (None, None).
    """
    if not maps_url:
        return None, None
    m = re.search(r"@(-?\d+\.\d+),(-?\d+\.\d+)", maps_url)
    if m:
        return float(m.group(1)), float(m.group(2))
    m = re.search(r"[?&]q=(-?\d+\.\d+),(-?\d+\.\d+)", maps_url)
    if m:
        return float(m.group(1)), float(m.group(2))
    return None, None

# ---- Routes ----

@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    user = request.session.get("user")
    if not user:
        # Public landing page rather than an immediate bounce to Discord OAuth.
        # This is the ONLY page an anonymous request can reach, so it's the only
        # place Open Graph tags can live — without it the dashboard link unfurls
        # in Discord as whatever the OAuth redirect chain ends on. Signed-in
        # users never see it; every other route still redirects to /login.
        return templates.TemplateResponse(request, "landing.html", {
            "request": request,
            "base_url": PUBLIC_BASE_URL,
            "og_title": OG_TITLE,
            "og_description": OG_DESCRIPTION,
            "discord_invite_url": DISCORD_INVITE_URL,
            "upgrade_url": DEMO_UPGRADE_URL,
            "guest_catalog_visible_sets": GUEST_CATALOG_VISIBLE_SETS,
            "guest_riftbound_visible_sets": GUEST_RIFTBOUND_VISIBLE_SETS,
            **await _membership_offer(),
        })
    limited = allowed_regions(request)
    if limited is not None and not limited:
        return RedirectResponse("/sample")
    if not await terms_current(request, user):
        return RedirectResponse("/terms")
    is_admin = int(user["id"]) in ADMIN_USER_IDS
    max_position = 12 if is_admin else request.session.get("max_position", 1)
    return templates.TemplateResponse(request, "index.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": is_admin,
        "is_mod": request.session.get("mod", False),
        "max_position": max_position,
        "region_limited": limited is not None,
        # ava_bot's restock forecast: premium members and admins only — not
        # regional viewers (limited) and never demo accounts, which don't get
        # this far. /api/restock-forecasts checks the same thing.
        "show_forecast": limited is None,
    })

@app.get("/sample", response_class=HTMLResponse)
async def sample_page(request: Request):
    """Demo dashboard with fake data for authenticated users who lack the
    member role. Serves no live data — all numbers are generated client-side."""
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(request)
    # Non-premium users see the sample; admins and server mods may also preview
    # it. Regular premium members have no reason to, so send them to the live board.
    is_staff = int(user["id"]) in ADMIN_USER_IDS or request.session.get("mod", False)
    if not is_demo(request) and not is_staff:
        return RedirectResponse("/")
    return templates.TemplateResponse(request, "sample.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "upgrade_url": DEMO_UPGRADE_URL,
    })

@app.get("/sample-status", response_class=HTMLResponse)
async def sample_status_page(request: Request):
    """Demo store-status page with fake data. Same audience as /sample."""
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(request)
    is_staff = int(user["id"]) in ADMIN_USER_IDS or request.session.get("mod", False)
    if not is_demo(request) and not is_staff:
        return RedirectResponse("/status")
    return templates.TemplateResponse(request, "sample_status.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "upgrade_url": DEMO_UPGRADE_URL,
    })

@app.get("/sample-map", response_class=HTMLResponse)
async def sample_map_page(request: Request):
    """Demo map page with fake data and a self-contained mock map (no Google
    Maps API). Same audience as /sample."""
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(request)
    is_staff = int(user["id"]) in ADMIN_USER_IDS or request.session.get("mod", False)
    if not is_demo(request) and not is_staff:
        return RedirectResponse("/map")
    return templates.TemplateResponse(request, "sample_map.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "upgrade_url": DEMO_UPGRADE_URL,
    })

@app.get("/terms", response_class=HTMLResponse)
async def terms_page(request: Request):
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(request)
    if await terms_current(request, user):
        return RedirectResponse("/")
    from datetime import date
    return templates.TemplateResponse(request, "terms.html", {
        "request": request,
        "current_date": date.today().strftime("%B %d, %Y")
    })

@app.post("/accept-terms")
@limiter.limit("10/minute")
async def accept_terms(request: Request):
    user = request.session.get("user")
    if not user:
        raise HTTPException(status_code=401)
    request.session["terms_accepted"] = True
    ip_address = get_real_ip(request)
    try:
        async with app.state.db.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO terms_acceptance (user_id, username, accepted_at, ip_address)
                VALUES ($1, $2, NOW(), $3)
                ON CONFLICT (user_id) DO UPDATE
                SET accepted_at = NOW(), ip_address = EXCLUDED.ip_address
                """,
                int(user["id"]),
                user["username"],
                ip_address
            )
        logger.info(f"Terms accepted: {user['username']} ({user['id']})")
    except Exception as e:
        logger.error(f"Failed to log terms acceptance: {e}")
    return JSONResponse({"ok": True})

@app.get("/login")
async def login(request: Request):
    state = make_oauth_state()
    return RedirectResponse(DISCORD_OAUTH_BASE_URL + f"&state={state}")

@app.get("/refresh-access")
async def refresh_access(request: Request, next: str = None):
    """"Just bought premium? Refresh my access": sends the member back through
    the normal Discord login, which re-reads their roles, then returns them to
    the page they were on. Only local paths are accepted for `next`."""
    return RedirectResponse(DISCORD_OAUTH_BASE_URL
                            + f"&state={make_oauth_state(_safe_next_path(next))}")

@app.get("/guest", response_class=HTMLResponse)
async def guest_entry(request: Request):
    """Public entry point: no Discord account needed. Marks the session as a
    guest and lands on a menu of the Nexus Playground tools guests may
    use — Grading Calculator, Card Catalog, and the read-only Card Tracker
    trial (require_trial_viewer allows guests too)."""
    # Only for visitors with no Discord login: on a Discord session the flag
    # would switch off RoleRefreshMiddleware's role re-check (it skips guests),
    # and a demo account already gets the guest tier without it.
    if not request.session.get("user"):
        request.session["guest"] = True
    return templates.TemplateResponse(request, "guest_home.html", {
        "request": request,
        "guest_scan_daily_limit": GUEST_SCAN_DAILY_LIMIT,
        **await _membership_offer(),
    })

# ---- Non-Discord accounts + Stripe subscriptions ----
# A paid account unlocks the subscriber tools — Grading Calculator, Card
# Catalog, and the Card Tracker's own-portfolio features — at full access.
# NOT the restock dashboard, map, analytics or inventory, and none of the
# tracker's admin tools; those stay Discord-members-only.
#
# THE INVARIANT: a paid account never gets session["user"]. It gets
# session["account_id"]. Every Discord-gated route reads session["user"], so
# they all stay closed by construction. Setting session["user"] for a local
# account would silently hand over the whole dashboard — see billing.py.
PUBLIC_BASE = PUBLIC_BASE_URL.rstrip("/")


def current_account_id(request: Request):
    return request.session.get("account_id")


async def account_has_access(request: Request) -> bool:
    """Paid/trialing check for the signed-in local account, if any."""
    account_id = current_account_id(request)
    if not account_id:
        return False
    try:
        return await billing.account_is_entitled(request.app.state.db, account_id)
    except Exception:
        # A DB hiccup must not silently upgrade someone — deny and log.
        logger.exception("Billing: entitlement check failed for account %s", account_id)
        return False


async def _send_login_email(to_email: str, link: str) -> bool:
    """Send the magic link. Returns False if it could not be sent.

    Uses Resend's REST API over httpx rather than adding an SDK. When no
    provider is configured the link is logged and False returned — never a
    silent success, because "check your email" for a mail that was never sent
    is the worst possible failure here.
    """
    api_key = os.getenv("RESEND_API_KEY", "")
    sender = os.getenv("LOGIN_EMAIL_FROM", "")
    if not api_key or not sender:
        logger.warning("Billing: no RESEND_API_KEY/LOGIN_EMAIL_FROM set — login link "
                       "for %s not sent. Link (dev only): %s", to_email, link)
        return False
    try:
        async with httpx.AsyncClient(timeout=20.0) as client:
            resp = await client.post(
                "https://api.resend.com/emails",
                headers={"Authorization": f"Bearer {api_key}"},
                json={
                    "from": sender,
                    "to": [to_email],
                    "subject": "Your Nexus Card Co sign-in link",
                    "text": (f"Click to sign in:\n\n{link}\n\n"
                             f"This link works once and expires in "
                             f"{billing.LOGIN_TOKEN_TTL_MINUTES} minutes.\n"
                             "If you didn't request it, you can ignore this email."),
                })
        if resp.status_code >= 300:
            logger.warning("Billing: email provider returned %s: %s",
                           resp.status_code, resp.text[:200])
            return False
        return True
    except Exception:
        logger.exception("Billing: login email send failed")
        return False


@app.get("/signin", response_class=HTMLResponse)
async def signin_page(request: Request):
    """Email entry point for a non-Discord subscription account."""
    return templates.TemplateResponse(request, "signin.html", {
        "request": request,
        "account_email": request.session.get("account_email"),
        "stripe_ready": billing.stripe_configured(),
    })


@app.post("/api/account/login-link")
@limiter.limit("5/hour")
async def api_account_login_link(request: Request):
    """Email a single-use magic link.

    ALWAYS returns the same response whether or not the address has an
    account. Saying "no such account" would turn this into an endpoint for
    testing which email addresses are customers.
    """
    try:
        body = await request.json()
    except Exception:
        body = {}
    email = billing.normalize_email(body.get("email"))
    generic = {"ok": True,
               "detail": "If that address can sign in, a link is on its way. "
                         "It expires in %d minutes." % billing.LOGIN_TOKEN_TTL_MINUTES}

    if not billing.looks_like_email(email):
        # Shape errors are safe to report — they reveal nothing about who has
        # an account.
        raise HTTPException(status_code=400, detail="That doesn't look like an email address.")

    pool = request.app.state.db
    try:
        account = await billing.get_or_create_account(pool, email)
        token = await billing.issue_login_token(pool, account["id"], get_real_ip(request))
    except Exception:
        logger.exception("Billing: could not issue login token")
        raise HTTPException(status_code=503, detail="Sign-in is temporarily unavailable.")

    link = f"{PUBLIC_BASE}/account/verify?token={token}"
    sent = await _send_login_email(email, link)
    if not sent and not os.getenv("RESEND_API_KEY"):
        # Be honest rather than claim a mail was sent that wasn't.
        raise HTTPException(
            status_code=503,
            detail="Email sign-in isn't switched on yet. Ask an admin to configure it.")
    return JSONResponse(generic, headers={"Cache-Control": "no-store"})


@app.get("/account/verify")
@limiter.limit("20/hour")
async def account_verify(request: Request, token: str = ""):
    """Consume a magic link and start a local-account session."""
    account = await billing.consume_login_token(request.app.state.db, token)
    if not account:
        return templates.TemplateResponse(request, "signin.html", {
            "request": request,
            "error": "That link has expired or was already used. Request a new one.",
            "stripe_ready": billing.stripe_configured(),
        }, status_code=400)

    # Deliberately NOT session["user"] — see the invariant above.
    request.session["account_id"] = account["id"]
    request.session["account_email"] = account["email"]
    logger.info("Billing: account %s signed in", account["id"])
    return RedirectResponse("/account", status_code=303)


@app.get("/account", response_class=HTMLResponse)
async def account_page(request: Request):
    account_id = current_account_id(request)
    if not account_id:
        return RedirectResponse("/signin")
    entitled = await account_has_access(request)
    # Only pay the Stripe round-trip for someone who might actually buy.
    plans = [] if entitled else await _plans_with_prices()
    # Someone coming back after a lapsed trial must not be offered another —
    # and must not be shown copy promising one. The route enforces this
    # regardless; this only keeps the page honest about it.
    trial_available = bool(STRIPE_TRIAL_DAYS) and not entitled and not \
        await billing.account_has_used_trial(request.app.state.db, account_id)
    return templates.TemplateResponse(request, "account.html", {
        "request": request,
        "account_email": request.session.get("account_email", ""),
        "entitled": entitled,
        "stripe_ready": billing.stripe_configured(),
        "trial_days": STRIPE_TRIAL_DAYS,
        "trial_available": trial_available,
        "plans": plans,
        "default_plan": billing.DEFAULT_PLAN,
        # Quoted in the sales copy — passing the real cap keeps the promise
        # in step with the code instead of drifting.
        "max_portfolio_cards": MAX_USER_PORTFOLIO_CARDS,
    })


@app.get("/account/logout")
async def account_logout(request: Request):
    request.session.pop("account_id", None)
    request.session.pop("account_email", None)
    return RedirectResponse("/signin")


@app.post("/api/billing/checkout")
@limiter.limit("10/hour")
async def api_billing_checkout(request: Request):
    """Create a Stripe Checkout Session and hand back its URL.

    Checkout is hosted BY STRIPE on purpose: card details never reach this
    server, which keeps it out of PCI scope entirely. Do not replace this
    with an embedded card form.
    """
    account_id = current_account_id(request)
    if not account_id:
        raise HTTPException(status_code=401, detail="Sign in first.")
    if not billing.stripe_configured():
        raise HTTPException(status_code=503, detail="Billing isn't configured yet.")
    # The page hides the plan buttons for a current member, but a tab left
    # open would still start a second subscription and bill them twice.
    if await account_has_access(request):
        raise HTTPException(status_code=409, detail="You already have a membership.")

    # The plan arrives as a slug and is resolved server-side. A price id from
    # the browser would let anyone check out at any price on the account.
    try:
        body = await request.json()
    except Exception:
        body = {}
    plan = (body or {}).get("plan") or billing.DEFAULT_PLAN
    price_id = billing.price_id_for_plan(plan)
    if not price_id:
        raise HTTPException(status_code=400, detail="Pick a plan to continue.")

    # Trial eligibility is decided HERE, not by the browser. The body can only
    # ever DECLINE a trial ("subscribe now"), never request one — otherwise
    # someone could cancel and re-trial forever, since Stripe grants a trial on
    # every Checkout Session that asks for one.
    wants_trial = not bool((body or {}).get("skip_trial"))
    used_trial = await billing.account_has_used_trial(request.app.state.db, account_id)
    apply_trial = bool(STRIPE_TRIAL_DAYS) and wants_trial and not used_trial

    email = request.session.get("account_email", "")
    form = {
        "mode": "subscription",
        "success_url": f"{PUBLIC_BASE}/account?checkout=success",
        "cancel_url": f"{PUBLIC_BASE}/account?checkout=cancelled",
        "line_items[0][price]": price_id,
        "line_items[0][quantity]": "1",
        # client_reference_id is what ties the completed checkout back to our
        # account in the webhook. Without it we'd be matching on email, which
        # a customer can change in Stripe's own form.
        "client_reference_id": str(account_id),
        "customer_email": email,
    }
    if apply_trial:
        form["subscription_data[trial_period_days]"] = str(STRIPE_TRIAL_DAYS)
    logger.info("Billing: checkout for account %s, plan %s, trial=%s%s",
                account_id, plan, apply_trial,
                " (already used)" if used_trial else "")
    try:
        async with httpx.AsyncClient(timeout=25.0) as client:
            resp = await client.post(
                "https://api.stripe.com/v1/checkout/sessions",
                auth=(os.getenv("STRIPE_SECRET_KEY", ""), ""),
                data=form)
        if resp.status_code >= 300:
            logger.warning("Stripe checkout create failed %s: %s",
                           resp.status_code, resp.text[:300])
            raise HTTPException(status_code=502, detail="Couldn't start checkout.")
        url = (resp.json() or {}).get("url")
    except HTTPException:
        raise
    except Exception:
        logger.exception("Stripe checkout create errored")
        raise HTTPException(status_code=502, detail="Couldn't start checkout.")
    if not url:
        raise HTTPException(status_code=502, detail="Couldn't start checkout.")
    return JSONResponse({"url": url}, headers={"Cache-Control": "no-store"})


# Plan prices are read from Stripe rather than kept in config, so the amount
# advertised here can't drift from the amount actually charged. Cached because
# this renders on every /account view and prices change maybe twice a year.
_PLAN_CACHE = {"at": 0.0, "plans": None}
_PLAN_CACHE_TTL = 600  # seconds


def _format_money(unit_amount, currency: str) -> str:
    """Minor units -> display string. Stripe quotes cents for USD."""
    if unit_amount is None:
        return ""
    amount = unit_amount / 100.0
    symbol = {"usd": "$", "eur": "€", "gbp": "£"}.get((currency or "").lower(), "")
    # Drop the ".00" on whole amounts — "$45" reads better than "$45.00".
    text = f"{amount:,.2f}".rstrip("0").rstrip(".") if amount == int(amount) else f"{amount:,.2f}"
    return f"{symbol}{text}" if symbol else f"{text} {(currency or '').upper()}"


def _interval_label(recurring: dict) -> str:
    """'month'/1 -> 'month'; 'month'/6 -> '6 months'; 'year'/1 -> 'year'."""
    unit = (recurring or {}).get("interval") or ""
    count = (recurring or {}).get("interval_count") or 1
    if not unit:
        return ""
    return unit if count == 1 else f"{count} {unit}s"


async def _plans_with_prices(force: bool = False) -> list:
    """Configured plans decorated with their live Stripe price.

    Falls back to plan names with no amounts if Stripe can't be reached — a
    picker missing its prices is a lot better than a 500 on the account page.
    """
    now = time.time()
    if not force and _PLAN_CACHE["plans"] is not None \
            and now - _PLAN_CACHE["at"] < _PLAN_CACHE_TTL:
        return _PLAN_CACHE["plans"]

    plans = billing.available_plans()
    if not plans or not os.getenv("STRIPE_SECRET_KEY"):
        return plans

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            for plan in plans:
                resp = await client.get(
                    f"https://api.stripe.com/v1/prices/{plan['price_id']}",
                    auth=(os.getenv("STRIPE_SECRET_KEY", ""), ""))
                if resp.status_code >= 300:
                    logger.warning("Stripe price fetch %s -> %s",
                                   plan["price_id"], resp.status_code)
                    continue
                data = resp.json() or {}
                recurring = data.get("recurring") or {}
                plan["amount"] = data.get("unit_amount")
                plan["price_text"] = _format_money(data.get("unit_amount"),
                                                   data.get("currency"))
                plan["interval_text"] = _interval_label(recurring)
                # Normalise to a monthly figure so the plans are comparable.
                months = {"month": 1, "year": 12, "week": 0.25, "day": 1 / 30}.get(
                    recurring.get("interval"), 0) * (recurring.get("interval_count") or 1)
                plan["months"] = months or 0
    except Exception:
        logger.exception("Stripe price fetch failed — showing plans without amounts")
        return plans

    # "Save 25%" against the monthly plan's per-month rate. Only shown when we
    # actually have both numbers; a made-up discount is worse than none.
    baseline = next((p["amount"] / p["months"] for p in plans
                     if p["slug"] == "monthly" and p.get("amount") and p.get("months")), None)
    for plan in plans:
        if baseline and plan.get("amount") and plan.get("months") and plan["months"] > 1:
            per_month = plan["amount"] / plan["months"]
            pct = round((1 - per_month / baseline) * 100)
            if pct >= 1:
                plan["savings"] = f"save {pct}%"
            plan["per_month_text"] = _format_money(round(per_month), "usd") \
                if plan.get("price_text", "").startswith("$") else ""

    _PLAN_CACHE["plans"] = plans
    _PLAN_CACHE["at"] = now
    return plans


async def _membership_offer() -> dict:
    """Template vars for the "you could subscribe" pitch on the public pages.

    `subscriptions_open` is False when no plan is configured, which hides the
    offer entirely — better than a CTA that leads to a page with nothing to
    buy. Prices may be absent if Stripe is unreachable; the pitch still shows,
    just without figures, since inventing them is worse than omitting them.
    """
    plans = await _plans_with_prices() if billing.stripe_configured() else []
    priced = [p for p in plans if p.get("amount") and p.get("months")]
    cheapest = min(priced, key=lambda p: p["amount"] / p["months"]) if priced else None
    return {
        "subscriptions_open": bool(plans),
        "plans": plans,
        "trial_days": STRIPE_TRIAL_DAYS,
        "max_portfolio_cards": MAX_USER_PORTFOLIO_CARDS,
        # "From $4.99 / month" — the lowest per-month rate on offer, which is
        # not necessarily the cheapest sticker price.
        "cheapest_text": (f"{cheapest['price_text']} / {cheapest['interval_text']}"
                          if cheapest and cheapest.get("price_text") else ""),
    }


async def _fetch_stripe_subscription(sub_id: str):
    """Read a subscription straight from Stripe. Used to repair event-order
    races — Stripe is the source of truth, our table is only a mirror."""
    try:
        async with httpx.AsyncClient(timeout=20.0) as client:
            resp = await client.get(
                f"https://api.stripe.com/v1/subscriptions/{sub_id}",
                auth=(os.getenv("STRIPE_SECRET_KEY", ""), ""))
        if resp.status_code >= 300:
            logger.warning("Stripe subscription fetch %s -> %s", sub_id, resp.status_code)
            return None
        return resp.json()
    except Exception:
        logger.exception("Stripe subscription fetch failed for %s", sub_id)
        return None


@app.post("/api/billing/webhook")
async def api_billing_webhook(request: Request):
    """Stripe event sink. CSRF-exempt (see CSRF_EXEMPT_PATHS) — the HMAC
    signature is the authentication, and it is mandatory.

    Entitlement is only ever written here, from Stripe's own account of the
    world. Nothing a browser sends can grant access.
    """
    secret = os.getenv("STRIPE_WEBHOOK_SECRET", "")
    if not secret:
        # Refuse rather than accept unverified events: an unconfigured secret
        # must never degrade into "trust anything".
        logger.error("Billing: webhook hit with no STRIPE_WEBHOOK_SECRET set — refusing")
        raise HTTPException(status_code=503, detail="Webhook not configured.")

    payload = await request.body()
    sig = request.headers.get("Stripe-Signature", "")
    if not billing.verify_webhook_signature(payload, sig, secret):
        logger.warning("Billing: rejected webhook with a bad signature from %s",
                       get_real_ip(request))
        raise HTTPException(status_code=400, detail="Bad signature.")

    try:
        event = json.loads(payload.decode("utf-8"))
    except Exception:
        raise HTTPException(status_code=400, detail="Malformed payload.")

    etype = event.get("type") or ""
    obj = ((event.get("data") or {}).get("object")) or {}
    pool = request.app.state.db

    try:
        if etype == "checkout.session.completed":
            # First point the Stripe customer and our account are connected.
            account_id = obj.get("client_reference_id")
            customer_id = obj.get("customer")
            if account_id and customer_id:
                await billing.link_customer(pool, int(account_id), customer_id)
                logger.info("Billing: linked customer %s to account %s",
                            customer_id, account_id)
                # Stripe does not guarantee event order, so
                # customer.subscription.created may already have arrived and
                # been dropped as "unknown customer". Pull the subscription
                # back from Stripe now that the link exists — otherwise a
                # customer who paid could sit there with no entitlement until
                # their next billing event.
                sub_id = obj.get("subscription")
                if sub_id:
                    sub = await _fetch_stripe_subscription(sub_id)
                    if sub:
                        await billing.apply_subscription(pool,
                                                        billing.subscription_fields(sub))
        elif etype.startswith("customer.subscription."):
            fields = billing.subscription_fields(obj)
            if etype.endswith(".deleted"):
                fields["status"] = "canceled"
            await billing.apply_subscription(pool, fields)
        else:
            logger.info("Billing: ignoring unhandled event %s", etype)
    except Exception:
        # 500 makes Stripe retry, which is what we want for a transient fault.
        logger.exception("Billing: failed handling %s", etype)
        raise HTTPException(status_code=500, detail="Handler error.")

    return JSONResponse({"received": True}, headers={"Cache-Control": "no-store"})

@app.get("/callback")
@limiter.limit("30/minute")
async def callback(request: Request, code: str = None, error: str = None, state: str = None):
    if error or not code:
        return HTMLResponse("<h3>Access denied.</h3>", status_code=403)

    # Validate OAuth state parameter to prevent CSRF.
    # Uses a stateless HMAC signature so no session cookie is required —
    # avoids browser SameSite/ITP issues with the cross-site OAuth round-trip.
    if not verify_oauth_state(state):
        return HTMLResponse("<h3>Invalid session state. Please try logging in again.</h3>", status_code=400)

    # Discord down or slow: a plain page instead of a 500 traceback.
    try:
        async with httpx.AsyncClient() as client:
            token_resp = await client.post(
                f"{DISCORD_API}/oauth2/token",
                data={
                    "client_id": DISCORD_CLIENT_ID,
                    "client_secret": DISCORD_CLIENT_SECRET,
                    "grant_type": "authorization_code",
                    "code": code,
                    "redirect_uri": DISCORD_REDIRECT_URI,
                },
                headers={"Content-Type": "application/x-www-form-urlencoded"}
            )

        if token_resp.status_code != 200:
            return HTMLResponse("<h3>OAuth failed. Try again.</h3>", status_code=500)

        tokens = token_resp.json()
        access_token = tokens.get("access_token")

        # Taken before the roles are read, so a role change landing mid-login is
        # still picked up by the re-check afterwards.
        roles_at = time.time()
        has_role, user, member_roles = await check_discord_role(access_token)
    except httpx.HTTPError:
        logger.exception("Discord login: couldn't reach Discord")
        return HTMLResponse("<h3>We couldn't reach Discord just now.</h3>"
                            "<p><a href=\"/login\">Try signing in again</a> in a minute.</p>",
                            status_code=502)

    if not user:
        return HTMLResponse("<h3>Could not verify your Discord account.</h3>", status_code=403)

    # Users explicitly on the deny list are hard-blocked — no sample access.
    if not _apply_member_roles(request.session, user, member_roles):
        return HTMLResponse(
            "<h3>Access denied.</h3><p>Your access to this dashboard has been restricted.</p>",
            status_code=403
        )
    request.session["roles_at"] = roles_at
    # A guest visit earlier in this browser leaves session["guest"] behind.
    # RoleRefreshMiddleware skips guest sessions, so a leftover flag would
    # switch off the role re-check for this Discord login.
    request.session.pop("guest", None)
    is_member = request.session["member"]
    region_access = request.session.get("regions") or []

    ip_address = get_real_ip(request)
    try:
        async with app.state.db.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO dashboard_sessions (user_id, username, ip_address)
                VALUES ($1, $2, $3)
                """,
                int(user["id"]),
                user["username"],
                ip_address
            )
        tier = ("member" if is_member else
                "regions " + ",".join(region_access) if region_access else "sample")
        logger.info(f"Dashboard login: {user['username']} ({user['id']}) from {ip_address} "
                    f"[{tier}]")
    except Exception as e:
        logger.error(f"Failed to log dashboard session: {e}")

    # Back to the page they came from (refresh-access), if it is a local path.
    # Sample pages send members on to the live version themselves.
    return RedirectResponse(oauth_state_next(state)
                            or ("/" if is_member or region_access else "/sample"))

@app.get("/logout")
async def logout(request: Request):
    request.session.clear()
    return RedirectResponse("/login")

# ---- Admin ----

@app.get("/admin", response_class=HTMLResponse)
async def admin_page(request: Request, user=Depends(get_current_user)):
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    return templates.TemplateResponse(request, "admin.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": True,
        "is_mod": request.session.get("mod", False),
    })

@app.get("/admin/api")
async def admin_api(
    request: Request,
    limit: int = 100,
    user=Depends(get_current_user)
):
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")

    if limit not in (50, 100, 250, 500):
        limit = 100

    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT user_id, username, logged_in_at, ip_address
            FROM dashboard_sessions
            ORDER BY logged_in_at DESC
            LIMIT $1
            """,
            limit
        )

    return JSONResponse([
        {
            "user_id": str(r["user_id"]),
            "username": r["username"],
            "logged_in_at": r["logged_in_at"].isoformat(),
            "ip_address": r["ip_address"]
        }
        for r in rows
    ])

# ---- Traffic monitoring (admin-only) ----
@app.get("/admin/traffic", response_class=HTMLResponse)
async def admin_traffic_page(request: Request, user=Depends(get_current_user)):
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    return templates.TemplateResponse(request, "traffic.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": True,
        "is_mod": request.session.get("mod", False),
    })

@app.get("/admin/traffic/api")
async def admin_traffic_api(
    request: Request,
    window: str = "24h",
    user=Depends(get_current_user)
):
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    report = await traffic.traffic_report(request.app.state.db, window)
    # The admin's own request, as the app saw it (see traffic.ip_check_info).
    report["ip_check"] = traffic.ip_check_info(request, get_real_ip(request))
    return JSONResponse(report, headers={"Cache-Control": "no-store"})

@app.get("/admin/traffic/ip/{ip_hash}")
async def admin_traffic_ip(
    request: Request,
    ip_hash: str,
    user=Depends(get_current_user)
):
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    detail = await traffic.ip_detail(request.app.state.db, ip_hash)
    if detail is None:
        raise HTTPException(status_code=400, detail="That visitor ID is not valid.")
    return JSONResponse(detail, headers={"Cache-Control": "no-store"})

# ---- Raffle Wheel (admin-only) ----
# The raffles / raffle_entries tables are owned by the bot, so the table names
# and columns are discovered at runtime from information_schema rather than
# hard-coded. Only names matched against these fixed allowlists are ever
# interpolated into SQL, so this is not an injection vector.
_RAFFLE_TABLES    = ("raffles", "raffle")
_ENTRY_TABLES     = ("raffle_entries", "raffle_entry")
_RAFFLE_ID_COLS   = ("id", "raffle_id", "message_id", "uuid")
_RAFFLE_NAME_COLS = ("name", "title", "raffle_name", "prize", "description", "label")
_ENTRY_FK_COLS    = ("raffle_id", "raffle", "message_id", "raffle_uuid", "raffle_fk")
_ENTRY_USER_COLS  = ("user_id", "userid", "discord_id", "member_id")
_ENTRY_NAME_COLS  = ("username", "display_name", "displayname", "user_name")
_ENTRY_COUNT_COLS = ("entries", "num_entries", "entry_count", "tickets", "ticket_count", "count", "quantity")
_ENTRY_PK_COLS    = ("id", "entry_id", "raffle_entry_id")
# Tables to resolve a user_id -> display name when the entries table has none.
_NAME_SOURCES = (
    "SELECT user_id, username FROM users WHERE user_id = ANY($1::bigint[])",
    "SELECT DISTINCT ON (user_id) user_id, username FROM dashboard_sessions "
    "WHERE user_id = ANY($1::bigint[]) ORDER BY user_id, logged_in_at DESC",
    "SELECT DISTINCT ON (user_id) user_id, username FROM member_joins WHERE user_id = ANY($1::bigint[])",
)

MAX_WHEEL_TICKETS = 20000  # guard against pathological payloads

async def _table_columns(conn, table: str) -> set[str]:
    rows = await conn.fetch(
        "SELECT column_name FROM information_schema.columns WHERE table_name = $1",
        table,
    )
    return {r["column_name"] for r in rows}

async def _find_table(conn, candidates: tuple[str, ...]) -> str | None:
    rows = await conn.fetch(
        "SELECT table_name FROM information_schema.tables WHERE table_name = ANY($1)",
        list(candidates),
    )
    found = {r["table_name"] for r in rows}
    for c in candidates:
        if c in found:
            return c
    return None

def _pick_col(cols: set[str], candidates: tuple[str, ...]) -> str | None:
    lower = {c.lower(): c for c in cols}
    for cand in candidates:
        if cand in lower:
            return lower[cand]
    return None

async def _resolve_usernames(conn, uids) -> dict[str, str]:
    """Map user_id (str) -> display name, drawing from users / dashboard_sessions
    / member_joins. Each source is best-effort so a missing table is ignored."""
    ints: list[int] = []
    for u in uids:
        try:
            ints.append(int(u))
        except (TypeError, ValueError):
            pass
    if not ints:
        return {}
    names: dict[str, str] = {}
    for query in _NAME_SOURCES:
        missing = [i for i in ints if str(i) not in names]
        if not missing:
            break
        try:
            rows = await conn.fetch(query, missing)
        except Exception:
            continue
        for r in rows:
            if r["username"]:
                names[str(r["user_id"])] = r["username"]
    return names

async def _raffle_schema(conn) -> dict:
    rtable = await _find_table(conn, _RAFFLE_TABLES)
    etable = await _find_table(conn, _ENTRY_TABLES)
    if not rtable or not etable:
        raise HTTPException(status_code=500, detail="raffles / raffle_entries tables not found")
    rcols = await _table_columns(conn, rtable)
    ecols = await _table_columns(conn, etable)
    return {
        "rtable": rtable,
        "etable": etable,
        "rid":    _pick_col(rcols, _RAFFLE_ID_COLS) or "message_id",
        "rname":  _pick_col(rcols, _RAFFLE_NAME_COLS),
        "efk":    _pick_col(ecols, _ENTRY_FK_COLS) or "message_id",
        "euid":   _pick_col(ecols, _ENTRY_USER_COLS) or "user_id",
        "ename":  _pick_col(ecols, _ENTRY_NAME_COLS),
        "ecount": _pick_col(ecols, _ENTRY_COUNT_COLS),
        "epk":    _pick_col(ecols, _ENTRY_PK_COLS),
    }

async def _load_raffle_entries(conn, raffle_id: str, with_names: bool = True) -> tuple[dict, list[dict], list[dict]]:
    """Return (raffle_meta, users, tickets) for a raffle, normalized so the
    front-end is schema-agnostic. Each ticket is one elimination unit.
    Pass with_names=False to skip the display-name lookup (e.g. on spins)."""
    s = await _raffle_schema(conn)
    rtable, etable = s["rtable"], s["etable"]
    rid, rname = s["rid"], s["rname"]
    efk, euid, ename, ecount, epk = s["efk"], s["euid"], s["ename"], s["ecount"], s["epk"]

    name_sel = f'r."{rname}"' if rname else "NULL"
    raffle_row = await conn.fetchrow(
        f'SELECT r."{rid}" AS id, {name_sel} AS name FROM "{rtable}" r WHERE r."{rid}"::text = $1',
        raffle_id,
    )
    if raffle_row is None:
        raise HTTPException(status_code=404, detail="Raffle not found")
    raffle_meta = {
        "id": str(raffle_row["id"]),
        "name": raffle_row["name"] or f"Raffle #{raffle_row['id']}",
    }

    name_col = f'e."{ename}"' if ename else "NULL"
    order_by = f' ORDER BY e."{euid}"' + (f', e."{epk}"' if epk else "")
    rows = await conn.fetch(
        f'SELECT e."{euid}" AS uid, {name_col} AS uname'
        + (f', e."{ecount}" AS cnt' if ecount else "")
        + (f', e."{epk}" AS pk' if epk else "")
        + f' FROM "{etable}" e WHERE e."{efk}"::text = $1'
        + order_by,
        raffle_id,
    )

    # Resolve display names from auxiliary tables when the entry table has none.
    name_map: dict[str, str] = {}
    if with_names and not ename:
        name_map = await _resolve_usernames(conn, {str(r["uid"]) for r in rows})

    users: dict[str, dict] = {}
    tickets: list[dict] = []
    for row in rows:
        uid = str(row["uid"])
        uname = (row["uname"] if ename else None) or name_map.get(uid) or f"User {uid}"
        if ecount:
            # One row per user with a count column.
            try:
                n = int(row["cnt"] or 0)
            except (TypeError, ValueError):
                n = 0
            n = max(0, n)
            u = users.setdefault(uid, {"user_id": uid, "username": uname, "entries": 0})
            base = u["entries"]
            for i in range(n):
                tickets.append({"id": f"{uid}#{base + i}", "user_id": uid, "username": uname})
            u["entries"] += n
        else:
            # One row per ticket.
            tid = str(row["pk"]) if epk and row["pk"] is not None else f"{uid}#{len(tickets)}"
            tickets.append({"id": tid, "user_id": uid, "username": uname})
            u = users.setdefault(uid, {"user_id": uid, "username": uname, "entries": 0})
            u["entries"] += 1

    users_list = sorted(users.values(), key=lambda u: (-u["entries"], u["username"].lower()))
    return raffle_meta, users_list, tickets


@app.get("/raffle-wheel", response_class=HTMLResponse)
async def raffle_wheel_page(request: Request):
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(request)
    if not await terms_current(request, user):
        return RedirectResponse("/terms")
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    return templates.TemplateResponse(request, "raffle_wheel.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": True,
        "is_mod": request.session.get("mod", False),
    })

@app.get("/api/raffle-wheel/raffles")
async def api_raffle_list(request: Request, user=Depends(get_current_user)):
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    async with request.app.state.db.acquire() as conn:
        s = await _raffle_schema(conn)
        rtable, etable = s["rtable"], s["etable"]
        rid, rname = s["rid"], s["rname"]
        efk, euid, ecount = s["efk"], s["euid"], s["ecount"]
        name_sel = f'r."{rname}"' if rname else "NULL"
        raffles = await conn.fetch(
            f'SELECT r."{rid}" AS id, {name_sel} AS name FROM "{rtable}" r ORDER BY r."{rid}" DESC'
        )
        entry_expr = f'COALESCE(SUM(e."{ecount}"),0)' if ecount else "COUNT(*)"
        agg = await conn.fetch(
            f'SELECT e."{efk}"::text AS rid, {entry_expr} AS entries,'
            f' COUNT(DISTINCT e."{euid}") AS users FROM "{etable}" e GROUP BY e."{efk}"'
        )
    agg_map = {a["rid"]: a for a in agg}
    out = []
    for r in raffles:
        key = str(r["id"])
        a = agg_map.get(key)
        out.append({
            "id": key,
            "name": r["name"] or f"Raffle #{r['id']}",
            "entries": int(a["entries"]) if a else 0,
            "users": int(a["users"]) if a else 0,
        })
    return JSONResponse(out, headers={"Cache-Control": "no-store"})

@app.get("/api/raffle-wheel/entries")
async def api_raffle_entries(request: Request, raffle_id: str, user=Depends(get_current_user)):
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    async with request.app.state.db.acquire() as conn:
        raffle_meta, users_list, tickets = await _load_raffle_entries(conn, raffle_id)
    if len(tickets) > MAX_WHEEL_TICKETS:
        raise HTTPException(status_code=413, detail="Too many entries to run the wheel")
    return JSONResponse({
        "raffle": raffle_meta,
        "users": users_list,
        "tickets": tickets,
        "total_entries": len(tickets),
        "total_users": len(users_list),
    }, headers={"Cache-Control": "no-store"})

@app.post("/api/raffle-wheel/spin")
@limiter.limit("120/minute")
async def api_raffle_spin(request: Request, user=Depends(get_current_user)):
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    body = await request.json()
    raffle_id = body.get("raffle_id")
    remaining = body.get("remaining")
    if not raffle_id or not isinstance(remaining, list) or not remaining:
        raise HTTPException(status_code=400, detail="raffle_id and a non-empty remaining list are required")
    if len(remaining) > MAX_WHEEL_TICKETS:
        raise HTTPException(status_code=413, detail="Too many entries")

    # Rebuild the authoritative ticket set and validate the submitted remaining
    # set is a genuine subset — the client cannot invent or duplicate tickets.
    async with request.app.state.db.acquire() as conn:
        _, _, tickets = await _load_raffle_entries(conn, str(raffle_id), with_names=False)
    owner = {t["id"]: t for t in tickets}
    seen = set()
    for tid in remaining:
        if not isinstance(tid, str) or tid not in owner or tid in seen:
            raise HTTPException(status_code=400, detail="Invalid remaining ticket set")
        seen.add(tid)

    if len(remaining) == 1:
        winner = owner[remaining[0]]
        return JSONResponse({"winner": True, "ticket": remaining[0],
                             "user_id": winner["user_id"], "username": winner["username"]},
                            headers={"Cache-Control": "no-store"})

    # Cryptographically secure, unbiased uniform selection over remaining tickets.
    idx = secrets.randbelow(len(remaining))
    eliminated = remaining[idx]
    info = owner[eliminated]
    return JSONResponse({
        "winner": False,
        "eliminated": eliminated,
        "index": idx,
        "user_id": info["user_id"],
        "username": info["username"],
        "remaining_after": len(remaining) - 1,
    }, headers={"Cache-Control": "no-store"})

# ---- Card Tracker admin tools (ADMIN_USER_IDS only) ----
# There was a require_staff() here that also admitted MOD_ROLE_IDS mods. Its
# only caller re-checked ADMIN_USER_IDS immediately afterwards, so the mod
# branch could never let anyone through — it read more permissive than it
# behaved. Collapsed into require_admin. Members and subscribers reach their
# OWN portfolio through get_member_or_subscriber; this gate is for the shared
# catalog and the destructive tools (refresh, rematch, reset-history, remove,
# backdate, import).

def _is_int_id(value) -> bool:
    """A JSON integer id. bool is a subclass of int in Python, so a bare
    isinstance check lets `true` through as id 1."""
    return isinstance(value, int) and not isinstance(value, bool)


def require_server_mod(request: Request) -> dict:
    """Admins or SERVER MODS (MOD_ROLE_IDS). Backs the Tracker Management
    page and its actions.

    Deliberately NOT the all_mods group: that set exists to open the invite
    network to role managers, and these actions spend PokemonPriceTracker
    credits and write to the shared card catalogue every member reads.
    """
    user = request.session.get("user")
    if not user:
        raise HTTPException(status_code=401, detail="Not authenticated")
    if int(user["id"]) not in ADMIN_USER_IDS and not request.session.get("mod", False):
        raise HTTPException(status_code=403, detail="Not authorized")
    return user


def require_admin(request: Request) -> dict:
    """Admin-only session gate (ADMIN_USER_IDS).

    Deliberately does NOT accept the mod flag: these endpoints rewrite or
    delete shared tracked-card data for every user at once."""
    user = request.session.get("user")
    if not user:
        raise HTTPException(status_code=401, detail="Not authenticated")
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    return user

def require_trial_viewer(request: Request):
    """Session gate for the card-tracker trial (/sample-card-tracker and its
    read-only API): guests (no Discord identity), demo/no-role members, and
    staff previewing it — same guest-tier extension as the Grading
    Calculator/Catalog. A real premium member has the live tracker already
    and has no reason to be here. Returns None for a guest (the trial
    endpoints never look at the caller's own id, only
    TRIAL_PORTFOLIO_USER_ID's), or the session's user dict otherwise."""
    if is_guest(request):
        return None
    user = request.session.get("user")
    if not user:
        raise HTTPException(status_code=401, detail="Not authenticated")
    is_staff = int(user["id"]) in ADMIN_USER_IDS or request.session.get("mod", False)
    if not is_demo(request) and not is_staff:
        raise HTTPException(status_code=403, detail="Not available to premium members")
    return user

def require_inventory_access(request: Request) -> dict:
    """Gate for /inventory: admins, plus INVENTORY_ROLE_IDS via the
    'inventory_access' session flag set at login. Deliberately separate from
    require_admin — this role must open ONLY the pick tool, not the card
    tracker or any admin page."""
    user = request.session.get("user")
    if not user:
        raise HTTPException(status_code=401, detail="Not authenticated")
    if int(user["id"]) not in ADMIN_USER_IDS and not request.session.get("inventory_access", False):
        raise HTTPException(status_code=403, detail="Not authorized")
    return user

# ---- Sports card inventory / eBay pick tool ----
# Unrelated to the restock-tracking data this app otherwise reads — a
# standalone single-seller tool sharing this app's DB and auth for
# convenience. See inventory.py for the SKU-as-address design. Manual intake
# only: eBay sync and photo-to-metadata extraction are not built yet, and
# nothing here fakes them.
#
# Access: admins, plus INVENTORY_ROLE_IDS (require_inventory_access). That
# role opens ONLY this page — not the card tracker or any admin page.

@app.get("/inventory", response_class=HTMLResponse)
async def inventory_page(request: Request):
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(request)
    is_admin_user = int(user["id"]) in ADMIN_USER_IDS
    if not is_admin_user and not request.session.get("inventory_access", False):
        raise HTTPException(status_code=403, detail="Not authorized")
    return templates.TemplateResponse(request, "inventory.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": is_admin_user,
        "is_mod": request.session.get("mod", False),
        "statuses": inventory.STATUSES,
    })


@app.get("/api/inventory/zones")
async def api_inventory_zones(request: Request, user=Depends(require_inventory_access)):
    """Zones with their bins and computed occupancy — the overview grid."""
    zones = await inventory.list_zones_with_bins(request.app.state.db)
    return JSONResponse({"zones": zones}, headers={"Cache-Control": "no-store"})


@app.get("/api/inventory/cards")
async def api_inventory_cards(request: Request, status: str = "", bin_id: int = 0,
                              search: str = "", user=Depends(require_inventory_access)):
    """Card list, optionally filtered by status / bin / a loose text search
    across player, set and card number — card naming is chaos, per the design
    notes, so this is intentionally forgiving rather than an exact match."""
    where = ["1=1"]
    params = []
    if status:
        if status not in inventory.STATUSES:
            raise HTTPException(status_code=400, detail="Unknown status")
        params.append(status)
        where.append(f"c.status = ${len(params)}")
    if bin_id:
        params.append(bin_id)
        where.append(f"c.bin_id = ${len(params)}")
    if search:
        params.append(f"%{search.strip()[:80]}%")
        where.append(
            f"(c.player ILIKE ${len(params)} OR c.set_name ILIKE ${len(params)} "
            f"OR c.card_number ILIKE ${len(params)})")
    query = (
        "SELECT c.id, c.status, c.needs_location, c.cant_find, c.player, c.year, "
        "c.manufacturer, c.set_name, c.card_number, c.parallel, c.features, c.sport, "
        "c.is_graded, c.grading_company, c.grade, c.cert_number, c.price, "
        "c.ebay_listing_id, c.ebay_sku, c.notes, b.code AS bin_code, "
        "c.created_at, c.updated_at "
        "FROM inv_cards c LEFT JOIN inv_bins b ON b.id = c.bin_id "
        f"WHERE {' AND '.join(where)} ORDER BY c.updated_at DESC LIMIT 200")
    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(query, *params)

    def _row(r):
        d = dict(r)
        d["price"] = float(d["price"]) if d["price"] is not None else None
        d["created_at"] = d["created_at"].isoformat() if d["created_at"] else None
        d["updated_at"] = d["updated_at"].isoformat() if d["updated_at"] else None
        return d
    return JSONResponse({"cards": [_row(r) for r in rows]},
                        headers={"Cache-Control": "no-store"})


@app.post("/api/inventory/cards")
async def api_inventory_create_card(request: Request, user=Depends(require_inventory_access)):
    """Manual intake: create a card and immediately stow it into a zone's
    fill-pointer bin. One call, matching "capture location at photo time" —
    there's no unassigned/unstowed state to leave a card sitting in."""
    body = await request.json()
    zone_id = body.get("zone_id")
    if not _is_int_id(zone_id):
        raise HTTPException(status_code=400, detail="Pick a zone for this card.")

    def _s(key, limit=120):
        return str(body.get(key) or "").strip()[:limit]

    price = body.get("price")
    try:
        price = float(price) if price not in (None, "") else None
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="price must be a number")
    # float() accepts "nan", "inf" and "1e999"; a stored NaN/inf price made the
    # card list fail for everyone.
    if price is not None and not math.isfinite(price):
        raise HTTPException(status_code=400, detail="price must be a number")

    pool = request.app.state.db
    async with pool.acquire() as conn:
        # Checked before the insert: a bad zone used to leave the card saved
        # with no bin, where no list would ever show it.
        if not await conn.fetchval("SELECT 1 FROM inv_zones WHERE id = $1", zone_id):
            raise HTTPException(status_code=400, detail="That zone doesn't exist. Pick another one.")
        row = await conn.fetchrow(
            """
            INSERT INTO inv_cards (player, year, manufacturer, set_name, card_number,
                parallel, features, sport, is_graded, grading_company, grade,
                cert_number, price, notes)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
            RETURNING id
            """,
            _s("player"), _s("year", 10), _s("manufacturer"), _s("set_name"),
            _s("card_number", 40), _s("parallel"), _s("features", 300), _s("sport", 40),
            bool(body.get("is_graded")), _s("grading_company", 40), _s("grade", 20),
            _s("cert_number", 40), price, _s("notes", 500))
        card_id = row["id"]
        await inventory.log_event(conn, card_id, "created", to_status="available",
                                  actor=str(user["id"]))

    try:
        b = await inventory.stow_card(pool, card_id, zone_id, actor=str(user["id"]))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return JSONResponse({"id": card_id, "bin": b}, headers={"Cache-Control": "no-store"})


@app.post("/api/inventory/cards/{card_id}/status")
async def api_inventory_set_status(request: Request, card_id: int,
                                   user=Depends(require_inventory_access)):
    body = await request.json()
    to_status = str(body.get("status") or "").strip()
    try:
        await inventory.set_status(request.app.state.db, card_id, to_status,
                                   actor=str(user["id"]), note=str(body.get("note") or "")[:300])
    except inventory.TransitionError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    return JSONResponse({"ok": True}, headers={"Cache-Control": "no-store"})


@app.post("/api/inventory/cards/{card_id}/cant-find")
async def api_inventory_cant_find(request: Request, card_id: int,
                                  user=Depends(require_inventory_access)):
    """Fast cancel path from the pick queue — flags the card for review rather
    than blocking or guessing."""
    body = await request.json()
    await inventory.flag_cant_find(request.app.state.db, card_id, actor=str(user["id"]),
                                   note=str(body.get("note") or "")[:300])
    return JSONResponse({"ok": True}, headers={"Cache-Control": "no-store"})


@app.get("/api/inventory/pick-queue")
async def api_inventory_pick_queue(request: Request, user=Depends(require_inventory_access)):
    groups = await inventory.pick_queue(request.app.state.db)
    return JSONResponse({"groups": groups}, headers={"Cache-Control": "no-store"})


@app.get("/api/inventory/needs-location")
async def api_inventory_needs_location(request: Request, user=Depends(require_inventory_access)):
    cards = await inventory.needs_location_inbox(request.app.state.db)
    return JSONResponse({"cards": cards}, headers={"Cache-Control": "no-store"})


@app.get("/card-tracker", response_class=HTMLResponse)
async def card_tracker_page(request: Request):
    # Same member/sample split as the real dashboard ("/") — any paid member
    # gets their own portfolio; admins additionally see the Full Catalog
    # admin tools. No longer admin-only.
    user = request.session.get("user")
    # A paying local account gets its own portfolio here too — the tracker is
    # part of what a subscription buys. Admin tools below stay Discord-only.
    subscriber = None
    if not user:
        if await account_has_access(request):
            subscriber = {"id": current_account_id(request),
                          "username": request.session.get("account_email", "Member")}
        else:
            return login_redirect_or_preview(
                request, title="Card Tracker — Nexus Card Co",
                description=f"Track up to {MAX_USER_PORTFOLIO_CARDS} Pokémon or One Piece cards — "
                            "daily price history, momentum, and a profit-potential score. Sign in "
                            "with Discord to build your portfolio.")
    if user and is_demo(request):
        return RedirectResponse("/sample-card-tracker")
    return templates.TemplateResponse(request, "card_tracker.html", {
        "request": request,
        "username": (user or subscriber)["username"],
        "avatar": user.get("avatar") if user else None,
        "user_id": (user or subscriber)["id"],
        # A subscriber is never an admin or a mod: their id is a local account
        # id, and comparing it against Discord ADMIN_USER_IDS would be a
        # category error even though the ranges can't collide.
        "is_admin": bool(user) and int(user["id"]) in ADMIN_USER_IDS,
        "is_mod": bool(user) and request.session.get("mod", False),
        "max_portfolio_cards": MAX_USER_PORTFOLIO_CARDS,
        "default_visible_columns": DEFAULT_VISIBLE_COLUMNS,
    })


@app.get("/weekly", response_class=HTMLResponse)
async def weekly_page(request: Request):
    """"This week" price-move lists. Same access as /catalog: members and
    paying accounts see everything; guests and demo/role-less accounts see
    the guest tier (cards from the newest sets only, filtered in
    /api/weekly-report). Not signed in at all gets the sign-in preview."""
    user = request.session.get("user")
    if user:
        if not await terms_current(request, user):
            return RedirectResponse("/terms")
    elif not is_guest(request) and not await account_has_access(request):
        return login_redirect_or_preview(
            request, title="This Week's Price Moves — Nexus Card Co",
            description="Weekly lists of the biggest card price risers, fallers and "
                        "cards worth watching. Sign in with Discord or continue as a "
                        "guest to see them.")
    return templates.TemplateResponse(request, "weekly.html", {
        "request": request,
        **await _viewer_context(request, user, allow_account=True),
    })


def _weekly_json_value(v):
    """asyncpg hands back Decimal and date objects; JSON wants plain values."""
    if isinstance(v, Decimal):
        return float(v)
    if hasattr(v, "isoformat"):
        return v.isoformat()
    return v


async def _weekly_guest_rows(pool, rows: list) -> list:
    """The guest tier's view of a week: only cards from the sets a guest can
    see in the Catalog (the same per-game ceiling), the first LIST_SIZE of
    each list, re-ranked from 1. A row with no Catalog card behind it can't be
    placed in a set, so it is left out."""
    ids = sorted({r["catalog_id"] for r in rows if r.get("catalog_id")})
    if not ids:
        return []
    async with pool.acquire() as conn:
        found = await conn.fetch(
            "SELECT id, game, set_id FROM catalog_cards WHERE id = ANY($1::int[])", ids)
    set_of = {r["id"]: (r["game"], str(r["set_id"] or "")) for r in found}
    allowed: dict = {}
    for g in {g for g, _s in set_of.values()}:
        try:
            ceiling = await _catalog_guest_ceiling(pool, g, ["english", "japanese"])
        except Exception:
            logger.exception("Weekly report: guest set list failed for %s", g)
            ceiling = []
        allowed[g] = {str(s) for s in ceiling}
    out, counts = [], {}
    for r in rows:
        place = set_of.get(r.get("catalog_id"))
        if not place or place[0] != r["game"] or place[1] not in allowed.get(place[0], ()):
            continue
        n = counts.get((r["game"], r["list"]), 0)
        if n >= weekly_report.LIST_SIZE:
            continue
        counts[(r["game"], r["list"])] = n + 1
        out.append({**r, "rank": n + 1})
    return out


@app.get("/api/weekly-report")
@limiter.limit("60/minute")
async def api_weekly_report(request: Request, week: str = "", game: str = "",
                            user=Depends(get_current_user_or_guest)):
    pool = request.app.state.db
    guest_tier = bool(user.get("guest"))
    if game and game not in games.KEYS:
        raise HTTPException(status_code=400, detail="Unknown game.")
    weeks = await weekly_report.report_weeks(pool)
    chosen = None
    if week:
        try:
            chosen = datetime.strptime(week, "%Y-%m-%d").date()
        except ValueError:
            raise HTTPException(status_code=400, detail="That week isn't a valid date.")
        if chosen not in weeks:
            raise HTTPException(status_code=404, detail="There is no report for that week.")
    elif weeks:
        chosen = weeks[0]
    rows = []
    if chosen is not None:
        raw = await weekly_report.read_report(pool, chosen, game or None)
        rows = [{k: _weekly_json_value(v) for k, v in dict(r).items()} for r in raw]
    if guest_tier:
        rows = await _weekly_guest_rows(pool, rows)
        mine = []
    else:
        rows = [r for r in rows if (r.get("rank") or 0) <= weekly_report.LIST_SIZE]
        async with pool.acquire() as conn:
            mine = await conn.fetch(
                "SELECT card_id FROM user_tracked_cards WHERE user_id = $1", int(user["id"]))
    return JSONResponse({
        "week": chosen.isoformat() if chosen else None,
        "weeks": [w.isoformat() for w in weeks],
        "games": [{"key": g.key, "label": g.label} for g in games.GAMES],
        "lists": [{"key": k, "label": label} for k, label in weekly_report.LISTS],
        # Longer windows: risers and fallers only, keyed "<list>_<period>".
        "periods": [{"key": "1w", "label": "1 week", "weeks": 1,
                     "lists": [{"key": k, "label": label} for k, label in weekly_report.LISTS]}]
                   + [{"key": p, "label": label, "weeks": weeks,
                       "lists": [{"key": f"{kind}_{p}", "label": kl}
                                 for kind, kl in (("risers", "Biggest risers"),
                                                  ("fallers", "Biggest fallers"))]}
                      for p, label, weeks, _tol in weekly_report.PERIODS],
        "rows": rows,
        "my_card_ids": [r["card_id"] for r in mine],
    }, headers={"Cache-Control": "no-store"})


@app.post("/api/weekly-report/regenerate")
@limiter.limit("10/hour")
async def api_weekly_report_regenerate(request: Request, user=Depends(require_admin)):
    """Admin only: refresh the catalog's weekly prices and rebuild this
    week's lists now, instead of waiting for the scheduler."""
    pool = request.app.state.db
    captured = await weekly_report.capture_catalog_week(pool)
    summary = await weekly_report.generate_report(pool)
    logger.info("Weekly report: rebuilt by admin %s (%s catalog price(s) captured)",
                user["id"], captured)
    return JSONResponse({"ok": True, "captured": captured, **summary},
                        headers={"Cache-Control": "no-store"})

# The trial's data source: a real, curated portfolio (not synthetic data like
# /sample's) shown read-only to demo members as a taste of the live tracker.
# Owned by this one Discord user deliberately — an admin curates it exactly
# like their own portfolio, via the same Add/Remove tools on the real page.
TRIAL_PORTFOLIO_USER_ID = 96718322170597376
TRIAL_PORTFOLIO_SAMPLE_SIZE = 10

@app.get("/sample-card-tracker", response_class=HTMLResponse)
async def sample_card_tracker_page(request: Request):
    """Read-only trial: guests (no Discord account), demo/no-role members,
    and staff previewing it — up to 10 random cards from
    TRIAL_PORTFOLIO_USER_ID's real portfolio, view + sort/filter only, no
    add/remove/anything else. Same guest-tier extension as the Grading
    Calculator/Catalog; a real premium member is sent to their own
    portfolio instead."""
    user = request.session.get("user")
    if user:
        is_staff = int(user["id"]) in ADMIN_USER_IDS or request.session.get("mod", False)
        if not is_demo(request) and not is_staff:
            return RedirectResponse("/card-tracker")
    elif not is_guest(request):
        return login_redirect_or_preview(
            request, title="Card Tracker Trial — Nexus Card Co",
            description="See the Card Tracker in action with a live sample portfolio. "
                        "Sign in with Discord or continue as a guest to try it.")
    return templates.TemplateResponse(request, "sample_card_tracker.html", {
        "request": request,
        **await _viewer_context(request, user),
        # The upsell copy quotes the portfolio size; passing it keeps that
        # promise in step with the real cap instead of drifting.
        "max_portfolio_cards": MAX_USER_PORTFOLIO_CARDS,
    })

def _f_num(x):
    return float(x) if x is not None else None

def _canon_ident(s):
    return re.sub(r"[^a-z0-9]", "", (s or "").lower())

def _serialize_tracker_row(r) -> dict:
    """Shared row->JSON shape for the admin Full Catalog list and a member's
    Portfolio list — same columns, only the SQL's WHERE/JOIN differs between
    the two callers."""
    return {
        "id": r["id"],
        "name": r["name"],
        "game": r["game"],
        "language": r["language"],
        "set_name": r["set_name"],
        "card_number": r["card_number"],
        "variant": r["variant"],
        # Riftbound's catalog link (TCGGO's card id) — lets the Catalog mark
        # the exact version as tracked; None for other games.
        "source_id": r["source_id"],
        "justtcg_name": r["justtcg_name"],
        "justtcg_set": r["justtcg_set"],
        "justtcg_number": r["justtcg_number"],
        # Flag likely wrong matches: JustTCG's name differs from ours.
        "match_suspect": bool(r["justtcg_name"]) and
                         _canon_ident(r["justtcg_name"]) != _canon_ident(r["name"]),
        "release_date": r["release_date"].isoformat() if r["release_date"] else None,
        "price_low": _f_num(r["price_low"]),
        "price_mid": _f_num(r["price_mid"]),
        "price_high": _f_num(r["price_high"]),
        "captured_at": r["captured_at"].isoformat() if r["captured_at"] else None,
        "momentum_7d": _f_num(r["momentum_7d"]),
        "momentum_30d": _f_num(r["momentum_30d"]),
        "momentum_180d": _f_num(r["momentum_180d"]),
        "liquidity_score": _f_num(r["liquidity_score"]),
        "age_days": r["age_days"],
        "potential_score": _f_num(r["potential_score"]),
        "computed_at": r["computed_at"].isoformat() if r["computed_at"] else None,
    }

_TRACKER_ROW_COLUMNS = """
    tc.id, tc.name, tc.game, tc.language, tc.set_name, tc.card_number, tc.variant, tc.source_id,
    tc.release_date, tc.justtcg_name, tc.justtcg_set, tc.justtcg_number,
    ps.price_low, ps.price_mid, ps.price_high, ps.captured_at,
    cs.momentum_7d, cs.momentum_30d, cs.momentum_180d, cs.liquidity_score,
    cs.age_days, cs.potential_score, cs.computed_at
"""
_TRACKER_ROW_JOINS = """
    LEFT JOIN LATERAL (
        SELECT * FROM price_snapshots WHERE card_id = tc.id
        ORDER BY captured_at DESC LIMIT 1
    ) ps ON true
    LEFT JOIN LATERAL (
        SELECT * FROM card_scores WHERE card_id = tc.id
        ORDER BY computed_at DESC LIMIT 1
    ) cs ON true
"""

@app.get("/api/card-tracker/list")
async def api_card_tracker_list(request: Request, user=Depends(require_admin)):
    """Full shared catalog — admin-only 'Full Catalog' view."""
    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(
            f"""
            SELECT {_TRACKER_ROW_COLUMNS}
            FROM tracked_cards tc
            {_TRACKER_ROW_JOINS}
            ORDER BY cs.potential_score DESC NULLS LAST, tc.name ASC
            """
        )
    return JSONResponse([_serialize_tracker_row(r) for r in rows],
                        headers={"Cache-Control": "no-store"})

@app.get("/api/card-tracker/portfolio")
async def api_portfolio_list(request: Request, user=Depends(get_member_or_subscriber)):
    """The caller's own tracked cards — any paid member, not just admins."""
    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(
            f"""
            SELECT {_TRACKER_ROW_COLUMNS}
            FROM user_tracked_cards utc
            JOIN tracked_cards tc ON tc.id = utc.card_id
            {_TRACKER_ROW_JOINS}
            WHERE utc.user_id = $1
            ORDER BY cs.potential_score DESC NULLS LAST, tc.name ASC
            """, int(user["id"]))
    return JSONResponse([_serialize_tracker_row(r) for r in rows],
                        headers={"Cache-Control": "no-store"})

@app.get("/api/card-tracker/trial")
async def api_trial_list(request: Request, user=Depends(require_trial_viewer)):
    """Up to TRIAL_PORTFOLIO_SAMPLE_SIZE random cards from
    TRIAL_PORTFOLIO_USER_ID's real portfolio — read-only, re-randomized on
    every call. Detail lookups (api_trial_history) aren't limited to this
    exact sample, so re-randomizing on reload never makes a card
    unreachable."""
    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(
            f"""
            SELECT {_TRACKER_ROW_COLUMNS}
            FROM user_tracked_cards utc
            JOIN tracked_cards tc ON tc.id = utc.card_id
            {_TRACKER_ROW_JOINS}
            WHERE utc.user_id = $1
            ORDER BY RANDOM()
            LIMIT $2
            """, TRIAL_PORTFOLIO_USER_ID, TRIAL_PORTFOLIO_SAMPLE_SIZE)
    return JSONResponse([_serialize_tracker_row(r) for r in rows],
                        headers={"Cache-Control": "no-store"})

async def _catalog_add_fields(pool, game: str, body) -> dict:
    """The tracked-card fields for adding a card of a game priced from its
    catalog (games.priced_from_catalog — Riftbound, One Piece, Lorcana and
    Gundam), read from the
    catalog row the browser picked (body["catalog_id"]).

    Nothing else in the request is trusted for these games: the name, number
    and version all come from that row, so a card can never be tracked under
    details that differ from the product it's priced from. See
    card_tracker.catalog_card_identity for why the number may carry the
    version."""
    try:
        catalog_id = int(body.get("catalog_id"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Pick a card from the search results.")
    async with pool.acquire() as conn:
        ident = await catalog_card_identity(conn, game, catalog_id)
    if not ident:
        label = games.get(game).label if games.get(game) else "card"
        raise HTTPException(status_code=404, detail=f"That card isn't in the {label} catalog.")
    return ident


@app.post("/api/card-tracker/portfolio/search")
@limiter.limit("60/hour")
async def api_portfolio_search(request: Request, user=Depends(get_member_or_subscriber)):
    """Free (no PPT/JustTCG credits) — searches the already-populated
    catalog_cards table so a member can find a card to add without spending
    anything. If a card genuinely isn't in the catalog yet, it isn't
    findable here; the same limitation resolve_tcgplayer_ids already has.

    `language` is optional — English and Japanese are separate products
    (see catalog.py), so when the caller picks one (the card-tracker page's
    Pokemon-only language dropdown) results are filtered to it; omitted
    (One Piece, which has no language split in this app) returns matches
    across whatever languages exist, each labeled so they're distinguishable
    either way."""
    body = await request.json()
    game = body.get("game", "")
    query = (body.get("query") or "").strip()
    language = body.get("language")
    if game not in VALID_GAMES:
        raise HTTPException(status_code=400, detail="Unknown game.")
    if len(query) < 2:
        raise HTTPException(status_code=400, detail="query must be at least 2 characters")
    if language is not None:
        language = price_sources.ppt_language(language)
    # version is in the DISTINCT ON: two Riftbound versions of one card are
    # two products, and collapsing them would hide one from the results.
    async with request.app.state.db.acquire() as conn:
        if language:
            rows = await conn.fetch(
                "SELECT DISTINCT ON (card_name, set_name, card_number, rarity, version, language) "
                "id, card_name, set_name, card_number, rarity, version, tcgplayer_id, language "
                "FROM catalog_cards WHERE game = $1 AND language = $2 AND card_name ILIKE $3 "
                "ORDER BY card_name, set_name, card_number, rarity, version, language LIMIT 25",
                game, language, f"%{query}%")
        else:
            rows = await conn.fetch(
                "SELECT DISTINCT ON (card_name, set_name, card_number, rarity, version, language) "
                "id, card_name, set_name, card_number, rarity, version, tcgplayer_id, language "
                "FROM catalog_cards WHERE game = $1 AND card_name ILIKE $2 "
                "ORDER BY card_name, set_name, card_number, rarity, version, language LIMIT 25",
                game, f"%{query}%")
    return JSONResponse([
        # id lets the Collectr preview point a corrected match straight at a
        # catalog row, and is what a Riftbound add sends back (see
        # _catalog_add_fields); a Pokemon add ignores it.
        {"id": r["id"], "name": r["card_name"], "set_name": r["set_name"],
         "card_number": r["card_number"],
         "variant": r["rarity"] or None, "version": r["version"] or None,
         "tcgplayer_id": r["tcgplayer_id"] or None,
         "language": r["language"]}
        for r in rows
    ], headers={"Cache-Control": "no-store"})

@app.post("/api/card-tracker/portfolio/add")
@limiter.limit("60/hour")
async def api_portfolio_add(request: Request, user=Depends(get_member_or_subscriber)):
    """Add one card (from a /portfolio/search result) to the caller's
    portfolio. Ensures the card exists in the shared catalog first (free
    insert if it's genuinely new — Pokemon adds already carry a
    tcgplayer_id from the search, skipping the usual free-resolve step
    entirely), then auto-backdates it exactly like any other brand-new
    catalog card if this member is the first to ever track it."""
    body = await request.json()
    game = body.get("game", "")
    name = (body.get("name") or "").strip()[:200]
    set_name = (body.get("set_name") or "").strip()[:200]
    card_number = (body.get("card_number") or "").strip()[:40]
    variant = (body.get("variant") or "").strip()[:200] or None
    tcgplayer_id = (body.get("tcgplayer_id") or "").strip()[:40] or None
    language = price_sources.ppt_language(body.get("language"))
    source_id = None
    user_id = int(user["id"])
    pool = request.app.state.db
    if games.priced_from_catalog(game):
        ident = await _catalog_add_fields(pool, game, body)
        name, set_name, card_number = ident["name"], ident["set_name"], ident["card_number"]
        variant, language, source_id = ident["variant"], ident["language"], ident["source_id"]
    if game not in VALID_GAMES or not name:
        raise HTTPException(status_code=400, detail="game and name required")

    async with pool.acquire() as conn:
        count = await conn.fetchval(
            "SELECT COUNT(*) FROM user_tracked_cards WHERE user_id = $1", user_id)
        if count >= MAX_USER_PORTFOLIO_CARDS:
            raise HTTPException(
                status_code=400,
                detail=f"Your portfolio is full ({MAX_USER_PORTFOLIO_CARDS} cards) "
                       f"— remove a card before adding another")

        async with conn.transaction():
            insert_row = await conn.fetchrow(
                "INSERT INTO tracked_cards (name, game, set_name, card_number, variant, "
                "tcgplayer_id, language, source_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) "
                "ON CONFLICT (game, name, set_name, card_number, language) DO NOTHING RETURNING id",
                name, game, set_name, card_number,
                variant, tcgplayer_id if game == "pokemon" else None, language, source_id)
            is_new = insert_row is not None
            if is_new:
                card_id = insert_row["id"]
                total = await conn.fetchval("SELECT COUNT(*) FROM tracked_cards")
                if total > MAX_TRACKED_CARDS:
                    raise HTTPException(
                        status_code=400,
                        detail=f"The shared card catalog is at its cap "
                               f"({MAX_TRACKED_CARDS} cards) — this particular "
                               f"card isn't tracked by anyone yet, so it can't be added right "
                               f"now. An admin can raise the cap in card_tracker.py.")
            else:
                existing = await conn.fetchrow(
                    "SELECT id FROM tracked_cards WHERE game=$1 AND name=$2 "
                    "AND set_name=$3 AND card_number=$4 AND language=$5",
                    game, name, set_name, card_number, language)
                card_id = existing["id"]
                if source_id and game != optcg.GAME:
                    # Links a row tracked before it had one; never re-points one.
                    # Never for One Piece: a card tracked before the catalog
                    # existed is priced by JustTCG and must stay on that one
                    # source (mixing two would corrupt its score history).
                    await conn.execute(
                        "UPDATE tracked_cards SET source_id = $1 "
                        "WHERE id = $2 AND source_id IS NULL", source_id, card_id)
            linked = await conn.execute(
                "INSERT INTO user_tracked_cards (user_id, card_id) VALUES ($1, $2) "
                "ON CONFLICT DO NOTHING", user_id, card_id)
        # "INSERT 0 0" means the card was already in this portfolio.
        new_count = count + (0 if linked.endswith(" 0") else 1)

    refresh = {"snapshot_added": False, "credits": 0, "scored": False}
    async with httpx.AsyncClient(timeout=30.0) as client:
        if is_new and game == "pokemon" and tcgplayer_id:
            await auto_backdate_new_card(client, pool, card_id, name, tcgplayer_id, language=language)
        # Whether new or already in the shared catalog — this fills in
        # today's price (if missing) and a fresh score right away, so the
        # 7d/30d/score columns aren't blank until the next scheduled sweep.
        try:
            refresh = await refresh_one_card(client, pool, card_id)
        except Exception:
            logger.exception("Portfolio: post-add refresh failed for %r (id %d)", name, card_id)

    logger.info("Portfolio: user %s added %r (card_id=%d, new_to_catalog=%s, refresh=%s)",
                user_id, name, card_id, is_new, refresh)
    return JSONResponse({"ok": True, "card_id": card_id, "portfolio_count": new_count,
                        "new_to_catalog": is_new, "scored": refresh["scored"]},
                       headers={"Cache-Control": "no-store"})

@app.post("/api/card-tracker/portfolio/remove")
@limiter.limit("60/hour")
async def api_portfolio_remove(request: Request, user=Depends(get_member_or_subscriber)):
    """Unlink cards from the caller's OWN portfolio only — never touches
    tracked_cards/price_snapshots, so the card and its history survive for
    anyone else still tracking it. No cap; unlinking is cheap."""
    body = await request.json()
    ids = body.get("card_ids")
    if not isinstance(ids, list) or not ids or not all(_is_int_id(i) for i in ids):
        raise HTTPException(status_code=400, detail="card_ids (non-empty list of int) required")
    user_id = int(user["id"])
    async with request.app.state.db.acquire() as conn:
        result = await conn.execute(
            "DELETE FROM user_tracked_cards WHERE user_id = $1 AND card_id = ANY($2::int[])",
            user_id, ids)
    removed = int(result.split()[-1]) if result else 0
    return JSONResponse({"ok": True, "removed": removed}, headers={"Cache-Control": "no-store"})

@app.get("/api/card-tracker/prefs")
async def api_tracker_prefs_get(request: Request, user=Depends(get_member_or_subscriber)):
    """Saved column-visibility choice for the card-tracker table. null
    visible_columns means no preference saved yet — the page falls back to
    DEFAULT_VISIBLE_COLUMNS client-side."""
    async with request.app.state.db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT visible_columns FROM card_tracker_prefs WHERE user_id = $1",
            int(user["id"]))
    columns = None
    if row:
        columns = row["visible_columns"]
        if isinstance(columns, str):   # asyncpg hands back JSONB as text absent a registered codec
            try:
                columns = json.loads(columns)
            except (TypeError, ValueError):
                columns = None
    return JSONResponse(
        {"visible_columns": columns, "default_visible_columns": DEFAULT_VISIBLE_COLUMNS},
        headers={"Cache-Control": "no-store"})

@app.post("/api/card-tracker/prefs")
@limiter.limit("30/hour")
async def api_tracker_prefs_save(request: Request, user=Depends(get_member_or_subscriber)):
    body = await request.json()
    columns = body.get("visible_columns")
    if (not isinstance(columns, list)
            or not all(isinstance(c, str) and c in TRACKER_COLUMN_KEYS for c in columns)):
        raise HTTPException(
            status_code=400,
            detail=f"visible_columns must be a list drawn from {TRACKER_COLUMN_KEYS}")
    # Dedupe while preserving order — a stray double-toggle client-side
    # shouldn't be able to write duplicate entries into storage.
    columns = list(dict.fromkeys(columns))
    async with request.app.state.db.acquire() as conn:
        await conn.execute(
            "INSERT INTO card_tracker_prefs (user_id, visible_columns, updated_at) "
            "VALUES ($1, $2::jsonb, NOW()) "
            "ON CONFLICT (user_id) DO UPDATE SET visible_columns = EXCLUDED.visible_columns, "
            "updated_at = NOW()",
            int(user["id"]), json.dumps(columns))
    return JSONResponse({"ok": True, "visible_columns": columns},
                        headers={"Cache-Control": "no-store"})

async def _card_history_payload(conn, card_id: int):
    """Shared body for api_card_tracker_history and api_trial_history — full
    price history + a live score explanation for one card. None if the card
    doesn't exist."""
    def _f(x):
        return float(x) if x is not None else None
    card = await conn.fetchrow(
        "SELECT id, name, game, language, set_name, card_number, variant, release_date, "
        "justtcg_name, justtcg_set, justtcg_number "
        "FROM tracked_cards WHERE id = $1", card_id)
    if card is None:
        return None
    snaps = await conn.fetch(
        "SELECT captured_at, price_low, price_mid, price_high FROM price_snapshots "
        "WHERE card_id = $1 ORDER BY captured_at ASC", card_id)
    # Recompute the full component breakdown live so the UI can show WHY the
    # card scores what it does (card_scores stores only the headline numbers).
    explain = card_scoring.score_card([dict(s) for s in snaps], card["release_date"]) if snaps else None
    return {
        "card": {
            "id": card["id"], "name": card["name"], "game": card["game"],
            "language": card["language"],
            "set_name": card["set_name"], "card_number": card["card_number"],
            "variant": card["variant"],
            "justtcg_name": card["justtcg_name"], "justtcg_set": card["justtcg_set"],
            "justtcg_number": card["justtcg_number"],
            "release_date": card["release_date"].isoformat() if card["release_date"] else None,
        },
        "snapshots": [
            {"captured_at": s["captured_at"].isoformat(),
             "price_low": _f(s["price_low"]), "price_mid": _f(s["price_mid"]),
             "price_high": _f(s["price_high"])}
            for s in snaps
        ],
        "explain": explain,
    }

@app.get("/api/card-tracker/history")
async def api_card_tracker_history(request: Request, card_id: int, user=Depends(get_member_or_subscriber)):
    async with request.app.state.db.acquire() as conn:
        payload = await _card_history_payload(conn, card_id)
    if payload is None:
        raise HTTPException(status_code=404, detail="Card not found")
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})

@app.get("/api/card-tracker/trial/history")
async def api_trial_history(request: Request, card_id: int, user=Depends(require_trial_viewer)):
    """Same payload as api_card_tracker_history, restricted to cards that are
    actually in TRIAL_PORTFOLIO_USER_ID's portfolio — a trial viewer can look
    up any card that's ever been in the demo portfolio, not just whichever
    TRIAL_PORTFOLIO_SAMPLE_SIZE the random sample happened to include on this
    particular load."""
    async with request.app.state.db.acquire() as conn:
        owned = await conn.fetchval(
            "SELECT 1 FROM user_tracked_cards WHERE user_id = $1 AND card_id = $2",
            TRIAL_PORTFOLIO_USER_ID, card_id)
        if not owned:
            raise HTTPException(status_code=404, detail="Card not found")
        payload = await _card_history_payload(conn, card_id)
    if payload is None:
        raise HTTPException(status_code=404, detail="Card not found")
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})

# Refresh runs as a background task: properly paced for JustTCG's 10/min
# limit, a full run can take several minutes — far too long for one request.
def _tracker_refresh_state(app) -> dict:
    st = getattr(app.state, "tracker_refresh", None)
    if st is None:
        st = {"running": False, "started_at": None, "finished_at": None,
              "result": None, "error": None}
        app.state.tracker_refresh = st
    return st

async def _run_tracker_refresh(app) -> None:
    st = app.state.tracker_refresh
    pool = app.state.db
    try:
        await ensure_card_tracker_schema(pool)
        added = await sync_watchlist(pool)
        # Pokemon via PokemonPriceTracker (resolved free from catalog_cards),
        # One Piece via JustTCG. Split deliberately: see card_tracker.run_ingest.
        ppt = await run_ppt_ingest(pool)
        ingest = await run_ingest(pool)
        # Lorcana, Gundam and catalog-added One Piece cards are copied from
        # the catalog (free). Own try/except so it can't fail the refresh.
        try:
            catalog_snaps = await run_all_catalog_snapshots(pool)
        except Exception:
            logger.exception("Card tracker refresh: catalog snapshots failed")
            catalog_snaps = {"snapshots": 0, "by_game": {}}
        scoring = await run_scoring(pool)
        st["result"] = {
            "watchlist_added": added,
            # Both sources contribute snapshots; the totals are summed for the
            # headline and broken out below so a failure in one is still visible.
            "snapshots": ppt["snapshots"] + ingest["snapshots"] + catalog_snaps["snapshots"],
            "catalog_snapshots": catalog_snaps["snapshots"],
            "resolved": ppt["resolved"] + ingest["resolved"],
            "backfilled": ingest.get("backfilled", 0),
            "failures": (ppt["failed"] + ingest["failed"])[:20],
            "justtcg_calls": ingest.get("justtcg_calls", 0),
            "ppt_credits": ppt["credits"],
            "ppt_snapshots": ppt["snapshots"],
            "ppt_cards": ppt["cards"],
            "ppt_rate_limited": ppt["rate_limited"],
            # The per-day guarantee, as a number rather than an assumption.
            "priced_today": ppt["priced_today"],
            "tracked_total": ppt["total"],
            "missing_today": ppt["missing"],
            "onepiece_snapshots": ingest["snapshots"],
            "scored": scoring["scored"],
        }
    except Exception as e:
        logger.exception("Card tracker refresh failed")
        st["error"] = str(e)
    finally:
        st["running"] = False
        st["finished_at"] = datetime.utcnow().isoformat() + "Z"

@app.post("/api/card-tracker/refresh")
@limiter.limit("3/hour")
async def api_card_tracker_refresh(request: Request, user=Depends(require_admin)):
    # Spending the JustTCG call budget stays admin-only; mods can view.
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Refresh is admin-only")
    st = _tracker_refresh_state(request.app)
    if st["running"]:
        raise HTTPException(status_code=409, detail="A refresh is already running")
    st.update(running=True, started_at=datetime.utcnow().isoformat() + "Z",
              finished_at=None, result=None, error=None)
    asyncio.create_task(_run_tracker_refresh(request.app))
    return JSONResponse({"ok": True, "started": True}, headers={"Cache-Control": "no-store"})

@app.get("/api/card-tracker/refresh/status")
async def api_card_tracker_refresh_status(request: Request, user=Depends(require_admin)):
    state = dict(_tracker_refresh_state(request.app))
    if not state["running"]:
        eastern = ZoneInfo("America/New_York")
        now = datetime.now(eastern)
        target = now.replace(hour=CARD_TRACKER_SCHEDULE_HOUR, minute=CARD_TRACKER_SCHEDULE_MINUTE,
                             second=0, microsecond=0)
        if target <= now:
            target += timedelta(days=1)
        state["next_scheduled"] = target.isoformat()
    return JSONResponse(state, headers={"Cache-Control": "no-store"})

@app.post("/api/card-tracker/rematch")
@limiter.limit("30/hour")
async def api_card_tracker_rematch(request: Request, user=Depends(require_admin)):
    """Clear a card's JustTCG match AND its price/score history (which belong
    to the wrongly-matched card). The next ingest re-resolves it with the
    current matching logic. Admin-only because it deletes data."""
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Re-matching is admin-only")
    body = await request.json()
    card_id = body.get("card_id")
    if not _is_int_id(card_id):
        raise HTTPException(status_code=400, detail="card_id (int) required")
    async with request.app.state.db.acquire() as conn:
        card = await conn.fetchrow("SELECT id, name FROM tracked_cards WHERE id = $1", card_id)
        if card is None:
            raise HTTPException(status_code=404, detail="Card not found")
        async with conn.transaction():
            await conn.execute("DELETE FROM card_scores WHERE card_id = $1", card_id)
            deleted = await conn.execute("DELETE FROM price_snapshots WHERE card_id = $1", card_id)
            await conn.execute(
                "UPDATE tracked_cards SET justtcg_card_id = NULL, justtcg_name = NULL, "
                "justtcg_set = NULL, justtcg_number = NULL WHERE id = $1", card_id)
    logger.info("Card tracker: match cleared for %r (id %d) by admin %s; %s",
                card["name"], card_id, user["id"], deleted)
    return JSONResponse({"ok": True}, headers={"Cache-Control": "no-store"})

@app.post("/api/card-tracker/reset-history")
@limiter.limit("30/hour")
async def api_card_tracker_reset_history(request: Request, user=Depends(require_admin)):
    """Clear price/score history WITHOUT touching the JustTCG match, so the
    next ingest treats the card as a first-time fetch and re-requests the
    30-day priceHistory backfill — no extra search/resolution API call spent.

    Use this when a card's momentum looks flat (7D == 30D): that almost
    always means it only has 1-2 snapshot rows (e.g. from before the
    backfill feature existed, or from testing), so both windows fall back
    to the same single baseline price. body: {"card_id": int} or
    {"all": true} to reset every tracked card in one go."""
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Resetting history is admin-only")
    body = await request.json()
    reset_all = bool(body.get("all"))
    card_id = body.get("card_id")
    if not reset_all and not _is_int_id(card_id):
        raise HTTPException(status_code=400, detail="card_id (int) or all=true required")

    async with request.app.state.db.acquire() as conn:
        if reset_all:
            async with conn.transaction():
                await conn.execute("DELETE FROM card_scores")
                deleted = await conn.execute("DELETE FROM price_snapshots")
            forget_riftbound_history()
            count = await conn.fetchval("SELECT COUNT(*) FROM tracked_cards")
            logger.info("Card tracker: history reset for ALL cards by admin %s; %s",
                        user["id"], deleted)
            return JSONResponse({"ok": True, "cards_affected": count},
                                headers={"Cache-Control": "no-store"})

        card = await conn.fetchrow("SELECT id, name FROM tracked_cards WHERE id = $1", card_id)
        if card is None:
            raise HTTPException(status_code=404, detail="Card not found")
        async with conn.transaction():
            await conn.execute("DELETE FROM card_scores WHERE card_id = $1", card_id)
            deleted = await conn.execute("DELETE FROM price_snapshots WHERE card_id = $1", card_id)
    # A Riftbound card's history is pulled again on the next price sweep.
    forget_riftbound_history(card_id)
    logger.info("Card tracker: history reset for %r (id %d) by admin %s; %s",
                card["name"], card_id, user["id"], deleted)
    return JSONResponse({"ok": True, "cards_affected": 1}, headers={"Cache-Control": "no-store"})

def _validate_card_ids(body: dict) -> list:
    """No count cap — removal is just a DELETE, cheap regardless of how many
    cards are selected. The cap belongs to backdate (see
    _validate_backdate_card_ids), which spends PPT credits per card."""
    ids = body.get("card_ids")
    if not isinstance(ids, list) or not ids or not all(_is_int_id(i) for i in ids):
        raise HTTPException(status_code=400, detail="card_ids (non-empty list of int) required")
    return ids

def _validate_backdate_card_ids(body: dict) -> list:
    ids = _validate_card_ids(body)
    if len(ids) > BACKDATE_MAX_CARDS:
        raise HTTPException(status_code=400,
                            detail=f"Select at most {BACKDATE_MAX_CARDS} cards at a time for backdating")
    return ids

@app.post("/api/card-tracker/remove")
@limiter.limit("30/hour")
async def api_card_tracker_remove(request: Request, user=Depends(require_admin)):
    """Permanently purge selected cards from the SHARED catalog (cascades to
    their price history, scores, AND every member's portfolio — this is not
    the same as a member removing a card from their own portfolio via
    /api/card-tracker/portfolio/remove, which never touches the shared data).
    Cards seeded from watchlist.py reappear on the next refresh unless also
    removed from that file — sync_watchlist never deletes."""
    body = await request.json()
    card_ids = _validate_card_ids(body)
    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, name FROM tracked_cards WHERE id = ANY($1::int[])", card_ids)
        if not rows:
            raise HTTPException(status_code=404, detail="No matching cards found")
        await conn.execute("DELETE FROM tracked_cards WHERE id = ANY($1::int[])", card_ids)
    logger.info("Card tracker: removed %d card(s) by admin %s: %s",
                len(rows), user["id"], ", ".join(r["name"] for r in rows))
    return JSONResponse({"ok": True, "removed": len(rows),
                        "names": [r["name"] for r in rows]},
                       headers={"Cache-Control": "no-store"})

# Backdate runs as a background task, same reasoning as the refresh flow: PPT's
# rate-limit pacing across up to BACKDATE_MAX_CARDS cards could run long enough
# to be a bad fit for a single request/response cycle.
def _tracker_backdate_state(app) -> dict:
    st = getattr(app.state, "tracker_backdate", None)
    if st is None:
        st = {"running": False, "started_at": None, "finished_at": None,
              "result": None, "error": None}
        app.state.tracker_backdate = st
    return st

async def _run_tracker_backdate(app, card_ids: list, days: int) -> None:
    st = app.state.tracker_backdate
    try:
        st["result"] = await run_ppt_backdate(app.state.db, card_ids, days)
    except Exception as e:
        logger.exception("Card tracker backdate failed")
        st["error"] = str(e)
    finally:
        st["running"] = False
        st["finished_at"] = datetime.utcnow().isoformat() + "Z"

@app.post("/api/card-tracker/backdate")
@limiter.limit("10/hour")
async def api_card_tracker_backdate(request: Request, user=Depends(require_admin)):
    """Backfill day-by-day raw prices for selected Pokemon cards via PPT's
    includeHistory param (30/60/180 days). Costs 2 PPT credits per card."""
    body = await request.json()
    card_ids = _validate_backdate_card_ids(body)
    days = body.get("days")
    if days not in BACKDATE_DAY_CHOICES:
        raise HTTPException(status_code=400,
                            detail=f"days must be one of {BACKDATE_DAY_CHOICES}")
    st = _tracker_backdate_state(request.app)
    if st["running"]:
        raise HTTPException(status_code=409, detail="A backdate is already running")
    st.update(running=True, started_at=datetime.utcnow().isoformat() + "Z",
              finished_at=None, result=None, error=None)
    asyncio.create_task(_run_tracker_backdate(request.app, card_ids, days))
    logger.info("Card tracker: backdate (%d days) started by admin %s for %d card(s)",
                days, user["id"], len(card_ids))
    return JSONResponse({"ok": True, "started": True}, headers={"Cache-Control": "no-store"})

@app.get("/api/card-tracker/backdate/status")
async def api_card_tracker_backdate_status(request: Request, user=Depends(require_admin)):
    return JSONResponse(dict(_tracker_backdate_state(request.app)),
                        headers={"Cache-Control": "no-store"})

# ── Tracker Management (admins + server mods) ────────────────────────────
# One place for the jobs that stock the shared catalogue: importing a set,
# seeding sealed product, and adding or re-seeding a single card. These used
# to be scattered across the Card Tracker page (set import) and curl-only
# endpoints (sealed seeding).
#
# Gated on require_server_mod — not the all_mods group, because every action
# here either spends PokemonPriceTracker credits or writes to a catalogue
# every member reads.

@app.get("/tracker-admin", response_class=HTMLResponse)
async def tracker_admin_page(request: Request, user=Depends(require_server_mod)):
    return templates.TemplateResponse(request, "tracker_admin.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": int(user["id"]) in ADMIN_USER_IDS,
        "is_mod": request.session.get("mod", False),
        "backdate_days": list(BACKDATE_DAY_CHOICES),
        "backdate_max": BACKDATE_MAX_CARDS,
    })


@app.post("/api/card-tracker/seed-card")
@limiter.limit("60/hour")
async def api_card_tracker_seed_card(request: Request,
                                     user=Depends(require_server_mod)):
    """Add one specific card to the shared tracked catalogue, or report that
    it's already there.

    This is the "seed a single card" path: pick an exact printing from the
    catalog search and it becomes eligible for nightly pricing. Returns
    whether it was newly added, plus its id so the caller can immediately
    re-seed its price history if wanted.
    """
    body = await request.json()
    game = body.get("game", "pokemon")
    name = (body.get("name") or "").strip()[:200]
    set_name = (body.get("set_name") or "").strip()[:200]
    card_number = (body.get("card_number") or "").strip()[:40]
    variant = (body.get("variant") or "").strip()[:200] or None
    tcgplayer_id = (body.get("tcgplayer_id") or "").strip()[:40] or None
    language = price_sources.ppt_language(body.get("language"))
    source_id = None
    pool = request.app.state.db
    if games.priced_from_catalog(game):
        ident = await _catalog_add_fields(pool, game, body)
        name, set_name, card_number = ident["name"], ident["set_name"], ident["card_number"]
        variant, language, source_id = ident["variant"], ident["language"], ident["source_id"]
    if game not in VALID_GAMES or not name:
        raise HTTPException(status_code=400, detail="Pick a card first.")

    async with pool.acquire() as conn:
        async with conn.transaction():
            inserted = await conn.fetchrow(
                "INSERT INTO tracked_cards (name, game, set_name, card_number, variant, "
                "tcgplayer_id, language, source_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) "
                "ON CONFLICT (game, name, set_name, card_number, language) "
                "DO NOTHING RETURNING id",
                name, game, set_name, card_number, variant,
                tcgplayer_id if game == "pokemon" else None, language, source_id)
            if inserted:
                card_id = inserted["id"]
                total = await conn.fetchval("SELECT COUNT(*) FROM tracked_cards")
                if total > MAX_TRACKED_CARDS:
                    raise HTTPException(
                        status_code=400,
                        detail="The shared card catalogue is at its cap. Raise "
                               "MAX_TRACKED_CARDS before adding more.")
            else:
                existing = await conn.fetchrow(
                    "SELECT id FROM tracked_cards WHERE game=$1 AND name=$2 "
                    "AND set_name=$3 AND card_number=$4 AND language=$5",
                    game, name, set_name, card_number, language)
                card_id = existing["id"]
    logger.info("Tracker: card %s (%s) seeded by %s (new=%s)",
                card_id, name, user["id"], bool(inserted))
    return JSONResponse({"card_id": card_id, "added": bool(inserted)},
                        headers={"Cache-Control": "no-store"})


@app.get("/api/card-tracker/catalog-stats")
async def api_card_tracker_catalog_stats(request: Request,
                                         user=Depends(require_server_mod)):
    """What's in the shared catalogue right now — so the page can show the
    effect of a seed rather than claiming success blindly."""
    async with request.app.state.db.acquire() as conn:
        tracked = await conn.fetchval("SELECT COUNT(*) FROM tracked_cards")
        sealed = await conn.fetchval("SELECT COUNT(*) FROM sealed_products")
        sealed_sets = await conn.fetchval(
            "SELECT COUNT(DISTINCT set_name) FROM sealed_products WHERE set_name <> ''")
        priced_today = await conn.fetchval(
            "SELECT COUNT(DISTINCT p.card_id) FROM price_snapshots p "
            "WHERE (p.captured_at AT TIME ZONE 'UTC')::date "
            "      = (NOW() AT TIME ZONE 'UTC')::date")
        referenced = await conn.fetchval(
            "SELECT COUNT(*) FROM tracked_cards t WHERE "
            "EXISTS (SELECT 1 FROM user_tracked_cards u WHERE u.card_id = t.id) "
            "OR EXISTS (SELECT 1 FROM portfolio_lots l WHERE l.card_id = t.id)")
    return JSONResponse({
        "tracked_cards": tracked,
        "referenced_cards": referenced,
        "priced_today": priced_today,
        "sealed_products": sealed,
        "sealed_sets": sealed_sets,
        "max_tracked": MAX_TRACKED_CARDS,
    }, headers={"Cache-Control": "no-store"})


# ── Custom portfolios ────────────────────────────────────────────────────
# The Card Tracker watchlist (above) answers "what am I watching". A
# portfolio answers "what do I own, what did it cost, what's it worth now" —
# see portfolios.py for why that needs per-purchase lots rather than one row
# per card.
#
# Everything here is per-member data reached by an id from the browser, so
# EVERY route checks ownership before touching a row. Open to full Discord
# members and paid accounts (get_member_or_subscriber), never guests: a
# portfolio needs an owner.

def _portfolio_json(value):
    """Decimal -> string for JSON. str() not float(): the whole point of
    holding money as Decimal is lost if it's rounded through a float on the
    way out."""
    if isinstance(value, Decimal):
        return str(value)
    return value


def _serialize_lot(lot, prices) -> dict:
    key = portfolios.item_key(lot)
    gain, pct, kind = portfolios.lot_gain(lot, prices.get(key))
    unit_price = portfolios.to_money(prices.get(key))
    return {
        "id": lot["id"],
        "kind": lot.get("kind") or ("card" if lot.get("card_id") else "sealed"),
        "card_id": lot.get("card_id"),
        "sealed_id": lot.get("sealed_id"),
        "name": lot.get("item_name") or "",
        "set_name": lot.get("set_name") or "",
        "language": lot.get("language") or "",
        "card_number": lot.get("card_number") or "",
        "variant": lot.get("variant") or "",
        "product_type": lot.get("product_type") or "",
        "quantity": lot["quantity"],
        "condition": lot["condition"],
        "unit_cost": _portfolio_json(lot["unit_cost"]),
        "fees": _portfolio_json(lot["fees"]),
        "purchased_on": lot["purchased_on"].isoformat() if lot.get("purchased_on") else None,
        "acquired_from": lot.get("acquired_from") or "",
        "sold_on": lot["sold_on"].isoformat() if lot.get("sold_on") else None,
        "sale_unit_price": _portfolio_json(lot.get("sale_unit_price")),
        "sale_fees": _portfolio_json(lot.get("sale_fees")),
        "notes": lot.get("notes") or "",
        "cost_basis": _portfolio_json(portfolios.cost_basis(lot)),
        "unit_price": _portfolio_json(unit_price),
        "market_value": _portfolio_json(portfolios.market_value(lot, prices.get(key))),
        "gain": _portfolio_json(gain),
        "gain_pct": pct,
        "gain_kind": kind,
        "closed": portfolios.is_closed(lot),
        # True when we filled the cost from market price because it was left
        # blank — the UI marks it so nobody mistakes it for a real receipt.
        "cost_is_estimated": bool(lot.get("cost_is_estimated")),
        # True when there's no price for this item at all — the UI says
        # "no price yet" rather than showing a misleading $0.
        "unpriced": unit_price is None and not portfolios.is_closed(lot),
    }


def _serialize_position(pos, prices) -> dict:
    out = {k: _portfolio_json(v) for k, v in pos.items() if k != "lots"}
    out["purchases"] = [_serialize_lot(l, prices) for l in pos["lots"]]
    return out


def _serialize_summary(summary: dict) -> dict:
    return {k: _portfolio_json(v) for k, v in summary.items()}


async def _require_own_portfolio(request: Request, user, portfolio_id: int):
    """403 unless this portfolio belongs to the caller. The id comes from the
    URL, so without this any member could read another's holdings by
    incrementing a number."""
    if not await portfolios.owns_portfolio(
            request.app.state.db, int(user["id"]), portfolio_id):
        raise HTTPException(status_code=403, detail="That isn't one of your portfolios.")


@app.get("/portfolios", response_class=HTMLResponse)
async def portfolios_page(request: Request):
    user = request.session.get("user")
    subscriber = None
    if not user:
        if await account_has_access(request):
            subscriber = {"id": current_account_id(request),
                          "username": request.session.get("account_email", "Member")}
        else:
            return login_redirect_or_preview(
                request, title="Portfolios — Nexus Card Co",
                description="Track what you paid, what it's worth now, and how your "
                            "cards and sealed product are performing over time.")
    if user and is_demo(request):
        return RedirectResponse("/sample-card-tracker")
    return templates.TemplateResponse(request, "portfolios.html", {
        "request": request,
        "username": (user or subscriber)["username"],
        "avatar": user.get("avatar") if user else None,
        "user_id": (user or subscriber)["id"],
        "is_admin": bool(user) and int(user["id"]) in ADMIN_USER_IDS,
        "is_mod": bool(user) and request.session.get("mod", False),
        "max_portfolios": portfolios.MAX_PORTFOLIOS_PER_USER,
        "max_items": portfolios.MAX_ITEMS_PER_USER,
        "card_conditions": [{"key": k, "label": price_sources.GRADE_LABELS.get(k, k)}
                            for k in portfolios.CARD_CONDITIONS],
        "sealed_conditions": [{"key": k, "label": portfolios.CONDITION_LABELS.get(k, k)}
                              for k in portfolios.SEALED_CONDITIONS],
        "common_sources": list(portfolios.COMMON_SOURCES),
        # Typical retail cost per sealed type, so the add form can prefill
        # "price paid" rather than making someone type the same figure every
        # time. Serialized as strings — see _portfolio_json on why not floats.
        "default_costs": {k: str(v) for k, v in portfolios.DEFAULT_SEALED_COST.items()},
    })


@app.get("/api/portfolios")
async def api_portfolios_list(request: Request, user=Depends(get_member_or_subscriber)):
    """Every portfolio the caller owns, each with its roll-up."""
    pool = request.app.state.db
    user_id = int(user["id"])
    rows = await portfolios.list_portfolios(pool, user_id)
    out = []
    for row in rows:
        lots = await portfolios.list_lots(pool, row["id"])
        prices = await portfolios.current_prices(pool, lots)
        out.append({
            "id": row["id"],
            "name": row["name"],
            "note": row["note"],
            "created_at": row["created_at"].isoformat() if row["created_at"] else None,
            "summary": _serialize_summary(portfolios.summarize(lots, prices)),
        })
    return JSONResponse({
        "portfolios": out,
        "items_used": await portfolios.distinct_item_count(pool, user_id),
        "max_items": portfolios.MAX_ITEMS_PER_USER,
        "max_portfolios": portfolios.MAX_PORTFOLIOS_PER_USER,
    }, headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios")
@limiter.limit("30/hour")
async def api_portfolios_create(request: Request, user=Depends(get_member_or_subscriber)):
    body = await request.json()
    portfolio, error = await portfolios.create_portfolio(
        request.app.state.db, int(user["id"]),
        body.get("name"), body.get("note") or "")
    if error:
        raise HTTPException(status_code=400, detail=error)
    return JSONResponse({"id": portfolio["id"], "name": portfolio["name"]},
                        headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios/{portfolio_id}/rename")
@limiter.limit("30/hour")
async def api_portfolios_rename(request: Request, portfolio_id: int,
                                user=Depends(get_member_or_subscriber)):
    await _require_own_portfolio(request, user, portfolio_id)
    body = await request.json()
    portfolio, error = await portfolios.rename_portfolio(
        request.app.state.db, int(user["id"]), portfolio_id,
        body.get("name"), body.get("note"))
    if error:
        raise HTTPException(status_code=400, detail=error)
    return JSONResponse({"id": portfolio["id"], "name": portfolio["name"]},
                        headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios/{portfolio_id}/delete")
@limiter.limit("30/hour")
async def api_portfolios_delete(request: Request, portfolio_id: int,
                                user=Depends(get_member_or_subscriber)):
    await _require_own_portfolio(request, user, portfolio_id)
    ok = await portfolios.delete_portfolio(
        request.app.state.db, int(user["id"]), portfolio_id)
    if not ok:
        raise HTTPException(status_code=404, detail="That portfolio doesn't exist.")
    logger.info("Portfolio %s deleted by %s", portfolio_id, user["id"])
    return JSONResponse({"deleted": True}, headers={"Cache-Control": "no-store"})


@app.get("/api/portfolios/{portfolio_id}/lots")
async def api_portfolio_lots(request: Request, portfolio_id: int,
                             user=Depends(get_member_or_subscriber)):
    await _require_own_portfolio(request, user, portfolio_id)
    pool = request.app.state.db
    lots = await portfolios.list_lots(pool, portfolio_id)
    prices = await portfolios.current_prices(pool, lots)
    positions = portfolios.group_positions(lots, prices)
    return JSONResponse({
        # Positions are what the table shows: one row per item, with its
        # individual purchases nested underneath. `lots` is kept alongside so
        # nothing that already reads it breaks.
        "positions": [_serialize_position(p, prices) for p in positions],
        "lots": [_serialize_lot(l, prices) for l in lots],
        "summary": _serialize_summary(portfolios.summarize(lots, prices)),
    }, headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios/{portfolio_id}/lots")
@limiter.limit("120/hour")
async def api_portfolio_lot_add(request: Request, portfolio_id: int,
                                user=Depends(get_member_or_subscriber)):
    """Record a purchase. The item must already exist in the shared catalog
    (cards) or in sealed_products — the client sends an id, never free-text
    card details, so a lot can't point at an item nothing prices."""
    await _require_own_portfolio(request, user, portfolio_id)
    body = await request.json()
    kind = (body.get("kind") or "card").strip().lower()
    if kind not in ("card", "sealed"):
        raise HTTPException(status_code=400, detail="Unknown item type.")
    try:
        item_id = int(body.get("item_id"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Pick an item to add.")

    pool = request.app.state.db
    # `kind` is checked against a two-value allowlist above, so the table name
    # is never attacker-controlled — same rule as the raffle wheel's
    # _find_table. The id itself stays parameterized.
    table = "tracked_cards" if kind == "card" else "sealed_products"
    async with pool.acquire() as conn:
        exists = await conn.fetchval("SELECT 1 FROM " + table + " WHERE id = $1", item_id)
    if not exists:
        raise HTTPException(status_code=404, detail="That item no longer exists.")

    lot, error = await portfolios.add_lot(
        pool, int(user["id"]), portfolio_id, kind, item_id, body)
    if error:
        raise HTTPException(status_code=400, detail=error)
    if kind == "card":
        # A catalog-priced card's (Riftbound, Lorcana, Gundam, One Piece added
        # from the catalog) price is a free copy from the catalog, so it's
        # filled in now rather than at the next sweep (Pokemon's costs a
        # credit, so it waits). The lot now references the card, which is
        # what makes it eligible.
        try:
            async with pool.acquire() as conn:
                game = await conn.fetchval("SELECT game FROM tracked_cards WHERE id = $1", item_id)
            if game == riftbound.GAME:
                await run_riftbound_snapshots(pool, only_card_id=item_id)
            elif game in catalog_snapshot_games():
                await run_catalog_snapshots(pool, game, only_card_id=item_id)
        except Exception:
            logger.exception("Portfolio: couldn't price catalog card %s on add", item_id)
    return JSONResponse({"id": lot["id"]}, headers={"Cache-Control": "no-store"})


# The showcase text for a very large collection is still only a few hundred
# KB; this is a ceiling on what a browser tab can hand us, not a real limit.
MAX_IMPORT_CHARS = 2_000_000

# ── Importing a Collectr portfolio ───────────────────────────────────────
# The text arrives from the member's own browser, via the bookmark button on
# the portfolios page: it scrolls their showcase to the end and hands the page
# text over by postMessage.
#
# WHY NOT JUST READ THE LINK. A share URL fetched from here does return
# holdings — but only the first 30, every time. That cap is baked into the
# server-rendered prefetch: limit/searchString/id are ignored outright, and
# groupId/sortType/sortOrder are echoed back but change nothing. There is no
# cursor and no paged sub-route. The rest of the collection only appears as
# the page is scrolled, in the browser. Hence the bookmark.
#
# Nothing is written until the member has seen what matched and what did not.

async def _collectr_catalog(pool, kinds):
    """Candidate rows to match against, for whichever kinds are present.

    Loaded once per preview rather than per item: matching 100 items against
    the catalog is a lot of comparisons, but they are all in memory.
    """
    singles, sealed = [], []
    async with pool.acquire() as conn:
        if "sealed" in kinds:
            rows = await conn.fetch(
                "SELECT id, name, set_name, product_type FROM sealed_products")
            sealed = [dict(r) for r in rows]
        if "card" in kinds:
            # catalog_cards calls it card_name, and its id is NOT what a lot
            # points at — see _tracked_card_id below. Riftbound cards are
            # candidates too: Collectr's text doesn't say which game a line
            # is, and set names keep the two apart.
            rows = await conn.fetch(
                "SELECT id, game, card_name AS name, set_name, card_number, "
                "rarity AS variant, tcgplayer_id, language "
                "FROM catalog_cards WHERE game = ANY($1::TEXT[]) LIMIT 60000",
                list(CATALOG_PICKER_GAMES))
            singles = [dict(r) for r in rows]
    # Indexed once here rather than rescanned per item: matching a hundred
    # items against a few thousand rows is otherwise a minute of string
    # comparison (see collectr_import.Catalog).
    return (collectr_import.Catalog(singles),
            collectr_import.Catalog(sealed))


async def _catalog_row(conn, kind: str, item_id: int):
    """One catalog row by id, or None. Backs a member's manual correction.

    The id comes from the browser, so it is read back out of the catalog here
    rather than trusted: an id that isn't a real row of the right kind simply
    doesn't resolve, and that item is skipped.
    """
    if kind == "sealed":
        row = await conn.fetchrow(
            "SELECT id, name, set_name, product_type FROM sealed_products "
            "WHERE id = $1", item_id)
    else:
        row = await conn.fetchrow(
            "SELECT id, game, card_name AS name, set_name, card_number, "
            "rarity AS variant, tcgplayer_id, language FROM catalog_cards "
            "WHERE id = $1 AND game = ANY($2::TEXT[])", item_id, list(CATALOG_PICKER_GAMES))
    return dict(row) if row else None


def _import_instructions(body, rows):
    """(overrides, removed) from the browser: {index: item_id}, {index}.

    Quantities and names still come from re-parsing the text server-side, so
    only the TARGET of a match is a member's to choose. Every instruction
    carries the name it was shown against and is dropped if that no longer
    matches the row at that index — the two sides parse the same text, but an
    instruction landing on the wrong row would file the wrong product.
    """
    def position(entry):
        try:
            index = int(entry.get("index"))
        except (AttributeError, TypeError, ValueError):
            return None
        if not 0 <= index < len(rows):
            return None
        if (entry.get("name") or "") != rows[index]["name"]:
            return None
        return index

    overrides, removed = {}, set()
    for entry in (body.get("overrides") or [])[:collectr_import.MAX_ITEMS]:
        index = position(entry)
        if index is None:
            continue
        try:
            overrides[index] = int(entry.get("item_id"))
        except (TypeError, ValueError):
            continue
    for entry in (body.get("removed") or [])[:collectr_import.MAX_ITEMS]:
        index = position(entry)
        if index is not None:
            removed.add(index)
    return overrides, removed


async def _tracked_card_id(conn, match: dict):
    """The shared-catalog id a card lot has to reference.

    Matches come out of catalog_cards, but lots point at tracked_cards — the
    table the nightly price ingest reads (same reasoning as
    api_portfolio_resolve_card). An unseen card is added there, which is what
    makes it eligible for pricing.

    Returns None when the card isn't already known and the shared catalog is
    full, so that one row is skipped instead of the whole import failing.

    A Riftbound match is read back from its catalog row (by id) the same way
    _catalog_add_fields does, so it lands linked to that exact version.
    """
    game = match.get("game") or CATALOG_GAME
    source_id = None
    if games.priced_from_catalog(game):
        ident = await catalog_card_identity(conn, game, match.get("id"))
        if not ident:
            return None
        name, set_name, card_number = ident["name"], ident["set_name"], ident["card_number"]
        variant, language, source_id = ident["variant"], ident["language"], ident["source_id"]
        tcgplayer_id = None
    else:
        name = (match.get("name") or "").strip()[:200]
        set_name = (match.get("set_name") or "").strip()[:200]
        card_number = (match.get("card_number") or "").strip()[:40]
        variant = (match.get("variant") or "").strip()[:200] or None
        tcgplayer_id = (match.get("tcgplayer_id") or "").strip()[:40] or None
        language = price_sources.ppt_language(match.get("language"))

    found = await conn.fetchrow(
        "SELECT id FROM tracked_cards WHERE game = $5 AND name = $1 "
        "AND set_name = $2 AND card_number = $3 AND language = $4",
        name, set_name, card_number, language, game)
    if found:
        return found["id"]

    # Checked before inserting rather than after, so the ceiling never blocks
    # a card the catalog already holds.
    total = await conn.fetchval("SELECT COUNT(*) FROM tracked_cards")
    if total >= MAX_TRACKED_CARDS:
        return None

    inserted = await conn.fetchrow(
        "INSERT INTO tracked_cards (name, game, set_name, card_number, variant, "
        "tcgplayer_id, language, source_id) VALUES ($1, $7, $2, $3, $4, $5, $6, $8) "
        "ON CONFLICT (game, name, set_name, card_number, language) "
        "DO NOTHING RETURNING id",
        name, set_name, card_number, variant, tcgplayer_id, language, game, source_id)
    if inserted:
        return inserted["id"]
    # Lost a race between the lookup and the insert; read it back.
    raced = await conn.fetchrow(
        "SELECT id FROM tracked_cards WHERE game = $5 AND name = $1 "
        "AND set_name = $2 AND card_number = $3 AND language = $4",
        name, set_name, card_number, language, game)
    return raced["id"] if raced else None


@app.post("/api/portfolios/{portfolio_id}/collectr/preview")
@limiter.limit("30/hour")
async def api_collectr_preview(request: Request, portfolio_id: int,
                               user=Depends(get_member_or_subscriber)):
    """Match a pasted portfolio against the catalog. Writes nothing."""
    await _require_own_portfolio(request, user, portfolio_id)
    body = await request.json()
    text = body.get("text") or ""
    if len(text) > MAX_IMPORT_CHARS:
        raise HTTPException(
            status_code=413,
            detail="That collection is too large to import in one go.")
    items, source = collectr_import.read_any(text)
    if not items:
        detail = {
            "empty": "Nothing came across from your Collectr tab.",
            "unrecognised": ("That didn't look like a Collectr showcase. Open "
                             "your showcase page, then click the bookmark."),
        }.get(source, "Nothing to import.")
        raise HTTPException(status_code=400, detail=detail)

    kinds = {("sealed" if collectr_import.looks_sealed(i["name"]) else "card")
             for i in items}
    singles, sealed = await _collectr_catalog(request.app.state.db, kinds)
    rows = [collectr_import.classify(i, singles, sealed) for i in items]
    summary = collectr_import.summarize(rows)

    logger.info("Collectr preview by %s: %d item(s) from %s, %d matched",
                user["id"], len(items), source, summary["matched"])
    return JSONResponse({
        "source": source,
        "summary": summary,
        "rows": [{
            # Position in the parsed list. The browser sends it back with any
            # correction, and the server re-parses the same text, so the two
            # agree on which row is which.
            "index": i,
            "name": r["name"],
            "quantity": r["quantity"],
            "kind": r["kind"],
            "status": r["status"],
            "score": r["score"],
            "reason": r["reason"],
            "alternatives": r.get("alternatives") or [],
            "match_name": (r["match"] or {}).get("name") if r["match"] else None,
            "match_set": (r["match"] or {}).get("set_name") if r["match"] else None,
            "match_id": (r["match"] or {}).get("id") if r["match"] else None,
        } for i, r in enumerate(rows)],
    }, headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios/{portfolio_id}/collectr/import")
@limiter.limit("10/hour")
async def api_collectr_import(request: Request, portfolio_id: int,
                              user=Depends(get_member_or_subscriber)):
    """Add the matched items as lots.

    Re-matches server-side from the pasted text rather than trusting a list
    of ids from the browser: this writes to someone's holdings, and a
    hand-edited payload could attach any catalog row to any quantity.
    """
    await _require_own_portfolio(request, user, portfolio_id)
    body = await request.json()
    text = body.get("text") or ""
    if len(text) > MAX_IMPORT_CHARS:
        raise HTTPException(
            status_code=413,
            detail="That collection is too large to import in one go.")
    items, source = collectr_import.read_any(text)
    if not items:
        raise HTTPException(status_code=400, detail="Nothing to import.")

    kinds = {("sealed" if collectr_import.looks_sealed(i["name"]) else "card")
             for i in items}
    singles, sealed = await _collectr_catalog(request.app.state.db, kinds)
    rows = [collectr_import.classify(i, singles, sealed) for i in items]

    pool = request.app.state.db
    added = failed = 0
    problems = []

    # What the member changed on the preview, applied before anything is
    # written: rows they removed, and matches they picked themselves.
    overrides, removed = _import_instructions(body, rows)
    for index in removed:
        rows[index]["status"] = "removed"
    if overrides:
        async with pool.acquire() as conn:
            for index, item_id in overrides.items():
                row = rows[index]
                if row["status"] == "removed":
                    continue
                chosen = await _catalog_row(conn, row["kind"], item_id)
                if chosen:
                    row["match"] = chosen
                    row["status"] = "matched"
                else:
                    row["status"] = "skipped"
                    row["reason"] = "That catalog item no longer exists."

    # Cards are resolved to shared-catalog ids up front, on one connection, so
    # that add_lot below never has to acquire a second one while this holds it.
    resolved = {}
    card_rows = [i for i, r in enumerate(rows)
                 if r["status"] == "matched" and r["match"] and r["kind"] == "card"]
    if card_rows:
        async with pool.acquire() as conn:
            for i in card_rows:
                resolved[i] = await _tracked_card_id(conn, rows[i]["match"])

    for index, row in enumerate(rows):
        if row["status"] != "matched" or not row["match"]:
            continue
        if row["kind"] == "card":
            item_id = resolved.get(index)
            if item_id is None:
                failed += 1
                if len(problems) < 10:
                    problems.append({
                        "name": row["name"],
                        "error": "The shared card catalog is full."})
                continue
        else:
            item_id = row["match"]["id"]
        payload = {
            "quantity": row["quantity"],
            # Left blank on purpose: add_lot fills it from the retail default
            # for the type, or market price, and flags it as an estimate. The
            # showcase never shows what was actually paid.
            "unit_cost": "",
            "condition": row["grade"] or portfolios.default_condition(row["kind"]),
            "acquired_from": "",
            # The showcase doesn't say when anything was bought. Today is a
            # date the member can see and correct, where a blank one just
            # leaves every imported lot undated.
            "purchased_on": datetime.now().date(),
            "notes": "Imported from Collectr",
        }
        lot, error = await portfolios.add_lot(
            pool, int(user["id"]), portfolio_id, row["kind"], item_id, payload)
        if error:
            failed += 1
            if len(problems) < 10:
                problems.append({"name": row["name"], "error": error})
        else:
            added += 1

    logger.info("Collectr import by %s into %s: %d added, %d failed",
                user["id"], portfolio_id, added, failed)
    return JSONResponse({
        "added": added, "failed": failed, "problems": problems,
        # Reported apart from skips: one is our judgement, the other is a
        # deliberate choice the member made on the preview.
        "removed": len(removed),
        "skipped": sum(1 for r in rows
                       if r["status"] not in ("matched", "removed")),
    }, headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios/{portfolio_id}/sell")
@limiter.limit("120/hour")
async def api_portfolio_sell(request: Request, portfolio_id: int,
                             user=Depends(get_member_or_subscriber)):
    """Sell some or all of a position.

    Consumes the oldest purchase first and splits a lot when the sale is
    smaller than that purchase, so the units sold keep the price, date and
    source they were actually bought at. See portfolios.plan_sale.
    """
    await _require_own_portfolio(request, user, portfolio_id)
    body = await request.json()
    kind = (body.get("kind") or "card").strip().lower()
    try:
        item_id = int(body.get("item_id"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Pick an item to sell.")

    totals, error = await portfolios.sell_from_position(
        request.app.state.db, int(user["id"]), portfolio_id, kind, item_id,
        body.get("quantity"), body.get("unit_price"), body.get("sale_fees"),
        body.get("sold_on") or None, body.get("notes") or "")
    if error:
        raise HTTPException(status_code=400, detail=error)
    return JSONResponse({k: _portfolio_json(v) for k, v in totals.items()},
                        headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios/{portfolio_id}/sell/preview")
@limiter.limit("240/hour")
async def api_portfolio_sell_preview(request: Request, portfolio_id: int,
                                     user=Depends(get_member_or_subscriber)):
    """What a sale WOULD do, without doing it.

    Splitting a purchase in half is not something to discover afterwards, so
    the page shows which purchases get consumed and what the realized gain
    comes to before anything is written.
    """
    await _require_own_portfolio(request, user, portfolio_id)
    body = await request.json()
    kind = (body.get("kind") or "card").strip().lower()
    if kind not in ("card", "sealed"):
        raise HTTPException(status_code=400, detail="Unknown item type.")
    try:
        item_id = int(body.get("item_id"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Pick an item to sell.")

    pool = request.app.state.db
    all_lots = await portfolios.list_lots(pool, portfolio_id)
    key = (kind, item_id)
    lots = [l for l in all_lots if portfolios.item_key(l) == key]
    if not lots:
        raise HTTPException(status_code=404, detail="That item isn't in this portfolio.")

    plan, error = portfolios.plan_sale(lots, body.get("quantity"),
                                       body.get("sale_fees"))
    if error:
        raise HTTPException(status_code=400, detail=error)
    totals = portfolios.plan_totals(plan, body.get("unit_price") or 0)
    return JSONResponse({
        "totals": {k: _portfolio_json(v) for k, v in totals.items()},
        "consumes": [{
            "lot_id": e["lot_id"],
            "take": e["take"],
            "of": e["lot_quantity"],
            "splits": e["splits"],
            "unit_cost": _portfolio_json(e["unit_cost"]),
            "purchased_on": (e["purchased_on"].isoformat()
                             if hasattr(e["purchased_on"], "isoformat")
                             else e["purchased_on"]),
            "acquired_from": e["acquired_from"],
        } for e in plan],
    }, headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios/lots/{lot_id}")
@limiter.limit("120/hour")
async def api_portfolio_lot_update(request: Request, lot_id: int,
                                   user=Depends(get_member_or_subscriber)):
    body = await request.json()
    lot, error = await portfolios.update_lot(
        request.app.state.db, int(user["id"]), lot_id, body)
    if error:
        # update_lot returns the same message for "not yours" and "doesn't
        # exist", deliberately: it never confirms whether a lot id belongs to
        # somebody else.
        raise HTTPException(status_code=400, detail=error)
    return JSONResponse({"id": lot["id"]}, headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios/lots/{lot_id}/delete")
@limiter.limit("120/hour")
async def api_portfolio_lot_delete(request: Request, lot_id: int,
                                   user=Depends(get_member_or_subscriber)):
    ok = await portfolios.delete_lot(request.app.state.db, int(user["id"]), lot_id)
    if not ok:
        raise HTTPException(status_code=404,
                            detail="That item isn't in one of your portfolios.")
    return JSONResponse({"deleted": True}, headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios/resolve-card")
@limiter.limit("120/hour")
async def api_portfolio_resolve_card(request: Request,
                                     user=Depends(get_member_or_subscriber)):
    """Turn a card-search result into a shared-catalog id.

    The catalog search returns rows from catalog_cards, but a lot references
    tracked_cards — the SHARED table the nightly price ingest reads. This
    upserts the card there and hands back its id, so the browser only ever
    sends an id when it adds a lot.

    Adding a card here makes it eligible for pricing (see card_tracker's
    _MISSING_TODAY_SQL, which now counts portfolio lots as well as
    watchlists). It is priced once a day no matter how many members hold it.

    Riftbound sends the catalog row's id instead (see _catalog_add_fields).
    """
    body = await request.json()
    game = body.get("game", "")
    name = (body.get("name") or "").strip()[:200]
    set_name = (body.get("set_name") or "").strip()[:200]
    card_number = (body.get("card_number") or "").strip()[:40]
    variant = (body.get("variant") or "").strip()[:200] or None
    tcgplayer_id = (body.get("tcgplayer_id") or "").strip()[:40] or None
    language = price_sources.ppt_language(body.get("language"))
    source_id = None
    pool = request.app.state.db
    if game in VALID_GAMES and game not in CATALOG_PICKER_GAMES:
        # A game with a catalog but no way to price a held card from it:
        # refuse plainly rather than add a card that never prices.
        raise HTTPException(status_code=400,
                            detail=f"{games.get(game).label} cards can't be added to a "
                                   "portfolio yet.")
    if games.priced_from_catalog(game):
        ident = await _catalog_add_fields(pool, game, body)
        name, set_name, card_number = ident["name"], ident["set_name"], ident["card_number"]
        variant, language, source_id = ident["variant"], ident["language"], ident["source_id"]
    if game not in VALID_GAMES or not name:
        raise HTTPException(status_code=400, detail="Pick a card first.")

    async with pool.acquire() as conn:
        async with conn.transaction():
            inserted = await conn.fetchrow(
                "INSERT INTO tracked_cards (name, game, set_name, card_number, variant, "
                "tcgplayer_id, language, source_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) "
                "ON CONFLICT (game, name, set_name, card_number, language) "
                "DO NOTHING RETURNING id",
                name, game, set_name, card_number, variant,
                tcgplayer_id if game == "pokemon" else None, language, source_id)
            if inserted:
                card_id = inserted["id"]
                total = await conn.fetchval("SELECT COUNT(*) FROM tracked_cards")
                if total > MAX_TRACKED_CARDS:
                    # Same shared-catalog ceiling the tracker enforces. Raising
                    # it is an admin decision because every row costs credits.
                    raise HTTPException(
                        status_code=400,
                        detail="The shared card catalog is full, so this card can't "
                               "be added right now. Let an admin know.")
            else:
                existing = await conn.fetchrow(
                    "SELECT id FROM tracked_cards WHERE game=$1 AND name=$2 "
                    "AND set_name=$3 AND card_number=$4 AND language=$5",
                    game, name, set_name, card_number, language)
                card_id = existing["id"]
                if source_id and game != optcg.GAME:
                    # Not for One Piece: an existing tracked row stays on
                    # whichever price source it already has (see api_portfolio_add).
                    await conn.execute(
                        "UPDATE tracked_cards SET source_id = $1 "
                        "WHERE id = $2 AND source_id IS NULL", source_id, card_id)
    return JSONResponse({"card_id": card_id}, headers={"Cache-Control": "no-store"})


@app.get("/api/portfolios/sealed")
async def api_portfolio_sealed(request: Request, set_name: str = "", q: str = "",
                               limit: int = 10,
                               user=Depends(get_current_user_or_guest)):
    """Sealed product, filtered by set and/or free text. Type-ahead: this is
    called on every keystroke, so it returns a short list by default.

    `q` matches the product name OR its set name, because someone typing
    "prismatic" is looking for that set's boxes and shouldn't have to know
    how each product happens to be named.
    """
    # Default is small because this backs a type-ahead; the Catalog's sealed
    # tab asks for a full page. It reads one small local table either way.
    try:
        limit = max(1, min(int(limit), 500))
    except (TypeError, ValueError):
        limit = 10
    clauses, params = [], []
    if set_name:
        params.append(set_name[:120])
        clauses.append("set_name ILIKE $" + str(len(params)))
    if q:
        params.append("%" + q.strip()[:80] + "%")
        n = str(len(params))
        clauses.append("(name ILIKE $" + n + " OR set_name ILIKE $" + n + ")")
    params.append(limit)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, name, set_name, product_type, language, image_url, "
            "market_price "
            "FROM sealed_products " + where +
            " ORDER BY set_name, name LIMIT $" + str(len(params)), *params)
    return JSONResponse([
        {"id": r["id"], "name": r["name"], "set_name": r["set_name"],
         "product_type": r["product_type"], "language": r["language"],
         "type_label": portfolios.SEALED_TYPE_LABELS.get(r["product_type"], "Sealed"),
         "image_url": r["image_url"],
         "market_price": _portfolio_json(r["market_price"])}
        for r in rows
    ], headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios/sealed/preview")
@limiter.limit("60/hour")
async def api_portfolio_sealed_preview(request: Request,
                                       user=Depends(require_server_mod)):
    """Ask the price API what sealed product a set actually has.

    Writes NOTHING. Returns what was parsed alongside a sample of the raw
    record, because the sealed endpoint's shape is unverified — if the parser
    reads it wrongly, that has to be visible to a person before any of it
    reaches a catalogue members pick from.
    """
    body = await request.json()
    set_name = (body.get("set_name") or "").strip()
    if not set_name:
        raise HTTPException(status_code=400, detail="Pick a set first.")

    # Prepaid credits mean a spent daily allowance isn't a wall. Opt-in only,
    # so a look-up never quietly costs money.
    use_extra = bool(body.get("use_extra_credits"))
    rows, status, meta = await price_sources.fetch_ppt_sealed(
        set_name, allow_over_quota=use_extra)
    parsed, skipped = portfolios.parse_sealed_rows(rows, set_name)

    # Log the shape once per preview. Every product parsing EXCEPT its price
    # is invisible from the outside, and this is how that gets diagnosed
    # without asking someone to reproduce it.
    if rows and isinstance(rows[0], dict):
        priced = sum(1 for p in parsed if p.get("market_price") is not None)
        logger.info("Sealed preview %s: %d row(s), %d parsed, %d priced | "
                    "first record keys: %s", set_name, len(rows), len(parsed),
                    priced, sorted(rows[0].keys()))
        if parsed and not priced:
            logger.warning("Sealed preview %s: NOTHING priced — first record: %s",
                           set_name, json.dumps(rows[0])[:900])

    wait = meta.get("retry_after") or 0
    detail = {
        "ok": "Found %d product(s)." % len(parsed),
        "empty": "The price API has no sealed product listed for that set.",
        "no_key": "No price API key is configured.",
        "rate_limited": ("Too many requests in the last minute. Try again in "
                         "about %d seconds." % (wait or 30)),
        "daily_exhausted": ("The price API's daily allowance is used up. That "
                            "budget is shared with the card catalog and the "
                            "nightly price run, so nothing more can be fetched "
                            "until it resets."),
        "not_found": ("The price API didn't answer on any known sealed address. "
                      "It may not offer sealed product, or the address may have "
                      "changed — see POKEMONPRICETRACKER_SEALED_PATH."),
        "error": "The price API returned an error. Check the logs.",
    }.get(status, "Unexpected response.")

    return JSONResponse({
        "status": status,
        "detail": detail,
        "set_name": set_name,
        "products": [{
            "name": p["name"],
            "set_name": p["set_name"],
            "product_type": p["product_type"],
            "type_label": portfolios.SEALED_TYPE_LABELS.get(p["product_type"], "Other"),
            "market_price": _portfolio_json(p.get("market_price")),
            "image_url": p.get("image_url") or "",
            "ppt_product_id": p.get("ppt_product_id") or "",
        } for p in parsed],
        "skipped": skipped,
        "daily_remaining": meta.get("daily_remaining"),
        "priced": sum(1 for p in parsed if p.get("market_price") is not None),
        # One raw record, so a wrong parse is diagnosable without the logs.
        "sample_raw": rows[0] if rows else None,
        "raw_count": len(rows),
    }, headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios/sealed/import")
@limiter.limit("30/hour")
async def api_portfolio_sealed_import(request: Request,
                                      user=Depends(require_server_mod)):
    """Write the previewed products into the catalogue.

    Re-fetches from the API rather than trusting a product list posted by the
    browser: this writes to a shared catalogue, and a hand-edited payload
    would put arbitrary names in front of every member.
    """
    body = await request.json()
    set_names = body.get("set_names") or []
    if isinstance(set_names, str):
        set_names = [set_names]
    single = (body.get("set_name") or "").strip()
    if single:
        set_names = [single]
    set_names = [str(s).strip() for s in set_names if str(s).strip()][:60]
    if not set_names:
        raise HTTPException(status_code=400, detail="Pick at least one set.")

    # Opt-in overage: the account has prepaid credits, so running past the
    # included daily allowance is allowed when the caller has confirmed it.
    # Never the default — this is the flag that turns API calls into money.
    use_extra = bool(body.get("use_extra_credits"))

    pool = request.app.state.db
    added = updated = skipped = checked = 0
    failures = []
    stopped = None
    daily_remaining = None

    # Skip sets we already looked up and found nothing for. The daily budget
    # is shared with the catalog and the nightly price run, and re-asking about
    # a set with no sealed product spends it for no gain.
    recent = await portfolios.recently_checked_sets(pool)

    for set_name in set_names:
        if set_name in recent:
            continue
        rows, status, meta = await price_sources.fetch_ppt_sealed(
            set_name, allow_over_quota=use_extra)
        checked += 1
        if meta.get("daily_remaining") is not None:
            daily_remaining = meta["daily_remaining"]

        if status in ("rate_limited", "daily_exhausted"):
            stopped = status
            failures.append({"set_name": set_name, "status": status,
                             "retry_after": meta.get("retry_after")})
            # A throttled walk can still have fetched whole pages. Save them
            # rather than throwing away credits we already spent; the set is
            # re-checked on the next run because its check row is non-zero.
            if rows:
                partial, n_skipped = portfolios.parse_sealed_rows(rows, set_name)
                skipped += n_skipped
                result = await portfolios.import_sealed_products(pool, partial)
                added += result["added"]
                updated += result["updated"]
                await portfolios.record_sealed_check(pool, set_name, len(partial))
            break
        # Leave headroom for the features members actually use rather than
        # spending the last of the allowance on a bulk backfill. The reserve
        # is about protecting the tracker and catalog, so opting into paid
        # overage is exactly what lifts it.
        if not use_extra and daily_remaining is not None and                 daily_remaining <= price_sources.PPT_DAILY_RESERVE:
            stopped = "reserve"
            break

        if status != "ok":
            failures.append({"set_name": set_name, "status": status})
            # ONLY "empty" means the set genuinely has no sealed product.
            # "not_found" and "error" mean we could not tell — recording those
            # as zero poisons the skip list, and the set is then ignored for
            # 30 days. That is exactly what happened when /sealed was tried
            # first and 404'd on every set.
            if status == "empty":
                await portfolios.record_sealed_check(pool, set_name, 0)
            continue
        parsed, n_skipped = portfolios.parse_sealed_rows(rows, set_name)
        skipped += n_skipped
        result = await portfolios.import_sealed_products(pool, parsed)
        await portfolios.record_sealed_check(pool, set_name, len(parsed))
        added += result["added"]
        updated += result["updated"]

    # Log the overage flag prominently: this is the one that spends money.
    log = logger.warning if use_extra else logger.info
    log("Sealed import by %s: %d requested, %d checked, %d added, %d updated, "
        "%d failed, stopped=%s, daily_remaining=%s, PAID_OVERAGE=%s",
        user["id"], len(set_names), checked, added, updated,
        len(failures), stopped, daily_remaining, use_extra)
    return JSONResponse({
        "sets": len(set_names), "checked": checked, "skipped_known_empty":
            len(set_names) - checked - (1 if stopped else 0),
        "added": added, "updated": updated, "skipped": skipped,
        "failures": failures, "stopped": stopped,
        "daily_remaining": daily_remaining,
        "used_extra_credits": use_extra,
        "retry_after": next((f.get("retry_after") for f in failures
                             if f.get("retry_after")), None),
    }, headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios/sealed/forget-checks")
@limiter.limit("20/hour")
async def api_portfolio_sealed_forget_checks(request: Request,
                                             user=Depends(require_server_mod)):
    """Clear the "already looked, found nothing" list so those sets are
    checked again.

    Needed because that list was written for ANY failed lookup, not only for
    a genuine empty result. A stretch where the endpoint 404'd recorded
    hundreds of sets as having no sealed product, and the 30-day skip then
    hid them from every later run.

    Deletes only the check LOG. No product, portfolio or holding is touched —
    this is a note-to-self about what we have asked, nothing more.
    """
    async with request.app.state.db.acquire() as conn:
        before = await conn.fetchval("SELECT COUNT(*) FROM sealed_set_checks") or 0
        empties = await conn.fetchval(
            "SELECT COUNT(*) FROM sealed_set_checks WHERE found = 0") or 0
        result = await conn.execute("DELETE FROM sealed_set_checks WHERE found = 0")
    cleared = int(result.rsplit(" ", 1)[-1]) if result else 0
    logger.info("Sealed: cleared %d empty check(s) of %d by %s",
                cleared, before, user["id"])
    return JSONResponse({
        "cleared": cleared, "kept": before - cleared, "was_empty": empties,
    }, headers={"Cache-Control": "no-store"})


@app.get("/api/portfolios/sealed/candidate-sets")
async def api_portfolio_sealed_candidate_sets(request: Request,
                                              min_year: int = 0,
                                              user=Depends(require_server_mod)):
    """Sets to consider for sealed import, NEWEST FIRST.

    The list comes from the price API's own /sets — the same source the card
    catalog uses. That matters twice over: the names are exactly what its
    sealed lookups expect (no translation, no near-misses), and the rows
    carry release dates.

    Ordering by release date is the whole point. The previous version listed
    DISTINCT set_name from catalog_cards alphabetically, so a bulk run spent
    its budget on ADV-era and promo sets — which have no sealed product —
    and never reached the modern sets that do.

    One cached call to /sets, so building this list is effectively free.
    """
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            ppt_sets = await price_sources.fetch_ppt_sets(client)
    except Exception:
        logger.exception("Sealed: could not fetch the set list")
        ppt_sets = []

    if not ppt_sets:
        # Fall back to what we have stocked rather than showing nothing.
        async with request.app.state.db.acquire() as conn:
            rows = await conn.fetch(
                "SELECT DISTINCT set_name FROM catalog_cards "
                "WHERE game = 'pokemon' AND set_name <> '' ORDER BY set_name")
        ppt_sets = [{"name": r["set_name"], "year": "", "released": ""} for r in rows]

    names = [s["name"] for s in ppt_sets]
    async with request.app.state.db.acquire() as conn:
        counts = {r["set_name"]: r["n"] for r in await conn.fetch(
            "SELECT set_name, COUNT(*) AS n FROM sealed_products "
            "WHERE set_name = ANY($1::text[]) GROUP BY set_name", names)}
        checked = {r["set_name"]: r["found"] for r in await conn.fetch(
            "SELECT set_name, found FROM sealed_set_checks "
            "WHERE set_name = ANY($1::text[])", names)}

    out = []
    for entry in ppt_sets:
        year = entry.get("year") or ""
        if min_year and year.isdigit() and int(year) < min_year:
            continue
        name = entry["name"]
        out.append({
            "set_name": name,
            "year": year,
            "released": entry.get("released") or "",
            "sealed_count": counts.get(name, 0),
            # None = never asked. 0 = asked, nothing there.
            "checked_found": checked.get(name),
        })
    return JSONResponse(out, headers={"Cache-Control": "no-store"})


@app.post("/api/portfolios/sealed/purge")
@limiter.limit("10/hour")
async def api_portfolio_sealed_purge(request: Request, user=Depends(require_admin)):
    """Clear sealed product from the catalogue.

    ADMIN-ONLY, unlike the rest of the sealed tools, because
    portfolio_lots.sealed_id is ON DELETE CASCADE: deleting a product that
    somebody holds DELETES THEIR HOLDING with it, and no undo exists.

    Two modes:
      "unused" (default) — remove only products nobody has in a portfolio.
                           This is what clears mis-seeded rows safely.
      "all"              — remove everything, destroying the lots that
                           reference them. Requires an explicit confirmation
                           phrase, and reports the damage first via ?dry_run.
    """
    body = await request.json()
    mode = (body.get("mode") or "unused").strip().lower()
    if mode not in ("unused", "all"):
        raise HTTPException(status_code=400, detail="Unknown mode.")

    # Pokemon's sealed product only — the rows this tool exists to clean up
    # come from the PokemonPriceTracker import. Riftbound's are rewritten
    # by its daily sync, and purging them would destroy members' Riftbound
    # holdings (same ON DELETE CASCADE) for nothing.
    pool = request.app.state.db
    async with pool.acquire() as conn:
        total = await conn.fetchval(
            "SELECT COUNT(*) FROM sealed_products WHERE game = 'pokemon'") or 0
        held = await conn.fetchval(
            "SELECT COUNT(DISTINCT s.id) FROM sealed_products s "
            "JOIN portfolio_lots l ON l.sealed_id = s.id WHERE s.game = 'pokemon'") or 0
        lots_at_risk = await conn.fetchval(
            "SELECT COUNT(*) FROM portfolio_lots l JOIN sealed_products s "
            "ON s.id = l.sealed_id WHERE s.game = 'pokemon'") or 0

    impact = {
        "total_products": total,
        "products_held_by_someone": held,
        "member_lots_affected": lots_at_risk if mode == "all" else 0,
        "would_delete": total if mode == "all" else total - held,
    }

    # A dry run is the default answer to anything destructive: say what would
    # happen, and make the caller come back to actually do it.
    if body.get("dry_run"):
        return JSONResponse({"dry_run": True, **impact},
                            headers={"Cache-Control": "no-store"})

    if mode == "all":
        if (body.get("confirm") or "") != "DELETE ALL SEALED":
            raise HTTPException(
                status_code=400,
                detail=("This would delete %d product(s) and %d member holding(s). "
                        "Type DELETE ALL SEALED to confirm." % (total, lots_at_risk)))
        async with pool.acquire() as conn:
            result = await conn.execute("DELETE FROM sealed_products WHERE game = 'pokemon'")
        logger.warning("Sealed: ALL Pokemon products purged by admin %s "
                       "(%d products, %d member lots destroyed)",
                       user["id"], total, lots_at_risk)
    else:
        async with pool.acquire() as conn:
            result = await conn.execute(
                "DELETE FROM sealed_products s WHERE s.game = 'pokemon' AND NOT EXISTS "
                "(SELECT 1 FROM portfolio_lots l WHERE l.sealed_id = s.id)")
        logger.info("Sealed: purged unused products by admin %s (%s)",
                    user["id"], result)

    deleted = int(result.rsplit(" ", 1)[-1]) if result else 0
    return JSONResponse({"deleted": deleted, "kept": total - deleted, **impact},
                        headers={"Cache-Control": "no-store"})


@app.get("/api/portfolios/sealed/browse")
async def api_portfolio_sealed_browse(request: Request, set_name: str = "",
                                      product_type: str = "", q: str = "",
                                      limit: int = 200, offset: int = 0, game: str = "",
                                      user=Depends(get_current_user_or_guest)):
    """Sealed product for the Catalog's sealed tab.

    Separate from /sealed (the type-ahead) because a browse needs different
    things: server-side filtering, a TOTAL so the page can say how much it is
    showing, and the full list of sets and types.

    The first version reused the type-ahead and asked for 300 rows, then built
    its set filter from whatever came back — so it showed the alphabetically
    first 300 products and offered only the sets among them. Filtering has to
    happen in SQL, and the filter options have to come from the whole table,
    not from one page of it.
    """
    try:
        limit = max(1, min(int(limit), 500))
    except (TypeError, ValueError):
        limit = 200
    try:
        offset = max(0, int(offset))
    except (TypeError, ValueError):
        offset = 0

    # Optional, so existing callers (no game) keep seeing every product. The
    # Catalog and the portfolio picker pass one: Pokemon's and Riftbound's
    # sealed product are separate lists.
    game = _catalog_game(game) if game else ""
    game_clause, game_params = ("game = $1", [game]) if game else ("TRUE", [])
    clauses, params = [], list(game_params)
    if game:
        clauses.append(game_clause)
    if set_name:
        params.append(set_name[:120])
        clauses.append("set_name = $" + str(len(params)))
    if product_type:
        params.append(product_type[:60])
        clauses.append("product_type = $" + str(len(params)))
    if q:
        params.append("%" + q.strip()[:80] + "%")
        n = str(len(params))
        clauses.append("(name ILIKE $" + n + " OR set_name ILIKE $" + n + ")")
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""

    async with request.app.state.db.acquire() as conn:
        total = await conn.fetchval(
            "SELECT COUNT(*) FROM sealed_products " + where, *params) or 0
        rows = await conn.fetch(
            "SELECT id, name, set_name, product_type, language, image_url, "
            "market_price FROM sealed_products " + where +
            " ORDER BY set_name, name LIMIT $" + str(len(params) + 1) +
            " OFFSET $" + str(len(params) + 2), *params, limit, offset)
        # Filter options come from the WHOLE table (for this game) so the
        # dropdowns are complete no matter which page is being viewed.
        set_rows = await conn.fetch(
            "SELECT set_name, COUNT(*) AS n FROM sealed_products "
            "WHERE set_name <> '' AND " + game_clause + " GROUP BY set_name ORDER BY set_name",
            *game_params)
        type_rows = await conn.fetch(
            "SELECT product_type, COUNT(*) AS n FROM sealed_products "
            "WHERE " + game_clause + " GROUP BY product_type ORDER BY product_type",
            *game_params)

    return JSONResponse({
        "items": [{
            "id": r["id"], "name": r["name"], "set_name": r["set_name"],
            "product_type": r["product_type"], "language": r["language"],
            "type_label": portfolios.SEALED_TYPE_LABELS.get(r["product_type"], "Other"),
            "image_url": r["image_url"],
            "market_price": _portfolio_json(r["market_price"]),
        } for r in rows],
        "total": total,
        "offset": offset,
        "limit": limit,
        "sets": [{"set_name": r["set_name"], "count": r["n"]} for r in set_rows],
        "types": [{"key": r["product_type"], "count": r["n"],
                   "label": portfolios.SEALED_TYPE_LABELS.get(r["product_type"], "Other")}
                  for r in type_rows],
    }, headers={"Cache-Control": "no-store"})


@app.get("/api/portfolios/sealed/sets")
async def api_portfolio_sealed_sets(request: Request,
                                    user=Depends(get_member_or_subscriber)):
    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(
            "SELECT set_name, COUNT(*) AS n FROM sealed_products "
            "WHERE set_name <> '' GROUP BY set_name ORDER BY set_name")
    return JSONResponse([{"set_name": r["set_name"], "count": r["n"]} for r in rows],
                        headers={"Cache-Control": "no-store"})


# ── Set import (admin-only): enumerate a set from the free catalog APIs,
#    preview, then import into tracked_cards. The import re-fetches from the
#    source API server-side — the client never supplies card data directly. ──

def _require_tracker_admin(request: Request) -> dict:
    """Set import: admins and server mods, matching the Tracker Management
    page these controls now live on. Kept as a named wrapper so the error
    message says why, rather than a bare "Not authorized"."""
    user = request.session.get("user")
    if not user:
        raise HTTPException(status_code=401, detail="Not authenticated")
    if int(user["id"]) not in ADMIN_USER_IDS and not request.session.get("mod", False):
        raise HTTPException(status_code=403,
                            detail="Importing is for admins and server mods")
    return user

# pokemontcg.io can be slow even with trimmed payloads — generous read timeout
# plus a single retry on timeout.
_CATALOG_TIMEOUT = httpx.Timeout(60.0, connect=10.0)

async def _fetch_set_candidates(game: str, set_id: str, rarity: str,
                                limit: int | None = None) -> tuple:
    """(set_name, cards) from the free catalog APIs, rarity-filtered.

    `limit` caps how many cards come back and defaults to the tracker's import
    cap. The grading calculator passes None: that cap exists to protect the
    JustTCG budget when mass-adding a set, and silently truncating a large set
    would drop cards out of its picker.

    Retries transient failures: pokemontcg.io throws intermittent HTTP 500s,
    and both APIs occasionally time out. 5xx and timeouts are retried with a
    short backoff; 4xx (a real bad request / missing set) fails immediately.
    """
    last_exc = None
    attempts = 4
    for attempt in range(attempts):
        try:
            async with httpx.AsyncClient(timeout=_CATALOG_TIMEOUT) as client:
                if game == "pokemon":
                    set_name, cards = await set_import.fetch_pokemon_set_cards(client, set_id)
                else:
                    set_name, cards = await set_import.fetch_onepiece_set_cards(client, set_id)
            break
        except httpx.TimeoutException as e:
            last_exc = e
            logger.warning("Catalog fetch timed out (attempt %d/%d) for %s/%s",
                           attempt + 1, attempts, game, set_id)
        except httpx.HTTPStatusError as e:
            if e.response.status_code < 500:
                raise      # a real 4xx (bad set id etc.) — don't retry
            last_exc = e
            logger.warning("Catalog fetch got HTTP %d (attempt %d/%d) for %s/%s",
                           e.response.status_code, attempt + 1, attempts, game, set_id)
        if attempt < attempts - 1:
            await asyncio.sleep(0.8 * (attempt + 1))
    else:
        raise RuntimeError("The card catalog API is having a moment (repeated "
                           "errors) — try again in a minute.") from last_exc
    if rarity:
        cards = [c for c in cards if rarity.lower() in (c["variant"] or "").lower()]
    if limit is None:
        return set_name, cards
    return set_name, cards[:limit]

async def _existing_card_keys(conn) -> tuple:
    """Sets used for duplicate detection: exact identity and (game|set|number)."""
    rows = await conn.fetch("SELECT game, name, set_name, card_number FROM tracked_cards")
    exact = {(r["game"], r["name"].lower(), r["set_name"].lower(), r["card_number"].lower()) for r in rows}
    by_number = {(r["game"], r["set_name"].lower(), r["card_number"].lower())
                 for r in rows if r["card_number"]}
    return exact, by_number

def _validate_import_params(game: str, set_id: str, rarity: str) -> None:
    if game not in games.keys_with("set_import"):
        raise HTTPException(status_code=400, detail="Invalid game")
    if not set_id or len(set_id) > 40:
        raise HTTPException(status_code=400, detail="Invalid set")
    if len(rarity) > 60:
        raise HTTPException(status_code=400, detail="Invalid rarity")

# Set lists change a handful of times a year, but the free APIs behind them
# go down for hours at a time. One good fetch is cached and then served
# through an outage — without this the Import panel is unusable whenever
# pokemontcg.io is unwell, which is often.
_SET_LIST_CACHE = {}          # game -> {"sets": [...], "at": epoch}
_SET_LIST_TTL = 6 * 3600


async def _catalog_import_sets(pool, game: str) -> list:
    """The set import's list for a game priced from its catalog: the sets the
    catalog holds, newest first, with each one's card count."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT set_id, MAX(set_name) AS set_name, COUNT(*) AS n FROM catalog_cards "
            "WHERE game = $1 AND source_id IS NOT NULL GROUP BY set_id", game)
    releases = await _catalog_set_releases(game)
    order = {s["id"]: i for i, s in enumerate(releases)}
    released = {s["id"]: s["released"] for s in releases}
    out = [{"id": r["set_id"], "name": r["set_name"], "release_date": released.get(r["set_id"]),
            "total": r["n"]} for r in rows]
    out.sort(key=lambda s: (order.get(s["id"], len(order)), s["name"]))
    return out


async def _catalog_import_candidates(pool, game: str, set_id: str, rarity: str) -> tuple:
    """(set_name, cards) for importing one set of a game priced from its
    catalog — straight from catalog_cards, so it costs no request and needs
    no 250-card cap (that cap guards against a bad API response; this is our
    own table). Each card carries its catalog_id and the exact tracked-card
    identity it will get (card_tracker.catalog_set_identities)."""
    async with pool.acquire() as conn:
        cards = await catalog_set_identities(conn, game, set_id)
        tracked = {r["source_id"] for r in await conn.fetch(
            "SELECT source_id FROM tracked_cards WHERE game = $1 AND source_id IS NOT NULL",
            game)}
    if rarity:
        cards = [c for c in cards if rarity.lower() in c["rarity"].lower()]
    for c in cards:
        c["already_tracked"] = c["source_id"] in tracked
    return (cards[0]["set_name"] if cards else ""), cards


async def _price_imported_cards(app, game: str) -> None:
    """Today's prices and first history for a just-imported set, in the
    background — the import itself returns straight away."""
    try:
        if game == riftbound.GAME:
            result = await run_riftbound_snapshots(app.state.db)
            if result["snapshots"] or result["backdated"]:
                await run_scoring(app.state.db)
        elif game in catalog_snapshot_games():
            if (await run_catalog_snapshots(app.state.db, game))["snapshots"]:
                await run_scoring(app.state.db)
    except Exception:
        logger.exception("Set import: pricing the imported %s cards failed", game)


@app.get("/api/card-tracker/import/sets")
@limiter.limit("30/hour")
async def api_import_sets(request: Request, game: str = "pokemon"):
    _require_tracker_admin(request)
    if game not in games.keys_with("set_import"):
        raise HTTPException(status_code=400, detail="Invalid game")

    if games.priced_from_catalog(game):
        return JSONResponse({"sets": await _catalog_import_sets(request.app.state.db, game),
                             "stale": False}, headers={"Cache-Control": "no-store"})

    cached = _SET_LIST_CACHE.get(game)
    if cached and time.time() - cached["at"] < _SET_LIST_TTL:
        return JSONResponse({"sets": cached["sets"], "stale": False},
                            headers={"Cache-Control": "no-store"})

    try:
        async with httpx.AsyncClient(timeout=_CATALOG_TIMEOUT) as client:
            if game == "pokemon":
                sets = await set_import.fetch_pokemon_sets(client)
            else:
                sets = await set_import.fetch_onepiece_sets(client)
        _SET_LIST_CACHE[game] = {"sets": sets, "at": time.time()}
        return JSONResponse({"sets": sets, "stale": False},
                            headers={"Cache-Control": "no-store"})
    except Exception:
        logger.exception("Set list fetch failed for %s", game)

    # Serve an expired cache rather than nothing: a set list from this morning
    # is far more useful than an error, and the page says it's out of date.
    if cached:
        age_h = int((time.time() - cached["at"]) / 3600)
        return JSONResponse({
            "sets": cached["sets"], "stale": True,
            "detail": ("The card database isn't responding, so this list is "
                       "about %d hour(s) old." % age_h),
        }, headers={"Cache-Control": "no-store"})

    raise HTTPException(
        status_code=502,
        detail=("The public card database isn't responding right now. It's a free "
                "service and goes down periodically — try again in a few minutes."))

@app.post("/api/card-tracker/import/preview")
@limiter.limit("20/hour")
async def api_import_preview(request: Request):
    _require_tracker_admin(request)
    body = await request.json()
    game = body.get("game", "")
    set_id = (body.get("set_id") or "").strip()
    rarity = (body.get("rarity") or "").strip()
    _validate_import_params(game, set_id, rarity)
    if games.priced_from_catalog(game):
        pool = request.app.state.db
        set_name, cards = await _catalog_import_candidates(pool, game, set_id, rarity)
        if not cards and not rarity:
            raise HTTPException(status_code=400, detail="That set has no cards in the catalog yet.")
        async with pool.acquire() as conn:
            tracked_count = await conn.fetchval("SELECT COUNT(*) FROM tracked_cards")
            all_rarities = await conn.fetch(
                "SELECT DISTINCT rarity FROM catalog_cards WHERE game = $1 AND set_id = $2 "
                "AND rarity <> '' ORDER BY rarity", game, set_id)
        return JSONResponse({
            "set_name": set_name,
            # The number may carry the version (catalog_card_identity), and
            # catalog_id is what the browser sends back to leave a card out:
            # versions share a number, so a number can't single one out.
            "cards": [{"name": c["name"], "card_number": c["card_number"],
                       "variant": " · ".join(x for x in (c["rarity"], c["version"]) if x),
                       "catalog_id": c["catalog_id"], "already_tracked": c["already_tracked"]}
                      for c in cards],
            "rarities": [r["rarity"] for r in all_rarities],
            "tracked_count": tracked_count,
            "max_tracked": MAX_TRACKED_CARDS,
        }, headers={"Cache-Control": "no-store"})
    try:
        set_name, cards = await _fetch_set_candidates(game, set_id, rarity,
                                                      limit=set_import.MAX_CARDS_PER_IMPORT)
    except (ValueError, RuntimeError) as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.exception("Import preview failed")
        raise HTTPException(status_code=502, detail=f"Couldn't fetch that set: {e}")

    async with request.app.state.db.acquire() as conn:
        exact, by_number = await _existing_card_keys(conn)
        tracked_count = await conn.fetchval("SELECT COUNT(*) FROM tracked_cards")

    out = []
    for c in cards:
        key_exact = (game, c["name"].lower(), (set_name or "").lower(), c["card_number"].lower())
        key_num = (game, (set_name or "").lower(), c["card_number"].lower())
        dup = key_exact in exact or (bool(c["card_number"]) and key_num in by_number)
        out.append({**c, "already_tracked": dup})
    rarities = sorted({(c["variant"] or "").strip() for c in out if (c["variant"] or "").strip()})
    return JSONResponse({
        "set_name": set_name,
        "cards": out,
        "rarities": rarities,
        "tracked_count": tracked_count,
        "max_tracked": MAX_TRACKED_CARDS,
    }, headers={"Cache-Control": "no-store"})

async def _catalog_import_run(request: Request, game: str, set_id: str, rarity: str,
                              exclude_ids) -> JSONResponse:
    """The import itself for a game priced from its catalog. Like the other
    path, the browser only names the set, the rarity and what to leave out
    (by catalog id); the cards are re-read here, never taken from it."""
    if not isinstance(exclude_ids, list) or len(exclude_ids) > 2000 or \
            any(not isinstance(x, int) or isinstance(x, bool) for x in exclude_ids):
        raise HTTPException(status_code=400, detail="Invalid exclusion list")
    excluded = set(exclude_ids)
    pool = request.app.state.db
    set_name, cards = await _catalog_import_candidates(pool, game, set_id, rarity)
    skipped = sum(1 for c in cards if c["already_tracked"])
    new_cards = [c for c in cards if not c["already_tracked"] and c["catalog_id"] not in excluded]
    released = {s["id"]: s["released"] for s in await _catalog_set_releases(game)}.get(set_id)
    release_date = datetime.strptime(released, "%Y-%m-%d").date() if released else None
    added = 0
    async with pool.acquire() as conn:
        tracked_count = await conn.fetchval("SELECT COUNT(*) FROM tracked_cards")
        if tracked_count + len(new_cards) > MAX_TRACKED_CARDS:
            raise HTTPException(
                status_code=400,
                detail=f"Import would take the tracker to {tracked_count + len(new_cards)} cards "
                       f"(cap {MAX_TRACKED_CARDS}, currently {tracked_count}). Trim the selection "
                       f"or raise MAX_TRACKED_CARDS in card_tracker.py deliberately.")
        async with conn.transaction():
            for c in new_cards:
                result = await conn.execute(
                    """
                    INSERT INTO tracked_cards
                        (name, game, set_name, card_number, variant, release_date, language,
                         source_id)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                    ON CONFLICT (game, name, set_name, card_number, language) DO NOTHING
                    """,
                    c["name"], game, c["set_name"], c["card_number"], c["variant"],
                    release_date, c["language"], c["source_id"])
                if result.endswith("1"):
                    added += 1
                else:
                    skipped += 1
        total = await conn.fetchval("SELECT COUNT(*) FROM tracked_cards")
    if added:
        asyncio.create_task(_price_imported_cards(request.app, game))
    logger.info("Set import: %s/%s rarity=%r -> +%d added, %d skipped as duplicates (total %d)",
                game, set_id, rarity or "all", added, skipped, total)
    return JSONResponse({"ok": True, "set_name": set_name, "added": added,
                         "skipped_duplicates": skipped, "total_tracked": total,
                         "priced_now": True}, headers={"Cache-Control": "no-store"})


@app.post("/api/card-tracker/import/run")
@limiter.limit("10/hour")
async def api_import_run(request: Request):
    _require_tracker_admin(request)
    body = await request.json()
    game = body.get("game", "")
    set_id = (body.get("set_id") or "").strip()
    rarity = (body.get("rarity") or "").strip()
    exclude = body.get("exclude_numbers") or []
    _validate_import_params(game, set_id, rarity)
    if not isinstance(exclude, list) or len(exclude) > 1000 or \
            any(not isinstance(x, str) or len(x) > 40 for x in exclude):
        raise HTTPException(status_code=400, detail="Invalid exclusion list")
    excluded = {x.lower() for x in exclude}
    if games.priced_from_catalog(game):
        return await _catalog_import_run(request, game, set_id, rarity,
                                         body.get("exclude_ids") or [])

    # Server-side re-fetch — the client only says WHAT set/rarity to import
    # and which numbers to leave out; it can't inject card rows.
    try:
        set_name, cards = await _fetch_set_candidates(game, set_id, rarity,
                                                      limit=set_import.MAX_CARDS_PER_IMPORT)
    except (ValueError, RuntimeError) as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.exception("Import run fetch failed")
        raise HTTPException(status_code=502, detail=f"Couldn't fetch that set: {e}")
    cards = [c for c in cards if c["card_number"].lower() not in excluded and c["name"]]

    pool = request.app.state.db
    added, skipped = 0, 0
    async with pool.acquire() as conn:
        exact, by_number = await _existing_card_keys(conn)
        tracked_count = await conn.fetchval("SELECT COUNT(*) FROM tracked_cards")
        new_cards = []
        for c in cards:
            key_exact = (game, c["name"].lower(), (set_name or "").lower(), c["card_number"].lower())
            key_num = (game, (set_name or "").lower(), c["card_number"].lower())
            if key_exact in exact or (c["card_number"] and key_num in by_number):
                skipped += 1
                continue
            new_cards.append(c)
        if tracked_count + len(new_cards) > MAX_TRACKED_CARDS:
            raise HTTPException(
                status_code=400,
                detail=f"Import would take the tracker to {tracked_count + len(new_cards)} cards "
                       f"(cap {MAX_TRACKED_CARDS}, currently {tracked_count}). The cap protects the "
                       f"JustTCG monthly call budget — trim the selection or raise MAX_TRACKED_CARDS "
                       f"in card_tracker.py deliberately.")
        async with conn.transaction():
            for c in new_cards:
                result = await conn.execute(
                    """
                    INSERT INTO tracked_cards
                        (name, game, set_name, card_number, variant, release_date, language)
                    VALUES ($1, $2, $3, $4, $5, $6, 'english')
                    ON CONFLICT (game, name, set_name, card_number, language) DO NOTHING
                    """,
                    c["name"], game, set_name or "", c["card_number"], c["variant"] or None,
                    datetime.strptime(c["release_date"], "%Y-%m-%d").date() if c.get("release_date") else None,
                )
                if result.endswith("1"):
                    added += 1
                else:
                    skipped += 1
        total = await conn.fetchval("SELECT COUNT(*) FROM tracked_cards")
    logger.info("Set import: %s/%s rarity=%r -> +%d added, %d skipped as duplicates (total %d)",
                game, set_id, rarity or "all", added, skipped, total)
    return JSONResponse({"ok": True, "set_name": set_name, "added": added,
                         "skipped_duplicates": skipped, "total_tracked": total},
                        headers={"Cache-Control": "no-store"})

# ---- Tips, Tricks, and Guide ----
# Open to the whole Discord — paid and unpaid roles alike — but not anonymous
# guests, unlike Nexus Playground. See get_current_discord_user.

@app.get("/tips", response_class=HTMLResponse)
async def tips_page(request: Request):
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(
            request, title="Tips, Tricks, and Guide — Nexus Card Co",
            description="Community-written tips, guides, and photos, organized by topic. "
                        "Sign in with Discord to read and contribute.")
    if not await terms_current(request, user):
        return RedirectResponse("/terms")
    return templates.TemplateResponse(request, "tips.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": int(user["id"]) in ADMIN_USER_IDS,
        "is_mod": request.session.get("mod", False),
        "is_guest": is_demo(request),   # which nav links to show
        # For the per-module Google Maps JavaScript API map — same key/pattern
        # map.html already uses, client-visible by design (Maps API keys are
        # restricted by HTTP referrer in Google Cloud Console, not secrecy).
        "google_maps_api_key": GOOGLE_MAPS_API_KEY,
    })


async def _geocode_address(client: httpx.AsyncClient, address: str):
    """(lat, lng) for one address via Google's Geocoding API, or None if the
    key is missing, the address doesn't resolve, or the request fails —
    callers treat all three the same: leave the location's coordinates NULL
    and skip its pin, everything else about the location still works."""
    if not GOOGLE_MAPS_API_KEY:
        return None
    try:
        resp = await client.get(
            "https://maps.googleapis.com/maps/api/geocode/json",
            params={"address": address, "key": GOOGLE_MAPS_API_KEY})
        data = resp.json()
    except Exception:
        logger.exception("Geocoding request failed for address=%r", address)
        return None
    if data.get("status") != "OK" or not data.get("results"):
        return None
    loc = data["results"][0]["geometry"]["location"]
    return (loc["lat"], loc["lng"])


TIPS_GEOCODE_BACKFILL_START_DELAY_S = float(os.getenv("TIPS_GEOCODE_BACKFILL_START_DELAY_S", "15"))


async def _tips_geocode_backfill_startup(app) -> None:
    """One-time (per location) catch-up for rows saved before geocode-on-save
    existed, or whose address failed to resolve at save time. Idempotent
    across deploys: once every location has coordinates, later boots find
    nothing to do."""
    try:
        await asyncio.sleep(TIPS_GEOCODE_BACKFILL_START_DELAY_S)
        missing = await tips.get_locations_missing_coords(app.state.db)
        if not missing:
            return
        async with httpx.AsyncClient(timeout=10.0) as client:
            for loc in missing:
                coords = await _geocode_address(client, loc["address"])
                if coords:
                    await tips.set_location_coords(app.state.db, loc["id"], coords[0], coords[1])
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception("Tips location geocode backfill failed")


def _require_tips_admin(user) -> None:
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Admins only.")


@app.get("/api/tips")
@limiter.limit("60/minute")
async def api_tips_list(request: Request, user=Depends(get_current_discord_user)):
    is_admin = int(user["id"]) in ADMIN_USER_IDS
    my_id = int(user["id"])
    tree = await tips.list_tree(request.app.state.db, viewer_user_id=my_id)
    # Whether THIS viewer may edit/delete each entry/location/photo —
    # resolved server-side so the client never has to (and can't be tricked
    # into) deciding its own permissions; the actual edit/delete routes
    # re-check independently.
    for cat in tree:
        for topic in cat["topics"]:
            for mod in topic["modules"]:
                for e in mod["entries"]:
                    e["can_edit"] = is_admin or int(e["user_id"]) == my_id
                for loc in mod["locations"]:
                    loc["can_edit"] = is_admin or int(loc["user_id"]) == my_id
                for p in mod["photos"]:
                    p["can_edit"] = is_admin or int(p["user_id"]) == my_id
    return JSONResponse({"categories": tree, "is_admin": is_admin},
                        headers={"Cache-Control": "no-store"})


@app.post("/api/tips/entries")
@limiter.limit("20/minute")
async def api_tips_create_entry(request: Request, user=Depends(get_current_discord_user)):
    body = await request.json()
    content = (body.get("content") or "").strip()
    if not content:
        raise HTTPException(status_code=400, detail="Tip can't be empty.")
    try:
        module_id = int(body.get("module_id"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Invalid module.")
    result = await tips.create_entry(
        request.app.state.db, module_id, int(user["id"]), user["username"], content)
    return JSONResponse(result)


@app.put("/api/tips/entries/{entry_id}")
@limiter.limit("20/minute")
async def api_tips_update_entry(request: Request, entry_id: int,
                                user=Depends(get_current_discord_user)):
    owner_id = await tips.get_entry_owner(request.app.state.db, entry_id)
    if owner_id is None:
        raise HTTPException(status_code=404, detail="Tip not found.")
    if int(user["id"]) not in ADMIN_USER_IDS and int(owner_id) != int(user["id"]):
        raise HTTPException(status_code=403, detail="You can only edit your own tips.")
    body = await request.json()
    content = (body.get("content") or "").strip()
    if not content:
        raise HTTPException(status_code=400, detail="Tip can't be empty.")
    await tips.update_entry(request.app.state.db, entry_id, content)
    return JSONResponse({"ok": True})


@app.delete("/api/tips/entries/{entry_id}")
@limiter.limit("20/minute")
async def api_tips_delete_entry(request: Request, entry_id: int,
                                user=Depends(get_current_discord_user)):
    owner_id = await tips.get_entry_owner(request.app.state.db, entry_id)
    if owner_id is None:
        raise HTTPException(status_code=404, detail="Tip not found.")
    if int(user["id"]) not in ADMIN_USER_IDS and int(owner_id) != int(user["id"]):
        raise HTTPException(status_code=403, detail="You can only delete your own tips.")
    await tips.delete_entry(request.app.state.db, entry_id)
    return JSONResponse({"ok": True})


@app.post("/api/tips/entries/{entry_id}/like")
@limiter.limit("60/minute")
async def api_tips_like_entry(request: Request, entry_id: int,
                              user=Depends(get_current_discord_user)):
    result = await tips.toggle_entry_like(request.app.state.db, entry_id, int(user["id"]))
    return JSONResponse(result)


@app.post("/api/tips/locations")
@limiter.limit("20/minute")
async def api_tips_create_location(request: Request, user=Depends(get_current_discord_user)):
    body = await request.json()
    name = (body.get("name") or "").strip()
    address = (body.get("address") or "").strip()
    if not name or not address:
        raise HTTPException(status_code=400, detail="Location name and address are both required.")
    try:
        module_id = int(body.get("module_id"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Invalid module.")
    async with httpx.AsyncClient(timeout=10.0) as client:
        coords = await _geocode_address(client, address)
    lat, lng = coords if coords else (None, None)
    result = await tips.create_location(
        request.app.state.db, module_id, int(user["id"]), user["username"], name, address, lat, lng)
    return JSONResponse(result)


@app.put("/api/tips/locations/{location_id}")
@limiter.limit("20/minute")
async def api_tips_update_location(request: Request, location_id: int,
                                   user=Depends(get_current_discord_user)):
    owner_id = await tips.get_location_owner(request.app.state.db, location_id)
    if owner_id is None:
        raise HTTPException(status_code=404, detail="Location not found.")
    if int(user["id"]) not in ADMIN_USER_IDS and int(owner_id) != int(user["id"]):
        raise HTTPException(status_code=403, detail="You can only edit your own locations.")
    body = await request.json()
    name = (body.get("name") or "").strip()
    address = (body.get("address") or "").strip()
    if not name or not address:
        raise HTTPException(status_code=400, detail="Location name and address are both required.")
    async with httpx.AsyncClient(timeout=10.0) as client:
        coords = await _geocode_address(client, address)
    lat, lng = coords if coords else (None, None)
    await tips.update_location(request.app.state.db, location_id, name, address, lat, lng)
    return JSONResponse({"ok": True})


@app.delete("/api/tips/locations/{location_id}")
@limiter.limit("20/minute")
async def api_tips_delete_location(request: Request, location_id: int,
                                   user=Depends(get_current_discord_user)):
    owner_id = await tips.get_location_owner(request.app.state.db, location_id)
    if owner_id is None:
        raise HTTPException(status_code=404, detail="Location not found.")
    if int(user["id"]) not in ADMIN_USER_IDS and int(owner_id) != int(user["id"]):
        raise HTTPException(status_code=403, detail="You can only delete your own locations.")
    await tips.delete_location(request.app.state.db, location_id)
    return JSONResponse({"ok": True})


@app.post("/api/tips/locations/{location_id}/like")
@limiter.limit("60/minute")
async def api_tips_like_location(request: Request, location_id: int,
                                 user=Depends(get_current_discord_user)):
    result = await tips.toggle_location_like(request.app.state.db, location_id, int(user["id"]))
    return JSONResponse(result)


@app.post("/api/tips/categories")
@limiter.limit("30/minute")
async def api_tips_create_category(request: Request, user=Depends(get_current_discord_user)):
    _require_tips_admin(user)
    body = await request.json()
    name = (body.get("name") or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="Category name required.")
    category_id = await tips.create_category(request.app.state.db, name)
    return JSONResponse({"id": category_id})


@app.patch("/api/tips/categories/{category_id}")
@limiter.limit("30/minute")
async def api_tips_update_category(request: Request, category_id: int,
                                   user=Depends(get_current_discord_user)):
    _require_tips_admin(user)
    body = await request.json()
    if "name" in body:
        name = (body.get("name") or "").strip()
        if not name:
            raise HTTPException(status_code=400, detail="Category name required.")
        await tips.rename_category(request.app.state.db, category_id, name)
    if body.get("move") in ("up", "down"):
        await tips.reorder_category(request.app.state.db, category_id, body["move"])
    return JSONResponse({"ok": True})


@app.delete("/api/tips/categories/{category_id}")
@limiter.limit("30/minute")
async def api_tips_delete_category(request: Request, category_id: int,
                                   user=Depends(get_current_discord_user)):
    _require_tips_admin(user)
    await tips.delete_category(request.app.state.db, category_id)
    return JSONResponse({"ok": True})


@app.post("/api/tips/topics")
@limiter.limit("30/minute")
async def api_tips_create_topic(request: Request, user=Depends(get_current_discord_user)):
    _require_tips_admin(user)
    body = await request.json()
    name = (body.get("name") or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="Topic name required.")
    try:
        category_id = int(body.get("category_id"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Invalid category.")
    topic_id = await tips.create_topic(request.app.state.db, category_id, name)
    return JSONResponse({"id": topic_id})


@app.patch("/api/tips/topics/{topic_id}")
@limiter.limit("30/minute")
async def api_tips_update_topic(request: Request, topic_id: int,
                                user=Depends(get_current_discord_user)):
    _require_tips_admin(user)
    body = await request.json()
    if "name" in body:
        name = (body.get("name") or "").strip()
        if not name:
            raise HTTPException(status_code=400, detail="Topic name required.")
        await tips.rename_topic(request.app.state.db, topic_id, name)
    if body.get("move") in ("up", "down"):
        await tips.reorder_topic(request.app.state.db, topic_id, body["move"])
    return JSONResponse({"ok": True})


@app.delete("/api/tips/topics/{topic_id}")
@limiter.limit("30/minute")
async def api_tips_delete_topic(request: Request, topic_id: int,
                                user=Depends(get_current_discord_user)):
    _require_tips_admin(user)
    await tips.delete_topic(request.app.state.db, topic_id)
    return JSONResponse({"ok": True})


@app.post("/api/tips/modules")
@limiter.limit("30/minute")
async def api_tips_create_module(request: Request, user=Depends(get_current_discord_user)):
    _require_tips_admin(user)
    body = await request.json()
    name = (body.get("name") or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="Module name required.")
    try:
        topic_id = int(body.get("topic_id"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Invalid topic.")
    module_id = await tips.create_module(request.app.state.db, topic_id, name)
    return JSONResponse({"id": module_id})


@app.patch("/api/tips/modules/{module_id}")
@limiter.limit("30/minute")
async def api_tips_update_module(request: Request, module_id: int,
                                 user=Depends(get_current_discord_user)):
    _require_tips_admin(user)
    body = await request.json()
    if "name" in body:
        name = (body.get("name") or "").strip()
        if not name:
            raise HTTPException(status_code=400, detail="Module name required.")
        await tips.rename_module(request.app.state.db, module_id, name)
    if body.get("move") in ("up", "down"):
        await tips.reorder_module(request.app.state.db, module_id, body["move"])
    return JSONResponse({"ok": True})


@app.delete("/api/tips/modules/{module_id}")
@limiter.limit("30/minute")
async def api_tips_delete_module(request: Request, module_id: int,
                                 user=Depends(get_current_discord_user)):
    _require_tips_admin(user)
    await tips.delete_module(request.app.state.db, module_id)
    return JSONResponse({"ok": True})


@app.post("/api/tips/photos")
@limiter.limit("10/minute")
async def api_tips_create_photo(request: Request, user=Depends(get_current_discord_user)):
    body = await request.json()
    try:
        module_id = int(body.get("module_id"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Invalid module.")
    caption = (body.get("caption") or "").strip()

    image_data = body.get("image")
    if not image_data:
        raise HTTPException(status_code=400, detail="No image provided")

    if "," in image_data:
        header, image_data = image_data.split(",", 1)
        media_type = header.split(";")[0].split(":")[1] if ":" in header else "image/jpeg"
    else:
        media_type = "image/jpeg"

    if media_type not in ALLOWED_MEDIA_TYPES:
        raise HTTPException(status_code=400, detail="Unsupported image type")

    try:
        image_bytes = base64.b64decode(image_data)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid base64 image")

    # The label above is the sender's own claim. Store only bytes that really
    # are one of the allowed image formats, served under their real type.
    try:
        with Image.open(io.BytesIO(image_bytes), formats=_PILLOW_FORMATS) as probe:
            real_format = probe.format
            probe.verify()
        media_type = f"image/{real_format.lower()}"
    except Exception:
        raise HTTPException(status_code=400,
                            detail="That file isn't a photo we can use. Try a JPEG or PNG.")

    if len(image_bytes) > MAX_IMAGE_BYTES:
        image_bytes, media_type = _compress_card_image(image_bytes)

    result = await tips.create_photo(
        request.app.state.db, module_id, int(user["id"]), user["username"],
        image_bytes, media_type, caption)
    return JSONResponse(result)


@app.put("/api/tips/photos/{photo_id}")
@limiter.limit("20/minute")
async def api_tips_update_photo(request: Request, photo_id: int,
                                user=Depends(get_current_discord_user)):
    owner_id = await tips.get_photo_owner(request.app.state.db, photo_id)
    if owner_id is None:
        raise HTTPException(status_code=404, detail="Photo not found.")
    if int(user["id"]) not in ADMIN_USER_IDS and int(owner_id) != int(user["id"]):
        raise HTTPException(status_code=403, detail="You can only edit your own photos.")
    body = await request.json()
    caption = (body.get("caption") or "").strip()
    await tips.update_photo_caption(request.app.state.db, photo_id, caption)
    return JSONResponse({"ok": True})


@app.delete("/api/tips/photos/{photo_id}")
@limiter.limit("20/minute")
async def api_tips_delete_photo(request: Request, photo_id: int,
                                user=Depends(get_current_discord_user)):
    owner_id = await tips.get_photo_owner(request.app.state.db, photo_id)
    if owner_id is None:
        raise HTTPException(status_code=404, detail="Photo not found.")
    if int(user["id"]) not in ADMIN_USER_IDS and int(owner_id) != int(user["id"]):
        raise HTTPException(status_code=403, detail="You can only delete your own photos.")
    await tips.delete_photo(request.app.state.db, photo_id)
    return JSONResponse({"ok": True})


@app.post("/api/tips/photos/{photo_id}/like")
@limiter.limit("60/minute")
async def api_tips_like_photo(request: Request, photo_id: int,
                              user=Depends(get_current_discord_user)):
    result = await tips.toggle_photo_like(request.app.state.db, photo_id, int(user["id"]))
    return JSONResponse(result)


@app.get("/api/tips/photos/{photo_id}/image")
@limiter.limit("120/minute")
async def api_tips_photo_image(request: Request, photo_id: int,
                               user=Depends(get_current_discord_user)):
    result = await tips.get_photo_image(request.app.state.db, photo_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Photo not found.")
    image_bytes, media_type = result
    return Response(content=image_bytes, media_type=media_type,
                    headers={"Cache-Control": "private, max-age=3600"})


# ---- Grading calculator ----
# Standalone page, deliberately not wired into the card tracker: it works for
# ANY card, not just the ~400 in tracked_cards, so it has no dependency on the
# JustTCG watchlist. Open to members (same gate as the map/dashboard); the
# vendor-backed lookups spend paid quota, so they keep a per-IP rate limit.

# Guest tier: same "last 3 main sets" ceiling as the Catalog, not a grade/
# grader restriction — every grade is shown for whatever card a guest is
# allowed to look up at all. Enforced at /sets, /set-cards, and /quotes so a
# manual card-name entry or the photo scanner can't reach a card outside the
# window just because the Set dropdown wasn't used to get there.
#
# NOTE: One Piece no longer uses this window — it is a catalog game now and
# follows the Catalog's guest window (_catalog_guest_ceiling). The helper below
# is left in place but unused. It describes the old hand-kept list:
# One Piece's set list (grading_sets.GRADING_SETS["one_piece"]) is a small
# hand-maintained, already-newest-first list — unlike Pokemon there's no live
# PPT set feed to walk, so the guest window is just its first N entries, no
# network round trip needed. Checked against both the picker's short set id
# ("OP-16") and its display name ("The Time of Battle"): /set-cards passes
# the id, /quotes passes whichever the caller supplied (the picker sends the
# resolved display name; the manual "enter a card" box lets a guest type
# either), so matching only one field would silently let the other through.
def _guest_visible_one_piece_sets() -> list:
    return grading_sets.GRADING_SETS.get("one_piece", [])[:GUEST_GRADING_VISIBLE_SETS]


# Games the Grading Calculator offers (games.py).
GRADING_GAMES = games.keys_with("grading")


async def _catalog_guest_sets(pool, game: str) -> list:
    """[{id, name}] of the sets a guest may see for a game priced from its
    catalog — the Catalog's own guest window (_catalog_guest_ceiling), so the
    two pages can never disagree about it."""
    ids = await _catalog_guest_ceiling(pool, game, list(games.get(game).languages[:1]))
    if not ids:
        return []
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT DISTINCT set_id, set_name FROM catalog_cards "
            "WHERE game = $1 AND set_id = ANY($2::text[])", game, list(ids))
    names = {r["set_id"]: r["set_name"] for r in rows}
    return [{"id": i, "name": names.get(i, "")} for i in ids]


async def _guest_grading_allowed(pool, game: str, language: str, set_name: str) -> bool:
    if games.priced_from_catalog(game):
        # Matched on the set's id (what /set-cards sends) or its name (what
        # /quotes may carry). One Piece is a catalog game too now, so it uses
        # the Catalog's own guest window (the baked
        # _guest_visible_one_piece_sets list no longer applies to it).
        needle = _norm_set_name(set_name)
        return bool(needle) and any(
            needle in (_norm_set_name(s["id"]), _norm_set_name(s["name"]))
            for s in await _catalog_guest_sets(pool, game))
    if game != "pokemon":
        return True
    visible = await _guest_visible_set_ids(pool, language, limit=GUEST_GRADING_VISIBLE_SETS)
    return _norm_set_name(set_name) in {_norm_set_name(v) for v in visible}


def _norm_set_name(value: str) -> str:
    return (value or "").strip().casefold()


@app.get("/grading-calculator", response_class=HTMLResponse)
async def grading_calculator_page(request: Request):
    # Demo/role-less Discord accounts reach this page too (guest-tier access,
    # see _viewer_context) rather than bouncing to /sample like the main
    # dashboard — Nexus Playground is intentionally open wider than that.
    user = request.session.get("user")
    if user:
        if not await terms_current(request, user):
            return RedirectResponse("/terms")
    elif not is_guest(request) and not await account_has_access(request):
        return login_redirect_or_preview(
            request, title="Grading Calculator — Nexus Card Co",
            description="Estimate a card's graded value across PSA, BGS, CGC, and more. "
                        "Sign in with Discord or continue as a guest to use it.")
    viewer = await _viewer_context(request, user, allow_account=True)
    return templates.TemplateResponse(request, "grading_calculator.html", {
        "request": request,
        **viewer,
        # Guest-tier scan allowance for the meter on the page (guests and
        # demo accounts — the same sessions the scan API meters).
        "guest_scan_daily_limit": GUEST_SCAN_DAILY_LIMIT,
        "guest_scans_left": _guest_scans_left(get_real_ip(request)) if viewer.get("is_guest") else None,
        "sources": price_sources.configured_sources(),
        "grade_labels": price_sources.GRADE_LABELS,
        "grade_levels": price_sources.GRADE_LEVEL,
        "grading_companies": grading_tiers.GRADING_COMPANIES,
        "grading_sets": grading_sets.GRADING_SETS,
        # Proof-of-page-load token for the guest-tier scan quota — see
        # make_scan_token. Harmless to hand to non-guests too; only a guest
        # request is actually checked against it.
        "scan_token": make_scan_token(),
        # Own window, decoupled from the Catalog's — the disclaimer text
        # needs the live number, not a hardcoded one that drifts the moment
        # the constant changes.
        "guest_grading_visible_sets": GUEST_GRADING_VISIBLE_SETS,
        # Riftbound and One Piece share the Catalog's window instead
        # (_catalog_guest_sets).
        "guest_riftbound_visible_sets": GUEST_RIFTBOUND_VISIBLE_SETS,
        "guest_one_piece_visible_sets": GUEST_ONE_PIECE_VISIBLE_SETS,
    })


# ---- Grading calculator: population report (GemRate via PPT) ----
# Business-plan only — see price_sources.fetch_ppt_population. A confirmed
# 403 means the account's PPT plan doesn't cover this endpoint at all, a
# standing account-level condition rather than a per-card one, so further
# attempts are suppressed for a while instead of retried on every lookup.
POPULATION_UNAVAILABLE_COOLDOWN_S = float(os.getenv("POPULATION_UNAVAILABLE_COOLDOWN_S", "3600"))
_population_unavailable_until = 0.0


async def _get_population(pool, tcgplayer_id: str, language: str):
    """Cached population report for one card, refreshing if the cache is
    missing or more than a week old (population.CACHE_MAX_AGE). None if
    unavailable for any reason — never raises, since this is a value-add on
    top of the price lookup, not something that should break it."""
    global _population_unavailable_until
    if not tcgplayer_id or not price_sources.pokemonpricetracker_available():
        return None

    cached, fresh = await population.get_cached(pool, tcgplayer_id, language)
    if fresh:
        return cached
    if time.time() < _population_unavailable_until:
        # Confirmed unavailable (403) recently — don't spend a call finding
        # that out again. Stale cache, if any, still beats showing nothing.
        return cached

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            data, status = await price_sources.fetch_ppt_population(client, tcgplayer_id, language)
    except Exception:
        logger.exception("Population lookup failed for tcgPlayerId=%s", tcgplayer_id)
        return cached

    if status == "ok" and data:
        await population.upsert(pool, tcgplayer_id, language, data)
        return data
    if status == "forbidden":
        _population_unavailable_until = time.time() + POPULATION_UNAVAILABLE_COOLDOWN_S
        logger.warning("Population data unavailable (PPT 403 — Business plan required). "
                       "Not retrying for %d minutes.", int(POPULATION_UNAVAILABLE_COOLDOWN_S // 60))
    return cached  # stale cache, if any, beats nothing


async def _grading_catalog_row(pool, game: str, catalog_id: str, name: str,
                               set_name: str, card_number: str):
    """The catalog row a Grading Calculator lookup is about, for a game priced
    from its catalog: by id when the card came from the picker, otherwise the
    one row matching the typed name (and set and number, when given). None
    when nothing — or more than one row — matches."""
    async with pool.acquire() as conn:
        if str(catalog_id or "").strip().isdecimal():
            return await conn.fetchrow(
                "SELECT id, set_id, set_name, card_name, card_number, raw_price, "
                "price_source, priced_at FROM catalog_cards WHERE id = $1 AND game = $2",
                int(catalog_id), game)
        rows = await conn.fetch(
            "SELECT id, set_id, set_name, card_name, card_number, raw_price, "
            "price_source, priced_at FROM catalog_cards "
            "WHERE game = $1 AND lower(card_name) = lower($2) "
            "AND ($3 = '' OR lower(set_name) = lower($3) OR set_id = $3) "
            "AND ($4 = '' OR lower(card_number) = lower($4)) LIMIT 2",
            game, name, set_name, card_number)
    return rows[0] if len(rows) == 1 else None


def _catalog_raw_quote(row, game: str = ""):
    """The catalog's daily price as the lookup's ungraded ("raw") quote."""
    if row is None or row["raw_price"] is None:
        return None
    if game == optcg.GAME:
        # One Piece's price comes from the OPTCG API, which says per card where
        # it got it (tcgplayer, dotgg, ebay, ...). Only call it TCGplayer when
        # it is; otherwise use a neutral label rather than misname the source.
        tcg = row["price_source"] == "tcgplayer"
        return price_sources.GradedQuote(
            grade="raw", price=float(row["raw_price"]), basis="market",
            source="catalog_tcgplayer" if tcg else "catalog_optcg",
            as_of=(row["priced_at"] or datetime.now(ZoneInfo("UTC"))).isoformat(),
            note=("TCGplayer market price" if tcg
                  else "Market price from the One Piece card database"))
    cardmarket = row["price_source"] == riftbound.SOURCE_CARDMARKET
    return price_sources.GradedQuote(
        grade="raw", price=float(row["raw_price"]), basis="market",
        source="catalog_cardmarket" if cardmarket else "catalog_tcgplayer",
        as_of=(row["priced_at"] or datetime.now(ZoneInfo("UTC"))).isoformat(),
        note=("Cardmarket's 7-day average, converted from euros" if cardmarket
              else "TCGplayer market price"))


@app.get("/api/grading-calculator/quotes")
@limiter.limit("20/minute")
async def api_grading_quotes(request: Request, name: str, game: str = "pokemon",
                             set_name: str = "", card_number: str = "",
                             tcgplayer_id: str = "", language: str = "english",
                             catalog_id: str = "",
                             user=Depends(get_current_user_or_guest)):
    """Live graded prices for one card, merged across configured vendors.
    Open to members and guests (like the rest of the grading calculator).
    Spends PokemonPriceTracker credits and eBay's daily budget, so it keeps
    the per-IP rate limit above — watch aggregate usage if traffic grows.

    A game priced from its catalog (Riftbound) takes its ungraded price from
    the catalog row — `catalog_id` when the card came from the picker — and
    its graded prices from eBay alone."""
    name = (name or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="A card name is required")
    if game not in GRADING_GAMES:
        raise HTTPException(status_code=400, detail="Unknown game")

    tcg_id = (tcgplayer_id or "").strip()[:32]
    language = price_sources.ppt_language(language)
    set_name_clean = (set_name or "").strip()[:120]
    card_number_clean = (card_number or "").strip()[:40]

    catalog_row = None
    if games.priced_from_catalog(game):
        language = games.get(game).languages[0]
        tcg_id = ""
        catalog_row = await _grading_catalog_row(
            request.app.state.db, game, catalog_id[:20], name[:120], set_name_clean,
            card_number_clean)
        if user.get("guest"):
            # The row's own set decides, never the set the request names —
            # the same reason a pinned tcgPlayerId is checked below. A guest
            # needs a card the catalog actually holds: with no row there's
            # no set to check, and the eBay search doesn't use the set name.
            allowed = catalog_row is not None and await _guest_grading_allowed(
                request.app.state.db, game, language, catalog_row["set_id"])
            if not allowed:
                raise HTTPException(
                    status_code=403,
                    detail="That card's set isn't available on the guest tier — pick a card from "
                           "the Set dropdown, or sign in with Discord for the full set list.")
        if catalog_row is not None:
            name = catalog_row["card_name"]
            set_name_clean = catalog_row["set_name"]
            card_number_clean = catalog_row["card_number"]

    if user.get("guest") and catalog_row is None:
        # tcg_id pinning only ever happens for Pokemon — One Piece's picker
        # never populates a tcgplayer_id (see _grading_set_cache), so tcg_id
        # is always empty for a one_piece call and this branch is skipped.
        if game == "pokemon" and tcg_id:
            # A pinned tcgPlayerId skips name/set matching entirely inside
            # PPT's own lookup (see fetch_pokemonpricetracker) — trusting the
            # client's set_name here would let a guest claim an allowed set
            # while the id itself pulls real prices for a card in a
            # different one. Check the id's ACTUAL set from our own cache.
            real_set_id = await catalog.set_id_for_tcgplayer_id(
                request.app.state.db, game, language, tcg_id)
            allowed = bool(real_set_id) and await _guest_grading_allowed(
                request.app.state.db, game, language, real_set_id)
        else:
            allowed = await _guest_grading_allowed(
                request.app.state.db, game, language, set_name_clean)
        if not allowed:
            # Blocks the manual "enter a card" box and the photo scanner too —
            # neither goes through the Set dropdown, so this is the one place
            # that actually enforces the guest tier's set restriction.
            raise HTTPException(
                status_code=403,
                detail="That card's set isn't available on the guest tier — pick a card from the "
                       "Set dropdown, or sign in with Discord for the full set list.")

    card = price_sources.CardRef(game=game, name=name[:120],
                                 set_name=set_name_clean,
                                 card_number=card_number_clean,
                                 tcgplayer_id=tcg_id or None,
                                 language=language)
    try:
        result = await price_sources.fetch_all(card)
    except Exception:
        logger.exception("Graded quote lookup failed for %r", card.query())
        raise HTTPException(status_code=502, detail="Price lookup failed")
    raw_quote = _catalog_raw_quote(catalog_row, game)
    if raw_quote:
        # Outranks eBay's ungraded asking price (price_sources.SOURCE_PRIORITY).
        result["quotes"] = price_sources.merge_quotes([raw_quote], list(result["quotes"].values()))
        if raw_quote.source not in price_sources.SOURCE_PRIORITY:
            # A catalog label with no priority entry (One Piece's non-TCGplayer
            # prices) would lose to eBay's asking price in the merge above;
            # a catalog market price should win, so set it directly.
            result["quotes"]["raw"] = raw_quote
        result["all"].insert(0, raw_quote)
        result["sources"].insert(0, raw_quote.source)

    # Only when the card came from the PPT-backed picker (a real tcgPlayerId
    # pins the exact printing) and only for Pokemon — PPT has no One Piece
    # coverage at all, population included.
    pop = None
    if tcg_id and game == "pokemon":
        pop = await _get_population(request.app.state.db, tcg_id, language)

    quotes_out = {g: q.to_dict() for g, q in result["quotes"].items()}
    all_out = [q.to_dict() for q in result["all"]]

    return JSONResponse({
        "card_key": card.key(),
        "query": card.query(),
        "sources_used": result["sources"],
        "sources_configured": price_sources.configured_sources(),
        "quotes": quotes_out,
        "all": all_out,
        "population": pop,
    }, headers={"Cache-Control": "no-store"})


@app.post("/api/grading-calculator/calc")
@limiter.limit("120/minute")
async def api_grading_calc(request: Request, user=Depends(get_current_user_or_guest)):
    """Net proceeds per grade — no network, no DB. Split from the quotes route
    so editing a price or a cost recalculates instantly and spends no quota."""
    body = await request.json()

    def _num(value, default=0.0):
        try:
            out = float(value)
        except (TypeError, ValueError):
            return default
        return out if math.isfinite(out) else default

    raw_price = _num(body.get("raw_price"))
    grade_prices = {g: _num(v) for g, v in (body.get("grade_prices") or {}).items()
                    if g in price_sources.GRADE_KEYS}
    c = body.get("costs") or {}
    costs = grading_roi.Costs(
        grading_fee=_num(c.get("grading_fee"), 25.0),
        ship_to=_num(c.get("ship_to"), 5.0),
        ship_return=_num(c.get("ship_return"), 20.0),
        insurance=_num(c.get("insurance"), 0.0),
        sale_fee_pct=min(max(_num(c.get("sale_fee_pct"), 0.0), 0.0), 0.9),
        sale_ship=_num(c.get("sale_ship"), 0.0),
    )
    # "What you'd net" reports on whichever grading company is picked in
    # Your costs, filtered to the SAME "lowest grade shown" threshold as
    # the Market Prices slider — so the two panels always agree on which
    # grades are in view instead of the net cards being frozen at a fixed
    # top-two. Falls back to PSA's full range when no company is selected
    # ("Custom / other"), matching PSA 10/9's existing role as the
    # no-company default. Same for guests as for members — the guest tier's
    # restriction is which cards they can look up (see _guest_grading_allowed),
    # not which grades are shown for one they're allowed to.
    company = (body.get("company") or "").strip().lower()
    min_grade = _num(body.get("min_grade"), 8.0)
    min_grade = min(max(min_grade, 1.0), 8.0)
    all_grades = (grading_tiers.GRADING_COMPANIES.get(company, {}).get("all_grades")
                 or grading_tiers.GRADING_COMPANIES["psa"]["all_grades"])
    report_grades = [g for g in all_grades if price_sources.GRADE_LEVEL.get(g, 0) >= min_grade]
    try:
        r = grading_roi.evaluate(raw_price, grade_prices, costs, grades=report_grades)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    return JSONResponse({
        "raw_price": r.raw_price,
        "raw_sale_fee": r.raw_sale_fee,
        "raw_sale_ship": r.raw_sale_ship,
        "raw_net": r.raw_net,
        "submission_total": r.submission_total,
        "grades": [{"grade": g.grade,
                    "label": price_sources.GRADE_LABELS.get(g.grade, g.grade),
                    "price": g.price, "sale_fee": g.sale_fee,
                    "sale_ship": g.sale_ship,
                    "submission_total": g.submission_total,
                    "net": g.net, "vs_raw": g.vs_raw}
                   for g in r.grades],
        "warnings": r.warnings,
    }, headers={"Cache-Control": "no-store"})


# Cards-in-a-set are fetched from the free catalog APIs for the grading
# calculator's card picker. Cached in-process (a set's card list is static)
# so repeated picks don't re-hit the external API. Separate from the admin
# import endpoints: mod-accessible, no DB duplicate work, lighter rate limit.
_grading_set_cache: dict[tuple[str, str], list] = {}


async def _catalog_set_releases(game: str) -> list:
    """[{id, released}] newest release first, from the game's own API — the
    catalog table keeps no release dates. [] when there's no list to go by."""
    if game == riftbound.GAME:
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                return [{"id": s["id"], "released": s["released"]}
                        for s in await riftbound.cached_episodes(client)]
        except Exception:
            logger.exception("Riftbound set list failed — sets shown alphabetically")
    elif game == optcg.GAME:
        # From the cached /sets list — never a live call. The API gives no
        # release dates, so "released" is blank and the order is
        # optcg.set_release_order's approximation.
        try:
            sets = await _one_piece_cached_sets(app.state.db)
            return [{"id": set_id, "released": ""} for set_id in optcg.set_release_order(sets)]
        except Exception:
            logger.exception("One Piece set list failed — sets shown alphabetically")
    elif game == lorcana.GAME:
        # From the cached set list — never a live call. Lorcast gives real
        # release dates.
        try:
            return [{"id": s["id"], "released": s.get("released") or ""}
                    for s in lorcana.set_release_order(await _lorcana_cached_sets(app.state.db))]
        except Exception:
            logger.exception("Lorcana set list failed — sets shown alphabetically")
    elif game == gundam.GAME:
        # From the cached set list — never a live call. TCGplayer gives real
        # release dates.
        try:
            return [{"id": s["id"], "released": s.get("released") or ""}
                    for s in gundam.set_release_order(await _gundam_cached_sets(app.state.db))]
        except Exception:
            logger.exception("Gundam set list failed — sets shown alphabetically")
    return []


async def _catalog_set_release_order(game: str) -> list:
    """Set ids newest release first (see _catalog_set_releases)."""
    return [s["id"] for s in await _catalog_set_releases(game)]


async def _grading_catalog_sets(pool, game: str, guest: bool) -> list:
    """The set picker for a game priced from its catalog: the sets the
    catalog holds, newest release first (alphabetical when the release order
    isn't known), cut to the guest window for guests. Read from our own
    tables, so picking a set costs no API request."""
    if guest:
        sets = await _catalog_guest_sets(pool, game)
    else:
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT set_id, MAX(set_name) AS set_name FROM catalog_cards "
                "WHERE game = $1 GROUP BY set_id ORDER BY MAX(set_name)", game)
        sets = [{"id": r["set_id"], "name": r["set_name"]} for r in rows]
        order = {set_id: i for i, set_id in enumerate(await _catalog_set_release_order(game))}
        sets.sort(key=lambda s: order.get(s["id"], len(order)))
    return [{"id": s["id"], "name": s["name"], "year": ""} for s in sets]


async def _grading_catalog_cards(pool, game: str, set_id: str) -> list:
    """The card picker for one set of a game priced from its catalog. Each
    card carries its catalog_id, so the lookup prices that exact version."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, card_name, card_number, rarity, version, set_name FROM catalog_cards "
            "WHERE game = $1 AND set_id = $2 "
            "ORDER BY number_sort, card_number, card_name, version", game, set_id)
    return [{"name": r["card_name"], "card_number": r["card_number"],
             "variant": " · ".join(x for x in (r["rarity"], r["version"]) if x),
             "set_name": r["set_name"], "tcgplayer_id": "", "catalog_id": r["id"]}
            for r in rows]


@app.get("/api/grading-calculator/sets")
@limiter.limit("120/hour")
async def api_grading_sets(request: Request, game: str = "pokemon",
                           language: str = "english",
                           user=Depends(get_current_user_or_guest)):
    """Set list for the picker.

    For Pokemon this comes from PokemonPriceTracker, so the set string sent
    back on a lookup is byte-identical to what their price API expects — that
    removes the set-name matching that caused every missed lookup. Falls back
    to the baked catalog list if PPT isn't configured or errors.
    """
    if game not in GRADING_GAMES:
        raise HTTPException(status_code=400, detail="Unknown game")
    language = price_sources.ppt_language(language)

    if games.priced_from_catalog(game):
        sets = await _grading_catalog_sets(request.app.state.db, game, bool(user.get("guest")))
        return JSONResponse({"source": "catalog", "language": games.get(game).languages[0],
                             "sets": sets}, headers={"Cache-Control": "no-store"})

    if game == "pokemon" and price_sources.pokemonpricetracker_available():
        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                sets = await price_sources.fetch_ppt_sets(client, language=language)
            if user.get("guest"):
                # Guest tier is capped to the newest GUEST_GRADING_VISIBLE_SETS
                # sets — its own window, not the Catalog's. Return the
                # filtered list even if it's empty rather than falling
                # through to the unrestricted baked list below.
                visible = {_norm_set_name(v)
                          for v in await _guest_visible_set_ids(
                              request.app.state.db, language, limit=GUEST_GRADING_VISIBLE_SETS)}
                sets = [s for s in sets if _norm_set_name(s.get("id")) in visible]
                return JSONResponse({"source": "pokemonpricetracker",
                                     "language": language, "sets": sets},
                                    headers={"Cache-Control": "no-store"})
            if sets:
                return JSONResponse({"source": "pokemonpricetracker",
                                     "language": language, "sets": sets},
                                    headers={"Cache-Control": "no-store"})
        except Exception:
            logger.exception("PPT set list failed — falling back to the baked list")
    # The baked list is English-only; a Japanese request with no PPT falls back
    # to it rather than showing nothing, so say which language actually came back.
    if language != "english":
        logger.info("Japanese sets unavailable (PPT off or empty) — serving the "
                    "English catalog list")

    baked = grading_sets.GRADING_SETS.get(game, [])
    if user.get("guest"):
        # Pokemon's fallback when PPT is off: keep the guest cap here too.
        # (One Piece now takes the catalog branch above, not this list.)
        baked = baked[:GUEST_GRADING_VISIBLE_SETS]
    return JSONResponse(
        {"source": "catalog", "language": "english", "sets": baked},
        headers={"Cache-Control": "no-store"})


@app.get("/api/grading-calculator/set-cards")
@limiter.limit("60/hour")
async def api_grading_set_cards(request: Request, game: str, set_id: str,
                                language: str = "english",
                                user=Depends(get_current_user_or_guest)):
    if game not in GRADING_GAMES:
        raise HTTPException(status_code=400, detail="Unknown game")
    set_id = (set_id or "").strip()
    # PPT set ids ARE set names, so this is longer than a catalog set code.
    if not set_id or len(set_id) > 120:
        raise HTTPException(status_code=400, detail="Invalid set")
    language = price_sources.ppt_language(language)

    if user.get("guest") and not await _guest_grading_allowed(request.app.state.db, game, language, set_id):
        raise HTTPException(status_code=403, detail="That set isn't available on the guest tier.")

    if games.priced_from_catalog(game):
        cards = await _grading_catalog_cards(request.app.state.db, game, set_id)
        return JSONResponse({"set_id": set_id, "source": "catalog",
                             "language": games.get(game).languages[0], "cards": cards},
                            headers={"Cache-Control": "no-store"})

    # Pokemon: take the card list from PPT so each card carries its
    # tcgPlayerId. A lookup can then pin the exact printing instead of
    # matching on name and set.
    if game == "pokemon" and price_sources.pokemonpricetracker_available():
        try:
            async with httpx.AsyncClient(timeout=60.0) as client:
                cards = await price_sources.fetch_ppt_set_cards(
                    client, set_id, language=language)
            if cards:
                # Free catalog fill. This response was billed per card and
                # already carries rarity and raw price for the whole set, so
                # stocking /catalog from it costs nothing extra. Wrapped so a
                # catalog write can never break the calculator's picker.
                try:
                    await catalog.upsert_set_cards(request.app.state.db, "pokemon",
                                                   language, set_id, cards)
                except Exception:
                    logger.exception("Catalog: couldn't cache set %r from the picker", set_id)
                return JSONResponse({"set_id": set_id, "source": "pokemonpricetracker",
                                     "language": language, "cards": cards},
                                    headers={"Cache-Control": "no-store"})
            logger.info("PPT returned no cards for set %r [%s] — falling back to catalog",
                        set_id, language)
        except Exception:
            logger.exception("PPT set-cards failed for %r — falling back to catalog", set_id)

    cache_key = (game, set_id)
    if cache_key not in _grading_set_cache:
        try:
            # No limit: the importer's 250-card cap protects the JustTCG budget
            # and has no business truncating a picker.
            set_name, cards = await _fetch_set_candidates(game, set_id, "")
        except (ValueError, RuntimeError) as exc:
            raise HTTPException(status_code=400, detail=str(exc))
        except Exception:
            logger.exception("Grading set-cards fetch failed for %s/%s", game, set_id)
            raise HTTPException(status_code=502, detail="Couldn't fetch that set's cards")
        _grading_set_cache[cache_key] = [
            {"name": c["name"], "card_number": c["card_number"],
             "variant": c["variant"], "set_name": set_name, "tcgplayer_id": ""}
            for c in cards
        ]
    return JSONResponse({"set_id": set_id, "source": "catalog",
                         "language": "english",
                         "cards": _grading_set_cache[cache_key]},
                        headers={"Cache-Control": "no-store"})


@app.get("/api/grading-calculator/find-card")
@limiter.limit("30/minute")
async def api_grading_find_card(request: Request, game: str, number: str = "",
                                name: str = "", user=Depends(get_current_user_or_guest)):
    """Where a scanned card sits in the catalog, for a game priced from its
    catalog: {set_id, catalog_id}, or 404.

    Riftbound cards print a set CODE with the number ("OGN-066/298"), not a
    set name, so matching the scan's set against the picker's names guesses
    ("Origins" fits three sets). The number pins it. With no number, a name
    only counts when every card by that name is in one set."""
    if not games.priced_from_catalog(game):
        raise HTTPException(status_code=400, detail="Unknown game")
    code = (number or "").split("/")[0].strip()[:40]
    name = (name or "").strip()[:120]
    if not code and not name:
        raise HTTPException(status_code=400, detail="A number or name is required")
    # Lorcana numbers restart at 1 in every set, so a number alone spans many
    # sets: the name narrows the query itself (before the 25-row cap), and
    # leading zeros are ignored ("007" on the card, "7" in the catalog). Its
    # foil is a separate row (version 'Foil'); ORDER BY version lists the
    # normal print first, so that is the one picked.
    number_sql = "lower(split_part(card_number, '/', 1))"
    by_name = ""
    if game == "lorcana":
        code = code.lstrip("0") or code
        number_sql = "ltrim(" + number_sql + ", '0')"
        if code and name:
            by_name = "AND lower(card_name) = lower($3) "
    query = ("SELECT id, set_id, card_name FROM catalog_cards WHERE game = $1 "
             f"AND ($2 = '' OR {number_sql} = lower($2)) "
             "AND ($2 <> '' OR lower(card_name) = lower($3)) ")
    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(query + by_name + "ORDER BY version, id LIMIT 25",
                                game, code, name)
        if not rows and by_name:
            rows = await conn.fetch(query + "ORDER BY version, id LIMIT 25", game, code, name)
    if code and name:
        named = [r for r in rows if r["card_name"].lower() == name.lower()]
        rows = named or rows
    if not rows or len({r["set_id"] for r in rows}) > 1:
        raise HTTPException(status_code=404, detail="No single matching card")
    row = rows[0]
    if user.get("guest") and not await _guest_grading_allowed(
            request.app.state.db, game, games.get(game).languages[0], row["set_id"]):
        raise HTTPException(status_code=403, detail="That set isn't available on the guest tier.")
    return JSONResponse({"set_id": row["set_id"], "catalog_id": row["id"]},
                        headers={"Cache-Control": "no-store"})


# ---- Card catalog ----
# Browse/filter every card the dashboard has seen, by set, rarity and raw
# price. Reads come from the local `catalog_cards` cache, never from a vendor:
# "every holo under $50 across all sets" spans ~36,000 cards and PPT bills per
# card returned, so that question is only affordable against local rows.
#
# The cache fills two ways, neither of which costs extra credits:
#   1. Lazily — every grading-calculator set-cards call already pays for a
#      whole set's rows (including prices), so the result is written here on
#      the way past. Browsing the calculator stocks the catalog for free.
#   2. Admin "stock this set" below, for seeding popular sets deliberately.
# A member browsing the catalog NEVER triggers a vendor call.
#
# Pokemon is the default game. Riftbound and One Piece fill themselves from
# their own weekly/daily syncs (see below); One Piece's prices come from the
# OPTCG API (optcg.py) rather than optcgapi, which had none. See MEMORY.md.
CATALOG_GAME = "pokemon"

# Guest tier: catalog browsing (and the grading calculator's set picker,
# which shares this same window — see _guest_grading_allowed) is capped to
# the newest N stocked sets, and the manual per-card refresh is
# Discord-members-only. Neither restriction applies to a real Discord
# session (member or admin) — only to `is_guest`.
#
# Was 3 (roughly 6-9 months of releases), then widened to 8 (~1.5-2 years)
# because a cold visitor's first search landing on an older set read as
# broken rather than restricted. Cut back to 4 (2026-11-01) to keep more of
# the catalog behind the premium role. See MEMORY.md.
GUEST_CATALOG_VISIBLE_SETS = int(os.getenv("GUEST_CATALOG_VISIBLE_SETS", "4"))
# Riftbound's window is its own number: it releases far fewer sets than
# Pokemon, so 3 main sets is already about a year of releases.
GUEST_RIFTBOUND_VISIBLE_SETS = int(os.getenv("GUEST_RIFTBOUND_VISIBLE_SETS", "3"))
# One Piece's too: the newest 3 stocked booster sets (starter decks, extra
# boosters and promos don't count — optcg.set_era).
GUEST_ONE_PIECE_VISIBLE_SETS = int(os.getenv("GUEST_ONE_PIECE_VISIBLE_SETS", "3"))
# Lorcana's: the newest 3 released, stocked main sets (promo and special sets
# don't count — lorcana.is_main_set).
GUEST_LORCANA_VISIBLE_SETS = int(os.getenv("GUEST_LORCANA_VISIBLE_SETS", "3"))
# Gundam's: the newest 3 released, stocked booster packs (starter decks, extra
# boosters and promos don't count — gundam.is_main_set).
GUEST_GUNDAM_VISIBLE_SETS = int(os.getenv("GUEST_GUNDAM_VISIBLE_SETS", "3"))
# The grading calculator has its own, tighter guest window — decoupled from
# the Catalog's so tightening/widening one never silently changes the other.
GUEST_GRADING_VISIBLE_SETS = int(os.getenv("GUEST_GRADING_VISIBLE_SETS", "5"))
# Era keys that aren't a main-series expansion era — promos, novelty/kit
# groups, and the unclassified catch-all. The guest window should count only
# main sets (Mega Evolution, Scarlet & Violet, ...), never one of these.
GUEST_CATALOG_NON_MAIN_ERAS = {"promos", "mcdonalds", "pop", "trainer_kits", "other"}


async def _guest_visible_set_ids(pool, language: str, limit: int = None) -> list:
    """The newest `limit` (default GUEST_CATALOG_VISIBLE_SETS) RELEASED,
    STOCKED, main-era sets, newest-by-release first — the guest tier's
    ceiling for whichever page is asking. Same "walk PPT's own newest-first
    list, keep only what's actually stocked" pattern as
    select_backfill_window, just capped much smaller.

    `limit` lets a caller use a tighter window than the Catalog's default —
    the grading calculator passes GUEST_GRADING_VISIBLE_SETS, since its
    guest restriction is deliberately stricter and must never silently
    follow the Catalog's if that one changes.

    A set can show up stocked (preview/pre-release cards already priced)
    before its actual release date, so an undated or future-dated set is
    skipped here even if it's already in `have` — the guest window should
    never include a set that hasn't come out yet. Promos and other
    non-main-era groups (see GUEST_CATALOG_NON_MAIN_ERAS) are skipped too —
    the window is meant to read as "the last N main sets".
    """
    limit = GUEST_CATALOG_VISIBLE_SETS if limit is None else limit
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            sets = await price_sources.fetch_ppt_sets(client, language=language)
    except Exception:
        logger.exception("Guest catalog restriction: couldn't fetch the PPT set list")
        sets = []
    have = await catalog.cached_set_ids(pool, CATALOG_GAME, language)
    today = datetime.now(ZoneInfo("UTC")).strftime("%Y-%m-%d")
    out = []
    for s in sets:
        released = s.get("released") or ""
        if not released or released > today:
            continue
        if card_eras.era_for_set(s.get("name") or s.get("id")) in GUEST_CATALOG_NON_MAIN_ERAS:
            continue
        if s.get("id") in have:
            out.append(s["id"])
        if len(out) >= limit:
            break
    return out


# Games the Catalog page offers (games.py): Pokemon, One Piece and Riftbound.
CATALOG_GAMES = games.keys_with("catalog")
# The subset whose cards can be picked from the catalog and added to a
# portfolio or the shared tracker. One Piece browses the catalog but isn't
# in this list: it has no sealed prices, and a held card is still priced the
# Card Tracker's way, not copied from the catalog.
CATALOG_PICKER_GAMES = games.keys_with("catalog_picker")


def _catalog_game(raw) -> str:
    game = str(raw or CATALOG_GAME).strip().lower()
    if game not in CATALOG_GAMES:
        raise HTTPException(status_code=400, detail="Unknown game.")
    return game


def _catalog_languages(game: str, raw: str) -> list:
    """A one-language game (Riftbound) always gets that language; Pokemon
    reads the language param as ever."""
    langs = games.get(game).languages
    return [langs[0]] if len(langs) == 1 else _language_list(raw)


async def _riftbound_guest_set_ids(pool, limit: int = None) -> list:
    """Riftbound's guest ceiling, by the same rule as _guest_visible_set_ids:
    the newest N released, stocked, main sets. Promos, collections and
    bundles are skipped (riftbound.is_main_set) the way Pokemon's promo era
    is. Fails closed — no set list means nothing shown."""
    limit = GUEST_RIFTBOUND_VISIBLE_SETS if limit is None else limit
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            sets = await riftbound.cached_episodes(client)
    except Exception:
        logger.exception("Guest catalog restriction: couldn't fetch the Riftbound set list")
        sets = []
    have = await catalog.cached_set_ids(pool, riftbound.GAME, riftbound.LANGUAGE)
    today = datetime.now(ZoneInfo("UTC")).strftime("%Y-%m-%d")
    out = []
    for s in sets:
        if not s["released"] or s["released"] > today or not s["main"]:
            continue
        if s["id"] in have:
            out.append(s["id"])
        if len(out) >= limit:
            break
    return out


async def _one_piece_guest_set_ids(pool, limit: int = None) -> list:
    """One Piece's guest ceiling: the newest N STOCKED booster-era sets, from
    the cached /sets list (no live call), newest first by
    optcg.set_release_order. Starter decks, extra boosters and promos are
    skipped, the way Pokemon's promo era is. Fails closed — no cached set list
    means nothing shown."""
    limit = GUEST_ONE_PIECE_VISIBLE_SETS if limit is None else limit
    try:
        sets = await _one_piece_cached_sets(pool)
    except Exception:
        logger.exception("Guest catalog restriction: couldn't read the One Piece set list")
        return []
    have = await catalog.cached_set_ids(pool, optcg.GAME, optcg.LANGUAGE)
    out = []
    for set_id in optcg.set_release_order(sets):
        if optcg.set_era(set_id) != "one_piece_boosters" or set_id not in have:
            continue
        out.append(set_id)
        if len(out) >= limit:
            break
    return out


async def _lorcana_guest_set_ids(pool, limit: int = None) -> list:
    """Lorcana's guest ceiling, by the same rule as Riftbound's: the newest N
    released, stocked, main sets, from the cached set list (no live call).
    Promo and special sets are skipped. Fails closed — no cached set list
    means nothing shown."""
    limit = GUEST_LORCANA_VISIBLE_SETS if limit is None else limit
    try:
        sets = await _lorcana_cached_sets(pool)
    except Exception:
        logger.exception("Guest catalog restriction: couldn't read the Lorcana set list")
        return []
    have = await catalog.cached_set_ids(pool, lorcana.GAME, lorcana.LANGUAGE)
    today = datetime.now(ZoneInfo("UTC")).strftime("%Y-%m-%d")
    out = []
    for s in lorcana.set_release_order(sets):
        if not s.get("released") or s["released"] > today or not lorcana.is_main_set(s["id"]):
            continue
        if s["id"] in have:
            out.append(s["id"])
        if len(out) >= limit:
            break
    return out


async def _gundam_guest_set_ids(pool, limit: int = None) -> list:
    """Gundam's guest ceiling, by the same rule as Lorcana's: the newest N
    released, stocked booster packs, from the cached set list (no live call).
    Starter decks, extra boosters and promos are skipped. Fails closed — no
    cached set list means nothing shown."""
    limit = GUEST_GUNDAM_VISIBLE_SETS if limit is None else limit
    try:
        sets = await _gundam_cached_sets(pool)
    except Exception:
        logger.exception("Guest catalog restriction: couldn't read the Gundam set list")
        return []
    have = await catalog.cached_set_ids(pool, gundam.GAME, gundam.LANGUAGE)
    today = datetime.now(ZoneInfo("UTC")).strftime("%Y-%m-%d")
    out = []
    for s in gundam.set_release_order(sets):
        if not s.get("released") or s["released"] > today or not gundam.is_main_set(s["id"]):
            continue
        if s["id"] in have:
            out.append(s["id"])
        if len(out) >= limit:
            break
    return out


async def _catalog_guest_ceiling(pool, game: str, languages) -> list:
    if game == riftbound.GAME:
        return await _riftbound_guest_set_ids(pool)
    if game == optcg.GAME:
        return await _one_piece_guest_set_ids(pool)
    if game == lorcana.GAME:
        return await _lorcana_guest_set_ids(pool)
    if game == gundam.GAME:
        return await _gundam_guest_set_ids(pool)
    return await _guest_visible_set_ids_multi(pool, languages)


def _annotate_catalog_sets(game: str, sets: list, name_key: str = "set_name") -> list:
    """Group sets for the set picker: Pokemon by era, Riftbound into sets and
    promos, One Piece into boosters, extras, starter decks and promos, Lorcana
    into main sets and promos."""
    if game == riftbound.GAME:
        return riftbound.annotate_sets(sets, name_key=name_key)
    if game == optcg.GAME:
        return optcg.annotate_sets(sets, name_key=name_key)
    if game == lorcana.GAME:
        return lorcana.annotate_sets(sets, name_key=name_key)
    if game == gundam.GAME:
        return gundam.annotate_sets(sets, name_key=name_key)
    return card_eras.annotate(sets, name_key=name_key)


def _language_list(raw: str) -> list:
    """Parse the catalog's `language` query param into a list.

    Accepts one language or a comma-separated pair ("english,japanese") — the
    catalog shows them as independent checkboxes. Unknown values are dropped
    and an empty result falls back to the default rather than becoming "no
    language filter", which would silently mix both printings together.
    """
    parts = [p.strip().lower() for p in str(raw or "").split(",") if p.strip()]
    out = [p for p in dict.fromkeys(parts) if p in price_sources.PPT_LANGUAGES]
    return out or [price_sources.PPT_DEFAULT_LANGUAGE]


async def _guest_visible_set_ids_multi(pool, languages) -> list:
    """The guest ceiling across several languages, unioned.

    The cap is per-language on purpose: "the newest 3 sets" means the newest
    3 English sets AND the newest 3 Japanese ones, not 3 shared between them.
    Anything else would make the guest window shrink just because a second
    language was ticked.
    """
    out = []
    for lang in languages:
        out.extend(await _guest_visible_set_ids(pool, lang))
    return list(dict.fromkeys(out))


def _csv_list(raw: str, *, max_items: int = 40, max_len: int = 120) -> list:
    """Split a comma-separated filter param, bounded in count and length so a
    hand-crafted query can't build an enormous ANY() array."""
    out = []
    for part in (raw or "").split(","):
        part = part.strip()
        if not part:
            continue
        out.append(part[:max_len])
        if len(out) >= max_items:
            break
    return out


def _bool_flag(raw) -> bool:
    """A checkbox-style query param ('1'/'true'/'yes') as a real bool."""
    return str(raw).strip().lower() in ("1", "true", "yes")


def _opt_price(raw) -> float | None:
    """A price bound, or None when absent/unparseable. Negatives clamp to 0."""
    if raw is None or str(raw).strip() == "":
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(value):
        return None
    return max(0.0, value)


async def _catalog_stock_set(pool, set_id: str, language: str) -> dict:
    """Fetch one set from PPT and write it into the catalog cache.

    Spends credits (1 per card) unless price_sources' 24h set-cards cache
    covers it. Callers must be admin-gated or rate-limited accordingly.
    """
    if not price_sources.pokemonpricetracker_available():
        raise HTTPException(status_code=503,
                            detail="PokemonPriceTracker isn't configured, so sets can't be stocked.")
    async with httpx.AsyncClient(timeout=60.0) as client:
        cards, status = await price_sources.fetch_ppt_set_cards_detailed(
            client, set_id, language=language)
    if not cards:
        # 'empty' = PPT has no data for this set yet (normal for brand-new
        # releases); 'error' = the request failed. Passed up so the backfill
        # can tell a healthy run from a broken one.
        return {"cards": 0, "priced": 0, "status": status}
    stats = await catalog.upsert_set_cards(pool, CATALOG_GAME, language, set_id, cards)
    stats["status"] = "ok"
    return stats


# ---- Catalog backfill ----
# Seeds the catalog with the newest N sets so the page isn't empty on day one.
# Everything older fills in lazily as members open sets in the grading
# calculator.
#
# THE WINDOW IS "THE NEWEST N SETS", NOT "THE NEXT N UNSTOCKED SETS". Railway
# redeploys on every push and the in-process PPT cache dies with the process,
# so a rolling "next N unstocked" would re-spend the whole budget on every
# deploy, forever. Anchoring to the newest N and skipping what's already in
# `catalog_cards` (which survives deploys) makes the first boot pay once and
# every later boot a no-op — and a newly released set enters the window on its
# own and gets stocked without anyone doing anything.
CATALOG_BACKFILL_SETS = int(os.getenv("CATALOG_BACKFILL_SETS", "20"))
# Spread the calls out — this is a background seed, not something anyone is
# waiting on, and it shares PPT's budget with live member lookups.
CATALOG_BACKFILL_DELAY_S = float(os.getenv("CATALOG_BACKFILL_DELAY_S", "2"))
# Let the app finish booting and start serving before spending any quota.
CATALOG_BACKFILL_START_DELAY_S = float(os.getenv("CATALOG_BACKFILL_START_DELAY_S", "15"))
# Consecutive FAILED requests (HTTP error, transport error) that abort the run.
# Deliberately NOT triggered by empty sets: the newest sets are exactly the
# ones PokemonPriceTracker most often has no data for yet, so a brand-new
# release returning nothing is the normal case, not a fault. Those are skipped
# and the run continues. An empty result costs no per-card credits, and the
# set stays outside `catalog_cards`, so it's simply retried on a later run —
# self-healing once PPT publishes the data.
CATALOG_BACKFILL_MAX_ERRORS = 3
# How many additional sets the admin "Stock 5 more sets" button takes per
# click. Unlike the startup seed this walks the whole catalog rather than a
# fixed window — safe precisely because a person triggers each batch.
CATALOG_NEXT_BATCH_SETS = int(os.getenv("CATALOG_NEXT_BATCH_SETS", "10"))
# How many already-stocked sets the admin "Refresh" button re-fetches per
# click (mode='refresh') — bigger than CATALOG_NEXT_BATCH_SETS since the
# preflight in _run_catalog_backfill skips most of these for free (already
# complete, images present) and only pays for the ones that actually need it.
CATALOG_REFRESH_BATCH_SETS = int(os.getenv("CATALOG_REFRESH_BATCH_SETS", "25"))
# A 429 is temporary, so it is NOT counted as a failure — the set is retried
# after a wait, doubling each time. If it's still throttled after that, the run
# stops cleanly and can be resumed later with the button: sets already stocked
# are skipped, so nothing is lost or paid for twice.
CATALOG_BACKFILL_RATE_WAIT_S = float(os.getenv("CATALOG_BACKFILL_RATE_WAIT_S", "30"))
CATALOG_BACKFILL_RATE_RETRIES = int(os.getenv("CATALOG_BACKFILL_RATE_RETRIES", "2"))

# The manual "refresh these cards" action (/api/catalog/refresh-cards) is open
# to every viewer, not just admins — this is the floor that keeps it from
# being a free-for-all: a card priced more recently than this can't be
# selected (enforced both client-side, for the checkbox, and server-side,
# since the client can't be trusted). A card can only ever cost 1 credit per
# window, no matter how many different people try to refresh it.
CATALOG_MANUAL_REFRESH_MIN_AGE_HOURS = int(os.getenv("CATALOG_MANUAL_REFRESH_MIN_AGE_HOURS", "48"))


def _catalog_known_empty(app, language: str = "english") -> set:
    """Set ids PPT had no data for this process run, per language.

    Keyed by language: a set id that returned nothing in Japanese says
    nothing about its English printing, so one language's misses must not
    suppress retries in the other.

    Empty sets are never written to `catalog_cards`, so without remembering
    them "the next 5 unstocked sets" would return the same empty ones on
    every click and never advance. Deliberately in-process, not persisted: a
    redeploy clears it, so a set that was empty last week gets one more try —
    which is exactly what should happen once PPT publishes it.
    """
    store = getattr(app.state, "catalog_empty_sets", None)
    if store is None:
        store = {}
        app.state.catalog_empty_sets = store
    return store.setdefault(language, set())


def _catalog_refreshed_sets(app, language: str = "english") -> set:
    """Set ids re-stocked by mode='refresh' this process run, per language.

    Same shape as `_catalog_known_empty`: in-process and cleared by a
    redeploy, so it only needs to track "already handled since the PPT
    pagination fix shipped" for the lifetime of one run, not forever.
    """
    store = getattr(app.state, "catalog_refreshed_sets", None)
    if store is None:
        store = {}
        app.state.catalog_refreshed_sets = store
    return store.setdefault(language, set())


def _catalog_backfill_state(app) -> dict:
    st = getattr(app.state, "catalog_backfill", None)
    if st is None:
        st = {"running": False, "started_at": None, "finished_at": None,
              "planned": 0, "done": 0, "stocked": 0, "empty": 0, "skipped": 0,
              "cards": 0, "current": None, "waiting_s": 0, "error": None,
              "last_result": None, "mode": None, "language": None}
        app.state.catalog_backfill = st
    return st


async def _run_catalog_backfill(app, limit: int | None = None,
                                mode: str = "window",
                                language: str = "english") -> None:
    """Stock sets into the catalog. Never raises.

    mode='window'  — the newest `limit` sets, minus what's cached. Idempotent
    across redeploys; this is what the startup seed uses.
    mode='next'    — the next `limit` uncached sets, walking the whole catalog.
    Advances further back on each call, so it is only ever driven by an admin
    pressing the button.
    mode='refresh' — the next `limit` ALREADY-cached sets, re-fetched so any
    that were cached before the PPT /cards pagination fix pick up cards past
    the old 200-per-set ceiling. Also only ever driven by an admin press.
    """
    st = _catalog_backfill_state(app)
    if st["running"]:
        logger.info("Catalog backfill: already running — skipping this trigger")
        return
    limit = CATALOG_BACKFILL_SETS if limit is None else limit
    if limit <= 0:
        logger.info("Catalog backfill: disabled (CATALOG_BACKFILL_SETS=%s)", limit)
        return
    if not price_sources.pokemonpricetracker_available():
        logger.info("Catalog backfill: PokemonPriceTracker not configured — skipping")
        return

    st.update(running=True, started_at=datetime.utcnow().isoformat() + "Z",
              finished_at=None, planned=0, done=0, stocked=0, empty=0, skipped=0,
              cards=0, current=None, waiting_s=0, error=None, mode=mode,
              language=language)
    pool = app.state.db
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            sets = await price_sources.fetch_ppt_sets(client, language=language)
        if not sets:
            st["error"] = "PokemonPriceTracker returned no sets."
            logger.warning("Catalog backfill: no sets from PPT — nothing to do")
            return

        have = await catalog.cached_set_ids(pool, CATALOG_GAME, language)
        if mode == "next":
            todo = catalog.select_next_unstocked(
                sets, have, limit, skip=_catalog_known_empty(app, language))
            logger.info("Catalog backfill [next]: %d set(s) stocked so far, "
                        "%d known empty — taking the next %d",
                        len(have), len(_catalog_known_empty(app, language)), len(todo))
        elif mode == "refresh":
            todo = catalog.select_next_refresh(
                sets, have, _catalog_refreshed_sets(app, language), limit)
            logger.info("Catalog backfill [refresh]: %d set(s) cached, "
                        "%d already refreshed this run — taking the next %d",
                        len(have), len(_catalog_refreshed_sets(app, language)), len(todo))
        else:
            todo = catalog.select_backfill_window(sets, have, limit)
            logger.info("Catalog backfill [window]: newest %d set(s), %d already "
                        "stocked, %d to fetch", min(limit, len(sets)),
                        min(limit, len(sets)) - len(todo), len(todo))
        st["planned"] = len(todo)
        if not todo:
            if mode == "next":
                st["last_result"] = "Every set is already stocked."
            elif mode == "refresh":
                st["last_result"] = "Every cached set has already been refreshed this run."
            else:
                st["last_result"] = "Already stocked — nothing to fetch."
            return

        # For refresh, a 1-credit preflight (PPT's metadata.total on a
        # limit=1 lookup) tells us whether a cached set is already complete
        # — skipping it there avoids paying for a full re-fetch (~1
        # credit/card) that would only confirm nothing was missing. Not
        # worth doing for mode='next'/'window': those sets aren't cached yet,
        # so there's nothing to compare against.
        #
        # Card-count completeness alone isn't enough to skip, though. A set
        # stocked before a column existed is "complete" by card count while
        # every row has NULL in that column, and the price-only refresh never
        # backfills one — so it would be skipped forever and the feature that
        # reads it would have nothing to show for that set. That is what
        # catalog.cached_set_incomplete_counts is for, and adding a new data
        # point means listing it in catalog.REFRESH_REQUIRED_COLUMNS.
        cached_counts = (await catalog.cached_set_counts(pool, CATALOG_GAME, language)
                         if mode == "refresh" else {})
        # One question — "is this set actually complete?" — rather than one
        # per column. catalog.REFRESH_REQUIRED_COLUMNS is the single place a
        # new data point gets listed; miss it there and every complete set
        # skips forever, leaving the new column empty.
        incomplete_counts = (await catalog.cached_set_incomplete_counts(
                                 pool, CATALOG_GAME, language)
                             if mode == "refresh" else {})
        preflight_client = httpx.AsyncClient(timeout=15.0) if mode == "refresh" else None

        error_streak = 0
        try:
            for entry in todo:
                st["current"] = entry.get("name") or entry["id"]

                if preflight_client is not None:
                    total = await price_sources.fetch_ppt_set_total(
                        preflight_client, entry["id"], language)
                    cached = cached_counts.get(entry["id"], 0)
                    incomplete = incomplete_counts.get(entry["id"], 0)
                    if total is not None and cached >= total and incomplete == 0:
                        logger.info("Catalog backfill [refresh]: %r already complete "
                                    "(%d/%d card(s), every tracked column present) "
                                    "— skipping the full re-fetch",
                                    entry["id"], cached, total)
                        st["done"] += 1
                        st["skipped"] += 1
                        error_streak = 0
                        _catalog_refreshed_sets(app, language).add(entry["id"])
                        await asyncio.sleep(CATALOG_BACKFILL_DELAY_S)
                        continue

                # Retry a throttled set in place, backing off, before giving up on
                # the run. A 429 says "later", not "never".
                for attempt in range(CATALOG_BACKFILL_RATE_RETRIES + 1):
                    try:
                        stats = await _catalog_stock_set(pool, entry["id"], language)
                    except Exception:
                        logger.exception("Catalog backfill: %r failed", entry["id"])
                        stats = {"cards": 0, "priced": 0, "status": "error"}
                    if stats.get("status") != "rate_limited" or attempt >= CATALOG_BACKFILL_RATE_RETRIES:
                        break
                    wait = CATALOG_BACKFILL_RATE_WAIT_S * (2 ** attempt)
                    st["waiting_s"] = wait
                    logger.warning("Catalog backfill: rate limited on %r — waiting %.0fs "
                                   "(retry %d of %d)", entry["id"], wait,
                                   attempt + 1, CATALOG_BACKFILL_RATE_RETRIES)
                    await asyncio.sleep(wait)
                st["waiting_s"] = 0

                if stats.get("status") == "rate_limited":
                    st["error"] = (
                        "PokemonPriceTracker is still rate-limiting after backing off, so "
                        "stocking stopped here. Nothing was lost — press “Stock 5 more "
                        "sets” later and it picks up where it left off. If this keeps "
                        "happening, check the daily-remaining figure in the logs.")
                    logger.warning("Catalog backfill: stopped — still rate limited at %r",
                                   entry["id"])
                    break

                st["done"] += 1

                if stats["cards"]:
                    error_streak = 0
                    st["stocked"] += 1
                    st["cards"] += stats["cards"]
                    if mode == "refresh":
                        _catalog_refreshed_sets(app, language).add(entry["id"])
                elif stats.get("status") == "empty":
                    # PPT has nothing for this set yet — expected for unreleased
                    # and just-released sets. Skip it and carry on; it'll be
                    # retried on a later run, for free, until data appears.
                    error_streak = 0
                    st["empty"] += 1
                    # Remembered so the "stock 5 more" button steps past it next
                    # click instead of re-offering the same empty set forever.
                    _catalog_known_empty(app, language).add(entry["id"])
                    if mode == "refresh":
                        _catalog_refreshed_sets(app, language).add(entry["id"])
                    logger.info("Catalog backfill: %r has no data yet — skipping",
                                entry["id"])
                else:
                    error_streak += 1
                    logger.warning("Catalog backfill: %r failed (%d in a row)",
                                   entry["id"], error_streak)
                    if error_streak >= CATALOG_BACKFILL_MAX_ERRORS:
                        st["error"] = (f"Stopped after {error_streak} failed requests in a "
                                       "row — PokemonPriceTracker looks unreachable. Sets "
                                       "with no data yet are skipped, not counted here.")
                        logger.warning("Catalog backfill: %s", st["error"])
                        break
                await asyncio.sleep(CATALOG_BACKFILL_DELAY_S)
        finally:
            if preflight_client is not None:
                await preflight_client.aclose()

        verb = "Refreshed" if mode == "refresh" else "Stocked"
        st["last_result"] = (f"{verb} {st['cards']:,} card(s) across "
                             f"{st['stocked']} set(s).")
        if st["skipped"]:
            st["last_result"] += f" {st['skipped']} already complete, skipped."
        if st["empty"]:
            st["last_result"] += (f" {st['empty']} set(s) had no data yet — "
                                  "they'll be picked up automatically once they do.")
        logger.info("Catalog backfill: done — %s", st["last_result"])
    except Exception:
        logger.exception("Catalog backfill failed")
        st["error"] = "Backfill failed — see logs."
    finally:
        st.update(running=False, current=None,
                  finished_at=datetime.utcnow().isoformat() + "Z")


# Languages the STARTUP seed auto-stocks. English only by default —
# deliberately unchanged from before Japanese support existed, because this
# runs unattended on every deploy and seeding a language costs real credits
# (~N sets x a few hundred cards, once). Japanese is stocked on purpose from
# the admin panel instead; set this to "english,japanese" to opt in to
# seeding it automatically as well.
CATALOG_SEED_LANGUAGES = [
    l for l in (s.strip().lower() for s in
                os.getenv("CATALOG_SEED_LANGUAGES", "english").split(","))
    if l in price_sources.PPT_LANGUAGES
] or ["english"]


async def _catalog_backfill_startup(app) -> None:
    """Startup seed. Idempotent across deploys: once the newest N sets are in
    `catalog_cards`, every later boot finds nothing to do and spends nothing."""
    try:
        await asyncio.sleep(CATALOG_BACKFILL_START_DELAY_S)
        for lang in CATALOG_SEED_LANGUAGES:
            await _run_catalog_backfill(app, language=lang)
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception("Catalog backfill startup task failed")


# ---- Catalog nightly price sweep (11:15pm America/New_York) ----
# Spends whatever PPT daily credit budget is left over refreshing catalog
# prices, one card at a time via the cheapest lookup PPT offers (pinned by
# tcgplayer_id, 1 credit — see price_sources.fetch_ppt_card_prices). Runs
# 15 minutes after the card tracker's own 11pm ingest so "remaining budget"
# already reflects everything else that spent credits today: that ingest,
# its 3-hourly gap-fill sweep, live member usage, and any admin catalog
# actions — there's no way to know that total in advance, so this reads
# PPT's own X-RateLimit-Daily-Remaining header live after every call rather
# than tracking a locally-computed count that could drift from reality.
CATALOG_PRICE_SWEEP_HOUR = 23
CATALOG_PRICE_SWEEP_MINUTE = 15
# How many of the newest sets get first crack at the budget before anything
# else does, regardless of how stale those cards are (they're never LESS
# eligible for it, only more).
CATALOG_PRICE_SWEEP_RECENT_SETS = int(os.getenv("CATALOG_PRICE_SWEEP_RECENT_SETS", "8"))
# Backstop against a header-parsing miss or a runaway candidate list — not
# the real budget control, which is the live remaining-credits check below.
# 1 credit/card makes the daily allowance itself a natural ceiling.
CATALOG_PRICE_SWEEP_MAX_CARDS = int(os.getenv("CATALOG_PRICE_SWEEP_MAX_CARDS", "20000"))
# Stop once PPT reports this many credits or fewer left today. Default 0:
# this is the last scheduled consumer before the daily reset, so there's
# nothing later today to hold a reserve back for.
CATALOG_PRICE_SWEEP_RESERVE_CREDITS = int(os.getenv("CATALOG_PRICE_SWEEP_RESERVE_CREDITS", "0"))
CATALOG_PRICE_SWEEP_RATE_WAIT_S = float(os.getenv("CATALOG_PRICE_SWEEP_RATE_WAIT_S", "30"))
CATALOG_PRICE_SWEEP_RATE_RETRIES = int(os.getenv("CATALOG_PRICE_SWEEP_RATE_RETRIES", "2"))


async def _run_catalog_price_sweep(app) -> dict:
    """Refresh catalog card prices until the candidates or the daily PPT
    budget run out, whichever comes first. Never raises."""
    summary = {"candidates": 0, "refreshed": 0, "cleared": 0, "skipped": 0,
              "credits": 0, "stopped": None}
    if not price_sources.pokemonpricetracker_available():
        logger.info("Catalog price sweep: PokemonPriceTracker not configured — skipping")
        return summary
    pool = app.state.db

    try:
        # Both languages: a stocked Japanese set whose prices never refresh
        # would go stale forever. They share the one daily credit budget —
        # the reserve/stop guard below already bounds total spend, so adding
        # a language spreads the same budget rather than doubling it.
        candidates = []
        for lang in price_sources.PPT_LANGUAGES:
            async with httpx.AsyncClient(timeout=30.0) as client:
                sets = await price_sources.fetch_ppt_sets(client, language=lang)
            recent_set_ids = [s["id"] for s in sets[:CATALOG_PRICE_SWEEP_RECENT_SETS]]
            candidates.extend(await catalog.select_price_refresh_candidates(
                pool, CATALOG_GAME, lang, recent_set_ids,
                CATALOG_PRICE_SWEEP_MAX_CARDS))
        summary["candidates"] = len(candidates)
        if not candidates:
            logger.info("Catalog price sweep: no refreshable cards (need a "
                        "verified tcgplayer_id) — nothing to do")
            return summary

        async with httpx.AsyncClient(timeout=30.0) as client:
            for card in candidates:
                prices, status, daily_remaining = {}, "error", None
                for attempt in range(CATALOG_PRICE_SWEEP_RATE_RETRIES + 1):
                    prices, status, daily_remaining = await price_sources.fetch_ppt_card_prices(
                        client, card["tcgplayer_id"])
                    if status != "rate_limited" or attempt >= CATALOG_PRICE_SWEEP_RATE_RETRIES:
                        break
                    wait = CATALOG_PRICE_SWEEP_RATE_WAIT_S * (2 ** attempt)
                    logger.warning("Catalog price sweep: rate limited on %r — waiting "
                                   "%.0fs (retry %d/%d)", card["name"], wait,
                                   attempt + 1, CATALOG_PRICE_SWEEP_RATE_RETRIES)
                    await asyncio.sleep(wait)

                if status == "rate_limited":
                    summary["stopped"] = "rate_limited"
                    logger.warning("Catalog price sweep: stopped — still rate limited "
                                   "at %r after backing off", card["name"])
                    break

                # Every attempt that wasn't rate-limited spent the 1 credit
                # fetch_ppt_card_prices is built to cost, whether or not PPT
                # had a price to give back — same accounting the tracker's
                # own ingest uses for this same call.
                summary["credits"] += 1
                if status == "error":
                    # The call itself failed (no usable response) — unlike
                    # "empty", PPT hasn't actually told us anything, so the
                    # existing stored price is left alone rather than cleared.
                    summary["skipped"] += 1
                else:
                    raw_price = (prices or {}).get("market")
                    if raw_price is None:
                        raw_price = (prices or {}).get("low")
                    await catalog.update_card_price(
                        pool, card["id"], raw_price, "pokemonpricetracker",
                        printing_prices=(prices or {}).get("printing_prices"))
                    if raw_price is not None:
                        summary["refreshed"] += 1
                    else:
                        summary["cleared"] += 1

                if (daily_remaining is not None
                        and daily_remaining <= CATALOG_PRICE_SWEEP_RESERVE_CREDITS):
                    summary["stopped"] = "budget"
                    logger.info("Catalog price sweep: stopping — %d credit(s) left "
                                "today (reserve %d)", daily_remaining,
                                CATALOG_PRICE_SWEEP_RESERVE_CREDITS)
                    break
    except Exception:
        logger.exception("Catalog price sweep failed")
        summary["stopped"] = "error"
        return summary

    logger.info("Catalog price sweep: %d/%d candidate(s) processed — %d refreshed, "
                "%d cleared, %d skipped, ~%d credit(s) spent%s",
                summary["refreshed"] + summary["cleared"] + summary["skipped"],
                summary["candidates"], summary["refreshed"], summary["cleared"],
                summary["skipped"], summary["credits"],
                f" — stopped ({summary['stopped']})" if summary["stopped"] else "")
    return summary


def _seconds_until_next_catalog_price_sweep() -> float:
    eastern = ZoneInfo("America/New_York")
    now = datetime.now(eastern)
    target = now.replace(hour=CATALOG_PRICE_SWEEP_HOUR, minute=CATALOG_PRICE_SWEEP_MINUTE,
                         second=0, microsecond=0)
    if target <= now:
        target += timedelta(days=1)
    return (target - now).total_seconds()


async def _catalog_price_sweep_scheduler(app: FastAPI) -> None:
    while True:
        wait_s = _seconds_until_next_catalog_price_sweep()
        logger.info("Catalog price sweep: next run in %.0f min (11:15pm America/New_York)",
                    wait_s / 60)
        await asyncio.sleep(wait_s)
        try:
            await _run_catalog_price_sweep(app)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Catalog price sweep scheduler failed — retrying tomorrow")


# ---- Riftbound catalog sync ----
# The whole game — every set, card and sealed product — re-fetched from the
# Riftbound Prices API (riftbound.py) into the same tables Pokemon uses. There
# is no per-card cost to work around, unlike PPT: the API bills per request at
# 20 rows each, so the ~1,800 cards are ~95 requests and simply refreshed
# whole, once a day. A member browsing never causes a call.
#
# "Due" is read from the database, not from process memory: a set is fetched
# again once its rows are RIFTBOUND_SYNC_EVERY_H old. So a redeploy never
# re-spends the day's requests, and a run cut short (rate limit, restart)
# resumes with exactly the sets it didn't reach, at the next check.
RIFTBOUND_SYNC_EVERY_H = float(os.getenv("RIFTBOUND_SYNC_EVERY_H", "20"))
RIFTBOUND_SYNC_CHECK_S = float(os.getenv("RIFTBOUND_SYNC_CHECK_S", str(2 * 3600)))
RIFTBOUND_SYNC_START_DELAY_S = float(os.getenv("RIFTBOUND_SYNC_START_DELAY_S", "120"))
# Consecutive failed sets (not empty ones — unreleased sets have no cards
# yet) that stop a run, so an outage can't spend the budget on errors.
RIFTBOUND_SYNC_MAX_ERRORS = 3


def _riftbound_sync_state(app) -> dict:
    st = getattr(app.state, "riftbound_sync", None)
    if st is None:
        st = {"running": False, "started_at": None, "finished_at": None, "planned": 0,
              "done": 0, "cards": 0, "products": 0, "current": None, "error": None,
              "last_result": None, "products_synced": 0.0}
        app.state.riftbound_sync = st
    return st


async def _riftbound_set_ages(pool) -> dict:
    """{set_id: when its rows were last refreshed} for stocked Riftbound sets."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT set_id, MAX(refreshed_at) AS at FROM catalog_cards "
            "WHERE game = $1 GROUP BY set_id", riftbound.GAME)
    return {r["set_id"]: r["at"] for r in rows}


def _riftbound_products_due(app, newest_price) -> bool:
    """Sealed is due when neither the database (newest priced product) nor
    this process (last products run, priced or not) says it was done within
    RIFTBOUND_SYNC_EVERY_H. Both, because a list with no prices at all would
    otherwise look forever due and be re-fetched on every check."""
    window_s = RIFTBOUND_SYNC_EVERY_H * 3600
    if time.monotonic() - _riftbound_sync_state(app)["products_synced"] < window_s:
        return False
    if newest_price is not None:
        age = datetime.now(ZoneInfo("UTC")) - newest_price
        return age.total_seconds() >= window_s
    return True


async def _riftbound_sync_due(app) -> bool:
    async with app.state.db.acquire() as conn:
        newest_price = await conn.fetchval(
            "SELECT MAX(price_updated_at) FROM sealed_products WHERE game = $1", riftbound.GAME)
    ages = await _riftbound_set_ages(app.state.db)
    cutoff = datetime.now(ZoneInfo("UTC")) - timedelta(hours=RIFTBOUND_SYNC_EVERY_H)
    return (not ages or min(ages.values()) < cutoff
            or _riftbound_products_due(app, newest_price))


async def _load_riftbound_factor(pool) -> None:
    """Use the newest recorded TCGplayer number, if the sync has ever
    recorded one (catalog.price_factor_changes); else the starting value."""
    changes = await catalog.price_factor_changes(pool, riftbound.GAME, limit=1)
    if changes:
        riftbound.set_usd_per_eur(changes[0]["factor"])


async def _check_riftbound_factor(pool, fetched) -> None:
    """Compare today's API figures with the dollar prices stored last time,
    and switch to a new TCGplayer number if the API has changed its own
    (riftbound.detect_factor_change). Runs before today's prices are
    written, so a change is caught the day it happens, at no request cost."""
    figures = {}
    for _entry, rows in fetched:
        for row in rows:
            figure = riftbound.tcgplayer_figure(row)
            if figure is not None and row.get("id") is not None:
                figures[str(row["id"])] = figure
    if not figures:
        return
    async with pool.acquire() as conn:
        stored = await conn.fetch(
            "SELECT source_id, raw_price FROM catalog_cards "
            "WHERE game = $1 AND price_source = $2 AND source_id = ANY($3::text[]) "
            "AND raw_price IS NOT NULL AND priced_at >= NOW() - INTERVAL '3 days'",
            riftbound.GAME, riftbound.SOURCE_TCGPLAYER, list(figures))
    current = riftbound.usd_per_eur()
    change = riftbound.detect_factor_change(
        [(figures[r["source_id"]], float(r["raw_price"])) for r in stored], current)
    if not change:
        return
    await catalog.record_price_factor_change(pool, riftbound.GAME, change["factor"], current,
                                             change["cards"], change["share"])
    riftbound.set_usd_per_eur(change["factor"])
    logger.warning("Riftbound: the price API changed its TCGplayer number from %.4f to %.4f "
                   "(%d cards moved %+.1f%% together) — using the new one",
                   current, change["factor"], change["cards"], change["shift"] * 100)


async def _run_riftbound_sync(app, force: bool = False) -> None:
    """Refresh Riftbound sets, cards and sealed product, then portfolio
    prices. Never raises.

    force=True (the admin button) re-fetches every set regardless of age.
    """
    st = _riftbound_sync_state(app)
    if st["running"]:
        return
    if not riftbound.available():
        st["error"] = "The Riftbound price API isn't configured (RIFTBOUND_API_KEY)."
        return
    st.update(running=True, started_at=datetime.utcnow().isoformat() + "Z", finished_at=None,
              planned=0, done=0, cards=0, products=0, current=None, error=None)
    pool = app.state.db
    try:
        # Another instance may have recorded a new number since this one booted.
        await _load_riftbound_factor(pool)
        async with httpx.AsyncClient(timeout=30.0) as client:
            eur_usd = await riftbound.eur_usd_rate(client)
            if eur_usd is None:
                logger.warning("Riftbound sync: no exchange rate — cards priced only by "
                               "Cardmarket stay unpriced until one is available")
            episodes, status = await riftbound.fetch_episodes(client)
            if not episodes:
                st["error"] = ("The Riftbound price API is rate-limiting — it picks up on "
                               "its next check." if status == "rate_limited"
                               else "The Riftbound price API returned no sets.")
                return

            cutoff = datetime.now(ZoneInfo("UTC")) - timedelta(hours=RIFTBOUND_SYNC_EVERY_H)
            ages = await _riftbound_set_ages(pool)
            todo = [e for e in episodes
                    if force or ages.get(e["id"]) is None or ages[e["id"]] < cutoff]
            st["planned"] = len(todo)
            # Every due set is fetched before anything is written, so the
            # API's TCGplayer number can be checked across all of them
            # (_check_riftbound_factor) before a single price is stored with
            # a number that's just gone stale.
            fetched, error_streak = [], 0
            for entry in todo:
                st["current"] = entry["name"]
                rows, status = await riftbound.fetch_episode_cards(client, entry["id"])
                # Partial pages are still written: nothing is ever removed for
                # being absent, and the rest comes in on the next pass.
                if rows:
                    fetched.append((entry, rows))
                if status == "rate_limited":
                    st["error"] = ("The Riftbound price API is rate-limiting, so the update "
                                   "stopped at " + entry["name"] + ". It resumes on its "
                                   "next check with the sets it didn't reach.")
                    break
                st["done"] += 1
                if status in ("ok", "empty"):
                    error_streak = 0
                    continue
                error_streak += 1
                if error_streak >= RIFTBOUND_SYNC_MAX_ERRORS:
                    st["error"] = (f"Stopped after {error_streak} failed sets in a row — the "
                                   "Riftbound price API looks unreachable.")
                    break

            await _check_riftbound_factor(pool, fetched)
            for entry, rows in fetched:
                st["current"] = entry["name"]
                cards = [c for c in (riftbound.parse_card(r, eur_usd, entry["name"])
                                     for r in rows) if c]
                if cards:
                    stats = await catalog.upsert_set_cards(
                        pool, riftbound.GAME, riftbound.LANGUAGE, entry["id"], cards)
                    st["cards"] += stats["cards"]

            async with pool.acquire() as conn:
                newest_price = await conn.fetchval(
                    "SELECT MAX(price_updated_at) FROM sealed_products WHERE game = $1",
                    riftbound.GAME)
            if not st["error"] and (force or _riftbound_products_due(app, newest_price)):
                st["current"] = "sealed product"
                rows, status = await riftbound.fetch_products(client)
                items, seen = [], set()
                for row in rows:
                    item = riftbound.parse_product(row, eur_usd, portfolios.classify_sealed_type)
                    key = item and (item["set_name"].lower(), item["name"].lower(),
                                    item["product_type"])
                    if item and key not in seen:
                        seen.add(key)
                        items.append(item)
                if items:
                    await portfolios.import_sealed_products(
                        pool, items, language=riftbound.LANGUAGE, game=riftbound.GAME)
                    st["products"] = len(items)
                if status in ("ok", "empty"):
                    st["products_synced"] = time.monotonic()

            snaps = await run_riftbound_snapshots(pool, client)
        if snaps["snapshots"] or snaps["backdated"]:
            await run_scoring(pool)
        st["last_result"] = (f"Riftbound updated — {st['cards']:,} cards across {st['done']} "
                             f"set(s), {st['products']} sealed product(s).")
        logger.info("Riftbound sync: %s", st["last_result"])
    except Exception:
        logger.exception("Riftbound sync failed")
        st["error"] = "The Riftbound update failed — see the server logs."
    finally:
        st.update(running=False, current=None,
                  finished_at=datetime.utcnow().isoformat() + "Z")


async def _riftbound_sync_scheduler(app: FastAPI) -> None:
    await asyncio.sleep(RIFTBOUND_SYNC_START_DELAY_S)
    while True:
        try:
            if riftbound.available() and await _riftbound_sync_due(app):
                await _run_riftbound_sync(app)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Riftbound sync check failed — retrying next interval")
        await asyncio.sleep(RIFTBOUND_SYNC_CHECK_S)


# ---- One Piece catalog sync ----
# One Piece's cards and prices come from the OPTCG API (optcg.py), which
# allows 2,000 requests a day on a shared key, so this sync is deliberately
# frugal and weekly:
#   * The card list ("/cards/index", 5,500+ cards) is the API's own
#     weekly-priced dataset, cached in Postgres for optcg.INDEX_TTL_DAYS (7+)
#     and never re-fetched sooner — not even by the admin's button.
#   * A set's cards are fetched (one request each) only when the set isn't
#     stocked yet, its card count changed, or its rows are older than
#     optcg.SET_REFRESH_DAYS. The admin's button fetches every set, still
#     under optcg's rate limiter and daily cap.
#   * A member browsing never causes a call.
#   * Images are the API's public proxy URLs, rewritten each run at no request
#     cost (optcg.repoint_images).
# "Due" is read from the database (the api_cache table plus catalog_cards), so
# a redeploy never re-spends requests and a cut-short run resumes at the next
# check. Cards added from the catalog (they carry a source_id) are priced from
# it into portfolios and the Card Tracker at the end of each run
# (_snapshot_catalog_game); older tracked One Piece cards have no source_id and
# keep their JustTCG pricing — a card never changes price source.
ONE_PIECE_SYNC_CHECK_S = float(os.getenv("OPTCG_SYNC_CHECK_S", str(6 * 3600)))
ONE_PIECE_SYNC_START_DELAY_S = float(os.getenv("OPTCG_SYNC_START_DELAY_S", "180"))
# Consecutive failed sets that stop a run, so an outage can't burn the budget.
ONE_PIECE_SYNC_MAX_ERRORS = 3
# The api_cache resource holding {set_id: when that set's cards were last
# fetched}. catalog_cards.refreshed_at can't say this: the weekly price
# update from the card list bumps it for every set.
ONE_PIECE_SET_FETCHED = "set_fetched_at"
# Only these fields of the card list are kept in the database (~2 MB less).
ONE_PIECE_INDEX_FIELDS = ("id", "name", "langs", "rarity", "variant_type", "parallel",
                          "price", "price_source")


def _one_piece_sync_state(app) -> dict:
    st = getattr(app.state, "one_piece_sync", None)
    if st is None:
        st = {"running": False, "started_at": None, "finished_at": None, "planned": 0,
              "done": 0, "cards": 0, "priced": 0, "current": None, "error": None,
              "last_result": None}
        app.state.one_piece_sync = st
    return st


async def _one_piece_cached_sets(pool) -> list:
    """The API's set list as last stored (optcg.fetch_sets) — never a live call."""
    body, _fetched_at = await optcg.cached(pool, "sets")
    return [s for s in (body or []) if isinstance(s, dict) and s.get("id") is not None]


async def _one_piece_set_ages(pool) -> dict:
    """{set_id: when its rows were last refreshed} for stocked One Piece sets."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT set_id, MAX(refreshed_at) AS at FROM catalog_cards "
            "WHERE game = $1 GROUP BY set_id", optcg.GAME)
    return {r["set_id"]: r["at"] for r in rows}


def _one_piece_parse_time(value):
    try:
        at = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    return at if at.tzinfo else at.replace(tzinfo=ZoneInfo("UTC"))


def _one_piece_due_set_ids(sets, ages, counts, fetched, now, force=False) -> list:
    """Ids of the sets whose cards need fetching, newest first: not stocked
    yet, a card count that differs from the one at the last fetch, or a last
    fetch older than optcg.SET_REFRESH_DAYS. `force` takes every set."""
    window = timedelta(days=optcg.SET_REFRESH_DAYS)
    by_id = {str(s["id"]): s for s in sets}
    due = []
    for set_id in optcg.set_release_order(sets):
        sid = str(set_id)
        entry = by_id.get(sid)
        if entry is None:
            continue
        last = _one_piece_parse_time(fetched.get(sid)) or ages.get(sid)
        if (force or last is None or counts.get(sid) != entry.get("card_count")
                or last < now - window):
            due.append(sid)
    return due


async def _one_piece_sync_due(app) -> bool:
    pool = app.state.db
    index_rows, index_at = await optcg.cached(pool, "cards/index")
    if index_rows is None or optcg.index_due(index_at):
        return True
    sets = await _one_piece_cached_sets(pool)
    if not sets:
        return True
    counts, _ = await optcg.cached(pool, "set_card_counts")
    fetched, _ = await optcg.cached(pool, ONE_PIECE_SET_FETCHED)
    return bool(_one_piece_due_set_ids(
        sets, await _one_piece_set_ages(pool), counts or {}, fetched or {},
        datetime.now(ZoneInfo("UTC"))))


def _one_piece_stop_message(status: str, where: str = "") -> str:
    """Plain-English reason a run stopped early (rate_limited / quota)."""
    if status == "quota":
        return ("Today's request allowance for the One Piece price service is used up"
                + (", so the update stopped at " + where if where else "")
                + ". It picks up again on its own once the day rolls over.")
    return ("The One Piece price service is rate-limiting"
            + (", so the update stopped at " + where if where else "")
            + ". It resumes on its next check with the sets it didn't reach.")


async def _run_one_piece_sync(app, force: bool = False) -> None:
    """Refresh One Piece sets, cards and prices. Never raises.

    force=True (the admin button) fetches every set's cards regardless of age.
    It does NOT bypass the 7-day cache of the card list: the API asks clients
    to cache it, and the daily request cap is shared.
    """
    st = _one_piece_sync_state(app)
    if st["running"]:
        return
    if not optcg.available():
        st["error"] = "The One Piece price service isn't configured (OPTCG_API_KEY)."
        return
    st.update(running=True, started_at=datetime.utcnow().isoformat() + "Z", finished_at=None,
              planned=0, done=0, cards=0, priced=0, current=None, error=None)
    pool = app.state.db
    try:
        # Fix stored image URLs first: no API requests, and it must happen
        # even on a run that returns early below (e.g. rate-limited).
        moved = await optcg.repoint_images(pool)
        if moved > 0:
            logger.info("One Piece sync: moved %d card image(s) to the image proxy", moved)
        async with httpx.AsyncClient(timeout=60.0) as client:
            index_rows, index_at = await optcg.cached(pool, "cards/index")
            sets = await _one_piece_cached_sets(pool)
            fresh_index = False

            if index_rows is None or optcg.index_due(index_at) or not sets:
                st["current"] = "set list"
                new_sets, status = await optcg.fetch_sets(client, pool)
                if new_sets:
                    sets = new_sets
                    await optcg.store_cache(pool, "sets", new_sets)
                elif status in ("rate_limited", "quota"):
                    if not sets:
                        st["error"] = _one_piece_stop_message(status)
                        return
                if index_rows is None or optcg.index_due(index_at):
                    st["current"] = "card list"
                    new_index, status = await optcg.fetch_index(client, pool)
                    if new_index:
                        index_rows = [{k: row.get(k) for k in ONE_PIECE_INDEX_FIELDS}
                                      for row in new_index if isinstance(row, dict)]
                        await optcg.store_cache(pool, "cards/index", index_rows)
                        fresh_index = True
                    elif index_rows is None:
                        st["error"] = (_one_piece_stop_message(status)
                                       if status in ("rate_limited", "quota")
                                       else "The One Piece price service returned no cards.")
                        return
                    else:
                        # An older copy is still good for browsing; try again
                        # at the next check.
                        logger.warning("One Piece sync: card list refresh failed (%s) — "
                                       "using the copy from %s", status, index_at)
            if not sets:
                st["error"] = "The One Piece price service returned no sets."
                return

            english = optcg.english_ids(index_rows)
            versions = optcg.version_labels(index_rows)
            counts, _ = await optcg.cached(pool, "set_card_counts")
            counts = dict(counts or {})
            fetched, _ = await optcg.cached(pool, ONE_PIECE_SET_FETCHED)
            fetched = dict(fetched or {})
            now = datetime.now(ZoneInfo("UTC"))
            todo = _one_piece_due_set_ids(
                sets, await _one_piece_set_ages(pool), counts, fetched, now, force=force)
            by_id = {str(s["id"]): s for s in sets}
            st["planned"] = len(todo)

            error_streak = 0
            for sid in todo:
                entry = by_id[sid]
                name = optcg.set_display_name(entry.get("label") or "", sid)
                st["current"] = name
                rows, status = await optcg.fetch_set_cards(client, pool, sid)
                if status in ("rate_limited", "quota"):
                    st["error"] = _one_piece_stop_message(status, name)
                    break
                st["done"] += 1
                # not_found is recorded like empty below, so a set the API
                # lists but can't serve isn't re-requested every check.
                if status not in ("ok", "empty", "not_found"):
                    error_streak += 1
                    if error_streak >= ONE_PIECE_SYNC_MAX_ERRORS:
                        st["error"] = (f"Stopped after {error_streak} failed sets in a row — "
                                       "the One Piece price service looks unreachable.")
                        break
                    continue
                error_streak = 0
                cards = [c for c in (optcg.parse_card(r, name, versions, english)
                                     for r in (rows or [])) if c]
                if cards:
                    stats = await catalog.upsert_set_cards(
                        pool, optcg.GAME, optcg.LANGUAGE, sid, cards, price_source="optcg")
                    st["cards"] += stats["cards"]
                # Remembered right away, so a run cut short resumes with only
                # the sets it didn't reach. The count is the set list's own
                # figure (not len(rows)), so the next comparison is like for like.
                counts[sid] = entry.get("card_count")
                fetched[sid] = now.isoformat()
                await optcg.store_cache(pool, "set_card_counts", counts)
                await optcg.store_cache(pool, ONE_PIECE_SET_FETCHED, fetched)

            # The card list carries the weekly price for every card, including
            # sets not fetched this run. Only applied when it was fetched just
            # now — an older cached copy would overwrite fresher set prices.
            if fresh_index:
                st["current"] = "prices"
                st["priced"] = await catalog.update_prices_by_source_id(
                    pool, optcg.GAME, optcg.LANGUAGE, optcg.index_prices(index_rows, english))
        # Cards tracked from the catalog get today's price copied from it
        # (legacy JustTCG-priced cards have no source_id and are skipped).
        await _snapshot_catalog_game(pool, optcg.GAME)
        st["last_result"] = (f"One Piece updated — {st['cards']:,} cards across {st['done']} "
                             f"set(s)" + (f", {st['priced']:,} prices refreshed."
                                          if fresh_index else "."))
        logger.info("One Piece sync: %s", st["last_result"])
    except Exception:
        logger.exception("One Piece sync failed")
        st["error"] = "The One Piece update failed — see the server logs."
    finally:
        st.update(running=False, current=None,
                  finished_at=datetime.utcnow().isoformat() + "Z")


async def _one_piece_sync_scheduler(app: FastAPI) -> None:
    await asyncio.sleep(ONE_PIECE_SYNC_START_DELAY_S)
    while True:
        try:
            if optcg.available() and await _one_piece_sync_due(app):
                await _run_one_piece_sync(app)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("One Piece sync check failed — retrying next interval")
        await asyncio.sleep(ONE_PIECE_SYNC_CHECK_S)


# ---- Lorcana catalog sync ----
# Lorcana's cards and prices come from Lorcast (lorcana.py): no key, one
# request for the set list and one per set (about 28). Lorcast asks for its
# data to be kept at least 24 hours and changes prices once a day, so:
#   * Each set is fetched at most once per lorcana.SYNC_EVERY_H (24h or more).
#     The admin's button re-reads the set list right away, so a new set shows
#     up without waiting, but it does NOT re-fetch a set fetched in the last
#     day — its prices can't have changed.
#   * A member browsing never causes a call: the set list is read from the
#     api_cache table.
# "Due" is read from the database, so a redeploy never repeats requests and a
# cut-short run resumes at the next check with only the sets it didn't reach.
# Cards are NOT priced into portfolios or the Card Tracker from here
# (games.py: catalog only).
LORCANA_SYNC_CHECK_S = float(os.getenv("LORCANA_SYNC_CHECK_S", str(3 * 3600)))
LORCANA_SYNC_START_DELAY_S = float(os.getenv("LORCANA_SYNC_START_DELAY_S", "240"))
# Consecutive failed sets that stop a run, so an outage isn't hammered.
LORCANA_SYNC_MAX_ERRORS = 3
# The api_cache resource holding {set_id: when that set's cards were last fetched}.
LORCANA_SET_FETCHED = "set_fetched_at"


def _lorcana_sync_state(app) -> dict:
    st = getattr(app.state, "lorcana_sync", None)
    if st is None:
        st = {"running": False, "started_at": None, "finished_at": None, "planned": 0,
              "done": 0, "cards": 0, "priced": 0, "current": None, "error": None,
              "last_result": None}
        app.state.lorcana_sync = st
    return st


async def _lorcana_cached_sets(pool) -> list:
    """Lorcast's set list as last stored (lorcana.fetch_sets) — never a live call."""
    body, _fetched_at = await lorcana.cached(pool, "sets")
    return [s for s in (body or []) if isinstance(s, dict) and s.get("id")]


def _lorcana_due_sets(sets, fetched, now) -> list:
    """The sets whose cards need fetching, newest first: never fetched, or
    last fetched lorcana.SYNC_EVERY_H ago or more."""
    return [s for s in lorcana.set_release_order(sets)
            if lorcana.older_than_a_sync(_one_piece_parse_time(fetched.get(s["id"])), now)]


async def _lorcana_sync_due(app) -> bool:
    pool = app.state.db
    body, sets_at = await lorcana.cached(pool, "sets")
    sets = [s for s in (body or []) if isinstance(s, dict) and s.get("id")]
    if not sets or lorcana.older_than_a_sync(sets_at):
        return True
    fetched, _ = await lorcana.cached(pool, LORCANA_SET_FETCHED)
    return bool(_lorcana_due_sets(sets, fetched or {}, datetime.now(ZoneInfo("UTC"))))


async def _run_lorcana_sync(app, force: bool = False) -> None:
    """Refresh Lorcana sets, cards and prices. Never raises.

    force=True (the admin button) re-reads the set list even if it is fresh.
    It does NOT re-fetch a set fetched within lorcana.SYNC_EVERY_H: Lorcast
    asks for a day between fetches and its prices change once a day.
    """
    st = _lorcana_sync_state(app)
    if st["running"]:
        return
    if not lorcana.available():
        st["error"] = "Lorcana updates are switched off (LORCANA_SYNC_DISABLED)."
        return
    st.update(running=True, started_at=datetime.utcnow().isoformat() + "Z", finished_at=None,
              planned=0, done=0, cards=0, priced=0, current=None, error=None)
    pool = app.state.db
    try:
        async with httpx.AsyncClient(timeout=60.0) as client:
            body, sets_at = await lorcana.cached(pool, "sets")
            sets = [s for s in (body or []) if isinstance(s, dict) and s.get("id")]
            if force or not sets or lorcana.older_than_a_sync(sets_at):
                st["current"] = "set list"
                new_sets, status = await lorcana.fetch_sets(client)
                if new_sets:
                    sets = new_sets
                    await lorcana.store_cache(pool, "sets", new_sets)
                elif not sets:
                    st["error"] = ("The Lorcana price service is asking us to slow down. "
                                   "The update will try again on its next check."
                                   if status == "rate_limited"
                                   else "The Lorcana price service returned no sets.")
                    return
                else:
                    # An older copy is still good for browsing; try again at
                    # the next check.
                    logger.warning("Lorcana sync: set list refresh failed (%s) — "
                                   "using the copy from %s", status, sets_at)

            fetched, _ = await lorcana.cached(pool, LORCANA_SET_FETCHED)
            fetched = dict(fetched or {})
            now = datetime.now(ZoneInfo("UTC"))
            todo = _lorcana_due_sets(sets, fetched, now)
            st["planned"] = len(todo)

            error_streak = 0
            for entry in todo:
                sid, name = entry["id"], entry.get("name") or entry["id"]
                st["current"] = name
                rows, status = await lorcana.fetch_set_cards(client, sid)
                if status == "rate_limited":
                    st["error"] = ("The Lorcana price service is asking us to slow down, so "
                                   f"the update stopped at {name}. It resumes on its next "
                                   "check with the sets it didn't reach.")
                    break
                st["done"] += 1
                # not_found is recorded like empty below, so a set Lorcast
                # lists but can't serve isn't re-requested every check.
                if status not in ("ok", "empty", "not_found"):
                    error_streak += 1
                    if error_streak >= LORCANA_SYNC_MAX_ERRORS:
                        st["error"] = (f"Stopped after {error_streak} failed sets in a row — "
                                       "the Lorcana price service looks unreachable.")
                        break
                    continue
                error_streak = 0
                cards = [c for r in (rows or []) for c in lorcana.parse_card(r, name)]
                if cards:
                    stats = await catalog.upsert_set_cards(
                        pool, lorcana.GAME, lorcana.LANGUAGE, sid, cards,
                        price_source=lorcana.PRICE_SOURCE)
                    st["cards"] += stats["cards"]
                    st["priced"] += stats["priced"]
                    # A finish that lost its price isn't in `cards` any more;
                    # clear its old price rather than leave it looking current.
                    await catalog.clear_prices_not_in(
                        pool, lorcana.GAME, lorcana.LANGUAGE, sid,
                        [c["source_id"] for c in cards])
                # Remembered right away, so a run cut short resumes with only
                # the sets it didn't reach.
                fetched[sid] = now.isoformat()
                await lorcana.store_cache(pool, LORCANA_SET_FETCHED, fetched)
        await _snapshot_catalog_game(pool, lorcana.GAME)
        st["last_result"] = (f"Lorcana updated — {st['cards']:,} card listings across "
                             f"{st['done']} set(s), {st['priced']:,} with a price."
                             if st["done"] else "Lorcana is already up to date.")
        logger.info("Lorcana sync: %s", st["last_result"])
    except Exception:
        logger.exception("Lorcana sync failed")
        st["error"] = "The Lorcana update failed — see the server logs."
    finally:
        st.update(running=False, current=None,
                  finished_at=datetime.utcnow().isoformat() + "Z")


async def _lorcana_sync_scheduler(app: FastAPI) -> None:
    await asyncio.sleep(LORCANA_SYNC_START_DELAY_S)
    while True:
        try:
            if lorcana.available() and await _lorcana_sync_due(app):
                await _run_lorcana_sync(app)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Lorcana sync check failed — retrying next interval")
        await asyncio.sleep(LORCANA_SYNC_CHECK_S)


# ---- Gundam catalog sync ----
# Gundam's cards and prices come from TCGCSV (gundam.py), a daily copy of
# TCGplayer's catalogue: no key, rebuilt once a day. It asks clients to sync
# at most once a day, to look at its "last updated" file first, and never to
# call it from a visitor-facing page. So:
#   * A run starts with that one small file. If TCGCSV hasn't been rebuilt
#     since our last complete run, nothing else is fetched.
#   * Otherwise: one request for the set list and two per set (cards, prices),
#     about 58 in all. Each set is fetched at most once per
#     gundam.SYNC_EVERY_H (24h or more) — the admin's button doesn't override
#     that, it only starts the check right away.
#   * A member browsing never causes a call: the set list is read from the
#     api_cache table.
# "Due" is read from the database, so a redeploy never repeats requests and a
# cut-short run resumes at the next check with only the sets it didn't reach.
# Cards are NOT priced into portfolios or the Card Tracker from here
# (games.py: catalog only).
GUNDAM_SYNC_CHECK_S = float(os.getenv("GUNDAM_SYNC_CHECK_S", str(3 * 3600)))
GUNDAM_SYNC_START_DELAY_S = float(os.getenv("GUNDAM_SYNC_START_DELAY_S", "300"))
# Consecutive failed sets that stop a run, so an outage isn't hammered.
GUNDAM_SYNC_MAX_ERRORS = 3
# api_cache resources: {set_id: when that set's cards were last fetched}, and
# TCGCSV's build stamp as of our last complete run.
GUNDAM_SET_FETCHED = "set_fetched_at"
GUNDAM_BUILD = "build"


def _gundam_sync_state(app) -> dict:
    st = getattr(app.state, "gundam_sync", None)
    if st is None:
        st = {"running": False, "started_at": None, "finished_at": None, "planned": 0,
              "done": 0, "cards": 0, "priced": 0, "current": None, "error": None,
              "last_result": None}
        app.state.gundam_sync = st
    return st


def _gundam_set_rows(body) -> list:
    return [s for s in (body or [])
            if isinstance(s, dict) and s.get("id") and s.get("group_id") is not None]


async def _gundam_cached_sets(pool) -> list:
    """TCGCSV's set list as last stored (gundam.fetch_sets) — never a live call."""
    body, _fetched_at = await gundam.cached(pool, "sets")
    return _gundam_set_rows(body)


def _gundam_due_sets(sets, fetched, now) -> list:
    """The sets whose cards need fetching, newest first: never fetched, or
    last fetched gundam.SYNC_EVERY_H ago or more."""
    return [s for s in gundam.set_release_order(sets)
            if gundam.older_than_a_sync(_one_piece_parse_time(fetched.get(s["id"])), now)]


async def _gundam_sync_due(app) -> bool:
    pool = app.state.db
    body, sets_at = await gundam.cached(pool, "sets")
    sets = _gundam_set_rows(body)
    if not sets or gundam.older_than_a_sync(sets_at):
        return True
    fetched, _ = await gundam.cached(pool, GUNDAM_SET_FETCHED)
    return bool(_gundam_due_sets(sets, fetched or {}, datetime.now(ZoneInfo("UTC"))))


async def _run_gundam_sync(app) -> None:
    """Refresh Gundam sets, cards and prices. Never raises.

    The scheduler and the admin button run the same thing: neither re-fetches
    a set fetched within gundam.SYNC_EVERY_H, and neither fetches anything
    beyond TCGCSV's "last updated" file when it hasn't been rebuilt since our
    last complete run.
    """
    st = _gundam_sync_state(app)
    if st["running"]:
        return
    if not gundam.available():
        st["error"] = "Gundam updates are switched off (GUNDAM_SYNC_DISABLED)."
        return
    st.update(running=True, started_at=datetime.utcnow().isoformat() + "Z", finished_at=None,
              planned=0, done=0, cards=0, priced=0, current=None, error=None)
    pool = app.state.db
    slow_down = ("The Gundam price service is asking us to slow down. "
                 "The update will try again on its next check.")
    try:
        async with httpx.AsyncClient(timeout=60.0) as client:
            body, sets_at = await gundam.cached(pool, "sets")
            sets = _gundam_set_rows(body)
            fetched, _ = await gundam.cached(pool, GUNDAM_SET_FETCHED)
            fetched = dict(fetched or {})
            now = datetime.now(ZoneInfo("UTC"))
            if sets and not gundam.older_than_a_sync(sets_at) \
                    and not _gundam_due_sets(sets, fetched, now):
                st["last_result"] = "Gundam is already up to date."
                return

            st["current"] = "checking for changes"
            stamp, status = await gundam.fetch_build_stamp(client)
            if status == "rate_limited":
                st["error"] = slow_down
                return
            build, _ = await gundam.cached(pool, GUNDAM_BUILD)
            done_stamp = (build or {}).get("stamp") if isinstance(build, dict) else None
            if stamp and sets and stamp == done_stamp:
                # Nothing has changed upstream since our last complete run:
                # note that we looked, so the next look is a day away.
                await gundam.store_cache(pool, "sets", sets)
                await gundam.store_cache(pool, GUNDAM_SET_FETCHED,
                                         {s["id"]: now.isoformat() for s in sets})
                st["last_result"] = ("Gundam is already up to date — the price service "
                                     "hasn't published anything new.")
                logger.info("Gundam sync: %s", st["last_result"])
                return

            st["current"] = "set list"
            new_sets, status = await gundam.fetch_sets(client)
            if new_sets:
                sets = new_sets
                await gundam.store_cache(pool, "sets", new_sets)
            elif not sets:
                st["error"] = (slow_down if status == "rate_limited"
                               else "The Gundam price service returned no sets.")
                return
            else:
                # An older copy is still good for browsing; try again at the
                # next check.
                logger.warning("Gundam sync: set list refresh failed (%s) — "
                               "using the copy from %s", status, sets_at)

            todo = _gundam_due_sets(sets, fetched, now)
            st["planned"] = len(todo)
            complete = True
            error_streak = 0
            for entry in todo:
                sid, name = entry["id"], entry.get("name") or entry["id"]
                st["current"] = name
                products, price_rows, status = await gundam.fetch_set_cards(
                    client, entry["group_id"])
                if status == "rate_limited":
                    st["error"] = ("The Gundam price service is asking us to slow down, so "
                                   f"the update stopped at {name}. It resumes on its next "
                                   "check with the sets it didn't reach.")
                    complete = False
                    break
                st["done"] += 1
                # not_found is recorded like empty below, so a set TCGCSV
                # lists but can't serve isn't re-requested every check.
                if status not in ("ok", "empty", "not_found"):
                    complete = False
                    error_streak += 1
                    if error_streak >= GUNDAM_SYNC_MAX_ERRORS:
                        st["error"] = (f"Stopped after {error_streak} failed sets in a row — "
                                       "the Gundam price service looks unreachable.")
                        break
                    continue
                error_streak = 0
                prices = gundam.prices_by_product(price_rows)
                cards = [c for r in products for c in gundam.parse_card(r, name, prices)]
                if cards:
                    stats = await catalog.upsert_set_cards(
                        pool, gundam.GAME, gundam.LANGUAGE, sid, cards,
                        price_source=gundam.PRICE_SOURCE)
                    st["cards"] += stats["cards"]
                    st["priced"] += stats["priced"]
                    # A card TCGplayer no longer lists isn't in `cards` any
                    # more; clear its old price rather than leave it looking
                    # current.
                    await catalog.clear_prices_not_in(
                        pool, gundam.GAME, gundam.LANGUAGE, sid,
                        [c["source_id"] for c in cards])
                # Remembered right away, so a run cut short resumes with only
                # the sets it didn't reach.
                fetched[sid] = now.isoformat()
                await gundam.store_cache(pool, GUNDAM_SET_FETCHED, fetched)
            if complete and stamp:
                await gundam.store_cache(pool, GUNDAM_BUILD, {"stamp": stamp})
        await _snapshot_catalog_game(pool, gundam.GAME)
        st["last_result"] = (f"Gundam updated — {st['cards']:,} cards across "
                             f"{st['done']} set(s), {st['priced']:,} with a price."
                             if st["done"] else "Gundam is already up to date.")
        logger.info("Gundam sync: %s", st["last_result"])
    except Exception:
        logger.exception("Gundam sync failed")
        st["error"] = "The Gundam update failed — see the server logs."
    finally:
        st.update(running=False, current=None,
                  finished_at=datetime.utcnow().isoformat() + "Z")


async def _gundam_sync_scheduler(app: FastAPI) -> None:
    await asyncio.sleep(GUNDAM_SYNC_START_DELAY_S)
    while True:
        try:
            if gundam.available() and await _gundam_sync_due(app):
                await _run_gundam_sync(app)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Gundam sync check failed — retrying next interval")
        await asyncio.sleep(GUNDAM_SYNC_CHECK_S)


@app.get("/catalog", response_class=HTMLResponse)
async def catalog_page(request: Request):
    # Demo/role-less Discord accounts reach this page too (guest-tier access,
    # see _viewer_context) rather than bouncing to /sample like the main
    # dashboard — Nexus Playground is intentionally open wider than that.
    user = request.session.get("user")
    if user:
        if not await terms_current(request, user):
            return RedirectResponse("/terms")
    elif not is_guest(request) and not await account_has_access(request):
        return login_redirect_or_preview(
            request, title="Card Catalog — Nexus Card Co",
            description="Browse " + ", ".join(games.get(g).label for g in CATALOG_GAMES)
                        + " singles and sealed product with up-to-date prices. "
                        "Sign in with Discord or continue as a guest to use it.")
    return templates.TemplateResponse(request, "catalog.html", {
        "default_costs": {k: str(v) for k, v in portfolios.DEFAULT_SEALED_COST.items()},
        "request": request,
        **await _viewer_context(request, user, allow_account=True),
        # Drives rel="sponsored" and the disclosure line. Both must appear
        # only when the eBay links actually carry EPN tracking.
        "ebay_affiliate": catalog.ebay_affiliate_enabled(),
        "refresh_min_age_hours": CATALOG_MANUAL_REFRESH_MIN_AGE_HOURS,
        "guest_catalog_visible_sets": GUEST_CATALOG_VISIBLE_SETS,
        "guest_riftbound_visible_sets": GUEST_RIFTBOUND_VISIBLE_SETS,
        "guest_one_piece_visible_sets": GUEST_ONE_PIECE_VISIBLE_SETS,
        "guest_lorcana_visible_sets": GUEST_LORCANA_VISIBLE_SETS,
        "guest_gundam_visible_sets": GUEST_GUNDAM_VISIBLE_SETS,
        # Drives the admin Stock/Refresh button labels — read from the same
        # constants the backend defaults to, so a batch-size change can never
        # leave the button text stale again.
        "catalog_next_batch_sets": CATALOG_NEXT_BATCH_SETS,
        "catalog_refresh_batch_sets": CATALOG_REFRESH_BATCH_SETS,
    })


@app.get("/api/catalog/cards")
@limiter.limit("120/minute")
async def api_catalog_cards(request: Request, sets: str = "", rarities: str = "",
                            min_price: str = "", max_price: str = "",
                            search: str = "", priced_only: str = "", variant: str = "",
                            card_type: str = "",
                            exclude_search: str = "", exclude_sets: str = "",
                            exclude_rarities: str = "", exclude_price: str = "",
                            exclude_variant: str = "", exclude_card_types: str = "",
                            sort: str = catalog.DEFAULT_SORT,
                            limit: int = 50, offset: int = 0,
                            language: str = "english", game: str = CATALOG_GAME,
                            user=Depends(get_current_user_or_guest)):
    """Filtered, paginated catalog rows. Pure DB read — spends no vendor quota,
    which is why it carries a generous rate limit."""
    game = _catalog_game(game)
    languages = _catalog_languages(game, language)
    restrict_set_ids = (await _catalog_guest_ceiling(request.app.state.db, game, languages)
                        if user.get("guest") else None)
    result = await catalog.query_cards(
        request.app.state.db,
        game=game,
        language=languages,
        set_ids=_csv_list(sets),
        rarities=_csv_list(rarities),
        min_price=_opt_price(min_price),
        max_price=_opt_price(max_price),
        search=(search or "").strip()[:80],
        priced_only=_bool_flag(priced_only),
        variants=_csv_list(variant, max_items=12, max_len=80),
        card_types=_csv_list(card_type, max_items=20, max_len=40),
        # Unknown sort keys fall back to the default inside query_cards; the
        # ORDER BY clause itself is never built from user input.
        sort=sort,
        limit=limit,
        offset=offset,
        # Facet counts ride along on the page request rather than a second
        # round-trip: one query set, so the options can never disagree with
        # the rows being shown.
        with_facets=True,
        # Guest tier's "newest N sets only" ceiling — None (no restriction)
        # for a real Discord session.
        restrict_set_ids=restrict_set_ids,
        # Per-filter "all but these" toggle — see catalog._build_filters.
        exclude={
            "search": _bool_flag(exclude_search),
            "sets": _bool_flag(exclude_sets),
            "rarities": _bool_flag(exclude_rarities),
            "price": _bool_flag(exclude_price),
            "variant": _bool_flag(exclude_variant),
            "card_types": _bool_flag(exclude_card_types),
        },
    )
    if result.get("facets"):
        _annotate_catalog_sets(game, result["facets"]["sets"], name_key="set_name")
    return JSONResponse(result, headers={"Cache-Control": "no-store"})


@app.get("/api/catalog/export")
@limiter.limit("10/minute")
async def api_catalog_export(request: Request, sets: str = "", rarities: str = "",
                             min_price: str = "", max_price: str = "",
                             search: str = "", priced_only: str = "", variant: str = "",
                             card_type: str = "",
                             exclude_search: str = "", exclude_sets: str = "",
                             exclude_rarities: str = "", exclude_price: str = "",
                             exclude_variant: str = "", exclude_card_types: str = "",
                             sort: str = catalog.DEFAULT_SORT,
                             language: str = "english", game: str = CATALOG_GAME,
                             user=Depends(get_current_user_or_guest)):
    """CSV download of every card matching the current filters — not just the
    page on screen. Same filter logic as /api/catalog/cards (down to sharing
    the guest-tier set ceiling), so an export can never show something the
    table itself wouldn't. Capped at catalog.EXPORT_MAX_ROWS rows; a lower
    rate limit than the table's own fetch since a full export is a heavier
    single request, even though it's still a pure DB read with no vendor cost."""
    game = _catalog_game(game)
    languages = _catalog_languages(game, language)
    restrict_set_ids = (await _catalog_guest_ceiling(request.app.state.db, game, languages)
                        if user.get("guest") else None)
    rows = await catalog.export_rows(
        request.app.state.db,
        game=game,
        language=languages,
        set_ids=_csv_list(sets),
        rarities=_csv_list(rarities),
        min_price=_opt_price(min_price),
        max_price=_opt_price(max_price),
        search=(search or "").strip()[:80],
        priced_only=_bool_flag(priced_only),
        variants=_csv_list(variant, max_items=12, max_len=80),
        card_types=_csv_list(card_type, max_items=20, max_len=40),
        sort=sort,
        restrict_set_ids=restrict_set_ids,
        exclude={
            "search": _bool_flag(exclude_search),
            "sets": _bool_flag(exclude_sets),
            "rarities": _bool_flag(exclude_rarities),
            "price": _bool_flag(exclude_price),
            "variant": _bool_flag(exclude_variant),
            "card_types": _bool_flag(exclude_card_types),
        },
    )

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["Set", "Card Name", "Card Number", "Rarity", "Card Type", "Language", "Variant",
                     "Raw Price", "Price Source", "Last Priced", "Last Refreshed",
                     "TCGplayer URL", "eBay URL"])
    for r in rows:
        writer.writerow([
            r["set_name"] or r["set_id"], r["name"], r["card_number"], r["rarity"],
            # A Riftbound card's version ("V.4 - Showcase") fills the Variant
            # column; Pokemon cards carry a printing there instead.
            r["card_type"] or "", r["language"], r["variant"] or r["version"] or "",
            r["raw_price"] if r["raw_price"] is not None else "",
            r["price_source"] or "", r["priced_at"] or "", r["refreshed_at"] or "",
            r["tcgplayer_url"] or "", r["ebay_url"] or "",
        ])

    stamp = datetime.now(ZoneInfo("America/New_York")).strftime("%Y%m%d")
    return Response(
        content=buf.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="catalog_export_{stamp}.csv"'},
    )


@app.get("/api/catalog/facets")
@limiter.limit("60/minute")
async def api_catalog_facets(request: Request, language: str = "english",
                             game: str = CATALOG_GAME,
                             user=Depends(get_current_user_or_guest)):
    """Filter options plus coverage.

    `sets` is what's stocked; `available_sets` is PPT's full set list, so the
    UI can show which sets have no data yet instead of pretending the catalog
    is complete. The set list is cached for a day in price_sources.
    """
    game = _catalog_game(game)
    languages = _catalog_languages(game, language)
    restrict_set_ids = (await _catalog_guest_ceiling(request.app.state.db, game, languages)
                        if user.get("guest") else None)
    data = await catalog.facets(request.app.state.db, game, languages,
                               restrict_set_ids=restrict_set_ids)
    data["is_guest_restricted"] = restrict_set_ids is not None
    data["languages"] = languages
    data["game"] = game

    if game == riftbound.GAME:
        # Riftbound fills itself (the daily sync), so there's no stock picker:
        # the set list is only coverage, and "backfill" is the sync's progress
        # in the shape the page already renders.
        available = []
        if riftbound.available():
            try:
                async with httpx.AsyncClient(timeout=15.0) as client:
                    available = [{"id": s["id"], "name": s["name"], "released": s["released"],
                                  "language": riftbound.LANGUAGE}
                                 for s in await riftbound.cached_episodes(client)]
            except Exception:
                logger.exception("Catalog: Riftbound set list failed — showing stocked sets only")
        riftbound.annotate_sets(data["sets"], name_key="set_name")
        riftbound.annotate_sets(available, name_key="name")
        st = _riftbound_sync_state(request.app)
        data.update(available_sets=available,
                    era_order=[key for key, _ in riftbound.ERA_ORDER],
                    era_labels=dict(riftbound.ERA_ORDER),
                    language=riftbound.LANGUAGE, can_stock=False,
                    can_sync=riftbound.available(),
                    backfill={k: st[k] for k in ("running", "planned", "done", "cards",
                                                 "current", "error", "finished_at",
                                                 "last_result")} | {"mode": "riftbound"})
        uid = user.get("id")
        if uid and not user.get("guest") and not user.get("account") \
                and int(uid) in ADMIN_USER_IDS:
            # The admin panel's note on the API's TCGplayer number.
            last = await catalog.price_factor_changes(request.app.state.db, riftbound.GAME, 1)
            data["factor"] = {
                "value": riftbound.usd_per_eur(),
                "changed_at": last[0]["detected_at"].isoformat() if last else None,
                "previous": float(last[0]["previous"]) if last and last[0]["previous"] else None,
            }
        return JSONResponse(data, headers={"Cache-Control": "no-store"})

    if game == optcg.GAME:
        # One Piece fills itself (the weekly sync), so there's no stock picker.
        # The set list is the API's cached one — never a live call from here —
        # and "backfill" is the sync's progress in the shape the page renders.
        pool = request.app.state.db
        available = []
        try:
            cached_sets = await _one_piece_cached_sets(pool)
            names = {str(s["id"]): optcg.set_display_name(s.get("label") or "", str(s["id"]))
                     for s in cached_sets}
            # Newest first (optcg.set_release_order is an approximation: the
            # API has no release dates, so "released" is blank).
            available = [{"id": sid, "name": names[str(sid)], "released": "",
                          "language": optcg.LANGUAGE}
                         for sid in optcg.set_release_order(cached_sets)
                         if str(sid) in names]
        except Exception:
            logger.exception("Catalog: One Piece set list failed — showing stocked sets only")
        optcg.annotate_sets(data["sets"], name_key="set_name")
        optcg.annotate_sets(available, name_key="name")
        st = _one_piece_sync_state(request.app)
        index_at = None
        try:
            _rows, index_at = await optcg.cached(pool, "cards/index")
        except Exception:
            logger.exception("Catalog: couldn't read when the One Piece card list was fetched")
        data.update(available_sets=available,
                    era_order=[key for key, _ in optcg.ERA_ORDER],
                    era_labels=dict(optcg.ERA_ORDER),
                    language=optcg.LANGUAGE, can_stock=False,
                    can_sync=optcg.available(),
                    index_fetched_at=index_at.isoformat() if index_at else None,
                    backfill={k: st[k] for k in ("running", "planned", "done", "cards",
                                                 "current", "error", "finished_at",
                                                 "last_result")} | {"mode": "one_piece"})
        uid = user.get("id")
        if uid and not user.get("guest") and not user.get("account") \
                and int(uid) in ADMIN_USER_IDS:
            # The admin panel's note on how much of the day's allowance is used.
            try:
                data["requests_today"] = await optcg.requests_today(pool)
            except Exception:
                logger.exception("Catalog: couldn't read today's One Piece request count")
        return JSONResponse(data, headers={"Cache-Control": "no-store"})

    if game == lorcana.GAME:
        # Lorcana fills itself (the daily sync), so there's no stock picker.
        # The set list is the cached one — never a live call from here — and
        # "backfill" is the sync's progress in the shape the page renders.
        pool = request.app.state.db
        available = []
        try:
            available = [{"id": s["id"], "name": s.get("name") or s["id"],
                          "released": s.get("released") or "",
                          "language": lorcana.LANGUAGE}
                         for s in lorcana.set_release_order(await _lorcana_cached_sets(pool))]
        except Exception:
            logger.exception("Catalog: Lorcana set list failed — showing stocked sets only")
        lorcana.annotate_sets(data["sets"], name_key="set_name")
        lorcana.annotate_sets(available, name_key="name")
        st = _lorcana_sync_state(request.app)
        data.update(available_sets=available,
                    era_order=[key for key, _ in lorcana.ERA_ORDER],
                    era_labels=dict(lorcana.ERA_ORDER),
                    language=lorcana.LANGUAGE, can_stock=False,
                    can_sync=lorcana.available(),
                    backfill={k: st[k] for k in ("running", "planned", "done", "cards",
                                                 "current", "error", "finished_at",
                                                 "last_result")} | {"mode": "lorcana"})
        return JSONResponse(data, headers={"Cache-Control": "no-store"})

    if game == gundam.GAME:
        # Gundam fills itself (the daily sync), so there's no stock picker.
        # The set list is the cached one — never a live call from here — and
        # "backfill" is the sync's progress in the shape the page renders.
        pool = request.app.state.db
        available = []
        try:
            available = [{"id": s["id"], "name": s.get("name") or s["id"],
                          "released": s.get("released") or "",
                          "language": gundam.LANGUAGE}
                         for s in gundam.set_release_order(await _gundam_cached_sets(pool))]
        except Exception:
            logger.exception("Catalog: Gundam set list failed — showing stocked sets only")
        gundam.annotate_sets(data["sets"], name_key="set_name")
        gundam.annotate_sets(available, name_key="name")
        st = _gundam_sync_state(request.app)
        data.update(available_sets=available,
                    era_order=[key for key, _ in gundam.ERA_ORDER],
                    era_labels=dict(gundam.ERA_ORDER),
                    language=gundam.LANGUAGE, can_stock=False,
                    can_sync=gundam.available(),
                    backfill={k: st[k] for k in ("running", "planned", "done", "cards",
                                                 "current", "error", "finished_at",
                                                 "last_result")} | {"mode": "gundam"})
        return JSONResponse(data, headers={"Cache-Control": "no-store"})

    # PPT's set list is per-language, so fetch each and tag the rows — the
    # admin stock picker needs to know which language a set would be stocked
    # in, not just its name.
    available = []
    if price_sources.pokemonpricetracker_available():
        for lang in languages:
            try:
                async with httpx.AsyncClient(timeout=30.0) as client:
                    for s in await price_sources.fetch_ppt_sets(client, language=lang):
                        available.append({**s, "language": lang})
            except Exception:
                logger.exception("Catalog: PPT set list failed for %s — "
                                 "showing stocked sets only", lang)
    # Tag every set with its era so the pickers can group them. Done here
    # rather than in catalog.py: it's presentation, and catalog.py stays
    # schema + queries. era_order lets the client sort groups newest-era-first
    # without duplicating ERA_ORDER in JavaScript.
    card_eras.annotate(data["sets"], name_key="set_name")
    card_eras.annotate(available, name_key="name")
    data["available_sets"] = available
    data["era_order"] = [key for key, _ in card_eras.ERA_ORDER]
    data["era_labels"] = dict(card_eras.ERA_ORDER)
    data["language"] = language
    data["can_stock"] = price_sources.pokemonpricetracker_available()
    # Lets the page show seeding progress instead of looking broken while the
    # startup backfill is still working through the newest sets.
    data["backfill"] = dict(_catalog_backfill_state(request.app))
    data["backfill"]["window"] = CATALOG_BACKFILL_SETS
    return JSONResponse(data, headers={"Cache-Control": "no-store"})


@app.post("/api/catalog/stock")
@limiter.limit("20/hour")
async def api_catalog_stock(request: Request, user=Depends(require_admin)):
    """Admin: pull a set into the catalog cache.

    Admin-only because it spends PokemonPriceTracker credits (1 per card, so a
    large set is ~400), and the budget is shared with the grading calculator.
    """
    body = await request.json()
    set_id = str(body.get("set_id") or "").strip()
    if not set_id or len(set_id) > 120:
        raise HTTPException(status_code=400, detail="A set is required")
    language = price_sources.ppt_language(body.get("language"))
    try:
        stats = await _catalog_stock_set(request.app.state.db, set_id, language)
    except HTTPException:
        raise
    except Exception:
        logger.exception("Catalog stock failed for %r", set_id)
        raise HTTPException(status_code=502, detail="Couldn't stock that set")
    if not stats["cards"]:
        if stats.get("status") == "empty":
            raise HTTPException(
                status_code=404,
                detail=f"PokemonPriceTracker has no cards for {set_id} yet. Brand-new "
                       "sets often aren't published for a while — try again later.")
        if stats.get("status") == "rate_limited":
            raise HTTPException(
                status_code=429,
                detail="PokemonPriceTracker is rate-limiting us right now — "
                       "wait a bit and try again.")
        raise HTTPException(status_code=502,
                            detail=f"The request for {set_id} failed — see logs.")
    return JSONResponse({"set_id": set_id, "language": language, **stats},
                        headers={"Cache-Control": "no-store"})


@app.post("/api/catalog/refresh-cards")
@limiter.limit("30/hour")
async def api_catalog_refresh_cards(request: Request, user=Depends(get_current_user_or_guest)):
    """Refresh up to 10 specific cards' prices right now — open to Discord
    members and admins, but NOT the guest tier (guests get the catalog
    read-only, restricted to the newest few sets).

    Same 1-credit-per-card pinned lookup the nightly price sweep uses
    (price_sources.fetch_ppt_card_prices). For members, the cost-control
    isn't the Depends() gate — it's CATALOG_MANUAL_REFRESH_MIN_AGE_HOURS
    below: a card priced more recently than that can't be picked again, by
    anyone, so the total possible spend is capped by the size of the catalog
    rather than by how many people ask.
    """
    if user.get("guest"):
        raise HTTPException(status_code=403,
                            detail="Refreshing prices requires a Discord account — "
                                   "sign in to use this.")
    body = await request.json()
    raw_ids = body.get("ids") or []
    if not isinstance(raw_ids, list) or not raw_ids:
        raise HTTPException(status_code=400, detail="Pick at least one card")
    if len(raw_ids) > 10:
        raise HTTPException(status_code=400, detail="Refresh at most 10 cards at a time")
    try:
        ids = [int(i) for i in raw_ids]
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Invalid card id")

    if not price_sources.pokemonpricetracker_available():
        raise HTTPException(status_code=503,
                            detail="PokemonPriceTracker isn't configured, so cards can't be refreshed.")

    # A list: with both languages shown at once the selection can span them,
    # and scoping to one would report every row from the other as not_found.
    languages = _language_list(body.get("language"))
    pool = request.app.state.db
    rows = await catalog.get_cards_by_id(pool, CATALOG_GAME, languages, ids)
    found = {r["id"]: r for r in rows}
    min_age = timedelta(hours=CATALOG_MANUAL_REFRESH_MIN_AGE_HOURS)

    results = []
    async with httpx.AsyncClient(timeout=30.0) as client:
        for card_id in ids:
            row = found.get(card_id)
            if not row:
                results.append({"id": card_id, "status": "not_found"})
                continue
            if not row["tcgplayer_verified"] or not row["tcgplayer_id"]:
                # No safe pinned lookup available for this card (see
                # select_price_refresh_candidates) — it only picks up a fresh
                # price the next time its whole set is stocked or refreshed.
                results.append({"id": card_id, "status": "unverified", "name": row["name"]})
                continue
            priced_at = row["priced_at"]
            if priced_at is not None:
                # priced_at is stored tz-aware (TIMESTAMPTZ); compare in UTC.
                now = datetime.now(priced_at.tzinfo) if priced_at.tzinfo else datetime.utcnow()
                if now - priced_at < min_age:
                    # Never trust the client's checkbox-disabling alone — this
                    # is the actual enforcement, re-checked against the DB.
                    results.append({"id": card_id, "status": "too_recent", "name": row["name"]})
                    continue

            prices, status, _daily_remaining = await price_sources.fetch_ppt_card_prices(
                client, row["tcgplayer_id"])
            if status == "rate_limited":
                results.append({"id": card_id, "status": "rate_limited", "name": row["name"]})
                break
            if status == "error":
                results.append({"id": card_id, "status": "error", "name": row["name"]})
                continue

            raw_price = (prices or {}).get("market")
            if raw_price is None:
                raw_price = (prices or {}).get("low")
            await catalog.update_card_price(
                pool, card_id, raw_price, "pokemonpricetracker",
                printing_prices=(prices or {}).get("printing_prices"))
            results.append({
                "id": card_id, "status": status, "name": row["name"],
                "raw_price": raw_price,
                "priced_at": datetime.utcnow().isoformat() + "Z" if raw_price is not None else None,
            })

    return JSONResponse({"results": results}, headers={"Cache-Control": "no-store"})


@app.post("/api/catalog/backfill")
@limiter.limit("30/hour")
async def api_catalog_backfill(request: Request, user=Depends(require_admin)):
    """Admin: stock more sets by hand.

    mode='next' (default) takes the next N sets that aren't cached yet,
    walking steadily back through older sets on each press — one click, one
    batch, a person choosing to spend the credits. mode='window' re-runs the
    startup seed's newest-N pass instead. mode='refresh' re-fetches the next N
    ALREADY-cached sets, so ones cached before the PPT /cards pagination fix
    pick up cards past the old 200-per-set ceiling.

    Runs in the background and returns immediately; poll
    /api/catalog/facets for progress.
    """
    try:
        body = await request.json()
    except Exception:
        body = {}

    mode = str(body.get("mode") or "next").strip().lower()
    if mode not in ("next", "window", "refresh"):
        raise HTTPException(status_code=400, detail="mode must be 'next', 'window', or 'refresh'")

    limit = body.get("sets")
    default = (CATALOG_BACKFILL_SETS if mode == "window"
               else CATALOG_REFRESH_BATCH_SETS if mode == "refresh"
               else CATALOG_NEXT_BATCH_SETS)
    try:
        limit = default if limit is None else int(limit)
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="'sets' must be a number")
    # Bounded so a typo can't queue the entire ~180-set catalog in one press.
    limit = max(0, min(limit, 50))

    # Bulk stocking is per-language: "the next 10 unstocked sets" means the
    # next 10 in ONE language, since a set id's English and Japanese
    # printings are independent rows.
    language = price_sources.ppt_language(body.get("language"))

    st = _catalog_backfill_state(request.app)
    if st["running"]:
        raise HTTPException(status_code=409, detail="A backfill is already running.")
    asyncio.create_task(_run_catalog_backfill(request.app, limit=limit, mode=mode,
                                              language=language))
    return JSONResponse({"started": True, "sets": limit, "mode": mode,
                         "language": language},
                        headers={"Cache-Control": "no-store"})


@app.post("/api/catalog/riftbound/sync")
@limiter.limit("10/hour")
async def api_catalog_riftbound_sync(request: Request, user=Depends(require_admin)):
    """Admin: re-fetch every Riftbound set and sealed product now, rather than
    waiting for the daily pass. ~95 API requests, so admin-only and limited.
    Runs in the background; poll /api/catalog/facets?game=riftbound."""
    if not riftbound.available():
        raise HTTPException(status_code=503,
                            detail="The Riftbound price API isn't configured.")
    if _riftbound_sync_state(request.app)["running"]:
        raise HTTPException(status_code=409, detail="A Riftbound update is already running.")
    asyncio.create_task(_run_riftbound_sync(request.app, force=True))
    return JSONResponse({"started": True}, headers={"Cache-Control": "no-store"})


@app.post("/api/catalog/one-piece/sync")
@limiter.limit("10/hour")
async def api_catalog_one_piece_sync(request: Request, user=Depends(require_admin)):
    """Admin: fetch every One Piece set's cards now, rather than waiting for
    the weekly pass. Roughly one API request per set (about 60), spent from a
    shared 2,000-a-day allowance, so admin-only and limited. The card list
    itself is still only re-fetched once its 7-day cache runs out. Runs in
    the background; poll /api/catalog/facets?game=one_piece."""
    if not optcg.available():
        raise HTTPException(status_code=503,
                            detail="The One Piece price service isn't configured.")
    if _one_piece_sync_state(request.app)["running"]:
        raise HTTPException(status_code=409, detail="A One Piece update is already running.")
    asyncio.create_task(_run_one_piece_sync(request.app, force=True))
    return JSONResponse({"started": True}, headers={"Cache-Control": "no-store"})


@app.post("/api/catalog/lorcana/sync")
@limiter.limit("10/hour")
async def api_catalog_lorcana_sync(request: Request, user=Depends(require_admin)):
    """Admin: check for new Lorcana sets now, rather than waiting for the
    daily pass. Re-reads the set list and fetches any set not fetched in the
    last day (one request each); sets fetched more recently are left alone,
    because Lorcast asks for a day between fetches. Runs in the background;
    poll /api/catalog/facets?game=lorcana."""
    if not lorcana.available():
        raise HTTPException(status_code=503, detail="Lorcana updates are switched off.")
    if _lorcana_sync_state(request.app)["running"]:
        raise HTTPException(status_code=409, detail="A Lorcana update is already running.")
    asyncio.create_task(_run_lorcana_sync(request.app, force=True))
    return JSONResponse({"started": True}, headers={"Cache-Control": "no-store"})


@app.post("/api/catalog/gundam/sync")
@limiter.limit("10/hour")
async def api_catalog_gundam_sync(request: Request, user=Depends(require_admin)):
    """Admin: check for new Gundam sets and prices now, rather than waiting
    for the next scheduled check. It follows the same rules as the scheduled
    run — sets fetched in the last day are left alone, and nothing is fetched
    if the price service hasn't published anything new. Runs in the
    background; poll /api/catalog/facets?game=gundam."""
    if not gundam.available():
        raise HTTPException(status_code=503, detail="Gundam updates are switched off.")
    if _gundam_sync_state(request.app)["running"]:
        raise HTTPException(status_code=409, detail="A Gundam update is already running.")
    asyncio.create_task(_run_gundam_sync(request.app))
    return JSONResponse({"started": True}, headers={"Cache-Control": "no-store"})


# ---- Monitor alert preferences ----
# Members pick which products should ping them when Zephyr posts a restock.
# This app only writes the rows; the bot that reads them and sends the pings
# is a separate, not-yet-built feature (see monitor_alerts.py).
#
# Gated on get_current_user, which 403s role-less "sample" sessions: an alert
# targets a Discord user id in a premium monitor channel, so one saved by an
# account without the role could never fire. Better to keep the page behind
# the same door as the thing it controls than to store rows that quietly do
# nothing.

def _alert_json(row: dict) -> dict:
    return {
        "id": row["id"],
        "keyword": row["keyword"],
        "match_all": row["match_all"],
        # "...but not if the name contains" (monitor_alerts.parse_excludes).
        "exclude_keywords": list(row.get("exclude_keywords") or []),
        # Snowflakes as strings: a channel id is larger than JavaScript's
        # safe integer range, and the browser only ever echoes it back.
        "channel_ids": [str(c) for c in (row["channel_ids"] or [])],
        "max_price_usd": _portfolio_json(row["max_price_usd"]),
        "delivery": row["delivery"],
        "enabled": row["enabled"],
        "created_at": row["created_at"].isoformat() if row["created_at"] else None,
        "last_matched_at": (row["last_matched_at"].isoformat()
                            if row["last_matched_at"] else None),
    }


@app.get("/monitor-alerts-setup", response_class=HTMLResponse)
async def monitor_alerts_page(request: Request):
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(
            request, title="Restock Alerts — Nexus Card Co",
            description="Choose exactly which products ping you when a restock "
                        "posts — by set, by single card, or by your own keyword.")
    if is_demo(request):
        return RedirectResponse("/sample")
    if not await terms_current(request, user):
        return RedirectResponse("/terms")
    return templates.TemplateResponse(request, "monitor_alerts.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": int(user["id"]) in ADMIN_USER_IDS,
        "is_mod": request.session.get("mod", False),
    })


@app.get("/api/monitor-alerts")
async def api_monitor_alerts_list(request: Request,
                                  user=Depends(get_current_user)):
    """This member's alerts, plus the options the form offers.

    Options ride along with the list rather than sitting on their own
    endpoint: the page can't render a single channel without them, so a
    second round-trip would only add a way for the two to disagree.
    """
    pool = request.app.state.db
    rows = await monitor_alerts.list_alerts(pool, int(user["id"]))
    return JSONResponse({
        "alerts": [_alert_json(r) for r in rows],
        "channels": [{"id": str(c["id"]), "name": c["name"]}
                     for c in monitor_alerts.monitor_channels()],
        "delivery_default": monitor_alerts.DEFAULT_DELIVERY,
        "default_max_price": str(monitor_alerts.DEFAULT_MAX_PRICE_USD),
    }, headers={"Cache-Control": "no-store"})


@app.post("/api/monitor-alerts")
@limiter.limit("60/hour")
async def api_monitor_alerts_add(request: Request,
                                 user=Depends(get_current_user)):
    """Add one alert. Refuses an exact duplicate."""
    body = await request.json()
    pool = request.app.state.db
    allowed_channels = {c["id"] for c in monitor_alerts.monitor_channels()}
    cleaned, error = monitor_alerts.validate(body, allowed_channels)
    if error:
        raise HTTPException(status_code=400, detail=error)
    row, error = await monitor_alerts.add_alert(pool, int(user["id"]), cleaned)
    if error:
        raise HTTPException(status_code=409, detail=error)
    logger.info("Monitor alert added by %s: %r", user["id"], cleaned["keyword"][:60])
    return JSONResponse({"alert": _alert_json(row)},
                        headers={"Cache-Control": "no-store"})


@app.post("/api/monitor-alerts/{alert_id}/delete")
@limiter.limit("120/hour")
async def api_monitor_alerts_delete(request: Request, alert_id: int,
                                    user=Depends(get_current_user)):
    removed = await monitor_alerts.delete_alert(
        request.app.state.db, int(user["id"]), alert_id)
    if not removed:
        raise HTTPException(status_code=404, detail="That alert is already gone.")
    return JSONResponse({"ok": True}, headers={"Cache-Control": "no-store"})


@app.post("/api/monitor-alerts/{alert_id}/toggle")
@limiter.limit("120/hour")
async def api_monitor_alerts_toggle(request: Request, alert_id: int,
                                    user=Depends(get_current_user)):
    """Pause or resume an alert without losing what it was set to."""
    body = await request.json()
    enabled = body.get("enabled", True)
    if not isinstance(enabled, bool):
        raise HTTPException(status_code=400, detail="Choose whether the alert is on or off.")
    row = await monitor_alerts.set_enabled(
        request.app.state.db, int(user["id"]), alert_id, enabled)
    if row is None:
        raise HTTPException(status_code=404, detail="That alert is already gone.")
    return JSONResponse({"alert": _alert_json(row)},
                        headers={"Cache-Control": "no-store"})


# ---- Auto-delete rules (server mods) ----
# Mods manage the For Sale forum's auto-delete rules here. The rules live in
# forum_auto_delete_rules, a table ava_bot owns and enforces — this app only
# writes rows (see auto_delete_rules.py). Nothing here creates the table.
#
# Gated on require_server_mod, the same door as Tracker Management: admins and
# MOD_ROLE_IDS holders, not the wider all_mods group. A rule silently deletes
# members' listings, so it belongs behind the narrower of the two mod gates.

_RULES_UNAVAILABLE = ("The rules list isn't available yet — the bot creates it "
                      "the next time it restarts. Try again after that.")


async def _read_rule_body(request: Request):
    try:
        return await request.json()
    except ValueError:
        raise HTTPException(status_code=400, detail="That request didn't look right.")


@app.get("/auto-delete-rules", response_class=HTMLResponse)
async def auto_delete_rules_page(request: Request):
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(request)
    if not await terms_current(request, user):
        return RedirectResponse("/terms")
    require_server_mod(request)
    return templates.TemplateResponse(request, "auto_delete_rules.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": int(user["id"]) in ADMIN_USER_IDS,
        "is_mod": request.session.get("mod", False),
    })


@app.get("/api/auto-delete-rules")
async def api_auto_delete_rules_list(request: Request,
                                     user=Depends(require_server_mod)):
    """Every rule, plus the tag names the form offers. Tags ride along with
    the list for the same reason the alert channels do: the form can't render
    without them, and a second round-trip is one more way to disagree."""
    try:
        rules = await auto_delete_rules.list_rules(request.app.state.db)
    except auto_delete_rules.RulesUnavailable:
        raise HTTPException(status_code=503, detail=_RULES_UNAVAILABLE)
    return JSONResponse({
        "rules": rules,
        "tags": auto_delete_rules.for_sale_tags(),
        "now": datetime.now(ZoneInfo("UTC")).isoformat(),
    }, headers={"Cache-Control": "no-store"})


@app.post("/api/auto-delete-rules")
@limiter.limit("60/hour")
async def api_auto_delete_rules_add(request: Request,
                                    user=Depends(require_server_mod)):
    body = await _read_rule_body(request)
    cleaned, error = auto_delete_rules.validate(
        body, auto_delete_rules.for_sale_tags())
    if error:
        raise HTTPException(status_code=400, detail=error)
    try:
        rule = await auto_delete_rules.create_rule(
            request.app.state.db, int(user["id"]), cleaned)
    except auto_delete_rules.RulesUnavailable:
        raise HTTPException(status_code=503, detail=_RULES_UNAVAILABLE)
    logger.info("Auto-delete rule %s created by %s", rule["id"], user["id"])
    return JSONResponse({"rule": rule}, headers={"Cache-Control": "no-store"})


@app.post("/api/auto-delete-rules/{rule_id}")
@limiter.limit("120/hour")
async def api_auto_delete_rules_update(request: Request, rule_id: int,
                                       user=Depends(require_server_mod)):
    body = await _read_rule_body(request)
    cleaned, error = auto_delete_rules.validate(
        body, auto_delete_rules.for_sale_tags())
    if error:
        raise HTTPException(status_code=400, detail=error)
    try:
        rule = await auto_delete_rules.update_rule(
            request.app.state.db, rule_id, cleaned)
    except auto_delete_rules.RulesUnavailable:
        raise HTTPException(status_code=503, detail=_RULES_UNAVAILABLE)
    if rule is None:
        raise HTTPException(status_code=404, detail="That rule is already gone.")
    logger.info("Auto-delete rule %s edited by %s", rule_id, user["id"])
    return JSONResponse({"rule": rule}, headers={"Cache-Control": "no-store"})


@app.post("/api/auto-delete-rules/{rule_id}/end")
@limiter.limit("120/hour")
async def api_auto_delete_rules_end(request: Request, rule_id: int,
                                    user=Depends(require_server_mod)):
    """End a live rule right now, keeping it (and its history) in the list."""
    try:
        rule, error = await auto_delete_rules.end_rule_now(
            request.app.state.db, rule_id)
    except auto_delete_rules.RulesUnavailable:
        raise HTTPException(status_code=503, detail=_RULES_UNAVAILABLE)
    if error:
        raise HTTPException(status_code=409, detail=error)
    logger.info("Auto-delete rule %s ended by %s", rule_id, user["id"])
    return JSONResponse({"rule": rule}, headers={"Cache-Control": "no-store"})


@app.post("/api/auto-delete-rules/{rule_id}/delete")
@limiter.limit("120/hour")
async def api_auto_delete_rules_delete(request: Request, rule_id: int,
                                       user=Depends(require_server_mod)):
    try:
        removed = await auto_delete_rules.delete_rule(
            request.app.state.db, rule_id)
    except auto_delete_rules.RulesUnavailable:
        raise HTTPException(status_code=503, detail=_RULES_UNAVAILABLE)
    if not removed:
        raise HTTPException(status_code=404, detail="That rule is already gone.")
    logger.info("Auto-delete rule %s deleted by %s", rule_id, user["id"])
    return JSONResponse({"ok": True}, headers={"Cache-Control": "no-store"})
@app.post("/api/monitor-alerts/{alert_id}")
@limiter.limit("60/hour")
async def api_monitor_alerts_update(request: Request, alert_id: int,
                                    user=Depends(get_current_user)):
    """Update an alert's keyword, channels, and price cap."""
    body = await request.json()
    pool = request.app.state.db
    allowed_channels = {c["id"] for c in monitor_alerts.monitor_channels()}
    cleaned, error = monitor_alerts.validate(body, allowed_channels)
    if error:
        raise HTTPException(status_code=400, detail=error)
    row, error = await monitor_alerts.update_alert(
        pool, int(user["id"]), alert_id, cleaned)
    if error:
        raise HTTPException(status_code=409, detail=error)
    logger.info("Monitor alert updated by %s: %r", user["id"], cleaned["keyword"][:60])
    return JSONResponse({"alert": _alert_json(row)},
                        headers={"Cache-Control": "no-store"})


# ---- Analytics ----

@app.get("/analytics", response_class=HTMLResponse)
async def analytics_page(request: Request):
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(request)
    if not await terms_current(request, user):
        return RedirectResponse("/terms")
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    return templates.TemplateResponse(request, "analytics.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": True,
        "is_mod": request.session.get("mod", False),
    })

@app.get("/api/analytics")
async def get_analytics(
    request: Request,
    days: int = 7,
    user=Depends(get_current_user)
):
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")

    if days not in (7, 30, 60, 90):
        days = 7

    eastern = ZoneInfo("America/New_York")
    now = datetime.now(eastern)
    since = now - timedelta(days=days)

    async with request.app.state.db.acquire() as conn:

        # Active informants filter
        informant_rows = await conn.fetch("SELECT user_id FROM active_informants")
        informant_ids = {int(r["user_id"]) for r in informant_rows}

        # Restock events
        restock_rows = await conn.fetch(
            """
            SELECT
                user_id,
                store_name,
                location,
                date AT TIME ZONE 'America/New_York' AS local_date,
                CASE WHEN store_name IN ('Costco', 'Sams Club') THEN 0.5 ELSE 1.0 END AS pts
            FROM restock_reports
            WHERE date >= $1
              AND channel_name NOT IN (
                  'online-restock-information',
                  'retailers-online-restocks',
                  'other-online-restocks',
                  'pokemon-center-drops'
              )
            ORDER BY date ASC
            """,
            since
        )

        # Empty ping events
        empty_rows = await conn.fetch(
            """
            SELECT
                user_id,
                location,
                timestamp AT TIME ZONE 'America/New_York' AS local_date,
                EXTRACT(DOW FROM timestamp AT TIME ZONE 'America/New_York') AS dow
            FROM command_logs
            WHERE command_used = 'empty'
              AND timestamp >= $1
            ORDER BY timestamp ASC
            """,
            since
        )

        # Plus one events
        plusone_rows = await conn.fetch(
            """
            SELECT
                receiver_id AS user_id,
                timestamp AT TIME ZONE 'America/New_York' AS local_date,
                value AS pts
            FROM plusones
            WHERE timestamp >= $1
            ORDER BY timestamp ASC
            """,
            since
        )

        # Username lookup — most recent username per user
        user_name_rows = await conn.fetch(
            """
            SELECT DISTINCT ON (user_id) user_id, username
            FROM dashboard_sessions
            ORDER BY user_id, logged_in_at DESC
            """
        )

    username_map = {int(r["user_id"]): r["username"] for r in user_name_rows}

    # Build date range list
    date_list = []
    d = since.date()
    while d <= now.date():
        date_list.append(d.isoformat())
        d += timedelta(days=1)

    # Collect all user_ids across all events, normalized to int
    all_user_ids = set()
    for r in restock_rows:
        all_user_ids.add(int(r["user_id"]))
    for r in empty_rows:
        all_user_ids.add(int(r["user_id"]))
    for r in plusone_rows:
        all_user_ids.add(int(r["user_id"]))

    # Filter to only active informants
    all_user_ids = all_user_ids & informant_ids

    # Build per-user per-day data
    user_daily = {
        uid: {d: {"restock_pts": 0.0, "empty_pts": 0.0, "plusone_pts": 0.0, "total": 0.0}
              for d in date_list}
        for uid in all_user_ids
    }

    user_activity = defaultdict(list)

    # Process restocks
    for r in restock_rows:
        uid = int(r["user_id"])
        if uid not in all_user_ids:
            continue
        date_str = r["local_date"].date().isoformat()
        pts = float(r["pts"])
        if uid in user_daily and date_str in user_daily[uid]:
            user_daily[uid][date_str]["restock_pts"] += pts
            user_daily[uid][date_str]["total"] += pts
        user_activity[uid].append({
            "date": date_str,
            "type": "Restock",
            "store": r["store_name"],
            "location": r["location"],
            "points": pts,
            "flagged": False,
            "flag_reasons": [],
        })

    # Process empty pings
    for r in empty_rows:
        uid = int(r["user_id"])
        if uid not in all_user_ids:
            continue
        date_str = r["local_date"].date().isoformat()
        dow = int(r["dow"])  # 0=Sun, 6=Sat
        is_weekend = dow in (0, 6)
        pts = 0.05 if is_weekend else 0.1
        if uid in user_daily and date_str in user_daily[uid]:
            user_daily[uid][date_str]["empty_pts"] += pts
            user_daily[uid][date_str]["total"] += pts
        loc_parts = r["location"].split("|") if r["location"] else ["", ""]
        user_activity[uid].append({
            "date": date_str,
            "type": "Empty" + (" (wknd)" if is_weekend else ""),
            "store": loc_parts[1] if len(loc_parts) > 1 else "",
            "location": loc_parts[0] if loc_parts else "",
            "points": pts,
            "flagged": False,
            "flag_reasons": [],
        })

    # Process plusones
    for r in plusone_rows:
        uid = int(r["user_id"])
        if uid not in all_user_ids:
            continue
        date_str = r["local_date"].date().isoformat()
        pts = float(r["pts"])
        if uid in user_daily and date_str in user_daily[uid]:
            user_daily[uid][date_str]["plusone_pts"] += pts
            user_daily[uid][date_str]["total"] += pts
        user_activity[uid].append({
            "date": date_str,
            "type": "+1",
            "store": "",
            "location": "",
            "points": pts,
            "flagged": False,
            "flag_reasons": [],
        })

    # Anomaly detection
    def detect_flags(uid, daily, activity):
        daily_totals = [v["total"] for v in daily.values() if v["total"] > 0]
        avg = sum(daily_totals) / len(daily_totals) if daily_totals else 0
        spike_days = sum(1 for v in daily.values() if v["total"] >= max(avg * 3, 1.0))
        restock_count = sum(1 for a in activity if a["type"] == "Restock")
        empty_count = sum(1 for a in activity if a["type"].startswith("Empty"))
        empty_ratio = (empty_count / restock_count) if restock_count > 0 else (empty_count if empty_count > 0 else 0)
        loc_counts = defaultdict(int)
        for a in activity:
            if a["type"].startswith("Empty") and a["location"]:
                loc_counts[a["location"]] += 1
        repeat_max = max(loc_counts.values()) if loc_counts else 0
        weekend_empty = sum(1 for a in activity if a["type"] == "Empty (wknd)")
        weekend_pct = (weekend_empty / empty_count * 100) if empty_count > 0 else 0

        flags = {
            "spike": spike_days > 0,
            "ratio": empty_ratio > 5,
            "repeat": repeat_max >= 5,
            "weekend": weekend_pct >= 60,
            "spike_days": spike_days,
            "empty_ratio": empty_ratio,
            "repeat_max": repeat_max,
            "weekend_pct": weekend_pct,
        }

        spike_threshold = max(avg * 3, 1.0)
        daily_running = defaultdict(float)
        for a in activity:
            daily_running[a["date"]] += a["points"]
        for a in activity:
            reasons = []
            if daily_running[a["date"]] >= spike_threshold and a["type"] != "+1":
                reasons.append("spike day")
            if a["type"].startswith("Empty") and empty_ratio > 5:
                reasons.append("high ratio")
            if a["type"].startswith("Empty") and loc_counts.get(a["location"], 0) >= 5:
                reasons.append("repeat loc")
            if reasons:
                a["flagged"] = True
                a["flag_reasons"] = reasons

        return flags

    # Assemble response
    users_out = []
    for uid in all_user_ids:
        daily = user_daily[uid]
        activity = sorted(user_activity[uid], key=lambda x: x["date"], reverse=True)
        flags = detect_flags(uid, daily, activity)
        total_pts = sum(v["total"] for v in daily.values())
        users_out.append({
            "user_id": str(uid),
            "username": username_map.get(uid, f"User {uid}"),
            "total_pts": total_pts,
            "daily": daily,
            "flags": flags,
            "activity": activity,
        })

    users_out.sort(key=lambda x: x["total_pts"], reverse=True)

    return JSONResponse({
        "dates": date_list,
        "users": users_out,
    })

# ---- Store Status ----

@app.get("/status", response_class=HTMLResponse)
async def status_page(request: Request):
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(
            request, title="Store Status — Nexus Card Co",
            description="Live restock status for tracked stores in the DMV. "
                        "Sign in with Discord to view it.")
    limited = allowed_regions(request)
    if limited is not None and not limited:
        return RedirectResponse("/sample-status")
    if not await terms_current(request, user):
        return RedirectResponse("/terms")
    is_admin = int(user["id"]) in ADMIN_USER_IDS
    return templates.TemplateResponse(request, "status.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": is_admin,
        "is_mod": request.session.get("mod", False),
        "region_limited": limited is not None,
    })

@app.get("/api/status")
async def get_status(request: Request, user=Depends(get_dashboard_user)):
    limited = allowed_regions(request)
    async with request.app.state.db.acquire() as conn:
        # A regional viewer only sees stores that resolve to a location in
        # their regions; a member's query is unchanged.
        if limited is None:
            region_join, region_filter, args = "", "", ()
        else:
            region_join = _cmdlog_locations_join_strict(await _location_ids_ready(conn))
            region_filter = "AND l.state = ANY($1::text[])"
            args = (sorted(limited),)
        rows = await conn.fetch(
            """
            SELECT DISTINCT ON (cl.location)
                SPLIT_PART(cl.location, '|', 1) AS city,
                SPLIT_PART(cl.location, '|', 2) AS store,
                cl.command_used,
                cl.timestamp AT TIME ZONE 'America/New_York' AS local_time,
                COALESCE(u.username, ds.username) AS username
            FROM command_logs cl
            """ + region_join + """
            LEFT JOIN users u ON u.user_id = cl.user_id
            LEFT JOIN LATERAL (
                SELECT username FROM dashboard_sessions
                WHERE user_id = cl.user_id
                ORDER BY logged_in_at DESC
                LIMIT 1
            ) ds ON true
            WHERE cl.location IS NOT NULL
              AND cl.location LIKE '%|%'
              AND cl.command_used IN ('empty', 'remain', 'restock', 'hope')
              """ + region_filter + """
            ORDER BY cl.location, cl.timestamp DESC
            """,
            *args
        )
    return JSONResponse([
        {
            "city":     r["city"],
            "store":    r["store"],
            "status":   r["command_used"],
            "time":     r["local_time"].isoformat(),
            "username": r["username"] or "Unknown",
        }
        for r in rows
    ], headers={"Cache-Control": "no-store"})

# ---- Contributors ----

@app.get("/contributors", response_class=HTMLResponse)
async def contributors_page(request: Request):
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(request)
    if not await terms_current(request, user):
        return RedirectResponse("/terms")
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    return templates.TemplateResponse(request, "contributors.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": True,
        "is_mod": request.session.get("mod", False),
    })

def _contributors_period_since(period: str):
    """'month' = calendar month-to-date (America/New_York); '3months' (default)
    = trailing 90 days from now. Replaces the old recency-decayed scoring,
    which silently EXCLUDED the current in-progress month (it anchored its
    30/60/90-day tiers to the start of the current month, not to now)."""
    eastern = ZoneInfo("America/New_York")
    now = datetime.now(eastern)
    if period == "month":
        return now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    return now - timedelta(days=90)

@app.get("/api/contributors/points")
async def get_contributor_points(request: Request, period: str = "3months",
                                 user=Depends(get_current_user)):
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    if period not in ("month", "3months"):
        period = "3months"
    since = _contributors_period_since(period)

    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(
            """
            WITH restock_points AS (
                SELECT user_id,
                    SUM(CASE WHEN store_name IN ('Target','Walmart','5 Below','Barnes and Noble','Best Buy') THEN 1 ELSE 0.5 END) AS restock_pts,
                    COUNT(*) AS restock_count
                FROM restock_reports
                WHERE date >= $1
                  AND channel_name NOT IN ('online-restock-information','retailers-online-restocks','other-online-restocks','pokemon-center-drops')
                GROUP BY user_id
            ),
            empty_points AS (
                SELECT user_id,
                    SUM(CASE WHEN EXTRACT(DOW FROM timestamp AT TIME ZONE 'America/New_York') IN (0,6) THEN 0.05 ELSE 0.1 END) AS empty_pts,
                    COUNT(*) AS empty_count
                FROM command_logs
                WHERE command_used = 'empty'
                  AND timestamp >= $1
                  AND location NOT LIKE '%|Costco'
                  AND location NOT LIKE '%|Sam''s Club'
                  AND location NOT LIKE '%|CVS'
                  AND location NOT LIKE '%|Walgreens'
                GROUP BY user_id
            ),
            plusone_points AS (
                SELECT receiver_id AS user_id, COALESCE(SUM(value), 0) AS plusone_pts
                FROM plusones WHERE timestamp >= $1 GROUP BY receiver_id
            ),
            manual_points_cte AS (
                SELECT receiver_id AS user_id, COALESCE(SUM(value), 0) AS manual_pts
                FROM manual_points WHERE timestamp >= $1 GROUP BY receiver_id
            ),
            hope_points AS (
                SELECT user_id, COALESCE(SUM(value), 0) AS hope_pts
                FROM hope_contributions WHERE timestamp >= $1 GROUP BY user_id
            ),
            combined AS (
                SELECT
                    COALESCE(r.user_id, e.user_id, p.user_id, m.user_id, h.user_id) AS user_id,
                    COALESCE(r.restock_pts, 0) AS restock_pts,
                    COALESCE(r.restock_count, 0) AS restock_count,
                    COALESCE(e.empty_pts, 0) AS empty_pts,
                    COALESCE(e.empty_count, 0) AS empty_count,
                    COALESCE(p.plusone_pts, 0) AS plusone_pts,
                    COALESCE(m.manual_pts, 0) AS manual_pts,
                    COALESCE(h.hope_pts, 0) AS hope_pts,
                    COALESCE(r.restock_pts, 0) + COALESCE(e.empty_pts, 0) + COALESCE(p.plusone_pts, 0)
                        + COALESCE(m.manual_pts, 0) + COALESCE(h.hope_pts, 0) AS total_points
                FROM restock_points r
                FULL OUTER JOIN empty_points e ON r.user_id = e.user_id
                FULL OUTER JOIN plusone_points p ON COALESCE(r.user_id, e.user_id) = p.user_id
                FULL OUTER JOIN manual_points_cte m ON COALESCE(r.user_id, e.user_id, p.user_id) = m.user_id
                FULL OUTER JOIN hope_points h ON COALESCE(r.user_id, e.user_id, p.user_id, m.user_id) = h.user_id
            )
            SELECT c.*, COALESCE(u.username, ds.username) AS username
            FROM combined c
            LEFT JOIN users u ON u.user_id = c.user_id
            LEFT JOIN LATERAL (
                SELECT username FROM dashboard_sessions
                WHERE user_id = c.user_id ORDER BY logged_in_at DESC LIMIT 1
            ) ds ON true
            ORDER BY total_points DESC
            LIMIT 300
            """,
            since
        )

    return JSONResponse({
        "period": period,
        "since": since.isoformat(),
        "rows": [
            {
                "user_id": str(r["user_id"]),
                "username": r["username"] or f"User {r['user_id']}",
                "restock_pts": round(float(r["restock_pts"]), 2),
                "restock_count": int(r["restock_count"]),
                "empty_pts": round(float(r["empty_pts"]), 2),
                "empty_count": int(r["empty_count"]),
                "plusone_pts": round(float(r["plusone_pts"]), 2),
                "manual_pts": round(float(r["manual_pts"]), 2),
                "hope_pts": round(float(r["hope_pts"]), 2),
                "total_points": round(float(r["total_points"]), 2),
            }
            for r in rows
        ],
    }, headers={"Cache-Control": "no-store"})

@app.get("/api/contributors/invites")
async def get_contributor_invites(request: Request, period: str = "3months",
                                  user=Depends(get_current_user)):
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    if period not in ("month", "3months"):
        period = "3months"
    since = _contributors_period_since(period)

    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(
            """
            WITH agg AS (
                SELECT inviter_id,
                    COUNT(*) FILTER (WHERE joined_at >= $1) AS invites_period,
                    COUNT(*) AS invites_alltime,
                    MAX(joined_at) AS last_invite_at
                FROM member_joins
                WHERE inviter_id IS NOT NULL AND inviter_id != 0
                GROUP BY inviter_id
            ),
            names AS (
                SELECT DISTINCT ON (inviter_id) inviter_id, inviter_name
                FROM member_joins
                WHERE inviter_id IS NOT NULL AND inviter_id != 0
                ORDER BY inviter_id, joined_at DESC
            )
            SELECT a.inviter_id, COALESCE(n.inviter_name, 'User ' || a.inviter_id) AS inviter_name,
                   a.invites_period, a.invites_alltime, a.last_invite_at
            FROM agg a
            LEFT JOIN names n ON n.inviter_id = a.inviter_id
            ORDER BY a.invites_period DESC, a.invites_alltime DESC
            LIMIT 300
            """,
            since
        )

    return JSONResponse({
        "period": period,
        "since": since.isoformat(),
        "rows": [
            {
                "user_id": str(r["inviter_id"]),
                "username": r["inviter_name"] or f"User {r['inviter_id']}",
                "invites_period": int(r["invites_period"]),
                "invites_alltime": int(r["invites_alltime"]),
                "last_invite_at": r["last_invite_at"].isoformat() if r["last_invite_at"] else None,
            }
            for r in rows
        ],
    }, headers={"Cache-Control": "no-store"})

@app.get("/api/contributors/regions")
async def get_contributor_regions(request: Request, region: str, period: str = "3months",
                                  user=Depends(get_current_user)):
    """Top contributors for callouts/restocks of stores located in ONE
    region — a user asked to pick a region and see who's active there,
    not a per-region rollup."""
    if int(user["id"]) not in ADMIN_USER_IDS:
        raise HTTPException(status_code=403, detail="Not authorized")
    if region not in VALID_REGIONS:
        raise HTTPException(status_code=400, detail="Invalid region")
    if period not in ("month", "3months"):
        period = "3months"
    since = _contributors_period_since(period)

    async with request.app.state.db.acquire() as conn:
        ids_ready = await _location_ids_ready(conn)
        rows = await conn.fetch(
            """
            WITH restock_pts_cte AS (
                SELECT rr.user_id,
                    SUM(CASE WHEN rr.store_name IN ('Target','Walmart','5 Below','Barnes and Noble','Best Buy') THEN 1 ELSE 0.5 END) AS restock_pts,
                    COUNT(*) AS restock_count
                FROM restock_reports rr
                """ + _restock_locations_join(ids_ready) + """
                WHERE rr.date >= $1
                  AND l.state = $2
                  AND rr.channel_name NOT IN ('online-restock-information','retailers-online-restocks','other-online-restocks','pokemon-center-drops')
                GROUP BY rr.user_id
            ),
            empty_pts_cte AS (
                SELECT cl.user_id,
                    SUM(CASE WHEN EXTRACT(DOW FROM cl.timestamp AT TIME ZONE 'America/New_York') IN (0,6) THEN 0.05 ELSE 0.1 END) AS empty_pts,
                    COUNT(*) AS empty_count
                FROM command_logs cl
                """ + _cmdlog_locations_join(ids_ready) + """
                WHERE cl.command_used = 'empty'
                  AND cl.timestamp >= $1
                  AND l.state = $2
                GROUP BY cl.user_id
            ),
            combined AS (
                SELECT
                    COALESCE(r.user_id, e.user_id) AS user_id,
                    COALESCE(r.restock_pts, 0) AS restock_pts,
                    COALESCE(r.restock_count, 0) AS restock_count,
                    COALESCE(e.empty_pts, 0) AS empty_pts,
                    COALESCE(e.empty_count, 0) AS empty_count,
                    COALESCE(r.restock_pts, 0) + COALESCE(e.empty_pts, 0) AS total_points
                FROM restock_pts_cte r
                FULL OUTER JOIN empty_pts_cte e ON r.user_id = e.user_id
            )
            SELECT c.*, COALESCE(u.username, ds.username) AS username
            FROM combined c
            LEFT JOIN users u ON u.user_id = c.user_id
            LEFT JOIN LATERAL (
                SELECT username FROM dashboard_sessions
                WHERE user_id = c.user_id ORDER BY logged_in_at DESC LIMIT 1
            ) ds ON true
            ORDER BY total_points DESC
            LIMIT 300
            """,
            since, region
        )

    return JSONResponse({
        "period": period,
        "since": since.isoformat(),
        "region": region,
        "region_label": STATE_LABELS.get(region, region),
        "rows": [
            {
                "user_id": str(r["user_id"]),
                "username": r["username"] or f"User {r['user_id']}",
                "restock_pts": round(float(r["restock_pts"]), 2),
                "restock_count": int(r["restock_count"]),
                "empty_pts": round(float(r["empty_pts"]), 2),
                "empty_count": int(r["empty_count"]),
                "total_points": round(float(r["total_points"]), 2),
            }
            for r in rows
        ],
    }, headers={"Cache-Control": "no-store"})

# ---- Map ----

@app.get("/map", response_class=HTMLResponse)
async def map_page(request: Request):
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(
            request, title="Store Map — Nexus Card Co",
            description="An interactive map of tracked stores across the DMV. "
                        "Sign in with Discord to view it.")
    limited = allowed_regions(request)
    if limited is not None and not limited:
        return RedirectResponse("/sample-map")
    if not await terms_current(request, user):
        return RedirectResponse("/terms")
    is_admin = int(user["id"]) in ADMIN_USER_IDS
    return templates.TemplateResponse(request, "map.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": is_admin,
        "is_mod": request.session.get("mod", False),
        "google_maps_api_key": GOOGLE_MAPS_API_KEY,
        "region_limited": limited is not None,
    })

def _may_view_invite_network(request: Request) -> bool:
    """Who may see the invite network: admins, the all_mods role-management
    group (ALL_MODS_ROLE_IDS), and regional mods (MOD_ROLE_IDS).

    Single source of truth for this answer — the page and its API both call
    it, so they cannot drift apart and leave the data reachable through the
    API after the page has been locked down (or vice versa)."""
    user = request.session.get("user")
    if not user:
        return False
    return (int(user["id"]) in ADMIN_USER_IDS
            or request.session.get("all_mods", False)
            or request.session.get("mod", False))


def require_all_mods(request: Request) -> dict:
    """Session gate for the invite-network API: admins, role managers, or
    regional mods. Deliberately does NOT require the premium member role — a
    role manager or mod without premium still gets in, but demo users do
    not (they never get a session["user"] with these flags set)."""
    user = request.session.get("user")
    if not user:
        raise HTTPException(status_code=401, detail="Not authenticated")
    if not _may_view_invite_network(request):
        raise HTTPException(status_code=403, detail="Not authorized")
    return user


@app.get("/invite-network", response_class=HTMLResponse)
async def invite_network_page(request: Request):
    user = request.session.get("user")
    if not user:
        return login_redirect_or_preview(request)
    if not await terms_current(request, user):
        return RedirectResponse("/terms")
    is_admin = int(user["id"]) in ADMIN_USER_IDS
    if not _may_view_invite_network(request):
        raise HTTPException(status_code=403, detail="Not authorized")
    return templates.TemplateResponse(request, "invite_network.html", {
        "request": request,
        "username": user["username"],
        "avatar": user.get("avatar"),
        "user_id": user["id"],
        "is_admin": is_admin,
        "is_mod": request.session.get("mod", False),
    })


@app.get("/api/invite-network")
async def get_invite_network(request: Request, user=Depends(require_all_mods)):
    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT user_id, username, joined_at, inviter_id, inviter_name
            FROM member_joins
            ORDER BY joined_at ASC
            """
        )

    # Count invites per inviter
    invite_counts: dict[str, int] = {}
    for row in rows:
        iid = str(row["inviter_id"]) if row["inviter_id"] else None
        if iid and iid != "0":
            invite_counts[iid] = invite_counts.get(iid, 0) + 1

    # Build username / joined maps
    username_map: dict[str, str] = {}
    joined_map: dict[str, str] = {}
    for row in rows:
        uid = str(row["user_id"])
        username_map[uid] = row["username"] or f"User {uid}"
        if row["joined_at"]:
            joined_map[uid] = row["joined_at"].isoformat()
        iid = str(row["inviter_id"]) if row["inviter_id"] else None
        if iid and iid != "0" and iid not in username_map:
            username_map[iid] = row["inviter_name"] or f"User {iid}"

    # Collect all unique node IDs (members + inviters without a member record)
    all_uids: list[str] = list(dict.fromkeys(
        [str(row["user_id"]) for row in rows]
        + [str(row["inviter_id"]) for row in rows if row["inviter_id"] and str(row["inviter_id"]) != "0"]
    ))

    # Phyllotaxis spiral layout
    GOLDEN_ANGLE = math.pi * (3.0 - math.sqrt(5.0))
    SCALE = 80

    def phyllotaxis(i: int) -> tuple[float, float]:
        r = SCALE * math.sqrt(i + 1)
        theta = i * GOLDEN_ANGLE
        return round(r * math.cos(theta), 2), round(r * math.sin(theta), 2)

    def node_color(invites: int) -> str:
        if invites >= 20:  return "#e74c3c"
        if invites >= 10:  return "#e67e22"
        if invites >= 5:   return "#f39c12"
        if invites >= 1:   return "#27ae60"
        return "#5865F2"

    nodes = []
    for i, uid in enumerate(all_uids):
        x, y = phyllotaxis(i)
        invites = invite_counts.get(uid, 0)
        nodes.append({
            "id":      uid,
            "label":   username_map.get(uid, f"User {uid}"),
            "uid":     uid,
            "invites": invites,
            "joined":  joined_map.get(uid),
            "color":   node_color(invites),
            "size":    max(8, min(30, 8 + invites * 1.5)),
            "x":       x,
            "y":       y,
        })

    # Build deduplicated directed edges
    edge_set: set[str] = set()
    edges = []
    for row in rows:
        uid = str(row["user_id"])
        iid = str(row["inviter_id"]) if row["inviter_id"] else None
        if iid and iid != "0" and uid != iid:
            key = f"{iid}->{uid}"
            if key not in edge_set:
                edge_set.add(key)
                edges.append({"id": key, "from": iid, "to": uid})

    return JSONResponse({"nodes": nodes, "edges": edges}, headers={"Cache-Control": "no-store"})


@app.post("/api/grading-calculator/scan")
@limiter.limit("10/minute")
async def api_grading_scan(request: Request, user=Depends(get_current_user_or_guest)):
    """Identify a card from a photo via Claude Vision and return exactly the
    JSON it produced (game/name/number/set + One Piece variant flags) — no
    per-game catalog lookup here. The client matches that JSON against the
    same PPT/catalog set-and-card lists the picker already uses, so a scan
    result and a manual pick go through identical matching logic.

    Guests get a metered daily allowance (per-IP AND a global daily ceiling —
    see _guest_scan_take) instead of the member's per-minute limit — this is
    the one call in Nexus Playground that spends real Claude API money per
    request, and a guest has no Discord identity to attribute abuse to. A
    scan-page-proof token (see make_scan_token) is also required for guests,
    so a script hitting this endpoint directly without ever rendering the
    page can't spend the quota at all.

    Request body size is enforced globally by ContentSizeLimitMiddleware, not
    here — a client-supplied Content-Length header was never authoritative.
    """
    body = await request.json()

    if user.get("guest"):
        if not verify_scan_token(body.get("scan_token")):
            raise HTTPException(status_code=403,
                                detail="Please reload the page and try again.")
        allowed, reason = _guest_scan_take(get_real_ip(request))
        if not allowed:
            if reason == "global":
                raise HTTPException(
                    status_code=429,
                    detail="Free guest scans are fully booked for today — try again "
                           "tomorrow, or sign in with Discord for unlimited use.")
            raise HTTPException(
                status_code=429,
                detail=f"Guests get {GUEST_SCAN_DAILY_LIMIT} free scans a day — "
                       "sign in with Discord for unlimited use.")

    image_data = body.get("image")
    if not image_data:
        raise HTTPException(status_code=400, detail="No image provided")

    if "," in image_data:
        header, image_data = image_data.split(",", 1)
        media_type = header.split(";")[0].split(":")[1] if ":" in header else "image/jpeg"
    else:
        media_type = "image/jpeg"

    if media_type not in ALLOWED_MEDIA_TYPES:
        raise HTTPException(status_code=400, detail="Unsupported image type")

    try:
        image_bytes = base64.b64decode(image_data)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid base64 image")

    if anthropic_client is None:
        raise HTTPException(status_code=500, detail="Anthropic API key not configured")

    try:
        parsed = await _claude_identify(anthropic_client, image_bytes, media_type)
    except json.JSONDecodeError:
        return JSONResponse({"error": "Could not read the card — try a clearer photo."}, status_code=422)
    except HTTPException:
        raise  # e.g. "Unsupported image type" from _compress_card_image
    except Exception:
        logger.exception("Claude API error during card scan")
        return JSONResponse({"error": "Failed to process image — please try again."}, status_code=500)

    # Only normalization applied: the raw game string maps to the grading
    # calculator's own game-select values ("one piece" -> "one_piece", via
    # games.py); every other field is passed through as Claude produced it.
    raw_game = (parsed.get("game") or "other").lower().strip()
    game = games.from_scan(raw_game) or raw_game
    card_name = parsed.get("name")
    card_number = parsed.get("number")
    is_sp = bool(parsed.get("is_sp", False))

    if card_number and re.match(r"^SP\s+", card_number, re.IGNORECASE):
        is_sp = True
        card_number = re.sub(r"^SP\s+", "", card_number, flags=re.IGNORECASE).strip()

    if not card_name:
        return JSONResponse({"error": "Could not identify a card name — try a clearer photo."}, status_code=422)

    return JSONResponse({
        "game": game,
        "name": card_name,
        "number": card_number,
        "set": parsed.get("set"),
        "is_sp": is_sp,
        "is_manga": bool(parsed.get("is_manga", False)),
        "is_alt_art": bool(parsed.get("is_alt_art", False)),
        "promo_stamp": parsed.get("promo_stamp") or None,
        # Guests only: what the page's scans-left meter should now read.
        **({"scans_left": _guest_scans_left(get_real_ip(request))} if user.get("guest") else {}),
    }, headers={"Cache-Control": "no-store"})


# ---- Data APIs ----

@app.get("/api/regions")
async def get_regions(
    request: Request,
    user=Depends(get_dashboard_user)
):
    limited = allowed_regions(request)
    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(
            "SELECT DISTINCT state FROM locations WHERE state IS NOT NULL ORDER BY state"
        )
    regions = []
    for r in rows:
        code = r["state"]
        if limited is not None and code not in limited:
            continue
        label = STATE_LABELS.get(code, code)
        regions.append({"code": code, "label": label})
    return JSONResponse(regions)

@app.get("/api/restock-forecasts")
async def get_restock_forecasts(request: Request, user=Depends(get_current_user)):
    """ava_bot's restock forecasts, for the Restocks page. Premium members and
    admins only: get_current_user turns away demo accounts and regional
    viewers (and the page doesn't render the section for them either).

    The bot works these out nightly and saves one row per store in
    `restock_forecasts` (bot-owned — see the data-system contract); the
    dashboard only reads them, so the numbers match the bot's Discord
    forecast. Until the bot has created the table, this answers with an empty
    list rather than an error."""
    async with request.app.state.db.acquire() as conn:
        if not await conn.fetchval("SELECT to_regclass('restock_forecasts') IS NOT NULL"):
            return JSONResponse({"ready": False, "forecasts": []},
                                headers={"Cache-Control": "no-store"})
        rows = await conn.fetch(
            """
            SELECT state, store_name, location, computed_at, n_restocks,
                   last_restock, per_day::text AS per_day
            FROM restock_forecasts
            ORDER BY state, store_name, location
            """
        )
    forecasts = []
    for r in rows:
        try:
            per_day = json.loads(r["per_day"])
        except (TypeError, ValueError):
            continue
        if not isinstance(per_day, list):
            continue
        forecasts.append({
            "region":     r["state"],
            "store":      r["store_name"],
            "location":   r["location"],
            "restocks":   r["n_restocks"],
            "last":       r["last_restock"].isoformat() if r["last_restock"] else None,
            "updated":    r["computed_at"].isoformat(),
            # Monday-first: {dow 0-6, pct 0-100, restocks, peak_block, peak_hour_range}
            "days": [{
                "dow":   d.get("dow"),
                "pct":   d.get("pct"),
                "block": d.get("peak_block"),
                "hours": d.get("peak_hour_range"),
            } for d in per_day if isinstance(d, dict)],
        })
    return JSONResponse({"ready": True, "forecasts": forecasts},
                        headers={"Cache-Control": "no-store"})

@app.get("/api/restocks")
async def get_restocks(
    days: int = 7,
    request: Request = None,
    user=Depends(get_dashboard_user)
):
    # Map slider positions to allowed day values
    _POSITION_DAYS = {1:7,2:14,3:21,4:28,5:35,6:42,7:49,8:56,9:91,10:120,11:150,12:180}
    is_admin = int(user["id"]) in ADMIN_USER_IDS
    max_position = 12 if is_admin else request.session.get("max_position", 1)
    max_days = _POSITION_DAYS.get(max_position, 7)
    # Silently clamp to the user's allowed max — no error, just cap it
    if days not in _POSITION_DAYS.values():
        days = 7
    days = min(days, max_days)

    eastern = ZoneInfo("America/New_York")
    now = datetime.now(eastern)
    since = now - timedelta(days=days)

    # This endpoint returns every region and the page filters by state, so a
    # regional viewer's rows are cut down HERE: only restocks matched to a
    # store in their regions (an unmatched one would otherwise default to VA).
    limited = allowed_regions(request)
    async with request.app.state.db.acquire() as conn:
        ids_ready = await _location_ids_ready(conn)
        if limited is None:
            join, region_filter, args = _restock_locations_join(ids_ready, "LEFT JOIN"), "", (since,)
        else:
            join = _restock_locations_join_strict(ids_ready)
            region_filter = "AND l.state = ANY($2::text[])"
            args = (since, sorted(limited))
        rows = await conn.fetch(
            """
            SELECT
                rr.location,
                rr.store_name,
                rr.channel_name,
                rr.date AT TIME ZONE 'America/New_York' AS local_date,
                l.state
            FROM restock_reports rr
            """ + join + """
            WHERE rr.date >= $1
            AND rr.non_tcg = FALSE
            AND (rr.channel_name IS NULL OR rr.channel_name NOT IN (
                'online-restock-information',
                'retailers-online-restocks',
                'other-online-restocks',
                'pokemon-center-drops'
            ))
            """ + region_filter + """
            ORDER BY rr.date ASC
            """,
            *args
        )

    def time_slot(dt):
        h = dt.hour
        if h < 12:
            return "Morning"
        elif h < 17:
            return "Afternoon"
        else:
            return "Evening"

    result = []
    for row in rows:
        local_dt = row["local_date"]
        result.append({
            "location": row["location"],
            "store":    row["store_name"],
            "region":   row["state"] or "VA",
            "date":     local_dt.strftime("%Y-%m-%d"),
            "datetime": local_dt.strftime("%b %d %I:%M %p"),
            "slot":     time_slot(local_dt),
            "via_hope": row["channel_name"] in ("hope-converted", "hope-converted-late"),
        })

    return JSONResponse(result, headers={"Cache-Control": "no-store"})

@app.get("/api/locations")
async def get_locations(
    request: Request,
    region: str = "VA",
    user=Depends(get_dashboard_user)
):
    if region not in VALID_REGIONS:
        raise HTTPException(status_code=400, detail="Invalid region")
    check_region(request, region)
    state = region

    async with request.app.state.db.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT location, store_type, location_link
            FROM locations
            WHERE state = $1
            ORDER BY store_type ASC, location ASC
            """,
            state
        )
    return JSONResponse([
        {
            "location": r["location"],
            "store":    r["store_type"],
            "link":     r["location_link"]
        }
        for r in rows
    ])

@app.get("/api/map")
async def get_map_data(
    request: Request,
    region: str = "VA",
    window: str = "day",
    user=Depends(get_dashboard_user)
):
    if region not in VALID_REGIONS:
        raise HTTPException(status_code=400, detail="Invalid region")
    check_region(request, region)
    if window not in ("day", "week"):
        window = "day"
    state = region

    eastern = ZoneInfo("America/New_York")
    now = datetime.now(eastern)

    if window == "week":
        since = (now - timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        since = now.replace(hour=0, minute=0, second=0, microsecond=0)

    def time_slot(dt):
        h = dt.hour
        if h < 12:   return "Morning"
        elif h < 17: return "Afternoon"
        else:        return "Evening"

    async with request.app.state.db.acquire() as conn:
        ids_ready = await _location_ids_ready(conn)
        locations = await conn.fetch(
            """
            SELECT location, store_type, location_link
            FROM locations
            WHERE state = $1
              AND location_link IS NOT NULL
              AND location_link <> ''
            ORDER BY store_type ASC, location ASC
            """,
            state
        )

        restocks = await conn.fetch(
            """
            SELECT
                -- The matched store's own name, so each restock lands on the
                -- right map pin even if the record's text differs from it.
                l.location   AS location,
                l.store_type AS store_name,
                rr.channel_name,
                rr.date AT TIME ZONE 'America/New_York' AS local_date
            FROM restock_reports rr
            """ + (_restock_locations_join(ids_ready) if allowed_regions(request) is None
                   else _restock_locations_join_strict(ids_ready)) + """
            WHERE l.state = $2
              AND rr.date >= $1
              AND (rr.channel_name IS NULL OR rr.channel_name NOT IN (
                  'online-restock-information',
                  'retailers-online-restocks',
                  'other-online-restocks',
                  'pokemon-center-drops'
              ))
            ORDER BY rr.date ASC
            """,
            since, state
        )

    restock_map: dict[str, list] = {}
    for r in restocks:
        key = f"{r['location']}||{r['store_name']}"
        local_dt = r["local_date"]
        if key not in restock_map:
            restock_map[key] = []
        restock_map[key].append({
            "datetime": local_dt.strftime("%b %d %I:%M %p"),
            "slot": time_slot(local_dt),
            "via_hope": r["channel_name"] in ("hope-converted", "hope-converted-late"),
        })

    result = []
    for loc in locations:
        lat, lng = _extract_latlng(loc["location_link"])
        if lat is None:
            continue
        key = f"{loc['location']}||{loc['store_type']}"
        result.append({
            "location": loc["location"],
            "store":    loc["store_type"],
            # Rendered as the panel's href: only web links, never javascript:.
            "link":     (loc["location_link"]
                         if loc["location_link"].lower().startswith(("https://", "http://"))
                         else None),
            "lat":      lat,
            "lng":      lng,
            "restocks": restock_map.get(key, []),
        })

    return JSONResponse(result, headers={"Cache-Control": "no-store"})

# ---- Preferences API ----

@app.get("/api/preferences")
async def get_preferences(
    request: Request,
    region: str = "VA",
    user=Depends(get_dashboard_user)
):
    if region not in VALID_REGIONS:
        raise HTTPException(status_code=400, detail="Invalid region")
    check_region(request, region)
    async with request.app.state.db.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT selected_locations FROM user_preferences
            WHERE user_id = $1 AND region = $2
            """,
            int(user["id"]), region
        )
    if row is None:
        return JSONResponse({"found": False, "selected": []})
    return JSONResponse({"found": True, "selected": list(row["selected_locations"])})

@app.post("/api/preferences")
async def save_preferences(
    request: Request,
    user=Depends(get_dashboard_user)
):
    body = await request.json()
    region = body.get("region", "VA")
    selected = body.get("selected", [])

    if region not in VALID_REGIONS:
        raise HTTPException(status_code=400, detail="Invalid region")
    check_region(request, region)
    if not isinstance(selected, list):
        raise HTTPException(status_code=400, detail="Invalid payload")
    if len(selected) > 500:
        raise HTTPException(status_code=400, detail="Too many selections")
    if any(not isinstance(s, str) or len(s) > 300 for s in selected):
        raise HTTPException(status_code=400, detail="Invalid selection item")

    async with request.app.state.db.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO user_preferences (user_id, region, selected_locations, updated_at)
            VALUES ($1, $2, $3, NOW())
            ON CONFLICT (user_id, region) DO UPDATE
            SET selected_locations = EXCLUDED.selected_locations,
                updated_at = NOW()
            """,
            int(user["id"]), region, selected
        )
    return JSONResponse({"ok": True})