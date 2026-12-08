"""
Watch2Night — backend proxy
Wraps Watchmode's search + streaming-availability data behind a simple
endpoint the frontend can call without exposing the Watchmode API key
in the browser.

Switched from TMDB to Watchmode because TMDB's free tier explicitly
excludes commercial use (including ad-supported apps) and requires a
$149/month commercial license. Watchmode's free tier (2,500 requests/
month, no card required) is built for exactly this use case.
"""

import os
import re
import json
import calendar
import datetime
import asyncio
import random
import time
import itertools
import logging
import threading
import gzip
import ipaddress
from urllib.parse import quote_plus
from collections import defaultdict
import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware
try:
    import maxminddb   # local IP -> country database (add "maxminddb" to requirements.txt)
except ImportError:     # keeps the server running if the package isn't installed yet
    maxminddb = None

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("watch2night")

app = FastAPI(title="Watch2Night API")

# ── Basic rate limiting ──
# In-memory per-IP counter — fine for a single Render instance (no separate
# workers, no external store needed). This isn't meant to stop a determined
# attacker, just to keep one bot or misbehaving client from silently burning
# through the whole month's Watchmode credit allowance in an afternoon.
RATE_LIMIT_WINDOW_SECONDS = 60
RATE_LIMIT_MAX_REQUESTS = 30  # generous for real browsing, tight for scripted hammering

_request_log = defaultdict(list)

class RateLimitMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        # Render sits behind a proxy — the real client IP is in X-Forwarded-For,
        # not request.client.host (which would just be the proxy's own IP).
        forwarded = request.headers.get("x-forwarded-for", "")
        client_ip = forwarded.split(",")[0].strip() if forwarded else (
            request.client.host if request.client else "unknown"
        )

        now = time.time()
        # Every IP ever seen used to stay in this dict forever (an empty list
        # per visitor). Sweep idle ones now and then so it cannot grow without limit.
        if len(_request_log) > 2000:
            stale = [ip for ip, ts in _request_log.items() if not ts or ts[-1] < now - RATE_LIMIT_WINDOW_SECONDS]
            for ip in stale:
                del _request_log[ip]
        timestamps = _request_log[client_ip]
        cutoff = now - RATE_LIMIT_WINDOW_SECONDS
        while timestamps and timestamps[0] < cutoff:
            timestamps.pop(0)

        if len(timestamps) >= RATE_LIMIT_MAX_REQUESTS:
            return JSONResponse(
                status_code=429,
                content={"detail": "Too many requests — please slow down and try again in a moment."},
            )

        timestamps.append(now)
        return await call_next(request)

app.add_middleware(RateLimitMiddleware)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)

# ── Generic in-memory TTL cache ──
# Watchmode bills per API call, and /api/discover in particular can cost
# 15-25+ credits for a single request (see the enrichment loop below). Two
# visitors hitting the same filters — or the same visitor reloading, or the
# poster wallpaper firing on every page load — would otherwise each pay that
# cost separately. This cache lets identical requests within a short window
# share one Watchmode round-trip instead. In-memory only (resets on redeploy,
# not shared across instances) — the same accepted tradeoff as the existing
# rate limiter and stats counters, fine for Render's single-instance setup.
_ttl_cache = {}

def cache_get(key):
    entry = _ttl_cache.get(key)
    if entry is None:
        return None
    expires_at, set_at, value = entry
    if time.time() > expires_at:
        del _ttl_cache[key]
        return None
    return value

def cache_set(key, value, ttl_seconds):
    now = time.time()
    _ttl_cache[key] = (now + ttl_seconds, now, value)

    # Proactively drop anything that's already expired. cache_get() only
    # clears an entry when that exact key is looked up again — a one-off
    # filter combination someone tries once (very common with real, varied
    # tester traffic: different region/mood/genre/language combos) would
    # otherwise sit in memory forever after its TTL passes, since nothing
    # else ever revisits that key to trigger the lazy cleanup in cache_get.
    # This was the actual driver behind the steady memory climb Render
    # flagged — not a single traffic spike, and not runaway growth outside
    # this cache, just dead entries never being swept.
    expired_keys = [k for k, (expires_at, _, _) in _ttl_cache.items() if expires_at <= now]
    for k in expired_keys:
        del _ttl_cache[k]

    # Hard cap as a backstop for pathological cases (e.g. many long-TTL
    # entries — translations cached 30 days, trailers 90 — that are all
    # still genuinely valid and wouldn't get caught by the sweep above).
    # Evict the truly oldest-inserted entries (by set_at) rather than the
    # ones soonest to expire — the previous version's sort key meant a
    # long-TTL entry could sit untouched indefinitely while short-TTL,
    # still-valid entries got evicted first, which is backwards for
    # actually reclaiming memory.
    if len(_ttl_cache) > 500:
        oldest_keys = sorted(_ttl_cache, key=lambda k: _ttl_cache[k][1])[:125]
        for k in oldest_keys:
            del _ttl_cache[k]

WATCHMODE_API_KEY = os.environ.get("WATCHMODE_API_KEY", "")
WATCHMODE_BASE = "https://api.watchmode.com/v1"

# ── Movie of the Night ("Streaming Availability API") — replacing Watchmode ──
# Stage 1 of the migration: this powers /api/discover only. Watchmode is left
# untouched for search/providers/title endpoints until later stages.
MOTN_API_KEY = os.environ.get("MOTN_API_KEY", "")
MOTN_BASE = "https://api.movieofthenight.com/v4"

# ── Language support, split by who actually handles the translation ──
# MOTN's own output_language parameter covers en/es/fr/de directly — real
# official regional titles and data from their own database, not machine-
# translated guesses. Confirmed via their docs: MOTN does NOT support pt/hi/pl
# at all (no amount of parameter-passing changes that), so for those three we
# fall back to Groq for just the overview text — titles/genres stay in
# English there, since machine-translating official release titles risks
# confidently wrong results.
MOTN_NATIVE_LANGUAGES = {"en", "es", "fr", "de"}
GROQ_TRANSLATE_LANGUAGES = {"pt", "hi", "pl"}
LANGUAGE_NAMES = {"pt": "Portuguese", "hi": "Hindi", "pl": "Polish"}

GROQ_API_KEY = os.environ.get("GROQ_API_KEY", "")
GROQ_BASE = "https://api.groq.com/openai/v1"

# YouTube Data API v3 — used to find an actual specific trailer video, on
# demand, instead of just linking to a YouTube search. Free tier: 10,000
# quota units/day; a search.list call costs 100 units, so roughly 100
# real trailer lookups/day before hitting the ceiling. Get a key from
# https://console.cloud.google.com — enable "YouTube Data API v3", then
# create an API key under Credentials.
YOUTUBE_API_KEY = os.environ.get("YOUTUBE_API_KEY", "")
YOUTUBE_SEARCH_BASE = "https://www.googleapis.com/youtube/v3/search"
# gpt-oss-120b — upgraded from the 20b variant for translation quality.
# Same Groq-hosted family/API (drop-in model name swap), explicitly built
# for multilingual quality across 80+ languages. The cost difference is
# negligible here: this only runs once per title view, and a successful
# translation is cached for 30 days, so the extra per-call cost is paid
# once per title/language combo, not per request.
GROQ_MODEL = "openai/gpt-oss-120b"

async def translate_overview_via_groq(text, target_lang):
    """Translates a movie/show overview into a language MOTN doesn't support
    natively. Deliberately narrow in scope — only called when someone views
    a title's full details (not per swipe-deck card), since Groq's free tier
    caps at 30 requests/minute and this needs to never be the bottleneck.
    Retries a couple of times on transient failures (rate limits, timeouts)
    before giving up — a single Groq hiccup shouldn't mean no translation
    at all. Falls back to the original English text only if every attempt
    fails; a missing translation is far better than a broken detail page."""
    if not GROQ_API_KEY or not text:
        return text, False

    cache_key = ("groq_overview", hash(text), target_lang)
    cached = cache_get(cache_key)
    if cached is not None:
        return cached, True

    language_name = LANGUAGE_NAMES.get(target_lang, target_lang)
    last_error = None
    for attempt in range(3):
        try:
            async with httpx.AsyncClient(timeout=10) as client:
                r = await client.post(
                    f"{GROQ_BASE}/chat/completions",
                    headers={"Authorization": f"Bearer {GROQ_API_KEY}"},
                    json={
                        "model": GROQ_MODEL,
                        "messages": [
                            {
                                "role": "system",
                                "content": (
                                    f"You are a professional translator localizing movie and TV show "
                                    f"synopses into {language_name} for a streaming guide app. Translate "
                                    f"naturally and idiomatically, the way a native {language_name} speaker "
                                    f"would actually phrase it — not a literal word-for-word rendering. "
                                    f"Keep the same tone (concise, engaging, marketing-appropriate) and "
                                    f"preserve names, titles, and factual details exactly. "
                                    f"Reply with ONLY the translated text — no quotes, no commentary, no explanation."
                                ),
                            },
                            {"role": "user", "content": text},
                        ],
                        "temperature": 0.3,
                    },
                )
                if r.status_code == 200:
                    translated = r.json()["choices"][0]["message"]["content"].strip()
                    if translated:
                        # Long TTL — a synopsis translation never changes once done.
                        cache_set(cache_key, translated, ttl_seconds=2592000)  # 30 days
                        return translated, True
                    last_error = "Groq returned an empty translation"
                else:
                    last_error = f"Groq error {r.status_code}: {r.text}"
        except Exception as e:
            last_error = f"Groq request failed: {e}"
        if attempt < 2:
            await asyncio.sleep(1.5)

    logger.error("translate_overview_via_groq: failed after 3 attempts — %s", last_error)
    return text, False

# Catalog ids are identical to what Watch2Night already uses internally —
# confirmed via a live call to /countries/us, no mapping needed at all.
# (netflix, prime, disney, hbo, hulu, apple all match directly.)

# ── Mapping: our mood/genre chips -> Movie of the Night's genre ids ──
# Confirmed via a live call to /genres. Almost everything matches Watchmode's
# naming directly; three differences: "animation" not "animated", "music"
# only (no separate "musical" genre), and no analogous change for the rest.
MOOD_TO_MOTN_GENRES = {
    "comedy":     ["comedy"],
    "thriller":   ["thriller"],
    "romance":    ["romance"],
    "horror":     ["horror"],
    "action":     ["action"],
    "scifi":      ["scifi"],
    "fantasy":    ["fantasy"],
    "animated":   ["animation"],
    "documentary":["documentary"],
    "crime":      ["crime"],
    "history":    ["history"],
    "war":        ["war"],
    "western":    ["western"],
    "mystery":    ["mystery"],
    "family":     ["family"],
    "musical":    ["music"],
    "feelgood":   ["comedy", "family"],
    "mindbend":   ["mystery", "scifi"],
    "drama":      ["drama"],
}

# Confirmed-valid order_by values (seen directly in MOTN's own docs/examples).
# Randomizing this per session replaces the old "random page 1-5" trick for
# variety — MOTN's cursor-based pagination can't jump to a random page, but
# a randomized sort order gives a genuinely different top-of-list each time,
# while still allowing clean sequential cursor-walking for "load more".
MOTN_ORDER_BY_CHOICES = ["popularity_1year", "rating"]

# ── Anonymous, aggregate-only usage stats ──
# No per-user data, no IPs, no identifiers — just running totals of which
# platforms/genres/content types get requested, purely from traffic that's
# already happening on existing endpoints (no new frontend calls needed).
# In-memory, so this resets on redeploy — same tradeoff as everything else
# on Render's free tier. Viewed via /api/debug-discover's "current_stats" key.
_stats = {
    "total_page_loads": 0,  # sessions, not unique users — no identifier is ever stored
    "total_discover_calls": 0,
    "total_motn_api_calls": 0,  # real HTTP calls to Movie of the Night — 1 call = 1 request, no per-title enrichment cost
    "total_search_calls": 0,
    "total_provider_checks": 0,
    "total_trailer_calls": 0,
    "total_top10_calls": 0,  # subset of discover calls specifically using Top 10's popularity_1year sort
    "cache_hits": 0,  # requests served without spending any Watchmode credits
    "platform_counts": defaultdict(int),
    "genre_counts": defaultdict(int),
    "content_type_counts": defaultdict(int),
    "region_counts": defaultdict(int),
}

# ── MOTN usage tracking (persistent) ──
# The rest of this file's counters (_stats) are in-memory only and reset on
# every redeploy — fine for session-scoped stats, but useless for tracking
# against a MONTHLY quota, since Render can redeploy several times a day
# during active development. This writes to a small JSON file on disk
# instead, so day/month totals survive a redeploy as long as the container's
# disk isn't wiped (Render's standard ephemeral filesystem persists across
# restarts within the same instance — it's only a fresh deploy from a new
# image that risks resetting it, same caveat as everything else here).
#
# Replaces the old record_credits()/budget_ok() pair, which was defined but
# never actually called from any real code path — so it always silently
# reported zero usage. This one is wired into the real MOTN call sites below.
MOTN_MONTHLY_QUOTA = int(os.environ.get("MOTN_MONTHLY_QUOTA", "100000"))  # set to your actual plan size
ADMIN_KEY = os.environ.get("ADMIN_KEY", "")  # required to view /api/admin/usage — set this in Render's env vars
BILLING_CYCLE_DAY = int(os.environ.get("BILLING_CYCLE_DAY", "10"))  # day of month your MOTN subscription renews — confirmed from receipt, update if you ever change plans
# Where the statistics files live. On Render the app folder is wiped on every
# deploy and restart, so set STATS_DIR to the mount path of a persistent disk
# (e.g. /var/data). Without it, the files stay next to main.py as before.
STATS_DIR = os.environ.get("STATS_DIR") or os.path.dirname(os.path.abspath(__file__))
try:
    os.makedirs(STATS_DIR, exist_ok=True)
except Exception:
    pass
USAGE_FILE = os.path.join(STATS_DIR, "motn_usage.json")

def _billing_period_start(d):
    """Given a date, returns the date the current MOTN billing cycle started
    — e.g. with BILLING_CYCLE_DAY=10, both July 15 and Aug 3 fall in the
    cycle that started July 10, not the 1st of their respective calendar
    months. Clamps to the last real day of a month if BILLING_CYCLE_DAY
    (e.g. 31) doesn't exist in it."""
    if d.day >= BILLING_CYCLE_DAY:
        year, month = d.year, d.month
    else:
        year, month = (d.year - 1, 12) if d.month == 1 else (d.year, d.month - 1)
    day = min(BILLING_CYCLE_DAY, calendar.monthrange(year, month)[1])
    return datetime.date(year, month, day)

def _next_billing_period_start(period_start):
    year = period_start.year + (1 if period_start.month == 12 else 0)
    month = 1 if period_start.month == 12 else period_start.month + 1
    day = min(BILLING_CYCLE_DAY, calendar.monthrange(year, month)[1])
    return datetime.date(year, month, day)

def _load_usage():
    try:
        with open(USAGE_FILE, "r") as f:
            data = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        data = {}
    today_date = datetime.date.today()
    today = today_date.isoformat()
    period_label = _billing_period_start(today_date).isoformat()
    if data.get("day") != today:
        data["day"] = today
        data["day_count"] = 0
        data["visits_day_count"] = 0  # reset alongside the MOTN day counter — same "today" boundary
    if data.get("period") != period_label:
        data["period"] = period_label
        data["period_count"] = 0
    data.setdefault("day_count", 0)
    data.setdefault("period_count", 0)
    data.setdefault("visits_day_count", 0)
    return data

def record_motn_call():
    """Call this once per real HTTP request sent to MOTN — not per cached
    response. Persists immediately; the call volume here is far too low
    (one write per real API call, not per user) for disk I/O to matter."""
    data = _load_usage()
    data["day_count"] += 1
    data["period_count"] += 1
    try:
        with open(USAGE_FILE, "w") as f:
            json.dump(data, f)
    except OSError:
        pass  # tracking is best-effort — never let it break a real request

def record_visit():
    """Call this once per page load (see /api/ping). Persisted to disk with
    the same day-boundary logic as MOTN call tracking, unlike _stats's
    total_page_loads — that one is in-memory only and resets on every
    redeploy, which made it useless for a genuine "visits today" figure
    whenever the backend hadn't redeployed recently (it'd show however many
    days had accumulated since the last deploy, not actually today)."""
    data = _load_usage()
    data["visits_day_count"] += 1
    try:
        with open(USAGE_FILE, "w") as f:
            json.dump(data, f)
    except OSError:
        pass

# ── Opens by platform (app vs. web), kept per day ──
# record_visit() above only keeps a single "today" number with no history and
# no way to tell the Android app from the website. This keeps a small per-day
# tally split by platform so "did anyone actually open the app?" has a real
# answer. Counts only — no cookie, no identifier, nothing per-visitor.
# Same persistence caveat as USAGE_FILE: lives on the instance disk, so a
# fresh deploy from a new image can reset it.
OPENS_FILE = os.path.join(STATS_DIR, "opens_by_day.json")
OPENS_PLATFORMS = ("app", "web", "unknown")
OPENS_KEEP_DAYS = 60
_opens_lock = threading.Lock()

def _load_opens():
    try:
        with open(OPENS_FILE, "r") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return {}

def record_open(platform):
    """Add one open for today under the given platform ("app", "web", or
    anything else, which is counted as "unknown"). Best-effort — never lets a
    tracking failure break the request."""
    if platform not in OPENS_PLATFORMS:
        platform = "unknown"
    today = datetime.date.today().isoformat()
    try:
        with _opens_lock:
            data = _load_opens()
            day = data.setdefault(today, {})
            day[platform] = int(day.get(platform, 0)) + 1
            for old in sorted(data.keys())[:-OPENS_KEEP_DAYS]:
                data.pop(old, None)  # keep only the most recent OPENS_KEEP_DAYS days
            tmp = OPENS_FILE + ".tmp"
            with open(tmp, "w") as f:
                json.dump(data, f)
            os.replace(tmp, OPENS_FILE)  # atomic swap so a crash can't leave a half-written file
    except (OSError, ValueError, TypeError):
        pass

def opens_report(days=14):
    """Last `days` days of opens, newest first, each with per-platform counts
    and a total, plus an overall total across the window."""
    data = _load_opens()
    rows = []
    totals = {p: 0 for p in OPENS_PLATFORMS}
    for date_key in sorted(data.keys(), reverse=True)[:days]:
        day = data.get(date_key) or {}
        row = {"date": date_key}
        total = 0
        for p in OPENS_PLATFORMS:
            n = int(day.get(p, 0))
            row[p] = n
            totals[p] += n
            total += n
        row["total"] = total
        rows.append(row)
    return {"days": rows, "totals_in_window": {**totals, "total": sum(totals.values())}}

# Full country names for the admin stats (ISO 3166-1 alpha-2 code -> English
# name), so reports read "India" instead of "IN". Unknown codes fall back
# to the code itself.
COUNTRY_NAMES = {
    "AD": "Andorra", "AE": "United Arab Emirates", "AF": "Afghanistan", "AG": "Antigua and Barbuda",
    "AI": "Anguilla", "AL": "Albania", "AM": "Armenia", "AO": "Angola",
    "AQ": "Antarctica", "AR": "Argentina", "AS": "American Samoa", "AT": "Austria",
    "AU": "Australia", "AW": "Aruba", "AX": "Åland Islands", "AZ": "Azerbaijan",
    "BA": "Bosnia and Herzegovina", "BB": "Barbados", "BD": "Bangladesh", "BE": "Belgium",
    "BF": "Burkina Faso", "BG": "Bulgaria", "BH": "Bahrain", "BI": "Burundi",
    "BJ": "Benin", "BL": "Saint Barthélemy", "BM": "Bermuda", "BN": "Brunei",
    "BO": "Bolivia", "BQ": "Caribbean Netherlands", "BR": "Brazil", "BS": "Bahamas",
    "BT": "Bhutan", "BV": "Bouvet Island", "BW": "Botswana", "BY": "Belarus",
    "BZ": "Belize", "CA": "Canada", "CC": "Cocos (Keeling) Islands", "CD": "DR Congo",
    "CF": "Central African Republic", "CG": "Republic of the Congo", "CH": "Switzerland", "CI": "Côte d'Ivoire",
    "CK": "Cook Islands", "CL": "Chile", "CM": "Cameroon", "CN": "China",
    "CO": "Colombia", "CR": "Costa Rica", "CU": "Cuba", "CV": "Cape Verde",
    "CW": "Curaçao", "CX": "Christmas Island", "CY": "Cyprus", "CZ": "Czechia",
    "DE": "Germany", "DJ": "Djibouti", "DK": "Denmark", "DM": "Dominica",
    "DO": "Dominican Republic", "DZ": "Algeria", "EC": "Ecuador", "EE": "Estonia",
    "EG": "Egypt", "EH": "Western Sahara", "ER": "Eritrea", "ES": "Spain",
    "ET": "Ethiopia", "FI": "Finland", "FJ": "Fiji", "FK": "Falkland Islands",
    "FM": "Micronesia", "FO": "Faroe Islands", "FR": "France", "GA": "Gabon",
    "GB": "United Kingdom", "GD": "Grenada", "GE": "Georgia", "GF": "French Guiana",
    "GG": "Guernsey", "GH": "Ghana", "GI": "Gibraltar", "GL": "Greenland",
    "GM": "Gambia", "GN": "Guinea", "GP": "Guadeloupe", "GQ": "Equatorial Guinea",
    "GR": "Greece", "GS": "South Georgia and the South Sandwich Islands", "GT": "Guatemala", "GU": "Guam",
    "GW": "Guinea-Bissau", "GY": "Guyana", "HK": "Hong Kong", "HM": "Heard Island and McDonald Islands",
    "HN": "Honduras", "HR": "Croatia", "HT": "Haiti", "HU": "Hungary",
    "ID": "Indonesia", "IE": "Ireland", "IL": "Israel", "IM": "Isle of Man",
    "IN": "India", "IO": "British Indian Ocean Territory", "IQ": "Iraq", "IR": "Iran",
    "IS": "Iceland", "IT": "Italy", "JE": "Jersey", "JM": "Jamaica",
    "JO": "Jordan", "JP": "Japan", "KE": "Kenya", "KG": "Kyrgyzstan",
    "KH": "Cambodia", "KI": "Kiribati", "KM": "Comoros", "KN": "Saint Kitts and Nevis",
    "KP": "North Korea", "KR": "South Korea", "KW": "Kuwait", "KY": "Cayman Islands",
    "KZ": "Kazakhstan", "LA": "Laos", "LB": "Lebanon", "LC": "Saint Lucia",
    "LI": "Liechtenstein", "LK": "Sri Lanka", "LR": "Liberia", "LS": "Lesotho",
    "LT": "Lithuania", "LU": "Luxembourg", "LV": "Latvia", "LY": "Libya",
    "MA": "Morocco", "MC": "Monaco", "MD": "Moldova", "ME": "Montenegro",
    "MF": "Saint Martin (French part)", "MG": "Madagascar", "MH": "Marshall Islands", "MK": "North Macedonia",
    "ML": "Mali", "MM": "Myanmar", "MN": "Mongolia", "MO": "Macao",
    "MP": "Northern Mariana Islands", "MQ": "Martinique", "MR": "Mauritania", "MS": "Montserrat",
    "MT": "Malta", "MU": "Mauritius", "MV": "Maldives", "MW": "Malawi",
    "MX": "Mexico", "MY": "Malaysia", "MZ": "Mozambique", "NA": "Namibia",
    "NC": "New Caledonia", "NE": "Niger", "NF": "Norfolk Island", "NG": "Nigeria",
    "NI": "Nicaragua", "NL": "Netherlands", "NO": "Norway", "NP": "Nepal",
    "NR": "Nauru", "NU": "Niue", "NZ": "New Zealand", "OM": "Oman",
    "PA": "Panama", "PE": "Peru", "PF": "French Polynesia", "PG": "Papua New Guinea",
    "PH": "Philippines", "PK": "Pakistan", "PL": "Poland", "PM": "Saint Pierre and Miquelon",
    "PN": "Pitcairn", "PR": "Puerto Rico", "PS": "Palestine", "PT": "Portugal",
    "PW": "Palau", "PY": "Paraguay", "QA": "Qatar", "RE": "Réunion",
    "RO": "Romania", "RS": "Serbia", "RU": "Russia", "RW": "Rwanda",
    "SA": "Saudi Arabia", "SB": "Solomon Islands", "SC": "Seychelles", "SD": "Sudan",
    "SE": "Sweden", "SG": "Singapore", "SH": "Saint Helena, Ascension and Tristan da Cunha", "SI": "Slovenia",
    "SJ": "Svalbard and Jan Mayen", "SK": "Slovakia", "SL": "Sierra Leone", "SM": "San Marino",
    "SN": "Senegal", "SO": "Somalia", "SR": "Suriname", "SS": "South Sudan",
    "ST": "Sao Tome and Principe", "SV": "El Salvador", "SX": "Sint Maarten", "SY": "Syria",
    "SZ": "Eswatini", "TC": "Turks and Caicos Islands", "TD": "Chad", "TF": "French Southern Territories",
    "TG": "Togo", "TH": "Thailand", "TJ": "Tajikistan", "TK": "Tokelau",
    "TL": "Timor-Leste", "TM": "Turkmenistan", "TN": "Tunisia", "TO": "Tonga",
    "TR": "Turkey", "TT": "Trinidad and Tobago", "TV": "Tuvalu", "TW": "Taiwan",
    "TZ": "Tanzania", "UA": "Ukraine", "UG": "Uganda", "UM": "United States Minor Outlying Islands",
    "US": "United States", "UY": "Uruguay", "UZ": "Uzbekistan", "VA": "Vatican City",
    "VC": "Saint Vincent and the Grenadines", "VE": "Venezuela", "VG": "Virgin Islands, British", "VI": "Virgin Islands, U.S.",
    "VN": "Vietnam", "VU": "Vanuatu", "WF": "Wallis and Futuna", "WS": "Samoa",
    "XK": "Kosovo", "YE": "Yemen", "YT": "Mayotte", "ZA": "South Africa",
    "ZM": "Zambia", "ZW": "Zimbabwe",
}

def country_name(code):
    if not code:
        return "Unknown"
    return COUNTRY_NAMES.get(str(code).upper(), str(code))


# ── Anonymous device tracking (added b1.11) ──
# Answers "do people come back?" and "which countries stay?". The frontend
# keeps a random ID in its own storage and sends it with the ping; here it is
# stored ONLY as a salted hash (never the raw ID, never an IP address) with
# the day it was first seen, a country code and the days it was opened.
# Held in memory and flushed to disk at most every 30 s, since the file grows
# with every new device. Same persistence caveat as the other JSON files: on
# Render's regular disk a fresh deploy wipes it. Set DEVICES_FILE to a path on
# a persistent disk to keep history across deploys.
DEVICES_FILE = os.environ.get("DEVICES_FILE") or os.path.join(STATS_DIR, "devices.json")
DEVICE_SALT = os.environ.get("DEVICE_SALT") or ADMIN_KEY or "w2n-device-salt"
DEVICES_KEEP_DAYS = 60       # per-device day history kept
DEVICES_FLUSH_SECONDS = 30
_devices_lock = threading.Lock()
_devices = None              # {hash: {"f": first_day, "c": country|None, "p": platform, "d": [days]}}
_devices_dirty = False
_devices_last_flush = 0.0

def _devices_load_locked():
    global _devices
    if _devices is None:
        try:
            with open(DEVICES_FILE, "r") as f:
                data = json.load(f)
            _devices = data if isinstance(data, dict) else {}
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            _devices = {}
    return _devices

def _devices_flush_locked(force=False):
    global _devices_dirty, _devices_last_flush
    if not _devices_dirty:
        return
    now = time.time()
    if not force and now - _devices_last_flush < DEVICES_FLUSH_SECONDS:
        return
    try:
        tmp = DEVICES_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(_devices, f, separators=(",", ":"))
        os.replace(tmp, DEVICES_FILE)
        _devices_dirty = False
        _devices_last_flush = now
    except (OSError, ValueError, TypeError):
        pass

def _hash_device(raw_id):
    import hashlib
    return hashlib.sha256((DEVICE_SALT + raw_id).encode("utf-8")).hexdigest()[:16]

def device_needs_country(raw_id):
    """True if this device is new, or was stored without a country — the only
    cases where the ping handler spends an IP lookup."""
    h = _hash_device(raw_id)
    with _devices_lock:
        rec = _devices_load_locked().get(h)
        return rec is None or not rec.get("c")

def record_device(raw_id, platform, country):
    """Register today's open for this device. Best-effort, never raises."""
    global _devices_dirty
    try:
        h = _hash_device(raw_id)
        today = datetime.date.today().isoformat()
        with _devices_lock:
            devices = _devices_load_locked()
            rec = devices.get(h)
            if rec is None:
                rec = {"f": today, "c": country, "p": platform if platform in OPENS_PLATFORMS else "unknown", "d": []}
                devices[h] = rec
            elif country and not rec.get("c"):
                rec["c"] = country
            if today not in rec["d"]:
                rec["d"].append(today)
                rec["d"] = rec["d"][-DEVICES_KEEP_DAYS:]
            _devices_dirty = True
            _devices_flush_locked()
    except Exception:
        pass

def devices_report(days=14):
    """Unique devices per day, new vs returning, today's split by country,
    day-1 / day-7 retention per first-seen day, and day-1 retention by
    country. A day-N figure only counts a day once it is fully over."""
    today = datetime.date.today()
    with _devices_lock:
        devices = dict(_devices_load_locked())
    parse = datetime.date.fromisoformat

    def ds(offset_from_today):
        return (today - datetime.timedelta(days=offset_from_today)).isoformat()

    daily = []
    for i in range(days):
        day = ds(i)
        active = new = 0
        for rec in devices.values():
            if day in rec.get("d", []):
                active += 1
                if rec.get("f") == day:
                    new += 1
        daily.append({"date": day, "unique_devices": active, "new": new, "returning": active - new})

    today_iso = today.isoformat()
    today_by_country = {}
    for rec in devices.values():
        if today_iso in rec.get("d", []):
            c = country_name(rec.get("c"))
            today_by_country[c] = today_by_country.get(c, 0) + 1
    today_by_country = dict(sorted(today_by_country.items(), key=lambda kv: -kv[1]))

    def came_back(rec, n):
        try:
            target = (parse(rec["f"]) + datetime.timedelta(days=n)).isoformat()
        except (KeyError, ValueError):
            return False
        return target in rec.get("d", [])

    cohorts = []
    for i in range(days):
        first_day = ds(i)
        members = [r for r in devices.values() if r.get("f") == first_day]
        if not members:
            continue
        row = {"first_seen": first_day, "devices": len(members), "day1": None, "day7": None}
        if i >= 2:   # day 1 is over only once the cohort is 2+ days old
            n1 = sum(1 for r in members if came_back(r, 1))
            row["day1"] = {"back": n1, "pct": round(100 * n1 / len(members))}
        if i >= 8:
            n7 = sum(1 for r in members if came_back(r, 7))
            row["day7"] = {"back": n7, "pct": round(100 * n7 / len(members))}
        cohorts.append(row)

    by_country = {}
    cutoff = ds(2)
    for rec in devices.values():
        if rec.get("f") and rec["f"] <= cutoff:
            c = country_name(rec.get("c"))
            slot = by_country.setdefault(c, {"devices": 0, "back_day1": 0})
            slot["devices"] += 1
            if came_back(rec, 1):
                slot["back_day1"] += 1
    for slot in by_country.values():
        slot["pct"] = round(100 * slot["back_day1"] / slot["devices"]) if slot["devices"] else 0
    by_country = dict(sorted(by_country.items(), key=lambda kv: -kv[1]["devices"]))

    return {
        "total_devices_known": len(devices),
        "active_today": next((d["unique_devices"] for d in daily if d["date"] == today_iso), 0),
        "today_by_country": today_by_country,
        "daily": daily,
        "cohorts_day1_day7": cohorts,
        "day1_return_by_country": by_country,
        "note": "Devices are anonymous hashed IDs. Opens made before b1.11 are not included. A cohort's day-1 figure appears 2 days after it starts, day-7 after 8 days.",
    }

def usage_info():
    data = _load_usage()
    today_date = datetime.date.today()
    period_start = _billing_period_start(today_date)
    period_end = _next_billing_period_start(period_start)  # exclusive — this day starts the NEXT cycle
    days_in_period = (period_end - period_start).days
    day_of_period = (today_date - period_start).days + 1
    daily_average = data["period_count"] / day_of_period if day_of_period else 0
    projected_period_total = round(daily_average * days_in_period)
    return {
        "today": data["day"],
        "calls_today": data["day_count"],
        "visits_today": data["visits_day_count"],
        "billing_period_started": period_start.isoformat(),
        "billing_period_ends": period_end.isoformat(),
        "calls_this_period": data["period_count"],
        "monthly_quota": MOTN_MONTHLY_QUOTA,
        "percent_of_quota_used": round(100 * data["period_count"] / MOTN_MONTHLY_QUOTA, 1) if MOTN_MONTHLY_QUOTA else 0,
        "projected_period_end_total": projected_period_total,
        "projected_to_exceed_quota": projected_period_total > MOTN_MONTHLY_QUOTA,
        "daily_average_this_period": round(daily_average, 1),
    }


def wallpaper_cache_status():
    """Reports every currently-cached "unfiltered discover" (wallpaper)
    entry — there isn't just one: each unique region/language/content-type/
    order_by combination anyone has actually visited since the last redeploy
    gets its own separate 7-day cache entry. Purely in-memory, so a redeploy
    wipes all of these immediately regardless of how much of the 7 days
    had elapsed — this reflects live reality, not a fixed schedule.
    """
    now = time.time()
    entries = []
    for key, (expires_at, set_at, _value) in _ttl_cache.items():
        if not (isinstance(key, tuple) and len(key) >= 3 and key[0] == "discover_result"):
            continue
        catalogs, genre_ids = key[1], key[2]
        if catalogs or genre_ids:
            continue  # a real filtered search, not the decorative wallpaper
        _, _, _, region, content_type, order_by, page, limit, motn_language, language, min_rating = key
        entries.append({
            "region": region,
            "content_type": content_type,
            "language": language,
            "order_by": order_by,
            "set_at": datetime.datetime.fromtimestamp(set_at).isoformat(timespec="seconds"),
            "age_seconds": round(now - set_at),
            "expires_at": datetime.datetime.fromtimestamp(expires_at).isoformat(timespec="seconds"),
            "seconds_until_expiry": round(expires_at - now),
        })
    entries.sort(key=lambda e: e["set_at"], reverse=True)
    return {
        "cached_wallpaper_variants": len(entries),
        "entries": entries,
    }

def _motn_image_or_none(url):
    """MOTN doesn't leave image fields empty when it has no real artwork for
    a title — it auto-generates a placeholder SVG with the title text
    stamped on a plain background, at every requested size, and returns
    that URL like it was a real poster/backdrop (confirmed by comparing
    /changes and /shows/{id} directly for "BLACK TRICK: The Lawyer Who
    Controls Justice", Sept 2026 — both returned the identical
    movieofthenight.com/media/image.svg?title=... URL, so this isn't a lag
    between endpoints, it's MOTN's genuine "no artwork" signal).

    Without this check, that placeholder URL looks exactly like a real
    poster to our code (poster_set.get("w480") is truthy either way), so it
    was passed straight to the frontend, which rendered it as a mostly-black
    card with faint title text — indistinguishable from a real bug to a
    user, but actually MOTN honestly telling us it has nothing.

    Returns None for a detected placeholder so downstream code treats it
    exactly the same as a genuinely missing image (existing frontend
    fallback already handles poster_url/backdrop_url being falsy).
    """
    if url and "movieofthenight.com/media/image.svg" in url:
        return None
    return url


def slim_motn_show(show):
    """Keeps ONLY the fields build_result_from_motn_show() reads from a raw
    Movie of the Night show. A raw show carries every streaming option for the
    country, 4 sets of image sizes, cast, directors etc. — hundreds of KB in
    Python memory per cached page — while the result builder needs ~15 small
    values. Caching the raw page was what pushed the 512 MB instance over its
    memory limit once there were enough different filter combinations. If
    build_result_from_motn_show ever starts using another field, add it here."""
    if not isinstance(show, dict):
        return show
    image_set = show.get("imageSet") or {}
    poster = image_set.get("verticalPoster") or {}
    backdrop = image_set.get("horizontalBackdrop") or {}
    return {
        "id": show.get("id"),
        "showType": show.get("showType"),
        "title": show.get("title"),
        "originalTitle": show.get("originalTitle"),
        "firstAirYear": show.get("firstAirYear"),
        "lastAirYear": show.get("lastAirYear"),
        "releaseYear": show.get("releaseYear"),
        "overview": show.get("overview", ""),
        "genres": [{"name": g.get("name")} for g in (show.get("genres") or []) if isinstance(g, dict) and g.get("name")],
        "runtime": show.get("runtime"),
        "rating": show.get("rating"),
        "imdbId": show.get("imdbId"),
        "imageSet": {
            "verticalPoster": {k: poster[k] for k in ("w480", "w360") if k in poster},
            "horizontalBackdrop": {k: backdrop[k] for k in ("w720", "w480") if k in backdrop},
        },
    }


def slim_motn_page(page):
    """Slimmed copy of a raw MOTN page for the cache (see slim_motn_show).
    Handles both the /shows/search/filters shape (shows = list) and the
    /changes shape (shows = dict keyed by id, plus a 'changes' list)."""
    if not isinstance(page, dict):
        return page
    out = {k: v for k, v in page.items() if k != "shows"}
    shows = page.get("shows")
    if isinstance(shows, list):
        out["shows"] = [slim_motn_show(x) for x in shows]
    elif isinstance(shows, dict):
        out["shows"] = {k: slim_motn_show(v) for k, v in shows.items()}
    elif shows is not None:
        out["shows"] = shows
    return out


def build_result_from_motn_show(show):
    """Maps a raw Movie of the Night 'show' object into the exact same shape
    build_result_from_details produces, so the frontend needs zero changes
    for this stage of the migration. A couple of fields have no MOTN
    equivalent (will_you_like_this, critic_score, content_rating) — left as
    None/empty rather than faking data; the frontend already handles these
    being absent gracefully (e.g. "Series" instead of a runtime).

    Confirmed via MOTN's own Show object reference (the full field list is
    explicitly documented): content_rating genuinely isn't part of their
    schema — not a gap in our integration, it's just not data they provide.
    """
    is_series = show.get("showType") == "series"
    poster_set = show.get("imageSet", {}).get("verticalPoster", {})
    backdrop_set = show.get("imageSet", {}).get("horizontalBackdrop", {})
    title = show.get("title")
    original_title = show.get("originalTitle")
    year = show.get("firstAirYear") if is_series else show.get("releaseYear")

    # MOTN's schema confirmed has no trailer field at all (unlike Watchmode).
    # Rather than show nothing, link to a YouTube search for it — same
    # "point them at a search rather than nothing" pattern already used for
    # the JustWatch fallback link when streaming info is missing. Uses the
    # original title here too, when it differs from the display title, for
    # the same reason /api/trailer does — see that endpoint's docstring.
    trailer_url = None
    search_title = original_title if original_title and original_title != title else title
    if search_title:
        query = f"{search_title} {year} official trailer" if year else f"{search_title} official trailer"
        trailer_url = f"https://www.youtube.com/results?search_query={quote_plus(query)}"

    return {
        "id": show.get("id"),
        "title": title,
        "original_title": original_title if original_title != title else None,
        "year": year,
        "end_year": show.get("lastAirYear") if is_series else None,
        "overview": show.get("overview", ""),
        "will_you_like_this": "",  # no MOTN equivalent
        "poster_url": _motn_image_or_none(poster_set.get("w480") or poster_set.get("w360")),
        "backdrop_url": _motn_image_or_none(backdrop_set.get("w720") or backdrop_set.get("w480")),
        "genres": [g.get("name") for g in show.get("genres", []) if g.get("name")],
        "runtime_minutes": None if is_series else show.get("runtime"),
        "rating": round(show["rating"] / 10, 1) if show.get("rating") is not None else None,
        "critic_score": None,  # MOTN has one unified rating, not separate user/critic scores
        "content_rating": None,  # confirmed absent from MOTN's schema
        "trailer_url": trailer_url,
        "watchmode_id": show.get("imdbId"),  # IMDb id — field name kept for frontend compatibility; MOTN's /shows/{id} lookup accepts this directly
    }


@app.get("/")
def root():
    # A simple way to verify a Render deploy actually went through — visit
    # this URL directly and check the version matches what was just pushed.
    # Same purpose as index.html's footer version tag, just for the backend.
    return {"status": "ok", "service": "Watch2Night API", "version": "b1.20"}


# Search-engine crawlers, the AdSense reviewer and test tools run the page's
# JavaScript like a browser, with empty storage each time, so every visit of
# theirs looked like a brand-new user. Their pings are now ignored.
BOT_UA_RE = re.compile(
    r"bot\b|bot/|crawl|spider|slurp|googlebot|google-inspectiontool|mediapartners-google|adsbot|"
    r"bingbot|bingpreview|yandex|baidu|duckduck|facebookexternalhit|headlesschrome|lighthouse|"
    r"pagespeed|gtmetrix|python-requests|curl/|wget|phantomjs|selenium|playwright|puppeteer",
    re.IGNORECASE)


def is_bot_request(request: Request) -> bool:
    ua = request.headers.get("user-agent") or ""
    return (not ua) or bool(BOT_UA_RE.search(ua))


# Robot visits are not counted as users, but kept in their own small report
# (admin view → "robots"), per day and per robot, last 30 days.
BOTS_FILE = os.path.join(STATS_DIR, "bots_by_day.json")
_bots_lock = threading.Lock()
BOT_NAMES = [
    ("Google Search", re.compile(r"googlebot|google-inspectiontool", re.I)),
    ("Google AdSense", re.compile(r"mediapartners-google", re.I)),
    ("Google Ads", re.compile(r"adsbot", re.I)),
    ("Bing", re.compile(r"bingbot|bingpreview", re.I)),
    ("Yandex", re.compile(r"yandex", re.I)),
    ("Baidu", re.compile(r"baidu", re.I)),
    ("DuckDuckGo", re.compile(r"duckduck", re.I)),
    ("Facebook preview", re.compile(r"facebookexternalhit", re.I)),
    ("Speed tests", re.compile(r"lighthouse|pagespeed|gtmetrix", re.I)),
    ("Headless / automated browser", re.compile(r"headlesschrome|selenium|playwright|puppeteer|phantomjs", re.I)),
]


# Where visitors come from: "Country: source - visits" per day (admin view →
# "sources"). The page sends only the previous site's name (e.g. google.com),
# "direct", "app" or a utm_source — never a full address. 30 days are kept.
SOURCES_FILE = os.path.join(STATS_DIR, "sources_by_day.json")
_sources_lock = threading.Lock()
SOURCE_RE = re.compile(r"[a-z0-9][a-z0-9.\-_: ]{0,59}")


def clean_source(raw) -> str:
    if not isinstance(raw, str):
        return "unknown"
    s = raw.strip().lower()
    if s.startswith("www."):
        s = s[4:]
    return s if SOURCE_RE.fullmatch(s) else "unknown"


def record_source(country: str, source: str):
    today = datetime.date.today().isoformat()
    key = f"{country}: {source}"
    with _sources_lock:
        try:
            with open(SOURCES_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            data = {}
        day = data.setdefault(today, {})
        day[key] = day.get(key, 0) + 1
        for d in sorted(data)[:-30]:
            del data[d]
        try:
            tmp = SOURCES_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f)
            os.replace(tmp, SOURCES_FILE)
        except Exception:
            pass


def sources_report(days=14):
    with _sources_lock:
        try:
            with open(SOURCES_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            data = {}
    today = datetime.date.today()
    out_days, totals = [], {}
    for i in range(days):
        d = (today - datetime.timedelta(days=i)).isoformat()
        counts = data.get(d, {})
        for k, v in counts.items():
            totals[k] = totals.get(k, 0) + v
        out_days.append({"date": d, "visits": [f"{k} - {v}" for k, v in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))]})
    return {"note": "Real visits only (robots excluded). Format: Country: source - visits. 'direct' = typed address, bookmark or a link from an app that hides it.",
            "totals_in_window": [f"{k} - {v}" for k, v in sorted(totals.items(), key=lambda kv: (-kv[1], kv[0]))],
            "days": out_days}


def bot_name(ua: str) -> str:
    if not ua:
        return "No user agent"
    for name, rx in BOT_NAMES:
        if rx.search(ua):
            return name
    return "Other robot"


def record_bot(name: str):
    today = datetime.date.today().isoformat()
    with _bots_lock:
        try:
            with open(BOTS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            data = {}
        day = data.setdefault(today, {})
        day[name] = day.get(name, 0) + 1
        for d in sorted(data)[:-30]:
            del data[d]
        try:
            tmp = BOTS_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f)
            os.replace(tmp, BOTS_FILE)
        except Exception:
            pass


def bots_report(days=14):
    with _bots_lock:
        try:
            with open(BOTS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            data = {}
    today = datetime.date.today()
    rows, totals = [], {}
    for i in range(days):
        d = (today - datetime.timedelta(days=i)).isoformat()
        counts = data.get(d, {})
        for k, v in counts.items():
            totals[k] = totals.get(k, 0) + v
        rows.append({"date": d, "total": sum(counts.values()), "by_robot": dict(sorted(counts.items(), key=lambda kv: -kv[1]))})
    return {"note": "Robot visits (search engines, AdSense reviewer, test tools). Not counted as users.",
            "totals_in_window": dict(sorted(totals.items(), key=lambda kv: -kv[1])), "days": rows}


@app.post("/api/ping")
async def ping(request: Request):
    """Anonymous session counter — increments once per page load. Since b1.11
    the frontend may also send a random device ID, kept only as a salted hash
    for unique-device and return-rate stats (see devices_report); no IP
    address or other personal data is stored. Older frontends send none and
    are simply counted as opens.
    Persisted via record_visit() (see usage_info()'s "visits_today") in
    addition to the in-memory _stats counter — the in-memory one resets on
    every redeploy, which made "today" numbers unreliable whenever the
    backend hadn't redeployed recently."""
    # Robots: from the User-Agent, or flagged by the page itself ({"bot": true}).
    flagged = False
    try:
        raw_peek = await request.body()
        flagged = bool(raw_peek) and json.loads(raw_peek).get("bot") is True
    except Exception:
        pass
    if flagged or is_bot_request(request):
        try:
            record_bot(bot_name(request.headers.get("user-agent") or ""))
        except Exception:
            pass
        return {"ok": True, "counted": False}
    _stats["total_page_loads"] += 1
    record_visit()
    # Optional body {"platform": "app" | "web"} — sent by the frontend so opens
    # can be split by platform. An older cached frontend sends no body at all,
    # which is simply counted as "unknown".
    platform = "unknown"
    device_id = None
    try:
        raw = await request.body()
        if raw:
            payload = json.loads(raw)
            if isinstance(payload, dict) and isinstance(payload.get("platform"), str):
                platform = payload["platform"][:16]
            if isinstance(payload, dict) and isinstance(payload.get("did"), str):
                candidate = payload["did"].strip()
                # Random ID made by the frontend: 16-64 letters/digits/dashes, nothing else
                if 16 <= len(candidate) <= 64 and re.fullmatch(r"[A-Za-z0-9\-]+", candidate):
                    device_id = candidate
    except (ValueError, UnicodeDecodeError):
        pass
    record_open(platform)
    try:
        source = clean_source(payload.get("src")) if isinstance(payload, dict) else "unknown"
    except NameError:
        source = "unknown"
    if source == "unknown" and platform == "app":
        source = "app"
    try:
        code = await _ping_country(request)
        record_source(country_name(code) if code else "Unknown", source)
    except Exception:
        pass
    if device_id:
        try:
            country = None
            if device_needs_country(device_id):
                country = await _ping_country(request)
            record_device(device_id, platform, country)
        except Exception:
            pass
    return {"ok": True}


# ── Local IP -> country database (DB-IP "IP to Country Lite", CC BY 4.0) ──
# freeipapi.com (free tier: 60 lookups/min for ALL our visitors together) was
# timing out and returning 520 errors, which sent visitors to US/English.
# Now the country comes from a free ~8 MB database kept on this server: no
# third-party call, no rate limit, nothing to go down. freeipapi stays only
# as a fallback while the database isn't loaded yet (first seconds after a
# deploy, or if the download fails). Licence requires a visible credit link:
# "IP Geolocation by DB-IP" (in index.html footer + legal.html).
GEO_DB_PATH = os.environ.get("GEO_DB_PATH", "/tmp/dbip-country.mmdb")
GEO_DB_MAX_AGE_SECONDS = 7 * 86400          # re-download at most weekly; DB-IP updates monthly
_geo_reader = None


def _geo_db_candidate_urls():
    today = datetime.date.today()
    prev = (today.replace(day=1) - datetime.timedelta(days=1))
    urls = []
    for d in (today, prev):  # this month's file may not be published yet on the 1st
        urls.append(f"https://download.db-ip.com/free/dbip-country-lite-{d.year}-{d.month:02d}.mmdb.gz")
    # Mirror of the same DB-IP data (npm package "@ip-location-db/dbip-country-mmdb")
    urls.append("https://cdn.jsdelivr.net/npm/@ip-location-db/dbip-country-mmdb/dbip-country.mmdb")
    return urls


def _geo_db_open(path):
    global _geo_reader
    reader = maxminddb.open_database(path)
    old, _geo_reader = _geo_reader, reader
    if old is not None:
        try:
            old.close()
        except Exception:
            pass


async def _geo_db_refresh(force=False):
    """Loads the country DB from disk if fresh enough, otherwise downloads it."""
    if maxminddb is None:
        logger.warning("geo-db: python package 'maxminddb' not installed — using freeipapi fallback only")
        return
    try:
        if not force and os.path.exists(GEO_DB_PATH) and time.time() - os.path.getmtime(GEO_DB_PATH) < GEO_DB_MAX_AGE_SECONDS:
            if _geo_reader is None:
                _geo_db_open(GEO_DB_PATH)
                logger.info("geo-db: loaded from disk %s", GEO_DB_PATH)
            return
    except Exception as e:
        logger.warning("geo-db: could not open cached file — %s: %s", type(e).__name__, e)
    for url in _geo_db_candidate_urls():
        try:
            async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
                r = await client.get(url)
            if r.status_code != 200 or len(r.content) < 1_000_000:
                logger.info("geo-db: %s -> HTTP %s, trying next source", url, r.status_code)
                continue
            data = gzip.decompress(r.content) if url.endswith(".gz") else r.content
            tmp = GEO_DB_PATH + ".tmp"
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, GEO_DB_PATH)
            _geo_db_open(GEO_DB_PATH)
            logger.info("geo-db: downloaded %s (%.1f MB)", url, len(data) / 1048576)
            return
        except Exception as e:
            logger.warning("geo-db: download failed from %s — %s: %s", url, type(e).__name__, e)
    logger.warning("geo-db: all sources failed — using freeipapi fallback until the next attempt")


async def _geo_db_loop():
    while True:
        await _geo_db_refresh()
        await asyncio.sleep(6 * 3600 if _geo_reader is None else 24 * 3600)


@app.on_event("startup")
async def _start_geo_db():
    asyncio.create_task(_geo_db_loop())


def geo_country_local(ip):
    """Two-letter country code from the local DB, or None (DB not loaded,
    private/invalid IP, or no data). Handles both the DB-IP official layout
    {"country": {"iso_code": ..}} and the mirror's {"country_code": ..}."""
    if _geo_reader is None or not ip:
        return None
    try:
        ipaddress.ip_address(ip)
        rec = _geo_reader.get(ip)
    except Exception:
        return None
    if not isinstance(rec, dict):
        return None
    code = rec.get("country_code")
    if not code and isinstance(rec.get("country"), dict):
        code = rec["country"].get("iso_code")
    return (code or "").upper() or None


async def lookup_country(client_ip):
    """Country for an IP: local DB first, freeipapi only as a fallback.
    Returns (code_or_None, source)."""
    code = geo_country_local(client_ip)
    if code:
        return code, "local-db"
    try:
        async with httpx.AsyncClient(timeout=3, follow_redirects=True) as client:
            r = await client.get(f"https://free.freeipapi.com/api/v1/json/{client_ip}")
        if r.status_code == 200:
            code = (r.json().get("countryCode") or "").upper()
            return (code or None), "freeipapi"
        logger.warning("geo: freeipapi non-200 for ip=%s — status=%s", client_ip, r.status_code)
    except Exception as e:
        logger.warning("geo: freeipapi request failed for ip=%s — %s: %s", client_ip, type(e).__name__, e)
    return None, "failed"


async def _ping_country(request: Request):
    """Two-letter country of the caller, for the device stats only. Reuses the
    per-IP geo cache that /api/detect-region fills, and otherwise makes the
    same freeipapi lookup and stores the result in that same cache. Only
    called for a device's first ping (or one that has no country yet). The IP
    itself is never stored. Returns None on any failure."""
    forwarded = request.headers.get("x-forwarded-for", "")
    client_ip = forwarded.split(",")[0].strip() if forwarded else (
        request.client.host if request.client else None
    )
    if not client_ip or client_ip in ("unknown", "127.0.0.1", "localhost"):
        return None
    cache_key = ("geo", client_ip)
    cached = cache_get(cache_key)
    if cached is not None:
        return cached.get("detected_country")
    code, _source = await lookup_country(client_ip)
    if code:
        region = code if code in SUPPORTED_REGIONS else DEFAULT_REGION
        cache_set(cache_key, {"region": region, "detected_country": code}, ttl_seconds=GEO_CACHE_SECONDS)
    return code


@app.on_event("shutdown")
def _flush_devices_on_shutdown():
    with _devices_lock:
        _devices_flush_locked(force=True)


# ── Supported regions & country auto-detection ──
# Countries covered by the Movie of the Night plan (platform lists and
# availability are fetched per country from MOTN). Anything else falls back to US.
SUPPORTED_REGIONS = {
    "US", "CA", "IN", "GB", "AU", "MX", "ES", "BR", "FR", "DE", "PL",
    # Added b1.10: all covered by the Movie of the Night plan
    "IE", "NZ", "PT", "AR", "CO", "AT", "CH", "SG", "AE",
}
DEFAULT_REGION = "US"

# For the later UI-translation stage — which of the 7 supported languages
# each region should show. Not used yet (stage 1 is regions/platforms only),
# but defined alongside the region list since they're naturally paired.
REGION_TO_LANGUAGE = {
    "US": "en", "CA": "en", "IN": "en", "GB": "en", "AU": "en",
    "MX": "es", "ES": "es",
    "BR": "pt",
    "FR": "fr",
    "DE": "de",
    "PL": "pl",
    "IE": "en", "NZ": "en", "SG": "en", "AE": "en",
    "PT": "pt",
    "AR": "es", "CO": "es",
    "AT": "de", "CH": "de",
}

# freeipapi's free tier allows only 10 requests / 10 s and 60 / minute, and ALL
# our visitors' lookups come from one address (this server). Over that limit
# every lookup fails and visitors land on US/English. So: call the current
# v1 URL directly (the old /api/json/ URL answered with a redirect, i.e. two
# requests per lookup), and remember a visitor's country for 2 hours instead
# of 15 minutes. The page also falls back to the browser's language now.
GEO_CACHE_SECONDS = 7200

@app.get("/api/detect-region")
async def detect_region(request: Request):
    """Best-effort IP -> country -> supported region lookup, purely to avoid
    making the visitor pick a country manually. Always falls back to
    DEFAULT_REGION on any failure — this is a nice-to-have, never something
    that should be allowed to break the app if the geolocation service is
    slow, down, or wrong."""
    forwarded = request.headers.get("x-forwarded-for", "")
    client_ip = forwarded.split(",")[0].strip() if forwarded else (
        request.client.host if request.client else None
    )

    if not client_ip or client_ip in ("unknown", "127.0.0.1", "localhost"):
        return {"region": DEFAULT_REGION, "detected_country": None}

    cache_key = ("geo", client_ip)
    cached = cache_get(cache_key)
    if cached is not None:
        return cached

    # Local DB first (no third-party call), freeipapi only as a fallback —
    # see lookup_country(). Failures are NOT cached, so the next page load
    # tries again; the page itself falls back to the browser's language.
    country_code, source = await lookup_country(client_ip)
    if country_code:
        region = country_code if country_code in SUPPORTED_REGIONS else DEFAULT_REGION
        result = {"region": region, "detected_country": country_code}
        cache_set(cache_key, result, ttl_seconds=GEO_CACHE_SECONDS)
        return result
    return {"region": DEFAULT_REGION, "detected_country": None}


# Some platforms MOTN's own /countries/{region} listing includes despite
# having essentially zero real catalog there in practice — confirmed via
# real-world research (not something MOTN's own API tells us), after a
# tester found Peacock and The Roku Channel both showing up as selectable
# for Poland, yet returning completely empty Top 10 results. Platforms with
# no entry here are treated as unrestricted everywhere — this only actively
# filters the specific ones we've explicitly researched and confirmed are
# genuinely region-locked in reality.
PLATFORM_REGION_ALLOWLIST = {
    "peacock": {"US"},  # NBCUniversal's Peacock is US-only (plus a few US territories not in SUPPORTED_REGIONS)
    "roku": {"US", "CA", "MX", "GB", "FR", "DE"},  # The Roku Channel's actual supported footprint
}

def _platform_allowed_in_region(service_id, region):
    allowed_regions = PLATFORM_REGION_ALLOWLIST.get(service_id)
    return allowed_regions is None or region in allowed_regions

# The reverse problem: services MOTN genuinely supports (confirmed via
# their own "Countries & Services" reference) but which don't naturally
# surface in their own per-country "top 8 by popularity" ranking, despite
# being genuinely mainstream in that market. Pinned here so they're
# included regardless of raw ranking position — pulls the REAL entry
# (logo included) from MOTN's own full response if present, rather than
# guessing at any of its fields ourselves; if it's genuinely not in MOTN's
# data for that region, this safely does nothing.
PINNED_PLATFORMS_BY_REGION = {
    # Dec 2, 2026: Movie of the Night announced 18 new services by email
    # (Kanopy, Shudder, Acorn TV, Globoplay, Channel 5, Viaplay, Canal+, Joyn,
    # Binge, Neon, ARTE, MagentaTV, ZDF, Movistar Plus, TV 2 Play, Player,
    # Polsat Box Go, OSN+). The locally major ones in OUR 20 regions are pinned
    # below. Same safety as before: a pin only uses MOTN's own entry for that
    # country, so an id MOTN doesn't list there simply does nothing.
    # Not pinned on purpose: Kanopy (library service), Shudder / Acorn TV
    # (niche) — they still appear if MOTN ranks them in a country's top 8.
    # Viaplay and TV 2 Play are Nordic-only, outside our regions.
    # Dec 7, 2026: MOTN announced 50 more services (email). Pinned below are
    # only the big local players in OUR regions: public and commercial
    # broadcasters (TVP VOD, ARD, france.tv, TF1+, M6+, RTVE Play,
    # Atresplayer, CBC Gem, ICI TOU.TV, ABC iview, SBS On Demand, 7plus, 9Now,
    # 10, TVNZ+) and ViX in Spanish-speaking Latin America.
    # Not pinned on purpose: Rakuten Viki, Plex, hayu, Rakuten TV, Hoopla,
    # PBS, MGM+, Fandango at Home, Xumo Play, Mercado Play, ADN and the
    # Turkish services: niche, rental-only or outside our regions. They still
    # appear wherever MOTN ranks them in a country's top 8.
    "PL": {"skyshowtime", "canalplus", "playerpl", "polsatboxgo", "tvpvod"},
    "BR": {"plutotv", "globoplay"},
    "PT": {"globoplay"},
    "FR": {"plutotv", "canalplus", "arte", "francetv", "tfoneplus", "m6plus"},
    "DE": {"rtl", "joyn", "zdf", "arte", "magentatv", "ard"},
    "AT": {"joyn", "canalplus"},
    "CH": {"joyn", "canalplus"},
    "ES": {"movistarplus", "rtveplay", "atresplayer"},
    "GB": {"all4", "channel5"},
    "CA": {"cbcgem", "icitoutv"},
    "AU": {"binge", "abciview", "sbsondemand", "sevenplus", "ninenow", "ten"},
    "NZ": {"neon", "tvnzplus"},
    "MX": {"vix"},
    "AR": {"vix"},
    "CO": {"vix"},
    "AE": {"osnplus"},
    # Full deep-dive audit done Sept 3, 2026, across every supported region
    # (not just the ones a tester happened to flag first) — for fairness,
    # since the earlier round only covered regions someone had already
    # raised a concern about:
    #   - US: no gap found, already a solid top-8
    #   - CA (Crave, BritBox), AU (Stan), IN (JioHotstar/Zee5/SonyLiv):
    #     already genuinely well-localized in their current top-8, no
    #     changes needed
    #   - AU: checked Foxtel/Binge specifically — real services, but never
    #     confirmed against MOTN's own data one way or the other; not
    #     pinned, since guessing risks the same wrong-field problem this
    #     whole mechanism exists to avoid
    #   - MX (Vix) and ES (Movistar+): investigated earlier, still
    #     unconfirmed
    #   (Update Dec 2026: Binge and Movistar Plus are now officially
    #    supported by MOTN and pinned above.)
}

@app.get("/api/platforms")
async def get_platforms(region: str = "US"):
    """Real per-country platform list. Different countries have genuinely
    different top streaming services — confirmed via live checks against
    MOTN's /countries endpoint before building this (e.g. Hulu is US-only;
    the UK has iPlayer/ITVX; Australia has Stan; Spain/Poland have
    SkyShowtime instead of Paramount+ — see PINNED_PLATFORMS_BY_REGION,
    since MOTN's own top-8 cutoff doesn't reliably surface it despite this).
    Netflix/Prime/Disney+/HBO/Apple TV are universal across every region
    checked so far. Also see PLATFORM_REGION_ALLOWLIST — a couple of
    platforms MOTN lists per-country don't actually have real regional
    catalogs to match."""
    region = region.upper() if region.upper() in SUPPORTED_REGIONS else DEFAULT_REGION

    if not MOTN_API_KEY:
        raise HTTPException(status_code=500, detail="MOTN_API_KEY is not configured on the server.")

    cache_key = ("platforms", region)
    cached = cache_get(cache_key)
    if cached is not None:
        _stats["cache_hits"] += 1
        return cached

    async with httpx.AsyncClient(timeout=15) as client:
        try:
            r = await client.get(
                f"{MOTN_BASE}/countries/{region.lower()}",
                headers={"X-API-Key": MOTN_API_KEY},
            )
        except httpx.HTTPError as e:
            raise HTTPException(status_code=502, detail=f"MOTN request failed: {e}")
        if r.status_code != 200:
            raise HTTPException(status_code=502, detail=f"MOTN error {r.status_code}: {r.text}")

        _stats["total_motn_api_calls"] += 1
        record_motn_call()

    data = r.json()
    all_services = [s for s in data.get("services", []) if _platform_allowed_in_region(s.get("id"), region)]
    services = all_services[:8]  # top 8 by popularity, per MOTN's own ordering

    pinned_ids = PINNED_PLATFORMS_BY_REGION.get(region, set())
    if pinned_ids:
        already_included = {s.get("id") for s in services}
        insert_at = min(3, len(services))  # right after the first few universal names (Netflix/Prime/Disney...), not buried last — being pinned at all already means we've judged it more locally significant than MOTN's raw popularity ranking reflects, so displaying it last would undercut the entire point of pinning it
        for s in all_services:
            if s.get("id") in pinned_ids and s.get("id") not in already_included:
                services.insert(insert_at, s)
                insert_at += 1
                already_included.add(s.get("id"))

    def _platform_entry(s):
        images = s.get("imageSet", {})
        return {
            "id": s.get("id"),
            "label": s.get("name"),
            "logo_url": images.get("darkThemeImage") or images.get("whiteImage"),
            "has_top10": s.get("id") in TOP10_SERVICES,
        }

    platforms = [_platform_entry(s) for s in services]
    # Every other service MOTN lists for this country (b1.20), in MOTN's own
    # popularity order. The page keeps them behind a "See other available
    # platforms" button, so the main list stays short but nothing is hidden
    # for good. Comes from the same /countries response: no extra MOTN call.
    shown_ids = {s.get("id") for s in services}
    more_platforms = [_platform_entry(s) for s in all_services if s.get("id") not in shown_ids]

    response = {"platforms": platforms, "more_platforms": more_platforms}
    # Long TTL — a country's set of top streaming services barely ever
    # changes, so this can be cached for a very long time.
    cache_set(cache_key, response, ttl_seconds=86400)
    return response


# Services that publish an official Top 10 list available through MOTN's
# /shows/top endpoint (MOTN email, Dec 2 2026). For any other service MOTN
# returns an empty list, so the app only offers Top 10 for these.
TOP10_SERVICES = {
    "apple", "binge", "canalplus", "crave", "crunchyroll", "disney", "globoplay",
    "hbo", "hulu", "joyn", "magentatv", "movistarplus", "netflix", "osnplus",
    "paramount", "playerpl", "prime", "shudder", "starz", "tv2playno", "viaplay", "wow",
}
TOP10_TTL_SECONDS = 6 * 3600        # the services update these lists about daily
TOP10_EMPTY_TTL_SECONDS = 3600


@app.get("/api/top-shows")
async def top_shows(
    service: str = Query(..., description="One service id, e.g. netflix"),
    region: str = Query("US", description="ISO country code"),
    content_type: str = Query("all", description="'movie', 'tv_series' or 'all'"),
    language: str = Query("en", description="UI language"),
):
    """The service's OFFICIAL Top 10 for a country (decided by the service
    itself, not by us), via MOTN GET /shows/top. Results keep the official
    order and carry a "rank" (1 = top). Same result shape as /api/discover,
    so the app can show them as a normal deck. Also used by the weekly
    static SEO pages generator."""
    if not MOTN_API_KEY:
        raise HTTPException(status_code=500, detail="MOTN_API_KEY is not configured on the server.")
    service = (service or "").strip().lower()
    if service not in TOP10_SERVICES:
        raise HTTPException(status_code=400, detail="This service does not publish an official Top 10.")
    region = region.upper() if region.upper() in SUPPORTED_REGIONS else DEFAULT_REGION
    motn_language = language if language in MOTN_NATIVE_LANGUAGES else "en"
    show_type = {"movie": "movie", "tv_series": "series"}.get(content_type)   # None = both
    _stats["region_counts"][region] += 1

    cache_key = ("top_shows", service, region, show_type, motn_language)
    cached = cache_get(cache_key)
    if cached is not None:
        _stats["cache_hits"] += 1
        return cached

    params = {"country": region.lower(), "service": service, "output_language": motn_language}
    if show_type:
        params["show_type"] = show_type
    data = None
    for attempt in range(2):
        try:
            async with httpx.AsyncClient(timeout=15) as client:
                r = await client.get(f"{MOTN_BASE}/shows/top", params=params, headers={"X-API-Key": MOTN_API_KEY})
            record_motn_call()
            if r.status_code == 200:
                data = r.json()
                break
            logger.warning("top-shows: MOTN %s for %s/%s", r.status_code, region, service)
            if r.status_code < 500:
                break
        except Exception as e:
            logger.warning("top-shows: request failed for %s/%s — %s: %s", region, service, type(e).__name__, e)
        await asyncio.sleep(0.8)
    if data is None:
        raise HTTPException(status_code=502, detail="Could not load the Top 10 right now.")

    shows = data if isinstance(data, list) else (data.get("shows") or [])
    results = []
    for rank, show in enumerate(shows[:10], start=1):
        item = build_result_from_motn_show(slim_motn_show(show))
        if item:
            item["rank"] = rank
            results.append(item)
    response = {"service": service, "region": region, "results": results, "count": len(results),
                "updated": datetime.datetime.utcnow().strftime("%Y-%m-%d")}
    cache_set(cache_key, response, ttl_seconds=TOP10_TTL_SECONDS if results else TOP10_EMPTY_TTL_SECONDS)
    return response


@app.get("/api/admin/usage")
def admin_usage(key: str = Query("", description="Must match the ADMIN_KEY environment variable")):
    """
    Check real MOTN usage against your plan's monthly quota — today's
    calls, this month's total, and a projected month-end total based on
    your daily average pace so far, so you can see a trend forming and
    upgrade proactively rather than being surprised by a sudden cutoff.
    Also reports the live state of the wallpaper's cache entries (see
    wallpaper_cache_status for why there's more than one).
    Protected by a simple shared-secret query param (set ADMIN_KEY in
    Render's environment variables) since this exposes real operational
    data, even though nothing personal/user-identifying.
    """
    if not ADMIN_KEY or key != ADMIN_KEY:
        raise HTTPException(status_code=403, detail="Invalid or missing key.")
    return {**usage_info(), "opens_by_platform": opens_report(14), "devices": devices_report(14), "robots": bots_report(14), "sources": sources_report(14), "wallpaper_cache": wallpaper_cache_status()}


@app.get("/api/admin/all-platforms")
async def admin_all_platforms(
    region: str = Query("US"),
    key: str = Query("", description="Must match the ADMIN_KEY environment variable"),
):
    """The regular /api/platforms endpoint deliberately trims MOTN's country
    catalog list down to the top 8 by popularity, since that's all the app's
    own platform picker needs. This returns everything MOTN actually
    reports for that country — useful for checking whether a specific
    regional service (e.g. Player.pl for Poland) is in MOTN's data at all,
    even if it doesn't rank high enough to appear in the app's picker.
    """
    if not ADMIN_KEY or key != ADMIN_KEY:
        raise HTTPException(status_code=403, detail="Invalid or missing key.")

    region = region.upper() if region.upper() in SUPPORTED_REGIONS else DEFAULT_REGION
    if not MOTN_API_KEY:
        raise HTTPException(status_code=500, detail="MOTN_API_KEY is not configured on the server.")

    async with httpx.AsyncClient(timeout=15) as client:
        try:
            r = await client.get(
                f"{MOTN_BASE}/countries/{region.lower()}",
                headers={"X-API-Key": MOTN_API_KEY},
            )
        except httpx.HTTPError as e:
            raise HTTPException(status_code=502, detail=f"MOTN request failed: {e}")
        if r.status_code != 200:
            raise HTTPException(status_code=502, detail=f"MOTN error {r.status_code}: {r.text}")
        _stats["total_motn_api_calls"] += 1
        record_motn_call()
        data = r.json()

    services = data.get("services", [])
    return {
        "region": region,
        "total_services": len(services),
        "services": [{"id": s.get("id"), "name": s.get("name")} for s in services],
    }


@app.get("/api/debug-discover")
def debug_discover(stats_only: bool = Query(False, description="If true, skip the live Watchmode diagnostic calls and just return usage stats"),
                   key: str = Query("", description="Must match the ADMIN_KEY environment variable")):
    """
    TEMPORARY diagnostic endpoint — runs three isolated Watchmode calls
    server-side (using the already-configured key) so we can see which
    parameter is causing empty/failed results, without ever putting the
    API key in a browser URL. Delete this endpoint once things work.

    Also doubles as a viewer for anonymous aggregate usage stats (see
    "current_stats" in the response) — pass ?stats_only=true to check
    those without triggering the (credit-costing) diagnostic test calls.
    """
    # Was open to anyone: each visit made ~13 calls to the old Watchmode API
    # (spending its credits) and wrote that API key into the server logs.
    if not ADMIN_KEY or key != ADMIN_KEY:
        raise HTTPException(status_code=403, detail="Invalid or missing key.")
    if stats_only:
        return {"current_stats": _stats, "usage": usage_info()}

    if not WATCHMODE_API_KEY:
        raise HTTPException(status_code=500, detail="WATCHMODE_API_KEY is not configured on the server.")

    def run(params, path="list-titles"):
        try:
            r = httpx.get(f"{WATCHMODE_BASE}/{path}/", params=params, timeout=15)
            return {"status": r.status_code, "body": r.json() if r.status_code == 200 else r.text}
        except Exception as e:
            return {"status": "error", "body": str(e)}

    base = {"apiKey": WATCHMODE_API_KEY, "types": "movie", "regions": "US"}

    result = {
        "test_1_no_filters": run(dict(base)),
        "test_2_netflix_only": run({**base, "source_ids": "203"}),
        "test_3_genre_only": run({**base, "genres": "4"}),
        "real_genre_list": run({"apiKey": WATCHMODE_API_KEY}, path="genres"),
        "test_tv_series": run({"apiKey": WATCHMODE_API_KEY, "types": "tv_series", "regions": "US", "sort_by": "popularity_desc"}),
        # Comparing comma vs pipe for combining Netflix (203) + Disney+ (372).
        # If comma means AND (must be on both), the count will be tiny.
        # If pipe means OR (on either), the count should be much larger.
        "test_sources_comma": run({**base, "source_ids": "203,372"}),
        "test_sources_pipe": run({**base, "source_ids": "203|372"}),
        # Checking the search endpoint before building text search on top of it.
        "test_search": run(
            {"apiKey": WATCHMODE_API_KEY, "search_field": "name", "search_value": "dune"},
            path="search"
        ),
    }

    # Pull out just the first title's raw fields so we can see exactly
    # what list-titles actually returns (vs. what we assumed it returns).
    try:
        first_title = result["test_1_no_filters"]["body"]["titles"][0]
        result["sample_title_raw_fields"] = first_title
        sample_id = first_title["id"]
        result["sample_title_details_raw"] = run(
            {"apiKey": WATCHMODE_API_KEY}, path=f"title/{sample_id}/details"
        )
        result["sample_title_sources_raw"] = run(
            {"apiKey": WATCHMODE_API_KEY, "regions": "US"}, path=f"title/{sample_id}/sources"
        )
        result["all_sources_list_raw"] = run(
            {"apiKey": WATCHMODE_API_KEY}, path="sources"
        )
        tv_title = result["test_tv_series"]["body"]["titles"][0]
        result["sample_tv_raw_fields"] = tv_title
        result["sample_tv_details_raw"] = run(
            {"apiKey": WATCHMODE_API_KEY}, path=f"title/{tv_title['id']}/details"
        )
        # Checking whether Watchmode has a cast/crew endpoint at all, and
        # whether it includes photos, before building any UI around it.
        result["sample_cast_crew_raw"] = run(
            {"apiKey": WATCHMODE_API_KEY}, path=f"title/{sample_id}/cast-crew"
        )
    except Exception as e:
        result["sample_title_raw_fields"] = f"couldn't extract: {e}"

    result["current_stats"] = _stats
    result["usage"] = usage_info()
    return result


@app.get("/api/discover")
async def discover(
    platforms: str = Query("", description="Comma-separated platform ids, e.g. netflix,hbo"),
    moods: str = Query("", description="Comma-separated mood ids, e.g. comedy,romance"),
    region: str = Query("US", description="ISO country code — must be one of the 3 countries configured (US, CA, IN)"),
    limit: int = Query(16, description="How many results to return (MOTN's own page size is fixed ~20; this just truncates)"),
    page: int = Query(1, description="Our own sequential page number — MOTN uses cursor pagination under the hood, walked automatically"),
    content_type: str = Query("movie", description="'movie' or 'tv_series'"),
    order_by: str = Query("popularity_1year", description="Sort order — the frontend randomizes this once per session for variety, since MOTN can't jump to a random page"),
    language: str = Query("en", description="UI language — only en/es/fr/de get passed to MOTN as output_language; pt/hi/pl aren't supported by MOTN so this stays English for the swipe deck (overview translation happens only on the detail view)"),
    min_rating: int = Query(0, ge=0, le=10, description="Optional minimum rating on our 0-10 display scale (0 = no filter). Multiplied by 10 before being sent to MOTN, since MOTN's own rating_min filter is on a 0-100 scale."),
    mode: str = Query("", description="Purely for stats tracking — the frontend sends 'top10' for Top 10 requests specifically. Not used for any actual query logic; order_by already does that job. Exists because order_by=popularity_1year alone can't reliably distinguish a real Top 10 request from regular browsing that happened to randomly land on the same sort order."),
):
    if not MOTN_API_KEY:
        raise HTTPException(status_code=500, detail="MOTN_API_KEY is not configured on the server.")

    motn_language = language if language in MOTN_NATIVE_LANGUAGES else "en"

    region = region.upper() if region.upper() in SUPPORTED_REGIONS else DEFAULT_REGION
    order_by = order_by if order_by in MOTN_ORDER_BY_CHOICES else MOTN_ORDER_BY_CHOICES[0]
    motn_content_type = "series" if content_type == "tv_series" else "movie"

    _stats["total_discover_calls"] += 1
    _stats["content_type_counts"][content_type] += 1
    _stats["region_counts"][region] += 1
    if mode == "top10":
        _stats["total_top10_calls"] += 1
    for p in platforms.split(","):
        if p:
            _stats["platform_counts"][p] += 1
    for m in moods.split(","):
        if m:
            _stats["genre_counts"][m] += 1

    # Platform ids now vary by region (see /api/platforms) rather than a
    # fixed set of 6 — basic sanitization instead of a hardcoded allowlist.
    # MOTN itself just ignores unrecognized catalog ids, so this only needs
    # to guard against obviously malformed input, not validate real ids.
    catalogs = [p for p in platforms.split(",") if p and re.fullmatch(r"[a-z0-9_]+", p)]
    genre_ids = []
    seen_genres = set()
    for m in moods.split(","):
        for g in MOOD_TO_MOTN_GENRES.get(m, []):
            if g not in seen_genres:
                seen_genres.add(g)
                genre_ids.append(g)

    result_cache_key = ("discover_result", tuple(sorted(catalogs)), tuple(genre_ids), region, motn_content_type, order_by, page, limit, motn_language, language, min_rating)
    cached = cache_get(result_cache_key)
    if cached is not None:
        _stats["cache_hits"] += 1
        # Shuffle a copy, not the cached list itself — the cache stays a
        # stable, reusable canonical order; each individual response gets
        # its own fresh shuffle so repeat visits with the same filters
        # (or the same order_by, since there are only 2 choices) don't see
        # an identical lineup every time.
        shuffled = cached["results"].copy()
        random.shuffle(shuffled)
        return {"results": shuffled, "count": len(shuffled)}

    # The poster wallpaper always calls with no platform/mood filter — cache
    # that combination far longer since it's purely decorative.
    is_unfiltered = not platforms and not moods and min_rating == 0
    discover_ttl = 604800 if is_unfiltered else 1200  # 7 days vs 20 minutes

    page_cache_base = ("motn_page", tuple(sorted(catalogs)), tuple(genre_ids), region, motn_content_type, order_by, motn_language, min_rating)

    async def fetch_motn_page(cursor):
        params = {"country": region.lower(), "show_type": motn_content_type}
        if catalogs:
            params["catalogs"] = ",".join(catalogs)
        if genre_ids:
            params["genres"] = ",".join(genre_ids)
            params["genres_relation"] = "or"
        if order_by:
            params["order_by"] = order_by
        if motn_language != "en":
            params["output_language"] = motn_language
        if min_rating > 0:
            params["rating_min"] = str(min_rating * 10)
        if cursor:
            params["cursor"] = cursor

        last_error = None
        async with httpx.AsyncClient(timeout=15) as client:
            for attempt in range(3):
                try:
                    r = await client.get(
                        f"{MOTN_BASE}/shows/search/filters",
                        params=params,
                        headers={"X-API-Key": MOTN_API_KEY},
                    )
                    if r.status_code == 200:
                        _stats["total_motn_api_calls"] += 1
                        record_motn_call()
                        return r.json()
                    last_error = f"MOTN error {r.status_code}: {r.text}"
                except httpx.HTTPError as e:
                    last_error = f"MOTN request failed: {e}"
                await asyncio.sleep(0.8)
        raise HTTPException(status_code=502, detail=last_error or "MOTN request failed after retries")

    # Walk the cursor chain sequentially up to the requested page. In normal
    # use the frontend always requests pages in order (1, then 2, then 3...),
    # so every page except the very first is almost always already cached
    # from a previous request — this loop only does real work on a cache miss.
    page_num = 1
    cursor = None
    page_data = None
    while page_num <= page:
        this_page_key = page_cache_base + (page_num,)
        cached_page = cache_get(this_page_key)
        if cached_page is not None:
            page_data = cached_page
        else:
            page_data = slim_motn_page(await fetch_motn_page(cursor))
            cache_set(this_page_key, page_data, ttl_seconds=discover_ttl)
        cursor = page_data.get("nextCursor")
        if page_num < page and not page_data.get("hasMore"):
            break  # ran out of pages before reaching the requested one
        page_num += 1

    shows = (page_data or {}).get("shows", [])
    results = [build_result_from_motn_show(s) for s in shows[:limit]]

    # Translation used to happen here, eagerly, for every card in every
    # batch — burning up to a whole batch's worth of Groq's 30-req/min free
    # tier on cards that might never even get their summary opened. Moved
    # to /api/translate-overview, called on-demand only when someone
    # actually opens a given card's summary — see that endpoint's docstring.

    response = {"results": results, "count": len(results)}
    cache_set(result_cache_key, response, ttl_seconds=discover_ttl)

    shuffled = results.copy()
    random.shuffle(shuffled)
    return {"results": shuffled, "count": len(shuffled)}



@app.get("/api/recently-added")
async def recently_added(
    platforms: str = Query("", description="Comma-separated platform ids, e.g. netflix,hbo"),
    region: str = Query("US", description="ISO country code — must be one of the 3 countries configured (US, CA, IN)"),
    limit: int = Query(16, description="How many results to return"),
    page: int = Query(1, description="Our own sequential page number — MOTN's Changes endpoint uses cursor pagination under the hood, walked automatically, same as /api/discover"),
    content_type: str = Query("movie", description="'movie' or 'tv_series'"),
    language: str = Query("en", description="UI language"),
):
    """Uses MOTN's /changes endpoint (change_type=new) instead of the regular
    search-by-filters — this reflects when a title actually landed on a
    platform's catalog, not its release date, which is what "Recently Added"
    means to a user (an old movie that just showed up on Hulu still counts).
    Reuses build_result_from_motn_show so the frontend needs zero changes to
    render these results — same shape as /api/discover.
    """
    if not MOTN_API_KEY:
        raise HTTPException(status_code=500, detail="MOTN_API_KEY is not configured on the server.")

    motn_language = language if language in MOTN_NATIVE_LANGUAGES else "en"
    region = region.upper() if region.upper() in SUPPORTED_REGIONS else DEFAULT_REGION
    motn_content_type = "series" if content_type == "tv_series" else "movie"
    _stats["region_counts"][region] += 1

    catalogs = [p for p in platforms.split(",") if p and re.fullmatch(r"[a-z0-9_]+", p)]

    result_cache_key = ("recently_added_result", tuple(sorted(catalogs)), region, motn_content_type, page, limit, motn_language, language)
    cached = cache_get(result_cache_key)
    if cached is not None:
        _stats["cache_hits"] += 1
        shuffled = cached["results"].copy()
        random.shuffle(shuffled)
        return {"results": shuffled, "count": len(shuffled)}

    # Changes reflect real calendar time (something new could land on a
    # platform any hour), so this refreshes far more often than the regular
    # discover cache — 1 hour, not 20 minutes-to-7-days.
    recently_added_ttl = 3600

    page_cache_base = ("motn_changes_page", tuple(sorted(catalogs)), region, motn_content_type, motn_language)

    async def fetch_motn_page(cursor):
        params = {
            "country": region.lower(),
            "change_type": "new",
            "item_type": "show",
            "show_type": motn_content_type,
        }
        if catalogs:
            params["catalogs"] = ",".join(catalogs)
        if motn_language != "en":
            params["output_language"] = motn_language
        if cursor:
            params["cursor"] = cursor

        last_error = None
        async with httpx.AsyncClient(timeout=15) as client:
            for attempt in range(3):
                try:
                    r = await client.get(
                        f"{MOTN_BASE}/changes",
                        params=params,
                        headers={"X-API-Key": MOTN_API_KEY},
                    )
                    if r.status_code == 200:
                        _stats["total_motn_api_calls"] += 1
                        record_motn_call()
                        return r.json()
                    last_error = f"MOTN error {r.status_code}: {r.text}"
                except httpx.HTTPError as e:
                    last_error = f"MOTN request failed: {e}"
                await asyncio.sleep(0.8)
        logger.error("recently-added: MOTN /changes failed after 3 attempts — %s", last_error)
        raise HTTPException(status_code=502, detail=last_error or "MOTN request failed after retries")

    page_num = 1
    cursor = None
    page_data = None
    while page_num <= page:
        this_page_key = page_cache_base + (page_num,)
        cached_page = cache_get(this_page_key)
        if cached_page is not None:
            page_data = cached_page
        else:
            page_data = slim_motn_page(await fetch_motn_page(cursor))
            # Same short-TTL-for-empty reasoning as the result cache below —
            # a page with no changes on it shouldn't get locked in for a
            # full hour if it was actually a transient upstream blip.
            page_has_data = bool(page_data.get("changes"))
            cache_set(this_page_key, page_data, ttl_seconds=recently_added_ttl if page_has_data else 120)
        cursor = page_data.get("nextCursor")
        if page_num < page and not page_data.get("hasMore"):
            break  # ran out of pages before reaching the requested one
        page_num += 1

    changes = (page_data or {}).get("changes", [])
    shows_by_id = (page_data or {}).get("shows", {})

    if not changes:
        # Empty is either genuinely "nothing new right now" or a sign MOTN
        # sent back something other than the expected {"changes": [...],
        # "shows": {...}} shape (e.g. a plan-restriction notice with a 200
        # status, which fetch_motn_page's status_code check wouldn't catch).
        # Logging the raw keys here costs nothing on the happy path and
        # means the next occurrence is diagnosable from Render's log viewer
        # instead of requiring another round of manual testing.
        logger.info(
            "recently-added: empty changes for region=%s catalogs=%s content_type=%s — raw page_data keys: %s, sample: %s",
            region, catalogs, motn_content_type,
            list((page_data or {}).keys()),
            str(page_data)[:500],
        )

    # A show can have more than one change entry on the same page (e.g. it
    # was added on two services the same day) — dedupe while preserving the
    # changes list's own order, which is most-recent-first. That ordering is
    # the entire point of this feature, so unlike /api/discover this
    # response is NOT shuffled before being returned or cached.
    seen_ids = set()
    ordered_shows = []
    for change in changes:
        show_id = change.get("showId")
        if show_id and show_id not in seen_ids and show_id in shows_by_id:
            seen_ids.add(show_id)
            ordered_shows.append(shows_by_id[show_id])

    results = [build_result_from_motn_show(s) for s in ordered_shows[:limit]]

    # Same reasoning as /api/discover — translation moved to the on-demand
    # /api/translate-overview endpoint instead of happening eagerly here
    # for every card in the batch.

    response = {"results": results, "count": len(results)}
    # Don't cache a genuinely empty result at the full 1-hour TTL. An empty
    # response and a transient upstream hiccup (a momentary blip at MOTN,
    # an over-narrow query that happens to match nothing right now, etc.)
    # look identical from here — caching it for a full hour would mean any
    # transient emptiness looks "stuck" for an hour even after the real
    # data would have shown up again. A short TTL still gets the caching
    # benefit for genuinely quiet periods without that downside.
    empty_result_ttl = 120
    cache_set(result_cache_key, response, ttl_seconds=recently_added_ttl if results else empty_result_ttl)

    # Shuffled on the way out (cache stores the canonical recency-ordered
    # list) — otherwise every visitor within the same hour-long cache window
    # would see the exact same order every time they opened this section.
    shuffled = results.copy()
    random.shuffle(shuffled)
    return {"results": shuffled, "count": len(shuffled)}


async def try_youtube_trailer_search(query_title, year):
    """One YouTube search attempt for a given title string, with the same
    relevance sanity-check applied regardless of which title variant is
    being tried. Returns a video_id or None — never raises; a failed
    attempt just means the caller tries the next variant (or gives up)."""
    query = f"{query_title} {year} official trailer" if year else f"{query_title} official trailer"
    params = {
        "key": YOUTUBE_API_KEY,
        "q": query,
        "part": "snippet",
        "type": "video",
        "maxResults": 1,
        "videoEmbeddable": "true",
        "safeSearch": "moderate",
    }
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get(YOUTUBE_SEARCH_BASE, params=params)
    except httpx.HTTPError:
        return None

    if r.status_code != 200:
        return None

    items = r.json().get("items", [])
    if not items or not items[0].get("id", {}).get("videoId"):
        return None

    # Sanity-check the result before trusting it — YouTube's search doesn't
    # guarantee relevance, especially for less-common titles. Require at
    # least one significant word from the searched title to actually appear
    # in the result's video title; if not, treat it as no match.
    result_title = items[0].get("snippet", {}).get("title", "").lower()
    stopwords = {"the", "a", "an", "of", "and", "in", "on", "official", "trailer", "movie", "film", "hd", "4k"}
    significant_words = [
        w for w in re.findall(r"[\w']+", query_title.lower())
        if w not in stopwords and len(w) > 1
    ]
    if not significant_words or any(w in result_title for w in significant_words):
        return items[0]["id"]["videoId"]
    return None


@app.get("/api/trailer")
async def find_trailer(
    title: str = Query(..., description="Movie/show title (display/translated title)"),
    year: str = Query("", description="Release year, improves match accuracy"),
    original_title: str = Query("", description="Native-language original title, when it differs from the display title"),
):
    """Finds one specific, real trailer video via YouTube's search API,
    instead of just linking to a YouTube search results page. Called
    on-demand — only when someone actually opens a title's details and
    taps to watch the trailer, not eagerly for every card in a batch,
    since YouTube's free tier only allows ~100 searches/day and most
    swiped cards never get this far. Cached for 90 days per title+year,
    since a movie's trailer is effectively permanent.

    Tries original_title FIRST when given, before falling back to title.
    This matters for foreign-language films: MOTN's display title is often
    a translated/international title (e.g. "The In-Laws" for the Polish
    film "Teściowie"), but the film's actual trailer on YouTube is almost
    always uploaded under its native-language title — real case that
    surfaced this: searching "The In-Laws 2021 official trailer" matched
    an unrelated Columbo video (a generic English phrase, easy to collide
    with unrelated content), while "Teściowie 2021 official trailer" finds
    the real Polish-language trailer directly.
    """
    if not YOUTUBE_API_KEY:
        return {"video_id": None}

    _stats["total_trailer_calls"] += 1
    cache_key = ("trailer", title.lower().strip(), year, original_title.lower().strip())
    cached = cache_get(cache_key)
    if cached is not None:
        _stats["cache_hits"] += 1
        return cached

    video_id = None
    if original_title and original_title.strip() and original_title.strip().lower() != title.strip().lower():
        video_id = await try_youtube_trailer_search(original_title.strip(), year)
    if video_id is None:
        video_id = await try_youtube_trailer_search(title, year)

    response = {"video_id": video_id}
    cache_set(cache_key, response, ttl_seconds=90 * 86400)
    return response


@app.get("/api/title/{title_id}")
async def get_title(title_id: str, language: str = Query("en", description="UI language")):
    """Fetches full details for one title by its IMDb id — used when someone
    opens a shared favorites link, to resolve each id back into a real,
    current title (poster, description, ratings, etc.). Also the endpoint
    the frontend re-fetches from when viewing a title's full details in a
    language MOTN doesn't natively support, to get a Groq-translated overview."""
    if not MOTN_API_KEY:
        raise HTTPException(status_code=500, detail="MOTN_API_KEY is not configured on the server.")

    motn_language = language if language in MOTN_NATIVE_LANGUAGES else "en"
    needs_groq = language in GROQ_TRANSLATE_LANGUAGES

    cache_key = ("title", title_id, motn_language, language if needs_groq else None)
    cached = cache_get(cache_key)
    if cached is not None:
        _stats["cache_hits"] += 1
        return cached

    async with httpx.AsyncClient(timeout=15) as client:
        try:
            title_params = {}
            if motn_language != "en":
                title_params["output_language"] = motn_language
            r = await client.get(
                f"{MOTN_BASE}/shows/{title_id}",
                params=title_params,
                headers={"X-API-Key": MOTN_API_KEY},
            )
        except httpx.HTTPError as e:
            raise HTTPException(status_code=502, detail=f"MOTN request failed: {e}")
        if r.status_code != 200:
            raise HTTPException(status_code=502, detail=f"MOTN error {r.status_code}: {r.text}")

        _stats["total_motn_api_calls"] += 1
        record_motn_call()

    result = build_result_from_motn_show(r.json())

    translation_ok = True
    if needs_groq and result.get("overview"):
        result["overview"], translation_ok = await translate_overview_via_groq(result["overview"], language)

    # 6 hour TTL — title metadata (description, cast, poster) barely ever
    # changes, so this can be cached far longer than availability/pricing.
    # BUT: if the Groq translation failed and fell back to English, don't
    # bake that into the long cache — this was the actual cause of
    # "translation doesn't happen sometimes" reports. A single transient
    # Groq hiccup (rate limit, timeout) used to get permanently cached as
    # "this title's Polish page is just in English" for a full 6 hours,
    # with no way for it to self-correct until that TTL expired. A short
    # TTL here means the next viewer within a few minutes gets a fresh
    # attempt instead of the same stuck fallback.
    cache_set(cache_key, result, ttl_seconds=21600 if translation_ok else 120)
    return result


# Polish letters that can plausibly take an accent, and what they map to.
# 'z' is ambiguous — both ż and ź exist — so both are offered as candidates
# rather than guessing one.
_PL_ACCENT_MAP = {"s": "ś", "c": "ć", "n": "ń", "l": "ł", "a": "ą", "o": "ó", "e": "ę"}

def generate_pl_accent_variants(text, max_variants=15):
    """Generates candidate accented/capitalized versions of a search query,
    for retrying against MOTN when the plain-typed version returns nothing —
    e.g. Polish "tesciowie" should still find "Teściowie". Tried in order of
    fewest changes first (capitalization alone, then one accent at a time,
    then two at a time, ...), capped at max_variants total so a query that
    genuinely doesn't match anything doesn't burn unbounded extra MOTN calls
    trying every possible accent combination.
    """
    chars = list(text)
    positions = []  # (char index, [original, accented alternative(s)])
    for i, ch in enumerate(chars):
        lower = ch.lower()
        if lower == "z":
            z_upper = ch.isupper()
            positions.append((i, [ch, "Ż" if z_upper else "ż", "Ź" if z_upper else "ź"]))
        elif lower in _PL_ACCENT_MAP:
            accented = _PL_ACCENT_MAP[lower]
            positions.append((i, [ch, accented.upper() if ch.isupper() else accented]))

    # Always try both first-letter cases, regardless of how it was typed.
    # Previously this only ever added capitalization (lowercase-typed query
    # could also try an uppercase-first variant) but never removed it — an
    # uppercase-typed query like "Tesciowie" had no path to ever try
    # "teściowie", which is what MOTN's search actually needed to match.
    # That's why "tesciowie" (lowercase) used to find the title while
    # "Tesciowie" (capitalized, arguably the more natural way to type a
    # proper noun) did not.
    cap_variants = [False, True]
    seen, results = set(), []
    n = len(positions)
    for distance in range(0, n + 1):
        if len(results) >= max_variants:
            break
        for combo in itertools.combinations(range(n), distance):
            if len(results) >= max_variants:
                break
            alt_lists = [positions[idx][1][1:] for idx in combo]
            for alt_combo in (itertools.product(*alt_lists) if alt_lists else [()]):
                if len(results) >= max_variants:
                    break
                new_chars = chars.copy()
                for idx, alt_char in zip(combo, alt_combo):
                    new_chars[positions[idx][0]] = alt_char
                for cap in cap_variants:
                    candidate = "".join(new_chars)
                    if cap:
                        # Flip whichever case the first letter currently is,
                        # rather than assuming it always needs uppercasing.
                        first = candidate[:1]
                        candidate = (first.lower() if first.isupper() else first.upper()) + candidate[1:]
                    if candidate != text and candidate not in seen:
                        seen.add(candidate)
                        results.append(candidate)
                        if len(results) >= max_variants:
                            break
    return results


@app.get("/api/search")
async def search_titles(
    query: str,
    content_type: str = Query("movie", description="'movie' or 'tv_series'"),
    language: str = Query("en", description="UI language — only en/es/fr/de get passed to MOTN"),
    region: str = Query("US", description="ISO country code — required by MOTN's search endpoint"),
):
    """Text search for a specific title, used alongside swiping for when
    someone already knows what they want."""
    if not MOTN_API_KEY:
        raise HTTPException(status_code=500, detail="MOTN_API_KEY is not configured on the server.")

    _stats["total_search_calls"] += 1
    wanted_type = "series" if content_type == "tv_series" else "movie"
    motn_language = language if language in MOTN_NATIVE_LANGUAGES else "en"
    region = region.upper() if region.upper() in SUPPORTED_REGIONS else DEFAULT_REGION

    async def run_motn_search(title_text):
        async with httpx.AsyncClient(timeout=15) as client:
            try:
                search_params = {"title": title_text, "show_type": wanted_type, "country": region.lower()}
                if motn_language != "en":
                    search_params["output_language"] = motn_language
                r = await client.get(
                    f"{MOTN_BASE}/shows/search/title",
                    params=search_params,
                    headers={"X-API-Key": MOTN_API_KEY},
                )
            except httpx.HTTPError as e:
                raise HTTPException(status_code=502, detail=f"MOTN request failed: {e}")
            if r.status_code != 200:
                raise HTTPException(status_code=502, detail=f"MOTN error {r.status_code}: {r.text}")

            _stats["total_motn_api_calls"] += 1
            record_motn_call()
            # Defensive about response shape here — confirmed the filters endpoint
            # wraps results in {"shows": [...]}, but hadn't specifically verified
            # title search does the same before writing this, so handling both
            # possibilities rather than assuming.
            parsed = r.json()
            shows = parsed if isinstance(parsed, list) else parsed.get("shows", [])
        # Defensive filter in case show_type isn't fully respected server-side —
        # matches the old Watchmode implementation's same defensive habit.
        return [
            build_result_from_motn_show(s) for s in shows
            if s.get("showType") == wanted_type
        ][:10]

    results = await run_motn_search(query)

    # Only for Polish, and only when the plain query truly found nothing —
    # this is the actual reported case (typing "tesciowie" without accents
    # failing to find "Teściowie"). Stops at the first variant that returns
    # anything, so this is usually just 1 extra call, not the full 15.
    if not results and language == "pl":
        for variant in generate_pl_accent_variants(query):
            results = await run_motn_search(variant)
            if results:
                break

    return {"results": results, "count": len(results)}


@app.get("/api/titles")
async def get_titles(ids: str, language: str = Query("en", description="UI language — only en/es/fr/de get passed to MOTN. No Groq translation here (a shared list can contain many titles at once, which could burst past Groq's rate limit) — that only happens on individual detail views.")):
    """Fetches multiple titles by IMDb id in one call, used for shared
    favorite links. Firing many separate /api/title/{id} requests from the
    browser at once was overloading Render's free-tier instance and causing
    most of them to silently fail — this does the same fetching server-side
    with capped concurrency and a retry per id, same pattern as /api/discover."""
    if not MOTN_API_KEY:
        raise HTTPException(status_code=500, detail="MOTN_API_KEY is not configured on the server.")

    motn_language = language if language in MOTN_NATIVE_LANGUAGES else "en"
    id_list = [s.strip() for s in ids.split(",") if s.strip()]
    semaphore = asyncio.Semaphore(4)

    async with httpx.AsyncClient(timeout=15) as client:
        async def fetch_one(title_id):
            cache_key = ("title", title_id, motn_language, None)
            cached = cache_get(cache_key)
            if cached is not None:
                _stats["cache_hits"] += 1
                return cached
            async with semaphore:
                for attempt in range(2):
                    try:
                        title_params = {"output_language": motn_language} if motn_language != "en" else {}
                        r = await client.get(
                            f"{MOTN_BASE}/shows/{title_id}",
                            params=title_params,
                            headers={"X-API-Key": MOTN_API_KEY},
                        )
                        if r.status_code == 200:
                            _stats["total_motn_api_calls"] += 1
                            record_motn_call()
                            result = build_result_from_motn_show(r.json())
                            cache_set(cache_key, result, ttl_seconds=21600)
                            return result
                    except httpx.HTTPError:
                        pass
            return None

        results = await asyncio.gather(*[fetch_one(tid) for tid in id_list])

    return {"results": [r for r in results if r]}


async def fetch_motn_show_raw(title_id, region):
    """Fetches a single show's full raw MOTN object by IMDb id, shared and
    cached across any endpoint that needs it (providers, similar-titles) so
    viewing both for the same title only costs one real MOTN call, not two.
    Cached for 24h — a show's genres/metadata don't change day to day, only
    its streaming availability does (which providers extracts from this same
    response but doesn't itself get long-cached, for that reason)."""
    cache_key = ("show_raw", title_id, region)
    cached = cache_get(cache_key)
    if cached is not None:
        _stats["cache_hits"] += 1
        return cached
    async with httpx.AsyncClient(timeout=15) as client:
        try:
            r = await client.get(
                f"{MOTN_BASE}/shows/{title_id}",
                params={"country": region.lower()},
                headers={"X-API-Key": MOTN_API_KEY},
            )
        except httpx.HTTPError as e:
            raise HTTPException(status_code=502, detail=f"MOTN request failed: {e}")
        if r.status_code != 200:
            raise HTTPException(status_code=502, detail=f"MOTN error {r.status_code}: {r.text}")
        _stats["total_motn_api_calls"] += 1
        record_motn_call()
        show = r.json()
    cache_set(cache_key, show, ttl_seconds=86400)
    return show


@app.get("/api/movie/{title_id}/providers")
async def movie_providers(title_id: str, region: str = "US"):
    """title_id is now an IMDb id (e.g. 'tt0068646') — MOTN's /shows/{id}
    endpoint accepts this directly. Kept the URL path name 'title_id' for
    frontend compatibility; the actual identifier type changed in stage 2
    of the Watchmode -> MOTN migration."""
    if not MOTN_API_KEY:
        raise HTTPException(status_code=500, detail="MOTN_API_KEY is not configured on the server.")

    region = region.upper() if region.upper() in SUPPORTED_REGIONS else DEFAULT_REGION

    _stats["total_provider_checks"] += 1

    cache_key = ("providers", title_id, region)
    cached = cache_get(cache_key)
    if cached is not None:
        _stats["cache_hits"] += 1
        return cached

    show = await fetch_motn_show_raw(title_id, region)

    options = show.get("streamingOptions", {}).get(region.lower(), [])

    def clean(s):
        service = s.get("service", {})
        images = service.get("imageSet", {})
        price = s.get("price") or {}
        return {
            "name": service.get("name"),
            "logo_url": images.get("darkThemeImage") or images.get("whiteImage"),
            "price": price.get("formatted"),  # a ready-to-display string like "3.99 USD" — already includes currency
            "format": s.get("quality"),
            "web_url": s.get("link"),  # a real deep link to the title's page on the service
        }

    subscription = [clean(s) for s in options if s.get("type") == "subscription"]
    rent = [clean(s) for s in options if s.get("type") == "rent"]
    buy = [clean(s) for s in options if s.get("type") == "buy"]
    free = [clean(s) for s in options if s.get("type") == "free"]

    # De-duplicate by name within each group — a service can appear multiple
    # times for different video qualities (SD/HD/4K); keep the first seen.
    def dedupe(items):
        seen = set()
        out = []
        for i in items:
            if i["name"] in seen:
                continue
            seen.add(i["name"])
            out.append(i)
        return out

    response = {
        "subscription": dedupe(subscription),
        "rent": dedupe(rent),
        "buy": dedupe(buy),
        "free": dedupe(free),
    }
    # 1 hour TTL — pricing/availability doesn't shift fast enough to justify
    # a fresh call on every single "final pick" view of the same title.
    cache_set(cache_key, response, ttl_seconds=3600)
    return response


@app.get("/api/similar/{title_id}")
async def similar_titles(
    title_id: str,
    platforms: str = Query("", description="Comma-separated platform ids — same catalogs the person already selected"),
    region: str = Query("US"),
    content_type: str = Query("movie", description="'movie' or 'tv_series'"),
    language: str = Query("en"),
    limit: int = Query(12),
):
    """"Similar to X" — genre-based, not true content-similarity (MOTN has
    no recommendations endpoint of its own; that would need a second data
    source like TMDB layered on top, a bigger separate step). This looks up
    the title's own genres, then searches for other titles sharing at least
    one of them on the same platforms — same underlying mechanism as mood
    filtering elsewhere in this file, just genre-seeded by an existing title
    instead of a person's mood pick.
    """
    if not MOTN_API_KEY:
        raise HTTPException(status_code=500, detail="MOTN_API_KEY is not configured on the server.")

    region = region.upper() if region.upper() in SUPPORTED_REGIONS else DEFAULT_REGION
    motn_language = language if language in MOTN_NATIVE_LANGUAGES else "en"
    motn_content_type = "series" if content_type == "tv_series" else "movie"
    catalogs = [p for p in platforms.split(",") if p and re.fullmatch(r"[a-z0-9_]+", p)]

    cache_key = ("similar", title_id, tuple(sorted(catalogs)), region, motn_content_type, motn_language, language, limit)
    cached = cache_get(cache_key)
    if cached is not None:
        _stats["cache_hits"] += 1
        shuffled = cached["results"].copy()
        random.shuffle(shuffled)
        return {"results": shuffled}

    show = await fetch_motn_show_raw(title_id, region)
    genre_ids = [g.get("id") for g in show.get("genres", []) if g.get("id")]
    if not genre_ids:
        response = {"results": []}
        cache_set(cache_key, response, ttl_seconds=86400)
        return response

    params = {
        "country": region.lower(),
        "show_type": motn_content_type,
        "genres": ",".join(genre_ids),
        "genres_relation": "or",
        "order_by": "rating",
    }
    if catalogs:
        params["catalogs"] = ",".join(catalogs)
    if motn_language != "en":
        params["output_language"] = motn_language

    async with httpx.AsyncClient(timeout=15) as client:
        try:
            r = await client.get(
                f"{MOTN_BASE}/shows/search/filters",
                params=params,
                headers={"X-API-Key": MOTN_API_KEY},
            )
        except httpx.HTTPError as e:
            raise HTTPException(status_code=502, detail=f"MOTN request failed: {e}")
        if r.status_code != 200:
            raise HTTPException(status_code=502, detail=f"MOTN error {r.status_code}: {r.text}")
        _stats["total_motn_api_calls"] += 1
        record_motn_call()
        data = r.json()

    results = []
    for s in data.get("shows", []):
        if s.get("imdbId") == title_id:
            continue  # never recommend the title itself
        results.append(build_result_from_motn_show(s))
        if len(results) >= limit:
            break

    response = {"results": results}
    # Same 24h reasoning as the raw-show cache above — a title's set of
    # genre-mates doesn't meaningfully shift day to day.
    cache_set(cache_key, response, ttl_seconds=86400)

    # Shuffled on the way out — otherwise the same title always showed the
    # exact same top-rated genre-mates in the exact same order every time.
    shuffled = results.copy()
    random.shuffle(shuffled)
    return {"results": shuffled}
