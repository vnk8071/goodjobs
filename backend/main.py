import asyncio
import hmac
import json
import os
import re
import time
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from starlette.concurrency import run_in_threadpool
from starlette.routing import Route, WebSocketRoute
from pydantic import BaseModel, Field
import strawberry
from strawberry.fastapi import GraphQLRouter
from src.graphql_schema import schema
from mcp_app import ApiKeyGuard, build_mcp

from src.cache import (
    cache_get,
    cache_set,
    cache_fuzzy_get,
    cache_preserve_posted_dates,
    cache_touch,
    get_redis,
    is_vn_cache_key,
    vector_mark_nonwarmup_seen,
    embedded_links_filter,
    embedded_links_add,
    cache_get_all_keys,
    cache_get_ts,
    warmup_heartbeat_get,
)
from src.constants import MAX_CONCURRENT, ADMIN_SECRET, RECENT_DAYS
from src.concurrency import (
    get_chromium_sem as _get_chromium_sem,
    LIGHT_LISTING_SITES as _LIGHT_LISTING,
    LIGHT_DETAIL_SITES as _LIGHT_DETAIL,
)
from src.logger import log_search, log_app
from src import apikeys
from src import admin_auth
from src.analytics import TZ_ICT, read_search_entries, summarize, day_detail
from src.utils import timed_scrape, _strip_html
from src.matching import (
    title_matches,
    title_matches_any_anchor,
    title_matches_loose,
    is_remote_job,
    extract_skills,
    posted_ts,
    posted_relative,
    strip_level,
    strip_generic_role,
    correct_keyword_typos,
    normalize_keyword,
    canonical_location,
    normalize_posted_fields,
    _LEVEL_WORDS,
    LEVEL_SYNONYMS,
)
from src.models import Job, ScrapeRequest, SubmissionRequest, ChatRequest, JobDetailsRequest
from src.intent import suggest_query, record_search, classify_and_extract, normalize_city, ai_status
from src.chat import answer_job_question, check_chat_rate_limit
from src.ratelimit import check_rate_limit, ip_active_inc, ip_active_dec
from src.submissions import (
    create_submission,
    list_pending,
    approve,
    reject,
    check_rate_limit as check_submission_rate_limit,
    search_submissions,
    validate_submission,
    list_approved_as_jobs,
)
from src.scrapers import *
from src.vector import (
    ensure_index,
    search as vector_search,
    upsert_jobs,
    score_jobs_by_embedding,
)
from src.warmup import (
    warmup,
    _WARMUP_LOCATIONS,
    _WARMUP_KEYWORDS,
    _scrape_keyword,
    get_warmup_keywords,
    add_warmup_keyword,
    remove_warmup_keyword,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Start the background warmup task on application startup."""
    # The remote MCP server's session manager must be running for /mcp to serve
    # requests; it is closed on shutdown, together with the tasks below.
    async with _mcp.session_manager.run():
        log_app("Application starting...")
        try:
            asyncio.create_task(warmup(_executor, _light_executor, _SCRAPERS))
            log_app("Warmup task scheduled")
        except Exception as e:
            log_app(f"Failed to start warmup task: {e}")
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(None, ensure_index)
        yield
    log_app("Application shutting down")


app = FastAPI(title="Job Scraper API", lifespan=lifespan, docs_url=None, redoc_url=None)

_ALLOWED_ORIGINS = [
    "http://localhost",
    "http://localhost:80",
    "http://localhost:5173",
    "https://goodjobs.io.vn",
    "https://www.goodjobs.io.vn",
    "https://vnk8071.github.io",
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=_ALLOWED_ORIGINS,
    allow_methods=["*"],
    allow_headers=["*"],
)

_executor = ThreadPoolExecutor(max_workers=6)
# Separate lane for requests-only scrapers so they aren't starved waiting behind
# slow Chromium scrapers in the shared pool. Near-zero CPU/RAM, so first results
# (e.g. ViecOi) paint in 1-3s instead of ~14s. Also carries LinkedIn's detail pass,
# which holds a thread for its per-job cooldowns, hence a few more workers.
_light_executor = ThreadPoolExecutor(max_workers=4)
# Embedding (vector) calls get their own small lane: a semantic search can hold a
# worker for many seconds, and the light lane is needed by LinkedIn/ViecOi
# listings and LinkedIn's detail pass. A wait_for timeout frees the coroutine,
# not the thread, so sharing would let a burst starve the scrapers.
_semantic_executor = ThreadPoolExecutor(max_workers=2)
# Chromium concurrency gate and the light-lane site sets now live in
# src/concurrency.py, shared with warmup.py — see that module for why.


_MAX_CONCURRENT = int(os.getenv("MAX_CONCURRENT_SCRAPES", str(MAX_CONCURRENT)))
_scrape_sem: asyncio.Semaphore | None = None
_warmup_sem: asyncio.Semaphore | None = None
_queue_count = 0


def _get_sem() -> asyncio.Semaphore:
    """Return the global scrape semaphore, creating it on first call."""
    global _scrape_sem
    if _scrape_sem is None:
        _scrape_sem = asyncio.Semaphore(_MAX_CONCURRENT)
    return _scrape_sem


# Agent search (/scrape): per-site and detail-pass hard timeouts, mirroring the
# /scrape-stream pattern so a hung browser call can't leak a chromium permit.
_AGENT_SITE_TIMEOUT = 45.0
_AGENT_DETAIL_TIMEOUT = 90.0
# Cap on LinkedIn detail-page fetches per agent search: the detail pass costs
# ~5s + ~2s per job, so this must fit inside _AGENT_DETAIL_TIMEOUT (a timed-out
# pass keeps its light-lane thread working) — 8 jobs ≈ 21s + fetches.
_AGENT_DETAIL_MAX_JOBS = 8
_AGENT_COUNTRIES = {"VN", "US", "UK", "SG"}
# Caps concurrent agent live scrapes so a burst of unique agent keywords can never
# hold every global scrape slot and starve /scrape-stream (the web UI).
_AGENT_LIVE_CONCURRENCY = int(os.getenv("AGENT_LIVE_CONCURRENCY", "2"))
_agent_live_sem: asyncio.Semaphore | None = None
# Single-flight: concurrent identical live scrapes share one detached task.
_agent_inflight: dict[tuple[str, str, str], asyncio.Task] = {}


def _get_agent_live_sem() -> asyncio.Semaphore:
    """Cap concurrent agent live scrapes so they can never take every global scrape slot."""
    global _agent_live_sem
    if _agent_live_sem is None:
        _agent_live_sem = asyncio.Semaphore(max(1, _AGENT_LIVE_CONCURRENCY))
    return _agent_live_sem


def _get_warmup_sem() -> asyncio.Semaphore:
    """Return the warmup semaphore, capped at MAX_CONCURRENT-1 to reserve 1 slot for user requests."""
    global _warmup_sem
    if _warmup_sem is None:
        _warmup_sem = asyncio.Semaphore(max(1, _MAX_CONCURRENT - 1))
    return _warmup_sem


def _refresh_posted_times(jobs: list[dict]) -> None:
    """Recalculate the 'posted' relative time string for all jobs from their posted_ts."""
    for j in jobs:
        if "posted_ts" in j:
            j["posted"] = posted_relative(j["posted_ts"])


def _get_related_keywords(cache_keyword: str) -> list[str]:
    """Return the canonical cache key. All alias jobs are stored in the canonical cache."""
    return [cache_keyword.lower()]


async def _fetch_vector_supplement(
    query: str,
    seen_links: set[str],
    location: str,
    warmup_keywords: list[str],
    top_k: int = 20,
) -> list[dict]:
    """Search Vectorize and hydrate full job dicts from all cached keys at the user's location.

    Searches warmup keys first, then scans all jobs:{kw}:{location} keys for remaining matches.
    Excludes links already in seen_links. No cross-location fallback.
    """
    loop = asyncio.get_event_loop()
    try:
        matches = await asyncio.wait_for(
            loop.run_in_executor(_semantic_executor, vector_search, query, top_k),
            timeout=30,
        )
    except asyncio.TimeoutError:
        log_app("[vector] supplement search timed out", "WARNING")
        return []
    except Exception as e:
        log_app(f"[vector] supplement search error: {e}", "ERROR")
        return []
    if not matches:
        return []

    target = {
        m["link"]: m["score"]
        for m in matches
        if m.get("link") and m["link"] not in seen_links
    }
    if not target:
        return []

    try:
        redis = get_redis()
    except Exception as e:
        log_app(f"[vector] Redis unavailable for hydration: {e}", "ERROR")
        return []

    hydrated: list[dict] = []

    async def _hydrate_from_key(key: str) -> None:
        if not target:
            return
        raw = await redis.get(key)
        if not raw:
            return
        try:
            data = json.loads(raw)
            age_cutoff = time.time() - RECENT_DAYS * 86400
            for job in data.get("jobs", []):
                link = job.get("link", "")
                if link in target and job.get("posted_ts", 0) >= age_cutoff:
                    job["_vector_score"] = target.pop(link)
                    job["_from_vector"] = True
                    hydrated.append(job)
        except Exception:
            pass

    for kw in warmup_keywords:
        await _hydrate_from_key(f"jobs:{kw.lower()}:{location.lower()}")

    if target:
        loc_pattern = f"jobs:*:{location.lower()}"
        warmup_keys = {
            f"jobs:{kw.lower()}:{location.lower()}" for kw in warmup_keywords
        }
        async for key in redis.scan_iter(loc_pattern):
            key_str = key.decode() if isinstance(key, bytes) else key
            if key_str not in warmup_keys:
                await _hydrate_from_key(key_str)
            if not target:
                break

    hydrated.sort(key=lambda j: j["_vector_score"], reverse=True)
    return hydrated


_SCRAPERS = {
    "linkedin": scrape_linkedin,
    "itviec": scrape_itviec,
    "topcv": scrape_topcv,
    "vietnamworks": scrape_vietnamworks,
    "topdev": scrape_topdev,
    # "indeed":       scrape_indeed,
    "careerviet": scrape_careerviet,
    "jobsgo": scrape_jobsgo,
    "careerlink": scrape_careerlink,
    "glints": scrape_glints,
    "viecoi": scrape_viecoi,
    "techjobs": scrape_techjobs,
    "xomdata": scrape_xomdata,
    "google": scrape_google,
}

_GLOBAL_SCRAPERS = {
    "linkedin": scrape_linkedin,
    "remoteok": scrape_remoteok,
    "weworkremotely": scrape_weworkremotely,
    "glassdoor": scrape_glassdoor,
}


def _global_scraper_registry(country: str) -> dict:
    """Build the global scraper registry for one request, binding `country` into
    the scrapers (indeed, glassdoor) whose target domain/region depends on it."""
    registry = dict(_GLOBAL_SCRAPERS)
    registry["indeed"] = lambda kw, loc: scrape_indeed(kw, loc, country=country)
    registry["glassdoor"] = lambda kw, loc: scrape_glassdoor(kw, loc, country=country)
    if country == "US":
        # US-only sources: USAJOBS is federal-government-specific, Dice is a
        # US-market board with no equivalent UK/SG presence — unlike
        # LinkedIn/Indeed/Glassdoor, which already serve all three countries.
        registry["usajobs"] = scrape_usajobs
        registry["dice"] = scrape_dice
    return registry


# Initial supported non-VN countries only (US/UK/SG) — matches _INDEED_DOMAINS
# and _GLASSDOOR_LOC_IDS. A handful of major cities per country; unrecognized
# text (including every VN city) defaults to VN. Same lightweight-lookup-table
# pattern as linkedin.py's _LINKEDIN_LOCATION_MAP — extend this list rather
# than trying to cover "every city" up front.
_GLOBAL_CITY_COUNTRY: dict[str, str] = {
    # United States
    "new york": "US", "new york city": "US", "nyc": "US",
    "san francisco": "US", "los angeles": "US", "seattle": "US",
    "austin": "US", "chicago": "US", "boston": "US",
    # United Kingdom
    "london": "UK", "manchester": "UK", "edinburgh": "UK", "birmingham": "UK",
    # Singapore
    "singapore": "SG",
    # Brazil — mirrors the city set in linkedin.py's _LINKEDIN_LOCATION_MAP.
    # indeed/glassdoor have no BR domain/loc-id mapped yet, so they no-op for
    # this country (same graceful skip as any other unmapped country); only
    # linkedin/remoteok/weworkremotely serve these searches for now.
    "brasil": "BR", "brazil": "BR", "remoto": "BR",
    "sao paulo": "BR", "são paulo": "BR", "sp": "BR", "sampa": "BR",
    "guarulhos": "BR", "osasco": "BR", "barueri": "BR", "alphaville": "BR",
    "santo andre": "BR", "santo andré": "BR",
    "sao bernardo do campo": "BR", "são bernardo do campo": "BR", "sbc": "BR",
    "sao caetano do sul": "BR", "são caetano do sul": "BR",
    "diadema": "BR", "maua": "BR", "mauá": "BR",
    "mogi das cruzes": "BR", "jundiai": "BR", "jundiaí": "BR",
    "campinas": "BR", "sorocaba": "BR", "santos": "BR",
    "sao jose dos campos": "BR", "são josé dos campos": "BR", "sjc": "BR",
    "ribeirao preto": "BR", "ribeirão preto": "BR",
    "sao jose do rio preto": "BR", "são josé do rio preto": "BR",
    "piracicaba": "BR", "bauru": "BR", "taubate": "BR", "taubaté": "BR",
    "franca": "BR", "americana": "BR", "indaiatuba": "BR",
    "cotia": "BR", "itapevi": "BR", "carapicuiba": "BR", "carapicuíba": "BR",
    "taboao da serra": "BR", "taboão da serra": "BR",
    "embu das artes": "BR", "ribeirao pires": "BR", "ribeirão pires": "BR",
    "sao roque": "BR", "são roque": "BR", "atibaia": "BR",
    "mairipora": "BR", "mairiporã": "BR", "aruja": "BR", "arujá": "BR",
    "franco da rocha": "BR", "caieiras": "BR",
}


def _resolve_country(location: str) -> str:
    """Infer which country registry to route a search to from free-text city input.

    Only the initially-supported non-VN countries (US/UK/SG) are recognized —
    anything else, including every VN city, defaults to "VN".
    """
    key = (location or "").strip().lower()
    return _GLOBAL_CITY_COUNTRY.get(key, "VN")


async def _agent_live_scrape(
    keyword: str, cache_keyword: str, location: str, country: str
) -> list[dict]:
    """Run every scraper for one agent search behind the shared Chromium gate.

    Same protections as /scrape-stream: light sites on the light executor,
    Chromium sites behind the chromium semaphore with a hard per-site timeout.
    Returns the filtered, enriched job list (not yet cached-time refreshed).
    """
    loop = asyncio.get_running_loop()
    chromium_sem = _get_chromium_sem()
    registry = _SCRAPERS if country == "VN" else _global_scraper_registry(country)

    async def _run_site(site: str, fn) -> list[dict]:
        try:
            if site in _LIGHT_LISTING:
                return await asyncio.wait_for(
                    loop.run_in_executor(
                        _light_executor, timed_scrape, site, fn, cache_keyword, location
                    ),
                    timeout=_AGENT_SITE_TIMEOUT,
                )
            async with chromium_sem:
                return await asyncio.wait_for(
                    loop.run_in_executor(
                        _executor, timed_scrape, site, fn, cache_keyword, location
                    ),
                    timeout=_AGENT_SITE_TIMEOUT,
                )
        except asyncio.TimeoutError:
            log_app(f"[agent-search] {site} timed out", "WARNING")
            return []
        except Exception as e:
            log_app(f"[agent-search] {site} error: {e!r}", "ERROR")
            return []

    results = list(
        await asyncio.gather(*(_run_site(s, f) for s, f in registry.items()))
    )
    if country == "VN":
        results.append(await search_submissions(cache_keyword, location))

    jobs: list[dict] = []
    linkedin_jobs: list[dict] = []
    for result in results:
        if not isinstance(result, list):
            continue
        for j in result:
            if title_matches(j.get("title", ""), keyword):
                j["posted_ts"] = posted_ts(j)
                jobs.append(j)
                if j.get("source") == "LinkedIn":
                    linkedin_jobs.append(j)

    if linkedin_jobs:
        # scrape_linkedin_details mutates the job dicts in place; on timeout keep
        # the listing data we already have rather than dropping the jobs. Only a
        # bounded batch goes to the detail pass: the light lane also serves the
        # LinkedIn/ViecOi listings, and a timed-out call keeps its thread working.
        try:
            await asyncio.wait_for(
                loop.run_in_executor(
                    _light_executor,
                    scrape_linkedin_details,
                    linkedin_jobs[:_AGENT_DETAIL_MAX_JOBS],
                ),
                timeout=_AGENT_DETAIL_TIMEOUT,
            )
        except asyncio.TimeoutError:
            log_app("[agent-search] linkedin details timed out", "WARNING")

    for j in jobs:
        j["skills"] = extract_skills(j.get("title", ""), j.get("description", ""))

    await cache_preserve_posted_dates(cache_keyword, location, jobs, country=country)
    await cache_set(
        cache_keyword,
        location,
        [j for j in jobs if j.get("source") != "Direct"],
        time.time(),
        country=country,
    )
    return jobs


async def _agent_search(
    keyword: str, location: str, country: str = "VN", allow_live: bool = True
) -> tuple[list[dict], str]:
    """Cache-first search for agent callers; returns (jobs, source) with source in {"cache", "live", "miss"}."""
    keyword = keyword.strip()
    if not keyword:
        raise ValueError("keyword is required")

    location = canonical_location(location)
    country = (country or "VN").strip().upper()
    if country not in _AGENT_COUNTRIES:
        raise ValueError("country must be one of VN, US, UK, SG")
    if country == "VN":
        country = _resolve_country(location)

    # Rely on AI suggestion flow for typo handling; avoid hardcoded corrections.
    keyword_normalized = " ".join(
        re.sub(r"\d+", " ", normalize_keyword(keyword)).split()
    )
    cache_keyword = strip_level(keyword_normalized)

    kw_words_lower = set(keyword_normalized.lower().split())
    requested_levels = kw_words_lower & _LEVEL_WORDS
    has_level = bool(requested_levels)
    match_keyword = cache_keyword if has_level else keyword
    match_fn = title_matches if has_level else title_matches_loose

    all_cached_jobs: list[dict] = []
    related_keywords = _get_related_keywords(cache_keyword)
    for related_kw in related_keywords:
        cached = await cache_get(related_kw, location, country=country)
        if cached:
            all_cached_jobs.extend(cached[0])

    if all_cached_jobs:
        log_app(
            f"cache hit — {len(all_cached_jobs)} jobs from {len(related_keywords)} related keywords (/scrape)"
        )
        cached_by_link = {j.get("link"): j for j in all_cached_jobs}
        unique_jobs = [
            j
            for j in cached_by_link.values()
            if match_fn(j.get("title", ""), match_keyword)
        ]
        for j in unique_jobs:
            if has_level:
                title_lower = j.get("title", "").lower()
                j["level_match"] = any(lvl in title_lower for lvl in requested_levels)
        log_app(
            f"level filter: {keyword!r} → {cache_keyword!r}, {len(unique_jobs)} jobs after filtering"
        )
        _refresh_posted_times(unique_jobs)
        return unique_jobs, "cache"

    if not allow_live:
        return [], "miss"

    key = (cache_keyword.lower(), location.lower(), country)
    task = _agent_inflight.get(key)
    if task is None:
        # One detached task per key, awaited by every caller through shield(), so
        # no caller's cancellation (e.g. a client disconnect) can cancel the
        # shared scrape for the others; its result still populates the cache.
        async def _run() -> list[dict]:
            # Agent cap outside, global slot inside: an agent waiting for its own
            # cap must never be holding a global scrape slot the UI needs.
            async with _get_agent_live_sem():
                async with _get_sem():
                    return await _agent_live_scrape(
                        keyword, cache_keyword, location, country
                    )

        task = asyncio.create_task(_run())
        _agent_inflight[key] = task

        def _done(t: asyncio.Task) -> None:
            _agent_inflight.pop(key, None)
            if not t.cancelled():
                t.exception()  # mark retrieved; callers re-raise it themselves

        task.add_done_callback(_done)

    shared = await asyncio.shield(task)

    # The shared scrape was filtered with the starter's keyword (and cached that
    # way), so re-apply this caller's own matcher — same rule as the cache path.
    # De-duplicate by link across sources (first wins), also like the cache path.
    # Copy the dicts: level_match/posted are per-caller and the shared list is
    # also the cache payload handed to any concurrent joiner.
    unique = list({j.get("link"): j for j in shared}.values())
    jobs = [
        dict(j) for j in unique if match_fn(j.get("title", ""), match_keyword)
    ]
    for j in jobs:
        if has_level:
            title_lower = j.get("title", "").lower()
            j["level_match"] = any(lvl in title_lower for lvl in requested_levels)
    _refresh_posted_times(jobs)
    return jobs, "live"


NON_WARMUP_ENRICH_LIMIT = 10
# Max seconds the post-listing drain waits for a site's next enriched job before
# abandoning that site's enrichment (covers LinkedIn's 429 back-off of up to ~90s).
ENRICH_IDLE_TIMEOUT = 120.0
_active_bg_rescrapes: set[str] = set()
_active_bg_rescrapes_lock = asyncio.Lock()


def _is_warmup_keyword(keyword: str) -> bool:
    """Return True if keyword (case-insensitive) is in the hardcoded warmup list."""
    return keyword.lower().strip() in {kw.lower().strip() for kw in _WARMUP_KEYWORDS}


async def _background_rescrape(
    keyword: str, location: str, last_fetched_ts: float
) -> None:
    """Background re-scrape for a non-warmup cache hit.

    Runs the full scrape+enrich cycle using the existing _scrape_keyword() from warmup,
    but caps description enrichment at NON_WARMUP_ENRICH_LIMIT per site.
    Uses the warmup semaphore to avoid overloading the executor.
    """
    key = f"{keyword.lower()}:{location.lower()}"
    async with _active_bg_rescrapes_lock:
        if key in _active_bg_rescrapes:
            log_app(
                f"[bg-rescrape] already in progress for {keyword!r}/{location!r}, skipping"
            )
            return
        _active_bg_rescrapes.add(key)
    sem = _get_warmup_sem()
    async with sem:
        loop = asyncio.get_event_loop()
        try:
            log_app(f"[bg-rescrape] starting for {keyword!r}/{location!r}")
            await _scrape_keyword(
                keyword,
                location,
                loop,
                _executor,
                _light_executor,
                _SCRAPERS,
                last_fetched_ts=last_fetched_ts,
                enrich_limit=NON_WARMUP_ENRICH_LIMIT,
            )
        except Exception as e:
            log_app(f"[bg-rescrape] error for {keyword!r}/{location!r}: {e}", "ERROR")
        finally:
            async with _active_bg_rescrapes_lock:
                _active_bg_rescrapes.discard(key)


@app.get("/")
@app.get("/health")
def health():
    """Health check endpoint."""
    return {"status": "ok", "service": "good jobs"}


_WARMUP_STALE_THRESHOLD = 600  # seconds — 5 missed heartbeats (_HEARTBEAT_INTERVAL=120s)


@app.get("/warmup/heartbeat")
async def warmup_heartbeat():
    """Report whether the warmup scheduler's event loop is still alive.

    /health only proves the HTTP server responds. The warmup loop runs as its own
    background task and can silently die or deadlock while the rest of the app keeps
    serving requests fine (the 2026-09-10 incident: outbound calls hung ~19h with zero
    related errors). This is what a cron/watchdog check should poll instead.
    """
    ts = await warmup_heartbeat_get()
    if ts is None:
        return {"last_heartbeat_ts": None, "age_seconds": None, "stale": None}
    age = time.time() - ts
    return {
        "last_heartbeat_ts": ts,
        "age_seconds": round(age, 1),
        "stale": age > _WARMUP_STALE_THRESHOLD,
    }


async def _cache_status_data() -> dict:
    now = time.time()
    STALE_THRESHOLD = 7200
    keys = []
    stale_count = 0
    for kw in await get_warmup_keywords():
        for loc in _WARMUP_LOCATIONS:
            # Use lightweight TS key — avoids deserialising full job payloads.
            fetched_ts = await cache_get_ts(kw, loc) or 0.0
            is_missing = fetched_ts == 0.0
            # We still need job_count, but only load if the key exists.
            job_count = 0
            if not is_missing:
                existing = await cache_get(kw, loc)
                job_count = len(existing[0]) if existing else 0
            if fetched_ts:
                age = int(now - fetched_ts)
                if age < 3600:
                    fetched_ago = f"{age // 60}m ago"
                elif age < 86400:
                    fetched_ago = f"{age // 3600}h {(age % 3600) // 60}m ago"
                else:
                    fetched_ago = f"{age // 86400}d ago"
            else:
                fetched_ago = "never"
            is_stale = is_missing or (now - fetched_ts >= STALE_THRESHOLD)
            if is_stale:
                stale_count += 1
            keys.append(
                {
                    "keyword": kw,
                    "location": loc,
                    "missing": is_missing,
                    "stale": is_stale,
                    "fetched_ago": fetched_ago,
                    "job_count": job_count,
                }
            )
    return {
        "total": len(keys),
        "missing": sum(1 for k in keys if k["missing"]),
        "stale": stale_count,
        "keys": keys,
    }


@app.get("/cache/status")
async def cache_status():
    """Report status of all cache keys."""
    return await _cache_status_data()


class ApiKeyCreate(BaseModel):
    name: str
    contact: str = ""
    calls_per_day: int | None = None
    live_per_day: int | None = None


class AdminLogin(BaseModel):
    username: str = Field(max_length=100)
    password: str = Field(max_length=200)


class AgentText(BaseModel):
    text: str = Field(min_length=1, max_length=4000)


class AgentCity(BaseModel):
    text: str = Field(min_length=1, max_length=120)


async def require_admin(
    response: Response,
    authorization: str = Header(default=""),
    x_admin_secret: str = Header(default=""),
) -> None:
    """Admin gate: a login session (Bearer gjs_…) or the X-Admin-Secret header; never the URL."""
    if not ADMIN_SECRET and not admin_auth.accounts_configured():
        raise HTTPException(status_code=503, detail="Admin API disabled: no admin account or ADMIN_SECRET configured")
    ok = False
    if authorization.startswith("Bearer " + admin_auth.SESSION_PREFIX):
        ok = await admin_auth.get_session(authorization[7:].strip()) is not None
    elif x_admin_secret and ADMIN_SECRET:
        ok = hmac.compare_digest(x_admin_secret.encode(), ADMIN_SECRET.encode())
    if not ok:
        raise HTTPException(status_code=403, detail="Forbidden")
    # Auth is header-only, so the URL alone must never serve a cached admin response.
    response.headers["Cache-Control"] = "no-store, private"


async def require_api_key(
    x_api_key: str = Header(default=""), authorization: str = Header(default="")
) -> dict:
    """Agent API gate: key in X-API-Key or Authorization: Bearer, never in the URL."""
    raw = x_api_key.strip() or (authorization[7:].strip() if authorization.startswith("Bearer ") else "")
    record = await apikeys.verify_key(raw)
    if record is None:
        raise HTTPException(status_code=401, detail="A valid API key is required. See README: Request an API key.")
    return record


# Trimmed job shape for agent responses: just what an agent can act on (no
# description, no internal fields), which keeps /v1 payloads small.
_AGENT_JOB_FIELDS = ("title", "company", "location", "source", "posted", "posted_date", "link", "skills", "salary")


def _agent_job(j: dict) -> dict:
    return {k: j.get(k) for k in _AGENT_JOB_FIELDS}


def _validate_agent_query(keyword: str, country: str) -> None:
    """Reject an agent query before any quota is spent on it."""
    if not keyword.strip():
        raise HTTPException(status_code=400, detail="keyword is required")
    if (country or "VN").strip().upper() not in _AGENT_COUNTRIES:
        raise HTTPException(status_code=400, detail="country must be one of VN, US, UK, SG")


async def _charge(record: dict, kind: str) -> None:
    """Spend one unit of an API key's daily quota, or 429."""
    allowed, used, limit = await apikeys.consume(record, kind)
    if not allowed:
        raise HTTPException(status_code=429, detail=f"Daily {kind} quota reached ({limit}/day). It resets at midnight ICT.")


# GraphQL returns the same cached jobs as /v1/jobs/search (descriptions included),
# so it sits behind the same API-key gate and spends one call per request (the
# schema also limits aliases/depth so one request can't fan out). No GraphiQL page.
async def _graphql_call(record: dict = Depends(require_api_key)) -> None:
    await _charge(record, "calls")


graphql_app = GraphQLRouter(schema, graphql_ide=None, subscription_protocols=())
# Strawberry registers a /graphql WebSocket route unconditionally (this version has
# no subscriptions), and the API-key/quota dependency would only run once per
# connection — a client could then run unlimited operations over that socket. Drop
# the route so GraphQL is HTTP-only.
graphql_app.routes = [r for r in graphql_app.routes if not isinstance(r, WebSocketRoute)]
app.include_router(graphql_app, prefix="/graphql", dependencies=[Depends(_graphql_call)])


@app.post("/admin/login")
async def admin_login(body: AdminLogin, request: Request, response: Response):
    """Admin login: username + password → short-lived session token."""
    ip = (
        request.headers.get("CF-Connecting-IP")
        or request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
        or (request.client.host if request.client else "unknown")
    )
    if not admin_auth.accounts_configured():
        raise HTTPException(status_code=503, detail="Admin login disabled: no admin account configured")
    # Reserve before hashing: the attempt is counted whether or not it succeeds,
    # so parallel guesses cannot all slip past a pre-check.
    if not await admin_auth.reserve_attempt(ip):
        log_app(f"[admin-login] blocked login from {ip[:64]!r}", "WARNING")
        raise HTTPException(
            status_code=429,
            detail="Too many failed logins. Try again later.",
            headers={"Cache-Control": "no-store, private"},
        )
    # scrypt is CPU/RAM-bound; check_credentials_async runs it off the event loop,
    # capped at LOGIN_SCRYPT_CONCURRENCY concurrent hashes.
    ok = await admin_auth.check_credentials_async(body.username, body.password)
    if not ok:
        log_app(f"[admin-login] failed login from {ip[:64]!r}", "WARNING")
        raise HTTPException(
            status_code=401,
            detail="Invalid username or password",
            headers={"Cache-Control": "no-store, private"},
        )
    await admin_auth.clear_failures(ip)
    token = await admin_auth.create_session(admin_auth.ADMIN_USERNAME)
    response.headers["Cache-Control"] = "no-store, private"
    return {
        "token": token,
        "expires_in": admin_auth.SESSION_TTL,
        "username": admin_auth.ADMIN_USERNAME,
    }


@app.post("/admin/logout", dependencies=[Depends(require_admin)])
async def admin_logout(authorization: str = Header(default="")):
    """Drop the caller's session token (a break-glass secret has nothing to drop)."""
    if authorization.startswith("Bearer " + admin_auth.SESSION_PREFIX):
        await admin_auth.delete_session(authorization[7:].strip())
    return {"ok": True}


@app.get("/admin/me", dependencies=[Depends(require_admin)])
async def admin_me():
    return {"ok": True}


@app.get("/admin/ai-status", dependencies=[Depends(require_admin)])
async def admin_ai_status():
    """Last Cloudflare Workers AI outcome (model used, error text, counters). No secrets."""
    return ai_status()


@app.get("/cache/overview", dependencies=[Depends(require_admin)])
async def cache_overview():
    """Dashboard data: all cached keys with job counts + total embedded vector count."""
    now = time.time()
    STALE_THRESHOLD = 7200
    age_cutoff = now - RECENT_DAYS * 86400

    redis = get_redis()
    # Pass 1 — collect all cache keys and their fresh job links
    keys_data: list[dict] = []
    # Map from cache key → list of fresh job links (for embedding check)
    key_links: dict[str, list[str]] = {}
    all_links: list[str] = []  # ordered, for pipeline batch check
    warmup_kws = set(kw.lower().strip() for kw in await get_warmup_keywords())

    try:
        async for key in redis.scan_iter("jobs:*"):
            raw = await redis.get(key)
            if not raw:
                continue
            try:
                data = json.loads(raw)
            except Exception:
                continue
            jobs = data.get("jobs", [])
            fetched_ts = float(data.get("fetched_ts", 0))

            # Parse keyword/location from key "jobs:<kw>:<loc>"
            parts = key.split(":")
            kw_part = parts[1] if len(parts) >= 3 else ""
            loc_part = ":".join(parts[2:]) if len(parts) >= 3 else ""

            fresh_jobs = [j for j in jobs if j.get("posted_ts", 0) >= age_cutoff]
            links = [j["link"] for j in fresh_jobs if j.get("link")]
            key_links[key] = links
            all_links.extend(links)

            age = int(now - fetched_ts) if fetched_ts else None
            if age is not None:
                if age < 3600:
                    fetched_ago = f"{age // 60}m ago"
                elif age < 86400:
                    fetched_ago = f"{age // 3600}h {(age % 3600) // 60}m ago"
                else:
                    fetched_ago = f"{age // 86400}d ago"
            else:
                fetched_ago = "never"

            is_warmup = kw_part.lower().strip() in warmup_kws
            is_stale = fetched_ts == 0 or (now - fetched_ts >= STALE_THRESHOLD)

            keys_data.append(
                {
                    "key": key,
                    "keyword": kw_part,
                    "location": loc_part,
                    "job_count": len(fresh_jobs),
                    "fetched_ts": fetched_ts,
                    "fetched_ago": fetched_ago,
                    "stale": is_stale,
                    "warmup": is_warmup,
                    "embedded_count": 0,  # filled in pass 2
                }
            )
    except Exception as e:
        log_app(f"[cache/overview] scan error: {e}", "ERROR")

    # Pass 2 — batch-check all links against vector:embedded_links in one pipeline
    embedded_set: set[str] = set()
    try:
        if all_links:
            pipe = redis.pipeline()
            for link in all_links:
                pipe.sismember("vector:embedded_links", link)
            results = await pipe.execute()
            embedded_set = {link for link, is_emb in zip(all_links, results) if is_emb}
    except Exception as e:
        log_app(f"[cache/overview] embedding check error: {e}", "ERROR")

    # Fill per-key embedded counts
    total_jobs = 0
    seen_links: set[str] = set()
    for entry in keys_data:
        links = key_links.get(entry["key"], [])
        entry["embedded_count"] = sum(1 for l in links if l in embedded_set)
        total_jobs += entry["job_count"]
        seen_links.update(links)

    # Sort: warmup first, then by job_count desc
    keys_data.sort(key=lambda k: (not k["warmup"], -k["job_count"]))

    embedded_count = len(embedded_set)

    return {
        "total_keys": len(keys_data),
        "total_jobs": total_jobs,
        "total_unique_links": len(seen_links),
        "embedded_count": embedded_count,
        "keys": keys_data,
    }


@app.get("/admin/embedded-jobs", dependencies=[Depends(require_admin)])
async def admin_embedded_jobs():
    """List all cached jobs with their embedding status."""

    redis = get_redis()
    jobs_out: list[dict] = []
    seen_links: set[str] = set()

    async for key in redis.scan_iter("jobs:*"):
        raw = await redis.get(key)
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except Exception:
            continue
        for job in data.get("jobs", []):
            link = job.get("link", "")
            if not link or link in seen_links:
                continue
            seen_links.add(link)
            jobs_out.append(
                {
                    "title": job.get("title", ""),
                    "company": job.get("company", ""),
                    "location": job.get("location", ""),
                    "source": job.get("source", ""),
                    "posted": job.get("posted", ""),
                    "posted_ts": job.get("posted_ts", 0),
                    "link": link,
                    "description": job.get("description", "").strip(),
                    "has_description": bool(job.get("description", "").strip()),
                }
            )

    if not jobs_out:
        return {"count": 0, "jobs": []}

    # Batch-check which links are embedded
    pipe = redis.pipeline()
    for job in jobs_out:
        pipe.sismember("vector:embedded_links", job["link"])
    embedded_flags = await pipe.execute()

    for job, is_embedded in zip(jobs_out, embedded_flags):
        job["embedded"] = bool(is_embedded)

    jobs_out.sort(key=lambda j: j.get("posted_ts", 0), reverse=True)
    return {"count": len(jobs_out), "jobs": jobs_out}


@app.post("/admin/embed-test", dependencies=[Depends(require_admin)])
async def admin_embed_test(n: int = 3):
    """Embed a small sample of cached jobs to verify the Cloudflare Vectorize pipeline.

    Picks up to `n` unembedded jobs from the cache, embeds them, upserts to Vectorize,
    and marks them in Redis. Returns per-job results so you can see exactly what happened.
    """
    n = max(1, min(n, 20))  # clamp 1–20

    # Find up to n unembedded fresh jobs from the cache
    redis = get_redis()
    age_cutoff = time.time() - RECENT_DAYS * 86400
    candidates: list[dict] = []
    try:
        async for key in redis.scan_iter("jobs:*"):
            if len(candidates) >= n * 5:  # oversample to account for already-embedded
                break
            raw = await redis.get(key)
            if not raw:
                continue
            try:
                data = json.loads(raw)
            except Exception:
                continue
            for job in data.get("jobs", []):
                if (
                    job.get("posted_ts", 0) >= age_cutoff
                    and job.get("link")
                    and job.get("title")
                ):
                    candidates.append(job)
                    if len(candidates) >= n * 5:
                        break
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Redis scan failed: {e}")

    if not candidates:
        return {"ok": False, "error": "No fresh jobs found in cache", "results": []}

    # Filter out already-embedded jobs
    loop = asyncio.get_event_loop()
    unembedded = await embedded_links_filter(candidates)
    sample = (
        unembedded[:n] or candidates[:n]
    )  # fallback to re-embed if all already done

    # Run upsert in executor (blocking HTTP calls)
    t0 = time.perf_counter()
    ok = await loop.run_in_executor(_executor, upsert_jobs, sample)
    elapsed = round(time.perf_counter() - t0, 2)

    if ok:
        await embedded_links_add([j["link"] for j in sample])

    results = [
        {
            "title": j.get("title", ""),
            "company": j.get("company", ""),
            "source": j.get("source", ""),
            "link": j.get("link", ""),
            "already_embedded": j not in unembedded,
        }
        for j in sample
    ]

    return {
        "ok": ok,
        "elapsed_s": elapsed,
        "attempted": len(sample),
        "results": results,
    }


@app.get("/admin/analytics", dependencies=[Depends(require_admin)])
async def admin_analytics(days: int = 30):
    """User-traffic analytics over search.log, plus per-day scrape-cycle health.

    Warmup scrapes are excluded from user counts and reported under `scrape_*`
    and `daily[].morning/evening`. See src/analytics.py.
    """
    days = max(1, min(days, 90))
    log_dir = os.getenv("LOG_DIR", os.path.join(os.path.dirname(__file__), "logs"))
    backup_path = os.path.join(log_dir, "analytics.json")

    entries = await run_in_threadpool(read_search_entries, log_dir)
    if not entries:
        # Fall back to the last good snapshot if the logs are missing or empty.
        try:
            with open(backup_path, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return summarize([], datetime.now(TZ_ICT), expected_pairs=0, days=days)

    expected = await _expected_cycle_size()
    result = summarize(entries, datetime.now(TZ_ICT), expected_pairs=expected, days=days)

    try:
        with open(backup_path, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False)
    except OSError as e:
        log_app(f"[analytics] failed to write backup: {e}", "WARNING")

    return result


@app.get("/admin/analytics/day", dependencies=[Depends(require_admin)])
async def admin_analytics_day(date: str):
    """User searches and scrape-cycle health for a single day (YYYY-MM-DD, ICT)."""
    try:
        day = datetime.strptime(date, "%Y-%m-%d").date()
    except ValueError:
        raise HTTPException(status_code=400, detail="date must be YYYY-MM-DD")

    log_dir = os.getenv("LOG_DIR", os.path.join(os.path.dirname(__file__), "logs"))
    entries = await run_in_threadpool(read_search_entries, log_dir)
    expected = await _expected_cycle_size()
    return day_detail(entries, day, datetime.now(TZ_ICT), expected)


async def _expected_cycle_size() -> int:
    """Warmup pairs per scrape cycle: keywords × locations. 0 if Redis is unavailable."""
    try:
        return len(await get_warmup_keywords()) * len(_WARMUP_LOCATIONS)
    except Exception as e:
        log_app(f"[analytics] could not load warmup keywords: {e}", "WARNING")
        return 0


_COMPACT_JOB_FIELDS = (
    "title", "company", "location", "link", "source", "posted",
    "posted_ts", "posted_date", "skills", "logo", "_cache_key", "_scraped_ts",
)


def _compact_recent_job(job: dict) -> dict:
    """Return a lightweight job for the homepage list.

    The homepage shows all cached jobs and only renders a short description
    snippet, so shipping full HTML descriptions for thousands of rows is
    wasteful. Keep the fields the table/filter/modal need and replace the
    description with a plain-text snippet. The full description is fetched
    on demand when the job modal opens.
    """
    normalize_posted_fields(job, job.get("_scraped_ts") or 0)
    compact = {
        key: job[key]
        for key in _COMPACT_JOB_FIELDS
        if job.get(key) not in (None, "", [])
    }
    snippet = _strip_html(job.get("description") or "")
    snippet = " ".join(snippet.split())[:500]
    if snippet:
        compact["description"] = snippet
    compact["_compact"] = True
    return compact


@app.get("/recent-jobs")
async def recent_jobs(n: int = 20, source: str = "", compact: bool = False):
    """Return the N most recently posted unique jobs across all cached keyword×location pairs.

    If `source` is given, return only jobs from that source (exact top-N, no
    round-robin dilution) instead of the round-robin mix across all sources.

    If `compact` is true, return lightweight rows (short plain-text
    description, no full HTML) for the homepage's "all cached jobs" list.
    """
    seen_links: set[str] = set()
    all_jobs: list[dict] = []
    try:
        redis = get_redis()
        async for key in redis.scan_iter("jobs:*"):
            if not is_vn_cache_key(key):
                continue  # global (country-namespaced) entries never appear in the VN homepage feed
            raw = await redis.get(key)
            if not raw:
                continue
            try:
                data = json.loads(raw)
                for job in data.get("jobs", []):
                    link = job.get("link", "")
                    if not link or link in seen_links:
                        continue
                    seen_links.add(link)
                    job["_cache_key"] = key
                    job["_scraped_ts"] = data.get("fetched_ts") or 0
                    all_jobs.append(job)
            except Exception:
                continue
    except Exception as e:
        log_app(f"[recent-jobs] error: {e}", "ERROR")

    # GoodJobs submissions are deliberately never written into the keyword/
    # location cache (admin approve/reject must take effect immediately), so
    # the scan above never sees them — merge them in directly.
    try:
        for goodjobs_job in await list_approved_as_jobs():
            link = goodjobs_job.get("link", "")
            if not link or link in seen_links:
                continue
            goodjobs_job["posted_ts"] = posted_ts(goodjobs_job)
            seen_links.add(link)
            all_jobs.append(goodjobs_job)
    except Exception as e:
        log_app(f"[recent-jobs] goodjobs merge error: {e}", "ERROR")

    all_jobs.sort(key=lambda j: j.get("posted_ts") or 0.0, reverse=True)

    # Keep the same RECENT_DAYS window as /stats so the homepage "All" count
    # and the weekly stats badge agree.
    cutoff = time.time() - RECENT_DAYS * 86400
    all_jobs = [
        j for j in all_jobs
        if (j.get("posted_ts") or j.get("_scraped_ts") or 0.0) >= cutoff
    ]
    for job in all_jobs:
        if not job.get("posted"):
            job["posted"] = posted_relative(job.get("posted_ts", 0.0))

    if source:
        matched = [j for j in all_jobs if (j.get("source") or "").lower() == source.lower()]
        result = matched[:n]
        return [_compact_recent_job(j) for j in result] if compact else result

    # Round-robin by source so no single source dominates the feed
    per_source: dict[str, list[dict]] = {}
    for job in all_jobs:
        src = (job.get("source") or "other").lower()
        per_source.setdefault(src, []).append(job)

    result: list[dict] = []
    buckets = list(per_source.values())
    while len(result) < n and any(buckets):
        for bucket in buckets:
            if bucket and len(result) < n:
                result.append(bucket.pop(0))

    return [_compact_recent_job(j) for j in result] if compact else result


@app.get("/recent-jobs-stream")
async def recent_jobs_stream(compact: bool = True):
    """Stream all cached jobs in SSE batches so the homepage can render
    progressively instead of waiting for the whole JSON payload.

    Uses the same RECENT_DAYS window as /stats and /recent-jobs so the
    homepage "All" count and the stats badge agree.
    """
    async def event_generator():
        seen_links: set[str] = set()
        total = 0
        cutoff = time.time() - RECENT_DAYS * 86400

        try:
            redis = get_redis()
            keys: list[str] = []
            async for key in redis.scan_iter("jobs:*"):
                if is_vn_cache_key(key):
                    keys.append(key)

            # Most recently fetched cache first, so the freshest scraped jobs
            # appear in the first batches. `jobs-ts:` keys are tiny and avoid
            # deserialising every payload just to sort them.
            ordered_keys = keys
            if keys:
                pipe = redis.pipeline()
                for key in keys:
                    pipe.get(f"jobs-ts:{key[len('jobs:'):]}")
                ts_values = await pipe.execute()
                key_ts = [
                    (float(ts) if ts else 0.0, key)
                    for key, ts in zip(keys, ts_values)
                ]
                key_ts.sort(key=lambda item: item[0], reverse=True)
                ordered_keys = [key for _, key in key_ts]

            for key in ordered_keys:
                raw = await redis.get(key)
                if not raw:
                    continue
                try:
                    data = json.loads(raw)
                except Exception:
                    continue

                jobs = data.get("jobs", [])
                jobs.sort(key=lambda j: j.get("posted_ts") or 0.0, reverse=True)
                batch: list[dict] = []
                for job in jobs:
                    link = job.get("link", "")
                    if not link or link in seen_links:
                        continue
                    if (job.get("posted_ts") or job.get("_scraped_ts") or 0.0) < cutoff:
                        continue
                    seen_links.add(link)
                    job["_cache_key"] = key
                    job["_scraped_ts"] = data.get("fetched_ts") or 0
                    batch.append(job)
                    if len(batch) >= 25:
                        total += len(batch)
                        payload = (
                            [_compact_recent_job(j) for j in batch] if compact else batch
                        )
                        yield f"event: batch\ndata: {json.dumps({'jobs': payload}, ensure_ascii=False)}\n\n"
                        batch = []

                if batch:
                    total += len(batch)
                    payload = (
                        [_compact_recent_job(j) for j in batch] if compact else batch
                    )
                    yield f"event: batch\ndata: {json.dumps({'jobs': payload}, ensure_ascii=False)}\n\n"
        except Exception as e:
            log_app(f"[recent-jobs-stream] cache scan error: {e}", "ERROR")

        # Direct GoodJobs submissions are not in the keyword cache.
        try:
            direct: list[dict] = []
            for job in await list_approved_as_jobs():
                link = job.get("link", "")
                if not link or link in seen_links:
                    continue
                job["posted_ts"] = posted_ts(job)
                if job["posted_ts"] < cutoff:
                    continue
                seen_links.add(link)
                direct.append(job)
            if direct:
                total += len(direct)
                payload = (
                    [_compact_recent_job(j) for j in direct] if compact else direct
                )
                yield f"event: batch\ndata: {json.dumps({'jobs': payload}, ensure_ascii=False)}\n\n"
        except Exception as e:
            log_app(f"[recent-jobs-stream] direct jobs error: {e}", "ERROR")

        yield f"event: done\ndata: {json.dumps({'count': total})}\n\n"

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/job")
async def job_detail(link: str, key: str = ""):
    """Return the full cached job for a link (used by the homepage modal).

    The homepage stream ships short description snippets for every job; this
    endpoint loads the full description only when the user opens a job. When the
    stream provides the cache key, this is a single Redis GET instead of a scan.
    """
    link = link.strip()
    if not link:
        raise HTTPException(status_code=400, detail="link is required")

    if key and key.startswith("jobs:") and is_vn_cache_key(key):
        try:
            raw = await get_redis().get(key)
            if raw:
                data = json.loads(raw)
                for job in data.get("jobs", []):
                    if job.get("link") == link:
                        return job
        except Exception as e:
            log_app(f"[job] direct key lookup error: {e}", "ERROR")

    try:
        redis = get_redis()
        async for redis_key in redis.scan_iter("jobs:*"):
            if not is_vn_cache_key(redis_key):
                continue
            raw = await redis.get(redis_key)
            if not raw:
                continue
            try:
                data = json.loads(raw)
            except Exception:
                continue
            for job in data.get("jobs", []):
                if job.get("link") == link:
                    return job
    except Exception as e:
        log_app(f"[job] cache lookup error: {e}", "ERROR")

    try:
        for job in await list_approved_as_jobs():
            if job.get("link") == link:
                return job
    except Exception as e:
        log_app(f"[job] direct lookup error: {e}", "ERROR")

    raise HTTPException(status_code=404, detail="Job not found")


@app.post("/jobs-details")
async def jobs_details(req: JobDetailsRequest):
    """Return full cached jobs for a batch of homepage rows (one page at a time).

    The frontend asks only for the rows currently visible, so full descriptions
    are loaded lazily per page instead of for the whole cache.
    """
    if not req.items:
        return {"jobs": []}
    if len(req.items) > 100:
        raise HTTPException(status_code=400, detail="too many items")

    by_key: dict[str, list[str]] = {}
    for item in req.items:
        cache_key = item.key.strip()
        link = item.link.strip()
        if not link:
            continue
        if cache_key and cache_key.startswith("jobs:") and is_vn_cache_key(cache_key):
            by_key.setdefault(cache_key, []).append(link)

    results: list[dict] = []
    try:
        redis = get_redis()
        for cache_key, links in by_key.items():
            raw = await redis.get(cache_key)
            if not raw:
                continue
            try:
                data = json.loads(raw)
            except Exception:
                continue
            by_link = {job.get("link"): job for job in data.get("jobs", [])}
            for link in links:
                job = by_link.get(link)
                if job:
                    results.append(job)
    except Exception as e:
        log_app(f"[jobs-details] error: {e}", "ERROR")

    return {"jobs": results}


@app.get("/export-jobs")
async def export_jobs(n: int = 100000):
    """Export all cached jobs with full descriptions for the D1 sync job."""
    jobs = await recent_jobs(n=n, source="", compact=False)
    return {"jobs": jobs, "count": len(jobs)}


@app.get("/stats")
async def stats():
    """Return total unique jobs posted in the last RECENT_DAYS days across all cached keys."""
    cutoff = time.time() - RECENT_DAYS * 86400
    seen_links: set[str] = set()
    count = 0
    try:
        redis = get_redis()
        async for key in redis.scan_iter("jobs:*"):
            if not is_vn_cache_key(key):
                continue  # global (country-namespaced) entries never appear in the VN homepage feed
            raw = await redis.get(key)
            if not raw:
                continue
            try:
                data = json.loads(raw)
                fetched_ts = data.get("fetched_ts") or 0
                for job in data.get("jobs", []):
                    link = job.get("link", "")
                    ts = job.get("posted_ts") or fetched_ts or 0.0
                    if ts >= cutoff and link and link not in seen_links:
                        seen_links.add(link)
                        count += 1
            except Exception:
                continue
    except Exception as e:
        log_app(f"[stats] error: {e}", "ERROR")

    # Match /recent-jobs: direct GoodJobs submissions are not in the keyword
    # cache, so count them separately.
    try:
        for job in await list_approved_as_jobs():
            link = job.get("link", "")
            ts = job.get("posted_ts") or posted_ts(job)
            if ts >= cutoff and link and link not in seen_links:
                seen_links.add(link)
                count += 1
    except Exception as e:
        log_app(f"[stats] direct jobs error: {e}", "ERROR")

    return {"jobs_this_week": count}


@app.get("/cache/scrape", dependencies=[Depends(require_admin)])
async def cache_scrape(
    keyword: str | None = None,
    location: str | None = None,
    warmup_only: bool = False,
):
    """Trigger a background scrape. Optionally filter by keyword and/or location.

    Examples:
      /cache/scrape
      /cache/scrape?keyword=AI Engineer
      /cache/scrape?keyword=AI Engineer&location=Ho Chi Minh City
      /cache/scrape?warmup_only=true
    """
    loop = asyncio.get_event_loop()
    status = await _cache_status_data()

    warmup_kws = set(kw.lower().strip() for kw in await get_warmup_keywords())

    keys_to_scrape = []
    for k in status["keys"]:
        if keyword is not None and k["keyword"].lower() != keyword.lower():
            continue
        if location is not None and k["location"].lower() != location.lower():
            continue
        is_warmup = k["keyword"].lower().strip() in warmup_kws
        if warmup_only and not is_warmup:
            continue
        keys_to_scrape.append(k)

    if not keys_to_scrape:
        return {"triggered": 0, "message": "no matching keys found"}

    async def _run() -> None:
        for k in keys_to_scrape:
            kw, loc = k["keyword"], k["location"]
            existing = await cache_get(kw, loc)
            fetched_ts = existing[1] if existing else 0.0
            try:
                await _scrape_keyword(
                    kw, loc, loop, _executor, _light_executor, _SCRAPERS, last_fetched_ts=fetched_ts
                )
            except Exception as e:
                log_app(f"[cache/scrape] error for {kw!r}/{loc!r}: {e}", "ERROR")

    asyncio.create_task(_run())
    triggered = [
        {"keyword": k["keyword"], "location": k["location"]} for k in keys_to_scrape
    ]
    return {"triggered": len(triggered), "keys": triggered}


@app.post("/submissions")
async def submit_job(body: SubmissionRequest, request: Request):
    """Public endpoint: a headhunter submits a job for review."""
    if body.website.strip():
        # Honeypot tripped — fake success, store nothing, don't tip off the bot.
        return {"ok": True, "message": "Submitted for review"}

    data = body.model_dump(exclude={"website"})
    try:
        validate_submission(data)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    ip = (
        request.headers.get("CF-Connecting-IP")
        or request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
        or (request.client.host if request.client else "unknown")
    )
    if not await check_submission_rate_limit(ip):
        raise HTTPException(status_code=429, detail="Too many submissions, try again later")

    try:
        await create_submission(data, submitter_ip=ip)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    return {"ok": True, "message": "Submitted for review"}


@app.get("/admin/submissions/pending", dependencies=[Depends(require_admin)])
async def admin_submissions_pending():
    return await list_pending()


@app.post("/admin/submissions/{sub_id}/approve", dependencies=[Depends(require_admin)])
async def admin_submissions_approve(sub_id: str):
    if not await approve(sub_id):
        raise HTTPException(status_code=404, detail="Submission not found")
    return {"ok": True}


@app.post("/admin/submissions/{sub_id}/reject", dependencies=[Depends(require_admin)])
async def admin_submissions_reject(sub_id: str):
    if not await reject(sub_id):
        raise HTTPException(status_code=404, detail="Submission not found")
    return {"ok": True}


@app.post("/admin/api-keys", dependencies=[Depends(require_admin)])
async def admin_api_keys_create(body: ApiKeyCreate):
    """Mint an agent API key. The raw key is returned once and never stored."""
    try:
        raw, record = await apikeys.create_key(
            body.name, body.contact, body.calls_per_day, body.live_per_day
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {"key": raw, **record}


@app.get("/admin/api-keys", dependencies=[Depends(require_admin)])
async def admin_api_keys_list():
    return {"keys": await apikeys.list_keys()}


@app.post("/admin/api-keys/{key_id}/revoke", dependencies=[Depends(require_admin)])
async def admin_api_keys_revoke(key_id: str):
    if not await apikeys.revoke_key(key_id):
        raise HTTPException(status_code=404, detail="API key not found")
    return {"ok": True}


@app.get("/warmup/keywords")
async def list_warmup_keywords():
    """List all current warmup keywords."""
    keywords = await get_warmup_keywords()
    return {"keywords": keywords, "count": len(keywords)}


@app.post("/suggest-query")
async def suggest_query_endpoint(req: ScrapeRequest, request: Request):
    """Pre-verify user query with Cloudflare AI + IP search history.

    Returns spelling correction and best matching cached keyword.
    Response:
      {
        "corrected": str,
        "changed": bool,
        "suggested_cache_keyword": str | None,
        "reasoning": str,
      }
    """
    keyword = req.keyword.strip()
    if not keyword:
        raise HTTPException(status_code=400, detail="keyword is required")

    ip = (
        request.headers.get("CF-Connecting-IP")
        or request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
        or (request.client.host if request.client else "unknown")
    )

    warmup_kws = await get_warmup_keywords()
    # Build candidate list from key index (O(1) SMEMBERS) instead of a full SCAN.
    cached_kws: list[str] = list(warmup_kws)
    try:
        loc = canonical_location(req.location).lower().strip() if req.location else ""
        all_index_entries = await cache_get_all_keys()
        for entry in all_index_entries:
            # entry format: "{kw}:{loc}"
            if loc:
                if not entry.endswith(f":{loc}"):
                    continue
                kw_part = entry[: -len(f":{loc}")]
            else:
                # No location filter — extract everything before the last colon.
                last_colon = entry.rfind(":")
                kw_part = entry[:last_colon] if last_colon != -1 else entry
            if kw_part and kw_part not in cached_kws:
                cached_kws.append(kw_part)
    except Exception:
        pass

    result = await suggest_query(keyword, ip, cached_kws)
    return result


@app.post("/classify-input")
async def classify_input_endpoint(req: ScrapeRequest):
    """Classify user input as job_title or cv_or_skills, and extract a clean keyword.

    Response:
      {
        "input_type": "job_title" | "cv_or_skills",
        "keyword": str,
        "reasoning": str,
        "is_job_title": bool,
      }
    """
    raw = req.keyword.strip()
    if not raw:
        raise HTTPException(status_code=400, detail="keyword is required")
    return await classify_and_extract(raw)


@app.post("/normalize-city")
async def normalize_city_endpoint(req: ScrapeRequest):
    """Normalize free-text city input via AI (typo correction, abbreviation expansion).

    Response:
      {
        "city": str,
        "reasoning": str,
      }
    """
    raw = req.location.strip()
    if not raw:
        raise HTTPException(status_code=400, detail="location is required")
    return await run_in_threadpool(normalize_city, raw)


@app.post("/scrape", response_model=list[Job])
async def scrape(req: ScrapeRequest, request: Request, record: dict = Depends(require_api_key)):
    """Scrape jobs for a keyword and location, returning all results as a JSON array.

    Agent-only (API key). Cache-first: a live scrape spends one `live` quota unit.
    """
    keyword = req.keyword.strip()
    if not keyword:
        raise HTTPException(status_code=400, detail="keyword is required")
    if len(keyword) > 120:
        raise HTTPException(status_code=400, detail="keyword must be at most 120 characters")
    # "Hồ Chí Minh" / "HCM" → "Ho Chi Minh City", so the exact-match cache key
    # (and the scrapers) use the same location the warmup job wrote.
    req.location = canonical_location(req.location)
    if len(req.location) > 80:
        raise HTTPException(status_code=400, detail="location must be at most 80 characters")
    _validate_agent_query(keyword, req.country)
    log_search(request, keyword, req.location, req.intent or ("cv_or_skills" if req.raw_input else "job_title"))

    # Only requests that pass auth + validation are ever charged.
    await _charge(record, "calls")
    try:
        jobs, source = await _agent_search(keyword, req.location, req.country, allow_live=False)
        if source == "miss":
            await _charge(record, "live")
            jobs, _ = await _agent_search(keyword, req.location, req.country, allow_live=True)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return jobs


@app.get("/v1/jobs/search")
async def v1_jobs_search(
    keyword: str = Query(min_length=1, max_length=120),
    location: str = Query("Ho Chi Minh City", max_length=80),
    country: str = Query("VN", max_length=2),
    limit: int = Query(20, ge=1, le=100),
    live: bool = False,
    record: dict = Depends(require_api_key),
):
    """Cache-first agent search. Set `live=true` to scrape when nothing is cached."""
    _validate_agent_query(keyword, country)
    await _charge(record, "calls")
    try:
        jobs, source = await _agent_search(keyword, location, country, allow_live=False)
        if source == "miss" and live:
            await _charge(record, "live")
            jobs, source = await _agent_search(keyword, location, country, allow_live=True)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    jobs = sorted(jobs, key=lambda j: j.get("posted_ts") or 0.0, reverse=True)
    return {
        "keyword": keyword,
        "location": location,
        "country": country,
        "source": source,
        "total": len(jobs),
        "jobs": [_agent_job(j) for j in jobs][:limit],
    }


@app.get("/v1/jobs/recent")
async def v1_jobs_recent(
    n: int = Query(20, ge=1, le=100),
    source: str = Query("", max_length=40),
    record: dict = Depends(require_api_key),
):
    """The N most recently posted cached jobs (compact rows, no full descriptions)."""
    await _charge(record, "calls")
    jobs = await recent_jobs(n=n, source=source, compact=True)
    return {"count": len(jobs), "jobs": [_agent_job(j) for j in jobs]}


@app.get("/v1/jobs/semantic")
async def v1_jobs_semantic(
    q: str = Query(min_length=1, max_length=2000),
    top_k: int = Query(20, ge=1, le=50),
    record: dict = Depends(require_api_key),
):
    """Semantic job search over the embedded cache (capped top_k, hard timeout)."""
    query = q.strip()
    if not query:
        # Reject before charging: an empty query isn't a search.
        raise HTTPException(status_code=400, detail="q is required")
    await _charge(record, "calls")
    loop = asyncio.get_running_loop()
    try:
        results = await asyncio.wait_for(
            loop.run_in_executor(_semantic_executor, vector_search, query, top_k), timeout=30
        )
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail="Semantic search timed out")
    return {"query": query, "count": len(results), "results": results}


@app.post("/v1/classify")
async def v1_classify(body: AgentText, record: dict = Depends(require_api_key)):
    """Classify free text as a job title or CV/skills and extract a clean keyword."""
    await _charge(record, "calls")
    return await classify_and_extract(body.text.strip())


@app.post("/v1/normalize-city")
async def v1_normalize_city(body: AgentCity, record: dict = Depends(require_api_key)):
    """Normalize free-text city input (typo correction, abbreviation expansion)."""
    await _charge(record, "calls")
    return await run_in_threadpool(normalize_city, body.text.strip())


class _MCPAgentServices:
    """Adapts the /v1 route handlers for the remote MCP tools.

    Every MCP tool call therefore goes through the same API-key check and daily
    quotas as the HTTP API — these functions are only called with a verified record.
    """

    verify_key = staticmethod(apikeys.verify_key)

    async def search(self, record, keyword, location, country, limit, live):
        return await v1_jobs_search(
            keyword=keyword,
            location=location,
            country=country,
            limit=limit,
            live=live,
            record=record,
        )

    async def recent(self, record, n, source):
        return await v1_jobs_recent(n=n, source=source, record=record)

    async def semantic(self, record, q, top_k):
        return await v1_jobs_semantic(q=q, top_k=top_k, record=record)

    async def classify(self, record, text):
        return await v1_classify(body=AgentText(text=text), record=record)

    async def normalize_city(self, record, text):
        return await v1_normalize_city(body=AgentCity(text=text), record=record)


# Remote MCP endpoint: agents add https://api.goodjobs.io.vn/mcp with an X-API-Key.
# streamable_http_app() owns the session manager, so it is built exactly once here;
# lifespan runs that manager.
_mcp = build_mcp(_MCPAgentServices())
_mcp_http = _mcp.streamable_http_app()
app.router.routes.append(
    Route(
        "/mcp",
        endpoint=ApiKeyGuard(_mcp_http.routes[0].endpoint, apikeys.verify_key),
        methods=["GET", "POST", "DELETE"],
    )
)


@app.get("/search-semantic", dependencies=[Depends(require_admin)])
async def search_semantic(q: str, top_k: int = Query(20, ge=1, le=50)):
    """Semantic job search using Cloudflare Vectorize + embeddinggemma-300m embeddings.

    Embeds the query string and returns the top-k most similar indexed jobs by cosine similarity.
    Admin-only: this is the costly embedding path; agents use the quota'd /v1/jobs/semantic.
    """
    if not q.strip():
        raise HTTPException(status_code=400, detail="q is required")
    loop = asyncio.get_running_loop()
    try:
        results = await asyncio.wait_for(
            loop.run_in_executor(_semantic_executor, vector_search, q.strip(), top_k), timeout=30
        )
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail="Semantic search timed out")
    return {"query": q.strip(), "count": len(results), "results": results}


@app.post("/chat")
async def chat(req: ChatRequest, request: Request):
    """Ask the Good Jobs AI assistant about jobs in the cache."""
    message = req.message.strip()
    if not message:
        raise HTTPException(status_code=400, detail="message is required")

    ip = (
        request.headers.get("CF-Connecting-IP")
        or request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
        or (request.client.host if request.client else "unknown")
    )
    if not check_chat_rate_limit(ip):
        raise HTTPException(
            status_code=429,
            detail="You're asking too fast. Please wait a minute and try again.",
        )

    return await answer_job_question(
        message,
        [item.model_dump() for item in req.history],
        req.lang,
    )


def _sse_links(chunk: str, links: set[str]) -> None:
    """Collect job links from one SSE chunk: `data:` lines holding a job list or {"jobs": [...]}."""
    for line in chunk.split("\n"):
        if not line.startswith("data: "):
            continue
        try:
            payload = json.loads(line[6:])
        except ValueError:
            continue
        jobs = payload if isinstance(payload, list) else (
            payload.get("jobs") if isinstance(payload, dict) else None
        )
        if isinstance(jobs, list):
            for j in jobs:
                if isinstance(j, dict) and j.get("link"):
                    links.add(str(j["link"]))


async def _counted_stream(gen, on_close):
    links: set[str] = set()
    try:
        async for chunk in gen:
            _sse_links(chunk, links)
            yield chunk
    finally:
        on_close(len(links))


def _log_stream_done(
    request: Request,
    keyword: str,
    location: str,
    intent: str,
    typed: str,
    ai_ok: bool | None,
    results: int,
) -> None:
    """Log the completed user search exactly once, with the unique job count."""
    try:
        log_search(
            request,
            keyword,
            location,
            intent,
            typed=typed,
            ai_ok=ai_ok,
            results=results,
        )
    except Exception as e:
        log_app(f"[scrape-stream] search log error: {e}", "WARNING")


@app.post("/scrape-stream")
async def scrape_stream(req: ScrapeRequest, request: Request):
    """Stream job results via SSE as each scraper finishes.

    On cache hit: emits cached jobs immediately then closes.
    On cache miss: runs all scrapers in parallel, streams results per site.
    LinkedIn and TopCV descriptions are enriched in Phase 2 and streamed job-by-job.
    """
    keyword = req.keyword.strip()
    if not keyword:
        raise HTTPException(status_code=400, detail="keyword is required")
    # Accent/abbreviation-insensitive location: "Hồ Chí Minh" and "HCM" both
    # become "Ho Chi Minh City", the exact key the warmup cache writes. Without
    # this, the cache lookup misses and the request re-scrapes every site.
    req.location = canonical_location(req.location)
    country = (req.country or "VN").strip().upper()
    if country == "VN":
        country = _resolve_country(req.location)

    ip = (
        request.headers.get("CF-Connecting-IP")
        or request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
        or (request.client.host if request.client else "unknown")
    )
    rate_err, rate_headers = check_rate_limit(ip)
    if rate_err:
        raise HTTPException(status_code=429, detail=rate_err, headers=rate_headers)

    warmup_kws = await get_warmup_keywords()

    # Rely on AI suggestion flow for typo handling; avoid hardcoded corrections.
    keyword_normalized = " ".join(
        re.sub(r"\d+", " ", normalize_keyword(keyword)).split()
    )
    cache_keyword = strip_level(keyword_normalized)

    # Detect level words in the requested keyword (e.g. "junior" in "Junior Software Engineer").
    # When present, broaden the search to the level-stripped keyword so we get enough results,
    # then tag each job whose title matches the level for frontend highlighting.
    kw_words_lower = set(keyword_normalized.lower().split())
    requested_levels = kw_words_lower & _LEVEL_WORDS
    has_level = bool(requested_levels)
    # Use for title matching: if a level was requested, match against the stripped keyword
    # so that "Software Engineer" jobs are included alongside "Junior Software Engineer".
    match_keyword = cache_keyword if has_level else keyword

    # For CV input with no explicit level word, use AI-inferred level from classify step.
    # Map each inferred level to the title words we look for in job listings.
    inferred_levels: set[str] = set()
    if not has_level and req.estimated_level in LEVEL_SYNONYMS:
        inferred_levels = LEVEL_SYNONYMS[req.estimated_level]

    cache_kw_core = strip_generic_role(cache_keyword)
    _is_warmup_kw = any(
        cache_kw_core == strip_generic_role(kw) for kw in warmup_kws
    )
    _is_warmup_loc = any(
        req.location.strip().lower() == loc.strip().lower() for loc in _WARMUP_LOCATIONS
    )
    is_warmup = _is_warmup_kw and _is_warmup_loc

    intent = req.intent or ("cv_or_skills" if req.raw_input else "job_title")
    if is_warmup and intent == "job_title":
        intent = "warmup_job"
    # Log once when the stream finishes (with the result count), not here — see
    # _counted_stream below. The typed keyword is only for job-title searches so
    # free-form CV text never ends up in the search log.
    typed = req.typed_keyword.strip() if intent != "cv_or_skills" else ""
    ai_ok = req.ai_ok
    # Record this search in IP history for future intent suggestions (fire-and-forget)
    asyncio.ensure_future(record_search(ip, keyword, req.location))

    # For warmup, keep matching strict to reduce cache noise; for user searches, be looser.
    match_fn = title_matches_any_anchor if is_warmup else title_matches_loose
    # "Remote" searches show remote jobs only; every other search is unaffected.
    is_remote_search = req.location.strip().lower() == "remote"

    def _remote_ok(j: dict) -> bool:
        return not is_remote_search or is_remote_job(j)


    def _tag_level(j: dict) -> dict:
        """Mark job as level_match if its title contains any of the requested/inferred level words."""
        title_lower = j.get("title", "").lower()
        if has_level:
            j["level_match"] = any(lvl in title_lower for lvl in requested_levels)
        elif inferred_levels:
            j["level_match"] = any(lvl in title_lower for lvl in inferred_levels)
        return j

    def _process(jobs: list[dict]) -> list[dict]:
        filtered = []
        for j in jobs:
            if is_warmup and not title_matches_any_anchor(j.get("title", ""), match_keyword):
                continue
            if not is_warmup and not title_matches_loose(
                j.get("title", ""), match_keyword
            ):
                continue
            if not _remote_ok(j):
                continue
            j["posted_ts"] = posted_ts(j)
            j["posted"] = posted_relative(j["posted_ts"])
            j["skills"] = extract_skills(j.get("title", ""), j.get("description", ""))
            _tag_level(j)
            filtered.append(j)
        return filtered

    async def event_generator() -> AsyncGenerator[str, None]:
        global _queue_count
        loop = asyncio.get_event_loop()
        sem = _get_sem()
        ip_active_inc(ip)
        try:
            # CV/skills mode: combine semantic (embedding) matches with keyword cache results.
            # Shows all cached results immediately, then scrapes fresh ones.
            raw_vector_query = (req.raw_input or "").strip()
            vector_seen_links: set[str] = set()

            cached_prefill_jobs: list[dict] = []
            cached_prefill_latest_ts = 0.0
            fuzzy_matched_kw = None

            all_cached_jobs: list[dict] = []
            cache_fetched_ts_list = []
            related_keywords = _get_related_keywords(cache_keyword)
            for related_kw in related_keywords:
                cached = await cache_get(related_kw, req.location, country=country)
                if cached:
                    cached_jobs, cache_fetched_ts = cached
                    all_cached_jobs.extend(cached_jobs)
                    cache_fetched_ts_list.append(cache_fetched_ts)

            if raw_vector_query:
                # Fetch Vectorize matches for the CV text.
                vector_primary = await _fetch_vector_supplement(
                    raw_vector_query,
                    seen_links=set(),
                    location=req.location,
                    warmup_keywords=warmup_kws,
                    top_k=50,
                )
                # Only keep high-confidence semantic matches (score >= 0.6) to avoid noise.
                vector_primary = [
                    j for j in vector_primary if j.get("_vector_score", 0.0) >= 0.6
                ]

                # Build combined map: start with keyword-cache jobs, then overlay vector matches.
                age_cutoff_cv = time.time() - RECENT_DAYS * 86400
                combined_by_link: dict[str, dict] = {}
                unique_cache: list[dict] = []  # initialise here so Phase 2 rescore is always safe
                if all_cached_jobs:
                    log_app(
                        f"cv cache — {len(all_cached_jobs)} jobs from {len(related_keywords)} related keywords"
                    )
                    unique_cache = list(
                        {j.get("link"): j for j in all_cached_jobs}.values()
                    )
                    unique_cache = [
                        j
                        for j in unique_cache
                        if match_fn(j.get("title", ""), match_keyword) and _remote_ok(j)
                        and j.get("posted_ts", 0) >= age_cutoff_cv
                    ]
                    for j in unique_cache:
                        _tag_level(j)
                    _refresh_posted_times(unique_cache)
                    for j in unique_cache:
                        combined_by_link[str(j.get("link", ""))] = j


                for j in vector_primary:
                    link = str(j.get("link", ""))
                    j["posted_ts"] = posted_ts(j)
                    j["posted"] = posted_relative(j["posted_ts"])
                    j["skills"] = extract_skills(
                        j.get("title", ""), j.get("description", "")
                    )
                    _tag_level(j)
                    combined_by_link[link] = j  # vector overrides with score

                # Phase 1: emit immediately sorted by Vectorize score + recency.
                # This gives the user instant results without waiting for local scoring.
                combined = list(combined_by_link.values())
                combined.sort(
                    key=lambda j: (
                        j.get("_vector_score", 0.0),
                        j.get("posted_ts", 0.0),
                    ),
                    reverse=True,
                )

                if combined:
                    now_ts = (
                        max(cache_fetched_ts_list)
                        if cache_fetched_ts_list
                        else time.time()
                    )
                    yield (
                        "event: cached\n"
                        f"data: {json.dumps({'jobs': combined, 'fetched_ts': now_ts, 'fuzzy': True}, ensure_ascii=False)}\n\n"
                    )
                    for j in combined:
                        if j.get("link"):
                            vector_seen_links.add(str(j["link"]))
                    cached_prefill_jobs = combined
                    cached_prefill_latest_ts = now_ts

                    # Phase 2: compute local embedding scores for cached jobs that weren't
                    # in Vectorize, then re-emit a rescore event so the client can re-sort.
                    # Running AFTER the yield keeps time-to-first-render fast.
                    if unique_cache:
                        try:
                            await loop.run_in_executor(
                                _executor,
                                score_jobs_by_embedding,
                                unique_cache,
                                raw_vector_query,
                                250,
                            )
                            # Re-sort with local scores now filled in.
                            combined.sort(
                                key=lambda j: (
                                    j.get("_vector_score", 0.0),
                                    j.get("posted_ts", 0.0),
                                ),
                                reverse=True,
                            )
                            yield (
                                "event: rescore\n"
                                f"data: {json.dumps({'jobs': combined, 'fetched_ts': now_ts}, ensure_ascii=False)}\n\n"
                            )
                        except Exception as e:
                            log_app(f"[cv] local embedding score error: {e}", "ERROR")

                # Skip the regular cache emission below — already handled above.
                all_cached_jobs = []

            if all_cached_jobs:
                log_app(
                    f"cache hit — {len(all_cached_jobs)} jobs from {len(related_keywords)} related keywords"
                )
                all_cached_jobs_by_link = {j.get("link"): j for j in all_cached_jobs}
                unique_jobs = list(all_cached_jobs_by_link.values())
                unique_jobs = [
                    j
                    for j in unique_jobs
                    if match_fn(j.get("title", ""), match_keyword) and _remote_ok(j)
                ]
                # Fallback: if no jobs matched, retry with generic role words stripped
                # so "LLM Specialist" matches cached "LLM Engineer" jobs.
                if not unique_jobs:
                    fallback_kw = strip_generic_role(match_keyword)
                    if fallback_kw != match_keyword.lower().strip():
                        unique_jobs = [
                            j
                            for j in all_cached_jobs_by_link.values()
                            if match_fn(j.get("title", ""), fallback_kw) and _remote_ok(j)
                        ]
                for j in unique_jobs:
                    _tag_level(j)
                age_cutoff = time.time() - RECENT_DAYS * 86400
                unique_jobs = [
                    j for j in unique_jobs if j.get("posted_ts", 0) >= age_cutoff
                ]
                log_app(
                    f"level filter: {keyword!r} → {cache_keyword!r}, {len(unique_jobs)} jobs after filtering"
                )
                _refresh_posted_times(unique_jobs)
                latest_ts = max(cache_fetched_ts_list) if cache_fetched_ts_list else 0
                yield f"event: cached\ndata: {json.dumps({'jobs': unique_jobs, 'fetched_ts': latest_ts, 'fuzzy': is_warmup}, ensure_ascii=False)}\n\n"

                if is_warmup and unique_jobs:
                    existing_links = {str(j.get("link", "")) for j in unique_jobs}
                    direct_jobs = _process(await search_submissions(cache_keyword, req.location))
                    direct_jobs = [j for j in direct_jobs if str(j.get("link", "")) not in existing_links]
                    if direct_jobs:
                        yield f"data: {json.dumps(direct_jobs, ensure_ascii=False)}\n\n"
                    yield "event: done\ndata: {}\n\n"
                    seen_links = {str(j["link"]) for j in unique_jobs if j.get("link")}
                    vector_query = req.raw_input.strip() or keyword
                    vector_supplement = await _fetch_vector_supplement(
                        vector_query, seen_links, req.location, warmup_kws
                    )
                    if vector_supplement:
                        _refresh_posted_times(vector_supplement)
                        yield f"event: vector-results\ndata: {json.dumps({'jobs': vector_supplement, 'count': len(vector_supplement)}, ensure_ascii=False)}\n\n"
                    return

                # Cache hit but jobs empty or non-warmup: show cached jobs then scrape fresh inline.
                try:
                    await cache_touch(cache_keyword, req.location)
                    await vector_mark_nonwarmup_seen(
                        [str(j["link"]) for j in unique_jobs if j.get("link")],
                        time.time(),
                    )
                except Exception as e:
                    log_app(
                        f"[scrape-stream] Redis error updating cache touch: {e}",
                        "ERROR",
                    )
                cached_prefill_jobs = unique_jobs
                cached_prefill_latest_ts = latest_ts

            fuzzy = await cache_fuzzy_get(cache_keyword, req.location, country=country)
            if fuzzy:
                fuzzy_jobs, fuzzy_fetched_ts, fuzzy_matched_kw = fuzzy
                age_cutoff_fuzzy = time.time() - RECENT_DAYS * 86400
                refiltered = [
                    j
                    for j in fuzzy_jobs
                    if match_fn(j.get("title", ""), match_keyword) and _remote_ok(j)
                    and j.get("posted_ts", 0) >= age_cutoff_fuzzy
                ]
                if not refiltered:
                    fallback_kw = strip_generic_role(match_keyword)
                    if fallback_kw != match_keyword.lower().strip():
                        refiltered = [
                            j
                            for j in fuzzy_jobs
                            if match_fn(j.get("title", ""), fallback_kw) and _remote_ok(j)
                            and j.get("posted_ts", 0) >= age_cutoff_fuzzy
                        ]
                for j in refiltered:
                    _tag_level(j)
                if refiltered:
                    log_app(
                        f"cache fuzzy — streaming {len(refiltered)} jobs for {keyword!r}, done"
                    )
                    _refresh_posted_times(refiltered)
                    yield f"event: cached\ndata: {json.dumps({'jobs': refiltered, 'fetched_ts': fuzzy_fetched_ts, 'fuzzy': True}, ensure_ascii=False)}\n\n"
                    if is_warmup:
                        existing_links = {str(j.get("link", "")) for j in refiltered}
                        direct_jobs = _process(await search_submissions(cache_keyword, req.location))
                        direct_jobs = [j for j in direct_jobs if str(j.get("link", "")) not in existing_links]
                        if direct_jobs:
                            yield f"data: {json.dumps(direct_jobs, ensure_ascii=False)}\n\n"
                        yield "event: done\ndata: {}\n\n"
                        return
                    asyncio.create_task(
                        cache_set(
                            cache_keyword, req.location, refiltered, fuzzy_fetched_ts,
                            country=country,
                        )
                    )
                    asyncio.create_task(cache_touch(cache_keyword, req.location))
                    cached_prefill_jobs = cached_prefill_jobs or refiltered
                    cached_prefill_latest_ts = (
                        cached_prefill_latest_ts or fuzzy_fetched_ts
                    )
                else:
                    log_app(
                        f"cache fuzzy — 0 jobs matched {keyword!r} after re-filter, skipping fuzzy"
                    )

            if sem._value == 0:  # noqa: SLF001
                _queue_count += 1
                pos = _queue_count
                yield f"event: queued\ndata: {json.dumps({'position': pos})}\n\n"

            async with sem:
                if _queue_count > 0:
                    _queue_count -= 1
                yield "event: started\ndata: {}\n\n"

                fetch_ts = time.time()

                scrape_kw = fuzzy_matched_kw if fuzzy_matched_kw else cache_keyword
                chromium_sem = _get_chromium_sem()

                async def _run_listing(site: str, fn) -> list[dict]:
                    """Run a listing scrape on the right lane.

                    Requests-only scrapers use the light executor so they return
                    immediately; Chromium scrapers go through the global gate so no
                    more than _CHROMIUM_LIMIT browsers are ever alive at once.
                    """
                    if site in _LIGHT_LISTING:
                        return await loop.run_in_executor(
                            _light_executor, timed_scrape, site, fn, scrape_kw, req.location
                        )
                    async with chromium_sem:
                        # Hard timeout is required here, not just best-effort: a hung
                        # Playwright call blocks loop.run_in_executor's future forever,
                        # and once that thread has actually started running, cancelling
                        # the outer task (e.g. the 120s stream deadline) can't interrupt
                        # it — so without wait_for, a single stuck browser call leaks
                        # this chromium_sem permit permanently, eventually starving out
                        # every other caller (warmup included) with no recovery short of
                        # a restart.
                        return await asyncio.wait_for(
                            loop.run_in_executor(
                                _executor, timed_scrape, site, fn, scrape_kw, req.location
                            ),
                            timeout=45.0,
                        )

                active_scrapers = (
                    _SCRAPERS if country == "VN" else _global_scraper_registry(country)
                )
                futures: dict = {
                    asyncio.ensure_future(_run_listing("linkedin", scrape_linkedin)): "linkedin",
                    asyncio.ensure_future(search_submissions(scrape_kw, req.location)): "direct",
                }
                other_scrapers = {k: v for k, v in active_scrapers.items() if k != "linkedin"}
                for site, fn in other_scrapers.items():
                    futures[asyncio.ensure_future(_run_listing(site, fn))] = site

                all_jobs: list[dict] = (
                    list(cached_prefill_jobs) if cached_prefill_jobs else []
                )
                pending = set(futures.keys())
                deadline = loop.time() + 120.0

                enrich_limit = NON_WARMUP_ENRICH_LIMIT if not is_warmup else 30

                # Per-site enrich config: (display_name, detail_fn, cooldown, initial_sleep)
                # Only LinkedIn needs Phase-2 detail-page enrichment among the global sites —
                # Indeed enriches inline during Phase 1, RemoteOK/WWR already return full
                # descriptions from their API/RSS payload, and Glassdoor is list-page-only
                # by design (see Task 5).
                _ENRICH_CFG = [
                    ("linkedin", scrape_linkedin_detail_one, 3.0, 10.0),
                    ("topcv", scrape_topcv_detail_one, 2.0, 0.0),
                    ("itviec", scrape_itviec_detail_one, 2.0, 0.0),
                    ("topdev", scrape_topdev_detail_one, 2.0, 0.0),
                    ("jobsgo", scrape_jobsgo_detail_one, 2.0, 0.0),
                    ("careerlink", scrape_careerlink_detail_one, 2.0, 0.0),
                    ("glints", scrape_glints_detail_one, 2.0, 0.0),
                    ("viecoi", scrape_viecoi_detail_one, 2.0, 0.0),
                ] if country == "VN" else [
                    ("linkedin", scrape_linkedin_detail_one, 3.0, 10.0),
                ]
                # queue and task keyed by site name
                enrich_queues: dict[str, asyncio.Queue] = {
                    cfg[0]: asyncio.Queue() for cfg in _ENRICH_CFG
                }
                enrich_tasks: dict[str, asyncio.Task | None] = {
                    cfg[0]: None for cfg in _ENRICH_CFG
                }

                async def _site_phase2(
                    site: str,
                    detail_fn,
                    cooldown: float,
                    initial_sleep: float,
                    jobs: list[dict],
                ) -> None:
                    queue = enrich_queues[site]
                    jobs.sort(key=lambda j: j.get("posted_ts", 0.0), reverse=True)
                    log_app(
                        f"{site}: fetching details for {len(jobs)} jobs (streaming, newest first)..."
                    )
                    if initial_sleep:
                        await asyncio.sleep(initial_sleep)
                    for i, job in enumerate(jobs[:enrich_limit]):
                        cd = cooldown if i > 0 else 0.0
                        try:
                            # Wait out the per-site rate-limit cooldown BEFORE taking a
                            # thread, so a sleeping cooldown never pins a pooled worker
                            # (light lane or Chromium).
                            if cd:
                                await asyncio.sleep(cd)
                            if site in _LIGHT_DETAIL:
                                ok = await loop.run_in_executor(
                                    _light_executor, detail_fn, job, 0.0
                                )
                            else:
                                # Chromium detail fetch — share the global browser gate
                                # with listing scrapes so total live Chromium stays <= limit.
                                # Same hard timeout as the listing path above — without it
                                # a hung detail-page fetch leaks this permit forever.
                                async with chromium_sem:
                                    ok = await asyncio.wait_for(
                                        loop.run_in_executor(
                                            _executor, detail_fn, job, 0.0
                                        ),
                                        timeout=60.0,
                                    )
                        except Exception as e:
                            log_app(f"{site} detail error job {i}: {e}", "ERROR")
                            ok = True
                        job["skills"] = extract_skills(
                            job.get("title", ""), job.get("description", "")
                        )
                        await queue.put(job)
                        if site == "linkedin" and not ok:
                            log_app("linkedin: rate-limited — stopping detail fetch")
                            for remaining in jobs[i + 1 : enrich_limit]:
                                remaining["skills"] = extract_skills(
                                    remaining.get("title", ""),
                                    remaining.get("description", ""),
                                )
                                await queue.put(remaining)
                            break
                    await queue.put(None)
                    log_app(f"{site}: finished streaming details")

                def _drain_ready_enriched():
                    for site_name, queue in enrich_queues.items():
                        while not queue.empty():
                            item = queue.get_nowait()
                            if item is None:
                                enrich_tasks[site_name] = None
                            else:
                                yield f"data: {json.dumps([item], ensure_ascii=False)}\n\n"
                            if enrich_tasks[site_name] is None:
                                break

                while pending:
                    time_left = max(0.1, deadline - loop.time())
                    done, pending = await asyncio.wait(
                        pending,
                        return_when=asyncio.FIRST_COMPLETED,
                        timeout=min(15.0, time_left),
                    )
                    if not done:
                        if loop.time() >= deadline:
                            for fut in pending:
                                fut.cancel()
                            log_app(
                                f"stream timeout — cancelling {len(pending)} scraper(s)"
                            )
                            break
                        for chunk in _drain_ready_enriched():
                            yield chunk
                        yield ": keepalive\n\n"
                        continue

                    for fut in done:
                        site = futures[fut]
                        try:
                            result = fut.result()
                        except Exception as e:
                            log_app(f"{site} scraper error: {e}", "ERROR")
                            result = []
                        filtered = _process(result)
                        # Deduplicate against jobs already sent via vector prefill
                        if vector_seen_links:
                            filtered = [
                                j
                                for j in filtered
                                if str(j.get("link", "")) not in vector_seen_links
                            ]
                        all_jobs.extend(filtered)
                        cfg = next((c for c in _ENRICH_CFG if c[0] == site), None)
                        if cfg is not None:
                            yield f"event: {site}-enriching\ndata: {json.dumps({'count': len(filtered)})}\n\n"
                            enrich_tasks[site] = asyncio.create_task(
                                _site_phase2(site, cfg[1], cfg[2], cfg[3], filtered)
                            )
                        if filtered:
                            yield f"data: {json.dumps(filtered, ensure_ascii=False)}\n\n"

                    # Drain any ready enriched items while waiting for more scrapers
                    for chunk in _drain_ready_enriched():
                        yield chunk

                yield "event: done\ndata: {}\n\n"

                # Drain remaining enriched items after all scrapers have finished
                for site_name, task in list(enrich_tasks.items()):
                    if task is None:
                        continue
                    queue = enrich_queues[site_name]
                    enriched_count = 0
                    idle_secs = 0.0
                    while True:
                        try:
                            item = await asyncio.wait_for(queue.get(), timeout=15.0)
                        except asyncio.TimeoutError:
                            idle_secs += 15.0
                            if idle_secs >= ENRICH_IDLE_TIMEOUT:
                                task.cancel()
                                log_app(
                                    f"{site_name}: no enriched job for {idle_secs:.0f}s — giving up",
                                    "ERROR",
                                )
                                break
                            yield ": keepalive\n\n"
                            continue
                        idle_secs = 0.0
                        if item is None:
                            break
                        enriched_count += 1
                        yield f"data: {json.dumps([item], ensure_ascii=False)}\n\n"
                    yield f"event: {site_name}-done\ndata: {json.dumps({'count': enriched_count})}\n\n"

                # Deduplicate before persisting/upserting (cache prefill + live scrape may overlap).
                # For jobsgo/vietnamworks, posted_date is derived from relative text ("3 days ago")
                # and resets on every scrape. Preserve the oldest known posted_ts for these sources.
                _RELATIVE_DATE_SOURCES = {
                    "JobsGo",
                    "VietnamWorks",
                    "TopDev",
                    "CareerViet",
                    "CareerLink",
                    "ViecOi",
                    "Glints",
                }
                by_link: dict[str, dict] = {}
                for job in all_jobs:
                    link = job.get("link")
                    if not link:
                        continue
                    if link in by_link and job.get("source") in _RELATIVE_DATE_SOURCES:
                        prev_ts = by_link[link].get("posted_ts", 0.0)
                        new_ts = job.get("posted_ts", 0.0)
                        if prev_ts > 0 and (new_ts == 0 or prev_ts < new_ts):
                            job = {
                                **job,
                                "posted_ts": prev_ts,
                                "posted_date": by_link[link].get(
                                    "posted_date", job.get("posted_date", "")
                                ),
                            }
                    by_link[link] = job
                all_jobs = list(by_link.values())
                all_jobs.sort(key=lambda j: j.get("posted_ts", 0.0), reverse=True)

                if not is_warmup:
                    seen_links_for_supplement = {
                        str(j["link"]) for j in all_jobs if j.get("link")
                    }
                    vector_query = req.raw_input.strip() or keyword
                    vector_supplement = await _fetch_vector_supplement(
                        vector_query,
                        seen_links_for_supplement,
                        req.location,
                        warmup_kws,
                    )
                    if vector_supplement:
                        _refresh_posted_times(vector_supplement)
                        yield f"event: vector-results\ndata: {json.dumps({'jobs': vector_supplement, 'count': len(vector_supplement)}, ensure_ascii=False)}\n\n"
                        all_jobs = all_jobs + vector_supplement
                        log_app(
                            f"[vector] appended {len(vector_supplement)} related jobs for {keyword!r}"
                        )
                await cache_preserve_posted_dates(cache_keyword, req.location, all_jobs, country=country)
                await cache_set(cache_keyword, req.location, [j for j in all_jobs if j.get("source") != "Direct"], fetch_ts, country=country)
                if not is_warmup:
                    try:
                        await cache_touch(cache_keyword, req.location)
                        await vector_mark_nonwarmup_seen(
                            [str(j["link"]) for j in all_jobs if j.get("link")],
                            time.time(),
                        )
                    except Exception as e:
                        log_app(
                            f"[scrape-stream] Redis error updating cache touch: {e}",
                            "ERROR",
                        )
        finally:
            ip_active_dec(ip)

    return StreamingResponse(
        _counted_stream(
            event_generator(),
            lambda n: _log_stream_done(request, keyword, req.location, intent, typed, ai_ok, n),
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )
