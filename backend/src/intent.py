"""Intent pre-verification for user search queries.

Uses Cloudflare AI to:
1. Fix spelling/typos in the raw query (conservative — never drastic rewrites)
2. Predict search intent and map to the most relevant cached keywords

IP-based search history (last 5 searches) is stored in Redis and passed as
context so the AI can infer intent from the user's recent activity.
"""

import asyncio
import hashlib
import json
import re
import time

# PII patterns to scrub from CV text before sending to external AI
_PII_PATTERNS: list[tuple[str, str]] = [
    # Email addresses
    (r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}", "[EMAIL]"),
    # Phone numbers (Vietnamese and international formats)
    (r"(?<!\d)(\+?84|0)[\s.\-]?\d{2,3}[\s.\-]?\d{3,4}[\s.\-]?\d{3,4}(?!\d)", "[PHONE]"),
    (r"(?<!\d)\+?[1-9]\d{0,2}[\s.\-]?\(?\d{1,4}\)?[\s.\-]?\d{3,4}[\s.\-]?\d{3,6}(?!\d)", "[PHONE]"),
    # URLs
    (r"https?://\S+|www\.\S+", "[URL]"),
    # Dates of birth (various formats)
    (r"\b(?:ngày sinh|date of birth|dob|born)[:\s]+[\d/\-\.]{6,}", "[DOB]"),
    # CMND / CCCD / Passport numbers
    (r"\b(?:CMND|CCCD|Passport|Hộ chiếu|ID)[:\s#]*[\dA-Z]{7,12}\b", "[ID_NUMBER]"),
    # Street addresses (common Vietnamese address patterns)
    (r"\b\d+[,\s]+(?:đường|phố|ngõ|hẻm|tổ|khu|quận|huyện|phường|xã|tỉnh|thành phố)[^\n]{0,60}", "[ADDRESS]"),
]

_PII_RE: list[tuple[re.Pattern, str]] = [
    (re.compile(pat, re.IGNORECASE), repl) for pat, repl in _PII_PATTERNS
]


def _scrub_pii(text: str) -> str:
    """Remove PII from CV text before sending to external LLM."""
    for pattern, replacement in _PII_RE:
        text = pattern.sub(replacement, text)
    return text

import requests

from .cache import get_redis
from .matching import _LEVEL_WORDS, canonical_location, prenormalize_keyword
from .constants import (
    CLOUDFLARE_ACCOUNT_ID,
    CLOUDFLARE_API_BASE,
    CLOUDFLARE_API_TOKEN,
    CLOUDFLARE_FALLBACK_MODELS,
    CLOUDFLARE_MODEL,
)
from .logger import log_app

# Redis key prefix for per-IP search history
_HISTORY_KEY_PREFIX = "search-history:"
# Keep last N searches per IP
_HISTORY_MAX = 5
# TTL for history keys (7 days)
_HISTORY_TTL = 7 * 86400

# Cloudflare AI generation params — deterministic output preferred
_TEMPERATURE = 0.1
_TOP_P = 0.3
_TOP_K = 10
_MAX_TOKENS = 200

# Worst-case latency budget for the whole model chain (the frontend waits 5s for /classify-input).
_CHAIN_BUDGET_SECS = 8
# Per-request timeout for a single Workers AI call.
_REQUEST_TIMEOUT = 10
# HTTP statuses worth retrying on the next model in the chain (model removed/renamed/overloaded).
_RETRY_STATUSES = {400, 404, 408, 429, 500, 502, 503, 504}

# Last Cloudflare AI outcome — read by the admin page via ai_status(). Never holds secrets.
AI_STATUS: dict = {
    "model": None,
    "last_ok_ts": None,
    "last_error": None,
    "last_error_ts": None,
    "ok_count": 0,
    "error_count": 0,
}

_SYSTEM_PROMPT = """\
You are a Vietnamese job-search query assistant. Given a raw user query, \
recent search history, and a list of known cached keywords, return a JSON object with:

1. "corrected": the corrected query — fix ONLY spelling/typos and common \
abbreviations (e.g. "UX designer" → "UI/UX Designer"). \
NEVER change the core intent drastically. If nothing needs fixing, return the original query.
2. "suggested_cache_keyword": the single best matching keyword from the \
provided cached_keywords list that matches the corrected query intent, or null if none fit.
3. "reasoning": one short Vietnamese sentence explaining the correction (or "no change needed").

Rules:
- Only fix obvious spelling errors or expand well-known abbreviations.
- Do NOT add or remove seniority/level words (intern/junior/senior/lead) from the query.
- Do NOT change the job domain (e.g. UX to frontend engineering).
- For "suggested_cache_keyword": the domain (e.g. "AI", "Backend", "Marketing") MUST match \
the query. Do NOT suggest a cached keyword just because it shares a level word. \
Example: "ai intern" must NOT map to "AI Engineer" — return null instead.
- "corrected" must remain close in meaning to the original.
- The reasoning should be concise and in Vietnamese.
- Return ONLY the JSON object, no markdown, no explanation outside the JSON.
"""


def _hash_ip(ip: str) -> str:
    """Return a 16-char irreversible hash of the IP address."""
    return hashlib.sha256(ip.encode()).hexdigest()[:16]


def _history_key(ip: str) -> str:
    return f"{_HISTORY_KEY_PREFIX}{_hash_ip(ip)}"


async def record_search(ip: str, keyword: str, location: str) -> None:
    """Append a search to the IP's history, keeping only the last _HISTORY_MAX entries."""
    try:
        redis = get_redis()
        key = _history_key(ip)
        entry = json.dumps(
            {"keyword": keyword, "location": location, "ts": int(time.time())},
            ensure_ascii=False,
        )
        pipe = redis.pipeline()
        pipe.lpush(key, entry)
        pipe.ltrim(key, 0, _HISTORY_MAX - 1)
        pipe.expire(key, _HISTORY_TTL)
        await pipe.execute()
    except Exception as e:
        log_app(f"[intent] record_search error: {e}", "WARNING")


async def get_search_history(ip: str) -> list[dict]:
    """Return the last _HISTORY_MAX searches for an IP (most recent first)."""
    try:
        redis = get_redis()
        raw_entries = await redis.lrange(_history_key(ip), 0, _HISTORY_MAX - 1)
        result = []
        for raw in raw_entries:
            try:
                result.append(json.loads(raw))
            except Exception:
                pass
        return result
    except Exception as e:
        log_app(f"[intent] get_search_history error: {e}", "WARNING")
        return []


def _model_chain() -> list[str]:
    """Primary model followed by the configured fallbacks, de-duplicated, in order."""
    chain = [CLOUDFLARE_MODEL] + [m for m in CLOUDFLARE_FALLBACK_MODELS if m != CLOUDFLARE_MODEL]
    return chain


def _record_ai(ok: bool, model: str | None, error: str | None = None) -> None:
    """Record the outcome of one Cloudflare AI attempt (never stores the token)."""
    now = int(time.time())
    AI_STATUS["model"] = model
    if ok:
        AI_STATUS["last_ok_ts"] = now
        AI_STATUS["ok_count"] = int(AI_STATUS.get("ok_count") or 0) + 1
    else:
        AI_STATUS["error_count"] = int(AI_STATUS.get("error_count") or 0) + 1
        AI_STATUS["last_error"] = (error or "")[:300]
        AI_STATUS["last_error_ts"] = now


def ai_status() -> dict:
    """Snapshot of the last Cloudflare AI outcome (for the admin page). Never contains secrets."""
    return {**AI_STATUS, "configured": bool(CLOUDFLARE_ACCOUNT_ID and CLOUDFLARE_API_TOKEN),
            "models": _model_chain()}


def _call_cloudflare_ai_with_system(
    system: str, prompt: str, max_tokens: int = _MAX_TOKENS
) -> str | None:
    """Cloudflare AI call with a given system prompt. Returns the assistant reply or None.

    Tries CLOUDFLARE_MODEL first, then each CLOUDFLARE_FALLBACK_MODELS entry, so a model that was
    removed from the Workers AI catalog no longer takes the whole feature down.
    """
    if not CLOUDFLARE_ACCOUNT_ID or not CLOUDFLARE_API_TOKEN:
        err = "CLOUDFLARE_ACCOUNT_ID/CLOUDFLARE_API_TOKEN not set"
        log_app(f"[intent] Cloudflare AI call failed: {err}", "WARNING")
        _record_ai(False, None, err)
        return None

    headers = {
        "Authorization": f"Bearer {CLOUDFLARE_API_TOKEN}",
        "Content-Type": "application/json",
    }
    started = time.time()
    last_err: str | None = None

    for model in _model_chain():
        remaining = _CHAIN_BUDGET_SECS - (time.time() - started)
        if remaining < 1:
            last_err = f"chain budget exhausted ({_CHAIN_BUDGET_SECS}s) before {model}"
            log_app(f"[intent] Cloudflare AI call failed: {last_err}", "WARNING")
            _record_ai(False, model, last_err)
            return None

        url = f"{CLOUDFLARE_API_BASE}/{CLOUDFLARE_ACCOUNT_ID}/ai/run/{model}"
        payload = {
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": prompt},
            ],
            "max_tokens": max_tokens,
            "temperature": _TEMPERATURE,
            "top_p": _TOP_P,
            "top_k": _TOP_K,
        }
        # Only Qwen models understand the thinking switch; other models reject unknown kwargs.
        if "qwen" in model:
            payload["chat_template_kwargs"] = {"enable_thinking": False}

        try:
            resp = requests.post(
                url,
                headers=headers,
                json=payload,
                timeout=min(_REQUEST_TIMEOUT, remaining),
            )
        except requests.RequestException as e:
            last_err = f"{model}: {type(e).__name__}: {e}"
            log_app(f"[intent] Cloudflare AI call failed: {last_err}", "WARNING")
            _record_ai(False, model, last_err)
            continue

        if resp.status_code != 200:
            last_err = f"{model}: HTTP {resp.status_code} {(resp.text or '')[:200]}"
            log_app(f"[intent] Cloudflare AI call failed: {last_err}", "WARNING")
            _record_ai(False, model, last_err)
            if resp.status_code in (401, 403):
                # Same credentials for every model — no point trying the rest.
                return None
            if resp.status_code in _RETRY_STATUSES:
                continue
            return None

        try:
            data = resp.json()
        except ValueError as e:
            last_err = f"{model}: invalid JSON response: {e}"
            log_app(f"[intent] Cloudflare AI call failed: {last_err}", "WARNING")
            _record_ai(False, model, last_err)
            continue

        result = data.get("result", {}) if isinstance(data, dict) else {}

        # Cloudflare's response schema can vary by model.
        # Observed formats:
        # 1) {"result": {"response": "..."}} (some models return an already-parsed dict/list)
        # 2) OpenAI-ish: {"result": {"choices": [{"message": {"content": "..."}}]}}
        # Some models (e.g. qwen3*) may emit the actual text in message.reasoning_content
        # with message.content being null, even with enable_thinking=False.
        direct = result.get("response")
        if isinstance(direct, (dict, list)):
            direct = json.dumps(direct, ensure_ascii=False)
        direct = (direct or "").strip() if isinstance(direct, str) else ""
        if direct:
            _record_ai(True, model)
            return direct

        choices = result.get("choices") or []
        if choices:
            msg = (choices[0] or {}).get("message") or {}
            content = (msg.get("content") or "").strip()
            if content:
                _record_ai(True, model)
                return content
            reasoning = (msg.get("reasoning_content") or "").strip()
            if reasoning:
                _record_ai(True, model)
                return reasoning

        last_err = f"{model}: empty response"
        log_app(f"[intent] Cloudflare AI call failed: {last_err}", "WARNING")
        _record_ai(False, model, last_err)
        continue

    return None



def _call_cloudflare_ai(prompt: str) -> str | None:
    """Cloudflare AI call with the default suggest-query system prompt."""
    return _call_cloudflare_ai_with_system(_SYSTEM_PROMPT, prompt)


async def _ai_call_async(
    system: str, prompt: str, max_tokens: int = _MAX_TOKENS
) -> str | None:
    """Run the blocking Cloudflare AI call in a worker thread with a hard deadline."""
    try:
        return await asyncio.wait_for(
            asyncio.to_thread(_call_cloudflare_ai_with_system, system, prompt, max_tokens),
            timeout=_CHAIN_BUDGET_SECS + 1,
        )
    except asyncio.TimeoutError:
        _record_ai(False, None, f"async deadline {_CHAIN_BUDGET_SECS + 1}s exceeded")
        log_app("[intent] Cloudflare AI call timed out (async deadline)", "WARNING")
        return None


def _parse_ai_response(raw: str) -> dict | None:
    """Parse the AI JSON response, tolerating markdown code fences."""
    try:
        cleaned = raw.strip().strip("`").lstrip("json").strip()
        m = re.search(r"\{.*\}", cleaned, re.DOTALL)
        if m:
            cleaned = m.group(0)
        return json.loads(cleaned)
    except Exception:
        pass
    return None


# ── Input classification ──────────────────────────────────────────────────────

_CV_SECTION_HEADERS = {
    "education",
    "skills",
    "experience",
    "summary",
    "objective",
    "projects",
    "certifications",
    "languages",
    "references",
    "awards",
    "publications",
    "interests",
    "hobbies",
    "contact",
    "profile",
}

_CLASSIFY_SYSTEM_PROMPT = """\
You are a Vietnamese job-search assistant. Given user input, do two things:
1. Classify whether it is a short job title, a CV / skill list, or completely unrelated to job search.
2. Extract the single best job title keyword to search for (unless unrelated).

Return ONLY a JSON object:
{
  "input_type": "job_title" | "cv_or_skills" | "not_job",
  "keyword": "<2-5 word English job title, or \"\" for not_job>",
  "alternatives": ["<related job title>", "<related job title>"],
  "estimated_years": <number | null>,
  "estimated_level": "intern" | "fresher" | "junior" | "middle" | "senior" | "lead" | "principal" | "staff" | null,
  "reasoning": "<one short sentence in Vietnamese>"
}

Classification rules:
- "job_title": the entire input is a short role name (≤6 words), in ANY language including Vietnamese, e.g. "AI Engineer", "Data Scientist", "kỹ sư hoá học", "lập trình viên", "nhân viên kinh doanh", "Social content", "Content marketing", "Brand design"
- "cv_or_skills": anything longer — a resume, skill list, bio, or sentences describing experience
- "not_job": input is a greeting, random text, question, or anything not related to job search (e.g. "Hi", "hello", "what is the weather?", "tell me a joke"). Set keyword to "" when using this type, but still populate "alternatives" with 3–5 job titles that are most likely what the user is actually looking for based on any topic in their input (e.g. "hello" → common job titles; "I love cooking" → ["Chef", "Food Technologist", "Restaurant Manager"]). IMPORTANT: short noun phrases that could be a role or specialization (e.g. "Social content", "Content marketing", "Brand design", "Video editing") are job titles, NOT "not_job".
- Salary questions ("lương", "mức lương", "tiền lương", "salary", "how much does a developer earn") and soft skills ("kỹ năng mềm", "soft skills") are "not_job": keyword "", and still give 3–5 job titles as alternatives.
- Level-only input ("fresher", "intern", "internship", "junior", "senior", "thực tập sinh"): input_type "not_job", keyword "", set estimated_level to that level, and alternatives = 4–5 common job titles WITH that level, e.g. "Fresher Software Engineer", "Fresher Business Analyst", "Fresher Data Analyst", "Fresher Marketing Executive".
- "kỹ năng X" (skill X): treat X as a skill and return the job title that uses it, e.g. "kỹ năng python" → "Python Developer".
- Ambiguous Vietnamese phrases (e.g. "thực tập sinh quay"): pick the single most likely job title ("Videographer Intern") and still give 3–5 alternatives.

Vietnamese job title translation (always translate Vietnamese job titles to English for the keyword field):
- "kỹ sư" → "Engineer", "lập trình viên" → "Developer", "nhân viên" → "Staff/Executive"
- "trưởng nhóm/phòng" → "Lead/Manager", "giám đốc" → "Director", "thực tập sinh" → "Intern"
- Translate the full Vietnamese title to a clean English job title, e.g. "kỹ sư hoá học" → "Chemical Engineer", "lập trình viên Python" → "Python Developer"

Spelling:
- Fix obvious typos in English words before extracting the keyword: "Techinical Support" → "Technical Support", "busines inteligence" → "Business Intelligence Analyst".
- Never change the meaning of Vietnamese words; only translate them to English as described above.

Abbreviation expansion (Vietnamese tech community shorthand — expand these before extracting keyword):
- "de" → "Data Engineer", "da" → "Data Analyst", "ds" → "Data Scientist"
- "be" → "Backend Engineer", "fe" → "Frontend Engineer", "fs" → "Fullstack Engineer"
- "ba" → "Business Analyst", "pm" → "Product Manager", "po" → "Product Owner"
- "qa" → "QA Engineer", "qc" → "QC Engineer", "devops" stays as "DevOps Engineer"
- "go" / "golang" → "Golang Developer", "bi" → "Business Intelligence Analyst", "js" → "JavaScript Developer"
- Apply expansion even when combined with level words, e.g. "de intern" → "Data Engineer Intern", "senior be" → "Senior Backend Engineer"

Keyword extraction rules:
- NEVER use CV section headers (EDUCATION, SKILLS, EXPERIENCE, SUMMARY, etc.) as the keyword
- For a CV: look at the EXPERIENCE section and pick the most recent or most senior job title
- For a skill list: infer the most fitting standard job title from the skills
- PRESERVE seniority/level words (Senior/Junior/Lead/Principal/Staff/Intern/Fresher) exactly as the user wrote them — do NOT strip or change them
- NEVER include dates, months (January..December, Jan..Dec), years, or "Present"/"Current"
- NEVER include company names, locations, or employment type (Full-time/Part-time/Contract)
- The keyword must be a clean English job title of EXACTLY 2–5 words. If the input is a single technology/tool/abbreviation (e.g. "RAG", "LLM", "Python", "AWS"), append the most fitting role word (Engineer/Developer/Scientist/Analyst/Architect) — e.g. "RAG" → "RAG Engineer", "Python" → "Python Developer", "AWS" → "Cloud Engineer".
- alternatives: provide 3–6 closely related standard English job titles (2–5 words each). No duplicates.
- alternatives MUST be job titles (not skills). Preserve the same level/seniority as the user specified.
- estimated_years / estimated_level rules (ALWAYS populate these fields):
  * For "cv_or_skills": sum the duration of all work experience entries (e.g. "2020–2022" = 2 yrs, "Jan 2019 – Present" = years until now). If the CV explicitly states a level (Junior/Middle/Senior/Lead/Principal) use that instead of calculating.
    - 0 years / student / no work experience → "intern"
    - stated fresher or < 1 year experience → "fresher"
    - less than 3 years (< 3) → "junior"
    - 3 to 5 years (≥ 3 and ≤ 5) → "middle"
    - more than 5 years (> 5) → "senior"
    - stated Lead/Team Lead explicitly → "lead"
    - stated Principal explicitly → "principal"
    - stated Staff Engineer explicitly → "staff"
    - Examples: 0 yrs → "intern", 0.5 yrs → "fresher", 2 yrs → "junior", 3 yrs → "middle", 6 yrs → "senior"
  * For "job_title": if the query contains a level word (junior/senior/middle/lead/intern/fresher), set estimated_level accordingly; otherwise set both fields to null.
  * For "not_job": set both fields to null.

Examples (input → input_type / keyword):
- "python" → job_title / "Python Developer"
- "php" → job_title / "PHP Developer"
- "go" → job_title / "Golang Developer"
- "Embedded" → job_title / "Embedded Engineer"
- "Business intelligence" → job_title / "Business Intelligence Analyst"
- "UX designer" → job_title / "UX Designer"
- "Techinical Support" → job_title / "Technical Support"
- "kỹ năng python" → job_title / "Python Developer"
- "thực tập sinh quay" → job_title / "Videographer Intern"
- "fresher" → not_job / "" (estimated_level "fresher", alternatives with the "Fresher" prefix)
- "lương" → not_job / ""
- "kỹ năng mềm" → not_job / ""

Return ONLY the JSON, no markdown, no explanation
"""



def _extract_job_title_fallback(raw_input: str) -> str:
    """Return the first non-header line of the input, truncated to 60 chars.

    Used when Cloudflare AI is unavailable.
    """
    lines = [ln.strip() for ln in raw_input.splitlines() if ln.strip()]
    for ln in lines:
        if ln.lower().strip(":") not in _CV_SECTION_HEADERS:
            return ln[:60]
    return raw_input.strip()[:60]


async def classify_and_extract(raw_input: str) -> dict:
    """Classify user input as job_title or cv_or_skills, and extract a clean keyword.

    Returns:
      {
        "input_type": "job_title" | "cv_or_skills" | "not_job",
        "keyword": str,   # clean job title to search
        "alternatives": list[str],
        "reasoning": str,
        "is_job_title": bool,
        "estimated_level": str | None,
        "estimated_years": float | None,
        "ai_ok": bool,    # False when the AI reply was missing/unparseable
      }
    """
    prompt = f'User input:\n"""\n{_scrub_pii(raw_input[:3000])}\n"""'
    # Deterministic cleanup first: it is the only thing that works when AI is down.
    pre = prenormalize_keyword(raw_input)
    raw_reply = await _ai_call_async(_CLASSIFY_SYSTEM_PROMPT, prompt, max_tokens=220)

    first_line_raw = _extract_job_title_fallback(raw_input)
    first_line = first_line_raw.strip()
    is_short = len(raw_input.strip().split()) <= 6 and "\n" not in raw_input.strip()
    fallback = {
        "input_type": "job_title" if is_short else "cv_or_skills",
        "keyword": first_line,
        "alternatives": [],
        "reasoning": "AI unavailable",
        "is_job_title": is_short,
        "estimated_level": None,
        "estimated_years": None,
        "ai_ok": False,
    }

    if pre["kind"] == "title":
        fallback = {
            "input_type": "job_title",
            "keyword": pre["keyword"],
            "alternatives": [],
            "reasoning": "AI unavailable",
            "is_job_title": True,
            "estimated_level": None,
            "estimated_years": None,
            "ai_ok": False,
        }
    elif pre["kind"] == "not_job":
        fallback = {
            "input_type": "not_job",
            "keyword": "",
            "alternatives": [
                "Business Analyst",
                "Marketing Executive",
                "Software Engineer",
                "Data Analyst",
                "Sales Executive",
            ],
            "reasoning": "AI unavailable",
            "is_job_title": False,
            "estimated_level": None,
            "estimated_years": None,
            "ai_ok": False,
        }
    elif pre["kind"] == "level_only":
        level = pre["level"]
        level_word = level.capitalize() if level else ""
        fallback = {
            "input_type": "not_job",
            "keyword": "",
            "alternatives": [
                f"{level_word} {t}".strip()
                for t in (
                    "Software Engineer",
                    "Business Analyst",
                    "Data Analyst",
                    "Marketing Executive",
                )
            ],
            "reasoning": "AI unavailable",
            "is_job_title": False,
            "estimated_level": level,
            "estimated_years": None,
            "ai_ok": False,
        }

    if not raw_reply:
        log_app(
            f"[intent] classify FALLBACK (no AI reply) input={raw_input[:60]!r}"
            f" pre={pre['kind']!r} keyword={fallback['keyword']!r}",
            "WARNING",
        )
        return fallback

    parsed = _parse_ai_response(raw_reply)
    if not parsed or "keyword" not in parsed:
        log_app(
            f"[intent] classify_and_extract unparseable: {raw_reply[:200]!r}", "WARNING"
        )
        return fallback

    input_type = parsed.get("input_type", "job_title")
    if input_type not in ("job_title", "cv_or_skills", "not_job"):
        input_type = "job_title"
    is_job_title = input_type == "job_title"

    keyword = (parsed.get("keyword") or "").strip()
    if input_type == "not_job":
        keyword = ""
    elif not keyword:
        # AI said job_title/cv but gave no keyword: use the deterministic rewrite.
        if is_job_title and pre["kind"] == "title":
            keyword = pre["keyword"]
        else:
            keyword = first_line
    # Reject if AI returned a section header (e.g. "EDUCATION")
    if keyword and keyword.lower() in _CV_SECTION_HEADERS:
        log_app(
            f"[intent] AI returned section header as keyword, using fallback: {keyword!r}",
            "WARNING",
        )
        keyword = first_line

    # Optional related titles
    alternatives_raw = parsed.get("alternatives")
    alternatives: list[str] = []
    if isinstance(alternatives_raw, list):
        for a in alternatives_raw:
            if not isinstance(a, str):
                continue
            t = a.strip()
            if not t:
                continue
            # Keep short job-title-like strings.
            if len(t.split()) < 2 or len(t.split()) > 6:
                continue
            if t.lower() == keyword.lower():
                continue
            if t.lower() in {x.lower() for x in alternatives}:
                continue
            alternatives.append(t)
            if len(alternatives) >= 6:
                break

    _VALID_LEVELS = {"intern", "fresher", "junior", "middle", "senior", "lead", "principal", "staff"}
    estimated_level_raw = parsed.get("estimated_level")
    estimated_level = (
        estimated_level_raw.lower()
        if isinstance(estimated_level_raw, str) and estimated_level_raw.lower() in _VALID_LEVELS
        else None
    )
    estimated_years_raw = parsed.get("estimated_years")
    estimated_years = (
        float(estimated_years_raw)
        if isinstance(estimated_years_raw, (int, float))
        else None
    )

    log_app(
        f"[intent] classify input={raw_input[:60]!r} type={input_type!r} keyword={keyword!r}"
        f" level={estimated_level!r} years={estimated_years} ai_ok=True"
    )
    return {
        "input_type": input_type,
        "keyword": keyword,
        "alternatives": alternatives,
        "reasoning": (parsed.get("reasoning") or "").strip(),
        "is_job_title": is_job_title,
        "estimated_level": estimated_level,
        "estimated_years": estimated_years,
        "ai_ok": True,
    }


# ── City normalization ────────────────────────────────────────────────────────

_CITY_NORMALIZE_SYSTEM_PROMPT = """\
You are a location-normalization assistant for a job search app covering Vietnam, the United States, the United Kingdom, and Singapore. Given free-text city input (which may contain typos, abbreviations, or extra text like a country name), return the canonical city name.

Return ONLY a JSON object:
{
  "city": "<canonical city name>",
  "reasoning": "<one short sentence>"
}

Rules:
- Correct obvious typos and expand common abbreviations, e.g. "hcmc" / "hcm" / "sai gon" → "Ho Chi Minh City", "ha noi" / "hanoi" → "Ha Noi", "nyc" / "new york city" → "New York", "sg" / "singapore" → "Singapore", "london uk" → "London", "remote" → "Remote".
- If the input already looks like a clean, correctly-spelled city name, return it unchanged (do not paraphrase or translate a city name that's already correct).
- If the input is empty, unclear, or not a recognizable place name, return it unchanged as "city" — do not guess or fabricate a city.
- Do not add a country name or extra text to the "city" field — city name only.
- Return ONLY the JSON, no markdown, no explanation.
"""

def _canonicalize_city(city: str) -> str:
    """Snap a city string to the exact canonical form used by the cache.

    Accent-insensitive: "Hồ Chí Minh", "ho chi minh" and "HCM" all resolve to
    "Ho Chi Minh City", matching the warmup cache keys.
    """
    return canonical_location(city)


def normalize_city(raw_city: str) -> dict:
    """Normalize free-text city input via AI (typo correction, abbreviation expansion).

    Falls back to the trimmed raw input if AI is unavailable or the response
    is unparseable — never blocks or fails the search. Both paths are passed
    through _canonicalize_city() so known aliases always resolve to the exact
    string the warmup cache and scrapers expect, regardless of AI availability.
    """
    raw = raw_city.strip()[:100]
    if not raw:
        return {"city": "", "reasoning": "empty input"}

    fallback = {"city": _canonicalize_city(raw), "reasoning": "AI unavailable"}
    raw_reply = _call_cloudflare_ai_with_system(
        _CITY_NORMALIZE_SYSTEM_PROMPT, f'City input: "{raw}"', max_tokens=100
    )
    if not raw_reply:
        return fallback

    parsed = _parse_ai_response(raw_reply)
    if not parsed or "city" not in parsed:
        return fallback

    city = (parsed.get("city") or raw).strip()
    if not city:
        return fallback
    return {"city": _canonicalize_city(city), "reasoning": parsed.get("reasoning", "")}


async def suggest_query(
    raw_keyword: str,
    ip: str,
    cached_keywords: list[str],
) -> dict:
    """Pre-verify user input with Cloudflare AI + IP history context.

    Returns a dict:
      {
        "corrected": str,          # spelling-fixed query (or original if no change)
        "changed": bool,           # True when corrected != original (ignoring case/strip)
        "suggested_cache_keyword": str | None,  # best cache-key match, or None
        "reasoning": str,
      }

    Falls back to the original query if AI is unavailable or slow.
    """
    history = await get_search_history(ip)

    history_text = ""
    if history:
        history_lines = [
            f"  - {h['keyword']} ({h.get('location', '')})" for h in history
        ]
        history_text = "Recent searches by this user:\n" + "\n".join(history_lines)
    else:
        history_text = "No recent search history available."

    # Provide top-50 cached keywords as candidates (avoid huge prompts)
    kw_sample = cached_keywords[:50]
    cached_kw_text = ", ".join(f'"{k}"' for k in kw_sample) if kw_sample else "none"

    prompt = (
        f'User raw query: "{raw_keyword}"\n\n'
        f"{history_text}\n\n"
        f"Available cached_keywords (pick the best one or null): [{cached_kw_text}]"
    )

    raw_reply = await _ai_call_async(_SYSTEM_PROMPT, prompt)

    fallback = {
        "corrected": raw_keyword,
        "changed": False,
        "suggested_cache_keyword": None,
        "reasoning": "AI unavailable — returning original query.",
    }

    if not raw_reply:
        return fallback

    parsed = _parse_ai_response(raw_reply)
    if not parsed:
        log_app(f"[intent] unparseable AI response: {raw_reply[:200]!r}", "WARNING")
        return fallback

    corrected = (parsed.get("corrected") or raw_keyword).strip()
    # Safety: reject if corrected is more than 2× the length of original (drastic rewrite)
    if len(corrected) > max(len(raw_keyword) * 2, len(raw_keyword) + 20):
        log_app(f"[intent] AI correction too long, rejecting: {corrected!r}", "WARNING")
        corrected = raw_keyword

    changed = corrected.lower().strip() != raw_keyword.lower().strip()
    suggested = parsed.get("suggested_cache_keyword") or None
    # Validate suggested keyword is actually in the list
    if suggested and suggested not in cached_keywords:
        # Case-insensitive lookup
        lower_map = {k.lower(): k for k in cached_keywords}
        suggested = lower_map.get(suggested.lower())
    # Guard: reject suggested cache keyword if its domain words don't overlap
    # with the non-level words in the corrected query.
    # e.g. "ai intern" must not map to "AI Engineer" — "intern" is a level word,
    # so only "ai" is a domain word; "AI Engineer" contains "ai" → allowed.
    # But "backend intern" must not map to "AI Engineer" — "backend" ≠ "ai".
    if suggested:
        query_words = set(corrected.lower().split())
        domain_words = query_words - _LEVEL_WORDS
        suggested_words = set(suggested.lower().split())
        if domain_words and not (domain_words & suggested_words):
            log_app(
                f"[intent] rejected suggested_cache_keyword {suggested!r}: "
                f"domain mismatch with query {corrected!r}",
                "WARNING",
            )
            suggested = None

    log_app(
        f"[intent] suggest_query ip={ip} raw={raw_keyword!r} corrected={corrected!r} "
        f"changed={changed} suggested={suggested!r}"
    )

    return {
        "corrected": corrected,
        "changed": changed,
        "suggested_cache_keyword": suggested,
        "reasoning": (parsed.get("reasoning") or "").strip(),
    }
