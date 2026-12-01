import difflib
import re
import unicodedata
from datetime import datetime, timezone

from .constants import SYNONYMS, COMPILED_SKILLS

_LEVEL_WORDS = {
    "senior", "sr", "junior", "jr", "intern", "internship",
    "fresher", "staff", "principal", "mid", "entry",
    "associate", "lead",
}

# Maps an AI-inferred experience level to the title words that represent it in job listings.
# Used to tag level_match on results when a CV is submitted without an explicit level keyword.
LEVEL_SYNONYMS: dict[str, set[str]] = {
    "intern":    {"intern", "internship"},
    "fresher":   {"fresher"},
    "junior":    {"junior"},
    "middle":    {"middle", "mid"},
    "senior":    {"senior"},
    "lead":      {"lead"},
    "principal": {"principal"},
    "staff":     {"staff"},
}

# Canonical location strings. Cache keys require an EXACT location match, and the
# warmup system writes under _WARMUP_LOCATIONS ("Ho Chi Minh City", "Ha Noi"), so
# any accent/casing/abbreviation difference ("Hồ Chí Minh", "hcm") would miss the
# cache and trigger a brand-new scrape. Lookups are accent-insensitive (see
# _fold_location), so both "Hồ Chí Minh" and "ho chi minh" resolve here.
_CITY_CANONICAL_ALIASES: dict[str, str] = {
    "ha noi": "Ha Noi",
    "hanoi": "Ha Noi",
    "ho chi minh": "Ho Chi Minh City",
    "ho chi minh city": "Ho Chi Minh City",
    "hcm": "Ho Chi Minh City",
    "hcmc": "Ho Chi Minh City",
    "tp hcm": "Ho Chi Minh City",
    "tphcm": "Ho Chi Minh City",
    "tp ho chi minh": "Ho Chi Minh City",
    "thanh pho ho chi minh": "Ho Chi Minh City",
    "sai gon": "Ho Chi Minh City",
    "saigon": "Ho Chi Minh City",
    "da nang": "Da Nang",
    "da nang city": "Da Nang",
    "danang": "Da Nang",
    # Provinces that show up in real searches but are not warmup locations.
    "binh duong": "Binh Duong",
    "dong nai": "Dong Nai",
    "hai phong": "Hai Phong",
    "can tho": "Can Tho",
    "bac ninh": "Bac Ninh",
    "remote": "Remote",
}


def _fold(value: str) -> str:
    """Lowercase a string and strip Vietnamese diacritics, keeping punctuation.

    "Hồ Chí Minh" → "ho chi minh", ".NET" → ".net", "C#" → "c#".
    Punctuation matters for tech keywords, so unlike _fold_location nothing is removed.
    """
    text = unicodedata.normalize("NFD", value or "")
    text = "".join(ch for ch in text if unicodedata.category(ch) != "Mn")
    return text.replace("đ", "d").replace("Đ", "D").lower()


def _fold_location(value: str) -> str:
    """Lowercase a location and strip Vietnamese diacritics for alias lookup.

    "Hồ Chí Minh" → "ho chi minh", "Hà Nội" → "ha noi", "TP. HCM" → "tp hcm".
    """
    text = re.sub(r"[.,]", " ", _fold(value))
    return re.sub(r"\s+", " ", text).strip()


def canonical_location(location: str) -> str:
    """Snap a city/location string to the exact form the cache and scrapers use.

    Returns the original (trimmed) string when it is not a known alias, so
    free-text and international locations keep working unchanged.
    """
    raw = (location or "").strip()
    if not raw:
        return raw
    return _CITY_CANONICAL_ALIASES.get(_fold_location(raw), raw)


# Generic role nouns that carry little discriminating signal on their own.
# Stripped when building a fallback match keyword so "LLM Specialist" → "llm"
# still matches cached "LLM Engineer" jobs.
_GENERIC_ROLE_WORDS = {
    "engineer", "developer", "dev", "specialist", "analyst", "consultant",
    "architect", "manager", "officer", "executive", "head",
    "coordinator", "administrator", "admin", "technician", "expert",
    "programmer", "coder", "designer", "researcher", "scientist",
}


def strip_generic_role(keyword: str) -> str:
    """Return keyword with generic role nouns removed, lowercased.

    Used as a fallback match keyword so niche titles like 'LLM Specialist'
    still match cached jobs with titles like 'LLM Engineer'.
    Returns the original lowercased keyword if stripping leaves nothing.
    """
    words = keyword.lower().strip().split()
    stripped = [w for w in words if w not in _GENERIC_ROLE_WORDS and w not in _LEVEL_WORDS]
    return " ".join(stripped).strip() or keyword.lower().strip()

# Common job-related English vocabulary for typo correction
_JOB_VOCABULARY = {
    # Roles & positions
    "engineer", "developer", "architect", "manager", "director", "lead",
    "specialist", "analyst", "consultant", "coordinator", "officer", "executive",
    # Marketing & business roles
    "marketing", "sales", "finance", "accounting", "operations", "logistics",
    "procurement", "legal", "compliance", "audit", "hr", "recruitment",
    "communications", "branding", "advertising", "strategy", "planning",
    # Engineering roles
    "backend", "frontend", "fullstack", "devops", "platform", "infrastructure",
    "reliability", "security", "quality", "automation", "database", "cloud",
    # Tech stack
    "python", "java", "javascript", "typescript", "golang", "rust", "php", "ruby",
    "csharp", "dotnet", "cpp", "nodejs", "react", "angular", "vue", "django",
    # Job titles
    "scientist", "researcher", "designer", "product", "business", "data",
    "machine", "learning", "artificial", "intelligence", "ai", "ml",
    # Additional common words
    "tech", "technical", "head", "software",
    # Support / mobile / ops vocabulary seen in real searches
    "support", "embedded", "tester", "golang", "flutter", "android", "ios",
    "helpdesk", "administrator", "network", "system", "systems",
}


def strip_level(keyword: str) -> str:
    """Return keyword with seniority/level words removed, lowercased and stripped."""
    words = keyword.lower().strip().split()
    return " ".join(w for w in words if w not in _LEVEL_WORDS).strip() or keyword.lower().strip()


def _correct_typo_word(typo: str, all_words: list[str]) -> str:
    """Return the best spelling correction using vocabulary + fuzzy matching.

    Priority order:
    1. Exact match in vocabulary (fastest)
    2. Close fuzzy match in vocabulary (similarity > 0.65, first char match, len diff <= 2)
    3. Fuzzy match in all_words (warmup keywords + vocabulary combined)
    4. Original typo if no match found

    Vocabulary-based correction prevents false positives like "dotnet" → "frontend".
    """
    typo_lower = typo.lower()

    # 1. Exact match in vocabulary
    if typo_lower in _JOB_VOCABULARY:
        return typo_lower

    # 2. Fuzzy match in vocabulary (higher priority than all_words)
    vocab_match = None
    best_vocab_score = 0.0
    for vocab_word in _JOB_VOCABULARY:
        if not (typo_lower and vocab_word and typo_lower[0] == vocab_word[0]):
            continue
        score = _word_similarity(typo_lower, vocab_word)
        if score > 0.65 and abs(len(vocab_word) - len(typo_lower)) <= 2 and score > best_vocab_score:
            vocab_match = vocab_word
            best_vocab_score = score

    if vocab_match:
        return vocab_match

    # 3. Fuzzy match in all_words (warmup keywords) as fallback
    best_match = typo_lower
    best_score = 0.0
    for candidate in all_words:
        if typo_lower == candidate:
            return candidate
        if not (typo_lower and candidate and typo_lower[0] == candidate[0]):
            continue
        score = _word_similarity(typo_lower, candidate)
        if score > 0.65 and abs(len(candidate) - len(typo_lower)) <= 2 and score > best_score:
            best_match = candidate
            best_score = score

    return best_match


def correct_keyword_typos(keyword: str, all_known_keywords: list[str]) -> str:
    """Correct typos in keyword by matching against words from known warmup keywords.

    For each word in the keyword, find the best match from all words in all_known_keywords.
    Example: "enginner" (typo) → finds "engineer" from "Backend Engineer", "Frontend Engineer", etc.
    """
    keyword_lower = keyword.lower().strip()
    words = keyword_lower.split()

    all_known_words = set()
    for kw in all_known_keywords:
        kw_words = kw.lower().split()
        all_known_words.update(kw_words)

    corrected = []
    for word in words:
        if len(word) >= 3:
            corrected_word = _correct_typo_word(word, list(all_known_words))
            corrected.append(corrected_word)
        else:
            corrected.append(word)

    return " ".join(corrected)


def _word_similarity(a: str, b: str) -> float:
    """Return character-level Jaccard similarity between two strings."""
    if not a or not b:
        return 0.0
    set_a = set(a)
    set_b = set(b)
    return len(set_a & set_b) / len(set_a | set_b)


# ── Deterministic keyword pre-normalisation (no AI) ───────────────────────────
#
# Cloudflare AI is best-effort: when it is down (or the configured model is gone)
# every search used to run with the raw input ("php", "kỹ năng python", "fresher").
# prenormalize_keyword() fixes the common cases in pure Python so classification
# still returns a usable job title without the network.

# Folded phrases that are questions about pay or soft skills, not roles.
_NOT_JOB_PHRASES = {
    "luong",
    "muc luong",
    "tien luong",
    "salary",
    "ky nang mem",
    "soft skills",
    "soft skill",
}

# Levels we are willing to echo back as a search level.
_LEVEL_ONLY_VALUES = {"fresher", "junior", "senior", "lead", "principal", "staff"}

# Single technology/tool/abbreviation → standard English job title (folded keys).
_SINGLE_TOKEN_ROLES: dict[str, str] = {
    "python": "Python Developer",
    "php": "PHP Developer",
    "java": "Java Developer",
    "go": "Golang Developer",
    "golang": "Golang Developer",
    "javascript": "JavaScript Developer",
    "js": "JavaScript Developer",
    "typescript": "TypeScript Developer",
    "node": "Node.js Developer",
    "nodejs": "Node.js Developer",
    "react": "React Developer",
    "reactjs": "React Developer",
    "vue": "Vue.js Developer",
    "angular": "Angular Developer",
    ".net": ".NET Developer",
    "dotnet": ".NET Developer",
    "c#": ".NET Developer",
    "ruby": "Ruby Developer",
    "rust": "Rust Developer",
    "flutter": "Flutter Developer",
    "android": "Android Developer",
    "ios": "iOS Developer",
    "embedded": "Embedded Engineer",
    "devops": "DevOps Engineer",
    "tester": "QA Engineer",
    "frontend": "Frontend Engineer",
    "front-end": "Frontend Engineer",
    "backend": "Backend Engineer",
    "back-end": "Backend Engineer",
    "fullstack": "Fullstack Engineer",
    "full-stack": "Fullstack Engineer",
    "bi": "Business Intelligence Analyst",
    "sql": "SQL Developer",
}

# Two-word specialisations (folded keys).
_TWO_TOKEN_ROLES: dict[str, str] = {
    "business intelligence": "Business Intelligence Analyst",
    "machine learning": "Machine Learning Engineer",
    "data science": "Data Scientist",
    "technical support": "Technical Support",
}


def _strip_skill_prefix(words: list[str]) -> list[str]:
    """Drop a leading "kỹ năng" / "skill" / "skills" ("kỹ năng python" → ["python"])."""
    folded = [_fold(w) for w in words]
    if len(folded) >= 2 and folded[0] == "ky" and folded[1] == "nang":
        return words[2:]
    if folded and folded[0] in ("skill", "skills"):
        return words[1:]
    return words


def _title_word(word: str) -> str:
    """Title-case a word, keeping all-caps acronyms ("PHP", "AWS") intact."""
    if not word:
        return word
    if len(word) > 1 and word.isupper():
        return word
    return word[0].upper() + word[1:]


def _strict_typo_fix(word: str) -> str:
    """Correct only near-certain single-word typos; never rewrite a real title.

    _correct_typo_word (Jaccard > 0.65) is too loose for user-visible keywords: it
    turned "Accountant" into "Accounting" and "Producer" into "Product". Here a
    candidate must be the same first letter, at most one character longer/shorter,
    and >= 0.9 similar, which accepts "Techinical" → "Technical" (0.947) and
    rejects "accountant"/"accounting" (0.80) or "producer"/"product" (0.86).
    """
    if len(word) < 5 or not word.isascii() or not word.isalpha():
        return word
    lowered = word.lower()
    if lowered in _JOB_VOCABULARY:
        return lowered

    best: str | None = None
    best_ratio = 0.0
    for candidate in _JOB_VOCABULARY:
        if not candidate or candidate[0] != lowered[0]:
            continue
        if abs(len(candidate) - len(lowered)) > 1:
            continue
        ratio = difflib.SequenceMatcher(None, lowered, candidate).ratio()
        if ratio >= 0.9 and ratio > best_ratio:
            best = candidate
            best_ratio = ratio
    return best or word


def prenormalize_keyword(raw: str) -> dict:
    """Deterministic (no AI) cleanup of a short search keyword.

    Returns {"keyword": str, "kind": "title" | "level_only" | "not_job" | "unchanged", "level": str | None}
      - title:      keyword was rewritten to a clean English job title
      - level_only: input is only a seniority word ("fresher", "intern", "thực tập sinh") -> keyword "" ; level set
      - not_job:    input is a salary / soft-skill phrase, not a role ("lương", "mức lương", "salary", "kỹ năng mềm")
      - unchanged:  nothing to do (keyword is the trimmed input)
    """
    original = raw or ""
    text = re.sub(r"\s+", " ", original).strip()
    unchanged = {"keyword": text, "kind": "unchanged", "level": None}

    # Only short, single-line queries are worth rewriting; a CV must reach the AI.
    if not text or "\n" in original or "\r" in original or len(text.split()) > 6:
        return unchanged

    words = text.split()
    folded = _fold(text)

    if folded in _NOT_JOB_PHRASES:
        return {"keyword": "", "kind": "not_job", "level": None}

    # Level-only input: "fresher", "Senior", "thực tập sinh", "internship".
    folded_words = folded.split()
    if folded in ("thuc tap sinh", "thuc tap") or all(w in _LEVEL_WORDS for w in folded_words):
        if folded.startswith("thuc tap") or any(w in ("intern", "internship") for w in folded_words):
            level = "intern"
        else:
            level = folded if folded in _LEVEL_ONLY_VALUES else None
        return {"keyword": "", "kind": "level_only", "level": level}

    rest = _strip_skill_prefix(words)
    if not rest:
        return unchanged

    # Typo-fix only long, pure-ASCII words: _strict_typo_fix never touches short
    # words ("go", "bi", "js") and must never rewrite Vietnamese words.
    corrected: list[str] = []
    changed = False
    for word in rest:
        fixed = word
        if len(word) >= 5 and word.isascii() and word.isalpha():
            candidate = _strict_typo_fix(word)
            if candidate and candidate.lower() != word.lower():
                fixed = candidate
                changed = True
        corrected.append(fixed)

    folded_rest = _fold(" ".join(corrected))

    if len(corrected) == 1:
        title = _SINGLE_TOKEN_ROLES.get(folded_rest)
        if title:
            return {"keyword": title, "kind": "title", "level": None}
    elif len(corrected) == 2:
        title = _TWO_TOKEN_ROLES.get(folded_rest)
        if title:
            return {"keyword": title, "kind": "title", "level": None}

    if changed:
        out = [
            _title_word(w) if (w.isascii() and w.isalpha()) else w for w in corrected
        ]
        return {"keyword": " ".join(out), "kind": "title", "level": None}

    return unchanged


def _expand(text: str) -> set[str]:
    """Return the set of synonym equivalents for a word or phrase."""
    for group in SYNONYMS:
        if text in group:
            return group
    return {text}


_SHORT_ROLE_EXPANSIONS = {
    # Tech
    r"\btest\b":   "tester",
    r"\bdev\b":    "developer",
    r"\beng\b":    "engineer",
    r"\barch\b":   "architect",
    r"\bpm\b":     "product manager",
    r"\bpo\b":     "product owner",
    r"\bba\b":     "business analyst",
    # Marketing
    r"\bmkt\b":    "marketing",
    r"\bcmo\b":    "chief marketing officer",
    # Finance
    r"\bfin\b":    "finance",
    r"\bacc\b":    "accountant",
    r"\bcfo\b":    "chief financial officer",
    r"\bcpa\b":    "certified public accountant",
    r"\baudit\b":  "auditor",
    # HR / Admin
    r"\bhr\b":     "human resources",
    r"\bta\b":     "talent acquisition",
    r"\badmin\b":  "administrator",
    # Sales
    r"\bbiz\b":    "business",
    r"\bbd\b":     "business development",
    r"\bam\b":     "account manager",
    r"\bae\b":     "account executive",
    # Design
    r"\bux\b":     "ux designer",
    r"\bui\b":     "ui designer",
    # Operations
    r"\bops\b":    "operations",
    r"\bscm\b":    "supply chain",
    r"\bcs\b":     "customer service",
}


def normalize_keyword(text: str) -> str:
    """Apply multi-word synonym normalisation and special character cleanup."""
    for pattern, replacement in _SHORT_ROLE_EXPANSIONS.items():
        text = re.sub(pattern, replacement, text, flags=re.IGNORECASE)
    text = re.sub(r"\bfull[\s\-]stack\b", "fullstack", text)
    text = re.sub(r"\bfront[\s\-]end\b", "frontend", text)
    text = re.sub(r"\bback[\s\-]end\b", "backend", text)
    text = re.sub(r"\bmachine\s+learning\b", "ml", text)
    text = re.sub(r"\bartificial\s+intelligence\b", "ai", text)
    # Special characters: .net → dotnet, c# → csharp, c++ → cpp, node.js → nodejs
    # Match ".net", "asp.net", "net" but NOT "dotnet" (already normalized)
    text = re.sub(r"(?:asp\s*)?(?<!dot)\.?\s*net\b", "dotnet", text)
    text = re.sub(r"\bc\s*#", "csharp", text)
    text = re.sub(r"\bc\s*\+\+", "cpp", text)
    text = re.sub(r"\bnode\.js\b", "nodejs", text)
    text = re.sub(r"\bnode\s+js\b", "nodejs", text)
    text = re.sub(r"\bdeveloper\b", "engineer", text, flags=re.IGNORECASE)
    text = re.sub(r"\bprogrammer\b", "engineer", text, flags=re.IGNORECASE)
    text = re.sub(r"\bdev\b", "engineer", text, flags=re.IGNORECASE)
    # Vietnamese → English normalization (multi-word phrases first)
    text = re.sub(r"\bkỹ sư\b", "engineer", text, flags=re.IGNORECASE)
    text = re.sub(r"\blập trình viên\b", "engineer", text, flags=re.IGNORECASE)
    text = re.sub(r"\blập trình\b", "engineer", text, flags=re.IGNORECASE)
    text = re.sub(r"\bphần mềm\b", "software", text, flags=re.IGNORECASE)
    text = re.sub(r"\bdữ liệu\b", "data", text, flags=re.IGNORECASE)
    text = re.sub(r"\btrí tuệ nhân tạo\b", "ai", text, flags=re.IGNORECASE)
    text = re.sub(r"\bhọc máy\b", "machine learning", text, flags=re.IGNORECASE)
    text = re.sub(r"\bdi động\b", "mobile", text, flags=re.IGNORECASE)
    text = re.sub(r"\bthiết kế\b", "designer", text, flags=re.IGNORECASE)
    text = re.sub(r"\bquản lý\b", "manager", text, flags=re.IGNORECASE)
    text = re.sub(r"\btrưởng nhóm\b", "lead", text, flags=re.IGNORECASE)
    text = re.sub(r"\btrưởng phòng\b", "manager", text, flags=re.IGNORECASE)
    text = re.sub(r"\bgiám đốc\b", "director", text, flags=re.IGNORECASE)
    text = re.sub(r"\bphân tích\b", "analyst", text, flags=re.IGNORECASE)
    text = re.sub(r"\bkinh doanh\b", "business", text, flags=re.IGNORECASE)
    text = re.sub(r"\bbán hàng\b", "sales", text, flags=re.IGNORECASE)
    text = re.sub(r"\bnhân sự\b", "human resources", text, flags=re.IGNORECASE)
    text = re.sub(r"\bkế toán\b", "accountant", text, flags=re.IGNORECASE)
    text = re.sub(r"\btài chính\b", "finance", text, flags=re.IGNORECASE)
    text = re.sub(r"\bbảo mật\b", "security", text, flags=re.IGNORECASE)
    text = re.sub(r"\ban ninh mạng\b", "security", text, flags=re.IGNORECASE)
    text = re.sub(r"\bthực tập sinh\b", "intern", text, flags=re.IGNORECASE)
    text = re.sub(r"\bthực tập\b", "intern", text, flags=re.IGNORECASE)
    text = re.sub(r"\btiếp thị\b", "marketing", text, flags=re.IGNORECASE)
    text = re.sub(r"\bgiao diện\b", "frontend", text, flags=re.IGNORECASE)
    text = re.sub(r"\bsản phẩm\b", "product", text, flags=re.IGNORECASE)
    return text


def _match_index(kw: str, core_words: list[str]) -> int:
    """Return the earliest core_words index that matches kw, or -1 if none."""
    is_level = kw in _LEVEL_WORDS
    kw_variants = _expand(kw)
    for i, tw in enumerate(core_words):
        for variant in kw_variants:
            if variant == tw or (len(variant) >= 3 and tw.startswith(variant)):
                return i
        if not is_level and _word_similarity(kw, tw) > 0.6 and abs(len(tw) - len(kw)) <= 2:
            return i
    return -1


def _parse_core(title: str, keyword: str) -> tuple[str, list[str], list[str]]:
    """Return (kw_phrase, kw_words, core_words) for a title+keyword pair."""
    kw_phrase = normalize_keyword(keyword.strip().lower())
    t = re.sub(r"^\s*(\[[^\]]*\]\s*)+", "", title.strip().lower())
    core_title = normalize_keyword(re.split(r"\s*[\(\[|]|\s+-\s+", t)[0].strip())
    kw_words = [w for w in re.split(r"\s+", kw_phrase) if len(w) >= 2]
    core_words = [w for w in re.split(r"[\s/\-,\.&_]+", core_title) if w]
    return kw_phrase, kw_words, core_words


def title_matches(title: str, keyword: str) -> bool:
    """Return True if the job title is relevant to the keyword phrase.

    Strategy: match primarily against the core title (text before any parenthetical).
    A keyword word found only inside parentheses does not count as a primary match.
    Falls back to exact phrase match and Jaccard similarity on the core title only.
    """
    kw_phrase, kw_words, core_words = _parse_core(title, keyword)

    if kw_phrase in " ".join(core_words):
        return True
    if not kw_words:
        return True

    indices = [_match_index(kw, core_words) for kw in kw_words]
    if all(idx >= 0 for idx in indices):
        return True

    level_kw_words = [w for w in kw_words if w in _LEVEL_WORDS]
    if any(_match_index(w, core_words) < 0 for w in level_kw_words):
        return False

    overlap = len(set(kw_words) & set(core_words)) / len(set(kw_words) | set(core_words))
    return overlap >= 0.5


def title_matches_loose(title: str, keyword: str) -> bool:
    """Looser version of title_matches for non-warmup keywords (Jaccard threshold 0.3)."""
    kw_phrase, kw_words, core_words = _parse_core(title, keyword)

    if kw_phrase in " ".join(core_words):
        return True
    if not kw_words:
        return True

    indices = [_match_index(kw, core_words) for kw in kw_words]
    if all(idx >= 0 for idx in indices):
        return True

    level_kw_words = [w for w in kw_words if w in _LEVEL_WORDS]
    if any(_match_index(w, core_words) < 0 for w in level_kw_words):
        return False

    overlap = len(set(kw_words) & set(core_words)) / len(set(kw_words) | set(core_words))
    return overlap >= 0.2


def title_matches_any_anchor(title: str, keyword: str) -> bool:
    """Return True if the title contains any distinctive word from the keyword.

    Distinctive ("anchor") words are the keyword words left after removing generic
    role nouns and seniority levels. "Backend Engineer" anchors on "backend", so a
    title such as "Backend Developer (Golang)" matches even without "engineer".
    Vietnamese titles work through the same title-side normalization as the other
    matchers. A keyword with no anchor words (e.g. "Engineer") falls back to
    title_matches_loose.
    """
    kw_phrase, kw_words, core_words = _parse_core(title, keyword)

    if kw_phrase in " ".join(core_words):
        return True
    anchors = [w for w in kw_words if w not in _GENERIC_ROLE_WORDS and w not in _LEVEL_WORDS]
    if not anchors:
        return title_matches_loose(title, keyword)
    return any(_anchor_hit(a, core_words) for a in anchors)


def _anchor_hit(anchor: str, core_words: list[str]) -> bool:
    """Exact or synonym/prefix match only. Character-level similarity is skipped on purpose:
    "marketing" and "manager" overlap enough to pass it and would pull in every manager title."""
    for variant in _expand(anchor):
        for tw in core_words:
            if variant == tw or (len(variant) >= 3 and tw.startswith(variant)):
                return True
    return False


def extract_skills(title: str, description: str) -> list[str]:
    """Return list of canonical skill names found in title or description."""
    text = f"{title} {description}"
    return [name for name, patterns in COMPILED_SKILLS if any(p.search(text) for p in patterns)]


def posted_ts(j: dict) -> float:
    """Return Unix timestamp for a job dict, parsed from posted_date. Returns 0.0 on failure."""
    raw = j.get("posted_date", "")
    if not raw:
        return 0.0
    normalised = re.sub(r"\.(\d+)Z$", lambda m: f".{m.group(1)[:6].ljust(6, '0')}Z", raw)
    for fmt, s in (
        ("%Y-%m-%dT%H:%M:%S.%fZ", normalised),
        ("%Y-%m-%dT%H:%M:%SZ",    normalised[:20]),
        ("%Y-%m-%dT%H:%M:%S",     normalised[:19]),
        ("%Y-%m-%d",              normalised[:10]),
    ):
        try:
            return datetime.strptime(s, fmt).replace(tzinfo=timezone.utc).timestamp()
        except ValueError:
            continue
    return 0.0


def posted_relative(posted_ts_val: float) -> str:
    """Return a human-readable time string from a Unix timestamp.

    Within 7 days: relative (e.g. '2 hours ago').
    Older: relative in weeks/months (e.g. '1 week ago').
    """
    if posted_ts_val <= 0:
        return ""
    now = datetime.now(timezone.utc).timestamp()
    delta_secs = int(now - posted_ts_val)
    if delta_secs < 0:
        delta_secs = 0
    if delta_secs < 60:
        return f"{delta_secs} second{'s' if delta_secs != 1 else ''} ago"
    delta_mins = delta_secs // 60
    if delta_mins < 60:
        return f"{delta_mins} minute{'s' if delta_mins != 1 else ''} ago"
    delta_hours = delta_mins // 60
    if delta_hours < 24:
        return "Today"
    delta_days = delta_hours // 24
    if delta_days < 7:
        return f"{delta_days} day{'s' if delta_days != 1 else ''} ago"

    if delta_days < 30:
        weeks = max(1, delta_days // 7)
        return f"{weeks} week{'s' if weeks != 1 else ''} ago"

    if delta_days < 365:
        months = max(1, delta_days // 30)
        return f"{months} month{'s' if months != 1 else ''} ago"

    years = max(1, delta_days // 365)
    return f"{years} year{'s' if years != 1 else ''} ago"


_INVALID_POSTED_VALUES = {"", "-", "—", "none", "null", "n/a", "unknown", "not specified"}


def normalize_posted_fields(job: dict, fallback_ts: float = 0.0) -> dict:
    """Fill posted / posted_ts / posted_date without leaking "-" or "None".

    If the source has no usable date, fall back to the cache fetch time (the
    scrape time) so every cached job still has a displayable date.
    """
    raw = str(job.get("posted") or "").strip()
    ts = float(job.get("posted_ts") or 0)
    if ts <= 0:
        ts = posted_ts(job) or float(fallback_ts or 0)
        if ts > 0:
            job["posted_ts"] = ts
    if ts > 0 and not job.get("posted_date"):
        job["posted_date"] = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
    if raw.lower() in _INVALID_POSTED_VALUES:
        job["posted"] = posted_relative(ts) if ts > 0 else "Recently"
    return job


# Sources whose listings are already remote-only (LinkedIn's remote filter, and the
# remote-only job boards).
_REMOTE_ONLY_SOURCES = {"LinkedIn", "RemoteOK", "WeWorkRemotely"}
_REMOTE_MARKERS = re.compile(
    r"\bremote\b|\bwfh\b|work[\s-]from[\s-]home|từ xa|làm việc tại nhà|làm tại nhà",
    re.IGNORECASE,
)


def is_remote_job(job: dict) -> bool:
    """True if a job can be done remotely. "Hybrid" and "onsite" do not count."""
    if job.get("source") in _REMOTE_ONLY_SOURCES:
        return True
    text = " ".join([
        job.get("title", "") or "",
        job.get("location", "") or "",
        (job.get("description", "") or "")[:2000],
    ])
    return bool(_REMOTE_MARKERS.search(text))
