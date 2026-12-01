import os
import random
import re
import sys

import requests
from dotenv import load_dotenv

load_dotenv()

# Pool of realistic desktop Chrome User-Agents across OS/versions.
# new_session() picks one at random so each HTTP request has a different fingerprint.
_USER_AGENTS = [
    # Windows Chrome
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    # macOS Chrome
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    # macOS Safari
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_3) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15",
    # Windows Edge
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36 Edg/122.0.0.0",
    # Linux Chrome
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
]

HEADERS = {
    "User-Agent": _USER_AGENTS[0],
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
}


def new_session() -> requests.Session:
    """Return a fresh requests.Session with a randomly rotated User-Agent.

    Call this per-request (or per-scrape-call) instead of reusing a global
    session — prevents sites from fingerprinting a long-lived connection.
    """
    s = requests.Session()
    headers = {**HEADERS, "User-Agent": random.choice(_USER_AGENTS)}
    s.headers.update(headers)
    return s


CHROMIUM_ARGS = [
    "--no-sandbox",
    "--disable-setuid-sandbox",
    "--disable-dev-shm-usage",
    "--disable-gpu",
    "--disable-extensions",
    "--disable-background-networking",
    "--disable-default-apps",
    "--disable-sync",
    "--disable-translate",
    "--hide-scrollbars",
    "--mute-audio",
    "--no-first-run",
    "--safebrowsing-disable-auto-update",
    *(["--no-zygote", "--single-process"] if sys.platform == "linux" else []),
]

DESC_MAX_CHARS      = 4000
RECENT_DAYS         = 14
MAX_CONCURRENT      = 6
REDIS_URL           = os.getenv("REDIS_URL", "redis://redis:6379")
ADMIN_SECRET        = os.getenv("ADMIN_SECRET", "")
SUBMISSION_RATE_LIMIT       = 5     # max /submissions POSTs per IP...
SUBMISSION_RATE_WINDOW_SECS = 3600  # ...within this many seconds

# USAJOBS.gov official API — self-service key at https://developer.usajobs.gov/apirequest/.
# USER_AGENT must be the exact email address registered for the key (not a browser UA).
USAJOBS_API_KEY     = os.getenv("USAJOBS_API_KEY", "")
USAJOBS_USER_AGENT  = os.getenv("USAJOBS_USER_AGENT", "")
VECTOR_RETENTION_DAYS = 8

# Summarizer configuration
SUMMARIZER_MAX_LENGTH = int(os.getenv("SUMMARIZER_MAX_LENGTH", "400"))
SUMMARIZER_MIN_LENGTH = int(os.getenv("SUMMARIZER_MIN_LENGTH", "50"))

CLOUDFLARE_API_BASE = "https://api.cloudflare.com/client/v4/accounts"


def _split_csv(value: str) -> list[str]:
    parts = [p.strip() for p in (value or "").split(",")]
    return [p for p in parts if p]


# Cloudflare AI configuration
# Supports comma-separated lists, e.g. CLOUDFLARE_ACCOUNT_ID="id1,id2" and CLOUDFLARE_API_TOKEN="tok1,tok2".
CLOUDFLARE_ACCOUNT_IDS = _split_csv(os.getenv("CLOUDFLARE_ACCOUNT_ID", ""))
CLOUDFLARE_API_TOKENS = _split_csv(os.getenv("CLOUDFLARE_API_TOKEN", ""))

CLOUDFLARE_ACCOUNT_ID = CLOUDFLARE_ACCOUNT_IDS[0] if CLOUDFLARE_ACCOUNT_IDS else ""
CLOUDFLARE_API_TOKEN = CLOUDFLARE_API_TOKENS[0] if CLOUDFLARE_API_TOKENS else ""
# Workers AI text model. Override with CLOUDFLARE_MODEL; CLOUDFLARE_FALLBACK_MODELS (comma list)
# is tried in order when the primary model errors (404/400/5xx, e.g. a model removed from the catalog).
CLOUDFLARE_MODEL = os.getenv("CLOUDFLARE_MODEL", "").strip() or "@cf/meta/llama-3.3-70b-instruct-fp8-fast"
CLOUDFLARE_FALLBACK_MODELS = _split_csv(
    os.getenv("CLOUDFLARE_FALLBACK_MODELS", "@cf/meta/llama-4-scout-17b-16e-instruct")
)

SYNONYMS: list[set[str]] = [
    {"engineer", "developer", "dev", "programmer", "kỹ sư", "lập trình viên"},
    {"ai", "ml", "machine learning", "artificial intelligence", "trí tuệ nhân tạo"},
    {"fullstack", "full stack", "full-stack"},
    {"frontend", "front end", "front-end", "giao diện"},
    {"backend", "back end", "back-end"},
    # Vietnamese job title translations
    {"software", "phần mềm"},
    {"data", "dữ liệu"},
    {"mobile", "di động"},
    {"security", "bảo mật", "an ninh mạng"},
    {"network", "mạng", "hạ tầng"},
    {"product", "sản phẩm"},
    {"manager", "quản lý", "trưởng nhóm", "trưởng phòng"},
    {"director", "giám đốc"},
    {"analyst", "phân tích"},
    {"designer", "thiết kế"},
    {"marketing", "tiếp thị"},
    {"sales", "kinh doanh", "bán hàng"},
    {"accountant", "kế toán"},
    {"finance", "tài chính"},
    {"human resources", "nhân sự", "hr"},
    {"intern", "thực tập", "thực tập sinh"},
    {"senior", "cao cấp"},
    {"junior", "mới ra trường", "fresher"},
]

SKILL_PATTERNS: list[tuple[str, list[str]]] = [
    ("Python",       ["python"]),
    ("Java",         ["\\bjava\\b"]),
    ("JavaScript",   ["javascript", "js"]),
    ("TypeScript",   ["typescript", "\\bts\\b"]),
    ("C++",          ["c\\+\\+", "cpp"]),
    ("C#",           ["c#", "csharp"]),
    ("Go",           ["\\bgolang\\b", "\\bgo\\b"]),
    ("Rust",         ["\\brust\\b"]),
    ("Kotlin",       ["kotlin"]),
    ("Swift",        ["\\bswift\\b"]),
    ("PHP",          ["\\bphp\\b"]),
    ("Ruby",         ["\\bruby\\b"]),
    ("Scala",        ["\\bscala\\b"]),
    ("R",            ["\\blanguage r\\b", "\\bprogramming r\\b", "\\br studio\\b", "\\brstudio\\b"]),
    ("Dart",         ["\\bdart\\b"]),
    ("Machine Learning", ["machine learning", "\\bml\\b"]),
    ("Deep Learning",    ["deep learning"]),
    ("LLM",             ["\\bllm\\b", "large language model"]),
    ("NLP",             ["\\bnlp\\b", "natural language processing"]),
    ("Computer Vision",  ["computer vision", "\\bcv\\b"]),
    ("Reinforcement Learning", ["reinforcement learning", "\\brl\\b"]),
    ("PyTorch",      ["pytorch", "torch"]),
    ("TensorFlow",   ["tensorflow"]),
    ("Keras",        ["\\bkeras\\b"]),
    ("scikit-learn", ["scikit-learn", "sklearn"]),
    ("Hugging Face", ["hugging face", "huggingface", "transformers"]),
    ("LangChain",    ["langchain"]),
    ("OpenCV",       ["opencv"]),
    ("YOLO",         ["\\byolo\\b"]),
    ("RAG",          ["\\brag\\b", "retrieval.augmented"]),
    ("SQL",          ["\\bsql\\b"]),
    ("PostgreSQL",   ["postgres", "postgresql"]),
    ("MySQL",        ["\\bmysql\\b"]),
    ("MongoDB",      ["mongodb", "\\bmongo\\b"]),
    ("Redis",        ["\\bredis\\b"]),
    ("Elasticsearch",["elasticsearch", "\\bes\\b"]),
    ("Kafka",        ["\\bkafka\\b"]),
    ("Spark",        ["\\bspark\\b", "pyspark"]),
    ("Airflow",      ["airflow"]),
    ("dbt",          ["\\bdbt\\b"]),
    ("Pandas",       ["\\bpandas\\b"]),
    ("NumPy",        ["\\bnumpy\\b"]),
    ("React",        ["\\breact\\b", "reactjs"]),
    ("Vue",          ["\\bvue\\b", "vuejs"]),
    ("Angular",      ["\\bangular\\b"]),
    ("Next.js",      ["next\\.js", "nextjs"]),
    ("Node.js",      ["node\\.js", "nodejs", "\\bnode\\b"]),
    ("Django",       ["\\bdjango\\b"]),
    ("FastAPI",      ["fastapi"]),
    ("Flask",        ["\\bflask\\b"]),
    ("Spring",       ["\\bspring\\b"]),
    ("GraphQL",      ["graphql"]),
    ("REST API",     ["rest api", "restful"]),
    ("Flutter",      ["\\bflutter\\b"]),
    ("React Native", ["react native"]),
    ("Android",      ["\\bandroid\\b"]),
    ("iOS",          ["\\bios\\b"]),
    ("AWS",          ["\\baws\\b", "amazon web services"]),
    ("GCP",          ["\\bgcp\\b", "google cloud"]),
    ("Azure",        ["\\bazure\\b"]),
    ("Docker",       ["\\bdocker\\b"]),
    ("Kubernetes",   ["\\bkubernetes\\b", "\\bk8s\\b"]),
    ("Terraform",    ["terraform"]),
    ("CI/CD",        ["ci/cd", "cicd", "github actions", "jenkins", "gitlab ci"]),
    ("Linux",        ["\\blinux\\b"]),
    ("Git",          ["\\bgit\\b"]),
    ("Excel",        ["\\bexcel\\b", "microsoft excel"]),
    ("Power BI",     ["power bi", "powerbi"]),
    ("Tableau",      ["\\btableau\\b"]),
    ("Looker",       ["\\blooker\\b"]),
    ("Google Analytics", ["google analytics", "\\bga4\\b"]),
    ("Metabase",     ["metabase"]),
    ("Statistics",   ["\\bstatistics\\b", "statistical analysis"]),
    ("A/B Testing",  ["a/b test", "ab test", "split test"]),
    ("BPMN",         ["\\bbpmn\\b", "business process"]),
    ("UML",          ["\\buml\\b"]),
    ("Agile",        ["\\bagile\\b", "\\bscrum\\b", "\\bkanban\\b"]),
    ("JIRA",         ["\\bjira\\b"]),
    ("Confluence",   ["confluence"]),
    ("Figma",        ["\\bfigma\\b"]),
    ("ServiceNow",   ["servicenow"]),
    ("Active Directory", ["active directory", "\\bad\\b"]),
    ("Windows",      ["\\bwindows\\b"]),
    ("Office 365",   ["office 365", "microsoft 365", "\\bo365\\b", "\\bm365\\b"]),
    ("Networking",   ["\\bnetworking\\b", "tcp/ip", "\\bvpn\\b", "\\bdns\\b", "\\bdhcp\\b"]),
    ("ITIL",         ["\\bitil\\b"]),
    ("Ticketing",    ["ticketing system", "help desk", "helpdesk", "service desk"]),
    ("Roadmap",      ["\\broadmap\\b", "product roadmap"]),
    ("OKR",          ["\\bokr\\b", "\\bokrs\\b"]),
    ("KPI",          ["\\bkpi\\b", "\\bkpis\\b"]),
    ("Scrum",        ["\\bscrum\\b", "scrum master"]),
    ("Stakeholder",  ["stakeholder"]),
    ("User Story",   ["user stor", "user journey", "acceptance criteria"]),
    ("Wireframe",    ["wireframe", "\\bmockup\\b", "prototype"]),
    ("PRD",          ["\\bprd\\b", "product requirement"]),
    ("Backlog",      ["\\bbacklog\\b", "sprint planning"]),
    ("MS Project",   ["ms project", "microsoft project"]),
    ("Trello",       ["\\btrello\\b"]),
    ("Notion",       ["\\bnotion\\b"]),
    ("Miro",         ["\\bmiro\\b"]),
]

COMPILED_SKILLS: list[tuple[str, list[re.Pattern]]] = [
    (name, [re.compile(p, re.IGNORECASE) for p in pats])
    for name, pats in SKILL_PATTERNS
]
