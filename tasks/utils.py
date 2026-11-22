from typing import Iterable, Dict, Optional, List, Any, Tuple, Set
from prefect import task
import re
from datetime import datetime, timezone
import ast
import json
from collections.abc import Mapping
import requests
from html import unescape
from typing import Iterable
import Levenshtein
from rapidfuzz import fuzz
import re
from typing import List, Dict, Union
from collections import OrderedDict
import pandas as pd

Number = Union[int, float]

try:
    from dateutil import parser as _dateutil_parser
except Exception:
    _dateutil_parser = None

COMMON_FORMATS = [
    "%Y-%m-%d", "%Y/%m/%d", "%Y.%m.%d",
    "%d-%m-%Y", "%d/%m/%Y", "%m-%d-%Y", "%m/%d/%Y",
    "%d %b %Y", "%d %B %Y", "%b %d, %Y", "%B %d, %Y",
    "%d.%m.%Y", "%Y%m%d", "%d-%b-%Y", "%d-%B-%Y",
    "%d-%m-%y", "%m/%d/%y", "%y-%m-%d",
]

EVENT_TEMPLATE_ORDER: List[str] = [
    "Acronym",
    "Title",
    "Ordinal",
    "Series",
    "Type",
    "Field",
    "Superevent",
    "Start date",
    "End date",
    "Submission deadline",
    "Homepage",
    "Has twitter account",
    "Logo",
    "Event mode",
    "City",
    "State",
    "Country",
    "Abstract deadline",
    "Paper deadline",
    "Poster deadline",
    "Demo deadline",
    "Workshop deadline",
    "Tutorial deadline",
    "Notification",
    "Camera ready",
    "Submitting link",
    "Has host organization",
    "Has coordinator",
    "Has general chair",
    "Has program chair",
    "Has workshop chair",
    "Has OC member",
    "Has tutorial chair",
    "Has demo chair",
    "Has PC member",
    "Has keynote speaker",
    "Attendance fee currency",
    "On site regular",
    "Early bird regular",
    "On site student",
    "Early bird student",
    "On site reduced",
    "Early bird reduced",
    "Registration link",
    "Submitted papers",
    "Accepted papers",
    "Accepted short papers",
    "Has Proceedings Link",
    "Has Proceedings DOI",
    "Has Recording Link",
    "Has Proceedings Bibliography",
    "Attendees",
    "Tracks",
]

Event_KEYS_TO_TRANSFORM: List[str] = [
    "Title",
    "Type",
    "Field",
    "Has host organization",
    "Has coordinator",
    "Has general chair",
    "Has program chair",
    "Has workshop chair",
    "Has OC member",
    "Has tutorial chair",
    "Has demo chair",
    "Has PC member",
    "Has keynote speaker",
    "City",
    "State",
    "Country"
]

EVENT_SERIES_TEMPLATE_ORDER: List[str] = [
    "Acronym",
    "Title",
    "Has twitter account",
    "Logo",
    "WikiDataId",
    "DblpSeries",
    "Has Proceedings Bibliography",
    "Has Bibliography",
    "Has CORE Rank",
    "Has CORE2026 Rank",
    "Has CORE2023 Rank",
    "Has CORE2021 Rank",
    "Has CORE2020 Rank",
    "Has CORE2018 Rank",
    "Has CORE2017 Rank",
    "Has CORE2014 Rank",
    "Has CORE2013 Rank",
    "Has CORE2010 Rank",
    "Has CORE2008 Rank",
    "Has SC member",
    "Field",
    "Period",
    "Unit",
    "Homepage",
    "organizer"
]

EventSeries_KEYS_TO_TRANSFORM: List[str] = [
    "Title",
    "Has CORE Rank",
    "Has CORE2026 Rank",
    "Has CORE2023 Rank",
    "Has CORE2021 Rank",
    "Has CORE2020 Rank",
    "Has CORE2018 Rank",
    "Has CORE2017 Rank",
    "Has CORE2014 Rank",
    "Has CORE2013 Rank",
    "Has CORE2010 Rank",
    "Has CORE2008 Rank",
    "Has SC member",
    "Field",
    "organizer"
]

Journal_TEMPLATE_ORDER: List[str] = [
    "Acronym",
    "Title",
    "Field",
    "Logo",
    "Has issn",
    "Has editor",
    "Has publisher",
    "Homepage",
    "Has frequency"
]

Journal_KEYS_TO_TRANSFORM: List[str] = [
    "Title",
    "Field",
    "Has editor",
    "Has publisher"
]

CORE_RANKS_LIST=['A*', 'A', 'B', 'C', 'Unranked', 'Unranked: Merged', 'Unranked: Not Primarily CS', 'NA', 'TBR', 'Journal Published', 'Multiconference', 
                 'National', 'National: Bulgaria', 'National: China', 'National: Croatia', 'National: Czech', 
                 'National: Czecholslovakia', 'National: France', 'National: Germany', 'National: India', 'National: Iran', 
                 'National: Italy', 'National: Japan', 'National: Korea', 'National: Malaysia', 'National: Pakistan', 
                 'National: Poland', 'National: Portugal', 'National: Romania', 'National: Russia', 'National: S. Korea', 
                 'National: Spain', 'National: Slovakia', 'National: Tunisia', 'National: UK', 'National: USA', 'National: Ukraine', 
                 'National: Vietnam', 'National: Israel', 'National: Morocco', 'National: Ireland', 'National: Serbia', 
                 'National/Regional', 'Regional', 'Regional - Baltic', 'Regional: Austria, Germany, Netherlands', 
                 'Regional: Scandinavia', 'Australasian B', 'Australasian C']

DEFAULT_STOPWORDS: Set[str] = {
    "a", "an", "the", "and", "or", "but", "for", "nor", "on", "at", "to",
    "from", "by", "of", "in", "with", "as", "is", "if", "than", "so", 'are',
    'that', 'this', 'those', 'these', 'it', 'its', 'be', 'was', 'were'
}

def extract_numbers(text: str) -> List[Dict[str, Number]]:
    """
    Extract numbers from a string.
    """
    pattern = (
        r'(?P<prefix>[\$₹€£])?'                                  # optional currency symbol
        r'(?P<number>'
        r'[-+]?\d{1,3}(?:,\d{3})+(?:\.\d+)?(?:[eE][-+]?\d+)?'    # numbers with commas
        r'|[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?'            # plain ints/floats/scientific
        r')'
        r'(?P<percent>%)?'                                       # optional percent sign
    )
    matches = re.finditer(pattern, text)
    for m in matches:
        raw = m.group(0)
        num_str = m.group('number').replace(',', '')
        is_percent = bool(m.group('percent'))

        # convert to int when appropriate, otherwise float
        if re.fullmatch(r'[-+]?\d+', num_str):
            value: Number = int(num_str)
        else:
            value = float(num_str)

        if is_percent:
            value = value / 100.0

    return value


def filter_rank_series(series_list: List[str], core_26_dict: Dict[str, str], core_23_dict: Dict[str, str], rank: List[str] = ['A*', 'A', 'B', 'C']) -> List[str]:
    candidates = []
    for series in series_list:
        rank_26 = ci_get(core_26_dict, series)
        rank_23 = ci_get(core_23_dict, series)
        if rank_26:
            if rank_26 in rank:
                candidates.append(series)
        elif rank_23:
            if rank_23 in rank:
                candidates.append(series)
    return candidates


def ci_get(d: Dict[str, str], key: Optional[str]) -> Optional[str]:
    if key is None:
        return None
    k_norm = key.casefold()
    for dk, dv in d.items():
        if isinstance(dk, str) and dk.casefold() == k_norm:
            return dv
    return None

def extract_series_strict_two_tokens(acronym: Optional[str]) -> Optional[str]:
    if not acronym:
        return None
    _YEAR_RE = re.compile(r'^(?:19|20)\d{2}$')
    _ALLCAPS_TOKEN_RE = re.compile(r'^[A-Z0-9]+(?:(?:--|—|–|-|/|&)[A-Z0-9]+)*$')
    tokens = acronym.strip().split()
    if len(tokens) > 2:
        return None
    if len(tokens) == 1 and _ALLCAPS_TOKEN_RE.match(tokens[0].strip()) :
        # If there's only one token, we can't be sure which part is the series and which is the year, so we return None
        return tokens[0].strip()
    a, b = tokens[0].strip(), tokens[1].strip()
    if _ALLCAPS_TOKEN_RE.match(a) and _YEAR_RE.match(b):
        return a
    if _YEAR_RE.match(a) and _ALLCAPS_TOKEN_RE.match(b):
        return b
    return None

def extract_event_fields_from_wikitext(text: str) -> Dict[str, Optional[str]]:
    """
    Parse a MediaWiki Event template block and return a dict with keys:
    'Series', 'Title', 'Field'. Values are strings or None if missing.
    """
    # Find the first {{Event ... }} block (non-greedy)
    m = re.search(r"\{\{\s*Event\b(.*?)\}\}", text, re.DOTALL | re.IGNORECASE)
    if not m:
        return {"Series": None, "Title": None, "Field": None, 
                'Acronym': None, 'Ordinal': None,
                'City': None, 'State': None, 'Country': None}

    body = m.group(1)

    # Parse lines like |Key=Value
    fields = {}
    for line in body.splitlines():
        line = line.strip()
        if not line.startswith("|"):
            continue
        # split at first '='
        parts = line[1:].split("=", 1)
        if len(parts) != 2:
            continue
        key, val = parts
        key_n = _normalize_key(key)
        val_s = _strip_quotes_and_ws(val)
        fields[key_n] = val_s

    # Extract Title and Field directly
    title = fields.get("title") or None
    field = fields.get("field") or None
    acronym = fields.get("acronym") or None
    ordinal = fields.get("ordinal") or None
    city = fields.get("city") or None
    state = fields.get("state") or None
    country = fields.get("country") or None

    # Normalize empty strings to None
    def _none_if_empty(x):
        return x if x and x.strip() else None

    return {
        "Title": _none_if_empty(title),
        "Acronym": _none_if_empty(acronym),
        "Field":  _none_if_empty(field),
        "Ordinal": _none_if_empty(ordinal),
        "City": _none_if_empty(city),
        "State": _none_if_empty(state),
        "Country": _none_if_empty(country)
    }
    
def extract_eventSeries_fields_from_wikitext(text: str) -> Dict[str, Optional[str]]:
    """
    Parse a MediaWiki Event Series template block and return a dict with keys:
    Title, Field, Acronym Values are strings or None.
    """
    # Match "{{Event" optionally followed by a token (e.g. "series"), then capture body up to the first "}}"
    m = re.search(r"\{\{\s*Event\b(?:\s+([^\|\}\n]+))?(.*?\n?)\}\}", text, re.DOTALL | re.IGNORECASE)
    if not m:
        return {"Title": None, "Field": None, "Acronym": None,}

    body = m.group(2) or ""

    def _normalize_key(k: str) -> str:
        return re.sub(r"\s+", " ", k.strip()).lower()

    def _strip_quotes_and_ws(v: str) -> str:
        v = v.strip()
        if (v.startswith('"') and v.endswith('"')) or (v.startswith("'") and v.endswith("'")):
            v = v[1:-1].strip()
        return v

    fields: Dict[str, str] = {}
    for line in body.splitlines():
        line = line.strip()
        if not line.startswith("|"):
            continue
        parts = line[1:].split("=", 1)
        if len(parts) != 2:
            continue
        key, val = parts
        fields[_normalize_key(key)] = _strip_quotes_and_ws(val)

    title = fields.get("title") or None
    field = fields.get("field") or None
    acronym = fields.get("acronym") or None

    def _none_if_empty(x: Optional[str]) -> Optional[str]:
        return x if x and x.strip() else None

    return {
        "Title": _none_if_empty(title),
        "Acronym": _none_if_empty(acronym),
        "Field": _none_if_empty(field),
    }
    
def extract_journal_fields_from_wikitext(text: str) -> Dict[str, Optional[str]]:
    """
    Parse a MediaWiki Event template block and return a dict with keys:
    'Acronym', 'Title', 'Field'. Values are strings or None if missing.
    """
    # Find the first {{Journal ... }} block (non-greedy)
    m = re.search(r"\{\{\s*Journal\b(.*?)\}\}", text, re.DOTALL | re.IGNORECASE)
    if not m:
        return {"Title": None, "Field": None, 
                'Acronym': None}

    body = m.group(1)

    # Parse lines like |Key=Value
    fields = {}
    for line in body.splitlines():
        line = line.strip()
        if not line.startswith("|"):
            continue
        # split at first '='
        parts = line[1:].split("=", 1)
        if len(parts) != 2:
            continue
        key, val = parts
        key_n = _normalize_key(key)
        val_s = _strip_quotes_and_ws(val)
        fields[key_n] = val_s

    # Extract Title and Field directly
    title = fields.get("title") or None
    field = fields.get("field") or None
    acronym = fields.get("acronym") or None
    
    # Normalize empty strings to None
    def _none_if_empty(x):
        return x if x and x.strip() else None

    return {
        "Title": _none_if_empty(title),
        "Acronym": _none_if_empty(acronym),
        "Field":  _none_if_empty(field)
    }
    
def _normalize_key(k: str) -> str:
    return k.strip().lower()

def _strip_quotes_and_ws(s: str) -> str:
    return s.strip().strip('"').strip("'").strip()

def _strip_trailing_marker(value):
    text = str(value).strip()
    text = re.sub(r"[†‡]", "", text)
    text = re.sub(r"\s*,\s*", ", ", text)
    text = re.sub(r"\s+", " ", text)
    text = re.sub(r"(?:,\s*)+$", "", text)
    return text.strip()

def _infer_series_from_acronym(acronym: str) -> Optional[str]:
    if not acronym:
        return None
    a = _strip_quotes_and_ws(acronym)
    # remove common year patterns at end like 2021, '21, (2021), -2021
    a = re.sub(r"[\s\-_]*\(?\b(19|20)\d{2}\b\)?$", "", a)
    a = re.sub(r"[\s\-_]*\b'\d{2}\b$", "", a)
    a = a.strip()
    return a or None


def _to_utc_iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat()


def _find_code_fence_content(text: str) -> Optional[str]:
    """
    Return the content inside the first Markdown code fence (``` or ```json) if present.
    """
    m = re.search(r"```(?:json)?\s*(.*?)\s*```", text, flags=re.S | re.I)
    if m:
        return m.group(1)
    return None

def _extract_balanced_braces(text: str) -> Optional[str]:
    """
    Find the first balanced JSON object substring starting at the first '{'.
    Uses a simple stack-based brace matcher to handle nested braces.
    """
    start = text.find("{")
    if start == -1:
        return None
    depth = 0
    for i, ch in enumerate(text[start:], start):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[start:i+1]
    return None

def _clean_json_like(text: str) -> str:
    """
    Make conservative cleanups to improve chances of json.loads succeeding:
    - Unescape common escape sequences (turns literal '\n' into newline).
    - Remove trailing commas before } or ].
    - Strip surrounding quotes if the JSON is wrapped in a string literal.
    """
    # Unescape common escape sequences (handles strings like "\\n" -> newline)
    try:
        text = bytes(text, "utf-8").decode("unicode_escape")
    except Exception:
        pass

    # If the JSON is wrapped in quotes (e.g., "\"{...}\""), strip them
    if (text.startswith('"') and text.endswith('"')) or (text.startswith("'") and text.endswith("'")):
        text = text[1:-1]

    # Remove trailing commas before } or ]
    text = re.sub(r",\s*(\}|])", r"\1", text)

    return text.strip()



def update_dict(target, source,
                   treat_empty_strings=False,
                   treat_empty_containers=False):

    def is_missing(value):
        if value is None:
            return True
        if treat_empty_strings and value == "":
            return True
        if treat_empty_containers and (value == [] or value == {}):
            return True
        return False

    for key, src_val in source.items():
        if key not in target:
            # key absent in target -> copy entire value
            target[key] = src_val
        else:
            tgt_val = target[key]
            # If both are dict-like, recurse
            if isinstance(tgt_val, Mapping) and isinstance(src_val, Mapping):
                update_dict(tgt_val, src_val,
                            treat_empty_strings=treat_empty_strings,
                            treat_empty_containers=treat_empty_containers)
            else:
                # If target value is considered missing, replace it
                if is_missing(tgt_val):
                    target[key] = src_val
                    
# normalize string lowercase, remove stop words strip punctuation, whitespace, and replace multiple spaces with single space
def normalize_string(s: Optional[str]) -> Optional[str]:
    if s is None:
        return None
    s = s.lower()
    # remove punctuation
    s = re.sub(r'[^\w\s]', '', s)
    # remove stop words
    stop_words = DEFAULT_STOPWORDS
    tokens = s.split()
    tokens = [t for t in tokens if t not in stop_words]
    s = ' '.join(tokens)
    # replace multiple spaces with single space
    s = re.sub(r'\s+', ' ', s)
    return s.strip()

# calculate the similarity between two strings using normalized Levenshtein distance
def string_similarity_levenshtein(s1: Optional[str], s2: Optional[str]) -> float:
    if s1 is None or s2 is None:
        return 0.0
    s1 = normalize_string(s1)
    s2 = normalize_string(s2)
    if not s1 or not s2:
        return 0.0
    # calculate Levenshtein distance
    distance = Levenshtein.distance(s1, s2)
    max_len = max(len(s1), len(s2))
    if max_len > 0:
        similarity = 1 - (distance / max_len)
        return similarity
    return 0.0

# calculate the similarity between two strings using normalized rapidfuzz ratio
def string_similarity_rapidfuzz(s1: Optional[str], s2: Optional[str]) -> float:
    if s1 is None or s2 is None:
        return 0.0
    s1 = normalize_string(s1)
    s2 = normalize_string(s2)
    if not s1 or not s2:
        return 0.0
    # calculate rapidfuzz ratio
    similarity = fuzz.ratio(s1, s2) / 100.0
    return similarity

# calculate the similarity between two string using normalized cosine similarity
def string_similarity_cosine(s1: Optional[str], s2: Optional[str]):
    if s1 is None or s2 is None:
        return 0.0
    s1 = normalize_string(s1)
    s2 = normalize_string(s2)
    if not s1 or not s2:
        return 0.0
    # calculate cosine similarity
    similarity = 0.0
    return similarity

def clean_submitted_papers(text: str) -> str:
    PATTERN = re.compile(r'\|\s*submitted\s*papers\s*=\s*([^\|\n]*)', re.IGNORECASE)
    out_lines = []
    for line in text.splitlines():
        matches = list(PATTERN.finditer(line))
        if not matches:
            out_lines.append(line)
            continue

        # If any match on the line is invalid, drop the whole line
        keep_line = True
        for m in matches:
            val = m.group(1).strip()
            # Treat empty value as invalid
            if val == '':
                keep_line = False
                break
            # Accept only integer tokens
            if not re.fullmatch(r'[+-]?\d+', val):
                keep_line = False
                break
            try:
                n = int(val)
            except ValueError:
                keep_line = False
                break
            if n <= 0:
                keep_line = False
                break

        if keep_line:
            out_lines.append(line)
        # else: skip the line entirely

    return '\n'.join(out_lines)

def clean_accepted_papers(text: str) -> str:
    PATTERN = re.compile(r'\|\s*accepted\s*papers\s*=\s*([^\|\n]*)', re.IGNORECASE)
    out_lines = []
    for line in text.splitlines():
        matches = list(PATTERN.finditer(line))
        if not matches:
            out_lines.append(line)
            continue

        # If any match on the line is invalid, drop the whole line
        keep_line = True
        for m in matches:
            val = m.group(1).strip()
            # Treat empty value as invalid
            if val == '':
                keep_line = False
                break
            # Accept only integer tokens
            if not re.fullmatch(r'[+-]?\d+', val):
                keep_line = False
                break
            try:
                n = int(val)
            except ValueError:
                keep_line = False
                break
            if n <= 0:
                keep_line = False
                break

        if keep_line:
            out_lines.append(line)
        # else: skip the line entirely

    return '\n'.join(out_lines)

def clean_accepted_short_papers(text: str) -> str:
    PATTERN = re.compile(r'\|\s*accepted\s*short\s*papers\s*=\s*([^\|\n]*)', re.IGNORECASE)
    out_lines = []
    for line in text.splitlines():
        matches = list(PATTERN.finditer(line))
        if not matches:
            out_lines.append(line)
            continue

        # If any match on the line is invalid, drop the whole line
        keep_line = True
        for m in matches:
            val = m.group(1).strip()
            # Treat empty value as invalid
            if val == '':
                keep_line = False
                break
            # Accept only integer tokens
            if not re.fullmatch(r'[+-]?\d+', val):
                keep_line = False
                break
            try:
                n = int(val)
            except ValueError:
                keep_line = False
                break
            if n <= 0:
                keep_line = False
                break

        if keep_line:
            out_lines.append(line)
        # else: skip the line entirely

    return '\n'.join(out_lines)


def try_parse_date(s: str) -> Optional[datetime.date]:
    # Patterns that we consider invalid and will remove
    _YEAR_ONLY_RE = re.compile(r'^\s*\d{4}\s*$')
    _YEAR_MONTH_NUMERIC_RE = re.compile(r'^\s*\d{4}[-/]\d{1,2}\s*$')
    # Month name + year like "March 2020" or "Mar 2020" or "March, 2020"
    _MONTH_NAME_YEAR_RE = re.compile(
    r'^\s*(?:Jan|January|Feb|February|Mar|March|Apr|April|May|Jun|June|'
    r'Jul|July|Aug|August|Sep|Sept|September|Oct|October|Nov|November|'
    r'Dec|December)\b[ ,\-]*\d{4}\s*$',
    re.IGNORECASE
    )
    if s is None:
        return None
    s = s.strip()
    if s == "":
        return None

    if len(s) >= 2 and s[0] == s[-1] and s[0] in "\"'":
        s = s[1:-1].strip()
        if s == "":
            return None

    if _YEAR_ONLY_RE.match(s):
        return None

    if _YEAR_MONTH_NUMERIC_RE.match(s):
        return None

    if _MONTH_NAME_YEAR_RE.match(s):
        return None

    for fmt in COMMON_FORMATS:
        try:
            dt = datetime.strptime(s, fmt)
            return dt.date()
        except Exception:
            continue

    if _dateutil_parser is not None:
        try:
            dt = _dateutil_parser.parse(s, dayfirst=False, yearfirst=True)
            return dt.date()
        except Exception:
            try:
                dt = _dateutil_parser.parse(s, dayfirst=True, yearfirst=False)
                return dt.date()
            except Exception:
                return None

    return None


def normalize_event_dates(text: str) -> str:
    FIELD_PATTERN = re.compile(
        r'^(?P<prefix>\s*\|\s*(?P<field>Start date|End date|Submission deadline|Notification|Abstract deadline|Camera ready)\s*=\s*)(?P<value>.*)$',
        re.IGNORECASE | re.MULTILINE,
    )

    out_lines = []
    for line in text.splitlines():
        m = FIELD_PATTERN.match(line)
        if not m:
            out_lines.append(line)
            continue

        prefix = m.group("prefix")
        raw_val = m.group("value").strip()

        if raw_val == "":
            continue

        parsed = try_parse_date(raw_val)

        if parsed is None:
            continue

        normalized = parsed.strftime("%Y-%m-%d")
        out_lines.append(f"{prefix}{normalized}")

    return "\n".join(out_lines)

def extract_acronym_year(s: str) -> Optional[Tuple[str, str]]:
    s = s.strip()
    # Accept letters for acronym, optional separator (- or _), then exactly 4 digits for year
    m = re.match(r'^([A-Za-z0-9-_\s]+)[\-_]?(\d{4})$', s)
    if not m:
        return None
    acronym, year = m.group(1).strip().strip('-').strip('_'), m.group(2)
    return ' '.join([acronym, year])

def normalize_url(value: str) -> str:
    v = value.strip()
    if not v:
        return ''
    if re.match(r'^[a-zA-Z][a-zA-Z0-9+\-.]*://', v):
        return v
    # protocol-relative
    if v.startswith('//'):
        return 'http:' + v
    return 'http://' + v

def normalize_homepage(text: str) -> str:
    line_re = re.compile(r'^\s*\|\s*(homepage(?:\s+url)?)\s*=\s*(.*)$', re.IGNORECASE)
    out_lines = []
    for line in text.splitlines():
        m = line_re.match(line)
        if not m:
            out_lines.append(line)
            continue

        raw_value = m.group(2)
        if raw_value.strip() == '':
            continue

        fixed = normalize_url(raw_value)
        out_lines.append(f"|Homepage={fixed}")

    return "\n".join(out_lines)

def _normalize_key_case(k: str) -> str:
    return re.sub(r'\s+', ' ', k.strip()).casefold()

def _find_template_block_bounds(text: str, template_name: str) -> Tuple[Optional[int], Optional[int]]:
    # Find the first occurrence of the template start
    start_pattern = re.compile(r"\{\{\s*" + re.escape(template_name) + r"\b", re.IGNORECASE)
    start_match = start_pattern.search(text)
    start = start_match.start() if start_match else -1
    if start == -1:
        return None, None
    i = start
    stack = []
    while i < len(text) - 1:
        pair = text[i:i+2]
        if pair == "{{":
            stack.append(i)
            i += 2
            continue
        if pair == "}}":
            if not stack:
                i += 2
                continue
            stack.pop()
            i += 2
            if not stack:
                return start, i
            continue
        i += 1
    return start, None

def reorder_template_keys(text: str, template_name:str="Event") -> str:
    # canonical map
    if template_name == "Event":
        TEMPLATE_ORDER = EVENT_TEMPLATE_ORDER
    elif template_name == "Event series":
        TEMPLATE_ORDER = EVENT_SERIES_TEMPLATE_ORDER
    elif template_name == "Journal":
        TEMPLATE_ORDER = Journal_TEMPLATE_ORDER
        
    CANONICAL_MAP = { _normalize_key_case(k): k for k in TEMPLATE_ORDER }
    KV_LINE_RE = re.compile(r'^\s*\|\s*(.+)$')
    start, end = _find_template_block_bounds(text, template_name)
    if start is None or end is None:
        return text
    before = text[:start]
    block = text[start:end]  # opening {{Event ... and closing }}
    after = text[end:]
    start_token = "{{" + template_name
    inner = block[len(start_token):].rstrip("}").strip()
    lines = inner.splitlines()

    parsed = OrderedDict()
    unknown_original_keys = {}
    for raw in lines:
        m = KV_LINE_RE.match(raw)
        if not m:
            continue
        kv = m.group(1)
        # split at the first '='
        if '=' in kv:
            key_part, val_part = kv.split('=', 1)
            key = key_part.strip()
            val = val_part.strip()
        else:
            key = kv.strip()
            val = ""
        if val == "":
            continue
        norm = _normalize_key_case(key)
        if norm in CANONICAL_MAP:
            canonical = CANONICAL_MAP[norm]
            parsed[canonical] = val
        else:
            clean_key = re.sub(r'\s+', ' ', key.strip())
            unknown_original_keys[clean_key] = val
    # build ordered list
    ordered_items = []
    for key in TEMPLATE_ORDER:
        if key in parsed:
            ordered_items.append((key, parsed.pop(key)))
    for key in list(parsed.keys()):
        ordered_items.append((key, parsed[key]))
    for key in sorted(unknown_original_keys.keys(), key=lambda s: s.casefold()):
        ordered_items.append((key, unknown_original_keys[key]))
    lines_out = [start_token]
    for k, v in ordered_items:
        lines_out.append(f"|{k}={v}")
    lines_out.append("}}")
    new_block = "\n".join(lines_out)
    return before + new_block + after

def replace_twitter_with_x(text: str) -> str:
    text = re.sub(r'(^\s*\|\s*)Twitter account(\s*=)', r'\1X account\2', text, flags=re.MULTILINE | re.IGNORECASE)
    text = re.sub(r'\{\{\{\s*Twitter account\s*(\|[^}]*)?\}\}\}', lambda m: m.group(0).replace('Twitter account', 'X account'), text)
    text = re.sub(r'\[\[\s*Twitter account\s*::', '[[X account::', text)
    text = text.replace('Tweets by Twitter account', 'Tweets by X account')
    text = re.sub(r'\bTwitter account\b', 'X account', text, flags=re.IGNORECASE)
    return text

def find_event_mode(template: str) -> str:
    # helper to extract a field value (returns '' if not found)
    def get_field(name: str) -> str:
        m = re.search(rf'^\|{re.escape(name)}\s*=\s*(.*)$', template, flags=re.IGNORECASE | re.MULTILINE)
        return m.group(1).strip() if m else ''

    city = get_field('City')
    state = get_field('State')
    country = get_field('Country')

    combined = ' '.join([city, state, country]).lower()

    has_online = bool(re.search(r'\bonline\b|\bvirtual\b', combined, flags=re.IGNORECASE))
    has_hybrid = bool(re.search(r'\bhybrid\b', combined, flags=re.IGNORECASE))

    new_mode = None
    if has_online:
        new_mode = 'Online'
    elif has_hybrid:
        new_mode = 'Hybrid'
    else:
        if city.strip() and country.strip():
            new_mode = 'InPerson'

    if not new_mode:
        return template

    updated = template

    if re.search(r'^\|Event mode\s*=.*$', updated, flags=re.IGNORECASE | re.MULTILINE):
        updated = re.sub(r'^\|Event mode\s*=.*$', f'|Event mode={new_mode}', updated, flags=re.IGNORECASE | re.MULTILINE)
    else:
        updated = re.sub(r'(\n\}\})\s*$', f"\n|Event mode={new_mode}\\1", updated, flags=re.MULTILINE)

    # If mode is Online, remove City, State, Country fields entirely
    if new_mode.lower() == 'online':
        updated = re.sub(r'^\|(City|State|Country)\s*=.*\n?', '', updated, flags=re.IGNORECASE | re.MULTILINE)
        updated = re.sub(r'\n{3,}', '\n\n', updated)

    return updated


def destination_join_templates_case_insensitive(source_text: str, destination_text: str, template_name: str = "Event") -> str:
    def extract_template_block(text: str, template_name: str) -> Optional[Tuple[str, int, int]]:
        template_name = re.escape(template_name)
        pattern = rf'{{{{\s*{template_name}\b(.*?)}}}}'
        TEMPLATE_RE = re.compile(pattern, re.DOTALL | re.IGNORECASE)
        m = TEMPLATE_RE.search(text)
        if not m:
            return None
        return m.group(1), m.start(), m.end()

    def parse_fields_preserve_order(block_inner: str) -> OrderedDict:
        """
        Returns OrderedDict of original_key -> value in the order found.
        """
        FIELD_RE = re.compile(r'^\s*\|\s*([^=|]+?)\s*=\s*(.*?)\s*$', re.MULTILINE)
        fields = OrderedDict()
        for fm in FIELD_RE.finditer(block_inner):
            key = fm.group(1).strip()
            value = fm.group(2).strip()
            fields[key] = value
        return fields

    def build_template_text(fields: OrderedDict, template_name: str) -> str:
        lines = []
        for k, v in fields.items():
            lines.append(f'|{k}={v}')
        inner = '\n'.join(lines)
        return f'{{{{{template_name}\n{inner}\n}}}}'


    destination_block = extract_template_block(destination_text, template_name)
    if not destination_block:
        return destination_text

    source_block = extract_template_block(source_text, template_name)
    destination_inner, lstart, lend = destination_block
    source_inner = source_block[0] if source_block else ''

    destination_fields = parse_fields_preserve_order(destination_inner)
    source_fields = parse_fields_preserve_order(source_inner)

    destination_lower_map = OrderedDict()   # lower_key -> (orig_key, value)
    for k, v in destination_fields.items():
        lower = k.strip().lower()
        destination_lower_map[lower] = (k, v)

    source_lower_map = OrderedDict()  # lower_key -> (orig_key, value)
    for k, v in source_fields.items():
        lower = k.strip().lower()
        source_lower_map[lower] = (k, v)

    merged = OrderedDict()

    # Keep left order and casing; if left value empty, take from right (case-insensitive)
    for lower, (orig_k, orig_v) in destination_lower_map.items():
        if orig_v != '':
            merged[orig_k] = orig_v
        else:
            # take from right if available
            source_entry = source_lower_map.get(lower)
            merged[orig_k] = source_entry[1] if source_entry else orig_v

    # Append right-only fields (case-insensitive) preserving right order and right casing
    for lower, (orig_k, orig_v) in source_lower_map.items():
        if lower not in destination_lower_map:
            merged[orig_k] = orig_v

    merged_template = build_template_text(merged, template_name)
    new_text = destination_text[:lstart] + merged_template + destination_text[lend:]
    return new_text


def _parse_event_block(block: str) -> Dict[str, str]:
    lines = block.strip().splitlines()
    record: Dict[str, str] = {}
    current_key = None
    current_val_lines: List[str] = []

    for raw in lines:
        line = raw.rstrip()
        if re.match(r'^\s*\|', line):
            if current_key is not None:
                record[current_key] = '\n'.join(current_val_lines).strip()
            kv = line.lstrip().lstrip('|').strip()
            if '=' in kv:
                key, val = kv.split('=', 1)
                current_key = key.strip()
                current_val_lines = [val.strip()]
            else:
                current_key = kv.strip()
                current_val_lines = ['']
        else:
            if current_key is not None:
                current_val_lines.append(line)
    if current_key is not None:
        record[current_key] = '\n'.join(current_val_lines).strip()
    return record

def append_event_template_to_df(template_text: str, df: pd.DataFrame) -> pd.DataFrame:
    _EVENT_RE = re.compile(r'\{\{Event\b(.*?)\}\}', re.DOTALL | re.IGNORECASE)
    if template_text is None or template_text.strip() == "":
        return df

    records = []
    for match in _EVENT_RE.findall(template_text):
        rec = _parse_event_block(match)
        if rec:
            records.append(rec)

    if not records:
        return df

    new_df = pd.DataFrame(records)
    combined = pd.concat([df, new_df], ignore_index=True, sort=False)
    return combined

def append_eventSeries_template_to_df(template_text: str, df: pd.DataFrame) -> pd.DataFrame:
    _EVENT_SERIES_RE = re.compile(r'\{\{Event series\b(.*?)\}\}', re.DOTALL | re.IGNORECASE)
    if template_text is None or template_text.strip() == "":
        return df

    records = []
    for match in _EVENT_SERIES_RE.findall(template_text):
        rec = _parse_event_block(match)
        if rec:
            records.append(rec)

    if not records:
        return df

    new_df = pd.DataFrame(records)
    combined = pd.concat([df, new_df], ignore_index=True, sort=False)
    return combined

def is_transformable_value(value: str) -> bool:
    DATE_RE = re.compile(r'^\d{4}-\d{2}-\d{2}$')
    NUMBER_RE = re.compile(r'^\d+$')
    URL_RE = re.compile(r'^(https?://|www\.)', re.IGNORECASE)
    EMAIL_RE = re.compile(r'^[^@\s]+@[^@\s]+\.[^@\s]+$')
    v = value.strip()
    if not v:
        return False
    if DATE_RE.match(v):
        return False
    if NUMBER_RE.match(v):
        return False
    if URL_RE.match(v):
        return False
    if EMAIL_RE.match(v):
        return False
    return True


def title_case_preserve_acronyms(
    value: str,
    stopwords: Optional[Iterable[str]] = None
) -> str:

    _SEP_RE = re.compile(r'([/,;_-])')  # capture separators so they are preserved
    if not value:
        return ""

    stopwords_set: Set[str] = set(stopwords) if stopwords is not None else DEFAULT_STOPWORDS
    value = value.strip().strip('"').strip("'").strip()
    # only remove quotes, not apostrophes
    value = re.sub(r'^[\'"]+|[\'"]+$', '', value)
    value = re.sub(r'\s*,\s*', ', ', value)
    value = re.sub(r'\s*;\s*', '; ', value)
        
    def transform_subtoken(sub: str, is_first_overall: bool) -> str:
        if not sub:
            return sub
        if sub.isupper() and len(sub) > 1:
            return sub
        if sub.lower() in stopwords_set and not is_first_overall:
            return sub.lower()
        return sub[:1].upper() + sub[1:].lower() if len(sub) > 1 else sub.upper()

    tokens = value.split()
    out_tokens = []

    for token_index, token in enumerate(tokens):
        is_first_overall = token_index == 0
        parts = _SEP_RE.split(token)
        transformed_parts = []
        first_alnum_seen = False
        for part_index, part in enumerate(parts):
            part = re.sub(r'^[\'"]+|[\'"]+$', '', part)
            if _SEP_RE.fullmatch(part):
                transformed_parts.append(part)
                continue
            is_first_for_stopword = is_first_overall and not first_alnum_seen
            transformed = transform_subtoken(part, is_first_for_stopword)
            transformed_parts.append(transformed)
            if part.strip():
                first_alnum_seen = True
        out_tokens.append(''.join(transformed_parts))

    return ' '.join(out_tokens)


def transform_event_values(text: str) -> str:
    keys_norm = {k.strip().lower() for k in Event_KEYS_TO_TRANSFORM}

    # Regex to find the Event block
    block_re = re.compile(r'(\{\{Event\b)(.*?)(\}\})', re.DOTALL | re.IGNORECASE)

    def repl(match):
        header, body, footer = match.group(1), match.group(2), match.group(3)
        lines = body.splitlines()
        out_lines = []
        for line in lines:
            # Match lines like "|Key=Value" with optional leading whitespace
            line = line.strip().rstrip(';').strip().rstrip(';').strip()
            m = re.match(r'(\s*\|\s*([^=]+?)\s*=\s*)(.*)', line, re.IGNORECASE)
            if not m:
                out_lines.append(line)
                continue
            prefix, key, val = m.group(1), m.group(2), m.group(3)
            key_norm = key.strip().lower()
            val_stripped = val.rstrip()
            if key_norm in keys_norm and is_transformable_value(val_stripped):
                new_val = title_case_preserve_acronyms(val_stripped)
            else:
                new_val = val_stripped
            new_val = _strip_trailing_marker(new_val)
            out_lines.append(f"{prefix}{new_val}")
        new_body = "\n".join(out_lines)
        return header + new_body + '\n' + footer

    # Replace only the first EventTest block found
    return block_re.sub(repl, text, count=1)

def transform_eventSeries_values(text: str) -> str:
    keys_norm = {k.strip().lower() for k in EventSeries_KEYS_TO_TRANSFORM}

    # Regex to find the Event block
    block_re = re.compile(r'(\{\{Event series\b)(.*?)(\}\})', re.DOTALL | re.IGNORECASE)

    def repl(match):
        header, body, footer = match.group(1), match.group(2), match.group(3)
        lines = body.splitlines()
        out_lines = []
        for line in lines:
            # Match lines like "|Key=Value" with optional leading whitespace
            line = line.strip().rstrip(';').strip().rstrip(';').strip()
            m = re.match(r'(\s*\|\s*([^=]+?)\s*=\s*)(.*)', line, re.IGNORECASE)
            if not m:
                out_lines.append(line)
                continue
            prefix, key, val = m.group(1), m.group(2), m.group(3)
            key_norm = key.strip().lower()
            val_stripped = val.rstrip()
            if key_norm in keys_norm and is_transformable_value(val_stripped):
                new_val = title_case_preserve_acronyms(val_stripped)
            else:
                new_val = val_stripped
            new_val = _strip_trailing_marker(new_val)
            out_lines.append(f"{prefix}{new_val}")
        new_body = "\n".join(out_lines)
        return header + new_body + '\n' + footer

    # Replace only the first Event series block found
    return block_re.sub(repl, text, count=1)

def transform_journal_values(text: str) -> str:
    keys_norm = {k.strip().lower() for k in Journal_KEYS_TO_TRANSFORM}

    # Regex to find the Journal block
    block_re = re.compile(r'(\{\{Journal\b)(.*?)(\}\})', re.DOTALL | re.IGNORECASE)

    def repl(match):
        header, body, footer = match.group(1), match.group(2), match.group(3)
        lines = body.splitlines()
        out_lines = []
        for line in lines:
            # Match lines like "|Key=Value" with optional leading whitespace
            line = line.strip().rstrip(';').strip().rstrip(';').strip()
            m = re.match(r'(\s*\|\s*([^=]+?)\s*=\s*)(.*)', line, re.IGNORECASE)
            if not m:
                out_lines.append(line)
                continue
            prefix, key, val = m.group(1), m.group(2), m.group(3)
            key_norm = key.strip().lower()
            val_stripped = val.rstrip()
            if key_norm in keys_norm and is_transformable_value(val_stripped):
                new_val = title_case_preserve_acronyms(val_stripped)
            else:
                new_val = val_stripped
            new_val = _strip_trailing_marker(new_val)
            out_lines.append(f"{prefix}{new_val}")
        new_body = "\n".join(out_lines)
        return header + new_body + '\n' + footer

    # Replace only the first Event series block found
    return block_re.sub(repl, text, count=1)


def convert_wiki_categories(text: str, stopwords: Optional[Iterable[str]] = None) -> str:
    """
    Convert occurrences of [[category: ...]] (case-insensitive) to
    [[Category:Title Cased ...]] using title_case_preserve_acronyms and ignoring stopwords.
    """
    stopwords_set = set(stopwords) if stopwords is not None else DEFAULT_STOPWORDS

    # Matches [[category: ...]] capturing the inner text lazily
    pattern = re.compile(r'\[\[\s*category\s*:\s*([^\]]+?)\s*\]\]', re.IGNORECASE)

    def repl(m: re.Match) -> str:
        inner = m.group(1).strip()
        # collapse multiple whitespace into single spaces
        inner = re.sub(r'\s+', ' ', inner)
        # apply title-casing while preserving acronyms and stopword rules
        title = title_case_preserve_acronyms(inner, stopwords_set)
        return f'[[Category:{title}]]'

    return pattern.sub(repl, text)


def build_normalized_corerank_map(core_list: List[str]) -> Dict[str, str]:
    m = {}
    for v in core_list:
        norm = re.sub(r'\s+', '', v.lower())
        m[norm] = v
    return m

def normalize_corerank_value_for_match(value: str) -> str:
    v = value.strip()
    if (v.startswith('"') and v.endswith('"')) or (v.startswith("'") and v.endswith("'")):
        v = v[1:-1].strip()
    v = re.sub(r'^\[\[|\]\]$', '', v)
    return re.sub(r'\s+', '', v.lower())

def transform_core_values(text: str, core_list: List[str]=CORE_RANKS_LIST) -> str:
    norm_map = build_normalized_corerank_map(core_list)
    pattern = re.compile(r'(^\s*\|\s*(Has\s+CORE[^\=]*?)\s*=\s*)(.*)$', re.IGNORECASE | re.MULTILINE)

    def repl(m: re.Match) -> str:
        prefix = m.group(1)      
        key = m.group(2)         
        raw_val = m.group(3)
        val = raw_val.rstrip()
        val_norm = normalize_corerank_value_for_match(val)
        if val_norm in norm_map:
            new_val = norm_map[val_norm]
            return f"{prefix}{new_val}"
        # no match -> return original line unchanged
        return m.group(0)

    return pattern.sub(repl, text)

