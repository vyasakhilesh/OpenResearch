from prefect import task, get_run_logger
import requests
import os
from typing import Optional, Tuple, List, Dict, Any
import re
import json
from tasks.utils import _find_code_fence_content, _extract_balanced_braces, _clean_json_like
import ast
from time import monotonic, sleep

OPENROUTER_URL = "https://openrouter.ai/api/v1/responses"
OPENROUTER_BATCHES_URL = "https://openrouter.ai/api/v1/batches"
PREFECT_LOGGING_LEVEL = os.environ.get("PREFECT_LOGGING_LEVEL", "INFO")  # Set default logging level to INFO if not specified

# oldmodel = openai/gpt-5.4-mini
# newmodel =anthropic/claude-sonnet-5
@task(retries=1, retry_delay_seconds=5)
def call_openrouter_task(prompt: str, api_key: str, model: str = "openai/gpt-5.4-mini", temperature: float = 0.1, max_output_tokens: int = 2000) -> Optional[dict]:
    logger = get_run_logger()
    logger.setLevel(PREFECT_LOGGING_LEVEL)
    if not api_key:
        logger.error("LLM API key not provided")
        raise RuntimeError("LLM API key not provided")
    payload = {
        "model": model,
        "input": prompt,
        "temperature": temperature,
        "max_output_tokens": max_output_tokens,
        "tools":[{ "type": "openrouter:web_search", "search_context_size": "medium"}],
    }
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {api_key}"
    }
    resp = requests.post(OPENROUTER_URL, headers=headers, json=payload, timeout=60)
    logger.debug("OpenRouter response status: %s, content: %s", resp.status_code, resp.text)
    logger.debug("OpenRouter response JSON: %s", resp.json())
    # resp.raise_for_status()
    return resp.json()

@task
def extract_text_from_response(resp_json: dict) -> Optional[str]:
    out = resp_json.get("output")
    if isinstance(out, list) and out:
        first = out[0]
        if isinstance(first, dict):
            content = first.get("content")
            if isinstance(content, list):
                texts = []
                for c in content:
                    if isinstance(c, dict) and "text" in c and isinstance(c["text"], str):
                        texts.append(c["text"])
                if texts:
                    return "\n".join(texts).strip()
    choices = resp_json.get("choices")
    if isinstance(choices, list) and choices:
        choice = choices[0]
        if isinstance(choice, dict):
            msg = choice.get("message") or choice.get("delta") or {}
            if isinstance(msg, dict):
                content = msg.get("content") or msg.get("text")
                if isinstance(content, str):
                    return content.strip()
    for key in ("text", "response", "result"):
        val = resp_json.get(key)
        if isinstance(val, str):
            return val.strip()
    return None

@task
def extract_text_from_response_2(resp_json: dict) -> Optional[str]:
    # Responses API: `output` is a list of items (reasoning, message, tool calls, ...)
    out = resp_json.get("output")
    if isinstance(out, list):
        texts = []
        for item in out:
            if not isinstance(item, dict) or item.get("type") != "message":
                continue                      # skip "reasoning" etc.
            content = item.get("content")
            if isinstance(content, list):
                for c in content:
                    if (isinstance(c, dict)
                            and c.get("type") == "output_text"
                            and isinstance(c.get("text"), str)):
                        texts.append(c["text"])
        if texts:
            return "\n".join(texts).strip()

    # Chat Completions style
    choices = resp_json.get("choices")
    if isinstance(choices, list) and choices:
        choice = choices[0]
        if isinstance(choice, dict):
            msg = choice.get("message") or choice.get("delta") or {}
            if isinstance(msg, dict):
                content = msg.get("content") or msg.get("text")
                if isinstance(content, str):
                    return content.strip()

    for key in ("text", "response", "result"):
        val = resp_json.get(key)
        if isinstance(val, str):
            return val.strip()
    return None

@task
def split_template_and_sources(text: str) -> Tuple[Optional[str], List[str]]:
    template_match = re.search(r"(\{Event[\s\S]*?\})", text)
    if not template_match:
        return None, []
    template = template_match.group(1).strip()
    remainder = text[template_match.end():].strip()
    sources = []
    if remainder:
        m = re.search(r"(?i)^(Sources|References)\s*:\s*\n?(.*)$", remainder, re.S)
        if m:
            body = m.group(2).strip()
        else:
            body = remainder
        urls = re.findall(r"https?://[^\s\]\)]+", body)
        seen = set()
        for u in urls:
            if u not in seen:
                seen.add(u)
                sources.append(u)
    return template, sources

@task
def get_event_template(llm_api_key: str, prompt: str) -> Optional[str]:
    resp_json = call_openrouter_task(prompt, llm_api_key)
    if not resp_json:
        return None
    text = extract_text_from_response(resp_json)
    if not text:
        return None
    template, sources = split_template_and_sources(text)
    if template:
        if sources:
            return template + "\n\n" + "\n=== Sources ===\n" + "\n\n".join(sources)
        else:
            remainder = text.split(template, 1)[1].strip()
            if remainder:
                return template + "\n\n" + "\n=== Sources ===\n" + remainder
            else:
                return template
    return None

@task
def get_event_fields(llm_api_key: str, prompt:str) -> Optional[str]:
    resp_json = call_openrouter_task(prompt, llm_api_key)
    if not resp_json:
        return None
    text = extract_text_from_response(resp_json)
    if not text:
        return None
    parsed_response = extract_json_object_from_llm(text)
    return parsed_response

@task
def extract_json_object_from_llm(text: str) -> Optional[Any]:
    """
    Attempt to extract and parse a JSON object from an LLM response string.
    Returns the parsed Python object (usually a dict) or None if parsing fails.
    """
    # 1) If there's a code fence, prefer its content
    candidate = _find_code_fence_content(text)
    if candidate is None:
        # 2) Otherwise try to extract the first balanced {...} substring
        candidate = _extract_balanced_braces(text)

    if not candidate:
        return None

    candidate = _clean_json_like(candidate)

    # 3) Try json.loads
    try:
        return json.loads(candidate)
    except Exception:
        pass

    # 4) If json.loads fails, try ast.literal_eval as a fallback (handles Python-style None/True/False and single quotes)
    try:
        return ast.literal_eval(candidate)
    except Exception:
        pass

    # 5) Last-resort: try to coerce single quotes to double quotes and parse again
    coerced = candidate.replace("'", '"')
    try:
        return json.loads(coerced)
    except Exception:
        pass

    return None


def fix_and_validate_event_template(text: str) -> Tuple[Optional[str], Optional[str]]:
    t = text or ""
    m = re.search(r"\{\{Event\b(.*?)\}\}", t, flags=re.S)
    if not m:
        m = re.search(r"\{Event\b(.*?)\}", t, flags=re.S)
    if not m:
        return None, "No Event template found"
    body = m.group(1)
    start, end = m.span()
    body = body.strip("\n\r")
    fixed_template = "{{Event\n" + body + "\n}}"
    required = ['|Acronym=', '|Title=', '|Start date=', '|End date=', '|City=', '|Country=']
    missing = [f for f in required if f not in fixed_template]
    if missing:
        return None, f"Missing required fields: {missing}"
    if fixed_template.count("{{") != fixed_template.count("}}"):
        return None, "Unbalanced double braces after fix"
    fixed_text = t[:start] + fixed_template + t[end:]
    return fixed_text, None

def fix_event_template(text: str) -> Tuple[Optional[str], Optional[str]]:
    t = text or ""
    m = re.search(r"\{\{Event\b(.*?)\}\}", t, flags=re.S)
    if not m:
        m = re.search(r"\{Event\b(.*?)\}", t, flags=re.S)
    if not m:
        return None, "No Event template found"
    body = m.group(1)
    start, end = m.span()
    body = body.strip("\n\r")
    fixed_template = "{{Event\n" + body + "\n}}"
    required = ['|Acronym=', '|Title=']
    missing = [f for f in required if f not in fixed_template]
    if missing:
        return None, f"Missing required fields: {missing}"
    if fixed_template.count("{{") != fixed_template.count("}}"):
        return None, "Unbalanced double braces after fix"
    fixed_text = t[:start] + fixed_template + t[end:]
    return fixed_text, None


def build_scientific_fields_prompt(text: str) -> str:
    prompt = f"""
You are an information extraction system.

Task:
Extract only the meaningful scientific research fields explicitly present in the input text.

Rules:
1. Return all scientific research fields found in the text.
2. Preserve complete field names and intelligently combine adjacent terms that belong to the same field.
3. Do not split a scientific field into multiple entries when it forms a single recognized field.
4. Do not infer, add, or hallucinate fields that are not present in the text.
5. Do not include explanations, reasoning, labels, markdown, or any text outside the output.
6. Output must be a valid Python-style list of strings.

Examples:

Input:
Distributed Computing, and Systems Software, Human-Centred Computing, Artificial Intelligence

Output:
["Distributed Computing and Systems Software", "Human-Centred Computing", "Artificial Intelligence"]

Input:
Machine Learning Data Management and Data Science Applied Computing

Output:
["Machine Learning", "Data Management and Data Science", "Applied Computing"]

Input:
Machine Learning

Output:
["Machine Learning"]

Input:
{text}

Output:
"""
    return prompt.strip()


def build_organization_ror_details_prompt(text: str, context: str = "") -> str:
    context = (context or "").strip()
    context_block = f"\n\nContext:\n{context}" if context else ""

    prompt = f"""
You are an information extraction system.

Task:
Find the details of the research organization given in the input, using its record in the Research Organization Registry (ROR), and give the link to that record and a confidence score for the match.

Rules:
1. Use only information from the ROR record of the organization that best matches the input name and any location given.
2. The input may be followed by optional Context text (for example an address, department, event description, or publication). Use the context only to decide which organization the input refers to when the name is abbreviated, ambiguous, or shared by several organizations. Never take field values from the context.
3. Choose the ROR record whose name and location agree best with both the input and the context. If the input and context still do not single out one organization, return null and [] for every field and a confidence of 0.0.
4. "full_title" is the ROR display name of the organization in English.
5. "acronym" is the acronym listed in the record. Use null if there is none.
6. "aliases" is a list of all alternative names listed as aliases in the record. Do not repeat the full title or the acronym there. Use [] if there are none.
7. "city", "state" and "country" come from the location in the record, written in English. "state" is the first-level administrative division (state or province). Use null for any value not present in the record.
8. "organization_type" is the list of types in the record, each capitalized (for example "Education", "Funder"). Use [] if there are none.
9. "source_url" is the link to the chosen ROR record, copied exactly from the record's ROR ID (it has the form "https://ror.org/" followed by the ID). Never build, guess, or complete a URL from memory. Use null if no record is chosen.
10. "confidence" is a number between 0.00 and 1.00 that reflects how sure you are that the chosen ROR record is the organization the input refers to. Base it on how well the input and context identify the record, not on how complete the record is:
   - 0.90 to 1.00: the input matches the ROR display name, an acronym, or an alias exactly or almost exactly, and any location given agrees with the record.
   - 0.70 to 0.89: the match relies on an abbreviation, an alias, or a partial name, and the context or location supports it, or one record is clearly the best among a few similar ones.
   - 0.50 to 0.69: the record is a plausible best match, but similar organizations exist or the context and location give weak support.
11. If your confidence would be below 0.50, treat the organization as not found: return null and [] for every field and a confidence of 0.0.
12. Do not infer, add, or hallucinate any value that is not in the record. If no matching organization is found, return null and [] for every field and a confidence of 0.0.
13. Do not include explanations, reasoning, labels, markdown, or any text outside the output.
14. Output must be a single valid JSON object with exactly these keys: "full_title", "acronym", "aliases", "city", "state", "country", "organization_type", "source_url", "confidence".

Examples:

Input:
Indian Institute of Technology Kharagpur West Bengal

Output:
{{"full_title": "Indian Institute of Technology Kharagpur", "acronym": "IIT KGP", "aliases": ["IIT Kharagpur"], "city": "Kharagpur", "state": "West Bengal", "country": "India", "organization_type": ["Education", "Funder"], "source_url": "https://ror.org/03w5sq511", "confidence": 0.98}}

Input:
IIT

Context:
Department of Computer Science and Engineering, Kharagpur, West Bengal, India

Output:
{{"full_title": "Indian Institute of Technology Kharagpur", "acronym": "IIT KGP", "aliases": ["IIT Kharagpur"], "city": "Kharagpur", "state": "West Bengal", "country": "India", "organization_type": ["Education", "Funder"], "source_url": "https://ror.org/03w5sq511", "confidence": 0.85}}

Input:
IIT

Output:
{{"full_title": null, "acronym": null, "aliases": [], "city": null, "state": null, "country": null, "organization_type": [], "source_url": null, "confidence": 0.0}}

Input:
Xyzzy Quux Institute of Nowhere

Output:
{{"full_title": null, "acronym": null, "aliases": [], "city": null, "state": null, "country": null, "organization_type": [], "source_url": null, "confidence": 0.0}}

Input:
{text}{context_block}

Output:
"""
    return prompt.strip()

def clean_scientific_fields(llm_api_key: str, prompt: str) -> Optional[str]:
    resp_json = call_openrouter_task(prompt, llm_api_key)
    if not resp_json:
        return None
    text = extract_text_from_response(resp_json)
    # sleep(2)  # Add a small delay to avoid overwhelming the LLM service
    return text


def call_openrouter_with_prompt(llm_api_key: str, prompt: str, model: str, max_output_tokens: int=2000) -> Optional[str]:
    resp_json = call_openrouter_task(prompt, llm_api_key, model=model, max_output_tokens=max_output_tokens)
    if not resp_json:
        return None
    text = extract_text_from_response_2(resp_json)
    return text


def submit_openrouter_batch(
    api_key: str,
    requests_to_batch: List[Dict[str, Any]],
    model: str = "mistralai/mistral-5-flash",
) -> str:
    """Submit Responses API requests to OpenRouter's batch API and return its ID."""
    if not api_key:
        raise RuntimeError("LLM API key not provided")
    if not requests_to_batch:
        raise ValueError("At least one request is required for an OpenRouter batch")

    payload = {
        "endpoint": "/v1/responses",
        "model": model,
        "requests": requests_to_batch,
    }
    response = requests.post(
        OPENROUTER_BATCHES_URL,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        json=payload,
        timeout=60,
    )
    response.raise_for_status()
    batch = response.json()
    batch_id = batch.get("id") if isinstance(batch, dict) else None
    if not batch_id:
        raise ValueError(f"OpenRouter batch response did not include an id: {batch}")
    return batch_id


def wait_for_openrouter_batch(
    api_key: str,
    batch_id: str,
    poll_interval_seconds: int = 10,
    timeout_seconds: Optional[int] = None,
) -> Dict[str, Any]:
    """Poll an OpenRouter batch until terminal and return its inline results."""
    if not api_key:
        raise RuntimeError("LLM API key not provided")
    if not batch_id:
        raise ValueError("batch_id is required")

    headers = {"Authorization": f"Bearer {api_key}"}
    started_at = monotonic()
    unavailable_since = None
    terminal_statuses = {"completed", "failed", "cancelled", "expired"}
    while True:
        response = requests.get(
            f"{OPENROUTER_BATCHES_URL}/{batch_id}",
            headers=headers,
            timeout=60,
        )
        if response.status_code == 503:
            if unavailable_since is None:
                unavailable_since = monotonic()
            # OpenRouter can briefly return 503 after accepting a batch while
            # its status record is being made readable. Honor Retry-After when
            # provided and otherwise back off, but do not retry indefinitely.
            retry_deadline_remaining = 16 * 60 - (monotonic() - unavailable_since)
            if retry_deadline_remaining <= 0:
                response.raise_for_status()
            retry_after = response.headers.get("Retry-After")
            try:
                delay = float(retry_after) if retry_after else min(
                    30, max(2, poll_interval_seconds)
                )
            except (TypeError, ValueError):
                delay = min(30, max(2, poll_interval_seconds))
            sleep(max(1, min(delay, retry_deadline_remaining)))
            continue
        response.raise_for_status()
        unavailable_since = None
        batch = response.json()
        if not isinstance(batch, dict):
            raise ValueError(f"Invalid OpenRouter batch response for {batch_id}: {batch}")
        status = batch.get("status")
        if status in terminal_statuses:
            if status != "completed":
                raise RuntimeError(f"OpenRouter batch {batch_id} ended with status {status}: {batch}")
            return batch
        if timeout_seconds is not None and monotonic() - started_at >= timeout_seconds:
            raise TimeoutError(f"Timed out waiting for OpenRouter batch {batch_id}")
        sleep(max(1, poll_interval_seconds))

