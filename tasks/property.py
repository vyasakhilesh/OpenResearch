from time import time
from collections import OrderedDict
from prefect import flow, get_run_logger
from tasks.mw_auth import login_and_get_csrf
from prefect import task
from typing import List, Dict, Optional
import os
import json
import tempfile
import pandas as pd
import numpy as np
import re
from datetime import datetime
from tasks.mw_api import (
    get_property_members,
    get_page_wikitext,
    create_page,
    edit_page,
    delete_page,
    page_exists,
)
from tasks.utils import (
    title_case_preserve_acronyms,
    convert_wiki_categories
)
from tasks.llm import (
    build_organization_ror_details_prompt, 
    extract_json_object_from_llm,
    extract_text_from_response_2,
    submit_openrouter_batch,
    wait_for_openrouter_batch,
)
from tasks.mw_helper import find_template_block, set_multiple_params_in_template

 
PREFECT_LOGGING_LEVEL = os.environ.get("PREFECT_LOGGING_LEVEL", "INFO")
ORGANIZATION_LLM_RESPONSES_PATH = os.environ.get(
    "ORGANIZATION_LLM_RESPONSES_PATH",
    "./data/tmp/organization_llm_responses.json",
)
# PREFECT_LOGGING_LEVEL = os.environ.get("PREFECT_LOGGING_LEVEL", "DEBUG")


PROPERTY_TEMPLATES = {
    # "Has location city": ("{{city_data}}", "{{city data}}", "{{Event", "{{event"),
    # "Has location state": ("{{state_data}}", "{{state data}}", "{{Event", "{{event"),
    # "Has location country": ("{{country_data}}", "{{country data}}", "{{Event", "{{event"),
    # "Field": ("{{research_field}}", "{{research_field", "{{research field", "{{Event", "{{event"),
    # "Has person": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Advises": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Contact": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Dissertation advisor": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Foaf:kows": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has Contributor": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has DC chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has EB member": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has OC chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has OC member": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has PB member": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has PC chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has PC member": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has SC member": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has SRC chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has advisory board member": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has advisory chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has advisory committee member": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has alumni": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has associate editor": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has authors": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has communication chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has conference chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has conference co-chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has conference committee chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has conference vice-chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has coordinator": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has demo chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has developer": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has doctoral consortium chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has doctoral symposium chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has doctorial symposium chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has editor": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has finance chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has general co-chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has guest editor": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has head of the local arrangements committee": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has honorary Chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has honorary chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has in-use track chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has industry chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has industry co-chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has industry research chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has industry track chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has ipc member": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has journal chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has keynote speaker": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has leader": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has local arrangements chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has local arrangements committee chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has local chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has local organization committee member": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has local organizing chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has metadata chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has organizing chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has organizing committee chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has organizing committee member": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has position papers chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has poster chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has poster/demo chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has proceedings chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has program co-chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has programme chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has publication chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has publicity chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has publicity committee co-chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has research chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has research liaison chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has research track chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has resource track chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has short papers chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has spc member": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has special session chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has steering committee chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has student coordinators": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has technical program chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has track chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has tutorial chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has tutorial co-chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has tutorial instructor": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has workshop chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    # "Has workshop co-chair": ("{{person_data}}", "{{person data}}", "{{Event", "{{event"),
    "Affiliation": ("{{organization_data}}", "{{organization data}}", "{{Event", "{{event"),
    "Dissertation awarded by": ("{{organization_data}}", "{{organization data}}", "{{Event", "{{event"),
    "Employed at": ("{{organization_data}}", "{{organization data}}", "{{Event", "{{event"),
    "FounderOf": ("{{organization_data}}", "{{organization data}}", "{{Event", "{{event"),
    "Funded by": ("{{organization_data}}", "{{organization data}}", "{{Event", "{{event"),
    "Has host organization": ("{{organization_data}}", "{{organization data}}", "{{Event", "{{event"),
    "Has organizer": ("{{organization_data}}", "{{organization data}}", "{{Event", "{{event"),
    "Has partner organization": ("{{organization_data}}", "{{organization data}}", "{{Event", "{{event"),
    "Has publisher": ("{{organization_data}}", "{{organization data}}", "{{Event", "{{event"),
    "Has sub organization": ("{{organization_data}}", "{{organization data}}", "{{Event", "{{event"),
    "Is funded by": ("{{organization_data}}", "{{organization data}}", "{{Event", "{{event"),
    "Member of": ("{{organization_data}}", "{{organization data}}", "{{Event", "{{event"),
    "Sub organization of": ("{{organization_data}}", "{{organization data}}", "{{Event", "{{event")
}

ORGANIZATION_PROPERTIES = [
   # "Affiliation",
   # "Dissertation awarded by",
   # "Employed at",
   # "FounderOf",
   # "Funded by",
    "Has host organization",
    "Has organizer",
    "Has partner organization",
    "Has publisher",
    "Has sub organization",
   # "Is funded by",
   # "Member of",
   # "Sub organization of",
]


def _normalize_property_values(values):
    normalized = []
    for value in values or []:
        if isinstance(value, dict):
            for key in ("fulltext", "text", "displaytitle", "title", "value"):
                if key in value:
                    normalized.append(value[key])
                    break
            else:
                normalized.append(value)
        else:
            normalized.append(value)
    return [str(v) for v in normalized]

def clean_property_wikitext(
    api_url: str,
    property_name: str,
    members: List[Dict],
    session,
    csrf_token: str,
    llm_api_key: Optional[str],
    dry_run: bool,
    logger,
    template_markers: Optional[tuple] = None,
):
    template_markers = template_markers or PROPERTY_TEMPLATES.get(property_name, ("{{property_data}}", "{{property data}}"))
    page_titles = []
    for page in members:
        raw_values = page.get("printouts", {}).get(property_name, [])
        values = _normalize_property_values(raw_values)
        if values:
            logger.debug(f"Values:{values}")
            # page_titles.append(", ".join(values))
            page_titles.extend(values)
        else:
            logger.warning("No values found for property %s on page %s", property_name, page.get("title", "unknown"))
    
    page_titles = list(set(page_titles))
    total_page_titles = len(page_titles)
    for idx, page_title in enumerate(page_titles):
        logger.info("Processing page %s:%s out of %s", page_title, idx, total_page_titles)
        try:
            property_wikitext = get_page_wikitext(api_url, page_title, session)
            property_wikitext_org = property_wikitext
            logger.debug("Property Wikitext: %s", property_wikitext)
            
            for marker in template_markers:
                if marker in property_wikitext:
                    logger.info("Removing template marker %s from page %s", marker, page_title)
                    property_wikitext = property_wikitext.replace(f"{marker}\n", "")
                    property_wikitext = property_wikitext.replace(f"{marker}", "")
                        
            if property_wikitext != property_wikitext_org:
                summary = f"Edited {page_title} with new text {property_wikitext}"
                res = edit_page(api_url, page_title, property_wikitext, csrf_token, session, summary, dry_run)
                if res.get("error"):
                    logger.error("Edit result for page_title %s: result: %s", page_title, res["error"]["code"])
                else:
                    logger.info("successfully edited page_title: %s", page_title)
        except Exception as exc:
            logger.error("Get property Wikitext Exception for %s: %s", page_title, exc)
            continue


def fix_property_wikitext(
    api_url: str,
    property_name: str,
    members: List[Dict],
    session,
    csrf_token: str,
    llm_api_key: Optional[str],
    dry_run: bool,
    logger,
    template_markers: Optional[tuple] = None,
):
    template_markers = template_markers or PROPERTY_TEMPLATES.get(property_name, ("{{property_data}}", "{{property data}}"))
    page_titles = []
    for page in members:
        raw_values = page.get("printouts", {}).get(property_name, [])
        values = _normalize_property_values(raw_values)
        if values:
            logger.debug(f"Values:{values}")
            # page_titles.append(", ".join(values))
            page_titles.extend(values)
        else:
            logger.warning("No values found for property %s on page %s", property_name, page.get("title", "unknown"))
    
    page_titles = list(set(page_titles))
    total_page_titles = len(page_titles)
    for idx, page_title in enumerate(page_titles):
        logger.info("Processing page %s:%s out of %s", page_title, idx, total_page_titles)
        try:
            property_wikitext = get_page_wikitext(api_url, page_title, session)
            property_wikitext_org = property_wikitext
            logger.debug("Property Wikitext: %s", property_wikitext)
            
            if any(marker in property_wikitext for marker in ("{{Event", "{{event")):
               property_wikitext = property_wikitext.replace(f"{template_markers[0]}", "")
               

            if not any(marker in property_wikitext for marker in template_markers):
                # add the expected template to the beginning of the page text
                property_wikitext = f"{property_wikitext}\n\n{template_markers[0]}"
                
            property_wikitext = re.sub(r'(?im)^\|science\|[^}\n]*}}\s*\n?', '', property_wikitext)
            property_wikitext = re.sub(r'(?im)^\|science[^}\n]*}}\s*\n?', '', property_wikitext)
                        
            if property_wikitext != property_wikitext_org:
                summary = f"Edited {page_title} with new text {property_wikitext}"
                res = edit_page(api_url, page_title, property_wikitext, csrf_token, session, summary, dry_run)
                if res.get("error"):
                    logger.error("Edit result for page_title %s: result: %s", page_title, res["error"]["code"])
                else:
                    logger.info("successfully edited page_title: %s", page_title)
            # property_wikitext is empty or None, log a warning and delete the page if it exists
            if not property_wikitext:
                logger.warning("Property Wikitext is empty for page %s", page_title)
                delete_page(api_url, page_title, csrf_token, session)
        except Exception as exc:
            logger.error("Get property Wikitext Exception for %s: %s", page_title, exc)
            continue

# create, edit and delete Category pages based openalex_fields_hierarchy.json
def fix_category_fields_hierarchy_wikitext(api_url: str, property_name, hierarchy:Dict[str:str], members: List[str], session, csrf_token: str, llm_api_key: Optional[str], dry_run: bool, logger, template_markers: Optional[tuple] = None):
    template_markers = template_markers or PROPERTY_TEMPLATES.get(property_name, ("{{property_data}}", "{{property data}}"))
    page_titles = []
    for page in members:
        raw_values = page.get("printouts", {}).get(property_name, [])
        values = _normalize_property_values(raw_values)
        if values:
            logger.debug(f"Values:{values}")
            # page_titles.append(", ".join(values))
            page_titles.extend(values)
        else:
            logger.warning("No values found for property %s on page %s", property_name, page.get("title", "unknown"))
    
    page_titles = list(set(page_titles))
    logger.info(f"Found {len(page_titles)} pages, e.g., {page_titles[0:50]}")
    
    for idx, (key, value) in enumerate(hierarchy.items()):
        logger.info(f"Processing hierarchy {idx}:{key} -> {value}")
        try:
            page_title = 'Category:'+key
            page_title_org = page_title                              
            page_title = 'Category:' + title_case_preserve_acronyms(page_title.replace('Category:', 'category:').split('category:', 1)[1])
            if page_title in page_titles or page_exists(api_url, page_title, session):
                logger.info(f"Category {key} already exists, skipping creation.")
                # edit the existing category page to update its wikitext
                category_wikitext = get_page_wikitext(api_url, page_title, session)
                category_wikitext_org = category_wikitext
                # remove any existing parent categories from the wikitext
                category_wikitext = re.sub(r'\[\[Category:.*?\]\]', '', category_wikitext)
                if not any(marker in category_wikitext for marker in template_markers):
                    # add the expected template to the end of the page text
                    category_wikitext = f"{category_wikitext}\n\n{template_markers[0]}"
                # add the new parent categories to the wikitext
                category_wikitext += f'\n[[Category:{value}]]'
                category_wikitext = convert_wiki_categories(category_wikitext)
                logger.debug(f"""\nOld page title: {page_title_org}, new page title: {page_title} """)
                logger.debug(f"""\nOld category_wikitext:\n {category_wikitext_org} \n new category_wikitext:\n {category_wikitext} """)
                if (category_wikitext != category_wikitext_org):
                    summary = f"Edited {page_title} with new text {category_wikitext}"
                    res = edit_page(api_url, page_title, category_wikitext, csrf_token, session, summary, dry_run)
                    if res.get('error'):
                        logger.error("Edit result for page_title %s: result: %s", page_title, res['error']['code'])
                    else:
                        logger.info(f"successfully edit result for page_title: {page_title}")
            else:
                category_wikitext = f'{template_markers[0]}\n\n[[Category:{value}]]'
                category_wikitext = convert_wiki_categories(category_wikitext)
                logger.debug(f"""\nNew category_wikitext:\n {category_wikitext} """)
                summary = f"Created {page_title} with new text {category_wikitext}"
                if not page_exists(api_url, page_title, session):
                    logger.info(f"Creating new category page {page_title} with parent category {value}.")
                    res = create_page(api_url, page_title, category_wikitext, csrf_token, session, summary, dry_run)
                    if res.get('error'):
                            logger.error("Create result for page_title %s: result: %s", page_title, res['error']['code'])
                    else:
                            logger.info(f"successfully create result for page_title: {page_title}")    
        except Exception as e:
            logger.error("Get category Wikitext Exception for %s: %s", page_title_org, e)
            continue

# fix property values using LLMs
def process_organization_llm_response(
    old_title: str,
    parsed_fields,
    reference_pages,
    response_path: str = ORGANIZATION_LLM_RESPONSES_PATH,
) -> bool:
    """Atomically save one organization's complete LLM result; return False if already saved."""
    response_path = os.fspath(response_path)
    directory = os.path.dirname(response_path) or "."
    os.makedirs(directory, exist_ok=True)

    records = {"organizations": []}
    if os.path.exists(response_path):
        with open(response_path, "r", encoding="utf-8") as response_file:
            records = json.load(response_file)
        if not isinstance(records, dict) or not isinstance(records.get("organizations"), list):
            raise ValueError(f"Invalid organization response log structure: {response_path}")

    organizations = records["organizations"]
    if any(
        isinstance(record, dict) and record.get("old_title") == old_title
        for record in organizations
    ):
        return False

    organizations.append({
        "old_title": old_title,
        "llm_fields": parsed_fields,
        "reference_pages": list(dict.fromkeys(reference_pages)),
    })

    # Write beside the destination, then atomically replace it. A kill during the
    # write can leave only a disposable temporary file, never a partial JSON file.
    temp_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=directory,
            prefix=f".{os.path.basename(response_path)}.",
            suffix=".tmp",
            delete=False,
        ) as temp_file:
            temp_path = temp_file.name
            json.dump(records, temp_file, ensure_ascii=False, indent=2)
            temp_file.write("\n")
            temp_file.flush()
            os.fsync(temp_file.fileno())
        os.replace(temp_path, response_path)
        temp_path = None
        # Persist the rename across a host crash on filesystems that support it.
        directory_fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        if temp_path and os.path.exists(temp_path):
            os.unlink(temp_path)
    return True


def _load_processed_organization_titles(response_path: str = ORGANIZATION_LLM_RESPONSES_PATH):
    """Return original and resolved organization titles already in the response log."""
    if not os.path.exists(response_path):
        return set()
    with open(response_path, "r", encoding="utf-8") as response_file:
        records = json.load(response_file)
    if not isinstance(records, dict) or not isinstance(records.get("organizations"), list):
        raise ValueError(f"Invalid organization response log structure: {response_path}")
    processed_titles = set()
    for record in records["organizations"]:
        if not isinstance(record, dict):
            continue
        old_title = record.get("old_title")
        if isinstance(old_title, str):
            processed_titles.add(old_title)
        llm_fields = record.get("llm_fields")
        if isinstance(llm_fields, dict):
            new_title = llm_fields.get("full_title")
            if isinstance(new_title, str):
                processed_titles.add(new_title)
    return processed_titles


def fix_property_values_using_llm(
    api_url: str,
    property_dict,
    session,
    csrf_token: str,
    llm_api_key: Optional[str],
    dry_run: bool,
    logger,
    max_organizations: Optional[int] = 900,
    batch_size: int = 50,
):
    """Fill Organization template fields from ROR, preserving existing values as fallbacks."""

    def template_params(template_text: str) -> Dict[str, str]:
        params = {}
        for line in template_text.splitlines():
            match = re.match(r"\s*\|\s*([^=]+?)\s*=\s*(.*?)\s*$", line)
            if match:
                params[match.group(1).strip().casefold()] = match.group(2).strip()
        return params

    def usable_value(value) -> bool:
        return value is not None and value != "" and value != []

    def repair_mojibake(value: str) -> str:
        """Repair UTF-8 text that was mistakenly decoded as Latin-1 or Windows-1252."""
        def corruption_score(text: str) -> int:
            markers = sum(text.count(marker) for marker in ("Ã", "Â", "â", "ðŸ"))
            c1_controls = sum(1 for char in text if 0x80 <= ord(char) <= 0x9F)
            return markers + c1_controls

        repaired = value
        for _ in range(2):
            if not corruption_score(repaired):
                break
            candidates = []
            for encoding in ("latin-1", "cp1252"):
                try:
                    candidates.append(repaired.encode(encoding).decode("utf-8"))
                except (UnicodeEncodeError, UnicodeDecodeError):
                    continue
            improved_candidates = [
                candidate for candidate in candidates
                if corruption_score(candidate) < corruption_score(repaired)
            ]
            if not improved_candidates:
                break
            repaired = min(improved_candidates, key=corruption_score)
        return repaired

    def format_value(value) -> str:
        if isinstance(value, (list, tuple)):
            return "; ".join(
                repair_mojibake(str(item).strip())
                for item in value
                if item is not None and str(item).strip()
            )
        return repair_mojibake(str(value).strip())

    def save_succeeded(result) -> bool:
        return isinstance(result, dict) and result.get("edit", {}).get("result") == "Success"

    def replace_organization_property_values(wikitext: str, old_title: str, new_title: str) -> str:
        property_names = "|".join(
            r"\s*".join(re.escape(part) for part in name.split())
            for name in ORGANIZATION_PROPERTIES
        )
        pattern = re.compile(
            rf"(\|\s*(?:{property_names})\s*=\s*)([^|\n]*)",
            re.IGNORECASE,
        )

        def normalize_title(title: str) -> str:
            return re.sub(r"\s+", " ", title.replace("_", " ").strip()).casefold()

        def replace_match(match):
            value = match.group(2)
            if normalize_title(value) != normalize_title(old_title):
                return match.group(0)
            return f"{match.group(1)}{new_title}"

        return pattern.sub(replace_match, wikitext)

    def normalize_organization_page(wikitext: str, params: dict, source_url) -> str:
        """Keep one Organization template, data marker, and source entry."""
        template_lines = ["{{Organization"]
        template_lines.extend(f"|{key}={value}" for key, value in params.items())
        template_lines.append("}}")
        organization_template = "\n".join(template_lines)

        remaining = wikitext or ""
        while True:
            template = find_template_block(remaining, "Organization")
            if not template:
                break
            _, start, end = template
            remaining = remaining[:start] + remaining[end:]

        remaining = re.sub(
            r"\{\{\s*organization_data\s*\}\}",
            "",
            remaining,
            flags=re.IGNORECASE,
        )
        remaining = re.sub(
            r"(?ims)^\s*==\s*Source List\s*==\s*.*?(?=^\s*==|\Z)",
            "",
            remaining,
        ).strip()

        parts = [organization_template, "{{organization_data}}"]
        if usable_value(source_url):
            parts.extend(["== Source List ==", format_value(source_url)])
        if remaining:
            parts.append(remaining)
        return "\n\n".join(parts)

    try:
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        ordered_property_dict = OrderedDict(
            sorted(property_dict.items(), key=lambda item: str(item[0]).casefold())
        )
        if max_organizations is not None:
            if max_organizations < 0:
                raise ValueError("max_organizations must be non-negative or None")
            ordered_property_dict = OrderedDict(
                list(ordered_property_dict.items())[:max_organizations]
            )
            logger.info(
                "Limiting organization processing to %s alphabetically selected entries",
                max_organizations,
            )
        total_organizations = len(ordered_property_dict)
        processed_organizations = _load_processed_organization_titles()

        # Gather each organization's current context before submitting batches.
        organization_contexts = {}
        batch_requests = []
        for org, pages in ordered_property_dict.items():
            if org in processed_organizations or not pages or not llm_api_key or not org:
                continue
            referencing_pages = list(pages) if isinstance(pages, (list, tuple)) else [pages]
            org_page_exists = page_exists(api_url, org, session)
            wikitext = get_page_wikitext(api_url, org, session) if org_page_exists else ""
            template = find_template_block(wikitext, "Organization")
            existing = template_params(template[0]) if template else {}
            context = template[0] if template else ""
            if not context and referencing_pages:
                reference_wikitext = get_page_wikitext(api_url, referencing_pages[0], session)
                reference_template = find_template_block(reference_wikitext, "Organization")
                context = reference_template[0] if reference_template else ""

            request_id = f"organization-{len(batch_requests)}"
            prompt = build_organization_ror_details_prompt(org, context)
            batch_requests.append({
                "custom_id": request_id,
                "body": {
                    "model": "openai/gpt-6-luna",
                    "input": prompt,
                    "temperature": 0.1,
                    "max_output_tokens": 2000,
                    "tools": [{
                        "type": "web_search",
                        "search_context_size": "medium",
                    }],
                },
            })
            organization_contexts[org] = {
                "request_id": request_id,
                "referencing_pages": referencing_pages,
                "org_page_exists": org_page_exists,
                "wikitext": wikitext,
                "template": template,
                "existing": existing,
            }

        def process_organization(org, pages, index, batch_text_by_id):
            logger.info(
                "Processing organization %s/%s: %s and pages %s",
                index,
                total_organizations,
                org,
                pages,
            )
            if org in processed_organizations:
                logger.info("Skipping organization already in LLM response log: %s", org)
                return
            if not pages:
                return
            org_context = organization_contexts.get(org)
            if not org_context:
                logger.warning("Skipping organization without a prepared batch request: %s", org)
                return
            referencing_pages = org_context["referencing_pages"]
            org_page_exists = org_context["org_page_exists"]
            wikitext = org_context["wikitext"]
            logger.debug(f"Wikitext: {wikitext}")
            template = org_context["template"]
            existing = org_context["existing"]
            llm_output = batch_text_by_id.get(org_context["request_id"])
            logger.debug("LLM output for %s: %s", org, llm_output)
            org_data = extract_json_object_from_llm(llm_output) if llm_output else None
            if llm_output:
                process_organization_llm_response(
                    old_title=org,
                    parsed_fields=org_data,
                    reference_pages=referencing_pages,
                )
                processed_organizations.add(org)
            if not isinstance(org_data, dict):
                logger.warning("No valid ROR details returned for %s", org)
                return

            if org_data.get("confidence") < 0.75:
                return

            # Map the ROR response schema to the parameter names used by Organization.
            field_sources = {
                "Title": "full_title",
                "Acronym": "acronym",
                "Type": "organization_type",
                "City": "city",
                "State": "state",
                "Country": "country",
                "Aliases": "aliases",
            }
            organization_params = {}
            for template_field, source_field in field_sources.items():
                ror_value = org_data.get(source_field)
                if usable_value(ror_value):
                    organization_params[template_field] = format_value(ror_value)
                elif usable_value(existing.get(template_field.casefold())):
                    organization_params[template_field] = format_value(existing[template_field.casefold()])

            if not organization_params:
                logger.info("No organization fields to update for %s", org)
                return

            full_title = org_data.get("full_title")
            if not usable_value(full_title):
                logger.info("No ROR full title returned for %s; keeping existing page references", org)
                return
            full_title = format_value(full_title)

            if template:
                updated_wikitext, _, _ = set_multiple_params_in_template(
                    wikitext, organization_params, "Organization", update_params=True
                )
            else:
                template_lines = ["{{Organization"]
                template_lines.extend(f"|{key}={value}" for key, value in organization_params.items())
                template_lines.append("}}")
                updated_wikitext = wikitext.rstrip() + "\n\n" + "\n".join(template_lines)

            has_event_content = bool(
                find_template_block(wikitext, "Event")
                or find_template_block(wikitext, "Event series")
            )

            if has_event_content and full_title != org:
                organization_lines = ["{{Organization"]
                organization_lines.extend(
                    f"|{key}={value}" for key, value in organization_params.items()
                )
                organization_lines.append("}}")
                updated_wikitext = "\n".join(organization_lines)

            source_url = org_data.get("source_url")
            updated_wikitext = normalize_organization_page(
                updated_wikitext, organization_params, source_url
            )

            if updated_wikitext == wikitext and full_title == org:
                logger.info("Organization template unchanged for %s", org)
                return

            summary = f"Updated Organization details for {org} from ROR"
            destination_exists = page_exists(api_url, full_title, session)
            if org_page_exists:
                destination_wikitext = (
                    get_page_wikitext(api_url, full_title, session)
                    if destination_exists and full_title != org
                    else ""
                )
                if destination_wikitext:
                    updated_wikitext = normalize_organization_page(
                        destination_wikitext, organization_params, source_url
                    )

                target_title = full_title
                if dry_run:
                    logger.info("DRY RUN: would update organization page %s", target_title)
                    return
                should_delete_old_page = (
                    full_title != org
                    and updated_wikitext != wikitext
                    and not has_event_content
                )
                if has_event_content:
                    logger.info(
                        "Keeping organization page %s because it contains an Event or Event series template",
                        org,
                    )
                elif should_delete_old_page:
                    delete_result = delete_page(api_url, org, csrf_token, session)
                    if delete_result.get("error") or "delete" not in delete_result:
                        logger.error("Could not delete organization page %s: %s", org, delete_result)
                        return
                if destination_exists or full_title == org:
                    result = edit_page(api_url, target_title, updated_wikitext, csrf_token, session, summary, dry_run)
                else:
                    result = create_page(api_url, target_title, updated_wikitext, csrf_token, session, summary, dry_run)
            elif destination_exists:
                target_title = full_title
                destination_wikitext = get_page_wikitext(api_url, target_title, session)
                if destination_wikitext:
                    updated_wikitext = normalize_organization_page(
                        destination_wikitext, organization_params, source_url
                    )
                result = edit_page(api_url, target_title, updated_wikitext, csrf_token, session, summary, dry_run)
            else:
                target_title = full_title
                result = create_page(api_url, target_title, updated_wikitext, csrf_token, session, summary, dry_run)
            if result.get("error"):
                logger.error("Save failed for %s: %s", target_title, result["error"].get("code", result["error"]))
                return
            if not save_succeeded(result):
                logger.info("Organization page save was not confirmed for %s", target_title)
                return

            logger.info("Created or updated Organization page at %s", target_title)
            for reference_page in dict.fromkeys(referencing_pages):
                if reference_page in {org, target_title}:
                    continue
                reference_wikitext = get_page_wikitext(api_url, reference_page, session)
                replaced_wikitext = replace_organization_property_values(reference_wikitext, org, full_title)
                if replaced_wikitext == reference_wikitext:
                    continue
                reference_result = edit_page(
                    api_url,
                    reference_page,
                    replaced_wikitext,
                    csrf_token,
                    session,
                    f"Updated organization property values from {org} to {full_title}",
                    dry_run,
                )
                if reference_result.get("error"):
                    logger.error(
                        "Failed to replace organization name on %s: %s",
                        reference_page,
                        reference_result["error"].get("code", reference_result["error"]),
                    )
                else:
                    logger.info("Replaced organization name on %s", reference_page)

        if batch_requests:
            total_batches = (len(batch_requests) + batch_size - 1) // batch_size
            request_id_to_org = {
                context["request_id"]: org
                for org, context in organization_contexts.items()
            }
            organization_indexes = {
                org: index
                for index, org in enumerate(ordered_property_dict, start=1)
            }
            for batch_index, start in enumerate(range(0, len(batch_requests), batch_size), start=1):
                batch_requests_chunk = batch_requests[start:start + batch_size]
                logger.info(
                    "Submitting organization batch %s/%s with %s requests",
                    batch_index,
                    total_batches,
                    len(batch_requests_chunk),
                )
                batch_id = submit_openrouter_batch(
                    llm_api_key,
                    batch_requests_chunk,
                    "openai/gpt-6-luna",
                )
                batch = wait_for_openrouter_batch(llm_api_key, batch_id)
                batch_text_by_id = {}
                for result in batch.get("results", []):
                    if not isinstance(result, dict) or not result.get("custom_id"):
                        logger.warning("Skipping OpenRouter batch result without a custom_id: %s", result)
                        continue
                    response_body = (result.get("response") or {}).get("body")
                    if response_body is None:
                        response_body = result.get("body")
                    if isinstance(response_body, dict):
                        batch_text_by_id[result["custom_id"]] = extract_text_from_response_2(response_body)
                    else:
                        logger.warning(
                            "OpenRouter batch request %s had no response body: %s",
                            result["custom_id"],
                            result,
                        )

                # Apply this batch's organization and reference page edits before
                # submitting the next batch.
                for request in batch_requests_chunk:
                    org = request_id_to_org.get(request["custom_id"])
                    if org is not None:
                        process_organization(
                            org,
                            ordered_property_dict[org],
                            organization_indexes[org],
                            batch_text_by_id,
                        )
    except Exception as e:
        logger.error("Failed to update organization property values: %s", e)


def update_organizations_from_llm_responses(
    api_url: str,
    session,
    csrf_token: str,
    dry_run: bool,
    logger,
    response_path: str = ORGANIZATION_LLM_RESPONSES_PATH,
):
    """Apply saved, high-confidence organization results to organization and reference pages."""

    def usable_value(value):
        return value is not None and value != "" and value != []

    def repair_mojibake(value):
        """Repair UTF-8 text that was mistakenly decoded as Latin-1 or Windows-1252."""
        def corruption_score(text):
            markers = sum(text.count(marker) for marker in ("Ã", "Â", "â", "ðŸ"))
            c1_controls = sum(1 for char in text if 0x80 <= ord(char) <= 0x9F)
            return markers + c1_controls

        repaired = value
        for _ in range(2):
            if not corruption_score(repaired):
                break
            candidates = []
            for encoding in ("latin-1", "cp1252"):
                try:
                    candidates.append(repaired.encode(encoding).decode("utf-8"))
                except (UnicodeEncodeError, UnicodeDecodeError):
                    continue
            improved_candidates = [
                candidate for candidate in candidates
                if corruption_score(candidate) < corruption_score(repaired)
            ]
            if not improved_candidates:
                break
            repaired = min(improved_candidates, key=corruption_score)
        return repaired

    def format_value(value):
        if isinstance(value, (list, tuple)):
            return "; ".join(
                repair_mojibake(str(item).strip())
                for item in value
                if item is not None and str(item).strip()
            )
        return repair_mojibake(str(value).strip())

    def save_succeeded(result):
        return isinstance(result, dict) and result.get("edit", {}).get("result") == "Success"

    def template_params(template_text):
        params = {}
        for line in template_text.splitlines():
            match = re.match(r"\s*\|\s*([^=]+?)\s*=\s*(.*?)\s*$", line)
            if match:
                params[match.group(1).strip().casefold()] = match.group(2).strip()
        return params

    def normalize_organization_page(wikitext, params, source_url):
        template_lines = ["{{Organization"]
        template_lines.extend(f"|{key}={value}" for key, value in params.items())
        template_lines.append("}}")
        remaining = wikitext or ""
        while True:
            template = find_template_block(remaining, "Organization")
            if not template:
                break
            _, start, end = template
            remaining = remaining[:start] + remaining[end:]
        remaining = re.sub(r"\{\{\s*organization_data\s*\}\}", "", remaining, flags=re.IGNORECASE)
        remaining = re.sub(
            r"(?ims)^\s*==\s*Source List\s*==\s*.*?(?=^\s*==|\Z)",
            "",
            remaining,
        ).strip()
        parts = ["\n".join(template_lines), "{{organization_data}}"]
        if usable_value(source_url):
            parts.extend(["== Source List ==", format_value(source_url)])
        if remaining:
            parts.append(remaining)
        return "\n\n".join(parts)

    def replace_organization_property_values(wikitext, old_title, new_title):
        property_names = "|".join(
            r"\s*".join(re.escape(part) for part in name.split())
            for name in ORGANIZATION_PROPERTIES
        )
        pattern = re.compile(rf"(\|\s*(?:{property_names})\s*=\s*)([^|\n]*)", re.IGNORECASE)

        def normalize_title(title):
            return re.sub(r"\s+", " ", title.replace("_", " ").strip()).casefold()

        def replace_match(match):
            if normalize_title(match.group(2)) == normalize_title(old_title):
                return f"{match.group(1)}{new_title}"
            return match.group(0)

        return pattern.sub(replace_match, wikitext)

    try:
        with open(response_path, "r", encoding="utf-8") as response_file:
            records = json.load(response_file)
        if not isinstance(records, dict) or not isinstance(records.get("organizations"), list):
            raise ValueError(f"Invalid organization response log structure: {response_path}")

        updated = 0
        skipped = 0
        failed = 0
        field_sources = {
            "Title": "full_title",
            "Acronym": "acronym",
            "Type": "organization_type",
            "City": "city",
            "State": "state",
            "Country": "country",
            "Aliases": "aliases",
        }

        for record in records["organizations"]:
            if not isinstance(record, dict):
                skipped += 1
                continue
            old_title = record.get("old_title")
            org_data = record.get("llm_fields")
            confidence = org_data.get("confidence") if isinstance(org_data, dict) else None
            if not isinstance(old_title, str) or not isinstance(org_data, dict):
                logger.warning("Skipping invalid organization response record: %s", record)
                skipped += 1
                continue
            if not isinstance(confidence, (int, float)) or confidence < 0.75:
                logger.info("Skipping %s because confidence is below 0.75 or missing", old_title)
                skipped += 1
                continue

            try:
                referencing_pages = record.get("reference_pages", [])
                if isinstance(referencing_pages, str):
                    referencing_pages = [referencing_pages]
                elif not isinstance(referencing_pages, (list, tuple)):
                    referencing_pages = []
                referencing_pages = list(dict.fromkeys(
                    page for page in referencing_pages if isinstance(page, str) and page
                ))

                org_page_exists = page_exists(api_url, old_title, session)
                wikitext = get_page_wikitext(api_url, old_title, session) if org_page_exists else ""
                template = find_template_block(wikitext, "Organization")
                existing = template_params(template[0]) if template else {}
                organization_params = {}
                for template_field, source_field in field_sources.items():
                    value = org_data.get(source_field)
                    if usable_value(value):
                        organization_params[template_field] = format_value(value)
                    elif usable_value(existing.get(template_field.casefold())):
                        organization_params[template_field] = existing[template_field.casefold()]

                full_title = org_data.get("full_title")
                if not organization_params or not usable_value(full_title):
                    logger.warning("Skipping %s because the response has no usable organization fields/title", old_title)
                    skipped += 1
                    continue
                full_title = format_value(full_title)
                if template:
                    updated_wikitext, _, _ = set_multiple_params_in_template(
                        wikitext, organization_params, "Organization", update_params=True
                    )
                else:
                    template_lines = ["{{Organization"]
                    template_lines.extend(f"|{key}={value}" for key, value in organization_params.items())
                    template_lines.append("}}")
                    updated_wikitext = wikitext.rstrip() + "\n\n" + "\n".join(template_lines)

                has_event_content = bool(
                    find_template_block(wikitext, "Event")
                    or find_template_block(wikitext, "Event series")
                )
                if has_event_content and full_title != old_title:
                    organization_lines = ["{{Organization"]
                    organization_lines.extend(f"|{key}={value}" for key, value in organization_params.items())
                    organization_lines.append("}}")
                    updated_wikitext = "\n".join(organization_lines)
                updated_wikitext = normalize_organization_page(
                    updated_wikitext, organization_params, org_data.get("source_url")
                )

                destination_exists = page_exists(api_url, full_title, session)
                summary = f"Updated Organization details for {old_title} from ROR"
                if org_page_exists:
                    destination_wikitext = (
                        get_page_wikitext(api_url, full_title, session)
                        if destination_exists and full_title != old_title
                        else ""
                    )
                    if destination_wikitext:
                        updated_wikitext = normalize_organization_page(
                            destination_wikitext, organization_params, org_data.get("source_url")
                        )
                    target_title = full_title
                    if dry_run:
                        logger.info("DRY RUN: would update organization page %s", target_title)
                        skipped += 1
                        continue
                    should_delete_old_page = (
                        full_title != old_title and updated_wikitext != wikitext and not has_event_content
                    )
                    if has_event_content and full_title != old_title:
                        logger.info(
                            "Keeping organization page %s because it contains an Event or Event series template",
                            old_title,
                        )
                    elif should_delete_old_page:
                        delete_result = delete_page(api_url, old_title, csrf_token, session)
                        if delete_result.get("error") or "delete" not in delete_result:
                            logger.error("Could not delete organization page %s: %s", old_title, delete_result)
                            failed += 1
                            continue
                    if destination_exists or full_title == old_title:
                        result = edit_page(api_url, target_title, updated_wikitext, csrf_token, session, summary, dry_run)
                    else:
                        result = create_page(api_url, target_title, updated_wikitext, csrf_token, session, summary, dry_run)
                elif destination_exists:
                    target_title = full_title
                    destination_wikitext = get_page_wikitext(api_url, target_title, session)
                    if destination_wikitext:
                        updated_wikitext = normalize_organization_page(
                            destination_wikitext, organization_params, org_data.get("source_url")
                        )
                    result = edit_page(api_url, target_title, updated_wikitext, csrf_token, session, summary, dry_run)
                else:
                    target_title = full_title
                    result = create_page(api_url, target_title, updated_wikitext, csrf_token, session, summary, dry_run)

                if result.get("error") or not save_succeeded(result):
                    logger.error("Organization page save failed or was not confirmed for %s: %s", target_title, result)
                    failed += 1
                    continue
                logger.info("Created or updated Organization page at %s", target_title)

                for reference_page in referencing_pages:
                    if reference_page in {old_title, target_title}:
                        continue
                    reference_wikitext = get_page_wikitext(api_url, reference_page, session)
                    replaced_wikitext = replace_organization_property_values(
                        reference_wikitext, old_title, full_title
                    )
                    if replaced_wikitext == reference_wikitext:
                        continue
                    reference_result = edit_page(
                        api_url,
                        reference_page,
                        replaced_wikitext,
                        csrf_token,
                        session,
                        f"Updated organization property values from {old_title} to {full_title}",
                        dry_run,
                    )
                    if reference_result.get("error"):
                        logger.error(
                            "Failed to replace organization name on %s: %s",
                            reference_page,
                            reference_result["error"].get("code", reference_result["error"]),
                        )
                    else:
                        logger.info("Replaced organization name on %s", reference_page)
                updated += 1
            except Exception as error:
                failed += 1
                logger.exception("Failed to apply saved organization response for %s: %s", old_title, error)

        return {"updated": updated, "skipped": skipped, "failed": failed}
    except Exception as error:
        logger.exception("Failed to load or apply organization LLM responses from %s: %s", response_path, error)
        return {"updated": 0, "skipped": 0, "failed": 1}
                    

@task(name="preprocessing-openresearch-properties", description="preprocessing OpenResearch property pages using core data details")
def preprocessing_openresearch_properties(
    api_url: str,
    username: str,
    password: str,
    core_all_details_path: str,
    template_name: str = "property",
    llm_api_key: Optional[str] = None,
    dry_run: bool = True,
):

    logger = get_run_logger()
    logger.setLevel(PREFECT_LOGGING_LEVEL)
    csrf_token, session = login_and_get_csrf(api_url, username, password)

    """
    for property_name, template_markers in PROPERTY_TEMPLATES.items():
        members = get_property_members(api_url, session, property_name, printouts=[property_name])
        logger.info("Fetched %s pages for property %s; sample: %s", len(members), property_name, members[:10])
        fix_property_wikitext(
            api_url,
            property_name,
            members,
            session,
            csrf_token,
            llm_api_key,
            dry_run,
            logger,
            template_markers=template_markers,
        )
    """

    # fix category hierarchy wikitext based on openalex_fields_hierarchy.json
    """
    taxonomy_data_path = os.environ.get("TAXONOMY_DATA_PATH", "./data/taxonomies/openalex/")
    parent_map_file = os.path.join(taxonomy_data_path, "openalex/openalex_fields_parent_map.json")
    # read the parent_map_file
    with open(parent_map_file, 'r') as f:
        parent_map = json.load(f)
        logger.info("Loaded parent_map from %s; sample: %s", parent_map_file, list(parent_map.items())[:10])
    for property_name, template_markers in PROPERTY_TEMPLATES.items():
        if property_name == "Field":
            members = get_property_members(api_url, session, property_name, printouts=[property_name])
            logger.info("Fetched %s pages for property %s; sample: %s", len(members), property_name, members[:10])
            fix_category_fields_hierarchy_wikitext(api_url, property_name, hierarchy=parent_map, members=members, session=session, csrf_token=csrf_token, 
                                                   llm_api_key=llm_api_key, dry_run=dry_run, 
                                                   logger=logger, template_markers=template_markers)
    """
    """
    for property_name, template_markers in PROPERTY_TEMPLATES.items():
            members = get_property_members(api_url, session, property_name, printouts=[property_name])
            logger.info("Fetched %s pages for property %s; sample: %s", len(members), property_name, members[:10])
            clean_property_wikitext(
                api_url,
                property_name,
                members,
                session,
                csrf_token,
                llm_api_key,
                dry_run,
                logger,
                template_markers=[marker for markers in PROPERTY_TEMPLATES.values() for marker in markers[0:-2]],
            )"""


    # fix organization using llm
    organization_properties = ORGANIZATION_PROPERTIES

    property_dict = {}
    for property_name in organization_properties:
        members = get_property_members(
            api_url, session, property_name, printouts=[property_name]
        )
        logger.info(
            "Fetched %s pages for property %s; sample: %s",
            len(members),
            property_name,
            members[:10],
        )

        # Map each property value to the page titles that contain it.
        for page in members:
            title = page.get("title", "unknown")
            raw_values = page.get("printouts", {}).get(property_name, [])
            values = _normalize_property_values(raw_values)

            if values:
                logger.debug("Values: %s", values)
                for value in values:
                    property_dict.setdefault(value, []).append(title)
            else:
                logger.warning(
                    "No values found for property %s on page %s",
                    property_name,
                    title,
                )
    logger.info("Property dictionary contains %s values", len(property_dict))
    logger.info("Property dictionary samples: %s", list(property_dict.items())[:10])    
    fix_property_values_using_llm(api_url,
                property_dict,
                session,
                csrf_token,
                llm_api_key,
                dry_run,
                logger,
                )

    """
    update_organizations_from_llm_responses(
    api_url,
    session,
    csrf_token,
    dry_run,
    logger
)"""
            
    return True
