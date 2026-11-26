import re
from time import time
from prefect import flow, get_run_logger
from tasks.mw_auth import login_and_get_csrf
from tasks.mw_api import (
    get_page_wikitext,
    create_page,
    edit_page,
    delete_page,
    page_exists,
)

from tasks.mw_helper import (
    find_template_block,
    set_multiple_params_in_template
)

from tasks.llm import call_openrouter_with_prompt
from typing import List, Dict, Optional
import os
import pandas as pd
import numpy as np
import re
from datetime import datetime
from time import sleep

def build_person_prompt(
    text: str,
) -> str:

  prompt = f"""You are an information-extraction agent. Find all persons (e.g. general chairs, program chairs, workshop chairs, organizing committee members, steering committee members, program committee members, speakers) mentioned in the given event text and extract their details (First name, Last name, Field, Type, Affiliation) with best-known values to fill keys of the person template.

Input text:: {text}

Output requirements::
  1. Produce one filled template per person exactly in wiki key format, each starting with two opening curly braces "{{{{Person" and ending with two closing curly braces "}}}}", one template after another.
  2. Include every person only once, even if the person is listed with several roles.
  3. Include only persons with a recognizable name, not organizations, groups or committees.
  4. Do not include any keys with unknown or missing values in the output.
  5. Do not include any other text, explanation, or commentary.

  Formatting rules:
  - Each template line must be of the form: |Key=Value
  - First name must be the given name(s) of the person including middle names or initials, e.g. Ali R.
  - Last name must be the family name of the person, e.g. Hurson
  - Field must be the Field value of the event in the given text, identical for every person and separated by semicolons. If the text has no Field value, use the primary scientific fields of the event. e.g. Data management and data science; Machine learning; Artificial intelligence
  - Type must be the occupation or academic position of the person, e.g. Professor, Assistant Professor, PhD Student, Student, Researcher, PostDoc, Senior Researcher. Include it only if the text states it.
  - Affiliation must be the organisation name followed by its location (country as given in the text), separated by a space and with no comma anywhere in the value, e.g. Universität Leipzig Germany
  - Remove commas inside organisation names as well, e.g. University of California Irvine USA

  Example output::
{{{{Person
|First name=Leonard
|Last name=Barolli
|Field=Computer Networking
|Affiliation=Fukuoka Institute of Technology Japan
}}}}

  Produce only the templates.
"""
  return prompt


def parse_person_output(
    llm_output: str,
) -> list[dict[str, str]]:

  persons = []
  for block in re.findall(r"\{\{\s*Person\b(.*?)\}\}", llm_output, flags=re.DOTALL | re.IGNORECASE):
    person = {}
    # every template line starts with "|", so split the block at line-leading pipes
    for chunk in re.split(r"^\s*\|", block, flags=re.MULTILINE)[1:]:
      key, separator, value = chunk.partition("=")
      key, value = key.strip(), value.strip()
      if separator and key and value:
        person[key] = value
    if "First name" in person or "Last name" in person:
      persons.append(person)
  return persons


def create_person_from_event_wikitext_using_llm(api_url: str, page_titles: List[str], session, csrf_token: str, llm_api_key: Optional[str], dry_run: bool, logger):
    for idx, page_title in enumerate(page_titles):  # limit to first 10 for testing
        logger.info(f"Processing page {idx}:{page_title}")
        # fix duplicates and clean template using LLM if needed
        try:
            # Event
            event_wikitext = get_page_wikitext(api_url, page_title, session)
            event_wikitext_org = event_wikitext
            logger.debug(f"""Event Page {page_title}: event_wikitext: {event_wikitext}""")
            
            # use LLM to fix separate the fields using semicolons
            if llm_api_key and event_wikitext:
                prompt = build_person_prompt(event_wikitext)
                llm_output = call_openrouter_with_prompt(llm_api_key, prompt)
                llm_output = parse_person_output(llm_output) if llm_output else []
                logger.debug(f"LLM output for {page_title}: {llm_output}")
                
                # Update the person templates in the person wikitext with the extracted persons if the person page exists
                # otherwise create a new person page and then update the person wikitext
                for person in llm_output:
                    first_name = person.get("First name")
                    last_name = person.get("Last name")
                    field = person.get("Field")
                    type_ = person.get("Type")
                    affiliation = person.get("Affiliation")
                    if first_name and last_name:
                        person_page_title = f"{first_name} {last_name}"
                        if not page_exists(api_url, person_page_title, session):
                            # create a new person page with the extracted details
                            logger.info(f"Creating new Person page for {first_name} {last_name}")
                            person_wikitext = f"{{{{Person\n|First name={first_name}\n|Last name={last_name}\n"
                            if field:
                                person_wikitext += f"|Field={field}\n"
                            if type_:
                                person_wikitext += f"|Type={type_}\n"
                            if affiliation:
                                person_wikitext += f"|Affiliation={affiliation}\n"
                            person_wikitext += "}}"
                            summary = f"Creating new Person page for {first_name} {last_name}"
                            res = create_page(api_url, person_page_title, person_wikitext, csrf_token, session, summary, dry_run)
                            if res.get('error'):
                                logger.error("Create result for page_title %s: result: %s", person_page_title, res['error']['code'])
                            else:
                                logger.info(f"Successfully created Person page for {first_name} {last_name}")
                        elif find_template_block(get_page_wikitext(api_url, person_page_title, session), "Person"):
                            # if Person template found in the person page, update the existing person page with the extracted details if they are missing
                            logger.info(f"Person page already exists for {first_name} {last_name}")
                            # update the existing person page with the extracted details if they are missing
                            existing_person_wikitext = get_page_wikitext(api_url, person_page_title, session)
                            person_wikitext, changed, old_tpl = set_multiple_params_in_template(existing_person_wikitext,
                                                                                                {
                                                                                                    "First name": first_name,
                                                                                                    "Last name": last_name,
                                                                                                    "Field": field,
                                                                                                    "Type": type_,
                                                                                                    "Affiliation": affiliation
                                                                                                },
                                                                                                "Person", False)
                            summary = f"Cleaned {page_title} with new field {field}"
                            if person_wikitext != existing_person_wikitext:
                                res = edit_page(api_url, page_title, person_wikitext, csrf_token, session, summary, dry_run)
                                if res.get('error'):
                                    logger.error("Edit result for page_title %s: result: %s", page_title, res['error']['code'])
                                else:
                                    logger.info(f"successfully edit result for page_title: {page_title}")
                        else:
                            logger.info(f"Person page exists but no Person template found for {first_name} {last_name}")
                            existing_person_wikitext = get_page_wikitext(api_url, person_page_title, session)
                            # create person template and add it to the existing person page
                            person_wikitext = f"{{{{Person\n|First name={first_name}\n|Last name={last_name}\n"
                            if field:
                                person_wikitext += f"|Field={field}\n"
                            if type_:
                                person_wikitext += f"|Type={type_}\n"
                            if affiliation:
                                person_wikitext += f"|Affiliation={affiliation}\n"
                            person_wikitext += "}}"
                            summary = f"Adding Person template to existing page for {first_name} {last_name}"
                            new_person_wikitext = person_wikitext + "\n" + existing_person_wikitext
                            res = edit_page(api_url, person_page_title, new_person_wikitext, csrf_token, session, summary, dry_run)
                            if res.get('error'):
                                logger.error("Edit result for page_title %s: result: %s", person_page_title, res['error']['code'])
                            else:
                                logger.info(f"successfully edit result for page_title: {person_page_title}")                                                                                                
        except Exception as e:
            logger.error("Get Person Wikitext Exception for %s: %s", page_title, e)
            continue

