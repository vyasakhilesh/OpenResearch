import re
from time import time
from prefect import flow, get_run_logger
from tasks.mw_auth import login_and_get_csrf
from tasks.mw_api import (
    get_event_members,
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
from tasks.utils import title_case_preserve_acronyms

from tasks.llm import call_openrouter_with_prompt
from prefect import task
from typing import List, Dict, Optional
import os
import pandas as pd
import numpy as np
import re
from datetime import datetime
from time import sleep

PREFECT_LOGGING_LEVEL = os.environ.get("PREFECT_LOGGING_LEVEL", "INFO")
# PREFECT_LOGGING_LEVEL = os.environ.get("PREFECT_LOGGING_LEVEL", "DEBUG")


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
  - Affiliation must be the valid organisation name followed by its location (country as given in the text), separated by a space and with no comma anywhere in the value, e.g. Universität Leipzig Germany
  - Remove commas inside organisation names as well, e.g. University of California Irvine USA
  - Ignore the Affiliation if organisation name if only a city, state or country, e.g. "Germany", "Lower Saxony" or "Berlin Germany" or "USA" or "New York USA".

  Example output::
{{Person
|First name=Leonard
|Last name=Barolli
|Type=Professor
|Field=Computer Networking; Wireless Sensor Networks; Mobile Computing
|Affiliation=Fukuoka Institute of Technology Japan
}}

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
    if "First name" in person and "Last name" in person:
      persons.append(person)
  return persons


def create_person_from_event_wikitext_using_llm(api_url: str, page_titles: List[str], session, csrf_token: str, llm_api_key: Optional[str], dry_run: bool, logger):
    for idx, page_title in enumerate(page_titles):  # limit to first 10 for testing
        logger.info(f"Processing page {idx}:{page_title}")
        # fix duplicates and clean template using LLM if needed
        try:
            # Event
            event_wikitext = get_page_wikitext(api_url, page_title, session)
            logger.debug(f"""Event Page {page_title}: event_wikitext: {event_wikitext}""")
            
            # filter list if any person might be present in the event wikitext
            if not re.search(r"\b(has program chair|has general chair|has committee chair|has keynote speaker|has workshop chair|has OC member|has PC member|has local chair)\b", 
                             event_wikitext, flags=re.IGNORECASE):
                logger.info(f"No person-related keywords found in {page_title}, skipping LLM processing.")
                continue
            else:
                logger.info(f"Person-related keywords found in {page_title}, proceeding with LLM processing.")
                # Only take the lines that contain person-related keywords for LLM processing
                event_wikitext = "\n".join([line for line in event_wikitext.split("\n") if re.search(r"\b(has program chair|has general chair|has committee chair|has keynote speaker|has workshop chair|has OC member|has PC member|has local chair)\b", line, flags=re.IGNORECASE)])
            
            # use LLM to fix separate the fields using semicolons
            if llm_api_key and event_wikitext:
                prompt = build_person_prompt(event_wikitext)
                # max_output_tokens lenght is based on expected number of persons in the prompt or prompt length, here we set it to 1000 for safety
                # calculate max_output_tokens based on the number of persons expected in the event_wikitext
                num_persons = len(re.findall(r"\b(has program chair|has general chair|has committee chair|has keynote speaker|has workshop chair|has OC member|has PC member|has local chair)\b", event_wikitext, flags=re.IGNORECASE))
                max_output_tokens = min(200 + num_persons * 100, 4000)  # 200 tokens for prompt, 100 tokens per person, max 4000 tokens
                llm_output = call_openrouter_with_prompt(llm_api_key, prompt, "openai/gpt-6-luna", max_output_tokens)
                llm_output = parse_person_output(llm_output) if llm_output else []
                logger.debug(f"LLM output for {page_title}: {llm_output}")
                # Update the person templates in the person wikitext with the extracted persons if the person page exists
                # otherwise create a new person page and then update the person wikitext
                for person in llm_output:
                    first_name = person.get("First name").title() if person.get("First name") else ""
                    last_name = person.get("Last name").title() if person.get("Last name") else ""
                    field = title_case_preserve_acronyms(person.get("Field")) if person.get("Field") else ""
                    type = person.get("Type").title() if person.get("Type") else ""
                    affiliation = title_case_preserve_acronyms(person.get("Affiliation")) if person.get("Affiliation") else ""
                    person_wikitext = f"{{{{Person\n|First name={first_name}\n|Last name={last_name}\n"
                    if field:
                        person_wikitext += f"|Field={field}\n"
                    if type:
                        person_wikitext += f"|Type={type}\n"
                    if affiliation:
                        person_wikitext += f"|Affiliation={affiliation}\n"
                    person_wikitext += "}}"                       
                    logger.info(f"Extracted person from {page_title}: {first_name} {last_name}, Field: {field}, Type: {type}, Affiliation: {affiliation}")
                    if first_name and last_name:
                        person_page_title = f"{first_name} {last_name}"
                        if not page_exists(api_url, person_page_title, session):
                            # create a new person page with the extracted details
                            logger.info(f"Creating new Person page for {first_name} {last_name}")
                            person_wikitext = person_wikitext + "\n" + "{{person_data}}"
                            logger.debug(f"Person wikitext for {person_page_title}: {person_wikitext}")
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
                            # update only key which values are not None or empty
                            update_fields = {k: v for k, v in person.items() if v is not None and v != ""}        
                            person_wikitext, changed, old_tpl = set_multiple_params_in_template(existing_person_wikitext, update_fields, "Person", False)
                            if "{{person_data}}" not in person_wikitext:
                                person_wikitext = person_wikitext + "\n" + "{{person_data}}"
                            logger.debug(f"Updated Person wikitext for {person_page_title}: {person_wikitext}, changed: {changed}, old_tpl: {old_tpl}")
                            summary = f"Updating Person template for {first_name} {last_name}"
                            if person_wikitext != existing_person_wikitext:
                                res = edit_page(api_url, person_page_title, person_wikitext, csrf_token, session, summary, dry_run)
                                if res.get('error'):
                                    logger.error("Edit result for person_page_title %s: result: %s", person_page_title, res['error']['code'])
                                else:
                                    logger.info(f"successfully edit result for person_page_title: {person_page_title}")
                        else:
                            logger.info(f"Person page exists but no Person template found for {first_name} {last_name}")
                            existing_person_wikitext = get_page_wikitext(api_url, person_page_title, session)
                            summary = f"Adding Person template to existing page for {first_name} {last_name}"
                            person_wikitext = person_wikitext + "\n" + existing_person_wikitext
                            if "{{person_data}}" not in person_wikitext:
                                person_wikitext = person_wikitext + "\n" + "{{person_data}}"
                            logger.debug(f"Adding Person template to existing page for {person_page_title}: {person_wikitext}")
                            if person_wikitext != existing_person_wikitext:
                                res = edit_page(api_url, person_page_title, person_wikitext, csrf_token, session, summary, dry_run)
                                if res.get('error'):
                                    logger.error("Edit result for person_page_title %s: result: %s", person_page_title, res['error']['code'])
                                else:
                                    logger.info(f"successfully edit result for person_page_title: {person_page_title}")
                            sleep(2)  # sleep for 2 seconds to avoid hitting rate limits                                                                                               
        except Exception as e:
            logger.error("Get Person Wikitext Exception for %s: %s", page_title, e)
            continue


@task(name="create-and-update-person-pages-using-llm", description="Preprocess OpenResearch events to extract person information and create/update person pages using LLM")
def preprocessing_openresearch_persons(
    api_url: str,
    username: str,
    password: str,
    core_all_details_path: str,
    template_name: str = "Person",
    llm_api_key: Optional[str] = None,
    dry_run: bool = True,
):
    
    logger = get_run_logger()
    logger.setLevel(PREFECT_LOGGING_LEVEL)
    
    # get core_all_details dataframe
    df_core_all_details = pd.read_csv(core_all_details_path)
    df_core_all_details = df_core_all_details.replace(np.nan, '', regex=True)  # Replace NaN with empty string
    csrf_token, session = login_and_get_csrf(api_url, username, password)
        
    # 1. collect pages
    page_titles = []
    # todo for template_name 
    template_name = "Event"  # Assuming the template name is "Event"
    for members in get_event_members(api_url, session, f"Category:{template_name}"):
        event_list = get_event_members(api_url, session, members)
        page_titles.extend(event_list)
    
    logger.info(f"Found {len(page_titles)} pages, e.g., {page_titles[0:50]}")
    
    # fix create person wikitext
    create_person_from_event_wikitext_using_llm(api_url, page_titles, session, csrf_token, llm_api_key, dry_run, logger)    
    
    return True
