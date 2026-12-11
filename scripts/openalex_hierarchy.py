import json
import requests
import json
from typing import Any, Dict, List

ROOT = "Science"
BASE_URL = "https://api.openalex.org/fields"


def fetch_all_fields():
    """Fetch every field, following pagination (default page size is only 25)."""
    fields, page = [], 1
    while True:
        resp = requests.get(
            BASE_URL, params={"per-page": 200, "page": page}, timeout=30
        )
        resp.raise_for_status()
        data = resp.json()

        results = data["results"]
        if not results:
            break
        fields.extend(results)

        if len(fields) >= data["meta"]["count"]:
            break
        page += 1
    return fields


def build_hierarchy(fields):
    """Group fields under their domain and attach subfield names."""
    domains = {}
    for f in fields:
        domain_name = f["domain"]["display_name"]
        domains.setdefault(domain_name, []).append(
            {
                "field": f["display_name"],
                "subfields": sorted(s["display_name"] for s in f["subfields"]),
            }
        )

    return [
        {"domain": name, "fields": sorted(items, key=lambda x: x["field"])}
        for name, items in sorted(domains.items())
    ]

def build_parent_map(fields: List[Dict[str, Any]], root: str = ROOT) -> Dict[str, str]:
    """Map every domain, field and subfield name to its immediate parent."""
    parent: Dict[str, str] = {}

    def add(child: str, par: str) -> None:
        if child in parent and parent[child] != par:
            print(f"Warning: '{child}' already maps to '{parent[child]}', "
                  f"ignoring '{par}'")
            return
        parent[child] = par

    # Domains first, so they win if a name is reused further down
    for f in fields:
        add(f["domain"]["display_name"], root)

    for f in fields:
        add(f["display_name"], f["domain"]["display_name"])
        for s in f["subfields"]:
            add(s["display_name"], f["display_name"])

    return parent

def main():
    fields = fetch_all_fields()
    hierarchy = build_hierarchy(fields)

    # Save hierarchy to JSON file and its relative path is 
    # ../data/taxonomy/openalex_fields_hierarchy.json
    OUTPUT_FILE = "./data/taxonomy/openalex_fields_hierarchy.json"
    with open(OUTPUT_FILE, "w", encoding="utf-8") as fh:
        json.dump(hierarchy, fh, indent=2, ensure_ascii=False)

    n_sub = sum(len(f["subfields"]) for d in hierarchy for f in d["fields"])
    print(
        f"Saved {len(hierarchy)} domains, {len(fields)} fields, "
        f"{n_sub} subfields -> {OUTPUT_FILE}"
    )

    parent_map = build_parent_map(fields)

    PARENT_MAP_FILE = "./data/taxonomy/openalex_parent_map.json"
    with open(PARENT_MAP_FILE, "w", encoding="utf-8") as fh:
        json.dump(parent_map, fh, indent=2, ensure_ascii=False)
    print(f"{len(parent_map)} entries saved")

if __name__ == "__main__":
    main()