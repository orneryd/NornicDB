"""Upsert authoritative SAGA glossary records through NornicDB's HTTP API."""

import argparse
import json
import os
from pathlib import Path
import re
import urllib.parse
import urllib.request


LIMITS = {"id": 96, "name": 96, "definition": 256, "scope": 96, "source": 192}
ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")
UPSERT = """
UNWIND $entries AS entry
MERGE (g:SagaGlossaryEntry {id: entry.id})
SET g.version = 1, g.name = entry.name, g.aliases = entry.aliases,
    g.terms = entry.terms, g.trigrams = entry.trigrams, g.definition = entry.definition,
    g.scope = entry.scope, g.source = entry.source
RETURN count(g) AS count
"""


def key(text):
    folded = text.translate(ASCII_LOWER)
    return " ".join("".join(c if c.isalpha() or c.isdecimal() else " " for c in folded).split())


def entry(row):
    if not isinstance(row, dict) or set(row) != set(LIMITS) | {"aliases"}:
        raise ValueError("each entry needs id, name, definition, scope, source and aliases")
    for field, limit in LIMITS.items():
        value = row[field]
        if not isinstance(value, str) or not value.strip() or len(value.encode()) > limit:
            raise ValueError(f"{field} must be nonempty and at most {limit} UTF-8 bytes")
        if any(c in value for c in "\r\n\0"):
            raise ValueError(f"{field} must fit on one line")
    if not re.fullmatch(r"[a-z0-9][a-z0-9_.:-]*", row["id"]):
        raise ValueError("invalid stable id")
    aliases = row["aliases"]
    if not isinstance(aliases, list) or len(aliases) > 24 or any(
        not isinstance(alias, str) or not alias.strip() or len(alias.encode()) > 96
        or any(c in alias for c in "\r\n\0") for alias in aliases
    ):
        raise ValueError("aliases must be a list of up to 24 single-line strings")
    terms = sorted({key(name) for name in [row["name"], *aliases]})
    if any(not term or len(term.encode()) > 96 or len(term.split()) > 6 for term in terms):
        raise ValueError("each normalized name or alias must contain one to six words")
    trigrams = sorted({term[i:i+3] for term in terms for i in range(len(term)-2)})
    return {**row, "terms": terms, "trigrams": trigrams}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--url", default="http://127.0.0.1:7474")
    parser.add_argument("--database", required=True)
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or set(manifest) != {"version", "entries"}:
        raise ValueError("expected a versioned glossary manifest")
    if type(manifest["version"]) is not int or manifest["version"] != 1:
        raise ValueError("expected glossary manifest version 1")
    if not isinstance(manifest["entries"], list) or not 1 <= len(manifest["entries"]) <= 1000:
        raise ValueError("a manifest must contain 1 to 1000 entries")
    entries = [entry(row) for row in manifest["entries"]]
    if len({row["id"] for row in entries}) != len(entries):
        raise ValueError("duplicate glossary IDs")
    authorization = os.environ["NORNICDB_GLOSSARY_AUTHORIZATION"]
    url = args.url.rstrip("/") + "/db/" + urllib.parse.quote(args.database, safe="") + "/tx/commit"

    def execute(statement, parameters=None):
        body = json.dumps({"statements": [{"statement": statement, "parameters": parameters or {}}]})
        request = urllib.request.Request(url, data=body.encode(), headers={
            "Authorization": authorization, "Content-Type": "application/json",
        })
        with urllib.request.urlopen(request, timeout=90) as response:
            result = json.load(response)
        if result["errors"]:
            raise RuntimeError(result["errors"])
        return result["results"][0]["data"]

    execute("CREATE CONSTRAINT saga_glossary_id IF NOT EXISTS "
            "FOR (g:SagaGlossaryEntry) REQUIRE g.id IS UNIQUE")
    rows = execute(UPSERT, {"entries": entries})
    if len(rows) != 1 or rows[0].get("row") != [len(entries)]:
        raise RuntimeError("unexpected glossary upsert count")
    print(f"Upserted {len(entries)} glossary entries in {args.database}")


if __name__ == "__main__":
    main()
