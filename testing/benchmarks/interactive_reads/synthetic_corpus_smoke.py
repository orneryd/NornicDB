"""Run the frozen interactive queries on a fresh loopback-only synthetic database."""
import argparse
import hashlib
import json
from pathlib import Path
import time
from urllib.parse import urlsplit
from urllib.request import Request, urlopen


DOCUMENTS = 5280
PARTIES = 264
WORKLOAD = Path(__file__).with_name("workload-current.json")
ALLOCATION_METRICS = {
    "go_memstats_alloc_bytes_total": "allocated_bytes",
    "go_memstats_mallocs_total": "allocations",
}


def query(base, statement, parameters=None, timeout=180):
    payload = {"statements": [{"statement": statement, "parameters": parameters or {}}]}
    request = Request(
        base + "/db/nornic/tx/commit",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=timeout) as response:
        packet = json.load(response)
    if packet["errors"]:
        raise RuntimeError(packet["errors"])
    return packet["results"][0]


def scalar(base, statement):
    return query(base, statement)["data"][0]["row"][0]


def allocation_counters(url):
    with urlopen(url, timeout=10) as response:
        lines = response.read().decode().splitlines()
    counters = {}
    for line in lines:
        name, _, value = line.partition(" ")
        if name in ALLOCATION_METRICS:
            counters[ALLOCATION_METRICS[name]] = int(float(value))
    if len(counters) != len(ALLOCATION_METRICS):
        raise RuntimeError("Go allocation counters are missing from the metrics endpoint")
    return counters


def seed(base):
    assert scalar(base, "MATCH (n) RETURN count(n)") == 0, "use a fresh disposable database"
    for label in ("PDGraphNode", "PDHeld", "PDDocument", "PDCollection"):
        key = "thing_id" if label == "PDHeld" else "id"
        query(base, f"CREATE INDEX IF NOT EXISTS FOR (n:{label}) ON (n.{key})")
    query(base, "CREATE (:PDCollection {id:'project1'})")
    for start in range(0, PARTIES, 44):
        rows = [{"id": f"party{i}", "name": f"Party {i // 2}"} for i in range(start, start + 44)]
        query(base, """
            UNWIND $rows AS x
            CREATE (:PDGraphNode:PDEntity:PDIdentity
                {id:x.id, name:x.name, name_key:x.name, current:true})
        """, {"rows": rows})
    for start in range(0, DOCUMENTS, 120):
        rows = [
            {"id": f"doc{i}", "a": f"party{i % PARTIES}", "b": f"party{(i + 2) % PARTIES}"}
            for i in range(start, start + 120)
        ]
        query(base, """
            MATCH (c:PDCollection {id:'project1'})
            UNWIND $rows AS x
            CREATE (d:PDDocument:PDGraphNode {id:x.id, title:x.id, current:true, current_version_id:x.id})
            CREATE (d)-[:MEMBER_OF]->(c)
            CREATE (d)-[:PD_HAS]->(:PDHeld {thing_id:x.a})
            CREATE (d)-[:PD_HAS]->(:PDHeld {thing_id:x.b})
        """, {"rows": rows})
    query(base, """
        UNWIND $rows AS x
        MATCH (a:PDGraphNode {id:x.a}), (b:PDGraphNode {id:x.b})
        CREATE (a)-[:PD_RELATION {kind:'related', current:true}]->(b)
    """, {"rows": [{"a": f"doc{i}", "b": f"doc{i + 1}"} for i in range(24)]})


def check_result(name, row, weighted_topics=False):
    if name == "same_party":
        assert row["items"]
        assert all(item["member_count"] == 2 and item["document_count"] == 80 for item in row["items"])
    elif name.startswith("walk_doc_d"):
        depth = int(name.rsplit("d", 1)[1])
        distances = {node["target"]["id"]: node["distance"] for node in row["nodes"]}
        assert all(distances.get(f"doc{10 + distance}") == distance for distance in range(1, depth + 1))
    elif name == "topic_groups":
        if weighted_topics:
            groups = [sorted(document["id"] for document in group["documents"]) for group in row["groups"]]
            assert groups == [["doc0", "doc264"]] and row["ungrouped"] == DOCUMENTS - 2, row
        else:
            assert row["ungrouped"] == DOCUMENTS and row["groups"] == [], row
    elif name == "related_doc":
        assert any(item["document"]["id"] == "doc1066" for item in row["documents"])
    elif name == "suggest_identity":
        assert any(item["node"]["id"] == "party12" for item in row["suggestions"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base_url", help="HTTP URL of a disposable loopback server")
    parser.add_argument("--reuse-fixture", action="store_true", help="rerun against the already seeded synthetic database")
    parser.add_argument("--metrics-url", help="record process-wide Go allocation deltas across requests")
    parser.add_argument("--weighted-topics", action="store_true", help="seed exactly one positive-weight document pair")
    args = parser.parse_args()
    base = args.base_url.rstrip("/")
    address = urlsplit(base)
    if address.scheme != "http" or address.hostname not in {"localhost", "127.0.0.1", "::1"} or address.path:
        parser.error("specify a loopback HTTP origin")
    if args.metrics_url:
        metrics = urlsplit(args.metrics_url)
        if metrics.scheme != "http" or metrics.hostname not in {"localhost", "127.0.0.1", "::1"}:
            parser.error("specify a loopback HTTP metrics URL")
    if not args.reuse_fixture:
        seed(base)
    controls = [
        ("MATCH (d:PDDocument) RETURN count(d)", DOCUMENTS),
        ("MATCH (:PDDocument)-[:PD_HAS]->(h:PDHeld) RETURN count(h)", DOCUMENTS * 2),
        ("MATCH (p:PDIdentity) RETURN count(p)", PARTIES),
        ("MATCH (:PDDocument {id:'doc10'})-[:PD_HAS]->(h:PDHeld) RETURN count(h)", 2),
        ("MATCH (d:PDDocument {id:'doc10'})-[:PD_RELATION*1..4]->(x) RETURN count(DISTINCT x)", 4),
    ]
    for statement, expected in controls:
        actual = scalar(base, statement)
        assert actual == expected, (statement, actual, expected)
    if args.weighted_topics:
        assert scalar(base, """
            MATCH (d:PDDocument)-[:PD_HAS]->(h:PDHeld {thing_id:'party0'})
            WHERE d.id IN ['doc0', 'doc264']
            SET h.holders = 2
            RETURN count(h)
        """) == 2

    for case in json.loads(WORKLOAD.read_text(encoding="utf-8"))["cases"]:
        name = case["name"]
        if not name.startswith("walk_doc_d") and name not in {"same_party", "topic_groups", "related_doc", "suggest_identity"}:
            continue
        params = dict(case["parameters"])
        if params.get("start_id") == "__FIXTURE_PARTY_ID__":
            params["start_id"] = "party10"
        before = allocation_counters(args.metrics_url) if args.metrics_url else {}
        started = time.monotonic()
        result = query(base, case["statement"], params)
        seconds = time.monotonic() - started
        after = allocation_counters(args.metrics_url) if args.metrics_url else {}
        columns = result["columns"]
        rows = [item["row"] for item in result["data"]]
        assert len(rows) == 1 and len(rows[0]) == len(columns), name
        check_result(name, dict(zip(columns, rows[0])), args.weighted_topics)
        digest = hashlib.sha256(json.dumps([columns, rows], sort_keys=True, separators=(",", ":")).encode())
        counts = {key: after[key] - value for key, value in before.items()}
        print(json.dumps({"case": name, "seconds": seconds, "result_sha256": digest.hexdigest(), **counts}), flush=True)

    assert scalar(base, "MATCH (n:PDTopicLink) RETURN count(n)") == 0
    assert scalar(base, "MATCH ()-[r:PD_TOPIC_LINK]->() RETURN count(r)") == 0


if __name__ == "__main__":
    main()
