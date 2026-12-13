#!/usr/bin/env python3
"""
Throughput of `POST /api/v1/documents/batch` over HTTP.

Generates synthetic Markdown documents (a pure function of --seed and the document number: the
same arguments always send the same bytes), posts them in batches from --concurrency workers and
prints documents/s, sections/s and the per-request latency distribution. Standard library only.

Each document is `--sections-per-doc` second-level headings (`## Section N`), each followed by a
paragraph of a few hundred characters, which the server chunks into about one section per heading
(it never merges sections, and a paragraph stays below the chunk size).

Several `--url` values are used round-robin, batch by batch: give the base URL of every node of a
cluster to measure the write path through followers (they proxy to the leader).

    ops/bench/http_ingest.py --url http://127.0.0.1:8432 --docs 2000 --sections-per-doc 10 \
        --docs-per-batch 100 --concurrency 4

The API key is read from --key or, so that it does not show in `ps`, from the environment
variable ECPHORIA_BENCH_KEY. It is never printed.

Exit status: 0 when every request answered 2xx and no document was refused in the batch answer's
`errors`; 1 otherwise (the first failing body is printed).
"""

import argparse
import json
import os
import random
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

WORDS_EN = (
    "agent memory index vector query retrieval cluster leader follower replica snapshot write read "
    "latency throughput document section heading policy access principal tenant project failover "
    "timeout deadline backup restore schema column table batch window budget quorum election log "
    "entry commit apply segment shard route proxy token cache embed model lexical hybrid rank score"
).split()
WORDS_FR = (
    "agent mémoire index vecteur requête recherche grappe meneur suiveur réplique instantané "
    "écriture lecture latence débit document section titre politique accès tenant projet bascule "
    "délai échéance sauvegarde restauration schéma colonne tableau lot fenêtre budget quorum "
    "élection journal entrée validation segment partition route mandataire jeton cache"
).split()


def paragraph(rng, fr, n_words):
    words = WORDS_FR if fr else WORDS_EN
    out = []
    for i in range(n_words):
        out.append(rng.choice(words))
        if i % 13 == 12:
            out[-1] += "."
    return " ".join(out)


def make_document(args, d):
    """One document, deterministic in (seed, d)."""
    rng = random.Random(args.seed * 1_000_003 + d)
    fr = rng.random() < 0.3
    container = "C%03d" % rng.randrange(50)
    parts = ["# Document %d\n" % d]
    for s in range(args.sections_per_doc):
        parts.append("## Section %d-%d\n\n%s\n" % (d, s, paragraph(rng, fr, rng.randrange(50, 90))))
    doc = {
        "path": "bench/http-ingest/%s/doc-%d" % (container, d),
        "content": "\n".join(parts),
        "facets": {
            "source": "bench",
            "container": container,
            "title": "Document %d" % d,
            "lang": "fr" if fr else "en",
        },
    }
    if args.acl_share > 0 and rng.random() < args.acl_share:
        doc["acl"] = ["group:bench-%d" % rng.randrange(20) for _ in range(rng.randrange(1, 4))]
    return doc


def pct(sorted_vals, p):
    if not sorted_vals:
        return 0.0
    return sorted_vals[int(round((len(sorted_vals) - 1) * p))]


def main():
    ap = argparse.ArgumentParser(
        description="Measure the throughput of POST /api/v1/documents/batch.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    ap.add_argument("--url", action="append", help="base URL of a node, repeatable (round-robin); "
                    "default http://127.0.0.1:8432")
    ap.add_argument("--key", default=None, help="API key (default: env ECPHORIA_BENCH_KEY)")
    ap.add_argument("--tenant", default=None, help="sent as X-Ecphoria-Tenant when given")
    ap.add_argument("--project", default="bench", help="project the documents belong to")
    ap.add_argument("--docs", type=int, default=1000, help="documents to send")
    ap.add_argument("--sections-per-doc", type=int, default=10, help="headings per document")
    ap.add_argument("--docs-per-batch", type=int, default=100, help="documents per request (max 500)")
    ap.add_argument("--concurrency", type=int, default=4, help="concurrent requests")
    ap.add_argument("--seed", type=int, default=42, help="seed of the synthetic corpus")
    ap.add_argument("--ca", default=None, help="PEM file trusted for https")
    ap.add_argument("--acl-share", type=float, default=0.0,
                    help="share of documents given an ACL of synthetic principals (0..1)")
    ap.add_argument("--timeout", type=float, default=300.0, help="per-request timeout, seconds")
    args = ap.parse_args()

    urls = [u.rstrip("/") for u in (args.url or ["http://127.0.0.1:8432"])]
    key = args.key or os.environ.get("ECPHORIA_BENCH_KEY")
    if not 0 <= args.acl_share <= 1:
        ap.error("--acl-share must be between 0 and 1")
    if not 1 <= args.docs_per_batch <= 500:
        ap.error("--docs-per-batch must be between 1 and 500")
    if args.docs < 1 or args.sections_per_doc < 1 or args.concurrency < 1:
        ap.error("--docs, --sections-per-doc and --concurrency must be positive")

    ctx = None
    if any(u.startswith("https://") for u in urls):
        ctx = ssl.create_default_context(cafile=args.ca) if args.ca else ssl.create_default_context()

    headers = {"Content-Type": "application/json"}
    if key:
        headers["Authorization"] = "Bearer " + key
    if args.tenant:
        headers["X-Ecphoria-Tenant"] = args.tenant

    batches = []
    for i, first in enumerate(range(0, args.docs, args.docs_per_batch)):
        batches.append((i, first, min(first + args.docs_per_batch, args.docs)))

    lock = threading.Lock()
    lat_ms = []
    sections = [0]
    docs_ok = [0]
    doc_errors = [0]
    http_errors = [0]
    first_error = [None]

    def note_error(text):
        with lock:
            if first_error[0] is None:
                first_error[0] = text

    def send(batch):
        i, lo, hi = batch
        body = json.dumps({
            "project": args.project,
            "documents": [make_document(args, d) for d in range(lo, hi)],
        }).encode()
        req = urllib.request.Request(urls[i % len(urls)] + "/api/v1/documents/batch",
                                     data=body, headers=headers, method="POST")
        t0 = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=args.timeout, context=ctx) as r:
                payload = r.read()
                status = r.status
        except urllib.error.HTTPError as e:
            payload = e.read()
            status = e.code
        except Exception as e:  # connection refused, timeout, TLS failure
            with lock:
                http_errors[0] += 1
            note_error("request failed: %s: %s" % (type(e).__name__, e))
            return
        ms = (time.perf_counter() - t0) * 1000.0
        if not 200 <= status < 300:
            with lock:
                http_errors[0] += 1
            note_error("HTTP %d: %s" % (status, payload[:500].decode("utf-8", "replace")))
            return
        try:
            answer = json.loads(payload)
        except ValueError:
            answer = {}
        results = answer.get("results", [])
        errors = answer.get("errors", [])
        with lock:
            lat_ms.append(ms)
            docs_ok[0] += len(results)
            sections[0] += sum(r.get("chunks", 0) for r in results)
            doc_errors[0] += len(errors)
        if errors:
            note_error("documents refused: %s" % json.dumps(errors[:3]))

    t_start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        list(pool.map(send, batches))
    wall = time.perf_counter() - t_start

    lat_ms.sort()
    print("HTTP_INGEST urls=%d concurrency=%d docs_per_batch=%d sections_per_doc=%d acl_share=%.2f seed=%d"
          % (len(urls), args.concurrency, args.docs_per_batch, args.sections_per_doc,
             args.acl_share, args.seed))
    print("HTTP_INGEST documents_sent=%d documents_applied=%d sections_applied=%d requests=%d"
          % (args.docs, docs_ok[0], sections[0], len(batches)))
    print("HTTP_INGEST wall_s=%.2f documents_per_s=%.1f sections_per_s=%.1f"
          % (wall, docs_ok[0] / wall, sections[0] / wall))
    print("HTTP_INGEST request_latency_ms p50=%.0f p95=%.0f max=%.0f (successful requests: %d)"
          % (pct(lat_ms, 0.5), pct(lat_ms, 0.95), lat_ms[-1] if lat_ms else 0.0, len(lat_ms)))
    print("HTTP_INGEST http_errors=%d document_errors=%d" % (http_errors[0], doc_errors[0]))
    if first_error[0]:
        print("HTTP_INGEST first_error: " + first_error[0], file=sys.stderr)
    return 1 if (http_errors[0] or doc_errors[0]) else 0


if __name__ == "__main__":
    sys.exit(main())
