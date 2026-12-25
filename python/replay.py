"""Replay a --record capture through the book state machine, offline.

    python replay.py capture.jsonl

Reproduces a gap/resync incident deterministically and doubles as the book
benchmark: it reports events/s with no network in the loop.
"""
import json
import sys
import time

from book import Book
from feed_handler import apply_event


def replay(lines) -> tuple[dict, dict[str, Book]]:
    books: dict[str, Book] = {}
    events = publishes = 0
    start = time.perf_counter()
    for line in lines:
        msg = json.loads(line)
        books.setdefault(msg["s"], Book(msg["s"]))
        events += 1
        publishes += apply_event(books, msg)[1] == "publish"
    elapsed = time.perf_counter() - start
    return {
        "events": events,
        "events_per_s": round(events / elapsed) if elapsed else 0,
        "publishes": publishes,
        "symbols": len(books),
        "live": sum(b.state == "live" for b in books.values()),
        "gaps": sum(b.gap_count for b in books.values()),
        "crossed": sum(b.crossed_count for b in books.values()),
        "unverified_bridges": sum(b.unverified_bridge_count for b in books.values()),
    }, books


if __name__ == "__main__":
    with open(sys.argv[1]) as fh:
        print(json.dumps(replay(fh)[0], indent=2))
