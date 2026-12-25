"""Replay drives the same apply_event the live loop does, from a capture."""
import json
import random
from decimal import Decimal
import os
import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "python"))

from book import Book
from feed_handler import apply_event
from replay import replay


def depth(U, u, pu, bids=(), asks=()):
    return {"e": "depthUpdate", "s": "BTCUSDT", "U": U, "u": u, "pu": pu,
            "b": [list(l) for l in bids], "a": [list(l) for l in asks]}


def snapshot(lui):
    return {"e": "snapshot", "s": "BTCUSDT", "lastUpdateId": lui,
            "bids": [["100", "1"]], "asks": [["101", "1"]]}


def test_replay_reproduces_a_gap_and_the_resync_that_follows():
    capture = [
        depth(1, 10, 0),                                   # first event -> buffering
        snapshot(5),                                       # bridged by [1, 10] -> live
        depth(11, 20, 10, bids=[("100.5", "2")]),          # chains -> publish
        {"e": "bookTicker", "s": "BTCUSDT", "b": "100.5", "B": "2", "a": "101", "A": "1"},
        depth(40, 50, 39),                                 # pu != 20 -> gap
        snapshot(45),                                      # bridged by [40, 50] -> live
        depth(51, 60, 50, asks=[("100.9", "1")]),          # publish
    ]
    got, _ = replay(json.dumps(m) for m in capture)
    assert got["events"] == 7 and got["symbols"] == 1
    assert got["gaps"] == 1 and got["live"] == 1 and got["crossed"] == 0
    assert got["publishes"] == 2 and got["unverified_bridges"] == 0


def session(seed=7, n=3000):
    """A venue session with every sequencing fault the book must survive: lost
    diffs, redelivered diffs, a disconnect and a stale sweep. Returns the
    capture and the venue's true final book."""
    rng = random.Random(seed)
    bids, asks, u = {"99": "1"}, {"101": "1"}, 0
    capture, recent, need, held, lost = [], [], True, None, 0

    def diff():
        nonlocal u
        U, pu, u = u + 1, u, u + rng.randint(1, 4)
        b = [[str(rng.randint(90, 99)), str(rng.randint(0, 5))]]
        a = [[str(rng.randint(101, 110)), str(rng.randint(0, 5))]]
        for side, (price, qty) in ((bids, b[0]), (asks, a[0])):
            side.pop(price, None)
            if qty != "0":
                side[price] = qty
        return {"e": "depthUpdate", "s": "BTCUSDT", "U": U, "u": u, "pu": pu, "b": b, "a": a}

    def snap():
        return {"e": "snapshot", "s": "BTCUSDT", "lastUpdateId": u,
                "bids": [list(l) for l in bids.items()], "asks": [list(l) for l in asks.items()]}

    for i in range(n):
        fault = 1 if need or held or i > n - 10 else rng.random()
        msg = diff()
        if fault < 0.01:
            lost += 1
            need = True
            continue
        capture.append(msg)
        # The REST snapshot lands one diff after the state it describes, so a
        # buffered diff always straddles it (U <= lastUpdateId <= u).
        if held:
            capture.append(held)
            held = None
        elif need:
            held, need = snap(), False
        elif fault < 0.02:
            capture.append(rng.choice(recent))
        elif fault < 0.025:
            capture.append({"e": "reset", "s": "BTCUSDT", "stale": fault < 0.0225})
            need = True
        recent = (recent + [msg])[-5:]
    return capture, bids, asks, u, lost


def test_replayed_session_rebuilds_the_venue_book():
    capture, bids, asks, u, lost = session()
    got, books = replay(json.dumps(m) for m in capture)
    book = books["BTCUSDT"]
    assert lost > 10 and got["gaps"] == lost
    assert (got["live"], got["crossed"], got["unverified_bridges"]) == (1, 0, 0)
    assert book.last_update_id == u
    assert book.bids == {Decimal(p): Decimal(q) for p, q in bids.items()}
    assert book.asks == {Decimal(p): Decimal(q) for p, q in asks.items()}


def test_update_ids_never_go_backwards_and_the_live_book_never_crosses():
    books = {"BTCUSDT": Book("BTCUSDT")}
    last = 0
    for msg in session(seed=11)[0]:
        book, _ = apply_event(books, msg)
        if msg["e"] == "reset":
            last = 0
        if book.state == "live":
            assert book.last_update_id >= last
            assert max(book.bids) < min(book.asks)
            last = book.last_update_id
