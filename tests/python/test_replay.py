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


def test_replay_reports_event_time_lag_only_for_lines_that_carry_recv():
    lagged = [{**depth(i * 10 + 1, i * 10 + 10, i * 10), "E": 1000, "recv": 1000 + lag}
              for i, lag in enumerate([3, 4, 4, 150])]
    got, _ = replay(json.dumps(m) for m in lagged)
    assert (got["latency_p50_ms"], got["latency_p99_ms"]) == (5, 200)
    got, _ = replay([json.dumps({**depth(1, 10, 0), "E": 1000})])
    assert (got["latency_p50_ms"], got["latency_p99_ms"]) == (None, None)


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
            assert book.best_bid == max(book.bids) < min(book.asks) == book.best_ask
            last = book.last_update_id


def test_real_spot_session_ends_on_the_venue_book():
    """A recorded Binance spot session (data-stream.binance.vision, 2026-12-26):
    diffs, the REST snapshot that synced them, and a closing snapshot preceded
    by the diff that straddles it. Snapshot + straddling diff is the venue's
    book at that diff's u, which the replayed book must equal."""
    path = os.path.join(os.path.dirname(__file__), "data", "spot_btcusdt.jsonl")
    with open(path) as fh:
        lines = fh.read().splitlines()
    got, books = replay(lines[:-1])
    venue = {"BTCUSDT": Book("BTCUSDT")}
    for line in lines[-2:]:
        apply_event(venue, json.loads(line))
    book, venue = books["BTCUSDT"], venue["BTCUSDT"]
    assert got["events"] > 400
    assert (got["live"], got["gaps"], got["crossed"]) == (1, 0, 0)
    assert venue.state == "live" and venue.unverified_bridge_count == 0
    assert book.last_update_id == venue.last_update_id
    assert book.top_levels(20) == venue.top_levels(20)


def test_spot_gap_resyncs_and_a_snapshot_one_behind_the_next_diff_bridges():
    spot = lambda U, u: {"e": "depthUpdate", "s": "BTCUSDT", "U": U, "u": u, "b": [], "a": []}
    books = {"BTCUSDT": Book("BTCUSDT")}
    run = lambda msg: apply_event(books, msg)[1]
    assert run(spot(1, 10)) == "need_snapshot"
    run(spot(11, 20))
    run(snapshot(10))                      # U == lastUpdateId + 1 bridges
    assert books["BTCUSDT"].state == "live" and books["BTCUSDT"].last_update_id == 20
    assert run(spot(21, 30)) == "publish"
    assert run(spot(32, 40)) == "need_snapshot"        # 31 lost
    run(snapshot(30))                      # buffered [32, 40] cannot bridge 30
    assert books["BTCUSDT"].state == "buffering"


def test_spot_unstraddled_snapshot_is_proven_by_the_next_diff_not_counted():
    spot = lambda U, u: {"e": "depthUpdate", "s": "BTCUSDT", "U": U, "u": u, "b": [], "a": []}
    books = {"BTCUSDT": Book("BTCUSDT")}
    run = lambda msg: apply_event(books, msg)[1]
    run(spot(1, 10))
    run(snapshot(50))                      # ahead of everything buffered
    book = books["BTCUSDT"]
    assert book.state == "live" and book.unverified_bridge_count == 0
    assert run(spot(45, 55)) == "publish"              # straddles 50
    assert run(spot(57, 60)) == "need_snapshot" and book.gap_count == 1


def test_spot_book_ticker_without_an_event_type_is_routed_as_bbo():
    books = {"BTCUSDT": Book("BTCUSDT")}
    ticker = {"u": 7, "s": "BTCUSDT", "b": "100", "B": "1", "a": "101", "A": "2"}
    assert apply_event(books, ticker) == (books["BTCUSDT"], "bbo")
    assert books["BTCUSDT"]._ticker_ask == Decimal("101")
    assert apply_event(books, {"result": None, "id": 1}) == (None, None)
