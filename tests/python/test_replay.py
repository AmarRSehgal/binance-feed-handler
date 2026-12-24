"""Replay drives the same apply_event the live loop does, from a capture."""
import json
import os
import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "python"))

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
    got = replay(json.dumps(m) for m in capture)
    assert got["events"] == 7 and got["symbols"] == 1
    assert got["gaps"] == 1 and got["live"] == 1 and got["crossed"] == 0
    assert got["publishes"] == 2 and got["unverified_bridges"] == 0
