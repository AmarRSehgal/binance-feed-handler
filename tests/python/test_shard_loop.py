"""run_shard against a local mock venue: frames in, published events and a
replayable capture out."""
import asyncio
import io
import json
import os
import sys
import time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "python"))

import websockets

import feed_handler
from book import Book, parse_levels
from replay import replay

FRAMES = [
    {"e": "depthUpdate", "E": 1, "s": "BTCUSDT", "U": 1, "u": 10, "pu": 0, "b": [], "a": []},
    {"e": "depthUpdate", "E": 1, "s": "BTCUSDT", "U": 11, "u": 20, "pu": 10,
     "b": [["100.5", "2"]], "a": []},
    {"e": "bookTicker", "E": 1, "s": "BTCUSDT", "b": "100.5", "B": "2", "a": "101", "A": "1"},
    {"e": "depthUpdate", "E": 1, "s": "ETHUSDT", "U": 1, "u": 2, "pu": 0, "b": [], "a": []},
]
SNAPSHOT = {"lastUpdateId": 5, "bids": [["100", "1"]], "asks": [["101", "1"]]}


def test_shard_publishes_and_records_what_the_book_saw(monkeypatch):
    async def venue(ws):
        async for _subscribe in ws:
            for frame in FRAMES:
                await ws.send(json.dumps(frame))

    async def sync_book(_session, book):
        feed_handler._record.write(json.dumps({"e": "snapshot", "s": book.symbol, **SNAPSHOT}) + "\n")
        book.on_snapshot(SNAPSHOT["lastUpdateId"], parse_levels(SNAPSHOT["bids"]),
                         parse_levels(SNAPSHOT["asks"]))

    async def scenario():
        capture = io.StringIO()
        monkeypatch.setattr(feed_handler, "_record", capture)
        monkeypatch.setattr(feed_handler, "sync_book", sync_book)
        async with websockets.serve(venue, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            monkeypatch.setattr(feed_handler, "BINANCE_WS", f"ws://127.0.0.1:{port}")
            books = {"BTCUSDT": Book("BTCUSDT")}
            bbo_q, book_q = asyncio.Queue(), asyncio.Queue()
            info = {"id": 0, "connected": False, "msg_count": 0,
                    "last_msg_time": 0.0, "latency_ms": None}
            task = asyncio.create_task(
                feed_handler.run_shard(0, ["BTCUSDT"], books, None, bbo_q, book_q, info))
            bbo = await asyncio.wait_for(bbo_q.get(), 5)
            task.cancel()
            await task
        return books["BTCUSDT"], bbo, book_q, capture.getvalue().splitlines()

    book, bbo, book_q, lines = asyncio.run(scenario())
    assert book.state == "live" and book.last_update_id == 20
    assert str(bbo["bid_price"]) == "100.5"
    # The untracked ETHUSDT frame is neither applied nor recorded, and the
    # capture replays to what the live loop did -- whether the second diff was
    # published live or absorbed by the snapshot's buffered replay.
    assert len(lines) == 4
    frames = [json.loads(l) for l in lines if '"snapshot"' not in l]
    assert [{k: v for k, v in f.items() if k != "recv"} for f in frames] == FRAMES[:3]
    assert all(abs(f["recv"] / 1000 - time.time()) < 60 for f in frames)
    got, _ = replay(lines)
    assert got["publishes"] == book_q.qsize()
    assert (got["live"], got["gaps"], got["unverified_bridges"]) == (1, 0, 0)


def test_reconnect_backs_off_to_a_bound_and_unsyncs_every_book(monkeypatch):
    delays = []

    class Stop(Exception):
        pass

    def refuse(*_a, **_kw):
        raise ConnectionRefusedError

    async def sleep(delay):
        delays.append(delay)
        if len(delays) == 8:
            raise Stop

    capture = io.StringIO()
    monkeypatch.setattr(feed_handler, "_record", capture)
    monkeypatch.setattr(feed_handler.websockets, "connect", refuse)
    monkeypatch.setattr(feed_handler.asyncio, "sleep", sleep)
    book = Book("BTCUSDT")
    book.state = "live"
    info = {"connected": True}
    try:
        asyncio.run(feed_handler.run_shard(0, ["BTCUSDT"], {"BTCUSDT": book}, None,
                                           None, None, info))
    except Stop:
        pass
    assert [int(d) for d in delays] == [1, 2, 4, 8, 16, 30, 30, 30]
    assert max(delays) <= feed_handler.RECONNECT_MAX + 1
    assert book.state == "uninitialized" and not info["connected"]
    # Each drop is in the capture, so replay resets the book where the live loop did.
    assert json.loads(capture.getvalue().splitlines()[0]) == {
        "e": "reset", "s": "BTCUSDT", "stale": False}
