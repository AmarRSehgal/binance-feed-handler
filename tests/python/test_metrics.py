"""Tests for the telemetry snapshot and Prometheus rendering.

The metric-family list is a cross-language contract: METRIC_FAMILIES here must
match feed_handler::METRIC_FAMILIES in the Rust port, or a scraper's dashboard
breaks depending on which implementation is deployed.
"""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "python"))

import feed_handler
import publisher
from feed_handler import METRIC_FAMILIES, Telemetry, render_prometheus


def telemetry_fixture(**overrides) -> Telemetry:
    base = dict(
        uptime_s=42,
        shards=[{"id": 0, "connected": True, "msg_count": 7,
                 "last_msg_time": 1.0, "latency_ms": 12.5}],
        connected=1,
        book_states={"live": 2},
        live=2,
        total=2,
        gaps=1,
        crossed=0,
        snapshots_per_book=3,
        unverified_bridges=1,
        buffer_dropped=0,
        max_latency_ms=12.5,
        bbo_published=100,
        book_published=50,
        snapshots=3,
        bbo_dropped=0,
        book_dropped=0,
        subscriber_dropped=0,
        subscribers=1,
        latency_counts=[0] * 12,
        latency_sum_ms=0.0,
    )
    base.update(overrides)
    return Telemetry(**base)


def declared_families(body: str) -> list[str]:
    return [line.split()[0] for line in
            (l[len("# TYPE "):] for l in body.splitlines() if l.startswith("# TYPE "))]


def test_prometheus_declares_every_family_exactly_once():
    body = render_prometheus(telemetry_fixture())
    for fam in METRIC_FAMILIES:
        assert body.count(f"# TYPE {fam} ") == 1, f"{fam} must be declared exactly once"
    # Nothing may be emitted that is not in the declared contract.
    assert declared_families(body) == METRIC_FAMILIES


def test_prometheus_reports_unhealthy_as_zero():
    t = telemetry_fixture(connected=0)
    assert not t.healthy
    assert "bfh_up 0\n" in render_prometheus(t)


def test_healthy_needs_all_shards_and_a_live_majority():
    assert telemetry_fixture().healthy
    assert not telemetry_fixture(live=1).healthy, "1 of 2 live is not a majority"
    assert not telemetry_fixture(connected=0).healthy, "a disconnected shard is never healthy"


def test_unsampled_latency_emits_no_series():
    # 0.0 would be indistinguishable from genuinely zero lag on a dashboard.
    t = telemetry_fixture(shards=[{"id": 0, "connected": True, "msg_count": 1,
                                   "last_msg_time": 1.0, "latency_ms": None}],
                          max_latency_ms=None)
    body = render_prometheus(t)
    assert "# TYPE bfh_shard_latency_ms gauge" in body
    assert "bfh_shard_latency_ms{shard=" not in body


def test_negative_latency_is_reported_not_zeroed():
    # Measured live: the local clock ran 86ms behind Binance's event time, and a
    # `latency_ms > 0` filter reported that as 0ms.
    t = telemetry_fixture(shards=[{"id": 0, "connected": True, "msg_count": 1,
                                   "last_msg_time": 1.0, "latency_ms": -85.9}],
                          max_latency_ms=-85.9)
    assert 'bfh_shard_latency_ms{shard="0"} -85.9' in render_prometheus(t)


def test_total_dropped_sums_every_shed_point():
    t = telemetry_fixture(bbo_dropped=1, book_dropped=2,
                          subscriber_dropped=4, buffer_dropped=8)
    assert t.total_dropped == 15


def test_queue_overflow_is_counted_not_silent():
    import asyncio

    q = asyncio.Queue(maxsize=2)
    assert publisher.put_drop_oldest(q, "a") is True
    assert publisher.put_drop_oldest(q, "b") is True
    # Third put overflows: oldest is shed and the caller is told about it.
    assert publisher.put_drop_oldest(q, "c") is False
    assert q.qsize() == 2
    assert q.get_nowait() == "b"


def test_latency_histogram_is_cumulative_and_quantiles_read_bucket_bounds():
    counts = [0] * 12
    counts[3], counts[5], counts[11] = 90, 9, 1          # <=10ms, <=50ms, overflow
    body = render_prometheus(telemetry_fixture(latency_counts=counts, latency_sum_ms=1234.0))
    assert 'bfh_latency_ms_bucket{le="10"} 90\n' in body
    assert 'bfh_latency_ms_bucket{le="50"} 99\n' in body
    assert 'bfh_latency_ms_bucket{le="+Inf"} 100\n' in body
    assert "bfh_latency_ms_count 100\n" in body
    assert feed_handler.latency_quantile(counts, 0.5) == 10
    assert feed_handler.latency_quantile(counts, 0.99) == 50
    assert feed_handler.latency_quantile(counts, 1.0) == float("inf")
    assert feed_handler.latency_quantile([0] * 12, 0.5) is None


def test_observe_latency_lands_a_boundary_value_in_its_own_bucket(monkeypatch):
    monkeypatch.setattr(feed_handler, "_latency_counts", [0] * 12)
    for ms in (-3.0, 10.0, 10.1, 9999.0):
        feed_handler.observe_latency(ms)
    assert feed_handler._latency_counts == [1, 0, 0, 1, 1, 0, 0, 0, 0, 0, 0, 1]
