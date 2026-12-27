"""Per-symbol order book state machine for Binance depth diffs (futures and spot)."""
import logging
from collections import deque
from decimal import Decimal

logger = logging.getLogger(__name__)

BUFFER_MAX = 5000
BBO_MISMATCH_THRESHOLD = 10


def parse_levels(raw: list) -> list[tuple[Decimal, Decimal]]:
    """Convert [["price", "qty"], ...] to [(Decimal, Decimal), ...]."""
    return [(Decimal(p), Decimal(q)) for p, q in raw]


class Book:
    """One symbol's L2 order book, synced via depth diffs + REST snapshots.

    State machine: uninitialized -> buffering -> live
    On sequence gap or integrity failure: falls back to buffering, re-snapshots.
    """

    def __init__(self, symbol: str):
        self.symbol = symbol
        self.bids: dict[Decimal, Decimal] = {}
        self.asks: dict[Decimal, Decimal] = {}
        # max(bids) / min(asks), maintained by _apply_diff; None when the side is empty.
        self.best_bid: Decimal | None = None
        self.best_ask: Decimal | None = None
        self.last_update_id = 0
        self.state = "uninitialized"
        self.buffer: deque = deque(maxlen=BUFFER_MAX)
        self.last_update_time = 0.0
        self.snapshot_count = 0
        self.gap_count = 0
        self.crossed_count = 0
        # Diffs shed because the resync buffer hit BUFFER_MAX. Non-zero means a
        # snapshot took so long we lost events we might have needed to replay.
        self.buffer_dropped = 0
        # Snapshots where the documented bridge (U <= lastUpdateId <= u) could
        # not be proven because no buffered event straddled the snapshot.
        self.unverified_bridge_count = 0
        self._need_first_event = False
        self._spot = False
        self._ticker_bid = Decimal(0)
        self._ticker_ask = Decimal(0)
        self._bbo_mismatch_count = 0

    def on_depth(self, U: int, u: int, pu: int,
                 bids: list[tuple[Decimal, Decimal]],
                 asks: list[tuple[Decimal, Decimal]]) -> str | None:
        """Process a depth diff event.

        Returns "publish" if book was updated and should be published,
        "need_snapshot" if a REST snapshot should be fetched, or None.
        """
        self._spot = pu is None
        if self.state == "uninitialized":
            self.state = "buffering"
            self._buffer_push((U, u, pu, bids, asks))
            return "need_snapshot"

        if self.state == "buffering":
            self._buffer_push((U, u, pu, bids, asks))
            return None

        # --- live ---

        if u <= self.last_update_id:
            return None

        if pu is None:
            # Spot: no pu, and U/u are per symbol, so one check proves both the
            # snapshot bridge (U <= lastUpdateId + 1) and the chain (U == prev u + 1).
            # The same test guards the buffered replay in on_snapshot.
            if U > self.last_update_id + 1:
                self.gap_count += 1
                logger.warning("%s: sequence gap (expected U<=%d, got %d) [#%d]",
                               self.symbol, self.last_update_id + 1, U, self.gap_count)
                self._to_buffering(U, u, pu, bids, asks)
                return "need_snapshot"
        elif self._need_first_event:
            # Only set when NO buffered event straddled the snapshot, so there is
            # nothing to chain pu against: last_update_id is a REST lastUpdateId,
            # not a stream 'u'. Binance Futures draws U/u/pu from a venue-wide
            # counter, so pu here belongs to a different point in the global
            # sequence and comparing it would false-positive. Accept once, then
            # the normal pu chain takes over. Counted as unverified_bridge_count.
            self._need_first_event = False
        elif pu != self.last_update_id:
            self.gap_count += 1
            logger.warning("%s: sequence gap (expected pu=%d, got %d) [#%d]",
                           self.symbol, self.last_update_id, pu, self.gap_count)
            self._to_buffering(U, u, pu, bids, asks)
            return "need_snapshot"

        self._apply_diff(bids, asks, u)

        if not self._check_integrity():
            self._to_buffering(U, u, pu, bids, asks)
            return "need_snapshot"

        return "publish"

    def on_snapshot(self, last_update_id: int,
                    bids: list[tuple[Decimal, Decimal]],
                    asks: list[tuple[Decimal, Decimal]]) -> bool:
        """Apply REST snapshot and replay buffered events. Returns True if live."""
        if self.state != "buffering":
            return True

        self.bids = {p: q for p, q in bids if q > 0}
        self.asks = {p: q for p, q in asks if q > 0}
        self.best_bid = max(self.bids, default=None)
        self.best_ask = min(self.asks, default=None)
        self.last_update_id = last_update_id
        self.snapshot_count += 1

        applied_any = False
        # The buffer is cleared only once the book is live: after a rejection
        # these diffs are what the next snapshot's bridge is proven against.
        for buf_U, buf_u, buf_pu, buf_bids, buf_asks in self.buffer:
            if buf_u < last_update_id:
                continue
            if buf_pu is None:
                if buf_U > self.last_update_id + 1:
                    logger.warning("%s: spot bridge or chain broken (U=%d > %d), "
                                   "re-snapshotting", self.symbol, buf_U,
                                   self.last_update_id + 1)
                    return False
            elif not applied_any:
                # Binance's documented bridge: the first replayed event must
                # straddle the snapshot (U <= lastUpdateId <= u). u >= lui is
                # already true here, so only U needs checking. If U > lui the
                # diffs covering (lui, U) are gone -- going live now would
                # silently serve a book with a hole, so reject and re-snapshot.
                if buf_U > last_update_id:
                    logger.warning("%s: snapshot bridge broken (U=%d > lastUpdateId=%d), "
                                   "re-snapshotting", self.symbol, buf_U, last_update_id)
                    return False
            elif buf_pu != self.last_update_id:
                logger.debug("%s: pu gap in buffer during sync", self.symbol)
                return False
            applied_any = True
            self._apply_diff(buf_bids, buf_asks, buf_u)

        self.state = "live"
        # No buffered event straddled the snapshot, so the bridge is unproven.
        # We accept the next live event without a pu check (Binance Futures
        # draws U/u from a venue-wide counter, so pu will not line up with a
        # REST lastUpdateId). Counted so this stays visible rather than silent.
        # Spot needs neither: its next live diff proves the bridge itself
        # (U <= lastUpdateId + 1), see on_depth.
        self._need_first_event = not applied_any and not self._spot
        if self._need_first_event:
            self.unverified_bridge_count += 1
        self._bbo_mismatch_count = 0

        if not self._check_integrity():
            self.state = "buffering"
            return False

        self.buffer.clear()
        logger.info("%s: LIVE (%d bids, %d asks) [snapshot #%d]",
                    self.symbol, len(self.bids), len(self.asks), self.snapshot_count)
        return True

    def set_ticker_bbo(self, bid: Decimal, ask: Decimal):
        """Store the latest bookTicker BBO for cross-validation."""
        self._ticker_bid = bid
        self._ticker_ask = ask

    def mark_for_resync(self):
        """Reset and re-enter "buffering" so a snapshot can be requested without
        waiting for the next depth event. Used by the staleness sweeper: a symbol
        that stopped ticking is exactly the one whose next depth event may be
        minutes away, so reset() alone leaves it dark until then."""
        self.reset()
        self.state = "buffering"

    def reset(self):
        self.bids.clear()
        self.asks.clear()
        self.best_bid = self.best_ask = None
        self.last_update_id = 0
        self.state = "uninitialized"
        self.buffer.clear()
        self._need_first_event = False
        self._ticker_bid = Decimal(0)
        self._ticker_ask = Decimal(0)
        self._bbo_mismatch_count = 0

    def top_levels(self, n: int = 20):
        top_bids = sorted(self.bids.items(), key=lambda x: x[0], reverse=True)[:n]
        top_asks = sorted(self.asks.items(), key=lambda x: x[0])[:n]
        return top_bids, top_asks

    def _buffer_push(self, event):
        """Append to the resync buffer, counting drop-oldest evictions.
        Losing the oldest buffered diff can break the snapshot bridge, so this
        must never be silent."""
        if len(self.buffer) >= BUFFER_MAX:
            self.buffer_dropped += 1
        self.buffer.append(event)

    def _apply_diff(self, bids, asks, u):
        # A best price is rescanned only when its own level is deleted.
        best = self.best_bid
        for price, qty in bids:
            if qty == 0:
                self.bids.pop(price, None)
                if price == best:
                    best = None
            else:
                self.bids[price] = qty
                if best is not None and price > best:
                    best = price
        self.best_bid = max(self.bids, default=None) if best is None else best
        best = self.best_ask
        for price, qty in asks:
            if qty == 0:
                self.asks.pop(price, None)
                if price == best:
                    best = None
            else:
                self.asks[price] = qty
                if best is not None and price < best:
                    best = price
        self.best_ask = min(self.asks, default=None) if best is None else best
        self.last_update_id = u

    def _check_integrity(self) -> bool:
        """Returns False if book is detectably corrupt."""
        book_bid, book_ask = self.best_bid, self.best_ask
        if book_bid is None or book_ask is None:
            return True

        if book_bid >= book_ask:
            self.crossed_count += 1
            logger.warning("%s: crossed book (bid=%s >= ask=%s) [#%d]",
                           self.symbol, book_bid, book_ask, self.crossed_count)
            return False

        if self._ticker_bid and self._ticker_ask:
            if book_bid != self._ticker_bid or book_ask != self._ticker_ask:
                self._bbo_mismatch_count += 1
                if self._bbo_mismatch_count >= BBO_MISMATCH_THRESHOLD:
                    logger.warning("%s: BBO diverged from ticker for %d updates "
                                   "(book=%s/%s, ticker=%s/%s)",
                                   self.symbol, self._bbo_mismatch_count,
                                   book_bid, book_ask, self._ticker_bid, self._ticker_ask)
                    return False
            else:
                self._bbo_mismatch_count = 0

        return True

    def _to_buffering(self, U, u, pu, bids, asks):
        self.state = "buffering"
        self.buffer.clear()
        self._buffer_push((U, u, pu, bids, asks))
        self._bbo_mismatch_count = 0
