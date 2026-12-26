"""
Position-aware stop order against the open position with FEWER contracts than
the position (scenario B5 in docs/order_handling_scenarios.md).

It must be a partial close: one standalone stop for the requested quantity,
which the synchronizer never enlarges to the whole position.
"""

import asyncio
import logging
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

# Pre-seed Avanza singleton BEFORE importing modules that import base_trading
# so tests run completely offline without hitting Avanza over the network.
import pacavanza.modules.avanza_instance as avanza_instance

avanza_instance._AVANZA_INSTANCE = MagicMock()
avanza_instance._ACCOUNT_ID = "test-account"

from ib_async import Contract, Order, OrderStatus, Trade

from pacavanza.future_trade_monitor import FutureTradeMonitor
from pacavanza.modules.ibkr_trading import IbkrTrading

INSTRUMENT = "omxs30"
TICK = 0.25
# Last completed bar of _completed_bars(): high 3305.5, low 3301.0
LATE_SELL_STOP_PRICE = 3300.75  # low - 1 tick
LATE_BUY_STOP_PRICE = 3305.75  # high + 1 tick


def _completed_bars():
    """Three completed 5-minute bars, the last one a bear bar."""
    now = datetime.now(timezone.utc)
    rows = [
        (3300.0, 3304.0, 3299.0, 3303.0),
        (3303.0, 3306.0, 3302.0, 3305.0),
        (3305.0, 3305.5, 3301.0, 3302.0),
    ]
    bars = []
    for i, (open_, high, low, close) in enumerate(rows):
        end = now - timedelta(minutes=5 * (len(rows) - i - 1), seconds=30)
        bars.append(
            {
                "open": open_,
                "high": high,
                "low": low,
                "close": close,
                "start_time": end - timedelta(minutes=5),
                "end_time": end,
            }
        )
    return bars


class TestPartialCloseStop(unittest.TestCase):
    def setUp(self):
        account_patch = patch("pacavanza.modules.ibkr_trading.IBKR_ACCOUNT", None)
        account_patch.start()
        self.addCleanup(account_patch.stop)

        self.contract = MagicMock(spec=Contract)
        self.contract.conId = 12345
        self.contract.multiplier = "100"

        self.trades = []
        self.placed = []  # orders sent as new orders
        self.modified = []  # orderIds of modified working orders
        self.cancelled = []  # orderIds that got a cancel request
        self.position = 0
        self._order_ids = iter(range(500, 1000))

        self.ib = MagicMock()
        self.ib.trades.side_effect = lambda: list(self.trades)
        self.ib.openTrades.side_effect = lambda: [
            t for t in self.trades if not t.isDone()
        ]
        self.ib.positions.side_effect = self._positions
        self.ib.placeOrder.side_effect = self._place_order
        self.ib.cancelOrder.side_effect = self._cancel_order
        self.ib.client.getReqId.side_effect = lambda: next(self._order_ids)

        self.trading = IbkrTrading(
            ib=self.ib,
            contract=self.contract,
            recent_bars={INSTRUMENT: _completed_bars()},
            instrument_list={INSTRUMENT: {"tick_size": TICK, "tick_coefficient": 1}},
            metadata={},
            logger=logging.getLogger("test_partial_close_stop"),
        )
        self.trading._on_change_callback = None
        self.trading._on_fill_callback = None

    # -- a minimal stand-in for the IBKR gateway -------------------------

    def _position_row(self):
        pos = MagicMock()
        pos.contract = self.contract
        pos.position = self.position
        pos.avgCost = 3305.0 * 100
        return pos

    def _positions(self):
        return [] if self.position == 0 else [self._position_row()]

    def _place_order(self, contract, order):
        for t in self.trades:
            if t.order is order:
                self.modified.append(order.orderId)
                return t
        if not order.orderId:
            order.orderId = next(self._order_ids)
        trade = Trade(contract=contract, order=order)
        trade.orderStatus = OrderStatus(status="Submitted")
        self.trades.append(trade)
        self.placed.append(order)
        return trade

    def _cancel_order(self, order):
        """Like ib_async: a working order becomes PendingCancel."""
        self.cancelled.append(order.orderId)
        for t in self.trades:
            if t.order is order and not t.isDone():
                t.orderStatus.status = "PendingCancel"

    def _working_order(
        self, order_id, action, order_type, qty, price, oca_group="", order_ref=""
    ):
        order = Order()
        order.orderId = order_id
        order.action = action
        order.orderType = order_type
        order.totalQuantity = qty
        if order_type == "LMT":
            order.lmtPrice = price
        else:
            order.auxPrice = price
        order.ocaGroup = oca_group
        order.orderRef = order_ref
        trade = Trade(contract=self.contract, order=order)
        trade.orderStatus = OrderStatus(status="Submitted")
        self.trades.append(trade)
        return trade

    def _open_long_with_exit_bracket(self, size):
        self.position = size
        oca = "ibkr_oca_manual_1"
        sl = self._working_order(101, "SELL", "STP", size, 3275.0, oca, "BracketSL")
        tp = self._working_order(102, "SELL", "LMT", size, 3335.0, oca, "BracketTP")
        return sl, tp

    def _open_short_with_exit_bracket(self, size):
        self.position = -size
        oca = "ibkr_oca_manual_1"
        sl = self._working_order(101, "BUY", "STP", size, 3335.0, oca, "BracketSL")
        tp = self._working_order(102, "BUY", "LMT", size, 3275.0, oca, "BracketTP")
        return sl, tp

    def _partial_close_stop(self, action, qty, price):
        return self._working_order(
            103, action, "STP", qty, price, order_ref="PartialClose"
        )

    def _summary(self, orders):
        return [
            (o.action, o.orderType, o.totalQuantity, o.orderRef, o.parentId)
            for o in orders
        ]

    # -- placing the order -------------------------------------------------

    def test_sell_stop_smaller_than_long_position_places_one_partial_close_stop(self):
        sl, tp = self._open_long_with_exit_bracket(3)

        asyncio.run(self.trading.late_sell_stop(INSTRUMENT, number_of_contracts=1))

        self.assertEqual(
            self._summary(self.placed), [("SELL", "STP", 1, "PartialClose", 0)]
        )
        self.assertEqual(self.placed[0].auxPrice, LATE_SELL_STOP_PRICE)
        self.assertEqual((sl.order.totalQuantity, sl.order.auxPrice), (3, 3275.0))
        self.assertEqual((tp.order.totalQuantity, tp.order.lmtPrice), (3, 3335.0))
        self.assertEqual(self.modified, [])

    def test_buy_stop_smaller_than_short_position_places_one_partial_close_stop(self):
        sl, tp = self._open_short_with_exit_bracket(3)

        asyncio.run(self.trading.late_buy_stop(INSTRUMENT, 2))

        self.assertEqual(
            self._summary(self.placed), [("BUY", "STP", 2, "PartialClose", 0)]
        )
        self.assertEqual(self.placed[0].auxPrice, LATE_BUY_STOP_PRICE)
        self.assertEqual((sl.order.totalQuantity, sl.order.auxPrice), (3, 3335.0))
        self.assertEqual((tp.order.totalQuantity, tp.order.lmtPrice), (3, 3275.0))
        self.assertEqual(self.modified, [])

    def test_partial_close_stop_does_not_need_short_entry_prices(self):
        """Closing part of a long needs no bar data for a short entry bracket."""
        self._open_long_with_exit_bracket(3)
        self.trading.recent_bars[INSTRUMENT] = []

        self.trading._execute_sell_stop_order(
            instrument_id=INSTRUMENT,
            info={},
            volume=1,
            stop_price=3300.75,
            sell_limit=3300.75,
            sell_trigger_on_mm=False,
        )

        self.assertEqual(
            self._summary(self.placed), [("SELL", "STP", 1, "PartialClose", 0)]
        )

    def test_second_partial_close_request_adjusts_the_working_partial_stop(self):
        """Like the stop loss in the full-close case: no duplicate, the stop is moved."""
        sl, tp = self._open_long_with_exit_bracket(3)
        partial = self._partial_close_stop("SELL", 1, 3310.0)

        self.trading._execute_sell_stop_order(
            instrument_id=INSTRUMENT,
            info={},
            volume=2,
            stop_price=3300.75,
            sell_limit=3300.75,
            sell_trigger_on_mm=False,
        )

        self.assertEqual(self.placed, [])
        self.assertEqual(self.modified, [103])
        self.assertEqual(
            (partial.order.totalQuantity, partial.order.auxPrice), (2, 3300.75)
        )
        self.assertEqual((sl.order.totalQuantity, sl.order.auxPrice), (3, 3275.0))
        self.assertEqual((tp.order.totalQuantity, tp.order.lmtPrice), (3, 3335.0))

    # -- living next to the position's SL/TP -------------------------------

    def test_synchronizer_does_not_enlarge_partial_close_stop(self):
        sl, tp = self._open_long_with_exit_bracket(3)
        partial = self._partial_close_stop("SELL", 1, 3300.75)

        self.trading._sync_sl_tp_volume()

        self.assertEqual(partial.order.totalQuantity, 1)
        self.assertEqual(self.modified, [])
        self.assertEqual(self.cancelled, [])
        self.assertEqual((sl.order.totalQuantity, tp.order.totalQuantity), (3, 3))

    def test_partial_close_fill_shrinks_sl_and_tp_only(self):
        sl, tp = self._open_long_with_exit_bracket(3)
        partial = self._partial_close_stop("SELL", 1, 3300.75)
        self.trading._is_flat = False
        self.trading._last_position = 3

        # positionEvent comes first: the filled stop still looks working
        self.position = 2
        self.trading._on_position(self._position_row())

        self.assertEqual((sl.order.totalQuantity, tp.order.totalQuantity), (2, 2))
        self.assertEqual(partial.order.totalQuantity, 1)
        self.assertEqual(sorted(self.modified), [101, 102])
        self.assertEqual(self.placed, [])
        self.assertEqual(self.cancelled, [])

    def test_position_update_does_not_modify_a_partial_stop_larger_than_the_rest(self):
        """
        Long 3, the partial stop for 2 fills. positionEvent comes first, so the
        stop still looks working with quantity 2 while the position is 1. It
        must not be modified now (it has just filled); a re-check is scheduled.
        """
        sl, tp = self._open_long_with_exit_bracket(3)
        partial = self._partial_close_stop("SELL", 2, 3300.75)
        self.trading._is_flat = False
        self.trading._last_position = 3

        self.position = 1
        with patch.object(self.trading, "_schedule_delayed_sync") as recheck:
            self.trading._on_position(self._position_row())

        self.assertEqual((sl.order.totalQuantity, tp.order.totalQuantity), (1, 1))
        self.assertEqual(partial.order.totalQuantity, 2)
        self.assertEqual(sorted(self.modified), [101, 102])
        recheck.assert_called()

    def test_delayed_recheck_caps_partial_close_stop_at_the_remaining_position(self):
        """The position shrank to 1 another way while a partial stop for 2 is working."""
        self._open_long_with_exit_bracket(1)
        partial = self._partial_close_stop("SELL", 2, 3300.75)

        self.trading._sync_sl_tp_volume(settled=True)

        self.assertEqual(partial.order.totalQuantity, 1)
        self.assertEqual(self.modified, [103])

    def test_delayed_recheck_runs_the_synchronizer_as_settled(self):
        async def run():
            with (
                patch.object(asyncio, "sleep", new=AsyncMock()),
                patch.object(self.trading, "_sync_sl_tp_volume") as sync,
            ):
                self.trading._schedule_delayed_sync()
                pending = [
                    t for t in asyncio.all_tasks() if t is not asyncio.current_task()
                ]
                await asyncio.gather(*pending)
            return sync

        sync = asyncio.run(run())

        sync.assert_called_once_with(settled=True)

    def test_synchronizer_cancels_partial_close_stop_after_a_reversal(self):
        """The long it belonged to became a short: a SELL stop would now add to it."""
        self.position = -1
        partial = self._partial_close_stop("SELL", 1, 3300.75)

        self.trading._sync_sl_tp_volume()

        self.assertEqual(self.cancelled, [103])
        self.assertEqual(partial.orderStatus.status, "PendingCancel")

    def test_synchronizer_cancels_partial_close_stop_when_flat(self):
        self.position = 0
        self._partial_close_stop("SELL", 1, 3300.75)

        self.trading._sync_sl_tp_volume()

        self.assertEqual(self.cancelled, [103])

    # -- not mistaken for something else -----------------------------------

    def test_partial_close_fill_is_not_queued_as_an_entry(self):
        self._open_long_with_exit_bracket(3)
        partial = self._partial_close_stop("SELL", 1, 3300.75)
        fill = MagicMock()
        fill.execution.price = 3300.75
        fill.execution.side = "SLD"
        fill.execution.shares = 1

        self.trading._on_exec_details(partial, fill)

        self.assertEqual(self.trading._pending_entry_fills, [])

    def test_partial_close_stop_is_not_counted_as_the_exit_bracket(self):
        """It covers part of the position only, so Auto-OCA must still protect it."""
        self.position = 3
        self._partial_close_stop("SELL", 1, 3300.75)

        self.assertFalse(self.trading._has_active_oca_or_bracket())

    # -- superseded by a stop for the whole position ------------------------

    def test_stop_for_the_whole_long_replaces_the_partial_close_stop(self):
        """
        Scenario B3 with a partial-close stop pending. Both stops together
        would sell 4 of 3 contracts, so the partial one is cancelled and the
        stop loss is moved.
        """
        self._partial_close_stop("SELL", 1, 3300.75)
        sl, _tp = self._open_long_with_exit_bracket(3)

        self.trading._execute_sell_stop_order(
            instrument_id=INSTRUMENT,
            info={},
            volume=3,
            stop_price=3290.0,
            sell_limit=3290.0,
            sell_trigger_on_mm=False,
        )

        self.assertEqual(self.cancelled, [103])
        self.assertEqual(sl.order.auxPrice, 3290.0)
        self.assertEqual(self.modified, [101])
        self.assertEqual(self.placed, [])

    def test_stop_for_the_whole_short_replaces_the_partial_close_stop(self):
        self._partial_close_stop("BUY", 1, 3305.75)
        sl, _tp = self._open_short_with_exit_bracket(3)

        self.trading._execute_buy_stop_orders(
            instrument_id=INSTRUMENT,
            info={},
            volume=3,
            stop_price=3310.0,
            limit_price=3310.0,
            trigger_on_mm=False,
            sell_stop_price=3299.0,
            sell_limit=3299.0,
            sell_trigger_on_mm=False,
            take_profit=3330.0,
            tp_limit=3330.0,
            tp_trigger_on_mm=False,
            tick=TICK,
            tick_coeff=1,
        )

        self.assertEqual(self.cancelled, [103])
        self.assertEqual(sl.order.auxPrice, 3310.0)
        self.assertEqual(self.modified, [101])
        self.assertEqual(self.placed, [])

    def test_close_and_reverse_replaces_the_partial_close_stop(self):
        """Scenario B4 (sell 5 while long 3): close 3, enter short 2, no 4th sale."""
        self._partial_close_stop("SELL", 1, 3300.75)
        sl, _tp = self._open_long_with_exit_bracket(3)

        self.trading._execute_sell_stop_order(
            instrument_id=INSTRUMENT,
            info={},
            volume=5,
            stop_price=3300.75,
            sell_limit=3300.75,
            sell_trigger_on_mm=False,
        )

        self.assertEqual(self.cancelled, [103])
        self.assertEqual(sl.order.auxPrice, 3300.75)
        self.assertEqual(
            self._summary(self.placed),
            [
                ("SELL", "STP", 2, "", 0),
                ("BUY", "LMT", 2, "BracketTP", 500),
                ("BUY", "STP", 2, "BracketSL", 500),
            ],
        )


class TestTradeMonitorIgnoresPartialCloseStop(unittest.TestCase):
    """The ABC trailing stop must move the position's stop, not a partial exit."""

    def _stop(self, order_id, price, order_ref):
        return {
            "orderId": order_id,
            "action": "SELL",
            "orderType": "STP",
            "price": price,
            "isDone": False,
            "orderRef": order_ref,
        }

    def test_trailing_stop_lookup_skips_partial_close_stop(self):
        monitor = FutureTradeMonitor()
        monitor._get_backend_open_orders = AsyncMock(
            return_value=[
                self._stop(1, 3260.0, "PartialClose"),
                self._stop(2, 3275.0, "BracketSL"),
            ]
        )

        found = asyncio.run(monitor._find_existing_stop_order_async("SELL"))

        self.assertEqual(found["orderId"], 2)

    def test_trailing_stop_lookup_finds_nothing_next_to_a_lone_partial_stop(self):
        monitor = FutureTradeMonitor()
        monitor._get_backend_open_orders = AsyncMock(
            return_value=[self._stop(1, 3260.0, "PartialClose")]
        )

        found = asyncio.run(monitor._find_existing_stop_order_async("SELL"))

        self.assertIsNone(found)


if __name__ == "__main__":
    unittest.main()
