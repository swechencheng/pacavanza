"""
A bracket entry that is still pending must not hide an unprotected position.

_has_active_oca_or_bracket() counted the TP/SL children of a bracket whose
parent entry had not filled as exit orders of the position, so a position
opened by another order got no Auto-OCA bracket.

The events are delivered in the live order: positionEvent first, then
execDetailsEvent (with the fill already recorded on the trade, as ib_async
does), and the Filled status last. On the position event alone a pending
parent and one that has just filled look the same, so the decision is made
when the execution details arrive.
"""

import logging
import unittest
from unittest.mock import MagicMock, patch

# Pre-seed Avanza singleton BEFORE importing modules that import base_trading
# so tests run completely offline without hitting Avanza over the network.
import pacavanza.modules.avanza_instance as avanza_instance

avanza_instance._AVANZA_INSTANCE = MagicMock()
avanza_instance._ACCOUNT_ID = "test-account"

from ib_async import Contract, OrderStatus, Trade

from pacavanza.modules.ibkr_trading import AUTO_OCA_OFFSET, IbkrTrading

INSTRUMENT = "omxs30"
MULTIPLIER = 100


class TestPendingBracketEntry(unittest.TestCase):
    def setUp(self):
        account_patch = patch("pacavanza.modules.ibkr_trading.IBKR_ACCOUNT", None)
        account_patch.start()
        self.addCleanup(account_patch.stop)

        self.contract = MagicMock(spec=Contract)
        self.contract.conId = 12345
        self.contract.multiplier = str(MULTIPLIER)

        self.trades = []
        self.placed = []
        self.position = 0
        self.avg_price = 0.0
        self._order_ids = iter(range(500, 1000))

        self.ib = MagicMock()
        self.ib.trades.side_effect = lambda: list(self.trades)
        self.ib.openTrades.side_effect = lambda: [
            t for t in self.trades if not t.isDone()
        ]
        self.ib.positions.side_effect = lambda: (
            [] if self.position == 0 else [self._position_row()]
        )
        self.ib.placeOrder.side_effect = self._place_order
        self.ib.client.getReqId.side_effect = lambda: next(self._order_ids)

        self.trading = IbkrTrading(
            ib=self.ib,
            contract=self.contract,
            recent_bars={},
            instrument_list={INSTRUMENT: {"tick_size": 0.25, "tick_coefficient": 1}},
            metadata={},
            logger=logging.getLogger("test_pending_bracket_entry"),
        )
        self.trading._on_change_callback = None
        self.trading._on_fill_callback = None

    # -- a minimal stand-in for the IBKR gateway -------------------------

    def _position_row(self):
        pos = MagicMock()
        pos.contract = self.contract
        pos.position = self.position
        pos.avgCost = self.avg_price * MULTIPLIER
        return pos

    def _place_order(self, contract, order):
        for t in self.trades:
            if t.order is order:
                return t
        if not order.orderId:
            order.orderId = next(self._order_ids)
        trade = Trade(contract=contract, order=order)
        trade.orderStatus = OrderStatus(status="PreSubmitted")
        self.trades.append(trade)
        self.placed.append(order)
        return trade

    def _position_event(self, position, avg_price):
        self.position = position
        self.avg_price = avg_price
        self.trading._on_position(self._position_row())

    def _execution_event(self, trade, side, price, shares=1):
        """Like ib_async: the fill is on the trade before the event fires."""
        fill = MagicMock()
        fill.execution.side = side
        fill.execution.price = price
        fill.execution.shares = shares
        trade.fills.append(fill)
        self.trading._on_exec_details(trade, fill)

    def _pending_long_bracket(self):
        return self.trading._place_bracket_stop_entry(
            action="BUY", volume=1, stop_price=3310.0, sl_price=3300.0, tp_price=3330.0
        )

    def _pending_short_bracket(self):
        return self.trading._place_bracket_stop_entry(
            action="SELL", volume=1, stop_price=3290.0, sl_price=3300.0, tp_price=3270.0
        )

    def _orders_since(self, count):
        return [
            (
                o.action,
                o.orderType,
                o.totalQuantity,
                o.lmtPrice if o.orderType == "LMT" else o.auxPrice,
            )
            for o in self.placed[count:]
        ]

    # -- another entry fills while the bracket entry is still pending -------

    def test_market_buy_next_to_pending_long_bracket_gets_its_own_bracket(self):
        self._pending_long_bracket()
        market = self.trading._execute_market_buy_order(INSTRUMENT, {}, 0.0, 1)
        placed_before = len(self.placed)

        self._position_event(1, 3305.0)
        self._execution_event(market, "BOT", 3305.0)

        self.assertEqual(
            self._orders_since(placed_before),
            [
                ("SELL", "LMT", 1, 3305.0 + AUTO_OCA_OFFSET),
                ("SELL", "STP", 1, 3305.0 - AUTO_OCA_OFFSET),
            ],
        )

    def test_market_sell_next_to_pending_short_bracket_gets_its_own_bracket(self):
        self._pending_short_bracket()
        market = self.trading._execute_market_sell_order(INSTRUMENT, {}, 0.0, 1)
        placed_before = len(self.placed)

        self._position_event(-1, 3295.0)
        self._execution_event(market, "SLD", 3295.0)

        self.assertEqual(
            self._orders_since(placed_before),
            [
                ("BUY", "LMT", 1, 3295.0 - AUTO_OCA_OFFSET),
                ("BUY", "STP", 1, 3295.0 + AUTO_OCA_OFFSET),
            ],
        )

    def test_market_sell_next_to_pending_long_bracket_gets_its_own_bracket(self):
        """The pending BUY stop entry is not a stop loss for the new short."""
        self._pending_long_bracket()
        market = self.trading._execute_market_sell_order(INSTRUMENT, {}, 0.0, 1)
        placed_before = len(self.placed)

        self._position_event(-1, 3305.0)
        self._execution_event(market, "SLD", 3305.0)

        self.assertEqual(
            self._orders_since(placed_before),
            [
                ("BUY", "LMT", 1, 3305.0 - AUTO_OCA_OFFSET),
                ("BUY", "STP", 1, 3305.0 + AUTO_OCA_OFFSET),
            ],
        )

    # -- cases that must keep a single set of exit orders -------------------

    def test_bracket_entry_fill_does_not_get_a_second_bracket(self):
        """
        The bracket parent itself fills. On the position event it still looks
        pending (PreSubmitted in 6 of 13 live fills), and its children are the
        protection.
        """
        parent = self._pending_long_bracket()
        placed_before = len(self.placed)

        self._position_event(1, 3310.0)
        self._execution_event(parent, "BOT", 3310.0)

        self.assertEqual(self._orders_since(placed_before), [])

    def test_no_second_bracket_while_known_fills_do_not_explain_the_position(self):
        """
        The market order and the bracket parent fill together (position 2).
        While only the market order's execution is known, the bracket parent
        cannot be ruled out, so nothing is added; once both are known, the
        parent's children are the protection.
        """
        parent = self._pending_long_bracket()
        market = self.trading._execute_market_buy_order(INSTRUMENT, {}, 0.0, 1)
        placed_before = len(self.placed)

        self._position_event(2, 3307.5)
        self._execution_event(market, "BOT", 3305.0)
        self._execution_event(parent, "BOT", 3310.0)

        self.assertEqual(self._orders_since(placed_before), [])


if __name__ == "__main__":
    unittest.main()
