import sys
import unittest
from unittest.mock import MagicMock, patch
from ib_async import Order, Trade, OrderStatus, Contract, LimitOrder, StopOrder

from pacavanza.modules.ibkr_trading import IbkrTrading


class TestBostpBracketGeneration(unittest.TestCase):
    def setUp(self):
        self.mock_ib = MagicMock()
        self.mock_contract = MagicMock(spec=Contract)
        self.mock_contract.conId = 12345
        self.mock_contract.multiplier = "5"
        self.mock_contract.symbol = "MNQ"

        with patch.object(IbkrTrading, "__init__", lambda self, *args, **kwargs: None):
            self.trading = IbkrTrading()
            self.trading.ib = self.mock_ib
            self.trading.contract = self.mock_contract
            self.trading.order_placed_times = {}
            self.trading.perm_id_to_parent_perm_id = {}
            self.trading.perm_id_to_oca_group = {}
            self.trading._pending_entry_fills = []
            self.trading._is_flat = True
            self.trading._last_position = 0
            self.trading._last_avg_cost = 0.0
            self.trading._bostp_info = {}
            self.trading._on_change_callback = None
            self.trading._on_fill_callback = None

        self.trades = []
        self.mock_ib.trades.side_effect = lambda: self.trades
        # Like ib_async: openTrades() is everything that is not done, which
        # includes PendingCancel orders.
        self.mock_ib.openTrades.side_effect = lambda: [
            t for t in self.trades if not t.isDone()
        ]
        self.mock_ib.client.getReqId.side_effect = range(100, 300)

    def _create_trade(
        self,
        order_id,
        action,
        order_type,
        qty,
        price=None,
        aux_price=None,
        parent_id=0,
        oca_group="",
        order_ref="",
        status="Submitted",
    ):
        order = Order()
        order.orderId = order_id
        order.action = action
        order.orderType = order_type
        order.totalQuantity = qty
        if price is not None:
            order.lmtPrice = price
        if aux_price is not None:
            order.auxPrice = aux_price
        order.parentId = parent_id
        order.ocaGroup = oca_group
        order.orderRef = order_ref
        order.transmit = True

        trade = Trade(contract=self.mock_contract, order=order)
        trade.orderStatus = OrderStatus(status=status)
        return trade

    def test_long_bostp_fill_generates_bracket(self):
        """
        Long BO-STP fills:
        - Long BUY STP @ 2600.0 fills
        - Short SELL STP @ 2580.0 is cancelled
        - Position becomes +1 @ 2600.0
        - Must place OCA bracket:
          * Action: SELL
          * SL Stop price: 2580.0 (opposite BO price)
          * TP Limit price: 2600 + 20 = 2620.0 (1x the breakout range)
        """
        # Place BO-STP OCA
        oca_group = "ibkr_oca_bostp_123"
        long_trade = self._create_trade(
            101,
            "BUY",
            "STP",
            1,
            aux_price=2600.0,
            oca_group=oca_group,
            order_ref="BreakoutStop",
            status="Submitted",
        )
        short_trade = self._create_trade(
            102,
            "SELL",
            "STP",
            1,
            aux_price=2580.0,
            oca_group=oca_group,
            order_ref="BreakoutStop",
            status="Submitted",
        )
        self.trades = [long_trade, short_trade]
        self.trading._bostp_info[oca_group] = {
            "high_price": 2600.0,
            "low_price": 2580.0,
            "volume": 1,
            "longOrderId": 101,
            "shortOrderId": 102,
        }

        # Long order fills @ 2600.0
        long_trade.orderStatus.status = "Filled"
        short_trade.orderStatus.status = "Cancelled"

        fill_mock = MagicMock()
        fill_mock.execution.price = 2600.0
        fill_mock.execution.side = "BOT"
        fill_mock.execution.shares = 1

        self.trading._on_exec_details(long_trade, fill_mock)
        self.assertEqual(len(self.trading._pending_entry_fills), 1)
        self.assertEqual(
            self.trading._pending_entry_fills[0]["orderRef"], "BreakoutStop"
        )

        # Position event arrives: pos = 1 @ 2600
        pos_obj = MagicMock()
        pos_obj.contract = self.mock_contract
        pos_obj.position = 1
        pos_obj.avgCost = 2600.0 * 5
        self.mock_ib.positions.return_value = [pos_obj]

        with patch.object(self.trading, "place_oca_bracket") as mock_place_oca:
            mock_place_oca.return_value = {"ocaGroup": "ibkr_oca_manual_999"}
            self.trading._on_position(pos_obj)

            mock_place_oca.assert_called_once()
            _, kwargs = mock_place_oca.call_args
            self.assertEqual(kwargs["action"], "SELL")
            self.assertEqual(kwargs["volume"], 1)
            self.assertEqual(kwargs["stop_price"], 2580.0)  # SL is short BO price
            self.assertEqual(
                kwargs["limit_price"], 2620.0
            )  # TP is 1x the breakout range (2600 + 20)

        print("PASS: test_long_bostp_fill_generates_bracket")

    def test_short_bostp_fill_generates_bracket(self):
        """
        Short BO-STP fills:
        - Long BUY STP @ 2600.0 cancelled
        - Short SELL STP @ 2580.0 fills
        - Position becomes -2 @ 2580.0
        - Must place OCA bracket:
          * Action: BUY
          * SL Stop price: 2600.0 (opposite BO price)
          * TP Limit price: 2580 - 20 = 2560.0 (1x the breakout range)
        """
        oca_group = "ibkr_oca_bostp_456"
        long_trade = self._create_trade(
            201,
            "BUY",
            "STP",
            2,
            aux_price=2600.0,
            oca_group=oca_group,
            order_ref="BreakoutStop",
            status="Submitted",
        )
        short_trade = self._create_trade(
            202,
            "SELL",
            "STP",
            2,
            aux_price=2580.0,
            oca_group=oca_group,
            order_ref="BreakoutStop",
            status="Submitted",
        )
        self.trades = [long_trade, short_trade]
        self.trading._bostp_info[oca_group] = {
            "high_price": 2600.0,
            "low_price": 2580.0,
            "volume": 2,
            "longOrderId": 201,
            "shortOrderId": 202,
        }

        # Short order fills @ 2580.0
        short_trade.orderStatus.status = "Filled"
        long_trade.orderStatus.status = "Cancelled"

        fill_mock = MagicMock()
        fill_mock.execution.price = 2580.0
        fill_mock.execution.side = "SLD"
        fill_mock.execution.shares = 2

        self.trading._on_exec_details(short_trade, fill_mock)
        self.assertEqual(len(self.trading._pending_entry_fills), 1)

        pos_obj = MagicMock()
        pos_obj.contract = self.mock_contract
        pos_obj.position = -2
        pos_obj.avgCost = 2580.0 * 5
        self.mock_ib.positions.return_value = [pos_obj]

        with patch.object(self.trading, "place_oca_bracket") as mock_place_oca:
            mock_place_oca.return_value = {"ocaGroup": "ibkr_oca_manual_999"}
            self.trading._on_position(pos_obj)

            mock_place_oca.assert_called_once()
            _, kwargs = mock_place_oca.call_args
            self.assertEqual(kwargs["action"], "BUY")
            self.assertEqual(kwargs["volume"], 2)
            self.assertEqual(kwargs["stop_price"], 2600.0)  # SL is long BO price
            self.assertEqual(
                kwargs["limit_price"], 2560.0
            )  # TP is 1x the breakout range (2580 - 20)

        print("PASS: test_short_bostp_fill_generates_bracket")

    def test_bostp_edit_price_before_fill(self):
        """
        Editing BO-STP price updates _bostp_info and uses updated SL/TP:
        - Initial: Long 2600, Short 2580
        - User edits Short to 2585
        - Long fills @ 2600
        - SL = 2585, Range = 15, TP = 2600 + 15 = 2615
        """
        oca_group = "ibkr_oca_bostp_789"
        long_trade = self._create_trade(
            301,
            "BUY",
            "STP",
            1,
            aux_price=2600.0,
            oca_group=oca_group,
            order_ref="BreakoutStop",
            status="Submitted",
        )
        short_trade = self._create_trade(
            302,
            "SELL",
            "STP",
            1,
            aux_price=2580.0,
            oca_group=oca_group,
            order_ref="BreakoutStop",
            status="Submitted",
        )
        self.trades = [long_trade, short_trade]
        self.trading._bostp_info[oca_group] = {
            "high_price": 2600.0,
            "low_price": 2580.0,
            "volume": 1,
            "longOrderId": 301,
            "shortOrderId": 302,
        }

        # User edits short order to 2585.0
        self.trading.edit_order(302, price=2585.0)
        self.assertEqual(self.trading._bostp_info[oca_group]["low_price"], 2585.0)

        long_trade.orderStatus.status = "Filled"
        short_trade.orderStatus.status = "Cancelled"

        fill_mock = MagicMock()
        fill_mock.execution.price = 2600.0
        fill_mock.execution.side = "BOT"
        fill_mock.execution.shares = 1

        self.trading._on_exec_details(long_trade, fill_mock)

        pos_obj = MagicMock()
        pos_obj.contract = self.mock_contract
        pos_obj.position = 1
        pos_obj.avgCost = 2600.0 * 5
        self.mock_ib.positions.return_value = [pos_obj]

        with patch.object(self.trading, "place_oca_bracket") as mock_place_oca:
            mock_place_oca.return_value = {"ocaGroup": "ibkr_oca_manual_999"}
            self.trading._on_position(pos_obj)

            mock_place_oca.assert_called_once()
            _, kwargs = mock_place_oca.call_args
            self.assertEqual(kwargs["stop_price"], 2585.0)  # Updated low price
            self.assertEqual(kwargs["limit_price"], 2615.0)  # 2600 + 15

        print("PASS: test_bostp_edit_price_before_fill")

    # ------------------------------------------------------------------
    # Live event order: IBKR delivers positionEvent BEFORE execDetailsEvent
    # (all 41 paper fills logged 2026-11-24..2026-12-23), so the fill is not
    # queued yet when the position opens.
    # ------------------------------------------------------------------

    def _place_bostp_pair(self, oca_group, long_id, short_id, high, low, volume=1):
        long_trade = self._create_trade(
            long_id,
            "BUY",
            "STP",
            volume,
            aux_price=high,
            oca_group=oca_group,
            order_ref="BreakoutStop",
        )
        short_trade = self._create_trade(
            short_id,
            "SELL",
            "STP",
            volume,
            aux_price=low,
            oca_group=oca_group,
            order_ref="BreakoutStop",
        )
        self.trades = [long_trade, short_trade]
        self.trading._bostp_info[oca_group] = {
            "high_price": high,
            "low_price": low,
            "volume": volume,
            "longOrderId": long_id,
            "shortOrderId": short_id,
        }
        return long_trade, short_trade

    def _position(self, position, price):
        pos_obj = MagicMock()
        pos_obj.contract = self.mock_contract
        pos_obj.position = position
        pos_obj.avgCost = price * 5  # contract multiplier is 5
        self.mock_ib.positions.return_value = [pos_obj]
        return pos_obj

    def _mirror_ib_cancel(self, status="PendingCancel"):
        """Like ib_async: cancelling a working order turns it into PendingCancel."""

        def cancel(order):
            for t in self.trades:
                if t.order is order and not t.isDone():
                    t.orderStatus.status = status

        self.mock_ib.cancelOrder.side_effect = cancel

    def _record_placed_orders(self):
        """Let ib.placeOrder create working trades, as the gateway would."""
        placed = []
        next_order_id = iter(range(900, 1000))

        def place(contract, order):
            if not order.orderId:
                order.orderId = next(next_order_id)
            trade = Trade(contract=contract, order=order)
            trade.orderStatus = OrderStatus(status="Submitted")
            self.trades.append(trade)
            placed.append(order)
            return trade

        self.mock_ib.placeOrder.side_effect = place
        return placed

    def test_short_bostp_fill_with_position_event_first_generates_bracket(self):
        """
        Sequence of the only live BO fill (2026-11-24 14:09:22):
        - Long BUY STP @ 2600.0 is cancelled by the OCA group
        - positionEvent: -1 @ 2580.0, while the filled SELL STP @ 2580.0
          still looks working and no execution details have arrived
        - Must place the BO bracket, not the default +-30 one:
          * SL Stop price: 2600.0 (opposite BO price)
          * TP Limit price: 2580 - 20 = 2560.0 (1x the breakout range)
        """
        long_trade, _short_trade = self._place_bostp_pair(
            "ibkr_oca_bostp_111", 401, 402, high=2600.0, low=2580.0
        )
        self._mirror_ib_cancel()
        long_trade.orderStatus.status = "Cancelled"
        pos_obj = self._position(-1, 2580.0)

        with patch.object(self.trading, "place_oca_bracket") as mock_place_oca:
            mock_place_oca.return_value = {"ocaGroup": "ibkr_oca_manual_999"}
            self.trading._on_position(pos_obj)

            mock_place_oca.assert_called_once()
            _, kwargs = mock_place_oca.call_args
            self.assertEqual(kwargs["action"], "BUY")
            self.assertEqual(kwargs["volume"], 1)
            self.assertEqual(kwargs["stop_price"], 2600.0)
            self.assertEqual(kwargs["limit_price"], 2560.0)

    def test_bostp_bracket_does_not_depend_on_the_synchronizer_cancel_request(self):
        """
        On the position event the synchronizer cancels "residual" BO-STP
        orders, and the order that just filled still looks working to it.
        The BO bracket must not depend on how that cancel request changes
        the local order status (here: straight to Cancelled).
        """
        long_trade, _short_trade = self._place_bostp_pair(
            "ibkr_oca_bostp_666", 451, 452, high=2600.0, low=2580.0
        )
        self._mirror_ib_cancel(status="Cancelled")
        long_trade.orderStatus.status = "Cancelled"
        pos_obj = self._position(-1, 2580.0)

        with patch.object(self.trading, "place_oca_bracket") as mock_place_oca:
            mock_place_oca.return_value = {"ocaGroup": "ibkr_oca_manual_999"}
            self.trading._on_position(pos_obj)

            mock_place_oca.assert_called_once()
            _, kwargs = mock_place_oca.call_args
            self.assertEqual(kwargs["stop_price"], 2600.0)
            self.assertEqual(kwargs["limit_price"], 2560.0)

    def test_short_bostp_fill_one_tick_worse_than_the_stop_is_recognised(self):
        """
        Short SELL STP @ 2580.0 fills one tick worse, at 2579.75:
          * SL Stop price: 2600.0 (opposite BO price)
          * TP Limit price: 2579.75 - 20 = 2559.75 (entry - 1x the range)
        """
        long_trade, _short_trade = self._place_bostp_pair(
            "ibkr_oca_bostp_777", 461, 462, high=2600.0, low=2580.0
        )
        self._mirror_ib_cancel()
        long_trade.orderStatus.status = "Cancelled"
        pos_obj = self._position(-1, 2579.75)

        with patch.object(self.trading, "place_oca_bracket") as mock_place_oca:
            mock_place_oca.return_value = {"ocaGroup": "ibkr_oca_manual_999"}
            self.trading._on_position(pos_obj)

            mock_place_oca.assert_called_once()
            _, kwargs = mock_place_oca.call_args
            self.assertEqual(kwargs["action"], "BUY")
            self.assertEqual(kwargs["stop_price"], 2600.0)
            self.assertEqual(kwargs["limit_price"], 2559.75)

    def test_bostp_prices_after_restart_come_from_the_filled_pair_only(self):
        """
        After a backend restart _bostp_info is empty and the prices are read
        from the orders. An older, finished BO pair of the same day
        (2650.0 / 2630.0) must not leak into the bracket of the pair that
        fills now (2600.0 / 2580.0):
          * SL Stop price: 2600.0
          * TP Limit price: 2580 - 20 = 2560.0
        """
        long_trade, _short_trade = self._place_bostp_pair(
            "ibkr_oca_bostp_888", 471, 472, high=2600.0, low=2580.0
        )
        self.trading._bostp_info.clear()
        older_pair = [
            self._create_trade(
                301,
                "BUY",
                "STP",
                1,
                aux_price=2650.0,
                oca_group="ibkr_oca_bostp_100",
                order_ref="BreakoutStop",
                status="Filled",
            ),
            self._create_trade(
                302,
                "SELL",
                "STP",
                1,
                aux_price=2630.0,
                oca_group="ibkr_oca_bostp_100",
                order_ref="BreakoutStop",
                status="Cancelled",
            ),
        ]
        self.trades = older_pair + self.trades
        self._mirror_ib_cancel()
        long_trade.orderStatus.status = "Cancelled"
        pos_obj = self._position(-1, 2580.0)

        with patch.object(self.trading, "place_oca_bracket") as mock_place_oca:
            mock_place_oca.return_value = {"ocaGroup": "ibkr_oca_manual_999"}
            self.trading._on_position(pos_obj)

            mock_place_oca.assert_called_once()
            _, kwargs = mock_place_oca.call_args
            self.assertEqual(kwargs["stop_price"], 2600.0)
            self.assertEqual(kwargs["limit_price"], 2560.0)

    def test_long_bostp_fill_with_position_event_first_uses_actual_entry_price(self):
        """
        Long BUY STP @ 2600.0 fills one tick worse, at 2600.25, and the
        position event comes first:
          * SL Stop price: 2580.0 (opposite BO price)
          * TP Limit price: 2600.25 + 20 = 2620.25 (entry + 1x the range)
        """
        _long_trade, short_trade = self._place_bostp_pair(
            "ibkr_oca_bostp_222", 411, 412, high=2600.0, low=2580.0, volume=2
        )
        self._mirror_ib_cancel()
        short_trade.orderStatus.status = "Cancelled"
        pos_obj = self._position(2, 2600.25)

        with patch.object(self.trading, "place_oca_bracket") as mock_place_oca:
            mock_place_oca.return_value = {"ocaGroup": "ibkr_oca_manual_999"}
            self.trading._on_position(pos_obj)

            mock_place_oca.assert_called_once()
            _, kwargs = mock_place_oca.call_args
            self.assertEqual(kwargs["action"], "SELL")
            self.assertEqual(kwargs["volume"], 2)
            self.assertEqual(kwargs["stop_price"], 2580.0)
            self.assertEqual(kwargs["limit_price"], 2620.25)

    def test_bostp_fill_with_position_event_first_places_one_bracket_only(self):
        """
        The execution details and a second position update (average cost now
        including commission) arrive after the bracket was placed from the
        first position event. They must not add a second bracket.
        """
        long_trade, short_trade = self._place_bostp_pair(
            "ibkr_oca_bostp_333", 421, 422, high=2600.0, low=2580.0
        )
        self._mirror_ib_cancel()
        placed = self._record_placed_orders()
        long_trade.orderStatus.status = "Cancelled"

        self.trading._on_position(self._position(-1, 2580.0))

        fill_mock = MagicMock()
        fill_mock.execution.price = 2580.0
        fill_mock.execution.side = "SLD"
        fill_mock.execution.shares = 1
        self.trading._on_exec_details(short_trade, fill_mock)
        short_trade.orderStatus.status = "Filled"
        self.trading._on_position(self._position(-1, 2579.88))

        self.assertEqual(
            [(o.action, o.orderType, o.totalQuantity) for o in placed],
            [("BUY", "LMT", 1), ("BUY", "STP", 1)],
        )
        tp_order, sl_order = placed
        self.assertEqual(tp_order.lmtPrice, 2560.0)
        self.assertEqual(sl_order.auxPrice, 2600.0)

    def test_market_entry_inside_pending_bostp_range_keeps_default_bracket(self):
        """
        A BO pair is pending (2600.0 / 2580.0) and the user buys at market
        inside the range, at 2590.0. No breakout was triggered, so the entry
        gets the default bracket: 2590 +- AUTO_OCA_OFFSET (30).
        """
        self._place_bostp_pair("ibkr_oca_bostp_444", 431, 432, high=2600.0, low=2580.0)
        self._mirror_ib_cancel()
        pos_obj = self._position(1, 2590.0)

        with patch.object(self.trading, "place_oca_bracket") as mock_place_oca:
            mock_place_oca.return_value = {"ocaGroup": "ibkr_oca_manual_999"}
            self.trading._on_position(pos_obj)

            mock_place_oca.assert_called_once()
            _, kwargs = mock_place_oca.call_args
            self.assertEqual(kwargs["action"], "SELL")
            self.assertEqual(kwargs["limit_price"], 2620.0)
            self.assertEqual(kwargs["stop_price"], 2560.0)

    def test_market_sell_inside_pending_bostp_range_keeps_default_bracket(self):
        """
        Same as above for the short side: a market sell at 2590.0 has not
        reached the short BO price (2580.0), so it gets 2590 +- 30.
        """
        self._place_bostp_pair("ibkr_oca_bostp_999", 481, 482, high=2600.0, low=2580.0)
        self._mirror_ib_cancel()
        pos_obj = self._position(-1, 2590.0)

        with patch.object(self.trading, "place_oca_bracket") as mock_place_oca:
            mock_place_oca.return_value = {"ocaGroup": "ibkr_oca_manual_999"}
            self.trading._on_position(pos_obj)

            mock_place_oca.assert_called_once()
            _, kwargs = mock_place_oca.call_args
            self.assertEqual(kwargs["action"], "BUY")
            self.assertEqual(kwargs["limit_price"], 2560.0)
            self.assertEqual(kwargs["stop_price"], 2620.0)

    def test_finished_bostp_pair_does_not_affect_a_later_market_entry(self):
        """
        An earlier BO pair is done (long filled, short cancelled) and that
        position was closed. A later market sell from flat at 2570.0, below
        the old short BO price, still gets the default bracket.
        """
        long_trade, short_trade = self._place_bostp_pair(
            "ibkr_oca_bostp_555", 441, 442, high=2600.0, low=2580.0
        )
        self._mirror_ib_cancel()
        long_trade.orderStatus.status = "Filled"
        short_trade.orderStatus.status = "Cancelled"
        pos_obj = self._position(-1, 2570.0)

        with patch.object(self.trading, "place_oca_bracket") as mock_place_oca:
            mock_place_oca.return_value = {"ocaGroup": "ibkr_oca_manual_999"}
            self.trading._on_position(pos_obj)

            mock_place_oca.assert_called_once()
            _, kwargs = mock_place_oca.call_args
            self.assertEqual(kwargs["action"], "BUY")
            self.assertEqual(kwargs["limit_price"], 2540.0)
            self.assertEqual(kwargs["stop_price"], 2600.0)


if __name__ == "__main__":
    unittest.main()
