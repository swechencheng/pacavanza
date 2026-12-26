import asyncio
import json
import logging
from typing import Dict, Any, List, Optional, Tuple

import pandas as pd
from datetime import datetime, timezone

from ib_async import (
    IB,
    Future,
    MarketOrder,
    StopOrder,
    LimitOrder,
    Trade,
)


from .base_trading import BaseAvanzaTrading, PROFIT_LOSS_RATIO
from pacavanza.config import IBKR_ACCOUNT

LOGGER = logging.getLogger("ibkr_trading")

# IBKR uses the maximum 32-bit signed integer value (2^31 -1) or 64-bit signed integer value (2^63 - 1) to indicate uninitialized/unset integer fields (like parentId or parentPermId).
IB_UNSET_INT = 2147483647
IB_UNSET_LONG = 9223372036854775807

# Auto-OCA: when a standalone limit order fills, place an OCA bracket
# with TP and SL this many points away from the fill price.
AUTO_OCA_OFFSET = 30

# Breakout Stop OCA: when one of the two stops fills, the take profit is placed
# this many breakout ranges (long stop price - short stop price) from the entry.
BOSTP_TP_RANGE_MULTIPLE = 1

# orderRef of a stop that closes only part of the open position. Unlike an SL/TP
# order, the synchronizer never enlarges it to the whole position.
PARTIAL_CLOSE_REF = "PartialClose"


class IbkrTrading(BaseAvanzaTrading):
    """
    IbkrTrading for OMXS30 futures via Interactive Brokers (ib_async).

    Uses ib_async to place Market, Stop, and Limit orders on IBKR.
    Inherits scheduling, bar computation, swing leg calculation, and
    cancellation logic from BaseAvanzaTrading.

    Position-aware order logic:
      - Checks existing position before placing stop orders.
      - Determines whether the order is: enter, close, scale-up, or
        close-and-reverse, then places the appropriate set of orders.
    """

    def __init__(
        self,
        ib: IB,
        contract: Future,
        recent_bars: Dict[str, List[Dict[str, Any]]],
        instrument_list: Dict[str, Any],
        metadata: Dict[str, Dict[str, Any]],
        logger: logging.Logger,
        bars_locks_map: Optional[Dict[str, asyncio.Lock]] = None,
        metadata_locks_map: Optional[Dict[str, asyncio.Lock]] = None,
        bars_map_lock: Optional[asyncio.Lock] = None,
        metadata_map_lock: Optional[asyncio.Lock] = None,
        loop: Optional[asyncio.AbstractEventLoop] = None,
    ):
        super().__init__(
            recent_bars=recent_bars,
            instrument_list=instrument_list,
            metadata=metadata,
            logger=logger,
            bars_locks_map=bars_locks_map,
            metadata_locks_map=metadata_locks_map,
            bars_map_lock=bars_map_lock,
            metadata_map_lock=metadata_map_lock,
            loop=loop,
        )
        self.ib = ib
        self.contract = contract
        self.order_placed_times = {}
        self.perm_id_to_parent_perm_id = {}
        self.perm_id_to_oca_group = {}
        # Queue of fills from standalone limit orders awaiting position update
        # to trigger auto-OCA.  Each entry: {price, side, volume, orderId}
        self._pending_entry_fills: List[Dict[str, Any]] = []
        # Track if we are currently flat to reliably trigger Auto-OCA
        # on the first fill, avoiding race conditions between execDetails and position events.
        self._is_flat = True
        self._last_position = 0
        self._last_avg_cost = 0.0
        # Track Breakout Stop OCA order parameters by ocaGroup: {high_price, low_price, volume}
        self._bostp_info: Dict[str, Dict[str, Any]] = {}

        # Subscribe to position updates from IBKR so that ib.positions()
        # is automatically populated and updated.
        # We must use client.reqPositions() instead of ib.reqPositions()
        # to avoid blocking the already-running asyncio event loop.
        self.ib.client.reqPositions()

    # --------------------------------------------------------------------------
    # Override: volume is numberOfContracts (not calculated from balance)
    # --------------------------------------------------------------------------

    def _calculate_volume_size(
        self, instrument_id: str, price: float, percentage: float
    ) -> int:
        """
        For IBKR futures, 'percentage' is repurposed as the numberOfContracts
        directly (an integer), since futures margin is broker-managed.
        """
        return int(percentage)

    # --------------------------------------------------------------------------
    # Order helper
    # --------------------------------------------------------------------------
    def _place_ib_order(self, order) -> Trade:
        if IBKR_ACCOUNT:
            order.account = IBKR_ACCOUNT
        return self.ib.placeOrder(self.contract, order)

    def _get_open_ib_trades(self) -> List[Trade]:
        trades = self.ib.openTrades()
        if IBKR_ACCOUNT:
            trades = [t for t in trades if t.order.account == IBKR_ACCOUNT]
        return trades

    # --------------------------------------------------------------------------
    # Position helpers
    # --------------------------------------------------------------------------

    def _get_signed_position(self) -> int:
        """
        Return signed position for the contract.
        Positive = long, negative = short, 0 = flat.
        """
        positions = self.ib.positions()
        for pos in positions:
            if IBKR_ACCOUNT and pos.account != IBKR_ACCOUNT:
                continue
            if pos.contract.conId == self.contract.conId:
                return int(pos.position)
        return 0

    def _get_instrument_position_size(self, instrument_id: str) -> int:
        """Query current position size (absolute) from IBKR for the contract."""
        return abs(self._get_signed_position())

    def _round_price(self, price: float) -> float:
        """Snap price to tick size to prevent IBKR from rejecting unrounded floats."""
        if price is None:
            return price
        tick = 0.25  # fallback
        if getattr(self, "instrument_list", None):
            first_instrument = next(iter(self.instrument_list.values()))
            tick = float(first_instrument.get("tick_size", 0.25))
        return round(price / tick) * tick

    def _find_existing_sl_order(self, closing_action: str) -> Optional[Trade]:
        """
        Find an existing SL (stop) order that is part of a bracket or OCA group
        and matches the given closing action (e.g., "SELL" for closing a long).

        Only returns SL orders whose parent entry has already filled (or OCA
        orders which have no parent). This avoids accidentally modifying an SL
        that protects a pending, unfilled entry.

        Returns the Trade object if found, None otherwise.
        """
        open_trades = self._get_open_ib_trades()
        LOGGER.info(
            f"_find_existing_sl_order: looking for {closing_action} SL among {len(open_trades)} open trades"
        )
        for t in open_trades:
            if t.contract.conId != self.contract.conId or not t.isActive():
                continue
            order = t.order
            if order.orderType != "STP":
                continue

            LOGGER.info(
                f"_find_existing_sl_order: evaluating STP order {order.orderId} with action {order.action}, parentId={getattr(order, 'parentId', 0)}, ocaGroup={getattr(order, 'ocaGroup', '')}"
            )

            if order.action != closing_action:
                LOGGER.info(
                    f"_find_existing_sl_order: skip order {order.orderId} due to action mismatch ({order.action} != {closing_action})"
                )
                continue
            if getattr(order, "orderRef", "") == PARTIAL_CLOSE_REF:
                LOGGER.info(
                    f"_find_existing_sl_order: skip order {order.orderId} because it only closes part of the position"
                )
                continue
            # Must belong to a bracket (parentId/parentPermId) or OCA group
            parent_id = getattr(order, "parentId", 0)
            if parent_id == IB_UNSET_INT:
                parent_id = 0

            parent_perm = getattr(order, "parentPermId", 0)
            if parent_perm in (IB_UNSET_INT, IB_UNSET_LONG):
                parent_perm = 0

            oca_group = getattr(order, "ocaGroup", "")
            # Check if this order is an active parent entry order (protecting a reversal)
            is_parent_entry = any(
                getattr(ct.order, "parentId", 0) == order.orderId
                for ct in open_trades
                if ct is not t
            )
            if is_parent_entry:
                LOGGER.info(
                    f"_find_existing_sl_order: skip order {order.orderId} because it is a parent entry order"
                )
                continue

            # For bracket children, only consider SL whose parent is filled
            parent_trade = None
            if parent_id != 0:
                parent_trade = next(
                    (pt for pt in open_trades if pt.order.orderId == parent_id),
                    None,
                )
            if not parent_trade and parent_perm != 0:
                parent_trade = next(
                    (pt for pt in open_trades if pt.order.permId == parent_perm),
                    None,
                )

            # Parent still active → SL protects a pending entry, skip
            if parent_trade and parent_trade.isActive():
                LOGGER.info(
                    f"_find_existing_sl_order: skip order {order.orderId} because parent {parent_trade.order.orderId} is still active"
                )
                continue

            LOGGER.info(
                f"_find_existing_sl_order: FOUND matching SL order {order.orderId}"
            )
            return t

        LOGGER.info(f"_find_existing_sl_order: no matching SL found")
        return None

    def _sync_sl_tp_volume(self, settled: bool = False) -> None:
        """
        Synchronize the volume of all active SL and TP orders
        to match the current position size.

        settled=True is passed by the delayed re-check, when all events of a
        fill have arrived. Only then is an oversized partial-close stop
        reduced: right after a position update, the stop that caused the update
        still looks working.

        When position is 0 (flat), cancels orphaned orders while protecting
        any pending bracket entries (active parents and their children).
        This handles position reversals where position momentarily hits 0
        between closing the old position and filling the new entry.
        After bracket/OCA modifications, IBKR may strip group/parent metadata,
        so detection must be robust.

        When position is non-zero, selectively identifies SL/TP orders via
        ocaGroup/parentId/parentPermId and adjusts their volume.
        """
        signed_pos = self._get_signed_position()
        abs_pos = abs(signed_pos)
        closing_action = "SELL" if signed_pos > 0 else "BUY"

        open_trades = self._get_open_ib_trades()
        contract_trades = [
            t
            for t in open_trades
            if t.contract.conId == self.contract.conId and t.isActive()
        ]
        LOGGER.info(
            f"Sync: signed_pos={signed_pos}, abs_pos={abs_pos}, "
            f"active_contract_trades={len(contract_trades)}"
        )

        # ── Position is FLAT: cancel orphaned orders but protect pending entries ──
        if abs_pos == 0:
            # Build a set of order IDs that are part of a pending bracket entry or breakout stop OCA.
            # These are: (a) active parent entry orders, (b) their children,
            # and (c) pending BreakoutStop OCA orders.
            # During a position reversal (e.g., close LONG + enter SHORT),
            # position momentarily hits 0 after the close leg fills. We must
            # NOT cancel the bracket entry for the new direction.
            protected_ids: set = set()
            now = datetime.now(timezone.utc)
            for t in contract_trades:
                # Protect Breakout Stop OCA orders while position is flat
                if getattr(t.order, "orderRef", "") == "BreakoutStop" or getattr(
                    t.order, "ocaGroup", ""
                ).startswith("ibkr_oca_bostp_"):
                    protected_ids.add(t.order.orderId)

                # An active parent entry order: its children reference its orderId.
                # Check if any other trade's parentId points to this order.
                is_parent = any(
                    getattr(ct.order, "parentId", 0) == t.order.orderId
                    for ct in contract_trades
                    if ct is not t
                )
                if is_parent:
                    protected_ids.add(t.order.orderId)
                    # Also protect all children of this parent
                    for ct in contract_trades:
                        if getattr(ct.order, "parentId", 0) == t.order.orderId:
                            protected_ids.add(ct.order.orderId)

                # Check if this is a child whose parent was RECENTLY filled.
                # During a reversal, the close order might drop position to 0
                # exactly as the parent fills, so the parent is no longer active.
                # We protect the children for 2 seconds to allow the final position
                # update to arrive. If position stays 0, the delayed sync will cancel them.
                parent_id = getattr(t.order, "parentId", 0)
                if parent_id != 0:
                    parent_trade = next(
                        (
                            pt
                            for pt in self.ib.trades()
                            if pt.order.orderId == parent_id
                        ),
                        None,
                    )
                    if parent_trade and parent_trade.orderStatus.status == "Filled":
                        for entry in reversed(parent_trade.log):
                            if entry.status == "Filled":
                                if (now - entry.time).total_seconds() < 2.0:
                                    protected_ids.add(t.order.orderId)
                                    # Ensure we check again after the 2-second protection expires
                                    self._schedule_delayed_sync()
                                break

            cancelled_count = 0
            for t in contract_trades:
                if t.order.orderId in protected_ids:
                    LOGGER.info(
                        f"Sync: Position is FLAT but PROTECTING pending entry/bracket "
                        f"orderId={t.order.orderId} action={t.order.action} "
                        f"type={t.order.orderType} ref='{getattr(t.order, 'orderRef', '')}'"
                    )
                    continue
                LOGGER.info(
                    f"Sync: Position is FLAT, cancelling orderId={t.order.orderId} "
                    f"action={t.order.action} type={t.order.orderType} "
                    f"oca='{getattr(t.order, 'ocaGroup', '')}'"
                )
                self.ib.cancelOrder(t.order)
                cancelled_count += 1
            if cancelled_count > 0:
                LOGGER.info(
                    f"Sync: Cancelled {cancelled_count} orders (position is FLAT, "
                    f"protected {len(protected_ids)} pending entry/bracket orders)"
                )
            return

        # ── Position is non-zero: selectively sync SL/TP orders ──
        cancelled_count = 0
        for t in contract_trades:
            # If position is active, any residual BreakoutStop entry order must be cancelled immediately
            if getattr(t.order, "orderRef", "") == "BreakoutStop" or getattr(
                t.order, "ocaGroup", ""
            ).startswith("ibkr_oca_bostp_"):
                LOGGER.info(
                    f"Sync: Position is active ({signed_pos}), cancelling residual BreakoutStop orderId={t.order.orderId}"
                )
                self.ib.cancelOrder(t.order)
                cancelled_count += 1
                continue
            if getattr(t.order, "orderRef", "") == PARTIAL_CLOSE_REF:
                # A partial-close stop keeps its own quantity: it is never
                # enlarged to the whole position like an SL/TP order. It is only
                # reduced when the position became smaller than the stop, so
                # that it cannot reverse the position.
                if t.order.action != closing_action:
                    LOGGER.info(
                        f"Sync: Wrong direction, cancelling partial-close orderId={t.order.orderId}"
                    )
                    self.ib.cancelOrder(t.order)
                    cancelled_count += 1
                elif t.order.totalQuantity > abs_pos and not settled:
                    # This stop may be the one that has just filled (its
                    # execution details arrive after the position update), so
                    # do not modify it now. The delayed re-check decides.
                    LOGGER.info(
                        f"Sync: partial-close orderId={t.order.orderId} "
                        f"({t.order.totalQuantity}) exceeds the position "
                        f"({abs_pos}), re-checking shortly"
                    )
                    self._schedule_delayed_sync()
                elif t.order.totalQuantity > abs_pos:
                    LOGGER.info(
                        f"Sync: Capping partial-close orderId={t.order.orderId} "
                        f"volume {t.order.totalQuantity} -> {abs_pos}"
                    )
                    try:
                        self.edit_order(t.order.orderId, quantity=abs_pos)
                    except Exception as e:
                        LOGGER.error(
                            f"Sync: Failed to cap orderId={t.order.orderId}: {e}"
                        )
                continue
            parent_id = getattr(t.order, "parentId", 0)
            if parent_id == IB_UNSET_INT:
                parent_id = 0

            parent_perm = getattr(t.order, "parentPermId", 0)
            if parent_perm in (IB_UNSET_INT, IB_UNSET_LONG):
                parent_perm = 0

            # Identify if this is a closing SL or TP.
            # An active order is an SL or TP for the current position if:
            # 1. It has an ocaGroup, parentId/parentPermId, or orderRef ('BracketTP', 'BracketSL', etc.), OR
            # 2. It is an opposite-direction order (action == closing_action) with type in (STP, STP LMT, LMT),
            #    provided it is not an active parent entry order (which protects an unfilled entry/reversal).
            is_parent_entry = any(
                getattr(ct.order, "parentId", 0) == t.order.orderId
                for ct in contract_trades
                if ct is not t
            )
            if is_parent_entry:
                continue

            is_sl_tp = False
            if t.order.ocaGroup:
                is_sl_tp = True
            elif parent_id != 0 or parent_perm != 0:
                is_sl_tp = True
            elif getattr(t.order, "orderRef", "") in (
                "BracketTP",
                "BracketSL",
                "TakeProfit",
                "StopLoss",
            ):
                is_sl_tp = True
            elif t.order.action == closing_action and t.order.orderType in (
                "STP",
                "STP LMT",
                "LMT",
            ):
                is_sl_tp = True

            if not is_sl_tp:
                LOGGER.debug(
                    f"Sync: Skipping orderId={t.order.orderId} "
                    f"(not SL/TP: oca='{t.order.ocaGroup}', parentId={parent_id}, parentPerm={parent_perm})"
                )
                continue

            LOGGER.debug(
                f"Sync: Examining SL/TP orderId={t.order.orderId}, "
                f"action={t.order.action}, type={t.order.orderType}, "
                f"oca='{t.order.ocaGroup}', parentId={parent_id}, parentPerm={parent_perm}"
            )

            # Check if this child's parent is still active. If so, it protects an unfilled entry,
            # NOT the current position. Do not sync or cancel it yet.
            parent_trade = None
            if parent_id != 0:
                parent_trade = next(
                    (pt for pt in open_trades if pt.order.orderId == parent_id), None
                )
            if not parent_trade and parent_perm != 0:
                parent_trade = next(
                    (pt for pt in open_trades if pt.order.permId == parent_perm), None
                )

            if parent_trade and parent_trade.isActive():
                LOGGER.debug(
                    f"Sync: Ignoring child orderId={t.order.orderId} because "
                    f"parent is still active."
                )
                continue

            # If position is non-zero, check direction
            if t.order.action != closing_action:
                LOGGER.info(
                    f"Sync: Wrong direction, cancelling SL/TP orderId={t.order.orderId}"
                )
                self.ib.cancelOrder(t.order)
                cancelled_count += 1
                continue

            # Right direction, update volume if different
            if t.order.totalQuantity != abs_pos:
                LOGGER.info(
                    f"Sync: Updating SL/TP orderId={t.order.orderId} volume {t.order.totalQuantity} -> {abs_pos}"
                )
                try:
                    self.edit_order(t.order.orderId, quantity=abs_pos)
                except Exception as e:
                    LOGGER.error(
                        f"Sync: Failed to update orderId={t.order.orderId}: {e}"
                    )

    # --------------------------------------------------------------------------
    # Bear swing leg calculation (symmetric to bull leg in base)
    # --------------------------------------------------------------------------

    def _find_consecutive_bear_leg_high_from_snapshot(
        self, lst: List[Dict[str, Any]], end_index: Optional[int] = None
    ) -> float:
        """
        Return high price of consecutive bear bar(s) ending at end_index.
        Bear bar: close < open.
        If none found, return high of the bar at end_index (fallback).
        """
        if not lst:
            raise Exception("No bar data available for instrument")

        if end_index is None:
            end_index = len(lst) - 1

        end_index = min(end_index, len(lst) - 1)
        if end_index < 0:
            raise Exception("No completed bars")

        df = pd.DataFrame(
            {
                "open": [b["open"] for b in lst],
                "high": [b["high"] for b in lst],
                "low": [b["low"] for b in lst],
                "close": [b["close"] for b in lst],
            }
        )

        # Bear bars: close < open
        bear_mask = df["close"] < df["open"]

        i = end_index
        bear_indices = []
        while i >= 0 and bear_mask.iloc[i]:
            bear_indices.append(i)
            i -= 1
        LOGGER.debug(f"Bear leg indices: {json.dumps(bear_indices)}")

        if not bear_indices:
            return float(lst[end_index]["high"])
        highs = [lst[idx]["high"] for idx in bear_indices]
        return float(max(highs))

    # --------------------------------------------------------------------------
    # Override: market prices from redis metadata
    # --------------------------------------------------------------------------

    async def _get_market_buy_price(self, instrument_id: str) -> Optional[float]:
        """Buy price = last sell (ask) from redis metadata."""
        meta = await self._get_metadata_snapshot(instrument_id)
        for key in ("last_sell", "lastAsk", "ask", "last_ask"):
            if meta.get(key) is not None:
                try:
                    return float(meta[key])
                except Exception:
                    pass
        lst = await self._get_snapshot(instrument_id)
        if lst:
            return float(lst[-1]["close"])
        return None

    async def _get_market_sell_price(self, instrument_id: str) -> Optional[float]:
        """Sell price = last buy (bid) from redis metadata."""
        meta = await self._get_metadata_snapshot(instrument_id)
        for key in ("last_buy", "lastBid", "bid", "last_bid"):
            if meta.get(key) is not None:
                try:
                    return float(meta[key])
                except Exception:
                    pass
        lst = await self._get_snapshot(instrument_id)
        if lst:
            return float(lst[-1]["close"])
        return None

    # --------------------------------------------------------------------------
    # Subclass hook implementations: trigger/limit calculation
    # --------------------------------------------------------------------------

    def _compute_buy_stop_trigger_and_limit(
        self,
        high_last: float,
        tick: float,
        tick_coeff: float,
    ) -> tuple:
        """
        IBKR buy stop:
        - stop_price = high_last + tick (1 tick above high)
        - limit_price = stop_price (not used for pure stop orders on IBKR)
        - trigger_on_mm = False
        """
        stop_price = round(high_last + tick, 2)
        return stop_price, stop_price, False

    def _compute_sell_stop_trigger_and_limit(
        self,
        trigger_price: float,
        tick: float,
        tick_coeff: float,
    ) -> tuple:
        """
        IBKR sell stop:
        - trigger = trigger_price (already computed by caller)
        - limit = trigger (not used for pure stop orders on IBKR)
        - trigger_on_mm = False
        """
        return trigger_price, trigger_price, False

    def _compute_take_profit_limit(
        self,
        take_profit: float,
        tick: float,
    ) -> tuple:
        """
        IBKR take-profit:
        - limit = take_profit
        - trigger_on_mm = False
        """
        return take_profit, False

    # --------------------------------------------------------------------------
    # Bracket order helper
    # --------------------------------------------------------------------------

    def _place_bracket_stop_entry(
        self,
        action: str,
        volume: int,
        stop_price: float,
        sl_price: float,
        tp_price: float,
    ) -> Trade:
        """
        Place a bracket order: parent stop entry + attached SL and TP children.

        The SL and TP are child orders (parentId = parent.orderId) so they only
        become active after the parent entry order fills. This is the proper IBKR
        bracket pattern (equivalent to attaching SL/TP in TWS).

        Args:
            action: 'BUY' or 'SELL' for the entry direction.
            volume: number of contracts.
            stop_price: trigger price for the parent stop entry.
            sl_price: stop-loss price (opposite direction stop).
            tp_price: take-profit price (opposite direction limit).

        Returns:
            The parent Trade object.
        """
        opposite = "SELL" if action == "BUY" else "BUY"

        # Pre-assign order IDs in the same sequence as placement: parent → TP → SL
        parent_id = self.ib.client.getReqId()
        tp_id = self.ib.client.getReqId()
        sl_id = self.ib.client.getReqId()

        # Parent entry: stop order, don't transmit yet
        parent = StopOrder(action, volume, self._round_price(stop_price), tif="DAY")
        parent.orderId = parent_id
        parent.transmit = False

        # Take-profit child: limit order (placed second, don't transmit yet)
        tp_order = LimitOrder(opposite, volume, self._round_price(tp_price), tif="DAY")
        tp_order.orderId = tp_id
        tp_order.parentId = parent_id
        tp_order.orderRef = "BracketTP"
        tp_order.transmit = False

        # Stop-loss child: stop order (placed last, transmit=True triggers the whole group)
        sl_order = StopOrder(opposite, volume, self._round_price(sl_price), tif="DAY")
        sl_order.orderId = sl_id
        sl_order.parentId = parent_id
        sl_order.orderRef = "BracketSL"
        sl_order.transmit = True  # transmit all orders in the bracket

        # Note: Do NOT attach IB.oneCancelsAll to bracket children.
        # IBKR TWS natively handles the bracket OCA relationship via parentId.
        # Explicitly setting ocaGroup/ocaType causes TWS to reject subsequent
        # modifications with Error 10326 ("OCA group revision is not allowed").

        parent_trade = self._place_ib_order(parent)
        LOGGER.info(
            f"Bracket parent {action} STOP: orderId={parent_id}, "
            f"stopPrice={stop_price}"
        )
        tp_trade = self._place_ib_order(tp_order)
        LOGGER.info(
            f"Bracket child {opposite} LIMIT (TP): orderId={tp_id}, "
            f"parentId={parent_id}, limitPrice={tp_price}"
        )
        sl_trade = self._place_ib_order(sl_order)
        LOGGER.info(
            f"Bracket child {opposite} STOP (SL): orderId={sl_id}, "
            f"parentId={parent_id}, stopPrice={sl_price}"
        )
        return parent_trade

    # --------------------------------------------------------------------------
    # Partial close helper
    # --------------------------------------------------------------------------

    def _working_partial_close_stops(self, closing_action: str) -> List[Trade]:
        """Return the working partial-close stops in the given direction."""
        return [
            t
            for t in self._get_open_ib_trades()
            if t.contract.conId == self.contract.conId
            and t.isActive()
            and getattr(t.order, "orderRef", "") == PARTIAL_CLOSE_REF
            and t.order.action == closing_action
        ]

    def _cancel_partial_close_stops(self, closing_action: str) -> None:
        """
        Cancel the working partial-close stops in the given direction.

        A stop for the whole position (full close or close-and-reverse)
        supersedes them: left working, both would trigger and trade more
        contracts than the position holds.
        """
        for t in self._working_partial_close_stops(closing_action):
            LOGGER.info(
                f"Cancelling partial-close stop orderId={t.order.orderId}: "
                f"superseded by a stop for the whole position"
            )
            self.ib.cancelOrder(t.order)

    def _place_partial_close_stop(
        self, closing_action: str, volume: int, stop_price: float
    ) -> None:
        """
        Close `volume` contracts of a larger position with a standalone stop.

        The position's SL/TP orders are left alone; once the stop fills,
        _sync_sl_tp_volume() shrinks them to the remaining position. A
        partial-close stop that is already working is adjusted instead of
        adding a second one, like the stop loss in the full-close scenario.
        """
        new_price = self._round_price(stop_price)
        existing = next(iter(self._working_partial_close_stops(closing_action)), None)
        if existing:
            LOGGER.info(
                f"Partial close: adjusting existing stop orderId="
                f"{existing.order.orderId} to volume={volume}, price={new_price}"
            )
            self.edit_order(existing.order.orderId, price=new_price, quantity=volume)
            return
        order = StopOrder(closing_action, volume, new_price, tif="DAY")
        order.orderRef = PARTIAL_CLOSE_REF
        trade = self._place_ib_order(order)
        LOGGER.info(
            f"Placed {closing_action} STOP (partial close) via IBKR: "
            f"orderId={trade.order.orderId}, volume={volume}, stopPrice={new_price}"
        )

    # --------------------------------------------------------------------------
    # Override: broker-specific order execution hooks (ib_async)
    # Position-aware logic for buy stop and sell stop.
    # --------------------------------------------------------------------------

    async def place_market_buy(
        self,
        instrument_id: str,
        percentage: Optional[float] = None,
        number_of_contracts: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Override base_trading.py to support explicit contract sizes for IBKR."""
        info = self._get_instrument_info(instrument_id)
        if number_of_contracts is not None:
            volume = number_of_contracts
        elif percentage is not None:
            price = await self._get_market_buy_price(instrument_id)
            if price is None:
                raise Exception("No price data available")
            volume = self._calculate_volume_size(instrument_id, price, percentage)
        else:
            raise ValueError(
                "Either percentage or number_of_contracts must be provided"
            )

        order = {
            "side": "buy",
            "type": "market",
            "instrument": instrument_id,
            "volume": volume,
            "note": "ibkr market buy",
        }
        trade = self._execute_market_buy_order(instrument_id, info, 0.0, volume)
        order["broker_order_id"] = str(trade.order.orderId)
        order["timestamp"] = datetime.now(timezone.utc).isoformat()
        self._log_order(order)
        return order

    async def place_market_sell(
        self, instrument_id: str, number_of_contracts: Optional[int] = None
    ) -> Dict[str, Any]:
        """Override base_trading.py to support IBKR specifically."""
        info = self._get_instrument_info(instrument_id)
        if number_of_contracts is not None:
            volume = number_of_contracts
        else:
            signed_pos = self._get_signed_position()
            if signed_pos == 0:
                raise Exception("No position found")
            volume = abs(signed_pos)

        order = {
            "side": "sell",
            "type": "market",
            "instrument": instrument_id,
            "volume": volume,
            "note": "ibkr market sell",
        }
        trade = self._execute_market_sell_order(instrument_id, info, 0.0, volume)
        order["broker_order_id"] = str(trade.order.orderId)
        order["timestamp"] = datetime.now(timezone.utc).isoformat()
        self._log_order(order)
        return order

    def _execute_market_buy_order(
        self, instrument_id: str, info: Dict[str, Any], price: float, volume: int
    ) -> Any:
        """Place a market buy order via IBKR."""
        order = MarketOrder("BUY", volume, tif="DAY")
        trade = self._place_ib_order(order)
        LOGGER.info(
            f"Placed market BUY order via IBKR: "
            f"orderId={trade.order.orderId}, status={trade.orderStatus.status}"
        )
        return trade

    def _execute_market_sell_order(
        self, instrument_id: str, info: Dict[str, Any], price: float, volume: int
    ) -> Any:
        """Place a market sell order via IBKR."""
        order = MarketOrder("SELL", volume, tif="DAY")
        trade = self._place_ib_order(order)
        LOGGER.info(
            f"Placed market SELL order via IBKR: "
            f"orderId={trade.order.orderId}, status={trade.orderStatus.status}"
        )
        return trade

    def _execute_buy_stop_orders(
        self,
        instrument_id: str,
        info: Dict[str, Any],
        volume: int,
        stop_price: float,
        limit_price: float,
        trigger_on_mm: bool,
        sell_stop_price: float,
        sell_limit: float,
        sell_trigger_on_mm: bool,
        take_profit: float,
        tp_limit: float,
        tp_trigger_on_mm: bool,
        tick: float,
        tick_coeff: float,
    ) -> None:
        """
        Position-aware buy stop execution via IBKR.

        Scenarios based on existing position:
        1. Flat (no position) → Enter long: bracket order (stop + SL + TP)
        2. Long (same direction) → Scale up: stop + standalone SL/TP (reuse prices)
        3. Short, abs(pos) == volume → Close short: stop only
        4. Short, abs(pos) < volume → Close + enter long: bracket for full
           volume with SL/TP for net (volume - abs(pos)) contracts
        5. Short, abs(pos) > volume → Close part of the short: stop only
        """
        signed_pos = self._get_signed_position()
        LOGGER.info(
            f"Buy stop: volume={volume}, signed_pos={signed_pos}, "
            f"stop_price={stop_price}"
        )

        if signed_pos < 0 and 0 < volume < abs(signed_pos):
            # Scenario 5: Close part of the short — standalone stop only
            LOGGER.info(
                f"Buy stop: closing {volume} of {abs(signed_pos)} short contracts"
            )
            self._place_partial_close_stop("BUY", volume, stop_price)
            return

        if signed_pos < 0 and volume >= abs(signed_pos):
            # Scenarios 3 and 4 close the whole short: a pending partial-close
            # stop would buy on top of that.
            self._cancel_partial_close_stops("BUY")

        if signed_pos < 0 and abs(signed_pos) == volume:
            # Scenario 3: Close short — standalone stop only, no SL/TP
            # Check if there is an existing SL order (from bracket/OCA) to adjust
            existing_sl = self._find_existing_sl_order("BUY")
            if existing_sl:
                new_price = self._round_price(stop_price)
                LOGGER.info(
                    f"Buy stop: adjusting existing SL orderId="
                    f"{existing_sl.order.orderId} price to {new_price}"
                )
                self.edit_order(existing_sl.order.orderId, price=new_price)
                return
            LOGGER.info("Buy stop: closing short position (exact match)")
            order = StopOrder("BUY", volume, self._round_price(stop_price), tif="DAY")
            order.orderRef = "CloseOnly"
            trade = self._place_ib_order(order)
            LOGGER.info(
                f"Placed buy STOP (close short) via IBKR: "
                f"orderId={trade.order.orderId}, stopPrice={stop_price}"
            )
            return

        if signed_pos > 0:
            # Scenario 2: Scale up long — standalone stop only
            LOGGER.info("Buy stop: scaling up long position")
            order = StopOrder("BUY", volume, self._round_price(stop_price), tif="DAY")
            order.orderRef = "ScaleUp"
            trade = self._place_ib_order(order)
            LOGGER.info(
                f"Placed buy STOP (scale up) via IBKR: "
                f"orderId={trade.order.orderId}, stopPrice={stop_price}"
            )
            return

        if signed_pos < 0 and abs(signed_pos) < volume:
            # Scenario 4: Close short + enter long
            close_volume = abs(signed_pos)
            net_volume = volume - close_volume
            LOGGER.info(
                f"Buy stop: close short ({close_volume}) + "
                f"enter long ({net_volume})"
            )
            # 1. Close existing short or adjust existing SL
            existing_sl = self._find_existing_sl_order("BUY")
            if existing_sl:
                new_price = self._round_price(stop_price)
                LOGGER.info(
                    f"Buy stop: adjusting existing SL orderId="
                    f"{existing_sl.order.orderId} price to {new_price}"
                )
                self.edit_order(existing_sl.order.orderId, price=new_price)
            else:
                close_order = StopOrder(
                    "BUY", close_volume, self._round_price(stop_price), tif="DAY"
                )
                close_order.orderRef = "CloseOnly"
                close_trade = self._place_ib_order(close_order)
                LOGGER.info(
                    f"Placed buy STOP (close short) via IBKR: "
                    f"orderId={close_trade.order.orderId}, "
                    f"volume={close_volume}, stopPrice={stop_price}"
                )
            # 2. Enter new long with bracket SL/TP
            self._place_bracket_stop_entry(
                action="BUY",
                volume=net_volume,
                stop_price=stop_price,
                sl_price=sell_stop_price,
                tp_price=tp_limit,
            )
            return

        # Scenario 1: Flat — enter long with bracket (stop + SL + TP)
        LOGGER.info("Buy stop: entering new long position")
        self._place_bracket_stop_entry(
            action="BUY",
            volume=volume,
            stop_price=stop_price,
            sl_price=sell_stop_price,
            tp_price=tp_limit,
        )

    def _execute_sell_stop_order(
        self,
        instrument_id: str,
        info: Dict[str, Any],
        volume: int,
        stop_price: float,
        sell_limit: float,
        sell_trigger_on_mm: bool,
    ) -> None:
        """
        Position-aware sell stop execution via IBKR.

        Scenarios based on existing position:
        1. Flat (no position) → Enter short: bracket order (stop + SL + TP)
        2. Short (same direction) → Scale up: stop + standalone SL/TP (reuse prices)
        3. Long, pos == volume → Close long: stop only
        4. Long, pos < volume → Close + enter short: bracket for full volume
           with SL/TP for net (volume - pos) contracts
        5. Long, pos > volume → Close part of the long: stop only

        For short entries, SL/TP are computed from bar data:
        - SL (buy stop) = swing_high + tick (consecutive bear bars)
        - TP (buy limit) = low - PROFIT_LOSS_RATIO * (swing_high - low) + tick
        """
        signed_pos = self._get_signed_position()
        tick = self._get_tick_size(instrument_id)
        LOGGER.info(
            f"Sell stop: volume={volume}, signed_pos={signed_pos}, "
            f"stop_price={stop_price}"
        )

        if signed_pos > 0 and 0 < volume < signed_pos:
            # Scenario 5: Close part of the long — standalone stop only
            LOGGER.info(f"Sell stop: closing {volume} of {signed_pos} long contracts")
            self._place_partial_close_stop("SELL", volume, stop_price)
            return

        if signed_pos > 0 and volume >= signed_pos:
            # Scenarios 3 and 4 close the whole long: a pending partial-close
            # stop would sell on top of that.
            self._cancel_partial_close_stops("SELL")

        if signed_pos > 0 and signed_pos == volume:
            # Scenario 3: Close long — standalone stop only, no SL/TP
            # Check if there is an existing SL order (from bracket/OCA) to adjust
            existing_sl = self._find_existing_sl_order("SELL")
            if existing_sl:
                new_price = self._round_price(stop_price)
                LOGGER.info(
                    f"Sell stop: adjusting existing SL orderId="
                    f"{existing_sl.order.orderId} price to {new_price}"
                )
                self.edit_order(existing_sl.order.orderId, price=new_price)
                return
            LOGGER.info("Sell stop: closing long position (exact match)")
            order = StopOrder("SELL", volume, self._round_price(stop_price), tif="DAY")
            order.orderRef = "CloseOnly"
            trade = self._place_ib_order(order)
            LOGGER.info(
                f"Placed sell STOP (close long) via IBKR: "
                f"orderId={trade.order.orderId}, stopPrice={stop_price}"
            )
            return

        if signed_pos < 0:
            # Scenario 2: Scale up short — standalone stop only
            LOGGER.info("Sell stop: scaling up short position")
            order = StopOrder("SELL", volume, self._round_price(stop_price), tif="DAY")
            order.orderRef = "ScaleUp"
            trade = self._place_ib_order(order)
            LOGGER.info(
                f"Placed sell STOP (scale up) via IBKR: "
                f"orderId={trade.order.orderId}, stopPrice={stop_price}"
            )
            return

        # For flat or close+enter, compute SL/TP for the short entry
        sl_price, tp_price = self._compute_short_entry_sl_tp(
            instrument_id, stop_price, tick
        )

        if signed_pos > 0 and signed_pos < volume:
            # Scenario 4: Close long + enter short
            close_volume = signed_pos
            net_volume = volume - close_volume
            LOGGER.info(
                f"Sell stop: close long ({close_volume}) + "
                f"enter short ({net_volume})"
            )
            # 1. Close existing long or adjust existing SL
            existing_sl = self._find_existing_sl_order("SELL")
            if existing_sl:
                new_price = self._round_price(stop_price)
                LOGGER.info(
                    f"Sell stop: adjusting existing SL orderId="
                    f"{existing_sl.order.orderId} price to {new_price}"
                )
                self.edit_order(existing_sl.order.orderId, price=new_price)
            else:
                close_order = StopOrder(
                    "SELL", close_volume, self._round_price(stop_price), tif="DAY"
                )
                close_order.orderRef = "CloseOnly"
                close_trade = self._place_ib_order(close_order)
                LOGGER.info(
                    f"Placed sell STOP (close long) via IBKR: "
                    f"orderId={close_trade.order.orderId}, "
                    f"volume={close_volume}, stopPrice={stop_price}"
                )
            # 2. Enter new short with bracket SL/TP
            self._place_bracket_stop_entry(
                action="SELL",
                volume=net_volume,
                stop_price=stop_price,
                sl_price=sl_price,
                tp_price=tp_price,
            )
            return

        # Scenario 1: Flat — enter short with bracket
        LOGGER.info("Sell stop: entering new short position")
        self._place_bracket_stop_entry(
            action="SELL",
            volume=volume,
            stop_price=stop_price,
            sl_price=sl_price,
            tp_price=tp_price,
        )

    def _compute_short_entry_sl_tp(
        self, instrument_id: str, stop_price: float, tick: float
    ) -> Tuple[float, float]:
        """
        Compute SL and TP prices for a new short entry.

        - SL (buy stop) = high of consecutive bear swing leg + tick
        - TP (buy limit) = stop_price - PROFIT_LOSS_RATIO * distance + tick
          where distance = swing_high - low_last (from last completed bar)

        Uses synchronous access to recent_bars (safe because the caller's
        async task already holds a consistent view of the bars).
        """
        lst = list(self.recent_bars.get(instrument_id, []))
        if not lst:
            raise Exception("No bar data available for short entry SL/TP")

        last_idx = self._last_completed_index_from_snapshot(lst)
        if last_idx is None:
            raise Exception("No completed bar for short entry SL/TP")

        last_bar = lst[last_idx]
        low_last = float(last_bar["low"])

        try:
            swing_high = self._find_consecutive_bear_leg_high_from_snapshot(
                lst, end_index=last_idx
            )
        except Exception:
            swing_high = float(last_bar["high"])

        sl_price = round(swing_high + tick, 2)
        distance = swing_high - low_last
        tp_price = round(low_last - PROFIT_LOSS_RATIO * distance + tick, 2)

        LOGGER.info(
            f"Short entry SL/TP: swing_high={swing_high}, low_last={low_last}, "
            f"sl_price={sl_price}, tp_price={tp_price}"
        )
        return sl_price, tp_price

    # --------------------------------------------------------------------------
    # Override: Avanza-specific methods that don't apply to IBKR
    # --------------------------------------------------------------------------

    def delete_stop_losses(self, instrument_id: str) -> None:
        """Cancel all open stop orders for the contract via IBKR."""
        open_trades = self._get_open_ib_trades()
        for t in open_trades:
            if (
                t.contract.conId == self.contract.conId
                and t.order.orderType in ("STP", "STP LMT")
                and t.isActive()
            ):
                LOGGER.info(f"Cancelling IBKR stop order: orderId={t.order.orderId}")
                self.ib.cancelOrder(t.order)

    def cleanup_residual_sell_stop_losses(self) -> List[Dict[str, Any]]:
        raise NotImplementedError(
            "cleanup_residual_sell_stop_losses is Avanza-specific"
        )

    # --------------------------------------------------------------------------
    # Order editing: IBKR implementations
    # --------------------------------------------------------------------------

    def _find_trade_by_order_id(self, order_id: int) -> Optional[Trade]:
        """Find an active Trade object by its orderId or permId."""
        for t in self._get_open_ib_trades():
            if (
                t.order.orderId == order_id or t.order.permId == order_id
            ) and t.isActive():
                return t
        return None

    def edit_order(
        self,
        order_id: int,
        price: Optional[float] = None,
        quantity: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Change the price and/or quantity of an existing active order.
        For STP orders, price updates auxPrice. For LMT orders, price updates lmtPrice.
        """
        trade = self._find_trade_by_order_id(order_id)
        if not trade:
            raise Exception(f"No active order found with orderId={order_id}")

        order = trade.order

        # Apply quantity update if provided
        if quantity is not None:
            if quantity <= 0:
                raise Exception("Quantity must be greater than 0")
            order.totalQuantity = quantity

        # Apply price update if provided
        if price is not None:
            if order.orderType == "MKT":
                raise Exception("Cannot edit price of a market order")

            price = self._round_price(price)

            if order.orderType == "STP":
                order.auxPrice = price
            elif order.orderType == "LMT":
                order.lmtPrice = price
            elif order.orderType == "STP LMT":
                order.auxPrice = price
            else:
                raise Exception(
                    f"Unsupported order type for price edit: {order.orderType}"
                )

        # Sanitize order fields that TWS might have populated with localized strings
        if getattr(order, "deltaNeutralOrderType", "") == "无":
            order.deltaNeutralOrderType = ""
        if getattr(order, "adjustedOrderType", "") == "无":
            order.adjustedOrderType = ""

        # Note: Do NOT clear parentId or mutate ocaGroup on modifications.
        # In IBKR TWS, altering an order's parentId or assigning/changing its ocaGroup
        # on an active order causes TWS to reject the modification with Error 10326
        # ("OCA group revision is not allowed") or Error 10327 and immediately cancel it.

        # IMPORTANT: Force transmit=True on modifications. Bracket children may
        # have transmit=False from their initial creation. Leaving it False
        # causes the modification to be accepted but suspends the order locally.
        order.transmit = True

        # Update _bostp_info if a Breakout Stop order's price is edited
        if getattr(order, "orderRef", "") == "BreakoutStop" or getattr(
            order, "ocaGroup", ""
        ).startswith("ibkr_oca_bostp_"):
            oca_grp = getattr(order, "ocaGroup", "")
            if oca_grp and oca_grp in getattr(self, "_bostp_info", {}):
                if order.action == "BUY" and price is not None:
                    self._bostp_info[oca_grp]["high_price"] = price
                elif order.action == "SELL" and price is not None:
                    self._bostp_info[oca_grp]["low_price"] = price

        self._place_ib_order(order)
        LOGGER.info(
            f"Edited order {order_id}: type={order.orderType}, newPrice={price}, newQuantity={quantity}"
        )
        return {
            "orderId": order_id,
            "orderType": order.orderType,
            "newPrice": price,
            "newQuantity": quantity,
            "status": "modified",
        }

    def edit_order_follow_market(self, order_id: int) -> Dict[str, Any]:
        """
        Convert an existing order to a market order.
        Cancels the existing order and places a new MarketOrder with the same
        action and volume.
        """
        trade = self._find_trade_by_order_id(order_id)
        if not trade:
            raise Exception(f"No active order found with orderId={order_id}")

        action = trade.order.action
        volume = int(trade.order.totalQuantity)

        self.ib.cancelOrder(trade.order)
        LOGGER.info(f"Cancelled order {order_id} to replace with market order")

        mkt_order = MarketOrder(action, volume, tif="DAY")
        new_trade = self._place_ib_order(mkt_order)
        LOGGER.info(
            f"Placed market {action} order: orderId={new_trade.order.orderId}, "
            f"volume={volume}"
        )
        return {
            "oldOrderId": order_id,
            "newOrderId": new_trade.order.orderId,
            "action": action,
            "volume": volume,
            "status": "converted_to_market",
        }

    # --------------------------------------------------------------------------
    # OCA bracket: place SL + TP given explicit prices
    # --------------------------------------------------------------------------

    def place_oca_bracket(
        self,
        action: str,
        volume: int,
        limit_price: float,
        stop_price: float,
    ) -> Dict[str, Any]:
        """
        Place an OCA group with a take-profit (limit) and stop-loss (stop)
        given explicit prices. Both orders are immediately active.

        Args:
            action: 'SELL' or 'BUY' — the exit direction (opposite of position).
            volume: number of contracts.
            limit_price: take-profit limit price.
            stop_price: stop-loss stop price.

        Returns:
            Dict with order IDs and OCA group name.
        """
        # Check active position
        pos_size = self._get_instrument_position_size("")
        if pos_size == 0:
            raise Exception(
                "No active position found. OCA bracket is not allowed when flat."
            )

        # Check TP/SL relationship and action
        if limit_price == stop_price:
            raise Exception("Limit (TP) and Stop (SL) prices cannot be equal.")
        if limit_price > stop_price and action != "SELL":
            raise Exception(
                "TP is greater than SL: Action must be SELL (closing a long position)."
            )
        if limit_price < stop_price and action != "BUY":
            raise Exception(
                "TP is smaller than SL: Action must be BUY (closing a short position)."
            )

        tp_order = LimitOrder(action, volume, self._round_price(limit_price), tif="DAY")
        sl_order = StopOrder(action, volume, self._round_price(stop_price), tif="DAY")
        tp_order.orderRef = "BracketTP"
        sl_order.orderRef = "BracketSL"

        # Sanitize order fields that TWS might have populated with localized strings
        for order in [tp_order, sl_order]:
            if getattr(order, "deltaNeutralOrderType", "") == "无":
                order.deltaNeutralOrderType = ""
            if getattr(order, "adjustedOrderType", "") == "无":
                order.adjustedOrderType = ""

        oca_group = f"ibkr_oca_manual_{int(datetime.now(tz=timezone.utc).timestamp())}"
        IB.oneCancelsAll(
            orders=[tp_order, sl_order],
            ocaGroup=oca_group,
            ocaType=1,
        )

        tp_trade = self._place_ib_order(tp_order)
        sl_trade = self._place_ib_order(sl_order)

        LOGGER.info(
            f"OCA bracket placed: action={action}, volume={volume}, "
            f"TP orderId={tp_trade.order.orderId} @ {limit_price}, "
            f"SL orderId={sl_trade.order.orderId} @ {stop_price}, "
            f"ocaGroup={oca_group}"
        )
        return {
            "ocaGroup": oca_group,
            "tpOrderId": tp_trade.order.orderId,
            "tpPrice": limit_price,
            "slOrderId": sl_trade.order.orderId,
            "slPrice": stop_price,
            "action": action,
            "volume": volume,
            "status": "placed",
        }

    def place_breakout_stop_oca(
        self,
        volume: int,
        high_price: float,
        low_price: float,
    ) -> Dict[str, Any]:
        """
        Place a Breakout Stop OCA order pair:
        - 1 BUY Stop order at high_price (Long breakout)
        - 1 SELL Stop order at low_price (Short breakout)
        Grouped in an OCA group (ocaType=1) so filling one cancels the other.
        Only allowed when flat (no active position).

        Args:
            volume: number of contracts.
            high_price: stop price for the long breakout (BUY).
            low_price: stop price for the short breakout (SELL).

        Returns:
            Dict with order IDs, prices, and OCA group name.
        """
        signed_pos = self._get_signed_position()
        if signed_pos != 0:
            raise Exception(
                "Breakout Stop OCA is only allowed when flat (no active position)."
            )

        if high_price <= low_price:
            raise Exception(
                "High price (Long) must be strictly greater than Low price (Short)."
            )

        high_rounded = self._round_price(high_price)
        low_rounded = self._round_price(low_price)

        long_order = StopOrder("BUY", volume, high_rounded, tif="DAY")
        short_order = StopOrder("SELL", volume, low_rounded, tif="DAY")

        long_order.orderRef = "BreakoutStop"
        short_order.orderRef = "BreakoutStop"

        for order in [long_order, short_order]:
            if getattr(order, "deltaNeutralOrderType", "") == "无":
                order.deltaNeutralOrderType = ""
            if getattr(order, "adjustedOrderType", "") == "无":
                order.adjustedOrderType = ""

        oca_group = f"ibkr_oca_bostp_{int(datetime.now(tz=timezone.utc).timestamp())}"
        IB.oneCancelsAll(
            orders=[long_order, short_order],
            ocaGroup=oca_group,
            ocaType=1,
        )

        long_trade = self._place_ib_order(long_order)
        short_trade = self._place_ib_order(short_order)

        now_utc = datetime.now(timezone.utc)
        if getattr(long_trade.order, "orderId", 0):
            self.order_placed_times[long_trade.order.orderId] = now_utc
        if getattr(short_trade.order, "orderId", 0):
            self.order_placed_times[short_trade.order.orderId] = now_utc

        self._bostp_info[oca_group] = {
            "high_price": high_rounded,
            "low_price": low_rounded,
            "volume": volume,
            "longOrderId": long_trade.order.orderId,
            "shortOrderId": short_trade.order.orderId,
        }

        LOGGER.info(
            f"Breakout Stop OCA placed: volume={volume}, "
            f"Long BUY STP orderId={long_trade.order.orderId} @ {high_rounded}, "
            f"Short SELL STP orderId={short_trade.order.orderId} @ {low_rounded}, "
            f"ocaGroup={oca_group}"
        )
        return {
            "ocaGroup": oca_group,
            "longOrderId": long_trade.order.orderId,
            "longPrice": high_rounded,
            "shortOrderId": short_trade.order.orderId,
            "shortPrice": low_rounded,
            "volume": volume,
            "status": "placed",
        }

    def place_limit_buy(self, volume: int, price: float) -> Dict[str, Any]:
        """Place a limit buy order via IBKR."""
        order = LimitOrder("BUY", volume, self._round_price(price), tif="DAY")
        trade = self._place_ib_order(order)
        LOGGER.info(
            f"Placed limit BUY order via IBKR: "
            f"orderId={trade.order.orderId}, price={price}, volume={volume}"
        )
        return {
            "orderId": trade.order.orderId,
            "action": "BUY",
            "orderType": "LMT",
            "totalQuantity": volume,
            "price": price,
            "status": trade.orderStatus.status,
        }

    def place_limit_sell(self, volume: int, price: float) -> Dict[str, Any]:
        """Place a limit sell order via IBKR."""
        order = LimitOrder("SELL", volume, self._round_price(price), tif="DAY")
        trade = self._place_ib_order(order)
        LOGGER.info(
            f"Placed limit SELL order via IBKR: "
            f"orderId={trade.order.orderId}, price={price}, volume={volume}"
        )
        return {
            "orderId": trade.order.orderId,
            "action": "SELL",
            "orderType": "LMT",
            "totalQuantity": volume,
            "price": price,
            "status": trade.orderStatus.status,
        }

    def place_bare_buy_stop(self, volume: int, stop_price: float) -> Dict[str, Any]:
        """Place a bare buy stop order via IBKR."""
        order = StopOrder("BUY", volume, self._round_price(stop_price), tif="DAY")
        trade = self._place_ib_order(order)
        LOGGER.info(
            f"Placed bare BUY stop order via IBKR: "
            f"orderId={trade.order.orderId}, stopPrice={stop_price}, volume={volume}"
        )
        return {
            "orderId": trade.order.orderId,
            "action": "BUY",
            "orderType": "STP",
            "totalQuantity": volume,
            "price": stop_price,
            "status": trade.orderStatus.status,
        }

    def place_bare_sell_stop(self, volume: int, stop_price: float) -> Dict[str, Any]:
        """Place a bare sell stop order via IBKR."""
        order = StopOrder("SELL", volume, self._round_price(stop_price), tif="DAY")
        trade = self._place_ib_order(order)
        LOGGER.info(
            f"Placed bare SELL stop order via IBKR: "
            f"orderId={trade.order.orderId}, stopPrice={stop_price}, volume={volume}"
        )
        return {
            "orderId": trade.order.orderId,
            "action": "SELL",
            "orderType": "STP",
            "totalQuantity": volume,
            "price": stop_price,
            "status": trade.orderStatus.status,
        }

    def place_stop_order(
        self, action: str, volume: int, stop_price: float, order_ref: str = ""
    ) -> Dict[str, Any]:
        """Place a standalone stop order via IBKR."""
        order = StopOrder(action, volume, self._round_price(stop_price), tif="DAY")
        if order_ref:
            order.orderRef = order_ref
        trade = self._place_ib_order(order)
        LOGGER.info(
            f"Placed standalone STOP order via IBKR: "
            f"orderId={trade.order.orderId}, action={action}, stopPrice={stop_price}, volume={volume}, ref={order_ref}"
        )
        return {
            "orderId": trade.order.orderId,
            "action": action,
            "orderType": "STP",
            "totalQuantity": volume,
            "price": stop_price,
            "status": trade.orderStatus.status,
        }

    # --------------------------------------------------------------------------
    # Auto-OCA helpers
    # --------------------------------------------------------------------------

    def _is_standalone_entry_order(self, trade: Trade) -> bool:
        """
        Return True if the trade is a standalone entry order (LMT, MKT, STP),
        not a child of a bracket and not part of an OCA group.
        MKT orders are included so that market-order fills also trigger auto-OCA.
        """
        order = trade.order
        if order.orderType not in ("LMT", "MKT", "STP", "STP LMT"):
            return False
        if getattr(order, "orderRef", "") in (
            "CloseOnly",
            PARTIAL_CLOSE_REF,
            "BracketTP",
            "BracketSL",
            "TakeProfit",
            "StopLoss",
        ):
            return False
        # Has a parent → bracket child (TP)
        parent_id = getattr(order, "parentId", 0)
        if parent_id and parent_id != 0 and parent_id != IB_UNSET_INT:
            return False
        parent_perm = getattr(order, "parentPermId", 0)
        if (
            parent_perm
            and parent_perm != 0
            and parent_perm not in (IB_UNSET_INT, IB_UNSET_LONG)
        ):
            return False
        # Part of an OCA group → exit OCA TP (except BreakoutStop which is an entry order)
        oca_group = getattr(order, "ocaGroup", "")
        if oca_group:
            if getattr(order, "orderRef", "") == "BreakoutStop" or oca_group.startswith(
                "ibkr_oca_bostp_"
            ):
                return True
            return False
        return True

    def _pending_bracket_entry_ids(self, open_trades: List[Trade]) -> set:
        """
        Order ids of bracket entries that show no fill: active orders without
        any recorded fill that other open orders name as their parent.
        """
        return {
            t.order.orderId
            for t in open_trades
            if t.contract.conId == self.contract.conId
            and t.isActive()
            and not t.fills
            and any(
                getattr(ct.order, "parentId", 0) == t.order.orderId
                for ct in open_trades
                if ct is not t
            )
        }

    def _queued_entry_fills_explain_position(self, pos: int) -> bool:
        """
        True if the queued entry fills alone account for the whole position.

        The position update arrives before the execution details, so the
        position already contains every fill. When the fills seen so far add
        up to it, no other order can have contributed, and a bracket entry
        that shows no fill is really still pending.
        """
        net = sum(
            f.get("volume", 0) if f.get("side") == "buy" else -f.get("volume", 0)
            for f in self._pending_entry_fills
        )
        return pos != 0 and net == pos

    def _has_active_oca_or_bracket(self, ignore_pending_entries: bool = False) -> bool:
        """
        Return True if there are any active exit OCA or bracket orders for this
        contract. Used to avoid stacking multiple auto-OCA brackets.

        The TP/SL children of a bracket entry protect a future position until
        that entry fills, but on a position update a pending entry and one that
        has just filled look the same. So they count as exit orders unless the
        caller passes ignore_pending_entries=True, which it may only do when
        the known fills explain the whole position
        (_queued_entry_fills_explain_position).
        """
        signed_pos = self._get_signed_position()
        closing_action = "SELL" if signed_pos > 0 else "BUY"
        open_trades = self._get_open_ib_trades()
        pending_entry_ids = (
            self._pending_bracket_entry_ids(open_trades)
            if ignore_pending_entries
            else set()
        )

        for t in open_trades:
            if t.contract.conId != self.contract.conId or not t.isActive():
                continue
            # A bracket entry that has not filled, and its children
            if (
                t.order.orderId in pending_entry_ids
                or getattr(t.order, "parentId", 0) in pending_entry_ids
            ):
                continue
            if t.orderStatus.status in (
                "PendingCancel",
                "Cancelled",
                "ApiCancelled",
                "Inactive",
                "Filled",
            ):
                continue
            order = t.order
            # Ignore BreakoutStop entry orders (which are not exit brackets)
            if getattr(order, "orderRef", "") == "BreakoutStop" or getattr(
                order, "ocaGroup", ""
            ).startswith("ibkr_oca_bostp_"):
                continue
            # A partial-close stop covers part of the position only
            if getattr(order, "orderRef", "") == PARTIAL_CLOSE_REF:
                continue
            if getattr(order, "ocaGroup", ""):
                return True
            parent_id = getattr(order, "parentId", 0)
            if parent_id and parent_id != 0 and parent_id != IB_UNSET_INT:
                return True
            if getattr(order, "orderRef", "") in (
                "BracketTP",
                "BracketSL",
                "TakeProfit",
                "StopLoss",
            ):
                return True
            # If position is non-zero, any active closing STP order is an exit bracket order
            if signed_pos != 0 and order.action == closing_action:
                if order.orderType in ("STP", "STP LMT"):
                    return True
        return False

    def _find_triggered_bostp_trade(
        self, pos: int, entry_price: float
    ) -> Optional[Trade]:
        """
        Return the Breakout Stop order that opened the current position, or None.

        IBKR delivers positionEvent before execDetailsEvent, so when the position
        opens the fill is not queued yet and the filled BO-STP order has neither
        a fill nor the Filled status. It is recognised by what is known at that
        moment: a BO-STP order in the entry direction that is not finished, and
        an entry price that has reached its stop price. An entry at a price
        inside the breakout range comes from another order placed while the
        pair was pending.

        Call this before _sync_sl_tp_volume(): with a position open, the
        synchronizer sends a cancel request for every BO-STP order that still
        looks working, including the one that has just filled.
        """
        entry_action = "BUY" if pos > 0 else "SELL"
        for t in self._get_open_ib_trades():
            if t.contract.conId != self.contract.conId:
                continue
            if t.isDone() or t.orderStatus.status == "Inactive":
                continue
            order = t.order
            is_bostp = getattr(order, "orderRef", "") == "BreakoutStop" or getattr(
                order, "ocaGroup", ""
            ).startswith("ibkr_oca_bostp_")
            if not is_bostp or order.action != entry_action:
                continue
            stop_price = getattr(order, "auxPrice", None)
            if not stop_price or stop_price <= 0:
                continue
            if pos > 0 and entry_price >= stop_price:
                return t
            if pos < 0 and entry_price <= stop_price:
                return t
        return None

    def _process_pending_entry_fills(
        self,
        old_pos: int = 0,
        old_avg_cost: float = 0.0,
        current_avg_cost: float = 0.0,
        was_flat: bool = False,
        triggered_bostp: Optional[Trade] = None,
    ) -> None:
        """
        Processes entry fills to attach live Auto-OCA brackets (or handle scale-ups).
        Called from _on_position, _on_exec_details, or delayed sync.

        triggered_bostp is the Breakout Stop order that _on_position identified as
        the one that opened the position (see _find_triggered_bostp_trade). It is
        only used when no fill is queued yet.

        Logic:
        1. If a position was opened from flat (or has no existing active exit bracket),
           generate an Auto-OCA bracket automatically.
        2. If scaling up an existing position (fill in same direction AND an active bracket
           already exists), do NOT create any duplicate OCA orders. The existing SL/TP orders
           have already been volume-synced in _sync_sl_tp_volume.
        3. TP and SL are determined via fill_price ± AUTO_OCA_OFFSET. After a BO-STP fill
           the SL is the opposite breakout price and the TP is BOSTP_TP_RANGE_MULTIPLE
           breakout ranges from the entry.
        """
        pos = self._get_signed_position()
        if pos == 0:
            if self._pending_entry_fills:
                LOGGER.info("Auto-OCA: position is flat after fill, clearing queue and skipping OCA.")
                self._pending_entry_fills.clear()
            return

        # Decided before the queue is drained: only then may a bracket entry
        # that shows no fill be treated as still pending (see
        # _has_active_oca_or_bracket).
        fills_explain_position = self._queued_entry_fills_explain_position(pos)

        if not self._pending_entry_fills:
            # If position is active from flat, but fills queue was empty,
            # check if an OCA bracket is already protecting it
            if was_flat and not self._has_active_oca_or_bracket() and current_avg_cost > 0:
                fill = {
                    "price": current_avg_cost,
                    "side": "buy" if pos > 0 else "sell",
                    "volume": abs(pos),
                    "orderId": 0,
                    "pre_fill_pos": 0,
                    "orderType": "MKT",
                    "orderRef": "",
                    "ocaGroup": "",
                }
                # positionEvent normally precedes execDetailsEvent, so a BO-STP
                # fill reaches this branch too and must keep its BO bracket.
                if triggered_bostp:
                    fill = {
                        **fill,
                        "orderId": triggered_bostp.order.orderId,
                        "orderType": triggered_bostp.order.orderType,
                        "orderRef": "BreakoutStop",
                        "ocaGroup": getattr(triggered_bostp.order, "ocaGroup", ""),
                    }
            else:
                return
        else:
            # Drain the queue
            fills = list(self._pending_entry_fills)
            self._pending_entry_fills.clear()
            fill = fills[-1]

        fill_price = fill["price"]
        fill_side = fill["side"]
        fill_order_id = fill.get("orderId", 0)
        fill_shares = fill.get("volume", 0) or abs(pos)
        pre_fill_pos = fill.get("pre_fill_pos", 0)

        # Mathematically exact pre-fill position:
        fill_delta = fill_shares if fill_side == "buy" else -fill_shares
        calculated_pre_fill_pos = pos - fill_delta

        # An entry fill opened the position from flat if:
        # 1. was_flat flag is True, OR
        # 2. old_pos == 0, OR
        # 3. pre_fill_pos == 0, OR
        # 4. calculated_pre_fill_pos == 0
        opened_from_flat = (
            was_flat
            or old_pos == 0
            or pre_fill_pos == 0
            or calculated_pre_fill_pos == 0
        )

        has_bracket = self._has_active_oca_or_bracket(
            ignore_pending_entries=fills_explain_position
        )

        # Check if this fill is scaling up an existing position:
        # A scale-up occurs ONLY when:
        # - The position was already open before this fill (not opened_from_flat)
        # - The fill was in the same direction
        # - AND an active OCA/bracket order ALREADY exists to cover the position!
        is_scale_up = False
        if not opened_from_flat and has_bracket:
            effective_prev = old_pos if old_pos != 0 else calculated_pre_fill_pos
            if (effective_prev < 0 and fill_side == "sell") or (
                effective_prev > 0 and fill_side == "buy"
            ):
                is_scale_up = True

        if is_scale_up:
            LOGGER.info(
                f"Scale-up entry fill orderId={fill_order_id} @ {fill_price} detected "
                f"(prev_pos={calculated_pre_fill_pos} -> new_pos={pos}). "
                f"Existing SL/TP orders will cover the new position size {abs(pos)}. "
                f"Skipping Auto-OCA bracket creation."
            )
            return

        # If an active OCA or bracket already exists, don't duplicate it
        if has_bracket:
            LOGGER.info("Auto-OCA: active OCA/bracket already exists, skipping.")
            return

        # Clear flat flag so subsequent scale-ups know we are in position
        self._is_flat = False
        volume = abs(pos)

        is_bostp = fill.get("orderRef") == "BreakoutStop" or fill.get(
            "ocaGroup", ""
        ).startswith("ibkr_oca_bostp_")

        if is_bostp:
            bostp_oca_group = fill.get("ocaGroup", "")
            bostp_data = getattr(self, "_bostp_info", {}).get(bostp_oca_group, {})
            high_price = bostp_data.get("high_price")
            low_price = bostp_data.get("low_price")

            # Fallback (e.g. after a restart, _bostp_info is memory-only): read the
            # prices from the orders of this pair. Other BO pairs of the session
            # may still be listed, so match on the OCA group; only when the fill
            # carries no group name, fall back to the order reference.
            if high_price is None or low_price is None:
                prices = []
                for t in self.ib.trades():
                    if bostp_oca_group:
                        same_pair = (
                            getattr(t.order, "ocaGroup", "") == bostp_oca_group
                        )
                    else:
                        same_pair = (
                            getattr(t.order, "orderRef", "") == "BreakoutStop"
                        )
                    if t.contract.conId == self.contract.conId and same_pair:
                        p = getattr(t.order, "auxPrice", None)
                        if p is not None and p > 0:
                            prices.append(float(p))
                if len(prices) >= 2:
                    high_price = max(prices)
                    low_price = min(prices)

            entry_price = current_avg_cost if current_avg_cost > 0 else fill_price
            range_pts = (
                (high_price - low_price)
                if (high_price is not None and low_price is not None)
                else None
            )

            if pos > 0:
                action = "SELL"
                sl_price = (
                    low_price
                    if low_price is not None
                    else (entry_price - AUTO_OCA_OFFSET)
                )
                if range_pts is not None and range_pts > 0:
                    tp_price = entry_price + BOSTP_TP_RANGE_MULTIPLE * range_pts
                else:
                    tp_price = entry_price + BOSTP_TP_RANGE_MULTIPLE * abs(
                        entry_price - sl_price
                    )
            else:
                action = "BUY"
                sl_price = (
                    high_price
                    if high_price is not None
                    else (entry_price + AUTO_OCA_OFFSET)
                )
                if range_pts is not None and range_pts > 0:
                    tp_price = entry_price - BOSTP_TP_RANGE_MULTIPLE * range_pts
                else:
                    tp_price = entry_price - BOSTP_TP_RANGE_MULTIPLE * abs(
                        sl_price - entry_price
                    )

            tp_price = self._round_price(tp_price)
            sl_price = self._round_price(sl_price)

            LOGGER.info(
                f"Auto-OCA (Breakout Stop): placing bracket after BO-STP fill @ {fill_price}. "
                f"action={action}, volume={volume}, TP={tp_price}, SL={sl_price} "
                f"(high={high_price}, low={low_price}, range={range_pts})"
            )
        else:
            entry_price = fill_price if fill_price > 0 else current_avg_cost
            if pos > 0:
                action = "SELL"
                tp_price = self._round_price(entry_price + AUTO_OCA_OFFSET)
                sl_price = self._round_price(entry_price - AUTO_OCA_OFFSET)
            else:
                action = "BUY"
                tp_price = self._round_price(entry_price - AUTO_OCA_OFFSET)
                sl_price = self._round_price(entry_price + AUTO_OCA_OFFSET)

            LOGGER.info(
                f"Auto-OCA: placing bracket after entry fill @ {entry_price}. "
                f"action={action}, volume={volume}, TP={tp_price}, SL={sl_price}"
            )
        try:
            result = self.place_oca_bracket(
                action=action,
                volume=volume,
                limit_price=tp_price,
                stop_price=sl_price,
            )
            LOGGER.info(f"Auto-OCA: bracket placed successfully: {result}")
            if self._on_change_callback:
                self._on_change_callback(self.get_open_orders())
        except Exception as e:
            LOGGER.error(f"Auto-OCA: failed to place bracket: {e}")

    # --------------------------------------------------------------------------
    # Trade event subscription & order lifecycle tracking
    # --------------------------------------------------------------------------

    def _setup_trade_subscription(self, on_change_callback=None, on_fill_callback=None):
        """
        Subscribe to IBKR trade events for order lifecycle tracking.
        Calls on_change_callback(orders_snapshot) whenever an order changes.
        Calls on_fill_callback(fill_record) whenever an order is filled.
        """
        self._on_change_callback = on_change_callback
        self._on_fill_callback = on_fill_callback

        self.ib.orderStatusEvent += self._on_order_status
        self.ib.newOrderEvent += self._on_new_order
        self.ib.openOrderEvent += self._on_open_order
        self.ib.errorEvent += self._on_error
        self.ib.execDetailsEvent += self._on_exec_details
        self.ib.positionEvent += self._on_position
        LOGGER.info("Subscribed to IBKR trade events")

        # Process existing fills from before subscription
        if self._on_fill_callback:
            for fill in self.ib.fills():
                if fill.contract.conId != self.contract.conId:
                    continue
                try:
                    exec_obj = fill.execution
                    fill_record = {
                        "side": "buy" if exec_obj.side == "BOT" else "sell",
                        "price": float(exec_obj.price),
                        "time": (
                            exec_obj.time.isoformat()
                            if exec_obj.time
                            else datetime.now(timezone.utc).isoformat()
                        ),
                        "quantity": float(exec_obj.shares),
                        "orderId": exec_obj.orderId,
                        "execId": exec_obj.execId,
                        "localSymbol": (
                            getattr(fill.contract, "localSymbol", None)
                            or getattr(self.contract, "localSymbol", None)
                            or ""
                        ),
                    }
                    self._on_fill_callback(fill_record)
                except Exception as e:
                    LOGGER.error(f"Error processing historical fill: {e}")

    def _on_order_status(self, trade: Trade):
        """Handle order status change events."""
        if trade.contract.conId != self.contract.conId:
            return
        LOGGER.info(
            f"Order status event: orderId={trade.order.orderId}, "
            f"status={trade.orderStatus.status}"
        )
        # Safety-net: when an order fills and we detect position is now flat,
        # proactively cancel orphaned SL/TP. This covers cases where
        # positionEvent might not fire or fires with stale data.
        if trade.orderStatus.status == "Filled":
            try:
                signed_pos = self._get_signed_position()
                if signed_pos == 0:
                    LOGGER.info(
                        "Order filled and position is FLAT — running safety-net SL/TP cleanup"
                    )
                    self._sync_sl_tp_volume()
            except Exception as e:
                LOGGER.error(f"Safety-net sync after fill failed: {e}")

        if self._on_change_callback:
            self._on_change_callback(self.get_open_orders())

    def _on_new_order(self, trade: Trade):
        """Handle new order events."""
        if trade.contract.conId != self.contract.conId:
            return
        LOGGER.debug(f"New order event: orderId={trade.order.orderId}")
        if self._on_change_callback:
            self._on_change_callback(self.get_open_orders())

    def _on_position(self, position) -> None:
        """
        Handle position update events.

        positionEvent fires AFTER ib.positions() has been updated with the new
        quantity, so _get_signed_position() will return the correct new value
        here.  This is the correct place to synchronise SL/TP volumes after a
        fill, because it is the only event that guarantees the new quantity.

        The order of positionEvent and execDetailsEvent is not guaranteed. In
        practice positionEvent comes first (all 41 paper fills logged
        2026-11-24..2026-12-23), so the fill details may not be known yet here.
        """
        if position.contract.conId != self.contract.conId:
            return
        LOGGER.info(
            f"Position update: conId={position.contract.conId}, "
            f"position={position.position}, avgCost={position.avgCost}"
        )
        old_pos = getattr(self, "_last_position", 0)
        old_avg_cost = getattr(self, "_last_avg_cost", 0.0)
        was_flat = getattr(self, "_is_flat", False) or (old_pos == 0)

        mult = float(self.contract.multiplier) if self.contract.multiplier else 1.0
        current_avg_cost = (position.avgCost / mult) if mult > 0 else position.avgCost
        new_pos = int(position.position)

        if new_pos == 0:
            self._is_flat = True

        # Identify a Breakout Stop fill before the synchronizer touches the
        # orders: it cancels "residual" BO-STP orders, and the one that just
        # filled still looks working because its execution details have not
        # arrived yet.
        triggered_bostp = None
        if was_flat and new_pos != 0:
            try:
                triggered_bostp = self._find_triggered_bostp_trade(
                    new_pos, current_avg_cost
                )
            except Exception as e:
                LOGGER.error(f"Auto-OCA: error identifying a Breakout Stop fill: {e}")

        try:
            self._sync_sl_tp_volume()
        except Exception as e:
            LOGGER.error(f"Error syncing SL/TP volume on position update: {e}")

        # Process any pending limit fills for auto-OCA bracket placement.
        # Position is now up to date, so place_oca_bracket validation will pass.
        try:
            self._process_pending_entry_fills(
                old_pos=old_pos,
                old_avg_cost=old_avg_cost,
                current_avg_cost=current_avg_cost,
                was_flat=was_flat,
                triggered_bostp=triggered_bostp,
            )
        except Exception as e:
            LOGGER.error(f"Auto-OCA: error processing pending fills: {e}")

        if new_pos != 0:
            self._is_flat = False

        self._last_position = new_pos
        self._last_avg_cost = current_avg_cost

        if self._on_change_callback:
            self._on_change_callback(self.get_open_orders())

    def _on_open_order(self, trade: Trade):
        """Handle open order events (e.g. order modification)."""
        if trade.contract.conId != self.contract.conId:
            return
        LOGGER.debug(f"Open order event: orderId={trade.order.orderId}")
        if self._on_change_callback:
            self._on_change_callback(self.get_open_orders())

    def _schedule_delayed_sync(self) -> None:
        """
        Schedule a delayed _sync_sl_tp_volume call after 1.5 seconds.

        This is a tertiary safety net: after any fill, we wait for position
        data to stabilize, then verify and cancel any orphaned SL/TP orders.
        Multiple rapid fills will each schedule their own delayed check,
        but _sync_sl_tp_volume is idempotent so this is safe.
        """

        async def _delayed_sync():
            await asyncio.sleep(1.5)
            try:
                LOGGER.debug("Delayed sync: running _sync_sl_tp_volume safety check")
                self._sync_sl_tp_volume(settled=True)
                if self._pending_entry_fills:
                    self._process_pending_entry_fills()
                if self._on_change_callback:
                    self._on_change_callback(self.get_open_orders())
            except Exception as e:
                LOGGER.error(f"Delayed sync: error in safety check: {e}")

        try:
            loop = asyncio.get_running_loop()
            loop.create_task(_delayed_sync())
        except RuntimeError:
            LOGGER.debug("Delayed sync: no running event loop, skipping")

    def _on_exec_details(self, trade: Trade, _fill: Any):
        """Handle execution details (fills)."""
        if trade.contract.conId != self.contract.conId:
            return

        # NOTE: We intentionally do NOT call _sync_sl_tp_volume here.
        # ib.positions() is not guaranteed to be updated when execDetailsEvent
        # fires — it updates via a separate positionEvent, which may come before
        # or after this event (in practice before).  Calling
        # _sync_sl_tp_volume here could read the OLD position size, causing the
        # SL/TP quantity check (totalQuantity != abs_pos) to always be False and
        # silently skip the update.  Instead we call _sync_sl_tp_volume from
        # _on_position, which fires only after ib.positions() is up to date.

        # Notify fill callback for chart markers
        if self._on_fill_callback and _fill:
            try:
                exec_obj = _fill.execution
                fill_record = {
                    "side": "buy" if exec_obj.side == "BOT" else "sell",
                    "price": float(exec_obj.price),
                    "time": datetime.now(timezone.utc).isoformat(),
                    "quantity": float(exec_obj.shares),
                    "orderId": trade.order.orderId,
                    "execId": exec_obj.execId,
                    "localSymbol": (
                        getattr(trade.contract, "localSymbol", None)
                        or getattr(self.contract, "localSymbol", None)
                        or ""
                    ),
                }
                LOGGER.info(f"Fill detected: {fill_record}")
                self._on_fill_callback(fill_record)
            except Exception as e:
                LOGGER.error(f"Error extracting fill data: {e}")

        # Queue standalone entry fills for auto-OCA processing
        # (will be processed in _on_position once ib.positions() is updated,
        # or immediately if ib.positions() is already populated)
        if _fill and self._is_standalone_entry_order(trade):
            try:
                exec_obj = _fill.execution
                # Capture the position BEFORE the fill (or current position if updated)
                pre_fill_pos = self._get_signed_position()
                self._pending_entry_fills.append(
                    {
                        "price": float(exec_obj.price),
                        "side": "buy" if exec_obj.side == "BOT" else "sell",
                        "volume": int(exec_obj.shares),
                        "orderId": trade.order.orderId,
                        "pre_fill_pos": pre_fill_pos,
                        "orderType": trade.order.orderType,
                        "orderRef": getattr(trade.order, "orderRef", ""),
                        "ocaGroup": getattr(trade.order, "ocaGroup", ""),
                    }
                )
                LOGGER.info(
                    f"Auto-OCA: queued standalone entry fill orderId={trade.order.orderId} "
                    f"@ {exec_obj.price} (pre-fill position={pre_fill_pos}) for auto-OCA processing"
                )
                # If position is already non-zero and no bracket exists yet, place immediately!
                # A bracket entry that is still pending does not count as one,
                # provided the fills known by now explain the whole position.
                current_pos = self._get_signed_position()
                if current_pos != 0 and not self._has_active_oca_or_bracket(
                    ignore_pending_entries=self._queued_entry_fills_explain_position(
                        current_pos
                    )
                ):
                    self._process_pending_entry_fills()
            except Exception as e:
                LOGGER.error(f"Auto-OCA: error queuing fill: {e}")

        # Schedule a delayed safety-net check: after 1.5s, verify position
        # and cancel any orphaned SL/TP. This covers edge cases where
        # positionEvent doesn't fire or fires before ib.positions() is updated.
        self._schedule_delayed_sync()

        if self._on_change_callback:
            self._on_change_callback(self.get_open_orders())

    def _on_error(self, reqId: int, _errorCode: int, _errorString: str, contract: Any):
        """Handle errors, which could be order rejections/cancellations."""
        if reqId != -1 and self._on_change_callback:
            # Rejections often cause the order status to change to Cancelled/Inactive,
            # so we trigger an update.
            self._on_change_callback(self.get_open_orders())

    def get_open_orders(self) -> List[Dict[str, Any]]:
        """
        Return active and related done orders for this contract as a list of dicts.
        Used by frontend to render the order lifecycle panel.
        """
        contract_trades = [
            t for t in self.ib.trades() if t.contract.conId == self.contract.conId
        ]

        # Build local orderId to global permId mapping for all contract trades
        order_id_to_perm_id = {}
        for t in contract_trades:
            oid = getattr(t.order, "orderId", 0)
            pid = getattr(t.order, "permId", 0)
            if oid and pid:
                order_id_to_perm_id[oid] = pid

        def get_parent_perm_id(order):
            # 1. Try parentId mapped to permId
            p_id = getattr(order, "parentId", 0)
            if p_id and p_id != IB_UNSET_INT:
                mapped = order_id_to_perm_id.get(p_id)
                if mapped:
                    return mapped
            # 2. Fall back to parentPermId
            parent_perm = getattr(order, "parentPermId", 0)
            if parent_perm and parent_perm not in (IB_UNSET_INT, IB_UNSET_LONG):
                return parent_perm
            return 0

        # Update cache for all trades
        for t in contract_trades:
            order = t.order
            pid = getattr(order, "permId", 0)
            oca = getattr(order, "ocaGroup", "")
            if pid:
                p_perm = get_parent_perm_id(order)
                if p_perm:
                    self.perm_id_to_parent_perm_id[pid] = p_perm
                if oca:
                    self.perm_id_to_oca_group[pid] = oca

        # Step 1: Find all parent perm IDs
        parent_perm_ids = set()
        for t in contract_trades:
            pid = getattr(t.order, "permId", 0)
            if pid:
                p_perm = self.perm_id_to_parent_perm_id.get(pid, 0)
                if p_perm:
                    parent_perm_ids.add(p_perm)

        # Step 2: Group trades
        trade_groups = {}
        for t in contract_trades:
            order = t.order
            pid = getattr(order, "permId", 0)
            oid = getattr(order, "orderId", 0)
            p_perm = self.perm_id_to_parent_perm_id.get(pid, 0)
            has_parent = bool(p_perm)
            oca = getattr(order, "ocaGroup", "") or self.perm_id_to_oca_group.get(
                pid, ""
            )

            if has_parent:
                group_key = f"parent_{p_perm}"
            elif pid and pid in parent_perm_ids:
                group_key = f"parent_{pid}"
            elif oca:
                group_key = f"oca_{oca}"
            else:
                effective_id = pid or oid
                group_key = f"order_{effective_id}"

            if group_key not in trade_groups:
                trade_groups[group_key] = []
            trade_groups[group_key].append(t)

        # Step 3: Determine which groups should stay
        signed_pos = self._get_signed_position()
        result = []
        for group_key, trades in trade_groups.items():
            # If all orders in the group are done, do not show this group
            def is_trade_done(t):
                # ib_async's isDone() covers Filled and Cancelled, but 'Inactive'
                # or 'ApiCancelled' might not be fully covered or linger.
                if t.isDone():
                    return True
                if t.orderStatus.status in ["Inactive", "ApiCancelled", "Cancelled"]:
                    return True
                return False

            if all(is_trade_done(t) for t in trades):
                continue

            # Otherwise, keep all of them
            for t in trades:
                order = t.order
                price = None
                if order.orderType == "STP":
                    price = order.auxPrice
                elif order.orderType == "LMT":
                    price = order.lmtPrice
                elif order.orderType == "STP LMT":
                    price = order.auxPrice

                effective_order_id = getattr(order, "permId", 0) or getattr(
                    order, "orderId", 0
                )

                placed_time = self.order_placed_times.get(order.permId)
                if not placed_time and getattr(order, "orderId", 0):
                    placed_time = self.order_placed_times.get(order.orderId)
                if not placed_time:
                    if t.log:
                        placed_time = t.log[0].time
                    if not placed_time:
                        placed_time = datetime.now(timezone.utc)
                    if order.permId:
                        self.order_placed_times[order.permId] = placed_time
                    if getattr(order, "orderId", 0):
                        self.order_placed_times[order.orderId] = placed_time

                parent_id_val = self.perm_id_to_parent_perm_id.get(order.permId, 0)
                if parent_id_val == 0:
                    parent_id_val = getattr(order, "parentId", None)
                    if parent_id_val in (0, IB_UNSET_INT):
                        parent_id_val = None

                oca_val = getattr(
                    order, "ocaGroup", ""
                ) or self.perm_id_to_oca_group.get(order.permId, "")
                if not oca_val:
                    oca_val = None

                result.append(
                    {
                        "orderId": effective_order_id,
                        "action": order.action,
                        "orderType": order.orderType,
                        "totalQuantity": int(order.totalQuantity),
                        "price": price,
                        "status": t.orderStatus.status,
                        "parentId": parent_id_val,
                        "ocaGroup": oca_val,
                        "orderRef": order.orderRef,
                        "isDone": is_trade_done(t),
                        "fulfilled": t.orderStatus.status == "Filled",
                        "placedTime": placed_time.isoformat(),
                    }
                )
        return result

    def cancel_order(self, order_id: int) -> Dict[str, Any]:
        """Cancel a specific order by orderId."""
        trade = self._find_trade_by_order_id(order_id)
        if not trade:
            LOGGER.warning(
                f"No active order found with orderId={order_id}. It may have already been filled or cancelled."
            )
            return {"orderId": order_id, "status": "NotFoundOrInactive"}
        self.ib.cancelOrder(trade.order)
        trade.orderStatus.status = "Cancelled"
        LOGGER.info(f"Cancelled order {order_id}")
        return {"orderId": order_id, "status": "Cancelled"}

    def get_position_info(self) -> Optional[Dict[str, Any]]:
        """Return the current active position size and average cost for the contract."""
        positions = self.ib.positions()
        for pos in positions:
            if IBKR_ACCOUNT and pos.account != IBKR_ACCOUNT:
                continue
            if pos.contract.conId == self.contract.conId:
                try:
                    mult = (
                        float(self.contract.multiplier)
                        if self.contract.multiplier
                        else 1.0
                    )
                except (ValueError, TypeError):
                    mult = 1.0
                if mult <= 0:
                    mult = 1.0
                price = pos.avgCost / mult if pos.avgCost else 0.0
                return {"position": int(pos.position), "avgCost": price}
        return None

    def is_order_related_to_position(self, order_id: int) -> bool:
        """Check whether an active order is related to the current open position.

        Returns True if there is an active open position and the order's action
        opposes the position (i.e. an exit/protective order: SELL for Long, BUY for Short).
        Returns False if flat or if the order is in the same direction as the position.
        """
        pos_info = self.get_position_info()
        if not pos_info or pos_info.get("position", 0) == 0:
            return False
        pos = pos_info["position"]
        trade = self._find_trade_by_order_id(order_id)
        if not trade or not trade.order:
            return False
        action = str(trade.order.action).upper()
        if pos > 0 and action == "SELL":
            return True
        if pos < 0 and action == "BUY":
            return True
        return False

    # --------------------------------------------------------------------------
    # Override: Avanza-specific account/position methods
    # --------------------------------------------------------------------------

    def _get_accounts_and_positions(self) -> Dict[str, Any]:
        raise NotImplementedError("_get_accounts_and_positions is Avanza-specific")

    def _get_account_balance(self) -> float:
        raise NotImplementedError("_get_account_balance is Avanza-specific")

    def _get_account_positions(self) -> List[Dict[str, Any]]:
        raise NotImplementedError("_get_account_positions is Avanza-specific")

    def _get_instrument_position(self, instrument_id: str) -> Dict[str, Any]:
        raise NotImplementedError("_get_instrument_position is Avanza-specific")
