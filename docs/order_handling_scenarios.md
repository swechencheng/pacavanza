# PACavanza Order Handling Scenarios

This document outlines the complete lifecycle of different order types within the PACavanza application, tracing the data flow from user interaction in the GUI to the final order execution on Interactive Brokers (IBKR) via the backend.

## 1. Architecture & Data Flow Overview

1. **User Interaction (Frontend)**: The user configures order parameters (volume, prices) and clicks trading buttons in the UI (`chart.html`).
2. **API Request**: The frontend JavaScript (`future_chart.js`) captures the input and sends a POST request to the corresponding backend endpoint (e.g., `/ibkr/buy_stop`).
3. **Order Logic (Backend)**: The Python backend (`ibkr_trading.py`) interprets the request, queries the current position, and formulates the appropriate `ib_async` order objects (Market, Limit, Stop, Bracket).
4. **IBKR Execution**: The backend calls `ib.placeOrder()` to transmit the orders to Interactive Brokers.
5. **Event Subscription**: The backend listens to IBKR events (`orderStatusEvent`, `execDetailsEvent`, `positionEvent`). When an order executes or its status changes, it updates the local state. When the position updates (`positionEvent`), the `_sync_sl_tp_volume()` synchronizer runs. It is triggered from `_on_position` rather than `_on_exec_details` because `positionEvent` is the only event that guarantees `ib.positions()` already holds the new quantity. IBKR does not guarantee the order of the events of one fill. In the paper-trading log, all 41 fills between 2026-11-24 and 2026-12-23 arrived as `positionEvent` first, `execDetailsEvent` 0–308 ms later and the `Filled` order status last, so code that runs in `_on_position` must not assume that the fill details are known yet.
6. **WebSocket Broadcast**: The backend broadcasts order updates via WebSockets.
7. **UI / Chart Update**: The frontend receives the WebSocket message, re-renders the "Active Orders" panel, and redraws the order drawings on the TradingView-style chart (`_updateOrderDrawings` in `future_chart.js`) to visually represent the orders. `drawing_tools.js` only implements the toolbar for the user's own manual drawings.

---

## 2. Scenarios by Order Type

### A. Market Orders (Buy / Sell Market)

Used to enter or exit a position immediately at the best available current price.

- **Trigger**: User sets the volume and clicks `B Mkt` or `S Mkt` (`/ibkr/market_buy`, `/ibkr/market_sell`). `C Mkt` (`/ibkr/market_close`) closes the whole open position with a market order in the opposite direction; it does nothing when flat.
- **Backend Flow**:
  - Calls `_execute_market_buy_order` or `_execute_market_sell_order`.
  - Creates a `MarketOrder("BUY", volume)` or `MarketOrder("SELL", volume)`.
  - Transmits to IBKR.
- **Lifecycle & Automated Bracket Placement**:
  - Fills almost instantaneously.
  - **Flat Entry (New Position)**: When filled from flat (or whenever a position opens without an active exit bracket), the Auto-OCA engine automatically generates and places a live **OCA Bracket Order** (`place_oca_bracket`) with Take Profit at `fill_price + AUTO_OCA_OFFSET` and Stop Loss at `fill_price - AUTO_OCA_OFFSET` (or inverted for short positions). `AUTO_OCA_OFFSET` is 30 points.
  - **Active Orders & Chart UI**: The newly placed TP (LMT) and SL (STP) bracket orders immediately appear in the **Active Orders panel** as live, editable orders. The chart renders a corresponding `long-position` or `short-position` drawing, perfectly aligned with the live TP and SL order prices. Dragging the SL or TP line on the chart directly modifies the live IBKR orders.
  - **Next to a Pending Bracket Entry**: A bracket entry from scenario B1 that has not filled does not count as an exit bracket for a position opened by another order. That position gets its own Auto-OCA bracket as soon as the execution details show that the known fills account for the whole position (on the position update alone, a pending bracket entry and one that has just filled look the same, so nothing is decided there). The pending bracket entry stays in place. If it fills later, its own TP/SL children become active as well, and the synchronizer keeps both exit sets at the position size.
  - **Closing Trade**: When used to close an existing position to flat, `_sync_sl_tp_volume()` automatically cleans up any orphaned SL/TP orders upon return to flat.

### B. Stop Orders (Position-Aware Entry/Exit)

These are dynamic orders whose behavior heavily depends on the **current position**.

- **Trigger**: Four buttons of the trade toolbar share this logic. The volume comes from the contracts input.
  - `B Stp` / `S Stp` (`/ibkr/buy_stop`, `/ibkr/sell_stop`) **schedule** the order: nothing is sent to IBKR until the current 5-minute bar completes, and the order is placed at the start of the next bar. A second click for the same bar is ignored. The `❌` button to the right of each one (`/ibkr/cancel_buy_stop`, `/ibkr/cancel_sell_stop`) cancels the scheduled task before it fires; it does not touch orders that are already at IBKR.
  - `B Late` / `S Late` (`/ibkr/late_buy_stop`, `/ibkr/late_sell_stop`) place the same order **immediately**.
  - In both cases the stop price comes from the last completed 5-minute bar: one tick above its high for a buy stop, one tick below its low for a sell stop.
- **Backend Flow**: When the order is actually placed (for a scheduled order: at the start of the next bar, not at the click), the backend queries the current signed position (`_get_signed_position()`). It then executes one of five distinct sub-scenarios:
  - **Scenario B1: Flat (No Position) -> Enter New Position**
    - The backend calculates dynamic Stop Loss (SL) and Take Profit (TP) prices based on recent bar data, swing highs/lows, and a predefined Profit/Loss ratio.
    - Places a **Bracket Order**:
      - Parent Order: Stop Entry (`transmit=False`).
      - Child 1: Take Profit Limit Order (`transmit=False`, linked to parent).
      - Child 2: Stop Loss Stop Order (`transmit=True`, linked to parent, triggers the whole group).
    - **Chart UI**: Renders a `long-position` or `short-position` visual tool on the chart, tying Entry, SL, and TP together.

  - **Scenario B2: Same Direction (Scale Up)**
    - The user is already long and clicks Buy Stop (or short and clicks Sell Stop).
    - Places a **Standalone Stop Order** (`orderRef="ScaleUp"`). No new SL/TP bracket is attached to avoid duplicate exit orders.
    - **Lifecycle**: Once filled, `_sync_sl_tp_volume()` automatically scales up the volume of the original entry's SL/TP orders to match the new larger position.

  - **Scenario B3: Opposite Direction, Exact Match (Close Position)**
    - The user is long N contracts and clicks Sell Stop for N contracts (or short N and clicks Buy Stop for N).
    - Places a **Standalone Stop Order** (`orderRef="CloseOnly"`). If an active stop order in the closing direction already exists, the backend adjusts that existing order's price instead of placing a new one, avoiding duplicate stop-loss orders for the same position direction.
    - The lookup (`_find_existing_sl_order`) accepts any active `STP` order in the closing direction: a bracket or OCA stop loss, but also a bare stop (scenario F), an earlier `CloseOnly` stop or the trade monitor's trailing stop (section 6). It only skips a pending bracket entry (an order that other open orders name as their parent), a bracket child whose parent entry has not filled yet, and a `PartialClose` stop (B5).
    - **Lifecycle**: When this order fills, the position drops to 0. `_sync_sl_tp_volume()` detects the zero position and automatically cancels all remaining active SL/TP orders.

  - **Scenario B4: Opposite Direction, Partial Match (Close + Enter Reverse)**
    - The user is long N contracts and clicks Sell Stop for M contracts (or short N and clicks Buy Stop for M), where M > N.
    - We first check if there is an existing stop order for the position (same lookup as in B3):
      1. If found, we **modify** the existing SL order price with the new stop price (protecting the existing N contracts), and then place a **New Bracket Order** (M - N contracts) to enter a net position in the opposite direction.
      2. If not found, we place **Two Distinct Orders**:
         - A Standalone Stop Order (N contracts) to close the existing position (`orderRef="CloseOnly"`).
         - A New Bracket Order (M - N contracts) to enter a net position in the opposite direction, complete with new SL and TP children.

  - **Scenario B5: Opposite Direction, Smaller Quantity (Partial Close)**
    - The user is long N contracts and clicks Sell Stop for M contracts (or short N and clicks Buy Stop for M), where M < N.
    - Places a **Standalone Stop Order** for M contracts (`orderRef="PartialClose"`). No SL/TP bracket is attached, and the existing SL/TP orders of the position are left as they are.
    - If a `PartialClose` stop is already working, the backend adjusts its price and quantity instead of placing a second one, so repeated clicks move the partial exit rather than stack several of them.
    - **Lifecycle**: When the stop fills, the position drops to N - M and `_sync_sl_tp_volume()` shrinks the existing SL/TP orders to the remaining size. The synchronizer never enlarges a `PartialClose` stop to the whole position. It reduces it only if the position has become smaller than the stop (in the delayed re-check, once all events of a fill have arrived), and cancels it when the position is flat or has reversed.
    - **Superseded by a full close**: A later stop for the whole position (B3 or B4) cancels the working `PartialClose` stop first, because both together would trade more contracts than the position holds. The `PartialClose` stop is also not counted as the position's exit bracket, so Auto-OCA still protects a position whose only closing order it is.
    - **Known limit**: The partial stop and the position's stop loss are separate orders at IBKR. If the market trades through both before the synchronizer has shrunk the stop loss, more contracts are closed than the position holds.
    - **Chart UI**: Renders like a bare stop (scenario F): a single dashed line that can be dragged to change the trigger price.

### C. Manual OCA Bracket Orders (One-Cancels-All)

Used when a user has an open position and wants to manually attach an SL and TP.

- **Trigger**: User fills the `SL` and `TP` price inputs and clicks the 📎 button (`btn-place-oca`). The Action select next to the inputs is disabled: the frontend derives the action from the live position (SELL to close a long, BUY to close a short) and refuses to submit when flat.
- **Backend Flow**:
  - Validates that an active position exists and that the action matches the prices (TP above SL requires SELL, TP below SL requires BUY).
  - Creates a Limit Order (for the TP) and a Stop Order (for the SL).
  - Groups them using IBKR's `IB.oneCancelsAll(ocaGroup=..., ocaType=1)`.
- **Lifecycle**:
  - Both orders become immediately active.
  - If the market hits the TP price, the Limit Order fills, and IBKR automatically cancels the Stop Order.
  - Conversely, if the SL is hit, the Stop Order fills, and the Limit Order is canceled.
- **Chart UI**: The frontend detects the `ocaGroup`, groups the two orders, and renders a `long-position` or `short-position` tool on the chart based on the provided prices.

### D. Breakout Stop OCA Orders (BO-STP-OCA)

Used to trade breakouts in either direction when the market is consolidating, automatically entering a position when the breakout occurs while canceling the opposite breakout order.

- **Trigger**: User inputs a higher price for Long (`L`) and a lower price for Short (`S`) in the `BO-STP:` panel, and clicks `⚡ BO` (`btn-place-bostp-oca`).
- **Validation**:
  - **Flat Position Only**: Only allowed when there is **no open position** (`position == 0`). If an active position exists, the order is blocked to keep order handling scenarios predictable and avoid conflicting reversal/scale-up interactions.
  - **Price Relationship**: The Long stop price must be strictly greater than the Short stop price (`highPrice > lowPrice`). The UI provides an interactive swap prompt if inverted.
  - **Volume**: Must be greater than 0.
  - **Market Price Check**: The UI warns the user if the current market price has already exceeded either stop price (which would trigger immediately).
- **Backend Flow**:
  - Validates flat position (`_get_signed_position() == 0`).
  - Creates two `StopOrder` instances:
    - Long: `StopOrder("BUY", volume, highPrice, tif="DAY")`
    - Short: `StopOrder("SELL", volume, lowPrice, tif="DAY")`
  - Tags both orders with `orderRef="BreakoutStop"`.
  - Groups them via IBKR's `IB.oneCancelsAll(orders=[long_order, short_order], ocaGroup=..., ocaType=1)`.
  - Transmits both orders to IBKR.
- **Lifecycle & Background Synchronization**:
  - **Pending State (Flat)**: Both stop orders remain active. The automated synchronizer (`_sync_sl_tp_volume()`) explicitly protects `BreakoutStop` orders while flat so they are not cancelled as orphans.
  - **Execution (Breakout Triggered)**: Once the market breaks out and one stop order fills, IBKR's OCA engine automatically cancels the other stop order.
  - **Automated Bracket Placement (In Position)**:
    - Upon fill, the backend automatically generates and places a new **OCA Bracket Order** (`place_oca_bracket`) to protect the position:
      - **Long BO Fill**: Stop Loss placed at the opposite (Short) BO price; Take Profit Limit placed one breakout range above the entry (`entryPrice + (highPrice - lowPrice)`).
      - **Short BO Fill**: Stop Loss placed at the opposite (Long) BO price; Take Profit Limit placed one breakout range below the entry (`entryPrice - (highPrice - lowPrice)`).
      - `entryPrice` is the average cost of the new position reported by IBKR (the fill price when the bracket is placed from the execution details), so a fill exactly at the stop price gives a 1:1 profit-to-risk ratio. The multiple is the constant `BOSTP_TP_RANGE_MULTIPLE` (1).
    - **Recognising the BO fill**: Because `positionEvent` usually arrives before `execDetailsEvent` (section 1), the fill is normally not known yet when the bracket has to be placed. `_on_position` therefore identifies the filled stop before the synchronizer runs (`_find_triggered_bostp_trade`): a `BreakoutStop` order in the direction of the new position that is not finished and whose stop price the entry price has reached. A position opened at a price inside the breakout range (for example by a market order sent while the pair is pending) is not a breakout and gets the default `AUTO_OCA_OFFSET` bracket. The same happens to a breakout stop that fills at a price better than its stop; none of the 14 stop-entry fills in the paper-trading log did.
    - In the **Active Orders panel**, the newly placed TP and SL bracket orders appear as active/editable orders. The completed breakout pair is no longer listed: `get_open_orders()` drops every order group whose orders are all done, so the pair disappears once one leg is `Filled` and the other `Cancelled`.
- **Chart UI**:
  - **Pending**: Renders as **two gray dotted horizontal rays** (`horizontal-ray` with `lineDash: [3, 3]`) at the respective Long and Short stop prices. Each ray can be interactively dragged on the chart to adjust the trigger price via `/ibkr/edit_order`.
  - **Filled**: Automatically transforms into a `long-position` or `short-position` drawing on the chart with anchors at the Entry price, opposite BO Stop Loss price, and the Take Profit price one breakout range away. The drawing is seamlessly backed by the live exit bracket orders, allowing interactive chart drag-editing of the live TP and SL levels.
  - **Closed**: Once the position is completely closed (position returns to 0), the drawing is automatically removed.

### E. Limit Orders (Buy / Sell Limit)

Used to place a standalone limit order at a specific price.

- **Trigger**: User inputs a price in the `LMT/STP:` field and clicks `B Lmt` or `S Lmt` (`/ibkr/limit_buy`, `/ibkr/limit_sell`).
- **Backend Flow**: Places a standard `LimitOrder` via IBKR.
- **Chart UI**: Renders as a single horizontal dashed line (`horizontal-ray`). It is colored **blue** (`#2196F3`) for Buy Limit orders and **grey** (`#9E9E9E`) for Sell Limit orders.
- **Lifecycle & Execution**:
  - Remains in the order book until the market reaches the specified price, at which point it fills. Exception: while the position is flat, any run of the synchronizer cancels it (see section 4), so a limit entry placed from flat can disappear before it fills, for example when IBKR sends another `position = 0` update.
  - **Flat Entry (New Position)**: When filled from flat (no open position), the Auto-OCA feature automatically attaches an SL/TP bracket to protect the initial position.
  - **Scale-Up Entry (Existing Position)**: When filled in the same direction as an existing position (e.g., selling limit on a pullback to scale into a short position between average cost and stop price), **no duplicate OCA bracket is created**. Instead, `_sync_sl_tp_volume()` automatically scales up both the existing Take Profit and Stop Loss order quantities to match the new total position size, keeping their original prices unchanged.
  - **Closing Direction (Existing Position)**: A limit order against the open position (e.g., a sell limit while long) is treated as a take-profit order by the synchronizer, which sets its quantity to the full position size (see section 4).

### F. Bare Stop Orders (Buy / Sell Stop at an Explicit Price)

Used to place a plain stop order at a price the user types in.

- **Trigger**: User inputs a price in the `LMT/STP:` field and clicks the `B Stp` or `S Stp` button of that panel (`/ibkr/bare_buy_stop`, `/ibkr/bare_sell_stop`). These are not the position-aware `B Stp` / `S Stp` buttons of scenario B.
- **Backend Flow**: Places a plain `StopOrder` (`tif="DAY"`, no `orderRef`, no bracket). The current position is not consulted.
- **Chart UI**: Renders as a single horizontal dashed line (`horizontal-ray`). It is colored **cyan** (`#1ED1E9`) for buy stops and **brown** (`#795448`) for sell stops.
- **Lifecycle & Execution**:
  - **Flat Entry (New Position)**: When filled from flat, the Auto-OCA feature attaches an SL/TP bracket, as for market and limit orders. Until it fills, any run of the synchronizer while flat cancels it (see section 4).
  - **Closing Direction (Existing Position)**: The order acts as the position's stop loss: the synchronizer keeps its quantity equal to the position size, and the position-aware stop buttons (B3/B4) re-price it instead of placing another stop.

---

## 3. Order Management & Modification Scenarios

Once orders are active, users can manage them via the UI or the chart.

### A. Editing Orders via Chart Dragging

- **User Action**: The user drags the Stop Loss, Take Profit, or Entry line of an order directly on the TradingView chart.
- **Execution**: `future_chart.js` handles the whole interaction (`drawing_tools.js` is not involved): `_handleDrawingUpdated` records the new anchor prices while an order drawing is dragged, `_handleMouseUp` fires on mouse release, and `_submitDrawingUpdates` dispatches one `edit_order` API call for every order whose price changed. The backend updates the `auxPrice` (for stops) or `lmtPrice` (for limits) and re-transmits the order to IBKR, cleanly preserving the order's existing structural fields (`parentId` for bracket children and `ocaGroup` for standalone OCA orders) without mutation so that IBKR's order revision checks succeed without Error 10326 ("OCA group revision is not allowed"). Note: Dragging the Entry line will **only** transmit an update if the entry order is still pending (not fulfilled). If the position is already open, dragging the entry line visually moves it, but no entry update is sent to the backend.

### B. Editing Orders via Text Inputs

- **User Action**: The user edits the quantity or price inputs in the "Active Orders" panel and clicks the ✏️ edit button.
- **Execution**: Similar to chart dragging, the backend modifies the live IBKR order with the new parameters.

### C. Converting to Market Order (Chase)

- **User Action**: The user clicks `→MKT` on a pending Stop or Limit order.
- **Execution**: The backend cancels the pending order and immediately issues a `MarketOrder` for the same action and volume.

### D. Canceling Orders

- **User Action**: The user clicks the ❌ button next to an order.
- **Execution**: The backend calls `ib.cancelOrder()`. If the canceled order was part of an OCA bracket, IBKR will typically cancel the grouped counterpart depending on the OCA type.

### E. Mass Deletion of Stop Losses

- **User Action**: The user clicks the third `❌` button of the trade toolbar, to the right of `S Late` (`btn-delete-stop-losses-future`).
- **Execution**: The backend iterates through all active trades, identifies orders of type `STP` or `STP LMT`, and cancels them all. This is not limited to stop losses: pending stop entries, `BreakoutStop` orders and bare stops are stop orders too and are cancelled with them.

---

## 4. Background Synchronization (`_sync_sl_tp_volume`)

To ensure SL/TP logic remains robust against manual interventions, split executions, or scale-up orders, the backend utilizes an automated synchronizer.

- **Triggers**:
  1. **Position update** (`_on_position`): the main trigger. It runs on every `positionEvent` for the contract, because only then does `ib.positions()` hold the new quantity (see section 1 for the order of the events). IBKR also sends position updates that no fill caused: at start-up and, as seen in the paper-trading log, further `position = 0` updates minutes or hours after a position was closed.
  2. **Order filled while flat** (`_on_order_status`): when an order of the contract reports `Filled` and the position is 0, the synchronizer runs as a safety net in case the position event is missing or stale.
  3. **Delayed re-check** (`_schedule_delayed_sync`): every execution (`_on_exec_details`) schedules one more run 1.5 seconds later, which also processes entry fills that still wait for their Auto-OCA bracket. The flat branch schedules the same re-check when it protects the children of a parent that has just filled.
- **Logic**:
  1. Reads the signed position and the active orders of the contract.
  2. **If flat (position = 0)**: Cancels every active order of the contract to prevent ghost entries, except:
     - `BreakoutStop` orders,
     - pending bracket entries (an order that other active orders name as their parent) and their children,
     - bracket children whose parent filled less than 2 seconds ago (a reversal may be in progress; the delayed re-check cancels them if the position stays flat).

     This is broader than SL/TP clean-up: standalone limit entries, bare stops and leftover `ScaleUp`, `CloseOnly` or `PartialClose` stops are cancelled as well.
  3. **If active (position != 0, Long or Short)**:
     - Cancels any residual `BreakoutStop` order.
     - Leaves pending bracket entries and the children of a parent that has not filled yet alone.
     - Keeps a `PartialClose` stop (B5) at its own quantity: it is cancelled if it points in the wrong direction and never enlarged. If it is larger than the position, the delayed re-check reduces it to the position size; the run on the position update leaves it alone, because the stop that caused that update still looks working then.
     - Treats every other order as an SL/TP order if it has an `ocaGroup`, a parent, one of the order references `BracketTP` / `BracketSL` / `TakeProfit` / `StopLoss`, or if it is a `STP`, `STP LMT` or `LMT` order in the closing direction. Bare stops and standalone limit orders in the closing direction therefore count as SL/TP orders.
     - Cancels SL/TP orders that point in the wrong direction. Updates the volume (`totalQuantity`) of the others to match the current position size without modifying their prices, and transmits the update to IBKR.

---

## 5. Request Guards

Two checks run in the backend (`backend.py`) before an order request reaches `ibkr_trading.py`.

### A. Daily Loss Limit

- **Rule**: The limit is reached when at least two different orders have executions with a negative realized PnL today (UTC date) on the active contract (`check_daily_loss_limit`).
- **Blocked (HTTP 403)**: Every request that creates a new order: `B Mkt` / `S Mkt`, the four position-aware stop buttons, `B Lmt` / `S Lmt`, the bare stop buttons and `⚡ BO`.
- **Still allowed**:
  - `C Mkt`, cancelling an order, cancelling a scheduled stop and the mass deletion of stop orders.
  - Editing an order or converting it to a market order, if the order points in the closing direction of the open position (`is_order_related_to_position`). An edited quantity may not exceed the position size.
  - A manual OCA bracket (📎) or a standalone stop through `/ibkr/place_stop_order`, if it closes the open position and its volume does not exceed the position size.
- **Side effect**: The trade monitor's end-of-day flatten (section 6) sends its closing order through `/ibkr/market_sell` / `/ibkr/market_buy`, so that order is rejected as well once the limit is reached.

### B. Contract Mismatch

Requests that carry an `instrumentId` and create an order (market, position-aware stop, limit, bare stop and breakout orders) are rejected with HTTP 409 when the chart shows a different contract than the one IBKR is trading, for example after a rollover. The user has to reload the page. `C Mkt` is not checked.

---

## 6. Automated Order Actions by the Trade Monitor

`future_trade_monitor.py` runs as a separate daemon process. It manages an open position through the backend's HTTP API, so its orders pass through the same code as the buttons.

### A. ABC Trailing Stop

- **Trigger**: Every completed 5-minute bar while a position is open. The monitor looks for an A-B-C pivot pattern (a higher low for a long position, a lower high for a short one) and waits for a bar to close beyond B.
- **Action**: Moves the stop to three ticks beyond C (below `C.low` for a long, above `C.high` for a short):
  - If active stop orders in the closing direction exist, the monitor picks the least protective one and re-prices it through `/ibkr/edit_order`, but only if the new price is nearer to the market. A `PartialClose` stop (B5) is not a candidate, because it is not the position's stop loss.
  - If none exists, it places a standalone stop for the whole position through `/ibkr/place_stop_order` with `orderRef="ABC_TrailingStop"`.

### B. End-of-Day Flatten

- **Trigger**: 17:15 in the instrument's time zone (Europe/Stockholm), once per day.
- **Action**: Cancels every active order of the contract through `/ibkr/cancel_order`, then closes any remaining position with `/ibkr/market_sell` or `/ibkr/market_buy`. Both endpoints are subject to the daily loss limit (section 5).
