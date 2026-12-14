import asyncio
import json
import os
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

from fastapi import HTTPException

# Pre-seed Avanza singleton BEFORE importing modules that import base_trading
# so tests run completely offline without hitting Avanza over the network.
import pacavanza.modules.avanza_instance as avanza_instance

avanza_instance._AVANZA_INSTANCE = MagicMock()
avanza_instance._ACCOUNT_ID = "test-account"

from pacavanza.backend import create_app
from pacavanza.config import IBKR_CLIENT_ID
from pacavanza.future_trade_monitor import FutureTradeMonitor
from pacavanza.modules.ibkr_client_instance import resolve_ibkr_local_symbol
from pacavanza.modules.ibkr_trading import IbkrTrading
from pacavanza.utils.utils import fetch_active_omxs30_future


def _make_future_meta(symbol: str, orderbook_id: str) -> dict:
    return {
        "OMXS30": {
            "timezone": "Europe/Stockholm",
            "market_open": "09:00",
            "market_close": "17:45",
            symbol.lower(): {
                "name": symbol.upper(),
                "orderbookId": orderbook_id,
                "tick_size": 0.25,
                "tick_coefficient": 1.0,
            },
        }
    }


def _find_route_handler(app, path: str, method: str = "POST"):
    for route in app.routes:
        if getattr(route, "path", None) == path and method in getattr(route, "methods", []):
            return route.endpoint
    raise AssertionError(f"Route {method} {path} not found")


class TestResolveIbkrLocalSymbol(unittest.TestCase):
    def test_uses_ephemeral_client_ids_and_retries_on_failure(self):
        connected_cids = []

        class FakeIB:
            def __init__(self):
                self.disconnected = False

            def connect(self, host, port, clientId, timeout=2.0):
                connected_cids.append(clientId)
                if len(connected_cids) == 1:
                    raise TimeoutError("simulated collision")

            def qualifyContracts(self, contract):
                contract.localSymbol = "OMXS306L"
                return [contract]

            def disconnect(self):
                self.disconnected = True

        with patch("pacavanza.modules.ibkr_client_instance.IB", FakeIB):
            sym = resolve_ibkr_local_symbol(max_retries=3, retry_delay=0.0)

        self.assertEqual(sym, "OMXS306L")
        self.assertEqual(len(connected_cids), 2)
        for cid in connected_cids:
            self.assertGreaterEqual(cid, 10000)
            self.assertLessEqual(cid, 99999)
            self.assertNotEqual(cid, IBKR_CLIENT_ID)
        self.assertNotEqual(connected_cids[0], connected_cids[1])


class TestFetchActiveOmxs30Future(unittest.TestCase):
    def test_selects_exact_target_inside_roll_window_and_uses_limit_50(self):
        today = date.today()
        near_expiry = (today + timedelta(days=3)).isoformat()
        next_expiry = (today + timedelta(days=35)).isoformat()
        captured_payloads = []

        fake_resp = MagicMock()
        fake_resp.raise_for_status = MagicMock()
        fake_resp.json.return_value = {
            "futureForwards": [
                {"name": "OMXS306L", "orderbookId": "1316518", "endDate": near_expiry},
                {"name": "OMXS307A", "orderbookId": "2667935", "endDate": next_expiry},
            ]
        }

        def fake_post(url, headers=None, json=None, impersonate=None, timeout=None):
            captured_payloads.append(json)
            return fake_resp

        with patch("curl_cffi.requests.post", side_effect=fake_post):
            res_targeted = fetch_active_omxs30_future(target_name="OMXS306L")
            res_auto_roll = fetch_active_omxs30_future(target_name=None)

        self.assertEqual(captured_payloads[0]["limit"], 50)
        self.assertIn("omxs306l", res_targeted["OMXS30"])
        self.assertEqual(res_targeted["OMXS30"]["omxs306l"]["name"], "OMXS306L")
        # Without target_name inside the 5-day roll window, it rolls to OMXS307A
        self.assertIn("omxs307a", res_auto_roll["OMXS30"])


class TestIbkrTradingFillLocalSymbol(unittest.TestCase):
    def test_fill_records_include_local_symbol(self):
        with patch.object(IbkrTrading, "__init__", lambda self, *args, **kwargs: None):
            trading = IbkrTrading()
            trading.ib = MagicMock()
            trading.contract = MagicMock()
            trading.contract.conId = 532484959
            trading.contract.localSymbol = "OMXS306L"
            trading.contract.multiplier = "100"
            trading._pending_entry_fills = []
            trading._on_change_callback = None
            trading._on_fill_callback = None
            trading._bostp_info = {}

        captured = []
        hist_fill = MagicMock()
        hist_fill.contract = trading.contract
        hist_fill.execution.side = "BOT"
        hist_fill.execution.price = 3303.25
        hist_fill.execution.time = datetime(2026, 12, 14, 9, 17, tzinfo=timezone.utc)
        hist_fill.execution.shares = 1.0
        hist_fill.execution.orderId = 518
        hist_fill.execution.execId = "exec-hist-1"
        trading.ib.fills.return_value = [hist_fill]

        trading._setup_trade_subscription(on_fill_callback=captured.append)
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0]["localSymbol"], "OMXS306L")

        live_trade = MagicMock()
        live_trade.contract = trading.contract
        live_trade.order.orderId = 520
        live_trade.order.orderType = "STP"
        live_fill = MagicMock()
        live_fill.execution.side = "SLD"
        live_fill.execution.price = 3299.75
        live_fill.execution.shares = 1.0
        live_fill.execution.execId = "exec-live-2"

        with patch.object(trading, "_is_standalone_entry_order", return_value=False):
            trading._on_exec_details(live_trade, live_fill)

        self.assertEqual(len(captured), 2)
        self.assertEqual(captured[1]["localSymbol"], "OMXS306L")


class TestBackendContractSyncAndGuards(unittest.TestCase):
    def test_lifespan_resyncs_active_future_to_ibkr_contract(self):
        fake_ib = MagicMock()
        fake_ib.isConnected.return_value = True
        fake_ib.trades.return_value = []
        fake_ib.openTrades.return_value = []
        fake_ib.positions.return_value = []
        fake_ib.fills.return_value = []
        fake_ib.reqAccountUpdates = MagicMock()
        fake_ib.reqAccountSummary = MagicMock()
        fake_ib.orderStatusEvent = MagicMock()
        fake_ib.newOrderEvent = MagicMock()
        fake_ib.openOrderEvent = MagicMock()
        fake_ib.errorEvent = MagicMock()
        fake_ib.execDetailsEvent = MagicMock()
        fake_ib.positionEvent = MagicMock()

        fake_contract = MagicMock()
        fake_contract.conId = 532484959
        fake_contract.localSymbol = "OMXS306L"
        fake_contract.multiplier = "100"

        def fake_fetch(target_name=None):
            if target_name and target_name.upper() == "OMXS306L":
                return _make_future_meta("OMXS306L", "1316518")
            return _make_future_meta("OMXS307A", "2667935")

        async def _run():
            with (
                patch(
                    "pacavanza.modules.ibkr_client_instance.resolve_ibkr_local_symbol",
                    return_value=None,
                ),
                patch(
                    "pacavanza.modules.ibkr_client_instance.init_ibkr_async",
                    new=AsyncMock(return_value=(fake_ib, fake_contract)),
                ),
                patch("pacavanza.modules.ibkr_client_instance.get_ib", return_value=fake_ib),
                patch(
                    "pacavanza.modules.ibkr_client_instance.get_contract",
                    return_value=fake_contract,
                ),
                patch("pacavanza.modules.ibkr_client_instance.is_connected", return_value=True),
                patch("pacavanza.modules.ibkr_client_instance.disconnect"),
                patch("pacavanza.backend.fetch_active_omxs30_future", side_effect=fake_fetch),
                patch("pacavanza.modules.ibkr_portfolio.IbkrPortfolio", return_value=MagicMock()),
            ):
                app = create_app()
                active_handler = _find_route_handler(app, "/active_future", "GET")
                before = await active_handler()
                self.assertEqual(before["name"], "OMXS307A")

                async with app.router.lifespan_context(app):
                    after = await active_handler()
                    self.assertEqual(after["name"], "OMXS306L")
                    self.assertEqual(after["key"], "omxs306l")

        asyncio.run(_run())

    def test_fills_saved_by_fill_local_symbol_not_mismatched_active_future(self):
        fake_ib = MagicMock()
        fake_ib.isConnected.return_value = True
        fake_contract = MagicMock()
        fake_contract.conId = 532484959
        fake_contract.localSymbol = "OMXS306L"
        fake_contract.multiplier = "100"

        captured_callbacks = {}
        mock_trading = MagicMock()
        mock_trading.contract = fake_contract

        def fake_setup_sub(on_change_callback=None, on_fill_callback=None):
            captured_callbacks["on_fill"] = on_fill_callback

        mock_trading._setup_trade_subscription.side_effect = fake_setup_sub

        async def _run():
            with tempfile.TemporaryDirectory() as tmpdir:
                cwd = os.getcwd()
                os.chdir(tmpdir)
                try:
                    with (
                        patch(
                            "pacavanza.modules.ibkr_client_instance.resolve_ibkr_local_symbol",
                            return_value=None,
                        ),
                        patch(
                            "pacavanza.modules.ibkr_client_instance.init_ibkr_async",
                            new=AsyncMock(return_value=(fake_ib, fake_contract)),
                        ),
                        patch("pacavanza.modules.ibkr_client_instance.get_ib", return_value=fake_ib),
                        patch(
                            "pacavanza.modules.ibkr_client_instance.get_contract",
                            return_value=fake_contract,
                        ),
                        patch("pacavanza.modules.ibkr_client_instance.is_connected", return_value=True),
                        patch("pacavanza.modules.ibkr_client_instance.disconnect"),
                        patch(
                            "pacavanza.backend.fetch_active_omxs30_future",
                            return_value=_make_future_meta("OMXS307A", "2667935"),
                        ),
                        patch("pacavanza.modules.ibkr_trading.IbkrTrading", return_value=mock_trading),
                        patch("pacavanza.modules.ibkr_portfolio.IbkrPortfolio", return_value=MagicMock()),
                    ):
                        app = create_app()
                        async with app.router.lifespan_context(app):
                            on_fill = captured_callbacks.get("on_fill")
                            self.assertIsNotNone(on_fill)
                            on_fill(
                                {
                                    "side": "buy",
                                    "price": 3303.25,
                                    "time": "2026-12-14T09:17:21+00:00",
                                    "quantity": 1.0,
                                    "orderId": 518,
                                    "execId": "exec-518",
                                    "localSymbol": "OMXS306L",
                                }
                            )

                    self.assertTrue(os.path.exists("fills_OMXS306L.json"))
                    self.assertFalse(os.path.exists("fills_OMXS307A.json"))
                    with open("fills_OMXS306L.json") as f:
                        saved = json.load(f)
                    self.assertEqual(len(saved), 1)
                    self.assertEqual(saved[0]["orderId"], 518)
                finally:
                    os.chdir(cwd)

        asyncio.run(_run())

    def test_contract_mismatch_guard_blocks_mismatched_entries_and_allows_close(self):
        mock_trading = MagicMock()
        mock_contract = MagicMock()
        mock_contract.localSymbol = "OMXS306L"
        mock_trading.contract = mock_contract
        mock_trading.place_market_buy = AsyncMock(return_value={"orderId": 1})
        mock_trading.get_position_info.return_value = {"position": 1, "avgCost": 3303.25}
        mock_trading.place_market_sell = AsyncMock(return_value={"orderId": 2})

        mock_portfolio = MagicMock()
        mock_portfolio.get_executions.return_value = []

        with patch(
            "pacavanza.backend.fetch_active_omxs30_future",
            return_value=_make_future_meta("OMXS306L", "1316518"),
        ):
            app = create_app(ibkr_trading=mock_trading, ibkr_portfolio=mock_portfolio)

        buy_handler = _find_route_handler(app, "/ibkr/market_buy", "POST")
        req_mismatch = MagicMock()
        req_mismatch.json = AsyncMock(
            return_value={"instrumentId": "omxs307a", "percentage": 1}
        )
        with self.assertRaises(HTTPException) as ctx:
            asyncio.run(buy_handler(req_mismatch))
        self.assertEqual(ctx.exception.status_code, 409)
        mock_trading.place_market_buy.assert_not_called()

        req_match = MagicMock()
        req_match.json = AsyncMock(
            return_value={"instrumentId": "omxs306l", "percentage": 1}
        )
        resp_ok = asyncio.run(buy_handler(req_match))
        self.assertEqual(resp_ok.status_code, 200)

        # market_close must remain permitted even if chart instrumentId is stale
        close_handler = _find_route_handler(app, "/ibkr/market_close", "POST")
        req_close = MagicMock()
        req_close.json = AsyncMock(return_value={"instrumentId": "omxs307a"})
        resp_close = asyncio.run(close_handler(req_close))
        self.assertEqual(resp_close.status_code, 200)


class TestFutureTradeMonitorSync(unittest.TestCase):
    def test_fetch_metadata_prefers_backend_active_future(self):
        monitor = FutureTradeMonitor()
        mock_resp = MagicMock()
        mock_resp.status = 200
        mock_resp.json = AsyncMock(
            return_value={
                "key": "omxs306l",
                "name": "OMXS306L",
                "timezone": "Europe/Stockholm",
                "market_open": "09:00",
                "market_close": "17:45",
            }
        )
        mock_cm = MagicMock()
        mock_cm.__aenter__ = AsyncMock(return_value=mock_resp)
        mock_cm.__aexit__ = AsyncMock(return_value=False)

        monitor._http = MagicMock()
        monitor._http.get.return_value = mock_cm

        meta = asyncio.run(monitor._fetch_metadata())
        monitor._init_contract(meta)
        self.assertEqual(monitor._contract_local_symbol, "OMXS306L")

    def test_init_contract_supports_nested_fallback_format(self):
        monitor = FutureTradeMonitor()
        monitor._init_contract(_make_future_meta("OMXS306L", "1316518")["OMXS30"])
        self.assertEqual(monitor._contract_local_symbol, "OMXS306L")


if __name__ == "__main__":
    unittest.main()
