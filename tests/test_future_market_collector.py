"""
Trade volume as FutureMarketCollector really collects it: the trade stream
callback that feeds each bar, and the reconciliation with Avanza's official
history once a bar has completed.

Every test drives the production code. Only what would leave the process is
replaced: the IBKR and Avanza lookups of the constructor, Redis, the history
request and the wait before it, and the files force_save_instrument writes.
"""

import asyncio
import io
import json
import unittest
from unittest.mock import MagicMock, patch

# Pre-seed the Avanza singleton BEFORE importing the collector, so that nothing
# reached from this module can log in to Avanza.
import pacavanza.modules.avanza_instance as avanza_instance

avanza_instance._AVANZA_INSTANCE = MagicMock()
avanza_instance._ACCOUNT_ID = "test-account"

from pacavanza.future_market_daemon import FutureMarketCollector

from tests.test_volume_indicators import (
    at,
    five_minute_bar,
    pin_instrument_data_clock,
    pin_module_clock,
)

# Shaped like a real instrument id, but X is not the month code of any future
# (those run from A to L): no contract, and so no ohlc_*.json data file, has it.
INSTRUMENT = "omxs300x"
# The nested list fetch_active_omxs30_future returns for the active contract.
ACTIVE_FUTURE = {
    "OMXS30": {
        "timezone": "Europe/Stockholm",
        "market_open": "09:00",
        "market_close": "17:45",
        INSTRUMENT: {
            "name": "OMXS300X",
            "orderbookId": "1234567",
            "tick_size": 0.25,
            "tick_coefficient": 1.0,
        },
    }
}
# The channel backend.py and the monitors subscribe to.
CHANNEL = "pacavanza:future_updates"


def epoch_ms(when):
    return int(when.timestamp() * 1000)


def trade(trade_id, price, volume, when, **flags):
    """A trade-web-push message, reduced to the fields the collector reads."""
    return {
        "tradeId": trade_id,
        "price": price,
        "volume": volume,
        "dealTime": epoch_ms(when),
        "cancelled": False,
        **flags,
    }


def as_saved(bar, saved_at=None):
    """
    A bar as the collector writes it to disk. With saved_at: the copy of the bar
    in progress that a save appends to the history file, which carries the time
    of the save as its end.
    """
    return {
        **bar,
        "start_time": bar["start_time"].isoformat(),
        "end_time": (saved_at or bar["end_time"]).isoformat(),
    }


class RecordingRedis:
    """Stands in for the Redis client and keeps what the collector publishes."""

    def __init__(self):
        self.messages = []

    async def publish(self, channel, message):
        self.messages.append((channel, json.loads(message)))


class CollectorTestCase(unittest.TestCase):
    """A real FutureMarketCollector whose dealings with the outside are replaced."""

    def setUp(self):
        # The collector logs the exceptions it swallows. An error in its log
        # means the code under test crashed, and a crash must not pass for
        # "the trade was ignored".
        self.enterContext(self.assertNoLogs("future_market_daemon", level="ERROR"))
        # The fixed timestamps of these tests are "now" on the live feed: the
        # wall clock reads the same trading day, 17:00 in Stockholm.
        self.pin_clock(at(15, 0))

        self.outside_calls = []  # ("wait", seconds), ("history request", arguments)
        self.official_history = []  # the bars Avanza's price chart answers with
        self.saved_files = []  # (path, payload) of every file force-saved
        self.refused = []  # roads to the network a test tried to take

        # The constructor asks IBKR which contract is active and Avanza for its
        # details, and it builds a Redis client.
        self.replace(
            "pacavanza.modules.ibkr_client_instance.resolve_ibkr_local_symbol",
            lambda: "OMXS300X",
        )
        self.replace(
            "pacavanza.future_market_daemon.fetch_active_omxs30_future",
            lambda target_name: ACTIVE_FUTURE,
        )
        self.replace("pacavanza.base_market_collector.aioredis.from_url", MagicMock())
        # Reconciliation waits (asyncio.sleep is replaced for the whole process
        # while a test runs), asks Avanza for its bars and saves the result.
        self.replace("pacavanza.future_market_daemon.asyncio.sleep", self.skip_wait)
        self.replace(
            "pacavanza.utils.utils.fetch_avanza_chart_history",
            self.answer_history_request,
        )
        self.replace(
            "pacavanza.base_market_collector.save_json_atomic", self.record_saved_file
        )
        # Safety net. Each replacement above sits where production looks the
        # name up today. Should production ever reach for the network another
        # way, the roads its libraries take are closed and the test fails:
        # curl_cffi starts every transfer in one of two methods (Avanza's
        # public API and push streams), everything else goes through Python
        # sockets (the Avanza account client, IBKR, Redis).
        for road in (
            "curl_cffi.Curl.perform",
            "curl_cffi.AsyncCurl.add_handle",
            "socket.getaddrinfo",
            "socket.socket.connect",
            "socket.socket.connect_ex",
        ):
            self.replace(road, self.refusing(road))
        self.addCleanup(self.assert_nothing_reached_for_the_network)

        self.collector = FutureMarketCollector(interval_seconds=300)
        # In production real_market_loop connects this client.
        self.redis = RecordingRedis()
        self.collector._redis = self.redis

    def replace(self, target, replacement, **options):
        self.enterContext(patch(target, replacement, **options))

    async def skip_wait(self, seconds):
        self.outside_calls.append(("wait", seconds))

    def answer_history_request(self, **arguments):
        self.outside_calls.append(("history request", arguments))
        return [dict(bar) for bar in self.official_history]

    def record_saved_file(self, path, payload):
        self.saved_files.append((path, payload))

    def refusing(self, road):
        def refuse(*_arguments, **_options):
            self.refused.append(road)
            raise AssertionError(f"a test tried to reach the network: {road}")

        return refuse

    def assert_nothing_reached_for_the_network(self):
        # Production may swallow the refusal like any failed request: check here.
        self.assertEqual(self.refused, [])

    def pin_clock(self, instant):
        """Freeze the wall clock of the bar archive and of the collector."""
        pin_instrument_data_clock(self, instant)
        pin_module_clock(self, "pacavanza.future_market_daemon", instant)
        pin_module_clock(self, "pacavanza.base_market_collector", instant)

    def run_collector(self, coroutine):
        """Run a collector coroutine, then the background work it started."""

        async def run():
            await coroutine
            while background := asyncio.all_tasks() - {asyncio.current_task()}:
                await asyncio.gather(*background)

        asyncio.run(run())

    def deliver_trade(self, message):
        self.run_collector(
            self.collector._trade_sse_callback(INSTRUMENT, "1", "TRADE", message)
        )

    def deliver_quote(self, message):
        self.run_collector(
            self.collector._sse_callback(INSTRUMENT, "1", "QUOTE", message)
        )

    @property
    def instrument_data(self):
        return self.collector.instrument_data[INSTRUMENT]

    def current_bar(self):
        return self.instrument_data.current_bars.get(INSTRUMENT)

    def archive(self):
        return self.instrument_data.completed_ohlc[INSTRUMENT]

    def published(self, message_type):
        return [
            message
            for _channel, message in self.redis.messages
            if message["type"] == message_type
        ]


class TestTradeStream(CollectorTestCase):
    """
    FutureMarketCollector._trade_sse_callback: which trades reach the volume of
    the bar in progress. On Monday 2026-10-12 the market, 09:00 to 17:45 in
    Stockholm, is open from 07:00 to 15:45 UTC.
    """

    def assert_nothing_recorded(self):
        self.assertIsNone(self.current_bar())
        self.assertIsNone(self.collector.last_price[INSTRUMENT])
        self.assertEqual(self.redis.messages, [])

    def test_live_trade_opens_the_bar_with_its_price_and_volume(self):
        self.deliver_trade(trade("T1", 3251.0, 2, at(7, 1)))

        self.assertEqual(
            self.current_bar(),
            five_minute_bar(at(7, 0), 3251.0, 3251.0, 3251.0, 3251.0, 2),
        )
        self.assertEqual(self.collector.last_price[INSTRUMENT], 3251.0)
        # Marked for the periodic snapshot of the bar in progress.
        self.assertIn(INSTRUMENT, self.collector._dirty_current)

    def test_live_trade_is_published_to_the_tape_and_as_a_bar_update(self):
        self.deliver_trade(trade("T1", 3251.0, 2, at(7, 1)))

        channels = [channel for channel, _message in self.redis.messages]
        self.assertEqual(channels, [CHANNEL, CHANNEL])
        tape, update = (message for _channel, message in self.redis.messages)
        self.assertEqual(
            tape,
            {
                "type": "trade",
                "instrument": INSTRUMENT,
                "data": {
                    "tradeId": "T1",
                    "price": 3251.0,
                    "volume": 2,
                    "dealTime": 1791788460000,  # 07:01:00Z
                    "cancelled": False,
                },
            },
        )
        self.assertEqual((update["type"], update["instrument"]), ("update", INSTRUMENT))
        self.assertEqual(
            update["bar"],
            {
                "start_time": "2026-10-12T07:00:00+00:00",
                "end_time": "2026-10-12T07:05:00+00:00",
                "open": 3251.0,
                "high": 3251.0,
                "low": 3251.0,
                "close": 3251.0,
                "volume": 2,
            },
        )
        self.assertEqual(update["meta"]["last_price"], 3251.0)

    def test_subscription_replay_is_ignored(self):
        """On every (re)connect Avanza replays recent trades, flagged as such."""
        self.deliver_trade(trade("T1", 3250.0, 10, at(7, 1), initialSubscription=True))

        self.assert_nothing_recorded()

    def test_cancelled_trade_is_ignored(self):
        self.deliver_trade(trade("T1", 3250.0, 5, at(7, 1), cancelled=True))

        self.assert_nothing_recorded()

    def test_partial_fills_of_one_trade_count_only_their_increment(self):
        """One tradeId reported at 2, then 3, then 4 contracts is 4, not 9."""
        volumes = []
        for reported in (2, 3, 4):
            self.deliver_trade(trade("T2", 3251.0, reported, at(7, 1)))
            volumes.append(self.current_bar()["volume"])

        self.assertEqual(volumes, [2, 3, 4])

    def test_repeated_trade_message_is_counted_once(self):
        self.deliver_trade(trade("T2", 3251.0, 4, at(7, 1)))
        self.deliver_trade(trade("T2", 3251.0, 4, at(7, 1)))  # the same again
        self.deliver_trade(trade("T2", 3251.0, 3, at(7, 1)))  # an older report, late
        self.deliver_trade(trade("T2", 3251.0, 4, at(7, 1)))  # and the latest again
        self.assertEqual(self.current_bar()["volume"], 4)

        self.deliver_trade(trade("T3", 3252.0, 5, at(7, 2)))  # another trade
        self.assertEqual(self.current_bar()["volume"], 9)

    def test_trades_without_an_id_are_each_counted_in_full(self):
        for _ in range(2):
            # No tradeId key at all.
            self.deliver_trade(
                {"price": 3250.0, "volume": 3, "dealTime": epoch_ms(at(7, 1))}
            )

        self.assertEqual(self.current_bar()["volume"], 6)

    def test_deal_time_is_read_as_epoch_milliseconds_digits_or_iso_text(self):
        deal_times = (
            ("epoch milliseconds", 1791788460000, at(7, 0)),  # 07:01:00Z
            ("milliseconds as float", 1791788760000.0, at(7, 5)),  # 07:06:00Z
            ("digit string", "1791789060000", at(7, 10)),  # 07:11:00Z
            ("ISO 8601 with Z", "2026-10-12T07:16:00.000Z", at(7, 15)),
            ("ISO 8601 with offset", "2026-10-12T09:21:00+02:00", at(7, 20)),
        )
        for number, (form, deal_time, bar_start) in enumerate(deal_times):
            with self.subTest(form):
                self.deliver_trade(
                    {
                        "tradeId": f"T{number}",
                        "price": 3250.0,
                        "volume": 1,
                        "dealTime": deal_time,
                    }
                )

                # A deal time that is not understood falls back to the wall
                # clock, pinned to 15:00, and the trade lands in that bar.
                self.assertEqual(self.current_bar()["start_time"], bar_start)

    def test_trade_without_a_readable_deal_time_gets_the_wall_clock_time(self):
        self.pin_clock(at(7, 31))

        self.deliver_trade({"tradeId": "T1", "price": 3250.0, "volume": 1})
        self.deliver_trade(
            {"tradeId": "T2", "price": 3250.0, "volume": 2, "dealTime": "just now"}
        )

        self.assertEqual(
            self.current_bar(),
            five_minute_bar(at(7, 30), 3250.0, 3250.0, 3250.0, 3250.0, 3),
        )

    def test_trades_outside_market_hours_are_dropped(self):
        closed_market = (
            ("before the open", at(6, 30)),  # 08:30 in Stockholm
            ("after the close", at(16, 30)),  # 18:30 in Stockholm
            ("on a Saturday", at(8, 0, day=10)),  # 10:00 in Stockholm
        )
        for number, (moment, when) in enumerate(closed_market):
            with self.subTest(moment):
                self.deliver_trade(trade(f"T{number}", 3250.0, 5, when))

                self.assertIsNone(self.current_bar())
                self.assertIsNone(self.collector.last_price[INSTRUMENT])
                self.assertEqual(self.published("update"), [])

    def test_quote_moves_the_prices_of_the_bar_but_never_its_volume(self):
        self.deliver_trade(trade("T1", 3250.0, 5, at(7, 1)))

        self.deliver_quote(
            {
                "orderbookId": "1234567",
                "buyPrice": 3255.0,
                "sellPrice": 3255.5,
                "closingPrice": 3240.0,
                "highestPrice": 3260.5,
                "lowestPrice": 3237.5,
                "lastPrice": 3255.25,
                "totalValueTraded": 69291945,
                "totalVolumeTraded": 24248,
                "change": 15.25,
                "changePercent": 0.0047,
                "spreadPercent": 0.0002,
                "volumeWeightedAveragePrice": None,
                "updated": "2026-10-12T07:02:00.024Z",
                "lastPriceUpdated": "2026-10-12T07:02:00.000Z",
            }
        )

        self.assertEqual(
            self.current_bar(),
            five_minute_bar(at(7, 0), 3250.0, 3255.25, 3250.0, 3255.25, 5),
        )


class TestHistoryReconciliation(CollectorTestCase):
    """
    FutureMarketCollector._reconcile_history_after_completion: after a bar has
    completed, Avanza's official bars replace the local bars whose volume
    differs and fill in the ones missing locally.
    """

    def archive_locally(self, *bars):
        self.instrument_data.completed_ohlc[INSTRUMENT] = list(bars)

    def reconcile(self):
        self.run_collector(
            self.collector._reconcile_history_after_completion(INSTRUMENT)
        )

    def test_avanza_is_asked_for_this_instrument_after_a_wait(self):
        """Avanza needs a moment to finalise the bar that has just closed."""
        # A bar length and session hours of its own, unlike the values that
        # production and the history request fall back to.
        self.collector.interval_seconds = 60
        self.collector.instrument_list[INSTRUMENT].update(
            timezone="Europe/Helsinki", market_open="10:00", market_close="18:25"
        )

        self.reconcile()

        steps = [step for step, _detail in self.outside_calls]
        self.assertEqual(steps, ["wait", "history request"])
        seconds, arguments = (detail for _step, detail in self.outside_calls)
        self.assertGreater(seconds, 0)
        self.assertEqual(
            arguments,
            {
                "orderbook_id": "1234567",
                "interval_seconds": 60,
                "tz_name": "Europe/Helsinki",
                "open_str": "10:00",
                "close_str": "18:25",
            },
        )

    def test_official_volume_replaces_the_local_bar(self):
        """Whether Avanza counted more than the trade stream delivered, or less."""
        self.archive_locally(
            five_minute_bar(at(7, 0), 3250.0, 3255.0, 3248.0, 3252.0, 10),
            five_minute_bar(at(7, 5), 3252.0, 3254.0, 3251.0, 3253.0, 60),
        )
        self.official_history = [
            five_minute_bar(at(7, 0), 3250.0, 3256.0, 3247.5, 3252.0, 45.0),
            five_minute_bar(at(7, 5), 3252.0, 3254.5, 3250.5, 3253.0, 52.0),
        ]

        self.reconcile()

        self.assertEqual(
            self.archive(),
            [
                five_minute_bar(at(7, 0), 3250.0, 3256.0, 3247.5, 3252.0, 45.0),
                five_minute_bar(at(7, 5), 3252.0, 3254.5, 3250.5, 3253.0, 52.0),
            ],
        )

    def test_official_bar_missing_locally_is_added_in_time_order(self):
        self.archive_locally(
            five_minute_bar(at(7, 0), 3250.0, 3255.0, 3248.0, 3252.0, 18),
            five_minute_bar(at(7, 10), 3253.0, 3254.0, 3250.0, 3251.0, 7),
        )
        self.official_history = [
            five_minute_bar(at(7, 0), 3250.0, 3255.0, 3248.0, 3252.0, 18.0),
            five_minute_bar(at(7, 5), 3252.0, 3254.0, 3251.0, 3253.0, 30.0),
            five_minute_bar(at(7, 10), 3253.0, 3254.0, 3250.0, 3251.0, 7.0),
        ]

        self.reconcile()

        self.assertEqual(
            [(bar["start_time"], bar["volume"]) for bar in self.archive()],
            [(at(7, 0), 18), (at(7, 5), 30.0), (at(7, 10), 7)],
        )
        (correction,) = self.published("history_correction")
        self.assertEqual(
            [bar["start_time"] for bar in correction["bars"]],
            ["2026-10-12T07:05:00+00:00"],
        )

    def test_bars_older_than_the_history_window_are_dropped(self):
        self.instrument_data.max_history_hours = 24
        self.pin_clock(at(7, 20, day=13))
        self.archive_locally(
            # Ended 24 h 15 min before the pinned clock: outside the window.
            five_minute_bar(at(7, 0), 3250.0, 3255.0, 3248.0, 3252.0, 18),
            # Ended 23 h 45 min before it: inside.
            five_minute_bar(at(7, 30), 3252.0, 3254.0, 3251.0, 3253.0, 7),
        )
        self.official_history = [
            five_minute_bar(at(7, 10, day=13), 3260.0, 3262.0, 3259.0, 3261.0, 30.0)
        ]

        self.reconcile()

        self.assertEqual(
            [bar["start_time"] for bar in self.archive()],
            [at(7, 30), at(7, 10, day=13)],
        )

    def test_bar_avanza_has_not_finished_is_left_out(self):
        """Avanza's chart also lists the bar still in progress: not history yet."""
        self.pin_clock(at(7, 7))
        self.archive_locally(
            five_minute_bar(at(7, 0), 3250.0, 3255.0, 3248.0, 3252.0, 10)
        )
        self.official_history = [
            five_minute_bar(at(7, 0), 3250.0, 3256.0, 3247.5, 3252.0, 45.0),
            five_minute_bar(at(7, 5), 3252.0, 3252.5, 3252.0, 3252.5, 3.0),
        ]

        self.reconcile()

        self.assertEqual(
            self.archive(),
            [five_minute_bar(at(7, 0), 3250.0, 3256.0, 3247.5, 3252.0, 45.0)],
        )
        (correction,) = self.published("history_correction")
        self.assertEqual(
            [bar["start_time"] for bar in correction["bars"]],
            ["2026-10-12T07:00:00+00:00"],
        )

    def test_startup_sync_leaves_out_the_bar_avanza_has_not_finished(self):
        self.pin_clock(at(7, 7))
        self.archive_locally(
            five_minute_bar(at(7, 0), 3250.0, 3255.0, 3248.0, 3252.0, 10)
        )
        self.official_history = [
            five_minute_bar(at(7, 0), 3250.0, 3256.0, 3247.5, 3252.0, 45.0),
            five_minute_bar(at(7, 5), 3252.0, 3252.5, 3252.0, 3252.5, 3.0),
        ]

        self.collector._sync_avanza_history()

        self.assertEqual(
            self.archive(),
            [five_minute_bar(at(7, 0), 3250.0, 3256.0, 3247.5, 3252.0, 45.0)],
        )

    def test_bar_avanza_listed_early_completes_with_its_own_trades(self):
        """
        What leaving it out prevents: Avanza's first seconds of a bar were filed
        as that bar, and published as the completed bar when it ended.
        """
        self.pin_clock(at(7, 5, 20))  # when the 07:00 bar is reconciled
        self.official_history = [
            five_minute_bar(at(7, 0), 3250.0, 3250.0, 3250.0, 3250.0, 10.0),
            five_minute_bar(at(7, 5), 3252.0, 3252.0, 3252.0, 3252.0, 3.0),
        ]
        self.deliver_trade(trade("T1", 3250.0, 10, at(7, 1)))
        self.deliver_trade(trade("T2", 3252.0, 3, at(7, 5, 10)))  # 07:00 completes
        self.deliver_trade(trade("T3", 3260.0, 47, at(7, 9, 30)))

        self.official_history = []  # Avanza has nothing for the next round
        self.deliver_trade(trade("T4", 3259.0, 1, at(7, 10, 2)))  # 07:05 completes

        self.assertEqual(
            self.published("completed")[-1]["bar"],
            {
                "start_time": "2026-10-12T07:05:00+00:00",
                "end_time": "2026-10-12T07:10:00+00:00",
                "open": 3252.0,
                "high": 3260.0,
                "low": 3252.0,
                "close": 3260.0,
                "volume": 50,
            },
        )

    def test_corrected_bars_are_saved_and_published_as_a_history_correction(self):
        self.archive_locally(
            five_minute_bar(at(7, 0), 3250.0, 3255.0, 3248.0, 3252.0, 10),
            five_minute_bar(at(7, 5), 3252.0, 3254.0, 3251.0, 3253.0, 7),
        )
        self.official_history = [
            five_minute_bar(at(7, 0), 3250.0, 3256.0, 3247.5, 3252.0, 45.0),
            five_minute_bar(at(7, 5), 3252.0, 3254.0, 3251.0, 3253.0, 7.0),
        ]

        self.reconcile()

        corrected = {
            "start_time": "2026-10-12T07:00:00+00:00",
            "end_time": "2026-10-12T07:05:00+00:00",
            "open": 3250.0,
            "high": 3256.0,
            "low": 3247.5,
            "close": 3252.0,
            "volume": 45.0,
        }
        untouched = {
            "start_time": "2026-10-12T07:05:00+00:00",
            "end_time": "2026-10-12T07:10:00+00:00",
            "open": 3252.0,
            "high": 3254.0,
            "low": 3251.0,
            "close": 3253.0,
            "volume": 7,
        }
        # The history file holds the whole archive, the correction only the bar
        # that changed.
        self.assertEqual(
            self.saved_files, [("ohlc_omxs300x.json", [corrected, untouched])]
        )
        self.assertEqual(
            self.redis.messages,
            [
                (
                    CHANNEL,
                    {
                        "type": "history_correction",
                        "instrument": INSTRUMENT,
                        "bars": [corrected],
                    },
                )
            ],
        )

    def test_history_that_agrees_is_neither_saved_nor_published(self):
        self.archive_locally(
            five_minute_bar(at(7, 0), 3250.0, 3255.0, 3248.0, 3252.0, 18),
            five_minute_bar(at(7, 5), 3252.0, 3254.0, 3251.0, 3253.0, 7),
        )
        # Local volumes are whole contracts; Avanza reports the same as floats.
        self.official_history = [
            five_minute_bar(at(7, 0), 3250.0, 3255.0, 3248.0, 3252.0, 18.0),
            five_minute_bar(at(7, 5), 3252.0, 3254.0, 3251.0, 3253.0, 7.0),
        ]

        self.reconcile()

        self.assertEqual(self.saved_files, [])
        self.assertEqual(self.redis.messages, [])
        self.assertEqual([bar["volume"] for bar in self.archive()], [18, 7])

    def test_bar_completed_by_the_trade_stream_gets_its_official_volume(self):
        """The whole path: trades close a bar, which schedules its reconciliation."""
        self.official_history = [
            five_minute_bar(at(7, 0), 3250.0, 3256.0, 3247.5, 3252.0, 45.0)
        ]

        self.deliver_trade(trade("T1", 3250.0, 10, at(7, 1)))
        self.deliver_trade(trade("T2", 3252.0, 3, at(7, 5, 10)))  # opens the next bar

        completed = self.published("completed")
        corrections = self.published("history_correction")
        self.assertEqual([message["bar"]["volume"] for message in completed], [10])
        self.assertEqual(
            [bar["volume"] for message in corrections for bar in message["bars"]],
            [45.0],
        )
        self.assertEqual([bar["volume"] for bar in self.archive()], [45.0])


class TestHistoryFile(CollectorTestCase):
    """
    What survives a restart. A save appends the bar in progress to the history
    file, stamped with the time of the save, and a start restores that bar as
    the bar in progress: the copy in the file is not a completed bar.
    """

    def files_on_disk(self, history, in_progress):
        """Let the collector find these two files where it reads them at a start."""
        contents = {
            f"ohlc_{INSTRUMENT}.json": json.dumps(history),
            f"ohlc_current_{INSTRUMENT}.json": json.dumps(in_progress),
        }

        def open_file(path, mode):
            if mode != "r" or path not in contents:
                raise FileNotFoundError(path)
            return io.StringIO(contents[path])

        self.replace("pacavanza.base_market_collector.open", open_file, create=True)

    def test_last_bar_of_the_session_is_restored_once(self):
        """The evening stop saved it hours after it ended; the next start reads it."""
        finished = five_minute_bar(at(15, 35), 3370.0, 3372.0, 3369.0, 3371.0, 35.0)
        local = five_minute_bar(at(15, 40), 3375.0, 3375.75, 3370.8, 3370.81, 2025)
        self.files_on_disk(
            history=[as_saved(finished), as_saved(local, saved_at=at(21, 0))],
            in_progress=as_saved(local),
        )
        self.pin_clock(at(6, 0, day=13))

        self.collector.load_all_ohlc_from_disk()

        self.assertEqual(self.archive(), [finished])
        self.assertEqual(self.current_bar(), local)

    def test_start_keeps_one_copy_of_the_last_bar_of_the_session(self):
        """Two stops on days without trading, each of which added a copy."""
        finished = five_minute_bar(at(15, 35), 3370.0, 3372.0, 3369.0, 3371.0, 35.0)
        official = five_minute_bar(at(15, 40), 3371.0, 3375.75, 3370.75, 3372.0, 21.0)
        local = five_minute_bar(at(15, 40), 3375.0, 3375.75, 3370.8, 3370.81, 2025)
        self.files_on_disk(
            history=[
                as_saved(finished),
                as_saved(official),  # filed by the sync of the next morning
                as_saved(local, saved_at=at(21, 0, day=13)),
                as_saved(local, saved_at=at(21, 0, day=14)),
            ],
            in_progress=as_saved(local),
        )
        self.pin_clock(at(6, 0, day=15))

        self.collector.load_all_ohlc_from_disk()

        self.assertEqual(self.archive(), [finished, official])
        self.assertEqual(self.current_bar(), local)

    def test_bar_restored_as_in_progress_is_not_also_a_completed_bar(self):
        """A restart in the middle of a bar, which then trades on to its end."""
        finished = five_minute_bar(at(7, 25), 3250.0, 3255.0, 3248.0, 3252.0, 180)
        local = five_minute_bar(at(7, 30), 3252.0, 3254.0, 3251.0, 3253.0, 40)
        self.files_on_disk(
            history=[as_saved(finished), as_saved(local, saved_at=at(7, 32, 10))],
            in_progress=as_saved(local),
        )
        self.pin_clock(at(7, 33))

        self.collector.load_all_ohlc_from_disk()
        self.assertEqual(self.archive(), [finished])

        self.deliver_trade(trade("T1", 3256.0, 12, at(7, 34)))
        self.deliver_trade(trade("T2", 3257.0, 1, at(7, 35, 1)))
        self.assertEqual(
            self.archive(),
            [finished, five_minute_bar(at(7, 30), 3252.0, 3256.0, 3251.0, 3256.0, 52)],
        )

    def test_save_appends_the_bar_in_progress_to_the_history(self):
        finished = five_minute_bar(at(7, 25), 3250.0, 3255.0, 3248.0, 3252.0, 180)
        local = five_minute_bar(at(7, 30), 3252.0, 3254.0, 3251.0, 3253.0, 40)
        self.instrument_data.completed_ohlc[INSTRUMENT] = [finished]
        self.instrument_data.current_bars[INSTRUMENT] = local
        expected = {
            f"ohlc_{INSTRUMENT}.json": [
                as_saved(finished),
                as_saved(local, saved_at=at(7, 32, 10)),
            ],
            f"ohlc_current_{INSTRUMENT}.json": as_saved(local),
        }
        self.pin_clock(at(7, 32, 10))

        self.collector.force_save_instrument(INSTRUMENT)

        self.assertEqual(dict(self.saved_files), expected)

    def test_save_adds_no_copy_of_a_bar_the_history_already_holds(self):
        """After the morning sync the archive holds Avanza's copy of that bar."""
        official = five_minute_bar(at(15, 40), 3371.0, 3375.75, 3370.75, 3372.0, 21.0)
        local = five_minute_bar(at(15, 40), 3375.0, 3375.75, 3370.8, 3370.81, 2025)
        self.instrument_data.completed_ohlc[INSTRUMENT] = [official]
        self.instrument_data.current_bars[INSTRUMENT] = local
        expected = {
            f"ohlc_{INSTRUMENT}.json": [as_saved(official)],
            f"ohlc_current_{INSTRUMENT}.json": as_saved(local),
        }
        self.pin_clock(at(6, 0, day=13))

        self.collector.force_save_instrument(INSTRUMENT)

        self.assertEqual(dict(self.saved_files), expected)

    def test_save_adds_no_copy_of_a_bar_older_than_the_history(self):
        """A restart that outlasted the restored bar: Avanza has filed later ones."""
        later = five_minute_bar(at(7, 35), 3253.0, 3257.0, 3252.0, 3256.0, 90.0)
        restored = five_minute_bar(at(7, 30), 3252.0, 3254.0, 3251.0, 3253.0, 40)
        self.instrument_data.completed_ohlc[INSTRUMENT] = [later]
        self.instrument_data.current_bars[INSTRUMENT] = restored
        expected = {
            f"ohlc_{INSTRUMENT}.json": [as_saved(later)],
            f"ohlc_current_{INSTRUMENT}.json": as_saved(restored),
        }
        self.pin_clock(at(7, 41))

        self.collector.force_save_instrument(INSTRUMENT)

        self.assertEqual(dict(self.saved_files), expected)


if __name__ == "__main__":
    unittest.main()
