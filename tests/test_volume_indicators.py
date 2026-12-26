import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from pacavanza.indicators.indicators import (
    calculate_volume_sma,
    calculate_rvol,
    incremental_rvol_update,
    calculate_rvol_tod,
    calculate_cumulative_rvol,
    incremental_cumulative_rvol_update,
)
from pacavanza.modules.instrument_data import InstrumentData


def pin_module_clock(test_case, module_name, instant):
    """Freeze datetime.now() as the named module sees it, until the test ends."""

    class PinnedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            # Same contract as datetime.now: aware in tz, naive local time without.
            if tz is None:
                return instant.astimezone().replace(tzinfo=None)
            return instant.astimezone(tz)

    patcher = patch(f"{module_name}.datetime", PinnedDateTime)
    patcher.start()
    test_case.addCleanup(patcher.stop)


def pin_instrument_data_clock(test_case, instant):
    """
    Freeze the wall clock that InstrumentData trims its bar history against.

    When a bar completes, InstrumentData drops every archived bar that ended
    more than max_history_hours (30 days by default) before datetime.now().
    A test that completes a bar from fixed timestamps pins the clock next to
    those timestamps first; otherwise its bars are trimmed away as soon as the
    real date has moved past that window.
    """
    pin_module_clock(test_case, "pacavanza.modules.instrument_data", instant)


def at(hour, minute, second=0, day=12):
    """A UTC instant on Monday 2026-10-12, or on another day of that October."""
    return datetime(2026, 10, day, hour, minute, second, tzinfo=timezone.utc)


def five_minute_bar(start, open_, high, low, close, volume):
    """A 5-minute bar as InstrumentData keeps it."""
    return {
        "start_time": start,
        "end_time": start + timedelta(minutes=5),
        "open": open_,
        "high": high,
        "low": low,
        "close": close,
        "volume": volume,
    }


class TestVolumeIndicators(unittest.TestCase):
    def test_calculate_volume_sma(self):
        # Empty list
        self.assertEqual(calculate_volume_sma([]), [])

        # Small list (< 20 items)
        vols = [100.0, 200.0, 300.0]
        sma = calculate_volume_sma(vols, length=20)
        self.assertEqual(len(sma), 3)
        self.assertAlmostEqual(sma[0], 100.0)
        self.assertAlmostEqual(sma[1], 150.0)
        self.assertAlmostEqual(sma[2], 200.0)

        # Exact 20 items with constant volume
        vols_const = [500.0] * 25
        sma_const = calculate_volume_sma(vols_const, length=20)
        self.assertEqual(len(sma_const), 25)
        self.assertAlmostEqual(sma_const[-1], 500.0)

    def test_calculate_rvol(self):
        # Empty list
        self.assertEqual(calculate_rvol([]), [])

        # First bar defaults to 1.0
        self.assertEqual(calculate_rvol([500.0]), [1.0])

        # Normal volume series: prior 20 bars average 100, current bar has 200 -> RVOL = 2.0
        prior = [100.0] * 20
        vols = prior + [200.0]
        rvol = calculate_rvol(vols, length=20)
        self.assertEqual(len(rvol), 21)
        self.assertAlmostEqual(rvol[-1], 2.0)

        # 1.5x breakout volume
        vols_breakout = prior + [150.0]
        rvol_breakout = calculate_rvol(vols_breakout, length=20)
        self.assertAlmostEqual(rvol_breakout[-1], 1.5)

        # Subdued volume (0.5x)
        vols_subdued = prior + [50.0]
        rvol_subdued = calculate_rvol(vols_subdued, length=20)
        self.assertAlmostEqual(rvol_subdued[-1], 0.5)

    def test_incremental_rvol_update(self):
        # Empty prior returns 1.0
        self.assertEqual(incremental_rvol_update(100.0, []), 1.0)

        # Prior average is 100, current volume is 250 -> 2.5x
        prev = [100.0] * 20
        self.assertAlmostEqual(incremental_rvol_update(250.0, prev, length=20), 2.5)

        # Zero prior volume handles gracefully
        self.assertEqual(incremental_rvol_update(100.0, [0.0, 0.0]), 1.0)

    def test_calculate_rvol_tod(self):
        # Test time of day volume calculation across multiple days
        bars = [
            # Day 1: 09:00 (100), 09:05 (200)
            {"start_time": "2026-10-01T07:00:00+00:00", "volume": 100.0},
            {"start_time": "2026-10-01T07:05:00+00:00", "volume": 200.0},
            # Day 2: 09:00 (300), 09:05 (200)
            {"start_time": "2026-10-02T07:00:00+00:00", "volume": 300.0},
            {"start_time": "2026-10-02T07:05:00+00:00", "volume": 200.0},
        ]
        # Average for 09:00 is (100 + 300) / 2 = 200.0
        # Average for 09:05 is (200 + 200) / 2 = 200.0
        tod_rvol = calculate_rvol_tod(bars, timezone_str="Europe/Stockholm")
        self.assertEqual(len(tod_rvol), 4)
        # Day 1 09:00 has 100 / 200 = 0.5
        self.assertAlmostEqual(tod_rvol[0], 0.5)
        # Day 2 09:00 has 300 / 200 = 1.5
        self.assertAlmostEqual(tod_rvol[2], 1.5)
        # Day 1 09:05 has 200 / 200 = 1.0
        self.assertAlmostEqual(tod_rvol[1], 1.0)

    def test_calculate_cumulative_rvol(self):
        # Test cumulative volume at time (TradingView Rel vol anchor=1D mode=Cumulative)
        bars = [
            # Day 1: 09:00 (100, cum=100), 09:05 (200, cum=300)
            {"start_time": "2026-10-01T07:00:00+00:00", "volume": 100.0},
            {"start_time": "2026-10-01T07:05:00+00:00", "volume": 200.0},
            # Day 2: 09:00 (200, cum=200), 09:05 (400, cum=600)
            {"start_time": "2026-10-02T07:00:00+00:00", "volume": 200.0},
            {"start_time": "2026-10-02T07:05:00+00:00", "volume": 400.0},
        ]
        # Day 1 has no prior days -> default 1.0
        # Day 2 09:00 has cum=200, Day 1 09:00 has cum=100 -> ratio = 2.0
        # Day 2 09:05 has cum=600, Day 1 09:05 has cum=300 -> ratio = 2.0
        cum_rvol = calculate_cumulative_rvol(
            bars, length_days=20, timezone_str="Europe/Stockholm"
        )
        self.assertEqual(len(cum_rvol), 4)
        self.assertAlmostEqual(cum_rvol[0], 1.0)
        self.assertAlmostEqual(cum_rvol[1], 1.0)
        self.assertAlmostEqual(cum_rvol[2], 2.0)
        self.assertAlmostEqual(cum_rvol[3], 2.0)

    def test_incremental_cumulative_rvol_update(self):
        prior_map = {
            "2026-10-01": {"09:00": 100.0, "09:05": 300.0},
            "2026-10-02": {"09:00": 200.0, "09:05": 500.0},
        }
        # Average prior at 09:00 is (100 + 200) / 2 = 150.0
        # Today cumulative at 09:00 is 300.0 -> ratio = 2.0
        ratio = incremental_cumulative_rvol_update(
            300.0, "09:00", prior_map, length_days=20
        )
        self.assertAlmostEqual(ratio, 2.0)

    def test_instrument_data_trade_volume_aggregation(self):
        # On the live feed a trade's timestamp is "now", so pin the wall clock to
        # the last trade below. Unpinned, these fixed dates are older than the
        # default 30-day history window and the completed bar is trimmed at once.
        pin_instrument_data_clock(
            self, datetime(2026, 10, 12, 7, 5, 1, tzinfo=timezone.utc)
        )

        id_data = InstrumentData(interval_seconds=300, instrument_id="OMXS306J")

        # Trade 1 at 09:01:00
        t1 = datetime(2026, 10, 12, 7, 1, 0, tzinfo=timezone.utc)
        id_data.add_trade(price=3250.0, volume=5, timestamp=t1)

        bar = id_data.current_bars["OMXS306J"]
        self.assertEqual(bar["open"], 3250.0)
        self.assertEqual(bar["high"], 3250.0)
        self.assertEqual(bar["low"], 3250.0)
        self.assertEqual(bar["close"], 3250.0)
        self.assertEqual(bar["volume"], 5)

        # Trade 2 at 09:02:30 (higher price, vol 10)
        t2 = datetime(2026, 10, 12, 7, 2, 30, tzinfo=timezone.utc)
        id_data.add_trade(price=3255.0, volume=10, timestamp=t2)
        self.assertEqual(bar["high"], 3255.0)
        self.assertEqual(bar["low"], 3250.0)
        self.assertEqual(bar["close"], 3255.0)
        self.assertEqual(bar["volume"], 15)

        # Trade 3 at 09:04:00 (lower price, vol 3)
        t3 = datetime(2026, 10, 12, 7, 4, 0, tzinfo=timezone.utc)
        id_data.add_trade(price=3248.0, volume=3, timestamp=t3)
        self.assertEqual(bar["high"], 3255.0)
        self.assertEqual(bar["low"], 3248.0)
        self.assertEqual(bar["close"], 3248.0)
        self.assertEqual(bar["volume"], 18)

        # Trade 4 at 09:05:01 (next 5m bar starts!)
        t4 = datetime(2026, 10, 12, 7, 5, 1, tzinfo=timezone.utc)
        id_data.add_trade(price=3252.0, volume=7, timestamp=t4)

        # Previous bar should be archived into completed_ohlc with its full volume 18
        completed = id_data.completed_ohlc["OMXS306J"]
        self.assertEqual(len(completed), 1)
        self.assertEqual(completed[0]["volume"], 18)
        self.assertEqual(completed[0]["high"], 3255.0)
        self.assertEqual(completed[0]["low"], 3248.0)

        # New current bar should have volume 7
        new_bar = id_data.current_bars["OMXS306J"]
        self.assertEqual(new_bar["open"], 3252.0)
        self.assertEqual(new_bar["volume"], 7)

    def test_instrument_data_trims_bars_older_than_max_history(self):
        """
        When a bar completes it is archived, and every archived bar that ended
        more than max_history_hours ago is dropped.
        """
        id_data = InstrumentData(
            interval_seconds=300, instrument_id="OMXS306J", max_history_hours=24
        )

        def utc(day, hour, minute, second=0):
            return datetime(2026, 10, day, hour, minute, second, tzinfo=timezone.utc)

        def trade_at(when):
            # On the live feed a trade arrives when the wall clock reads its time.
            pin_instrument_data_clock(self, when)
            id_data.add_trade(price=3250.0, volume=1, timestamp=when)

        def archived_bar_starts():
            return [bar["start_time"] for bar in id_data.completed_ohlc["OMXS306J"]]

        trade_at(utc(12, 7, 1))  # opens the 10-12 07:00 bar
        trade_at(utc(12, 7, 31))  # completes it, opens the 10-12 07:30 bar
        # A day later the 07:00 bar ended 24 h 15 min ago and the 07:30 bar
        # 23 h 45 min ago: only the second is still inside the 24 hour window.
        trade_at(utc(13, 7, 20, 1))  # completes the 07:30 bar
        trade_at(utc(13, 7, 25, 1))  # completes the 10-13 07:20 bar
        self.assertEqual(archived_bar_starts(), [utc(12, 7, 30), utc(13, 7, 20)])

        # Two days without a trade: the bar that completes now is already older
        # than the window, and so is everything archived before it.
        trade_at(utc(15, 8, 0))
        self.assertEqual(archived_bar_starts(), [])


class TestInstrumentDataQuotes(unittest.TestCase):
    """
    InstrumentData.update_ohlc_bar, the path every quote takes. It builds the
    prices of a bar; the traded volume arrives separately through add_trade.
    """

    INSTRUMENT = "OMXS306J"

    def setUp(self):
        # On the live feed a quote's timestamp is "now": pin the wall clock next
        # to the fixed timestamps below, so completed bars stay in the archive.
        pin_instrument_data_clock(self, at(7, 30))
        self.data = InstrumentData(interval_seconds=300, instrument_id=self.INSTRUMENT)

    def current_bar(self):
        return self.data.current_bars[self.INSTRUMENT]

    def archive(self):
        return self.data.completed_ohlc[self.INSTRUMENT]

    def test_quotes_within_one_bar_track_open_high_low_close(self):
        self.data.update_ohlc_bar(3250.0, at(7, 1, 10))
        self.assertEqual(
            self.current_bar(),
            five_minute_bar(at(7, 0), 3250.0, 3250.0, 3250.0, 3250.0, 0),
        )

        self.data.update_ohlc_bar(3255.5, at(7, 2))  # a new high
        self.data.update_ohlc_bar(3247.25, at(7, 3))  # a new low
        self.data.update_ohlc_bar(3251.0, at(7, 4, 59))  # inside the range
        self.assertEqual(
            self.current_bar(),
            five_minute_bar(at(7, 0), 3250.0, 3255.5, 3247.25, 3251.0, 0),
        )
        self.assertEqual(self.archive(), [])

    def test_quote_at_the_bar_end_archives_the_bar_and_opens_the_next(self):
        self.data.update_ohlc_bar(3250.0, at(7, 1))
        self.data.update_ohlc_bar(3255.0, at(7, 3))

        # A bar covers [start, end): the quote stamped 07:05:00 exactly belongs
        # to the next bar.
        self.data.update_ohlc_bar(3252.0, at(7, 5))
        self.assertEqual(
            self.archive(),
            [five_minute_bar(at(7, 0), 3250.0, 3255.0, 3250.0, 3255.0, 0)],
        )
        self.assertEqual(
            self.current_bar(),
            five_minute_bar(at(7, 5), 3252.0, 3252.0, 3252.0, 3252.0, 0),
        )

        # After a quiet spell the next bar starts on the 5-minute grid at the
        # quote's own time; the intervals without a quote get no bar.
        self.data.update_ohlc_bar(3249.0, at(7, 21, 30))
        self.assertEqual(
            [bar["start_time"] for bar in self.archive()], [at(7, 0), at(7, 5)]
        )
        self.assertEqual(
            self.current_bar(),
            five_minute_bar(at(7, 20), 3249.0, 3249.0, 3249.0, 3249.0, 0),
        )

    def test_volume_given_with_a_quote_accumulates_in_the_bar(self):
        self.data.update_ohlc_bar(3250.0, at(7, 1), volume=5)
        self.data.update_ohlc_bar(3251.0, at(7, 2), volume=10)
        self.data.update_ohlc_bar(3252.0, at(7, 3))  # no volume given: adds none
        self.assertEqual(self.current_bar()["volume"], 15)

        self.data.update_ohlc_bar(3253.0, at(7, 5, 30), volume=7)
        self.assertEqual([bar["volume"] for bar in self.archive()], [15])
        self.assertEqual(self.current_bar()["volume"], 7)

    def test_quotes_and_trades_build_the_same_bar(self):
        self.data.update_ohlc_bar(3250.0, at(7, 1))
        self.data.add_trade(price=3251.0, volume=5, timestamp=at(7, 1, 30))
        self.data.update_ohlc_bar(3249.0, at(7, 2))
        self.data.add_trade(price=3254.0, volume=10, timestamp=at(7, 3))
        self.data.update_ohlc_bar(3252.5, at(7, 4))
        # Prices come from both streams, volume from the trades alone.
        first_bar = five_minute_bar(at(7, 0), 3250.0, 3254.0, 3249.0, 3252.5, 15)
        self.assertEqual(self.current_bar(), first_bar)

        # Whichever stream crosses the bar end first archives the bar, once.
        self.data.add_trade(price=3253.0, volume=2, timestamp=at(7, 5, 10))
        self.data.update_ohlc_bar(3253.5, at(7, 5, 20))
        second_bar = five_minute_bar(at(7, 5), 3253.0, 3253.5, 3253.0, 3253.5, 2)
        self.assertEqual(self.archive(), [first_bar])
        self.assertEqual(self.current_bar(), second_bar)

        self.data.update_ohlc_bar(3251.0, at(7, 10))
        self.data.add_trade(price=3251.5, volume=4, timestamp=at(7, 10, 5))
        self.assertEqual(self.archive(), [first_bar, second_bar])
        self.assertEqual(
            self.current_bar(),
            five_minute_bar(at(7, 10), 3251.0, 3251.5, 3251.0, 3251.5, 4),
        )

    def test_bar_the_archive_already_holds_is_not_archived_again(self):
        """
        After a restart the last bar of the previous session is restored as the
        bar in progress, while the startup sync has filed Avanza's finished copy
        of it. When the restored bar ends, the archive keeps Avanza's copy and
        gets no second one, which would count the volume twice.
        """
        paths = {
            "quote": lambda data: data.update_ohlc_bar(3253.0, at(7, 5, 1)),
            "trade": lambda data: data.add_trade(3253.0, 2, at(7, 5, 1)),
        }
        for path, cross_the_bar_end in paths.items():
            with self.subTest(path=path):
                data = InstrumentData(
                    interval_seconds=300, instrument_id=self.INSTRUMENT
                )
                data.update_ohlc_bar(3250.0, at(7, 1))
                data.completed_ohlc[self.INSTRUMENT] = [
                    five_minute_bar(at(7, 0), 3250.0, 3256.0, 3247.5, 3252.0, 45.0)
                ]

                cross_the_bar_end(data)

                self.assertEqual(
                    data.completed_ohlc[self.INSTRUMENT],
                    [five_minute_bar(at(7, 0), 3250.0, 3256.0, 3247.5, 3252.0, 45.0)],
                )
                self.assertEqual(
                    data.current_bars[self.INSTRUMENT]["start_time"], at(7, 5)
                )

    def test_quote_path_drops_bars_older_than_max_history(self):
        """The trim add_trade applies to the archive, on the quote path."""
        data = InstrumentData(
            interval_seconds=300, instrument_id=self.INSTRUMENT, max_history_hours=24
        )

        def quote_at(when):
            # On the live feed a quote arrives when the wall clock reads its time.
            pin_instrument_data_clock(self, when)
            data.update_ohlc_bar(3250.0, when)

        def archived_bar_starts():
            return [bar["start_time"] for bar in data.completed_ohlc[self.INSTRUMENT]]

        quote_at(at(7, 1))  # opens the 10-12 07:00 bar
        quote_at(at(7, 31))  # completes it, opens the 10-12 07:30 bar
        # A day later the 07:00 bar ended 24 h 15 min ago and the 07:30 bar
        # 23 h 45 min ago: only the second is still inside the 24 hour window.
        quote_at(at(7, 20, 1, day=13))  # completes the 07:30 bar
        quote_at(at(7, 25, 1, day=13))  # completes the 10-13 07:20 bar
        self.assertEqual(archived_bar_starts(), [at(7, 30), at(7, 20, day=13)])

        # Two days without a quote: the bar that completes now is already older
        # than the window, and so is everything archived before it.
        quote_at(at(8, 0, day=15))
        self.assertEqual(archived_bar_starts(), [])


if __name__ == "__main__":
    unittest.main()
