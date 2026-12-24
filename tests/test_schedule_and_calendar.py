import plistlib
import unittest
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from manage_schedule import LABEL, build_plist_dict, default_local_start_hm
from market_calendar import is_nyse_early_close, is_nyse_trading_day, nyse_flat_by_hm


class ScheduleAndCalendarTests(unittest.TestCase):
    def test_nyse_trading_days_and_holidays(self):
        # Weekend
        self.assertFalse(is_nyse_trading_day(date(2026, 11, 28)))  # Saturday
        self.assertFalse(is_nyse_trading_day(date(2026, 11, 29)))  # Sunday
        # Thanksgiving 2026 & Good Friday 2026
        self.assertFalse(is_nyse_trading_day(date(2026, 11, 26)))
        self.assertFalse(is_nyse_trading_day(date(2026, 4, 3)))
        # Regular Monday trading day
        self.assertTrue(is_nyse_trading_day(date(2026, 11, 30)))

    def test_build_plist_dict_and_pacific_default_start(self):
        pt = ZoneInfo("America/Los_Angeles")
        sample_now = datetime(2026, 11, 30, 8, 0, tzinfo=pt)
        hour, minute = default_local_start_hm(sample_now)
        self.assertEqual((hour, minute), (6, 20))

        plist_data = build_plist_dict(Path("/tmp/repo"), "/usr/bin/python3", hour, minute)
        xml_bytes = plistlib.dumps(plist_data)
        parsed = plistlib.loads(xml_bytes)

        self.assertEqual(parsed["Label"], LABEL)
        self.assertEqual(
            parsed["ProgramArguments"],
            [
                "/usr/bin/caffeinate",
                "-ims",
                "/usr/bin/python3",
                "/tmp/repo/market_monitor.py",
                "--watch",
                "--shadow",
                "--discord",
            ],
        )
        self.assertEqual(
            parsed["StartCalendarInterval"],
            [{"Weekday": d, "Hour": 6, "Minute": 20} for d in range(1, 6)],
        )
        xml_text = xml_bytes.decode("utf-8")
        self.assertNotIn("YEHANGSHE_API_KEY", xml_text)
        self.assertNotIn("DISCORD_SPX_WEBHOOK_URL", xml_text)

    def test_build_gex_buyer_plist_and_start_time(self):
        pt = ZoneInfo("America/Los_Angeles")
        sample_now = datetime(2026, 11, 30, 8, 0, tzinfo=pt)
        hour, minute = default_local_start_hm(sample_now, service="gex-buyer")
        self.assertEqual((hour, minute), (6, 22))

        plist_data = build_plist_dict(Path("/tmp/repo"), "/usr/bin/python3", hour, minute, service="gex-buyer")
        xml_text = plistlib.dumps(plist_data).decode("utf-8")
        parsed = plistlib.loads(xml_text.encode("utf-8"))
        self.assertEqual(parsed["Label"], "com.mytradingstrategy.gex-buyer")
        self.assertEqual(
            parsed["ProgramArguments"],
            [
                "/usr/bin/caffeinate",
                "-ims",
                "/usr/bin/python3",
                "/tmp/repo/gex_buyer_monitor.py",
                "--watch",
                "--shadow",
                "--discord",
            ],
        )
        self.assertTrue(parsed["StandardOutPath"].endswith("/logs/gex_buyer.stdout.log"))
        self.assertNotIn("YEHANGSHE_API_KEY", xml_text)

    def test_nyse_early_close_and_flow_plist(self):
        # Day after Thanksgiving 2026 & Christmas Eve 2026 (Thu) -> 13:00 ET close -> 12:50 ET flatten
        self.assertTrue(is_nyse_early_close(date(2026, 11, 27)))
        self.assertEqual(nyse_flat_by_hm(date(2026, 11, 27)), (12, 50))
        self.assertTrue(is_nyse_early_close(date(2026, 12, 24)))
        self.assertEqual(nyse_flat_by_hm(date(2026, 12, 24)), (12, 50))
        # Regular trading day -> 15:50 ET flatten
        self.assertFalse(is_nyse_early_close(date(2026, 12, 1)))
        self.assertEqual(nyse_flat_by_hm(date(2026, 12, 1)), (15, 50))
        # 2026-07-03 is observed Independence Day holiday (market closed, not early close)
        self.assertFalse(is_nyse_trading_day(date(2026, 7, 3)))
        self.assertFalse(is_nyse_early_close(date(2026, 7, 3)))

        pt = ZoneInfo("America/Los_Angeles")
        sample_now = datetime(2026, 11, 30, 8, 0, tzinfo=pt)
        hour, minute = default_local_start_hm(sample_now, service="flow")
        self.assertEqual((hour, minute), (6, 24))
        plist_data = build_plist_dict(Path("/tmp/repo"), "/usr/bin/python3", hour, minute, service="flow")
        self.assertEqual(plist_data["Label"], "com.mytradingstrategy.flow-engine")
        self.assertTrue(plist_data["ProgramArguments"][3].endswith("/flow_monitor.py"))
        self.assertTrue(plist_data["StandardOutPath"].endswith("/logs/flow_engine.stdout.log"))

    def test_build_pulse_desk_plist_and_start_time(self):
        pt = ZoneInfo("America/Los_Angeles")
        sample_now = datetime(2026, 11, 30, 8, 0, tzinfo=pt)
        hour, minute = default_local_start_hm(sample_now, service="pulse")
        self.assertEqual((hour, minute), (6, 26))

        plist_data = build_plist_dict(Path("/tmp/repo"), "/usr/bin/python3", hour, minute, service="pulse")
        self.assertEqual(plist_data["Label"], "com.mytradingstrategy.pulse-desk")
        self.assertEqual(
            plist_data["ProgramArguments"],
            [
                "/usr/bin/caffeinate",
                "-ims",
                "/usr/bin/python3",
                "/tmp/repo/spx_pulse_desk.py",
                "--host",
                "127.0.0.1",
                "--port",
                "8765",
                "--discord",
                "--discord-min-tier",
                "2",
                "--t3-shadow",
                "--auto-exit-close",
            ],
        )
        self.assertTrue(plist_data["StandardOutPath"].endswith("/logs/pulse_desk.stdout.log"))
        xml_text = plistlib.dumps(plist_data).decode("utf-8")
        self.assertNotIn("DISCORD_PULSE_WEBHOOK_URL", xml_text)

    def test_build_trade_review_plist_dual_et_slots(self):
        pt = ZoneInfo("America/Los_Angeles")
        sample_now = datetime(2026, 12, 14, 8, 0, tzinfo=pt)
        hour, minute = default_local_start_hm(sample_now, service="trade-review")
        self.assertEqual((hour, minute), (13, 20))

        plist_data = build_plist_dict(
            Path("/tmp/repo"),
            "/usr/bin/python3",
            hour,
            minute,
            service="trade-review",
            enabled_since="2026-12-14",
        )
        self.assertEqual(plist_data["Label"], "com.mytradingstrategy.daily-trade-review")
        self.assertEqual(
            plist_data["ProgramArguments"],
            [
                "/usr/bin/caffeinate",
                "-ims",
                "/usr/bin/python3",
                "/tmp/repo/daily_trade_review.py",
                "--scheduled",
                "--send",
                "--enabled-since",
                "2026-12-14",
            ],
        )
        # Expect both 13:20 ET (10:20 PT) and 16:20 ET (13:20 PT) for weekdays 1..5 -> 10 calendar entries
        expected_slots = (
            [{"Weekday": d, "Hour": 10, "Minute": 20} for d in range(1, 6)]
            + [{"Weekday": d, "Hour": 13, "Minute": 20} for d in range(1, 6)]
        )
        self.assertEqual(plist_data["StartCalendarInterval"], expected_slots)
        xml_text = plistlib.dumps(plist_data).decode("utf-8")
        self.assertNotIn("DISCORD_REPORT_WEBHOOK_URL", xml_text)

    def test_build_discord_relay_keep_alive_plist(self):
        hour, minute = default_local_start_hm(service="discord-relay")
        self.assertEqual((hour, minute), (0, 0))
        plist_data = build_plist_dict(
            Path("/tmp/repo"),
            "/usr/bin/python3",
            hour,
            minute,
            service="discord-relay",
        )
        xml_bytes = plistlib.dumps(plist_data)
        parsed = plistlib.loads(xml_bytes)
        self.assertEqual(parsed["Label"], "com.mytradingstrategy.discord-relay")
        self.assertEqual(
            parsed["ProgramArguments"],
            [
                "/usr/bin/python3",
                "/tmp/repo/discord_relay_extension/local_receiver.py",
                "--host",
                "127.0.0.1",
                "--port",
                "8787",
                "--path",
                "/discord-message",
            ],
        )
        self.assertTrue(parsed["RunAtLoad"])
        self.assertTrue(parsed["KeepAlive"])
        self.assertEqual(parsed["ThrottleInterval"], 10)
        self.assertNotIn("StartCalendarInterval", parsed)
        self.assertTrue(parsed["StandardOutPath"].endswith("/logs/discord_relay.stdout.log"))
        self.assertTrue(parsed["StandardErrorPath"].endswith("/logs/discord_relay.stderr.log"))
        xml_text = xml_bytes.decode("utf-8")
        self.assertNotIn("DISCORD_RELAY_WEBHOOK_URL", xml_text)


if __name__ == "__main__":
    unittest.main()
