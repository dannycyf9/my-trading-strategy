import plistlib
import unittest
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from manage_schedule import LABEL, build_plist_dict, default_local_start_hm
from market_calendar import is_nyse_trading_day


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


if __name__ == "__main__":
    unittest.main()
