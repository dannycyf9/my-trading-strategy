from copy import deepcopy
from datetime import timedelta
import io
from pathlib import Path
import tempfile
from unittest import TestCase
from unittest.mock import patch

import forecast_discord as bot
from tests.test_spx_forecast_v2 import _build_session_data

v = bot.v2


class ForecastDiscordTests(TestCase):
    def setUp(self):
        ds = "2026-11-27"
        bars, _, hm, _ = _build_session_data(ds,close_hm=(13,0))
        at = v.anchor_schedule(ds)[0]
        self.now = at + timedelta(seconds=30)
        self.f = v.issue_frame(ds,bars[:7],hm[0]["payload"],hm[6]["payload"],
                    anchor_et=at,received=self.now,issued=self.now,horizon_end_et=v.session_close_dt(ds))
        self.row = dict(version=1,session_date_et=ds,ticker="SPX",payload=self.f,
                        record_key=f"{v.VERSION}:{ds}:1005",event_at_utc=at.isoformat(),
                        received_at_utc=self.now.isoformat(),metadata=dict(source="live.run_once",
                        received_at_known=True,snapshot_received=self.now.isoformat(),bars_received=self.now.isoformat()))

    def test_selection(self):
        self.assertIs(bot.current_frame([self.row],self.now),self.f)
        for row in [dict(self.row,version=2),dict(self.row,ticker="SPY"),
                    dict(self.row,payload=dict(self.f,horizon_end_hm="16:00")),
                    dict(self.row,metadata=dict(self.row["metadata"],source="replay"))]:
            self.assertIsNone(bot.current_frame([row],self.now))
        for delta in (-1,300):
            self.assertIsNone(bot.current_frame([self.row],self.now+timedelta(seconds=delta)))
        damaged=deepcopy(self.row)
        damaged["payload"]["paths"][0]["targets"][-1]=None
        self.assertIsNone(bot.current_frame([damaged],self.now))

    def test_close_and_weights(self):
        field=bot.card(self.f)["embed_fields"][0]
        self.assertIn("13:00",field["name"])
        for p in self.f["paths"]:
            self.assertIn(f"{p['targets'][-1]:,.2f}",field["value"])
            self.assertIn(f"{p['weight']:.1%}",field["value"])

    @patch("discord_notifier._strict_webhook_url",return_value="https://discord.invalid/test")
    def test_multipart_and_dedup(self, url):
        calls=[]
        def fake(req, timeout):
            calls.append(req)
            return io.BytesIO(b'{"id":"123"}')
        with tempfile.TemporaryDirectory() as root:
            def send():
                return bot.discord.deliver_strict(bot.card(self.f),db_path=str(Path(root)/"db"),
                    channel="pulse",opener=fake,chart_png=b"\x89PNG\r\n\x1a\nabc")
            self.assertEqual(send()["status"],"sent")
            self.assertEqual(send()["status"],"already_sent")
            self.assertEqual(len(calls),1)
            self.assertIn(b"attachment://spx.png",calls[0].data)
            self.assertIn(b'files[0]',calls[0].data)
            url.assert_called_with("pulse")
