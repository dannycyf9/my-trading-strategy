import json
import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from secrets_loader import (
    SecretError,
    _status_report,
    get_secret,
    parse_dotenv,
    read_dotenv,
    secret_source,
    write_dotenv,
)


class SecretsLoaderTests(unittest.TestCase):
    def test_parse_dotenv_comments_quotes_and_export(self):
        text = (
            "# comment\n"
            "\n"
            "export YEHANGSHE_API_KEY=\"sk_live_quoted_123\"\n"
            "DISCORD_SPX_WEBHOOK_URL='https://discord.com/api/webhooks/1/abc'\n"
            "PLAIN_KEY=plain_val\n"
        )
        parsed = parse_dotenv(text)
        self.assertEqual(parsed["YEHANGSHE_API_KEY"], "sk_live_quoted_123")
        self.assertEqual(parsed["DISCORD_SPX_WEBHOOK_URL"], "https://discord.com/api/webhooks/1/abc")
        self.assertEqual(parsed["PLAIN_KEY"], "plain_val")

    def test_write_and_read_dotenv_enforces_0600_and_round_trips(self):
        with tempfile.TemporaryDirectory() as directory:
            env_path = Path(directory) / ".env"
            write_dotenv({"YEHANGSHE_API_KEY": "sk_test_1"}, path=env_path)
            write_dotenv({"DISCORD_SPX_WEBHOOK_URL": "https://discord.com/api/webhooks/1/tok"}, path=env_path)

            if os.name == "posix":
                self.assertEqual(stat.S_IMODE(env_path.stat().st_mode), 0o600)

            loaded = read_dotenv(env_path)
            self.assertEqual(loaded["YEHANGSHE_API_KEY"], "sk_test_1")
            self.assertEqual(loaded["DISCORD_SPX_WEBHOOK_URL"], "https://discord.com/api/webhooks/1/tok")

    def test_read_dotenv_rejects_open_permissions(self):
        with tempfile.TemporaryDirectory() as directory:
            env_path = Path(directory) / ".env"
            env_path.write_text("YEHANGSHE_API_KEY=sk_open\n", encoding="utf-8")
            os.chmod(env_path, 0o644)
            with self.assertRaisesRegex(SecretError, "chmod 600"):
                read_dotenv(env_path)

    def test_get_secret_and_source_priority_without_leaking_values(self):
        with tempfile.TemporaryDirectory() as directory:
            env_path = Path(directory) / ".env"
            dotenv_val = "sk_from_dotenv_secret"
            kc_val = "sk_from_keychain_secret"
            env_val = "sk_from_env_secret"
            write_dotenv({"YEHANGSHE_API_KEY": dotenv_val}, path=env_path)

            with patch.dict("os.environ", {}, clear=True):
                with patch("secrets_loader.read_keychain", return_value=None):
                    self.assertEqual(get_secret("YEHANGSHE_API_KEY", env_path=env_path), dotenv_val)
                    self.assertEqual(secret_source("YEHANGSHE_API_KEY", env_path=env_path), "dotenv")
                    self.assertIsNone(secret_source("DISCORD_SPX_WEBHOOK_URL", env_path=env_path))
                    report = _status_report(env_path=env_path)
                    self.assertEqual(report["YEHANGSHE_API_KEY"], "SET (dotenv)")
                    self.assertEqual(report["DISCORD_SPX_WEBHOOK_URL"], "MISSING")
                    self.assertNotIn(dotenv_val, json.dumps(report))

                with patch("secrets_loader.read_keychain", return_value=kc_val):
                    self.assertEqual(get_secret("YEHANGSHE_API_KEY", env_path=env_path), kc_val)
                    self.assertEqual(secret_source("YEHANGSHE_API_KEY", env_path=env_path), "keychain")
                    self.assertNotIn(kc_val, json.dumps(_status_report(env_path=env_path)))

            with patch.dict("os.environ", {"YEHANGSHE_API_KEY": env_val}, clear=True):
                with patch("secrets_loader.read_keychain", return_value=kc_val):
                    self.assertEqual(get_secret("YEHANGSHE_API_KEY", env_path=env_path), env_val)
                    self.assertEqual(secret_source("YEHANGSHE_API_KEY", env_path=env_path), "env")


if __name__ == "__main__":
    unittest.main()
