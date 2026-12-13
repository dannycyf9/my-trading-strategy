import io
import json
import plistlib
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import junkman_distiller as jd
import junkman_web
from manage_schedule import SERVICES, build_plist_dict, default_local_start_hm


class _FakeHttpResp:
    def __init__(self, body: dict | bytes):
        self._raw = json.dumps(body).encode("utf-8") if isinstance(body, dict) else body

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        return self._raw


class JunkmanHubTests(unittest.TestCase):
    def _write_sample_raw_day(self, hub: Path, date_et: str = "2026-12-10") -> None:
        raw_dir = hub / "raw"
        img_dir = raw_dir / "images" / date_et
        att_dir = raw_dir / "attachments" / date_et
        img_dir.mkdir(parents=True, exist_ok=True)
        att_dir.mkdir(parents=True, exist_ok=True)
        (img_dir / "m2_0.png").write_bytes(b"\x89PNG\r\n\x1a\nFAKEPNG")
        (att_dir / "1001_gex-2026-12-10.md").write_text("# GEX 盘前作战卡\nSPXW 上墙 7355 下墙 7250", encoding="utf-8")

        rows = [
            {
                "channel_id": "143496",
                "channel_name": "日内交易专区",
                "message_id": "1001",
                "author": "junk_man [夜航社]",
                "author_id": "111222333444555666",
                "timestamp": "2026-12-10T14:48:00.000Z",
                "text": "SPX 跌破大紫墙先别急着接刀，等 5m 实体收回站稳再看。",
                "local_images": [],
                "local_attachments": [f"raw/attachments/{date_et}/1001_gex-2026-12-10.md"],
            },
            {
                "channel_id": "143496",
                "channel_name": "日内交易专区",
                "message_id": "1002",
                "author": "junk_man [夜航社]",
                "author_id": "111222333444555666",
                "timestamp": "2026-12-10T15:05:00.000Z",
                "text": "NVDA OPRA 大单 Ask Sweep 进场，注意看 25Δ Skew 是否同向。",
                "local_images": [f"raw/images/{date_et}/m2_0.png"],
            },
        ]
        (raw_dir / f"{date_et}.jsonl").write_text(
            "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n",
            encoding="utf-8",
        )

    def test_1_offline_bundle_and_baseline_distillation(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            self._write_sample_raw_day(hub, "2026-12-10")

            with patch.object(jd.secrets_loader, "get_secret", return_value=None):
                rec = jd.distill_day(hub, "2026-12-10", mode="auto")

            self.assertEqual(rec["mode"], "offline_baseline")
            self.assertEqual(rec["stats"]["raw_messages"], 2)
            self.assertEqual(rec["stats"]["images"], 1)
            self.assertGreaterEqual(rec["stats"]["knowledge_points"], 1)
            self.assertTrue((hub / "distilled" / "2026-12-10.json").exists())
            self.assertTrue((hub / "bundles" / "2026-12-10_bundle.json").exists())
            bundle_md = hub / "bundles" / "2026-12-10_bundle.md"
            self.assertTrue(bundle_md.exists())
            md_text = bundle_md.read_text(encoding="utf-8")
            self.assertIn("09:48 ET", md_text)
            self.assertIn("m2_0.png", md_text)
            self.assertIn("SPXW 上墙 7355 下墙 7250", md_text)

    def test_2_apply_external_distillation_and_merge_rsi_preserving_status(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            self._write_sample_raw_day(hub, "2026-12-10")

            jd.merge_rsi_proposals(hub, [
                {
                    "id": "rsi-custom-1",
                    "source_date": "2026-12-09",
                    "engine": "SPX_VERTICAL",
                    "target_file": "spx_vertical.py",
                    "title": "大紫破位后等待 5m 实体收回",
                    "status": "WATCHING",
                    "note": "人工观察中",
                }
            ])

            ext_file = Path(tmp) / "ext_distilled.json"
            ext_file.write_text(json.dumps({
                "date_et": "2026-12-10",
                "title": "2026-12-10｜破位紫墙收回与 NVDA Sweep",
                "one_line_summary": "先等实体收回紫墙再随 OPRA Sweep。",
                "knowledge_points": [
                    {
                        "title": "破位紫墙实体收回确认",
                        "category": "GEX与紫墙",
                        "tickers": ["SPX"],
                        "evidence_tier": "图文已确认",
                        "summary": "跌破大紫后不盲目抄底，等待 5m 实体收回。",
                        "when_to_use": "SPX 触及负 GEX / 大紫边界时",
                        "invalidation": "连续两根 5m 实体压在下方",
                        "raw_quotes": [{"et_hhmm": "09:48", "text": "等 5m 实体收回站稳再看", "message_id": "1001"}],
                        "local_images": ["raw/images/2026-12-10/m2_0.png"],
                    }
                ],
                "rsi_proposals": [
                    {
                        "id": "rsi-custom-1",
                        "engine": "SPX_VERTICAL",
                        "target_file": "spx_vertical.py",
                        "title": "大紫破位后等待 5m 实体收回",
                        "hypothesis": "过滤假收回毛刺",
                        "status": "CANDIDATE",
                    },
                    {
                        "engine": "FLOW",
                        "target_file": "flow_strategy.py",
                        "title": "NVDA Skew 同向加分",
                        "hypothesis": "Ask Sweep 叠加同向 Skew 提升胜率",
                    },
                ],
            }, ensure_ascii=False), encoding="utf-8")

            rec = jd.apply_distillation_file(hub, ext_file)
            self.assertEqual(rec["mode"], "antigravity_applied")
            all_rsi = json.loads((hub / "rsi_proposals.json").read_text(encoding="utf-8"))
            self.assertEqual(len(all_rsi), 2)
            preserved = next(x for x in all_rsi if x["id"] == "rsi-custom-1")
            self.assertEqual(preserved["status"], "WATCHING")
            self.assertEqual(preserved["note"], "人工观察中")

    def test_3_gemini_and_openai_multimodal_distillation_and_key_scrubbing(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            self._write_sample_raw_day(hub, "2026-12-10")
            msgs = jd.load_raw_messages(hub, "2026-12-10")

            sample_llm_json = {
                "title": "2026-12-10｜多模态精准蒸馏",
                "one_line_summary": "结合截图确认大紫位与 OPRA Sweep。",
                "knowledge_points": [
                    {
                        "title": "紫墙压制与 Sweep 共振",
                        "category": "GEX与紫墙",
                        "tickers": ["SPX", "NVDA"],
                        "evidence_tier": "图文已确认",
                        "summary": "截图显示大紫压制清晰。",
                        "when_to_use": "开盘后半小时",
                        "invalidation": "放量跌破日低",
                        "raw_quotes": [{"et_hhmm": "09:48", "text": "等 5m 实体收回"}],
                        "local_images": ["raw/images/2026-12-10/m2_0.png"],
                    }
                ],
                "rsi_proposals": [],
            }

            captured_gemini = []

            def fake_gemini_opener(req, timeout):
                captured_gemini.append(req)
                return _FakeHttpResp({
                    "candidates": [{"content": {"parts": [{"text": "```json\n" + json.dumps(sample_llm_json, ensure_ascii=False) + "\n```"}]}}]
                })

            g_secret = "AIzaSecretGemini999"
            rec_g = jd.distill_with_gemini("2026-12-10", msgs, hub, api_key=g_secret, opener=fake_gemini_opener)
            self.assertEqual(rec_g["mode"], "gemini:gemini-2.5-flash")
            self.assertEqual(rec_g["knowledge_points"][0]["evidence_tier"], "图文已确认")
            g_body = json.loads(captured_gemini[0].data.decode("utf-8"))
            parts = g_body["contents"][0]["parts"]
            self.assertEqual(len(parts), 2)
            self.assertIn("inline_data", parts[1])

            captured_openai = []

            def fake_openai_opener(req, timeout):
                captured_openai.append(req)
                return _FakeHttpResp({
                    "choices": [{"message": {"content": json.dumps(sample_llm_json, ensure_ascii=False)}}]
                })

            o_secret = "sk-SecretOpenAI888"
            rec_o = jd.distill_with_openai("2026-12-10", msgs, hub, api_key=o_secret, opener=fake_openai_opener)
            self.assertEqual(rec_o["mode"], "openai:gpt-4o-mini")
            o_body = json.loads(captured_openai[0].data.decode("utf-8"))
            self.assertEqual(o_body["messages"][0]["content"][1]["type"], "image_url")

            # Verify API secret is scrubbed on HTTP failure
            def failing_opener(req, timeout):
                raise urllib.error.HTTPError(
                    req.full_url,
                    401,
                    "Unauthorized",
                    {},
                    io.BytesIO(f"invalid key {g_secret}".encode("utf-8")),
                )

            with self.assertRaises(jd.DistillationError) as ctx:
                jd.distill_with_gemini("2026-12-10", msgs, hub, api_key=g_secret, opener=failing_opener)
            self.assertNotIn(g_secret, str(ctx.exception))

    def test_4_seed_knowledge_hub_is_idempotent(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            res1 = jd.seed_knowledge_hub(hub)
            self.assertIn("2026-12-04", res1["seeded_dates"])
            self.assertIn("2026-12-06", res1["seeded_dates"])
            self.assertTrue((hub / "playbook.json").exists())

            jd.update_rsi_proposal_status(hub, "rsi-cand-spx-5pt-snap", "WATCHING", "已加入观察名单")
            res2 = jd.seed_knowledge_hub(hub)
            self.assertEqual(res2["seeded_dates"], [])
            rsi_list = json.loads((hub / "rsi_proposals.json").read_text(encoding="utf-8"))
            target = next(x for x in rsi_list if x["id"] == "rsi-cand-spx-5pt-snap")
            self.assertEqual(target["status"], "WATCHING")
            self.assertEqual(target["note"], "已加入观察名单")

    def test_5_export_static_site_unified_share_includes_readonly_rsi_and_optional_gate(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            jd.seed_knowledge_hub(hub)
            self._write_sample_raw_day(hub, "2026-12-10")
            with patch.object(jd.secrets_loader, "get_secret", return_value=None):
                jd.distill_day(hub, "2026-12-10", mode="offline")

            share_dir = Path(tmp) / "export_share"
            share_res = jd.export_static_site(hub, share_dir)
            self.assertEqual(share_res["profile"], "share")
            self.assertFalse(share_res["with_password_gate"])
            self.assertEqual(share_res["assets_copied"], 1)

            share_data = json.loads((share_dir / "data.json").read_text(encoding="utf-8"))
            self.assertEqual(share_data["meta"]["profile"], "share")
            self.assertGreaterEqual(len(share_data["rsi_proposals"]), 4)
            self.assertNotIn("llm_ready", share_data)

            d10 = next(r for r in share_data["daily_records"] if r["date_et"] == "2026-12-10")
            self.assertNotIn("bundle_path", d10)
            all_quotes = [q for kp in d10["knowledge_points"] for q in kp["raw_quotes"]]
            all_imgs = [im for kp in d10["knowledge_points"] for im in kp["local_images"]]
            self.assertGreater(len(all_quotes), 0)
            self.assertTrue(all(im.startswith("assets/2026-12-10_") for im in all_imgs))
            self.assertTrue((share_dir / all_imgs[0]).exists())
            self.assertFalse((share_dir / "functions" / "_middleware.js").exists())
            self.assertTrue((share_dir / "DEPLOY_CLOUDFLARE.md").exists())
            self.assertIn("__HUB_BOOTSTRAP__", (share_dir / "index.html").read_text(encoding="utf-8"))

            # Optional password gate writes functions/_middleware.js, and disabling removes stale middleware
            gated_res = jd.export_static_site(hub, share_dir, with_password_gate=True)
            self.assertTrue(gated_res["with_password_gate"])
            self.assertTrue((share_dir / "functions" / "_middleware.js").exists())

            ungated_res = jd.export_static_site(hub, share_dir, with_password_gate=False)
            self.assertFalse(ungated_res["with_password_gate"])
            self.assertFalse((share_dir / "functions" / "_middleware.js").exists())

    def test_6_workbench_loopback_traversal_and_http_endpoints(self):
        with self.assertRaises(ValueError):
            junkman_web.validate_loopback_host("0.0.0.0")
        self.assertEqual(junkman_web.validate_loopback_host("127.0.0.1"), "127.0.0.1")

        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            jd.seed_knowledge_hub(hub)
            self._write_sample_raw_day(hub, "2026-12-10")
            (hub / ".env_fake").write_text("SECRET=1", encoding="utf-8")

            self.assertIsNone(junkman_web.resolve_safe_media_path(hub, "../../.env_fake"))
            self.assertIsNone(junkman_web.resolve_safe_media_path(hub, "raw/2026-12-10.jsonl"))
            good_img = junkman_web.resolve_safe_media_path(hub, "raw/images/2026-12-10/m2_0.png")
            self.assertIsNotNone(good_img)

            handler_cls = junkman_web.make_handler(hub)

            def _invoke(method: str, path: str, body: dict | None = None) -> tuple[int, bytes]:
                h = object.__new__(handler_cls)
                h.path = path
                h.request_version = "HTTP/1.1"
                h.command = method
                raw_body = json.dumps(body).encode("utf-8") if body is not None else b""
                h.headers = {"Content-Length": str(len(raw_body))}
                h.rfile = io.BytesIO(raw_body)
                h.wfile = io.BytesIO()
                status_box = {"code": 0}
                h.send_response = lambda c, m=None: status_box.__setitem__("code", int(c))
                h.send_header = lambda k, v: None
                h.end_headers = lambda: None
                getattr(h, f"do_{method}")()
                return status_box["code"], h.wfile.getvalue()

            code_ui, raw_ui = _invoke("GET", "/")
            self.assertEqual(code_ui, 200)
            self.assertIn("Junkman 蒸馏学习台", raw_ui.decode("utf-8"))

            code_hub, raw_hub = _invoke("GET", "/api/hub")
            self.assertEqual(code_hub, 200)
            snap = json.loads(raw_hub.decode("utf-8"))
            self.assertEqual(snap["meta"]["profile"], "local")
            self.assertGreaterEqual(len(snap["rsi_proposals"]), 4)

            code_img, raw_img = _invoke("GET", "/media/raw/images/2026-12-10/m2_0.png")
            self.assertEqual(code_img, 200)
            self.assertTrue(raw_img.startswith(b"\x89PNG"))

            code_skip, _ = _invoke(
                "POST",
                "/api/rsi/status",
                {"id": "rsi-cand-spx-5pt-snap", "status": "IMPLEMENTED", "note": "跳过门禁"},
            )
            self.assertEqual(code_skip, 400)

            for st_val, st_note in (
                ("BACKTEST_CHECK", "开始样本外回测"),
                ("HUMAN_APPROVED", "样本外门禁通过"),
                ("IMPLEMENTED", "已验收"),
            ):
                code_post, raw_post = _invoke(
                    "POST",
                    "/api/rsi/status",
                    {"id": "rsi-cand-spx-5pt-snap", "status": st_val, "note": st_note},
                )
                self.assertEqual(code_post, 200)
            res = json.loads(raw_post.decode("utf-8"))
            self.assertTrue(res["ok"])
            self.assertEqual(res["proposal"]["status"], "IMPLEMENTED")
            self.assertEqual(res["proposal"]["lifecycle_stage"], "DEPLOYED")

            code_exp, raw_exp = _invoke("POST", "/api/export", {})
            self.assertEqual(code_exp, 200)
            exp_obj = json.loads(raw_exp.decode("utf-8"))
            self.assertTrue(exp_obj["ok"])
            self.assertEqual(exp_obj["profile"], "share")
            self.assertEqual(Path(exp_obj["out_dir"]).name, Path(jd.DEFAULT_SHARE_EXPORT_SUBDIR).name)

            code_bad, _ = _invoke("GET", "/media/../../.env_fake")
            self.assertEqual(code_bad, 404)

    def test_7_manage_schedule_distiller_service_plist(self):
        self.assertIn("distiller", SERVICES)
        pt = ZoneInfo("America/Los_Angeles")
        sample_now = datetime(2026, 11, 30, 8, 0, tzinfo=pt)
        hour, minute = default_local_start_hm(sample_now, service="distiller")
        self.assertEqual((hour, minute), (17, 0))

        plist_data = build_plist_dict(Path("/tmp/repo"), "/usr/bin/python3", hour, minute, service="distiller")
        xml_bytes = plistlib.dumps(plist_data)
        parsed = plistlib.loads(xml_bytes)
        self.assertEqual(parsed["Label"], "com.mytradingstrategy.junkman-distiller")
        self.assertIn("/tmp/repo/junkman_distiller.py", parsed["ProgramArguments"])
        self.assertIn("--distill-today", parsed["ProgramArguments"])
        self.assertIn("--skip-if-empty", parsed["ProgramArguments"])
        self.assertIn("--auto-deploy", parsed["ProgramArguments"])
        self.assertEqual(parsed["StartCalendarInterval"], {"Hour": 17, "Minute": 0})
        self.assertTrue(parsed["StandardOutPath"].endswith("/logs/junkman_distiller.stdout.log"))

    def test_8_cloudflare_config_and_auto_deploy(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            jd.seed_knowledge_hub(hub)
            with self.assertRaises(ValueError):
                jd.save_hub_config(hub, {"cf_project_name": "Invalid_Project!"})

            cfg = jd.save_hub_config(
                hub,
                {"cf_project_name": "junkman-study-share", "cf_branch": "main", "auto_deploy": True},
            )
            self.assertEqual(cfg["cf_project_name"], "junkman-study-share")
            self.assertTrue(cfg["auto_deploy"])

            share_snap = jd.load_hub_snapshot(hub, profile="share")
            self.assertNotIn("deploy_config", share_snap)
            local_snap = jd.load_hub_snapshot(hub, profile="local")
            self.assertEqual(local_snap["deploy_config"]["cf_project_name"], "junkman-study-share")

            share_dir = Path(tmp) / "share_out"
            jd.export_static_site(hub, share_dir, with_password_gate=True)

            calls = []

            class _Proc:
                def __init__(self, code: int, out: str = "", err: str = ""):
                    self.returncode = code
                    self.stdout = out
                    self.stderr = err

            def fake_runner(cmd, capture_output=True, text=True, timeout=120, env=None):
                calls.append((cmd, env))
                return _Proc(
                    0,
                    out="Deploying...\nDeployment complete! Take a peek over at https://abc123.junkman-study-share.pages.dev\nhttps://junkman-study-share.pages.dev\n",
                )

            with patch.object(jd, "find_wrangler_bin", return_value="/opt/homebrew/bin/wrangler"):
                dep = jd.deploy_to_cloudflare_pages(
                    share_dir,
                    project_name="junkman-study-share",
                    branch="main",
                    hub_dir=hub,
                    runner=fake_runner,
                )
            self.assertEqual(dep["url"], "https://junkman-study-share.pages.dev")
            self.assertEqual(
                calls[0][0],
                [
                    "/opt/homebrew/bin/wrangler",
                    "pages",
                    "deploy",
                    str(share_dir),
                    "--project-name",
                    "junkman-study-share",
                    "--branch",
                    "main",
                    "--commit-dirty=true",
                ],
            )
            self.assertEqual(calls[0][1]["WRANGLER_HIDE_BANNER"], "true")
            updated_cfg = jd.load_hub_config(hub)
            self.assertEqual(updated_cfg["last_deployed_url"], "https://junkman-study-share.pages.dev")

            # Non-zero exit raises DistillationError with auth hint when auth/login mentioned
            def fail_runner(cmd, **kwargs):
                return _Proc(1, err="Authentication error: Please run wrangler login")

            with patch.object(jd, "find_wrangler_bin", return_value="/opt/homebrew/bin/wrangler"):
                with self.assertRaisesRegex(jd.DistillationError, "wrangler login"):
                    jd.deploy_to_cloudflare_pages(share_dir, project_name="junkman-study-share", runner=fail_runner, require_password_gate=True)

            # Non-interactive missing-project prompt triggers `wrangler pages project create` then retries deploy
            auto_calls = []

            def create_then_deploy_runner(cmd, **kwargs):
                auto_calls.append(cmd)
                if len(auto_calls) == 1:
                    return _Proc(1, err="✘ [ERROR] This command cannot be run in a non-interactive context")
                if len(auto_calls) == 2:
                    return _Proc(0, out="Created project junkman-study-share")
                return _Proc(0, out="https://junkman-study-share.pages.dev")

            with patch.object(jd, "find_wrangler_bin", return_value="/opt/homebrew/bin/wrangler"):
                dep_retry = jd.deploy_to_cloudflare_pages(
                    share_dir,
                    project_name="junkman-study-share",
                    branch="main",
                    hub_dir=hub,
                    runner=create_then_deploy_runner,
                )
            self.assertEqual(dep_retry["url"], "https://junkman-study-share.pages.dev")
            self.assertEqual(len(auto_calls), 3)
            self.assertEqual(
                auto_calls[1],
                ["/opt/homebrew/bin/wrangler", "pages", "project", "create", "junkman-study-share", "--production-branch", "main"],
            )

            # Test POST /api/deploy save_only and mocked deploy via in-memory handler
            handler_cls = junkman_web.make_handler(hub)

            def _invoke_post(path: str, body: dict) -> tuple[int, dict]:
                h = object.__new__(handler_cls)
                h.path = path
                h.request_version = "HTTP/1.1"
                h.command = "POST"
                raw_body = json.dumps(body).encode("utf-8")
                h.headers = {"Content-Length": str(len(raw_body))}
                h.rfile = io.BytesIO(raw_body)
                h.wfile = io.BytesIO()
                status_box = {"code": 0}
                h.send_response = lambda c, m=None: status_box.__setitem__("code", int(c))
                h.send_header = lambda k, v: None
                h.end_headers = lambda: None
                h.do_POST()
                return status_box["code"], json.loads(h.wfile.getvalue().decode("utf-8"))

            code_save, res_save = _invoke_post(
                "/api/deploy",
                {"project_name": "my-study", "branch": "main", "auto_deploy": True, "save_only": True},
            )
            self.assertEqual(code_save, 200)
            self.assertTrue(res_save["saved"])
            self.assertEqual(res_save["deploy_config"]["cf_project_name"], "my-study")

            with (
                patch.object(
                    jd,
                    "deploy_to_cloudflare_pages",
                    return_value={"project_name": "my-study", "branch": "main", "url": "https://my-study.pages.dev", "deployed_at": "2026-12-10T00:00:00Z"},
                ) as mock_web_deploy,
            ):
                code_dep, res_dep = _invoke_post("/api/deploy", {"project_name": "my-study", "auto_deploy": True})
            self.assertEqual(code_dep, 200)
            self.assertTrue(res_dep["ok"])
            self.assertEqual(res_dep["deploy"]["url"], "https://my-study.pages.dev")
            self.assertTrue(mock_web_deploy.call_args.kwargs.get("require_password_gate"))
            self.assertTrue(jd.load_hub_config(hub)["with_password_gate"])

            # R0-05: omitting with_password_gate on /api/export preserves True; explicit False on /api/deploy rejects 400 cleanly
            (share_dir_web := hub / jd.DEFAULT_SHARE_EXPORT_SUBDIR / "functions" / "_middleware.js").unlink(missing_ok=True)
            code_exp_omit, res_exp_omit = _invoke_post("/api/export", {})
            self.assertEqual(code_exp_omit, 200)
            self.assertTrue(res_exp_omit["with_password_gate"])
            self.assertTrue((hub / jd.DEFAULT_SHARE_EXPORT_SUBDIR / "functions" / "_middleware.js").exists())

            with patch.object(jd, "deploy_to_cloudflare_pages") as mock_blocked_deploy:
                code_no_gate, res_no_gate = _invoke_post("/api/deploy", {"project_name": "other-proj", "with_password_gate": False})
                self.assertEqual(code_no_gate, 400)
                self.assertFalse(res_no_gate["ok"])
                mock_blocked_deploy.assert_not_called()
                # Original saved config preserved untouched
                cfg_after = jd.load_hub_config(hub)
                self.assertEqual(cfg_after["cf_project_name"], "my-study")
                self.assertTrue(cfg_after["with_password_gate"])

    def test_9_cli_distill_with_export_and_skip_if_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            jd.seed_knowledge_hub(hub)
            today_et = jd._et_today()
            export_dir = Path(tmp) / "export_out"

            # 1) Empty raw day with --skip-if-empty skips distilling & exporting cleanly
            with patch.object(
                sys,
                "argv",
                [
                    "junkman_distiller.py",
                    "--hub-dir",
                    str(hub),
                    "--mode",
                    "offline",
                    "--skip-if-empty",
                    "--export-site",
                    str(export_dir),
                ],
            ):
                self.assertEqual(jd.main(), 0)
            self.assertFalse((hub / "distilled" / f"{today_et}.json").exists())
            self.assertFalse((export_dir / "data.json").exists())

            # 2) Non-empty raw day with --skip-if-empty + --export-site MUST distill today before exporting
            self._write_sample_raw_day(hub, today_et)
            with patch.object(
                sys,
                "argv",
                [
                    "junkman_distiller.py",
                    "--hub-dir",
                    str(hub),
                    "--mode",
                    "offline",
                    "--skip-if-empty",
                    "--export-site",
                    str(export_dir),
                ],
            ):
                self.assertEqual(jd.main(), 0)
            self.assertTrue((hub / "distilled" / f"{today_et}.json").exists())
            exported = json.loads((export_dir / "data.json").read_text(encoding="utf-8"))
            exported_dates = [r["date_et"] for r in exported["daily_records"]]
            self.assertIn(today_et, exported_dates)

    def test_10_scheduled_export_preserves_password_gate_and_sanitizes_share_rsi(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            jd.seed_knowledge_hub(hub)
            jd.save_hub_config(hub, {
                "cf_project_name": "my-study-share",
                "cf_branch": "main",
                "auto_deploy": True,
                "with_password_gate": True,
            })
            jd.merge_rsi_proposals(hub, [
                {
                    "id": "rsi-auto-test-1",
                    "date_et": "2026-12-11",
                    "engine": "PULSE_T3",
                    "target_file": "pulse_t3_paper.py",
                    "title": "Pulse 移动锁利治理",
                    "status": "CANDIDATE",
                    "hypothesis": "实测亏损 -$3,210.00，限制高权利金（实测累计 8 笔 / 跨 3 日，净影响 $-786.00）",
                    "suggested_change": "保持 15s 盯市，合计影响 $-786.00。避免 >= $20 贵合约。",
                    "note": "私人账户笔记：不要泄露 $5,000 本金",
                    "stats": {"count": 8, "distinct_days": 3, "total_pnl_usd": -786.0},
                }
            ])

            share_dir = Path(tmp) / "share_out"
            # Pre-generate middleware like an earlier interactive run
            jd.export_static_site(hub, share_dir, profile="share", with_password_gate=True)
            self.assertTrue((share_dir / "functions" / "_middleware.js").exists())

            deploy_calls = []

            def fake_deploy(export_dir, **kwargs):
                deploy_calls.append((Path(export_dir), kwargs))
                return {"project_name": kwargs["project_name"], "url": "https://my-study-share.pages.dev"}

            with (
                patch.object(sys, "argv", [
                    "junkman_distiller.py",
                    "--hub-dir", str(hub),
                    "--export-site", str(share_dir),
                    "--auto-deploy",
                ]),
                patch.object(jd, "deploy_to_cloudflare_pages", side_effect=fake_deploy),
            ):
                self.assertEqual(jd.main(), 0)

            self.assertEqual(len(deploy_calls), 1)
            self.assertTrue(deploy_calls[0][1]["require_password_gate"])
            self.assertTrue((share_dir / "functions" / "_middleware.js").exists())

            data_text = (share_dir / "data.json").read_text(encoding="utf-8")
            html_text = (share_dir / "index.html").read_text(encoding="utf-8")
            exported = json.loads(data_text)
            self.assertEqual(len(exported["rsi_proposals"]), 5)
            prop = next(p for p in exported["rsi_proposals"] if p["id"] == "rsi-auto-test-1")
            self.assertNotIn("note", prop)
            self.assertNotIn("stats", prop)
            self.assertTrue(all("note" not in p and "stats" not in p for p in exported["rsi_proposals"]))
            self.assertNotIn("total_pnl_usd", data_text)
            self.assertNotIn("私人账户笔记", data_text)
            self.assertNotIn("3,210", data_text)
            self.assertNotIn("-786", data_text)
            self.assertNotIn("私人账户笔记", html_text)
            self.assertNotIn("3,210", html_text)

            # Missing _middleware.js must abort deploy when require_password_gate=True
            (share_dir / "functions" / "_middleware.js").unlink()
            with self.assertRaisesRegex(jd.DistillationError, "_middleware.js"):
                jd.deploy_to_cloudflare_pages(
                    share_dir,
                    project_name="my-study-share",
                    require_password_gate=True,
                )

    def test_11_rsi_corruption_protection_stats_refresh_and_six_stage_lifecycle(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            jd.seed_knowledge_hub(hub)
            p1 = {
                "id": "rsi-auto-pulse_t3-profit_giveback-v1",
                "root_cause_key": "pulse_t3:PROFIT_GIVEBACK",
                "engine": "PULSE_T3",
                "title": "Pulse 移动锁利回吐治理",
                "status": "CANDIDATE",
                "as_of_date_et": "2026-12-10",
                "stats": {"count": 3, "distinct_days": 2, "total_pnl_usd": -150.0},
            }
            jd.merge_rsi_proposals(hub, [p1])
            # Walk through formal lifecycle: HYPOTHESIS -> BACKTEST_CHECK -> HUMAN_APPROVED -> DEPLOYED
            # Skipping straight from HYPOTHESIS to DEPLOYED must fail loudly
            with self.assertRaises(ValueError):
                jd.update_rsi_proposal_status(hub, p1["id"], "DEPLOYED", "跳过回测")

            jd.update_rsi_proposal_status(hub, p1["id"], "BACKTEST_CHECK", "开始回测")
            # Merge updated stats/count for the SAME root cause -> keeps stage & updates stats cleanly
            p1_next = dict(p1, as_of_date_et="2026-12-11", stats={"count": 5, "distinct_days": 3, "total_pnl_usd": -240.0})
            merged = jd.merge_rsi_proposals(hub, [p1_next])
            cur = next(x for x in merged if x["id"] == p1["id"])
            self.assertEqual(cur["lifecycle_stage"], "BACKTEST_CHECK")
            self.assertEqual(cur["note"], "开始回测")
            self.assertEqual(cur["stats"]["count"], 5)
            self.assertEqual(cur["as_of_date_et"], "2026-12-11")

            jd.update_rsi_proposal_status(hub, p1["id"], "HUMAN_APPROVED", "样本外通过", approver="yifan", gate_verdict="PROMOTE_READY")
            updated = jd.update_rsi_proposal_status(hub, p1["id"], "DEPLOYED", "已发布")
            self.assertEqual(updated["lifecycle_stage"], "DEPLOYED")
            self.assertEqual(len(updated["approval_history"]), 3)
            self.assertTrue((hub / "rsi_proposals.json.bak").exists())

            # Corrupt rsi_proposals.json must raise DistillationError instead of silently wiping
            (hub / "rsi_proposals.json").write_text("{corrupt", encoding="utf-8")
            with self.assertRaisesRegex(jd.DistillationError, "损坏"):
                jd.merge_rsi_proposals(hub, [p1])

    def test_12_r0_04_nested_share_scrub_r1_06_version_isolation_and_r2_02_mixed_array(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            jd.seed_knowledge_hub(hub)

            # R1-06a: Importing a pre-marked DEPLOYED proposal via normalize+save forces HYPOTHESIS with empty approval_history
            ext = Path(tmp) / "ext.json"
            ext.write_text(json.dumps({
                "date_et": "2026-12-12",
                "title": "2026-12-12｜反例脱敏",
                "one_line_summary": "测试日总结",
                "knowledge_points": [{"title": "要点1", "tickers": ["SPX"], "summary": "总结"}],
                "rsi_proposals": [
                    {
                        "id": "rsi-imp-1",
                        "engine": "PULSE_T3",
                        "title": "净亏 $123.45 限制追高",
                        "hypothesis": "实测累计 4 笔，净亏 $123.45",
                        "suggested_change": "收紧 VWAP 阈值至 0.9",
                        "note": "SYNTH_NOTE 不应出现在分享站",
                        "status": "DEPLOYED",
                    }
                ],
            }, ensure_ascii=False), encoding="utf-8")
            rec = jd.apply_distillation_file(hub, ext)
            self.assertEqual(rec["rsi_proposals"][0]["lifecycle_stage"], "HYPOTHESIS")
            self.assertEqual(rec["rsi_proposals"][0]["status"], "CANDIDATE")

            all_props = json.loads((hub / "rsi_proposals.json").read_text(encoding="utf-8"))
            imp = next(x for x in all_props if x["id"] == "rsi-imp-1")
            self.assertEqual(imp["lifecycle_stage"], "HYPOTHESIS")
            self.assertEqual(imp["approval_history"], [])

            # R0-04: Share export scrubs BOTH top-level rsi_proposals AND nested daily_records[].rsi_proposals[]
            share_dir = Path(tmp) / "share"
            jd.export_static_site(hub, share_dir, profile="share", with_password_gate=True)
            data_txt = (share_dir / "data.json").read_text(encoding="utf-8")
            html_txt = (share_dir / "index.html").read_text(encoding="utf-8")
            self.assertNotIn("SYNTH_NOTE", data_txt)
            self.assertNotIn("123.45", data_txt)
            self.assertNotIn("SYNTH_NOTE", html_txt)
            self.assertNotIn("123.45", html_txt)
            exported_obj = json.loads(data_txt)
            self.assertTrue(any(p["id"] == "rsi-imp-1" for p in exported_obj["rsi_proposals"]))

            # R1-06b: Approved proposal keeps approval frozen; substantive change/new ID forks fresh HYPOTHESIS
            v1 = {
                "id": "rsi-auto-flow-profit_giveback-v1",
                "root_cause_key": "flow:PROFIT_GIVEBACK",
                "engine": "FLOW",
                "title": "Flow 移动止盈阶梯",
                "hypothesis": "回吐严重",
                "suggested_change": "改为 +25% 保本",
            }
            jd.merge_rsi_proposals(hub, [v1])
            jd.update_rsi_proposal_status(hub, v1["id"], "BACKTEST_CHECK", "测")
            jd.update_rsi_proposal_status(hub, v1["id"], "HUMAN_APPROVED", "批", approver="yifan")

            v2_diff_id = dict(v1, id="rsi-auto-flow-profit_giveback-v2", suggested_change="彻底重构出场逻辑")
            after_fork = jd.merge_rsi_proposals(hub, [v2_diff_id])
            kept_v1 = next(x for x in after_fork if x["id"] == v1["id"])
            forked_v2 = next(x for x in after_fork if x["id"] == v2_diff_id["id"])
            self.assertEqual(kept_v1["lifecycle_stage"], "HUMAN_APPROVED")
            self.assertEqual(kept_v1["suggested_change"], "改为 +25% 保本")
            self.assertEqual(forked_v2["lifecycle_stage"], "HYPOTHESIS")
            self.assertEqual(forked_v2["approval_history"], [])

            # R2-02: Mixed array with non-dict item ("invalid") rejects without altering main or .bak
            bak_before = (hub / "rsi_proposals.json.bak").read_text(encoding="utf-8")
            cur_list = json.loads((hub / "rsi_proposals.json").read_text(encoding="utf-8"))
            bad_mixed = json.dumps([cur_list[0], "invalid"], ensure_ascii=False)
            (hub / "rsi_proposals.json").write_text(bad_mixed, encoding="utf-8")
            with self.assertRaisesRegex(jd.DistillationError, "第 1 项"):
                jd.merge_rsi_proposals(hub, [v1])
            self.assertEqual((hub / "rsi_proposals.json").read_text(encoding="utf-8"), bad_mixed)
            self.assertEqual((hub / "rsi_proposals.json.bak").read_text(encoding="utf-8"), bak_before)

    def test_13_t0_05_t0_06_t2_01_t2_03_share_scrub_safe_media_atomic_export_dedup_and_middleware(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            jd.seed_knowledge_hub(hub)
            self._write_sample_raw_day(hub, "2026-12-10")

            # T0-05: Signed currency (-$320.50, 450.25 USD), PnL/equity/winrate must be scrubbed across ALL share RSI text fields
            p_leak = {
                "id": "rsi-t005-leak",
                "engine": "FLOW",
                "title": "净盈亏 -450.25 USD 回撤 -$320.50 修正",
                "hypothesis": "账户权益 $5,000（胜率 28.6%），累计亏损 680.40 美元后建议过滤 1DTE。",
                "suggested_change": "收紧 DTE，目标避免单笔 $-195.5 止损（净亏 195.5 美元）。",
                "verification_plan": "累计影响 -820.10 USD 后在 20 日样本外验证。",
                "source": "每日复盘 净赚 +$310.00",
            }
            jd.merge_rsi_proposals(hub, [p_leak])
            snap = jd.load_hub_snapshot(hub, profile="share")
            scrubbed = next(x for x in snap["rsi_proposals"] if x["id"] == "rsi-t005-leak")
            joined = json.dumps(scrubbed, ensure_ascii=False)
            for forbidden in ("450.25", "320.50", "5,000", "28.6%", "680.40", "195.5", "820.10", "310.00"):
                self.assertNotIn(forbidden, joined)

            # T0-06: Fake PNG magic bytes & symlink traversal outside raw/images must be rejected; export atomic swap purges withdrawn assets
            bad_png = hub / "raw" / "images" / "2026-12-10" / "fake.png"
            bad_png.write_text("<html>not-an-image</html>", encoding="utf-8")
            secret_outside = Path(tmp) / "outside_secret.png"
            secret_outside.write_bytes(b"\x89PNG\r\n\x1a\nOUTSIDE")
            sym_png = hub / "raw" / "images" / "2026-12-10" / "escape.png"
            try:
                sym_png.symlink_to(secret_outside)
            except OSError:
                pass
            self.assertIsNone(junkman_web.resolve_safe_media_path(hub, "raw/images/2026-12-10/fake.png"))
            self.assertIsNone(junkman_web.resolve_safe_media_path(hub, "raw/images/2026-12-10/escape.png"))

            share_dir = Path(tmp) / "share_atomic"
            stale_dir = share_dir / "assets"
            stale_dir.mkdir(parents=True, exist_ok=True)
            (share_dir / jd.EXPORT_MARKER_FILE).write_text(
                '{"managed_by":"junkman_distiller.export_static_site","profile":"share"}',
                encoding="utf-8",
            )
            (stale_dir / "withdrawn_old.png").write_bytes(b"\x89PNG\r\n\x1a\nOLD")
            rec_with_bad = {
                "date_et": "2026-12-11",
                "title": "2026-12-11｜媒体安全测试",
                "one_line_summary": "测试安全媒体",
                "knowledge_points": [
                    {
                        "title": "包含合法与非法图",
                        "tickers": ["SPX"],
                        "summary": "测试",
                        "local_images": [
                            "raw/images/2026-12-10/m2_0.png",
                            "raw/images/2026-12-10/fake.png",
                            "raw/images/2026-12-10/escape.png",
                        ],
                    }
                ],
                "rsi_proposals": [],
            }
            jd._write_json(hub / "distilled" / "2026-12-11.json", rec_with_bad)
            exp = jd.export_static_site(hub, share_dir, profile="share", with_password_gate=True)
            self.assertFalse((share_dir / "assets" / "withdrawn_old.png").exists())
            exported_d11 = json.loads((share_dir / "data.json").read_text(encoding="utf-8"))
            d11_rec = next(r for r in exported_d11["daily_records"] if r["date_et"] == "2026-12-11")
            self.assertEqual(d11_rec["knowledge_points"][0]["local_images"], ["assets/2026-12-11_m2_0.png"])
            self.assertGreaterEqual(exp["assets_copied"], 1)

            # T2-03: Empty or tampered _middleware.js fails deploy_to_cloudflare_pages when password gate enabled
            mw_path = share_dir / "functions" / "_middleware.js"
            mw_path.write_text("// empty\n", encoding="utf-8")
            with self.assertRaisesRegex(jd.DistillationError, "内容不完整或已被篡改"):
                jd.deploy_to_cloudflare_pages(
                    share_dir,
                    project_name="test-proj",
                    wrangler_bin="echo",
                    runner=lambda *a, **k: None,
                    require_password_gate=True,
                )

            # T2-01: Revising a proposal with [事前]/[事后] tags & minor punctuation refreshes instead of duplicating
            r1 = {
                "id": "rsi-rev-a",
                "engine": "PULSE",
                "title": "[事前] 开盘 15m 禁止反向接飞刀",
                "hypothesis": "开盘 15m 实体跌破 VWAP 时接多胜率低。",
                "suggested_change": "增加 15m VWAP 实体站稳门控。",
            }
            jd.merge_rsi_proposals(hub, [r1])
            count_before = len(json.loads((hub / "rsi_proposals.json").read_text(encoding="utf-8")))
            r1_rev = {
                "id": "rsi-rev-b",
                "engine": "PULSE",
                "title": "[事后] 开盘 15m 禁止反向接飞刀",
                "hypothesis": "开盘 15m 实体跌破 VWAP 时接多胜率低（修订：补充盘后记录）。",
                "suggested_change": "增加 15m VWAP 实体站稳门控",
            }
            after_rev = jd.merge_rsi_proposals(hub, [r1_rev])
            self.assertEqual(len(after_rev), count_before)

            # T2-01b: Approved v1 with id="same", revised 3x with identical new content under same id -> only 1 forked candidate (no -2/-3)
            p_same = {
                "id": "same",
                "engine": "FLOW",
                "title": "同一 ID 修订去重测试",
                "hypothesis": "假设 A",
                "suggested_change": "t1",
            }
            jd.merge_rsi_proposals(hub, [p_same])
            jd.update_rsi_proposal_status(hub, "same", "BACKTEST_CHECK", "回测通过")
            jd.update_rsi_proposal_status(hub, "same", "HUMAN_APPROVED", "通过", approver="yifan")
            cnt_after_v1 = len(json.loads((hub / "rsi_proposals.json").read_text(encoding="utf-8")))
            p_same_rev = {
                "id": "same",
                "engine": "FLOW",
                "title": "同一 ID 修订去重测试",
                "hypothesis": "假设 A",
                "suggested_change": "t2",
            }
            for _ in range(3):
                merged = jd.merge_rsi_proposals(hub, [p_same_rev])
            self.assertEqual(len(merged), cnt_after_v1 + 1)
            v1_kept = next(x for x in merged if x["id"] == "same")
            self.assertEqual(v1_kept["lifecycle_stage"], "HUMAN_APPROVED")
            self.assertEqual(v1_kept["suggested_change"], "t1")

    def test_14_u0_01_u0_02_u1_06_safe_export_prefix_usd_and_sign_fingerprint(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            jd.seed_knowledge_hub(hub)

            # U0-01a: Non-empty unmanaged directory with unrelated.txt is rejected untouched
            unmanaged = Path(tmp) / "unmanaged_dir"
            unmanaged.mkdir()
            (unmanaged / "unrelated.txt").write_text("KEEP_ME", encoding="utf-8")
            with self.assertRaisesRegex(jd.DistillationError, "导出标记文件"):
                jd.export_static_site(hub, unmanaged, profile="share", with_password_gate=True)
            self.assertEqual((unmanaged / "unrelated.txt").read_text(encoding="utf-8"), "KEEP_ME")

            # U0-01b: Refuses exporting into hub root or raw/
            with self.assertRaisesRegex(jd.DistillationError, "知识库根目录"):
                jd.export_static_site(hub, hub, profile="share", with_password_gate=True)
            with self.assertRaisesRegex(jd.DistillationError, "受保护子目录"):
                jd.export_static_site(hub, hub / "raw", profile="share", with_password_gate=True)

            # U0-01c: Swap failure followed by rollback failure preserves backup and reports path
            managed = Path(tmp) / "managed_export"
            jd.export_static_site(hub, managed, profile="share", with_password_gate=True)
            orig_rename = Path.rename
            def failing_rename(self_p, target):
                if ".staging." in str(self_p) or (str(self_p).endswith(".old." + str(self_p).split(".old.")[-1]) and target == managed):
                    raise OSError("simulated rename failure")
                return orig_rename(self_p, target)
            with patch.object(Path, "rename", failing_rename):
                with self.assertRaisesRegex(jd.DistillationError, "备份路径"):
                    jd.export_static_site(hub, managed, profile="share", with_password_gate=True)
            old_backups = list(Path(tmp).glob("*.old.*"))
            self.assertEqual(len(old_backups), 1)
            self.assertTrue((old_backups[0] / "index.html").is_file())

            # U0-02: Prefix USD ("净亏 USD 812.25") & suffix ("累计亏损 953.21 美元") scrubbed in BOTH data.json & index.html
            raw_u02 = {
                "date_et": "2026-12-12",
                "title": "2026-12-12｜前置USD脱敏反例",
                "one_line_summary": "测试前置USD",
                "knowledge_points": [{"title": "要点", "tickers": ["SPX"], "summary": "内容"}],
                "rsi_proposals": [{
                    "id": "rsi-u002-exact",
                    "engine": "FLOW",
                    "title": "限制回撤",
                    "hypothesis": "净亏 USD 812.25 后必须收紧",
                    "suggested_change": "累计亏损 953.21 美元后减仓；保留 |z_vwap| <= 1.0 参数",
                    "note": "PRIVATE_U002_NOTE",
                }],
            }
            ext_u02 = Path(tmp) / "u02.json"
            ext_u02.write_text(json.dumps(raw_u02, ensure_ascii=False), encoding="utf-8")
            jd.apply_distillation_file(hub, ext_u02)

            clean_share = Path(tmp) / "clean_share"
            jd.export_static_site(hub, clean_share, profile="share", with_password_gate=True)
            d_txt = (clean_share / "data.json").read_text(encoding="utf-8")
            h_txt = (clean_share / "index.html").read_text(encoding="utf-8")
            for forbidden in ("812.25", "953.21", "PRIVATE_U002_NOTE"):
                self.assertNotIn(forbidden, d_txt)
                self.assertNotIn(forbidden, h_txt)
            self.assertIn("z_vwap", d_txt)

            # U1-06: Preserving '-' / '<' operators distinguishes "变化率 < -20%" from "变化率 < 20%"
            p_neg = {
                "id": "rsi-sign-test",
                "engine": "PULSE",
                "title": "负阈值门控",
                "hypothesis": "回撤触发验证",
                "suggested_change": "变化率 < -20%",
            }
            jd.merge_rsi_proposals(hub, [p_neg])
            jd.update_rsi_proposal_status(hub, "rsi-sign-test", "BACKTEST_CHECK", "测")
            jd.update_rsi_proposal_status(hub, "rsi-sign-test", "HUMAN_APPROVED", "批", approver="yifan")
            cnt_before_pos = len(json.loads((hub / "rsi_proposals.json").read_text(encoding="utf-8")))
            p_pos = dict(p_neg, suggested_change="变化率 < 20%")
            after_pos = jd.merge_rsi_proposals(hub, [p_pos])
            self.assertEqual(len(after_pos), cnt_before_pos + 1)
            old_v = next(x for x in after_pos if x["id"] == "rsi-sign-test")
            self.assertEqual(old_v["suggested_change"], "变化率 < -20%")
            self.assertTrue(any(x["suggested_change"] == "变化率 < 20%" and x["lifecycle_stage"] == "HYPOTHESIS" for x in after_pos))

    def test_15_v0_06_v0_07_v2_01_quote_image_scrub_strict_marker_and_legacy_upgrade(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            jd.seed_knowledge_hub(hub)
            valid_img_dir = hub / "raw" / "images" / "2026-12-12"
            valid_img_dir.mkdir(parents=True, exist_ok=True)
            valid_rel = "raw/images/2026-12-12/kp_ok.png"
            (hub / valid_rel).write_bytes(b"\x89PNG\r\n\x1a\nOKPNG")

            ext = Path(tmp) / "v06.json"
            ext.write_text(json.dumps({
                "date_et": "2026-12-12",
                "title": "2026-12-12｜V0-06引文路径清理",
                "one_line_summary": "测试引文路径擦除",
                "knowledge_points": [{
                    "title": "包含引文路径",
                    "tickers": ["SPX"],
                    "summary": "要点内容",
                    "raw_quotes": [{
                        "et_hhmm": "09:40",
                        "text": "引文原文",
                        "local_images": ["/Users/EXAMPLE/private.png"],
                    }],
                    "local_images": [valid_rel],
                }],
                "rsi_proposals": [{
                    "id": "rsi-v06",
                    "engine": "SPX",
                    "title": "风控条目",
                    "hypothesis": "净亏 USD 410.00 后收紧",
                    "suggested_change": "保持参数一致",
                    "note": "SECRET_NOTE",
                }],
            }, ensure_ascii=False), encoding="utf-8")
            jd.apply_distillation_file(hub, ext)

            # V0-06: Exporting with an absolute out_dir must leave zero /Users/ or quote local_images or raw/images/ in ALL files
            abs_out = Path(tmp) / "abs_share_out"
            exp = jd.export_static_site(hub, abs_out, profile="share", with_password_gate=True)
            self.assertEqual(exp["out_dir"], str(abs_out))
            self.assertTrue((abs_out / "functions" / "_middleware.js").is_file())
            self.assertTrue((abs_out / "assets" / "2026-12-12_kp_ok.png").is_file())
            for fpath in abs_out.rglob("*"):
                if fpath.is_file() and fpath.suffix in (".json", ".html", ".md", ".js"):
                    content = fpath.read_text(encoding="utf-8")
                    self.assertNotIn("/Users/", content, f"Leaked /Users/ in {fpath.name}")
                    self.assertNotIn("private.png", content, f"Leaked private.png in {fpath.name}")
                    self.assertNotIn("raw/images/", content, f"Leaked raw/images/ in {fpath.name}")
                    self.assertNotIn("410.00", content, f"Leaked USD amount in {fpath.name}")
                    self.assertNotIn("SECRET_NOTE", content, f"Leaked note in {fpath.name}")

            # V0-07: Corrupted, wrong owner/profile, or symlinked marker must refuse overwrite BEFORE deleting sentinel file
            for bad_case in ("corrupted_json", "wrong_owner", "symlink_marker"):
                bad_dir = Path(tmp) / f"bad_marker_{bad_case}"
                bad_dir.mkdir()
                (bad_dir / "unrelated.txt").write_text("DO_NOT_DELETE", encoding="utf-8")
                mpath = bad_dir / jd.EXPORT_MARKER_FILE
                if bad_case == "corrupted_json":
                    mpath.write_text("{", encoding="utf-8")
                elif bad_case == "wrong_owner":
                    mpath.write_text('{"managed_by":"other","profile":"private"}', encoding="utf-8")
                else:
                    real_m = Path(tmp) / f"real_{bad_case}.json"
                    real_m.write_text('{"managed_by":"junkman_distiller.export_static_site","profile":"share"}', encoding="utf-8")
                    mpath.symlink_to(real_m)
                with self.assertRaisesRegex(jd.DistillationError, "导出标记文件"):
                    jd.export_static_site(hub, bad_dir, profile="share", with_password_gate=True)
                self.assertEqual((bad_dir / "unrelated.txt").read_text(encoding="utf-8"), "DO_NOT_DELETE")

            # V2-01: Pure legacy export dir without marker fails normal export cleanly, upgrades preserving backup,
            # while mixed dir (with unrelated.txt) refuses upgrade cleanly.
            legacy_dir = Path(tmp) / "exports_legacy_share"
            legacy_dir.mkdir()
            (legacy_dir / "index.html").write_text("<html>LEGACY_V1</html>", encoding="utf-8")
            (legacy_dir / "data.json").write_text('{"legacy": true}', encoding="utf-8")
            with self.assertRaisesRegex(jd.DistillationError, "旧版分享目录"):
                jd.export_static_site(hub, legacy_dir, profile="share", with_password_gate=True)
            self.assertEqual((legacy_dir / "index.html").read_text(encoding="utf-8"), "<html>LEGACY_V1</html>")

            up = jd.upgrade_legacy_share_export(hub, legacy_dir, with_password_gate=True)
            self.assertTrue(up["upgraded"])
            self.assertTrue(up["verified"])
            backup_p = Path(up["legacy_backup_dir"])
            self.assertTrue(backup_p.is_dir())
            self.assertEqual((backup_p / "index.html").read_text(encoding="utf-8"), "<html>LEGACY_V1</html>")
            self.assertTrue(jd._read_valid_export_marker(legacy_dir))
            self.assertTrue((legacy_dir / "functions" / "_middleware.js").is_file())
            # Subsequent normal export to upgraded directory succeeds cleanly
            exp2 = jd.export_static_site(hub, legacy_dir, profile="share", with_password_gate=True)
            self.assertTrue(exp2["with_password_gate"])

            mixed_legacy = Path(tmp) / "mixed_legacy"
            mixed_legacy.mkdir()
            (mixed_legacy / "index.html").write_text("<html>MIXED</html>", encoding="utf-8")
            (mixed_legacy / "data.json").write_text("{}", encoding="utf-8")
            (mixed_legacy / "unrelated.txt").write_text("KEEP_SENTINEL", encoding="utf-8")
            with self.assertRaisesRegex(jd.DistillationError, "不是纯净的旧版分享导出"):
                jd.upgrade_legacy_share_export(hub, mixed_legacy, with_password_gate=True)
            self.assertEqual((mixed_legacy / "unrelated.txt").read_text(encoding="utf-8"), "KEEP_SENTINEL")


    def test_upgrade_cli_preserves_gate_and_legacy_schedule_uses_managed_site(self):
        with tempfile.TemporaryDirectory() as tmp:
            hub = Path(tmp) / "knowledge_hub"
            jd.seed_knowledge_hub(hub)
            old = hub / "exports" / "share"
            old.mkdir(parents=True)
            (old / "index.html").write_text("old")
            (old / "data.json").write_text("{}")
            (old / "functions").mkdir()
            (old / "functions" / "_middleware.js").write_text(jd._CLOUDFLARE_MIDDLEWARE_JS)
            args = ["jd", "--hub-dir", str(hub)]
            review = dict(date_et="2026-12-01", day_trades_count=1, daily_loss_reflections=[],
                          auto_proposals=[], md_path="offline")
            legacy_args = ["--distill-today", "--skip-if-empty", "--run-rsi-review", "--export-site",
                           "knowledge_hub/exports/share", "--auto-deploy"]
            with patch.object(sys, "argv", args + legacy_args), patch("sys.stdout", io.StringIO()), \
                    patch("daily_rsi_review.run_daily_rsi_review", return_value=review), \
                    patch.object(jd, "deploy_to_cloudflare_pages") as deploy:
                self.assertEqual(jd.main(), 0)
                deploy.assert_not_called()
            self.assertEqual((old / "index.html").read_text(), "old")
            self.assertTrue((hub / jd.DEFAULT_SHARE_EXPORT_SUBDIR / "functions" / "_middleware.js").is_file())
            with patch.object(sys, "argv", args + ["--export-site", str(old), "--upgrade-legacy-export"]), \
                    patch("sys.stdout", new_callable=io.StringIO) as stream:
                self.assertEqual(jd.main(), 0)
            receipt = json.loads(stream.getvalue())
            self.assertTrue(receipt["with_password_gate"])
            self.assertEqual((old / "functions" / "_middleware.js").read_text(), jd._CLOUDFLARE_MIDDLEWARE_JS)
            self.assertTrue(all(Path(path).is_file() for path in receipt["extras"]))
            self.assertNotIn("upgrade_fresh", (old / "DEPLOY_CLOUDFLARE.md").read_text())
            self.assertEqual((Path(receipt["legacy_backup_dir"]) / "index.html").read_text(), "old")


if __name__ == "__main__":
    unittest.main()
