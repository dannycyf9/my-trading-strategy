#!/usr/bin/env python3
"""Loopback-only HTTP server for the local Junkman Knowledge & RSI Workbench."""

from __future__ import annotations

import argparse
import json
import mimetypes
import re
import sys
import urllib.parse
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import junkman_distiller as jd

LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}
MAX_API_BYTES = 65_536
ALLOWED_IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".webp"}
ET = ZoneInfo("America/New_York")


def validate_loopback_host(host: str) -> str:
    cleaned = (host or "").strip()
    if cleaned not in LOOPBACK_HOSTS:
        raise ValueError(f"只允许绑定本机回环地址 {sorted(LOOPBACK_HOSTS)}，拒绝绑定到 {cleaned!r}")
    return cleaned


def resolve_safe_media_path(hub_dir: Path | str, rel_path: str) -> Path | None:
    """Resolve an image path strictly inside <hub_dir>/raw/images/ with magic-byte validation."""
    return jd.resolve_safe_image_path(hub_dir, rel_path)


def make_handler(
    hub_dir: Path | str,
    ui_html_path: Path | str | None = None,
):
    hub = Path(hub_dir)
    tpl_path = jd.DEFAULT_UI_TEMPLATE if ui_html_path is None else Path(ui_html_path)

    class WorkbenchHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_bytes(self, status: HTTPStatus, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_json(self, status: HTTPStatus, obj: Any) -> None:
            raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self._send_bytes(status, raw, "application/json; charset=utf-8")

        def _read_json_body(self) -> dict[str, Any]:
            try:
                length = int(self.headers.get("Content-Length") or "0")
            except ValueError as exc:
                raise ValueError("无效的 Content-Length") from exc
            if length < 0 or length > MAX_API_BYTES:
                raise ValueError("请求体超过限制")
            raw = self.rfile.read(length) if length > 0 else b"{}"
            try:
                obj = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ValueError("无效的 JSON 请求体") from exc
            if not isinstance(obj, dict):
                raise ValueError("JSON 根节点必须是对象")
            return obj

        def do_GET(self) -> None:
            req_path = self.path.split("?", 1)[0]
            if req_path == "/" or req_path == "/index.html":
                if not tpl_path.exists():
                    self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "UI template missing"})
                    return
                self._send_bytes(HTTPStatus.OK, tpl_path.read_bytes(), "text/html; charset=utf-8")
                return

            if req_path == "/health":
                self._send_json(HTTPStatus.OK, {"status": "ok", "profile": "local", "hub_dir": str(hub)})
                return

            match = re.fullmatch(r"/api/optimization(?:/(OPT-[0-9]{4,}))?", req_path)
            if match:
                path = hub.parent / "state/optimization/view.json"
                try:
                    if path.is_symlink() or not path.resolve().is_relative_to(hub.parent.resolve()):
                        raise ValueError
                    data = json.loads(path.read_text()) if path.exists() else {"tasks":[]}
                    if not isinstance(data.get("tasks"), list):
                        raise ValueError
                    if match[1]:
                        item = next((x for x in data["tasks"] if x["id"]==match[1]), None)
                        self._send_json(HTTPStatus.OK if item else HTTPStatus.NOT_FOUND, item or {"error":"unknown task"})
                    else:
                        self._send_json(HTTPStatus.OK, data)
                except (ValueError, AttributeError, KeyError, TypeError, OSError):
                    self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error":"optimization unavailable"})
                return

            if req_path == "/api/strategy-lab":
                files = sorted((hub / "rsi_reviews" / "strategy_lab").glob("????-??-??.web.json"))
                try:
                    data = json.loads(files[-1].read_text()) if files else {}
                    if files and (not isinstance(data, dict) or not data.get("engines")):
                        raise ValueError("Invalid report")
                except (OSError, ValueError):
                    self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Report unreadable"})
                    return
                self._send_json(HTTPStatus.OK, data)
                return

            if req_path == "/api/hub":
                self._send_json(HTTPStatus.OK, jd.load_hub_snapshot(hub, profile="local"))
                return

            if req_path.startswith("/media/"):
                rel = req_path[len("/media/") :]
                safe_file = resolve_safe_media_path(hub, rel)
                if safe_file is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "media not found or forbidden"})
                    return
                mime, _ = mimetypes.guess_type(str(safe_file))
                self._send_bytes(HTTPStatus.OK, safe_file.read_bytes(), mime or "application/octet-stream")
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "not found"})

        def do_POST(self) -> None:
            req_path = self.path.split("?", 1)[0]
            try:
                body = self._read_json_body()
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
                return

            if req_path == "/api/distill":
                date_et = str(body.get("date_et") or datetime.now(ET).date().isoformat()).strip()
                mode = str(body.get("mode") or "auto").strip().lower()
                try:
                    rec = jd.distill_day(hub, date_et, mode=mode)
                except (ValueError, jd.DistillationError) as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
                    return
                self._send_json(HTTPStatus.OK, {"ok": True, "record": rec, "snapshot": jd.load_hub_snapshot(hub, profile="local")})
                return

            if req_path == "/api/rsi/status":
                pid = str(body.get("id") or "").strip()
                status = str(body.get("status") or "").strip()
                note = str(body.get("note") or "")
                if not pid or not status:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "缺少 id 或 status"})
                    return
                try:
                    updated = jd.update_rsi_proposal_status(hub, pid, status, note)
                except ValueError as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
                    return
                except KeyError as exc:
                    self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": str(exc)})
                    return
                self._send_json(HTTPStatus.OK, {"ok": True, "proposal": updated})
                return

            if req_path == "/api/export":
                saved_cfg = jd.load_hub_config(hub)
                if "with_password_gate" in body and body.get("with_password_gate") is not None:
                    with_gate = bool(body.get("with_password_gate"))
                else:
                    with_gate = bool(saved_cfg.get("with_password_gate", False))
                out_dir = hub / jd.DEFAULT_SHARE_EXPORT_SUBDIR
                try:
                    res = jd.export_static_site(
                        hub,
                        out_dir,
                        profile="share",
                        with_password_gate=with_gate,
                        ui_template_path=tpl_path,
                    )
                except Exception as exc:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})
                    return
                self._send_json(HTTPStatus.OK, {"ok": True, **res})
                return

            if req_path == "/api/deploy":
                saved_cfg = jd.load_hub_config(hub)
                if "project_name" in body and body.get("project_name") is not None:
                    proj = str(body.get("project_name") or "").strip().lower()
                else:
                    proj = str(saved_cfg.get("cf_project_name") or "").strip().lower()
                if "branch" in body and body.get("branch") is not None:
                    br = str(body.get("branch") or "main").strip() or "main"
                else:
                    br = str(saved_cfg.get("cf_branch") or "main").strip() or "main"
                if "auto_deploy" in body and body.get("auto_deploy") is not None:
                    auto_dep = bool(body.get("auto_deploy"))
                else:
                    auto_dep = bool(saved_cfg.get("auto_deploy", True))
                save_only = bool(body.get("save_only", False))
                if "with_password_gate" in body and body.get("with_password_gate") is not None:
                    with_gate = bool(body.get("with_password_gate"))
                elif save_only:
                    with_gate = bool(saved_cfg.get("with_password_gate", False))
                else:
                    with_gate = True
                if not save_only and not with_gate:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"ok": False, "error": "分享发布必须启用密码门保护 (with_password_gate=True)"},
                    )
                    return
                if not save_only and not proj:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "请先填写 Cloudflare Pages 项目名（如 junkman-study-share）"})
                    return
                try:
                    cfg = jd.save_hub_config(
                        hub,
                        {
                            "cf_project_name": proj,
                            "cf_branch": br,
                            "auto_deploy": auto_dep,
                            "with_password_gate": with_gate,
                        },
                    )
                    if save_only:
                        self._send_json(HTTPStatus.OK, {"ok": True, "saved": True, "deploy_config": cfg})
                        return
                    out_dir = hub / jd.DEFAULT_SHARE_EXPORT_SUBDIR
                    exp = jd.export_static_site(
                        hub,
                        out_dir,
                        profile="share",
                        with_password_gate=with_gate,
                        ui_template_path=tpl_path,
                    )
                    dep = jd.deploy_to_cloudflare_pages(
                        out_dir,
                        project_name=proj,
                        branch=br,
                        hub_dir=hub,
                        require_password_gate=True,
                    )
                    cfg = jd.load_hub_config(hub)
                except ValueError as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
                    return
                except jd.DistillationError as exc:
                    self._send_json(HTTPStatus.BAD_GATEWAY, {"ok": False, "error": str(exc)})
                    return
                except Exception as exc:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})
                    return
                self._send_json(HTTPStatus.OK, {"ok": True, "export": exp, "deploy": dep, "deploy_config": cfg})
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "not found"})

    return WorkbenchHandler


def main() -> int:
    parser = argparse.ArgumentParser(description="Local loopback web UI for Junkman Knowledge Hub & RSI Workbench")
    parser.add_argument("--host", default="127.0.0.1", help="Loopback bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8788, help="Bind port (default: 8788)")
    parser.add_argument("--hub-dir", default=str(jd.DEFAULT_HUB_DIR), help="Knowledge hub directory")
    parser.add_argument("--seed-if-empty", action="store_true", help="Seed playbook & archive records if missing")
    args = parser.parse_args()

    host = validate_loopback_host(args.host)
    hub = Path(args.hub_dir).expanduser()
    if args.seed_if_empty and not (hub / "playbook.json").exists():
        jd.seed_knowledge_hub(hub)

    server = ThreadingHTTPServer((host, args.port), make_handler(hub))
    print(f"Junkman Knowledge & RSI Workbench running at http://{host}:{args.port}/ (hub={hub})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.", flush=True)
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
