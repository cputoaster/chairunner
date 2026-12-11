import json
import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

from aiohttp import web
from aiohttp.test_utils import AioHTTPTestCase

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "chairunner" / "rootfs" / "opt" / "chairunner"
sys.path.insert(0, str(SCRIPTS_DIR))

import ha_bridge  # noqa: E402
import opencode_config  # noqa: E402
import wait_for_ha_event  # noqa: E402


class TestEventFilterAndWaiter(unittest.TestCase):
    def test_event_filtering_and_cooldown(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            opts_path = tmp_path / "options.json"
            queue_path = tmp_path / "queue.jsonl"
            opts_path.write_text(
                json.dumps(
                    {
                        "watch_entities": ["binary_sensor.panels", "sensor.plan"],
                        "event_cooldown_minutes": 15,
                    }
                ),
                encoding="utf-8",
            )
            store = ha_bridge.OptionsStore(opts_path)
            proc = ha_bridge.EventProcessor(queue_path, store)

            # Unwatched entity ignored
            res = proc.process_event(
                {
                    "event_type": "state_changed",
                    "data": {
                        "entity_id": "sensor.other",
                        "old_state": {"state": "1"},
                        "new_state": {"state": "2"},
                    },
                },
                now_mono=100.0,
            )
            self.assertIsNone(res)

            # No-op state change ignored
            res = proc.process_event(
                {
                    "event_type": "state_changed",
                    "data": {
                        "entity_id": "binary_sensor.panels",
                        "old_state": {"state": "off"},
                        "new_state": {"state": "off"},
                    },
                },
                now_mono=100.0,
            )
            self.assertIsNone(res)

            # Transient unavailable ignored
            res = proc.process_event(
                {
                    "event_type": "state_changed",
                    "data": {
                        "entity_id": "binary_sensor.panels",
                        "old_state": {"state": "off"},
                        "new_state": {"state": "unavailable"},
                    },
                },
                now_mono=100.0,
            )
            self.assertIsNone(res)

            # Valid state change emitted
            res = proc.process_event(
                {
                    "event_type": "state_changed",
                    "data": {
                        "entity_id": "binary_sensor.panels",
                        "old_state": {"state": "off"},
                        "new_state": {
                            "state": "on",
                            "attributes": {"friendly_name": "Panels"},
                        },
                    },
                },
                now_mono=100.0,
            )
            self.assertIsNotNone(res)
            self.assertEqual(res["entity_id"], "binary_sensor.panels")
            self.assertFalse(res["immediate"])

            # Suppressed during 15-min cooldown
            res = proc.process_event(
                {
                    "event_type": "state_changed",
                    "data": {
                        "entity_id": "binary_sensor.panels",
                        "old_state": {"state": "on"},
                        "new_state": {"state": "off"},
                    },
                },
                now_mono=500.0,
            )
            self.assertIsNone(res)

            # Emitted again after cooldown
            res = proc.process_event(
                {
                    "event_type": "state_changed",
                    "data": {
                        "entity_id": "binary_sensor.panels",
                        "old_state": {"state": "on"},
                        "new_state": {"state": "off"},
                    },
                },
                now_mono=1001.0,
            )
            self.assertIsNotNone(res)

            # Manual chairunner_trigger always immediate and bypasses cooldown
            res1 = proc.process_event(
                {"event_type": "chairunner_trigger", "data": {"reason": "test1"}},
                now_mono=1002.0,
            )
            res2 = proc.process_event(
                {"event_type": "chairunner_trigger", "data": {"reason": "test2"}},
                now_mono=1002.5,
            )
            self.assertTrue(res1["immediate"])
            self.assertTrue(res2["immediate"])

            lines = queue_path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 4)

    def test_waiter_immediate_coalesce_and_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            queue_path = tmp_path / "queue.jsonl"
            cursor_path = tmp_path / "cursor"

            # Empty queue -> timeout
            res = wait_for_ha_event.wait_for_events(
                queue_path=queue_path,
                cursor_path=cursor_path,
                coalesce_seconds=0.1,
                timeout_seconds=0.15,
                from_start=True,
                poll_interval=0.05,
            )
            self.assertTrue(res.get("timeout"))
            self.assertEqual(res["count"], 0)

            # Immediate event returns fast without waiting full coalesce
            queue_path.write_text(
                json.dumps({"type": "chairunner_trigger", "immediate": True}) + "\n",
                encoding="utf-8",
            )
            t0 = time.monotonic()
            res = wait_for_ha_event.wait_for_events(
                queue_path=queue_path,
                cursor_path=cursor_path,
                coalesce_seconds=5.0,
                timeout_seconds=5.0,
                from_start=True,
                poll_interval=0.05,
            )
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 1.0)
            self.assertEqual(res["count"], 1)

            # Regular event coalesces a second event written shortly after
            def append_second() -> None:
                time.sleep(0.1)
                with queue_path.open("a", encoding="utf-8") as fh:
                    fh.write(
                        json.dumps({"type": "state_changed", "immediate": False, "n": 2})
                        + "\n"
                    )

            with queue_path.open("a", encoding="utf-8") as fh:
                fh.write(
                    json.dumps({"type": "state_changed", "immediate": False, "n": 1})
                    + "\n"
                )
            t = threading.Thread(target=append_second)
            t.start()
            res = wait_for_ha_event.wait_for_events(
                queue_path=queue_path,
                cursor_path=cursor_path,
                coalesce_seconds=0.35,
                timeout_seconds=2.0,
                poll_interval=0.05,
            )
            t.join()
            self.assertEqual(res["count"], 2)

    def test_opencode_config_builder(self) -> None:
        cfg = opencode_config.build_opencode_config(
            base_url="http://127.0.0.1:1234/v1/",
            model_id="qwen4-32b",
            api_key="",
        )
        self.assertEqual(cfg["model"], "local_llm/qwen4-32b")
        provider = cfg["provider"]["local_llm"]
        self.assertEqual(provider["npm"], "@ai-sdk/openai-compatible")
        self.assertEqual(provider["options"]["baseURL"], "http://127.0.0.1:1234/v1")
        self.assertEqual(provider["options"]["apiKey"], "local")
        self.assertIn("qwen4-32b", provider["models"])


class TestShadowProxy(AioHTTPTestCase):
    async def get_application(self) -> web.Application:
        self.tmp_dir = tempfile.TemporaryDirectory()
        tmp_path = Path(self.tmp_dir.name)
        self.options_path = tmp_path / "options.json"
        self.options_path.write_text(
            json.dumps(
                {
                    "mode": "shadow",
                    "allowed_service_domains": ["persistent_notification"],
                    "allowed_events": ["allowed_plan_event"],
                    "watch_entities": [],
                }
            ),
            encoding="utf-8",
        )
        self.upstream_calls: list[tuple[str, str, str]] = []

        async def mock_ping(request: web.Request) -> web.Response:
            self.upstream_calls.append(
                ("GET", "/", request.headers.get("Authorization", ""))
            )
            return web.json_response({"message": "API running."})

        async def mock_service(request: web.Request) -> web.Response:
            d = request.match_info["domain"]
            s = request.match_info["service"]
            self.upstream_calls.append(
                ("POST", f"/services/{d}/{s}", request.headers.get("Authorization", ""))
            )
            return web.json_response([])

        async def mock_event(request: web.Request) -> web.Response:
            ev = request.match_info["event_type"]
            self.upstream_calls.append(
                ("POST", f"/events/{ev}", request.headers.get("Authorization", ""))
            )
            return web.json_response({"message": f"Event {ev} fired."})

        upstream = web.Application()
        upstream.router.add_get("/", mock_ping)
        upstream.router.add_post("/services/{domain}/{service}", mock_service)
        upstream.router.add_post("/events/{event_type}", mock_event)
        self.upstream_runner = web.AppRunner(upstream)
        await self.upstream_runner.setup()
        self.upstream_site = web.TCPSite(self.upstream_runner, "127.0.0.1", 0)
        await self.upstream_site.start()
        port = self.upstream_site._server.sockets[0].getsockname()[1]

        bridge = ha_bridge.HABridgeApp(
            supervisor_token="secret-test-token",
            ha_api_url=f"http://127.0.0.1:{port}",
            ha_ws_url="",
            options_path=self.options_path,
            queue_path=tmp_path / "queue.jsonl",
        )
        return bridge.build_web_app()

    async def asyncTearDown(self) -> None:
        await super().asyncTearDown()
        await self.upstream_runner.cleanup()
        self.tmp_dir.cleanup()

    async def test_shadow_mode_blocks_and_allows_services(self) -> None:
        # Ping forwards auth header
        resp = await self.client.get("/ha/ping")
        self.assertEqual(resp.status, 200)
        self.assertEqual(self.upstream_calls[-1][2], "Bearer secret-test-token")

        # Disallowed domain blocked with 403 in shadow mode
        resp = await self.client.post(
            "/ha/services/number/set_value",
            json={"entity_id": "number.test", "value": 1},
        )
        self.assertEqual(resp.status, 403)
        body = await resp.json()
        self.assertEqual(body["error"], "blocked_by_shadow_mode")

        # Allowlisted persistent_notification passes in shadow mode
        resp = await self.client.post(
            "/ha/services/persistent_notification/create",
            json={"title": "Hi", "message": "Shadow OK"},
        )
        self.assertEqual(resp.status, 200)

        # Switching options.json to active mode permits number.set_value
        time.sleep(0.02)
        self.options_path.write_text(
            json.dumps(
                {
                    "mode": "active",
                    "allowed_service_domains": ["persistent_notification"],
                }
            ),
            encoding="utf-8",
        )
        os.utime(self.options_path, (time.time() + 1, time.time() + 1))
        resp = await self.client.post(
            "/ha/services/number/set_value",
            json={"entity_id": "number.test", "value": 1},
        )
        self.assertEqual(resp.status, 200)

    async def test_shadow_mode_blocks_and_allows_events(self) -> None:
        # Disallowed event blocked with 403 in shadow mode
        resp = await self.client.post(
            "/ha/events/disallowed_event",
            json={"foo": "bar"},
        )
        self.assertEqual(resp.status, 403)
        body = await resp.json()
        self.assertEqual(body["error"], "blocked_by_shadow_mode")

        # Allowlisted event passes in shadow mode
        resp = await self.client.post(
            "/ha/events/allowed_plan_event",
            json={"created": "2026-12-11T12:00+01:00"},
        )
        self.assertEqual(resp.status, 200)

        # Active mode permits any event
        time.sleep(0.02)
        self.options_path.write_text(
            json.dumps(
                {
                    "mode": "active",
                    "allowed_service_domains": ["persistent_notification"],
                    "allowed_events": [],
                }
            ),
            encoding="utf-8",
        )
        os.utime(self.options_path, (time.time() + 1, time.time() + 1))
        resp = await self.client.post(
            "/ha/events/disallowed_event",
            json={"foo": "bar"},
        )
        self.assertEqual(resp.status, 200)


if __name__ == "__main__":
    unittest.main()
