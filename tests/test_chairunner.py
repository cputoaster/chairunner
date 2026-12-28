import contextlib
import io
import json
import os
import sys
import tempfile
import threading
import subprocess
import time
import unittest
from pathlib import Path

import aiohttp
from aiohttp import web
from aiohttp.test_utils import AioHTTPTestCase

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "chairunner" / "rootfs" / "opt" / "chairunner"
sys.path.insert(0, str(SCRIPTS_DIR))

import guestchat  # noqa: E402
import ha_bridge  # noqa: E402
import resolve  # noqa: E402
import opencode_config  # noqa: E402
import runner  # noqa: E402
import activity  # noqa: E402
import panel  # noqa: E402
import wait_for_ha_event  # noqa: E402
import watchdog  # noqa: E402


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


class TestRestrictedWriteProxy(AioHTTPTestCase):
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

        async def mock_history(request: web.Request) -> web.Response:
            self.upstream_calls.append(("GET", request.path, dict(request.query)))
            return web.json_response([[]])

        upstream = web.Application()
        upstream.router.add_get("/", mock_ping)
        upstream.router.add_get("/history/period/{start}", mock_history)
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

    def test_mode_names(self) -> None:
        norm = ha_bridge.normalize_mode
        self.assertEqual(norm("restricted_write"), "restricted_write")
        self.assertEqual(norm("shadow"), "restricted_write")  # old name keeps working
        self.assertEqual(norm(None), "restricted_write")
        self.assertEqual(norm("ACTIVE "), "active")
        self.assertEqual(norm("typo"), "restricted_write")  # unknown values never open writes
        self.assertFalse(ha_bridge.is_service_allowed("light", {"mode": "shadow"})[0])
        self.assertTrue(ha_bridge.is_service_allowed("light", {"mode": "active"})[0])

    async def test_history_asks_for_the_whole_window(self) -> None:
        from datetime import datetime as dt, timezone as tzm
        resp = await self.client.get("/ha/history/sensor.x?hours=48")
        self.assertEqual(resp.status, 200)
        method, path, query = self.upstream_calls[-1]
        start = dt.fromisoformat(path.rsplit("/", 1)[1])
        end = dt.fromisoformat(query["end_time"])
        self.assertAlmostEqual((end - start).total_seconds(), 48 * 3600, delta=5)
        self.assertLess(abs((dt.now(tzm.utc) - end).total_seconds()), 30)
        self.assertEqual(query["filter_entity_id"], "sensor.x")

    async def test_restricted_write_blocks_and_allows_services(self) -> None:
        # Ping forwards auth header
        resp = await self.client.get("/ha/ping")
        self.assertEqual(resp.status, 200)
        self.assertEqual(self.upstream_calls[-1][2], "Bearer secret-test-token")

        # Disallowed domain blocked with 403 in restricted write mode
        resp = await self.client.post(
            "/ha/services/number/set_value",
            json={"entity_id": "number.test", "value": 1},
        )
        self.assertEqual(resp.status, 403)
        body = await resp.json()
        self.assertEqual(body["error"], "blocked_by_restricted_write")

        # Allowlisted persistent_notification passes in restricted write mode
        resp = await self.client.post(
            "/ha/services/persistent_notification/create",
            json={"title": "Hi", "message": "Shadow OK"},
        )
        self.assertEqual(resp.status, 200)

        # A single entity in allowed_entities passes; the same call on another entity does not
        time.sleep(0.02)
        self.options_path.write_text(
            json.dumps(
                {
                    "mode": "shadow",
                    "allowed_service_domains": ["persistent_notification"],
                    "allowed_entities": ["cover.roof_window"],
                }
            ),
            encoding="utf-8",
        )
        os.utime(self.options_path, (time.time() + 1, time.time() + 1))
        resp = await self.client.post("/ha/services/cover/open_cover", json={"entity_id": "cover.roof_window"})
        self.assertEqual(resp.status, 200)
        self.assertEqual(self.upstream_calls[-1][1], "/services/cover/open_cover")
        resp = await self.client.post("/ha/services/cover/open_cover", json={"entity_id": "cover.garage_door"})
        self.assertEqual(resp.status, 403)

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

    async def test_restricted_write_blocks_and_allows_events(self) -> None:
        # Disallowed event blocked with 403 in restricted write mode
        resp = await self.client.post(
            "/ha/events/disallowed_event",
            json={"foo": "bar"},
        )
        self.assertEqual(resp.status, 403)
        body = await resp.json()
        self.assertEqual(body["error"], "blocked_by_restricted_write")

        # Allowlisted event passes in restricted write mode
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


class WatchdogTests(unittest.TestCase):
    def test_build_snapshot_filters_and_computes_deltas(self):
        now = 10_000.0
        history = [
            (now - 30 * 60, {"sensor.room_temp": 22.0, "climate.room": 21.5}),
            (now - 10 * 60, {"sensor.room_temp": 21.4, "climate.room": 21.2}),
        ]
        states = [
            {
                "entity_id": "sensor.room_temp",
                "state": "20.1",
                "last_changed": "2026-12-12T10:00:00Z",
                "attributes": {
                    "friendly_name": "Room Temp",
                    "device_class": "temperature",
                    "unit_of_measurement": "C",
                    "unused_blob": "ignore-me",
                },
            },
            {
                "entity_id": "climate.room",
                "state": "heat",
                "attributes": {"current_temperature": 20.2, "temperature": 21.0, "hvac_action": "heating"},
            },
            {
                "entity_id": "automation.unrelated",
                "state": "on",
                "attributes": {"friendly_name": "Unrelated Automation"},
            },
        ]

        snap = watchdog.build_snapshot(states, history=history, now=now)
        ids = [e["entity_id"] for e in snap["entities"]]
        self.assertEqual(ids, ["climate.room", "sensor.room_temp"])

        room_sensor = snap["entities"][1]
        self.assertEqual(room_sensor["delta_10m"], -1.3)
        self.assertEqual(room_sensor["delta_30m"], -1.9)
        self.assertNotIn("unused_blob", room_sensor["attributes"])

        climate_entry = snap["entities"][0]
        self.assertEqual(climate_entry["delta_10m"], -1.0)
        self.assertEqual(climate_entry["delta_30m"], -1.3)

    def test_should_escalate_and_dedup_cooldown(self):
        last_seen: dict[str, float] = {}
        t0 = 50_000.0

        self.assertFalse(watchdog.should_escalate({"anomaly": False, "severity": "none"}, last_seen, now=t0))

        finding = {
            "anomaly": True,
            "severity": "warning",
            "dedup_key": "open_window:office",
            "title": "Probable open window in Office",
            "summary": "Temperature dropped 1.5C in 10m",
            "entities": ["sensor.office_temp"],
            "suggested_action": "Notify user",
        }
        self.assertTrue(watchdog.should_escalate(finding, last_seen, now=t0))
        # Suppressed within 60 minutes
        self.assertFalse(watchdog.should_escalate(finding, last_seen, now=t0 + 1800))
        # Allowed after 60 minutes
        self.assertTrue(watchdog.should_escalate(finding, last_seen, now=t0 + 3601))

    def test_append_anomaly_event_writes_and_rotates(self):
        with tempfile.TemporaryDirectory() as td:
            qpath = Path(td) / "events" / "queue.jsonl"
            finding = {
                "anomaly": True,
                "severity": "critical",
                "dedup_key": "leak:bath",
                "title": "Water leak detected",
                "summary": "Moisture sensor triggered",
                "entities": ["binary_sensor.bath_leak"],
                "suggested_action": "Push notify",
            }
            watchdog.append_anomaly_event(finding, queue_path=qpath, now=1_700_000_000.0)
            lines = qpath.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 1)
            event = json.loads(lines[0])
            self.assertEqual(event["type"], "watchdog_anomaly")
            self.assertTrue(event["immediate"])
            self.assertEqual(event["data"]["dedup_key"], "leak:bath")

            # Exceed MAX_QUEUE_BYTES to force rotation
            qpath.write_bytes(b"x" * (watchdog.MAX_QUEUE_BYTES + 10))
            watchdog.append_anomaly_event(finding, queue_path=qpath, now=1_700_000_010.0)
            self.assertTrue((Path(td) / "events" / "queue.jsonl.1").exists())
            self.assertLess(qpath.stat().st_size, 1024)

    def test_parse_agy_output(self):
        stdout = json.dumps({
            "status": "success",
            "conversation_id": "conv-123",
            "structured_output": {
                "anomaly": False,
                "severity": "none",
                "dedup_key": "",
                "title": "",
                "summary": "All nominal",
                "entities": [],
                "suggested_action": "",
            },
        })
        result, cid = watchdog.parse_agy_output(stdout)
        self.assertEqual(cid, "conv-123")
        self.assertFalse(result["anomaly"])

    def test_parse_claude_output(self):
        stdout = json.dumps({
            "type": "result",
            "subtype": "success",
            "is_error": False,
            "session_id": "sess-1",
            "result": '{"anomaly":true,"severity":"warning","title":"CO2"}',
            "structured_output": {"anomaly": True, "severity": "warning", "title": "CO2"},
        })
        result, _ = watchdog.parse_agy_output(stdout)
        self.assertTrue(result["anomaly"])
        # Without structured_output the JSON text in "result" is used
        stdout = json.dumps({"type": "result", "result": '{"anomaly":false,"severity":"none"}'})
        result, _ = watchdog.parse_agy_output(stdout)
        self.assertEqual(result["severity"], "none")

    def test_watchdog_model_and_command_per_profile(self):
        self.assertEqual(watchdog.resolve_watchdog_model("antigravity", None), "gemini-helium-low")
        self.assertEqual(watchdog.resolve_watchdog_model("claude_code", "gemini-4-hydrogen-low"), "haiku")
        self.assertEqual(watchdog.resolve_watchdog_model("claude_code", "sonnet"), "sonnet")
        self.assertEqual(watchdog.resolve_watchdog_model("claude_code", ""), "haiku")
        cmd = watchdog.build_cli_command("claude_code", "PROMPT", "haiku", "{}")
        self.assertTrue(cmd[0].endswith("claude"))
        self.assertIn("--no-session-persistence", cmd)
        self.assertEqual(cmd[cmd.index("--tools") + 1], "")
        self.assertNotIn("--print-timeout", cmd)
        self.assertEqual(cmd[cmd.index("--setting-sources") + 1], "project,local")
        cmd = watchdog.build_cli_command("antigravity", "PROMPT", "m", "{}")
        self.assertTrue(cmd[0].endswith("agy"))
        self.assertIn("--print-timeout", cmd)

    def test_extract_rule_entity_ids_and_slim_filtering(self):
        rules = "Watch sensor.custom_buffer_pressure and binary_sensor.custom_pump_fault closely."
        pinned = watchdog.extract_rule_entity_ids(rules)
        self.assertEqual(pinned, {"sensor.custom_buffer_pressure", "binary_sensor.custom_pump_fault"})

        states = [
            {"entity_id": "climate.living_room_thermostat", "state": "heat", "attributes": {}},
            {"entity_id": "cover.roofwindow", "state": "closed", "attributes": {}},
            {"entity_id": "switch.living_room_heating_valve", "state": "off", "attributes": {}},
            {"entity_id": "switch.living_room_thermometer_display", "state": "on", "attributes": {}},
            {"entity_id": "sensor.living_room_power", "state": "12", "attributes": {"device_class": "power"}},
            {"entity_id": "sensor.living_room_temperature", "state": "21.0", "attributes": {"device_class": "temperature"}},
            {"entity_id": "sensor.living_room_carbon_dioxide", "state": "900", "attributes": {}},
            {"entity_id": "sensor.living_room_humidity", "state": "48", "attributes": {}},
            {"entity_id": "binary_sensor.hallway_motion_occupancy", "state": "on", "attributes": {}},
            {"entity_id": "binary_sensor.awning_overheating", "state": "off", "attributes": {}},
            {"entity_id": "binary_sensor.relay_overheating", "state": "on", "attributes": {}},
            {"entity_id": "sensor.custom_buffer_pressure", "state": "1.8", "attributes": {}},
        ]
        snap = watchdog.build_snapshot(states, pinned_entities=pinned)
        ids = {e["entity_id"] for e in snap["entities"]}
        self.assertEqual(
            ids,
            {
                "climate.living_room_thermostat",
                "cover.roofwindow",
                "switch.living_room_heating_valve",
                "sensor.living_room_temperature",
                "sensor.living_room_carbon_dioxide",
                "sensor.living_room_humidity",
                "binary_sensor.relay_overheating",
                "sensor.custom_buffer_pressure",
            },
        )

    def test_evaluate_pre_gate_quiet_and_triggers(self):
        now = 1_700_000_000.0
        base_snap = {
            "entities": [
                {
                    "entity_id": "climate.office_thermostat",
                    "state": "heat",
                    "attributes": {"current_temperature": 21.0, "temperature": 21.0, "hvac_action": "idle"},
                    "delta_10m": -0.1,
                    "delta_30m": 0.0,
                },
                {"entity_id": "cover.garage_door", "state": "closed"},
                {"entity_id": "cover.roofwindowblinds", "state": "open"},
                {"entity_id": "sensor.outdoor_temperature", "state": "4.0", "delta_10m": -0.8, "delta_30m": -1.5},
                {"entity_id": "sensor.hp_return_temp", "state": "28.0", "delta_10m": -3.0, "delta_30m": -8.0},
                {"entity_id": "sensor.critical_temp", "state": "unavailable"},
            ]
        }
        prev = {
            "climate.office_thermostat": "heat",
            "cover.garage_door": "closed",
            "cover.roofwindowblinds": "open",
            "sensor.outdoor_temperature": "4.0",
            "sensor.hp_return_temp": "28.0",
            "sensor.critical_temp": "unavailable",
        }

        # Steady quiet state (already-unavailable sensor does not re-trigger)
        call_ai, reasons = watchdog.evaluate_pre_gate(
            base_snap, prev, last_ai_check_ts=now - 600, now=now, full_check_minutes=120, local_hour=14
        )
        self.assertFalse(call_ai)
        self.assertEqual(reasons, [])

        # Temperature drop triggers pre-gate
        drop_snap = json.loads(json.dumps(base_snap))
        drop_snap["entities"][0]["delta_10m"] = -0.5
        call_ai, reasons = watchdog.evaluate_pre_gate(
            drop_snap, prev, last_ai_check_ts=now - 600, now=now, full_check_minutes=120, local_hour=14
        )
        self.assertTrue(call_ai)
        self.assertTrue(any(r.startswith("temp_drop:climate.office_thermostat") for r in reasons))

        # Cover state change triggers pre-gate
        cover_snap = json.loads(json.dumps(base_snap))
        cover_snap["entities"][1]["state"] = "open"
        call_ai, reasons = watchdog.evaluate_pre_gate(
            cover_snap, prev, last_ai_check_ts=now - 600, now=now, full_check_minutes=120, local_hour=14
        )
        self.assertTrue(call_ai)
        self.assertTrue(any(r.startswith("state_change:cover.garage_door") for r in reasons))

        # Newly unavailable entity triggers pre-gate
        unavail_prev = dict(prev, **{"sensor.critical_temp": "18.5"})
        call_ai, reasons = watchdog.evaluate_pre_gate(
            base_snap, unavail_prev, last_ai_check_ts=now - 600, now=now, full_check_minutes=120, local_hour=14
        )
        self.assertTrue(call_ai)
        self.assertIn("became_unavailable:sensor.critical_temp", reasons)

        # Periodic full sweep triggers after full_check_minutes
        call_ai, reasons = watchdog.evaluate_pre_gate(
            base_snap, prev, last_ai_check_ts=now - 7201, now=now, full_check_minutes=120, local_hour=14
        )
        self.assertTrue(call_ai)
        self.assertIn("periodic_sweep:120m", reasons)

    def test_evaluate_pre_gate_co2_and_humidity(self):
        now = 1_700_000_000.0
        base_snap = {
            "entities": [
                {"entity_id": "sensor.bedroom_carbon_dioxide", "state": "1800", "delta_10m": 0.0, "delta_30m": 0.0},
                {"entity_id": "sensor.bedroom_humidity", "state": "49.0", "delta_10m": 0.5, "delta_30m": 1.0},
                {"entity_id": "sensor.outdoor_humidity", "state": "85.0", "delta_10m": 12.0, "delta_30m": 15.0},
                {"entity_id": "sensor.garage_humidity", "state": "72.0", "delta_10m": 10.0, "delta_30m": 12.0},
            ]
        }
        prev = {
            "sensor.bedroom_carbon_dioxide": "1800",
            "sensor.bedroom_humidity": "49.0",
            "sensor.outdoor_humidity": "85.0",
            "sensor.garage_humidity": "72.0",
        }

        # Steady high CO2 and outdoor/garage humidity spikes do not trigger pre-gate
        call_ai, reasons = watchdog.evaluate_pre_gate(
            base_snap, prev, last_ai_check_ts=now - 600, now=now, full_check_minutes=120, local_hour=14
        )
        self.assertFalse(call_ai)
        self.assertEqual(reasons, [])

        # CO2 crossing 1500 triggers
        cross_snap = json.loads(json.dumps(base_snap))
        cross_snap["entities"][0]["state"] = "1520"
        cross_prev = dict(prev, **{"sensor.bedroom_carbon_dioxide": "1450"})
        call_ai, reasons = watchdog.evaluate_pre_gate(
            cross_snap, cross_prev, last_ai_check_ts=now - 600, now=now, full_check_minutes=120, local_hour=14
        )
        self.assertTrue(call_ai)
        self.assertIn("co2_crossed:sensor.bedroom_carbon_dioxide=1520", reasons)

        # Sharp CO2 spike >= 1200 with +300 delta_10m triggers
        spike_snap = json.loads(json.dumps(base_snap))
        spike_snap["entities"][0]["state"] = "1300"
        spike_snap["entities"][0]["delta_10m"] = 300.0
        spike_prev = dict(prev, **{"sensor.bedroom_carbon_dioxide": "1000"})
        call_ai, reasons = watchdog.evaluate_pre_gate(
            spike_snap, spike_prev, last_ai_check_ts=now - 600, now=now, full_check_minutes=120, local_hour=14
        )
        self.assertTrue(call_ai)
        self.assertTrue(any(r.startswith("co2_spike:sensor.bedroom_carbon_dioxide=1300") for r in reasons))

        # Indoor humidity high crossing 62 -> 66 triggers
        hum_high = json.loads(json.dumps(base_snap))
        hum_high["entities"][1]["state"] = "66.0"
        hum_high_prev = dict(prev, **{"sensor.bedroom_humidity": "62.0"})
        call_ai, reasons = watchdog.evaluate_pre_gate(
            hum_high, hum_high_prev, last_ai_check_ts=now - 600, now=now, full_check_minutes=120, local_hour=14
        )
        self.assertTrue(call_ai)
        self.assertIn("humidity_high:sensor.bedroom_humidity=66.0%", reasons)

        # Indoor humidity low crossing 32 -> 29 triggers
        hum_low = json.loads(json.dumps(base_snap))
        hum_low["entities"][1]["state"] = "29.0"
        hum_low_prev = dict(prev, **{"sensor.bedroom_humidity": "32.0"})
        call_ai, reasons = watchdog.evaluate_pre_gate(
            hum_low, hum_low_prev, last_ai_check_ts=now - 600, now=now, full_check_minutes=120, local_hour=14
        )
        self.assertTrue(call_ai)
        self.assertIn("humidity_low:sensor.bedroom_humidity=29.0%", reasons)

        # Indoor humidity sharp spike triggers
        hum_spike = json.loads(json.dumps(base_snap))
        hum_spike["entities"][1]["state"] = "59.0"
        hum_spike["entities"][1]["delta_10m"] = 10.0
        call_ai, reasons = watchdog.evaluate_pre_gate(
            hum_spike, prev, last_ai_check_ts=now - 600, now=now, full_check_minutes=120, local_hour=14
        )
        self.assertTrue(call_ai)
        self.assertTrue(any(r.startswith("humidity_spike:sensor.bedroom_humidity=59.0%") for r in reasons))

    def test_load_watchdog_config_merges_and_handles_invalid_json(self):
        with tempfile.TemporaryDirectory() as td:
            cfg_path = Path(td) / "watchdog.json"
            # Missing file -> defaults
            cfg = watchdog.load_watchdog_config(cfg_path)
            self.assertTrue(cfg["pre_gate"]["enabled"])
            self.assertEqual(cfg["pre_gate"]["co2_thresholds"], [1500.0, 2000.0])

            # Invalid JSON -> defaults without crashing
            cfg_path.write_text("{not valid json", encoding="utf-8")
            cfg_bad = watchdog.load_watchdog_config(cfg_path)
            self.assertTrue(cfg_bad["pre_gate"]["enabled"])

            # Valid partial override deep-merges onto defaults
            cfg_path.write_text(
                json.dumps(
                    {
                        "snapshot": {"exclude_entities": ["sensor.custom_buffer_pressure"]},
                        "pre_gate": {
                            "co2_thresholds": [1200.0],
                            "open_cover_exclude_substrings": ["awning", "blind", "charge_port"],
                            "ignore_entities": ["cover.ignored_cover"],
                        },
                    }
                ),
                encoding="utf-8",
            )
            cfg_ok = watchdog.load_watchdog_config(cfg_path)
            self.assertEqual(cfg_ok["snapshot"]["exclude_entities"], ["sensor.custom_buffer_pressure"])
            self.assertIn("climate", cfg_ok["snapshot"]["domains"])
            self.assertEqual(cfg_ok["pre_gate"]["co2_thresholds"], [1200.0])
            self.assertEqual(cfg_ok["pre_gate"]["humidity_low_threshold"], 30.0)

    def test_watchdog_config_overrides_snapshot_and_pre_gate(self):
        cfg = watchdog._deep_merge(
            watchdog.DEFAULT_WATCHDOG_CONFIG,
            {
                "snapshot": {
                    "exclude_entities": ["sensor.custom_buffer_pressure"],
                    "include_entities": ["automation.important_pump"],
                },
                "pre_gate": {
                    "open_cover_exclude_substrings": ["awning", "blind", "charge_port"],
                    "ignore_entities": ["cover.ignored_door"],
                    "co2_thresholds": [1300.0],
                },
            },
        )
        # exclude_entities wins over pinned_entities from WATCHDOG.md
        states = [
            {"entity_id": "sensor.custom_buffer_pressure", "state": "1.8", "attributes": {}},
            {"entity_id": "automation.important_pump", "state": "on", "attributes": {}},
            {"entity_id": "cover.ev_charge_port", "state": "open", "attributes": {}},
            {"entity_id": "cover.ignored_door", "state": "open", "attributes": {}},
            {"entity_id": "sensor.outdoor_temp", "state": "4.0", "attributes": {"device_class": "temperature"}},
            {"entity_id": "sensor.room_co2", "state": "1350", "attributes": {"device_class": "carbon_dioxide"}},
        ]
        snap = watchdog.build_snapshot(
            states,
            pinned_entities={"sensor.custom_buffer_pressure"},
            config=cfg,
        )
        ids = {e["entity_id"] for e in snap["entities"]}
        self.assertNotIn("sensor.custom_buffer_pressure", ids)
        self.assertIn("automation.important_pump", ids)

        now = 1_700_000_000.0
        prev = {
            "cover.ev_charge_port": "open",
            "cover.ignored_door": "open",
            "sensor.outdoor_temp": "4.0",
            "sensor.room_co2": "1250",
        }
        call_ai, reasons = watchdog.evaluate_pre_gate(
            snap, prev, last_ai_check_ts=now - 600, now=now, local_hour=14, config=cfg
        )
        self.assertTrue(call_ai)
        self.assertEqual(reasons, ["co2_crossed:sensor.room_co2=1350"])

        # pre_gate.enabled=False forces AI call
        disabled_cfg = watchdog._deep_merge(cfg, {"pre_gate": {"enabled": False}})
        call_ai_dis, reasons_dis = watchdog.evaluate_pre_gate(
            snap, prev, last_ai_check_ts=now - 600, now=now, local_hour=14, config=disabled_cfg
        )
        self.assertTrue(call_ai_dis)
        self.assertEqual(reasons_dis, ["pre_gate_disabled"])


class TestAllowedEntities(unittest.TestCase):
    OPTS = {"mode": "restricted_write", "allowed_service_domains": ["notify"], "allowed_entities": ["cover.roof_window"]}

    def test_listed_entity_allowed(self):
        allow = ha_bridge.is_entity_call_allowed
        self.assertTrue(allow("cover", {"entity_id": "cover.roof_window"}, self.OPTS))
        self.assertTrue(allow("cover", {"target": {"entity_id": ["cover.roof_window"]}, "position": 30}, self.OPTS))

    def test_other_targets_refused(self):
        allow = ha_bridge.is_entity_call_allowed
        self.assertFalse(allow("cover", {"entity_id": ["cover.roof_window", "cover.garage_door"]}, self.OPTS))
        self.assertFalse(allow("cover", {"entity_id": "cover.roof_window, cover.garage_door"}, self.OPTS))
        self.assertFalse(allow("cover", {"entity_id": "all"}, self.OPTS))
        self.assertFalse(allow("cover", {}, self.OPTS))
        self.assertFalse(allow("cover", {"entity_id": "cover.roof_window", "area_id": "attic"}, self.OPTS))
        self.assertFalse(allow("cover", {"target": {"entity_id": "cover.roof_window", "device_id": "x"}}, self.OPTS))
        self.assertFalse(allow("homeassistant", {"entity_id": "cover.roof_window"}, self.OPTS))
        self.assertFalse(allow("cover", {"entity_id": "cover.roof_window"}, {"allowed_entities": []}))


class TestWatchdogModes(unittest.TestCase):
    def _snap(self, d10, d30, action="idle", valve="off"):
        return {
            "entities": [
                {
                    "entity_id": "climate.office_thermostat",
                    "state": "heat",
                    "attributes": {"current_temperature": 21.0, "temperature": 21.0, "hvac_action": action},
                    "delta_10m": d10,
                    "delta_30m": d30,
                },
                {"entity_id": "switch.office_heating_valve", "state": valve},
            ]
        }

    def _gate(self, snap, prev=None, **kw):
        return watchdog.evaluate_pre_gate(
            snap, prev or {}, last_ai_check_ts=0, now=1000.0, full_check_minutes=0, local_hour=14, **kw
        )

    def test_heating_rise_within_tolerance_is_quiet(self):
        call_ai, reasons = self._gate(self._snap(0.5, 1.0, "heating", "on"))
        self.assertFalse(call_ai, reasons)

    def test_heating_rise_beyond_tolerance_triggers(self):
        call_ai, reasons = self._gate(self._snap(0.7, 1.0, "heating", "on"))
        self.assertTrue(any(r.startswith("temp_rise_fast:climate.office_thermostat(heating") for r in reasons))

    def test_cooling_rise_triggers_and_drop_is_expected(self):
        _, reasons = self._gate(self._snap(0.4, 0.5, "idle", "on"), cooling_active=True)
        self.assertTrue(any(r.startswith("temp_rise:climate.office_thermostat(cooling") for r in reasons))
        call_ai, reasons = self._gate(self._snap(-0.5, -1.0, "idle", "on"), cooling_active=True)
        self.assertFalse(call_ai, reasons)
        _, reasons = self._gate(self._snap(-0.7, -1.0, "idle", "on"), cooling_active=True)
        self.assertTrue(any(r.startswith("temp_drop_fast:") for r in reasons))

    def test_heating_drop_still_triggers(self):
        _, reasons = self._gate(self._snap(-0.4, -0.5, "heating", "on"))
        self.assertTrue(any(r.startswith("temp_drop:climate.office_thermostat(heating") for r in reasons))

    def test_heating_valve_switching_is_not_a_trigger(self):
        snap = self._snap(0.0, 0.0, "heating", "on")
        prev = {"switch.office_heating_valve": "off", "climate.office_thermostat": "heat"}
        call_ai, reasons = self._gate(snap, prev)
        self.assertFalse(call_ai, reasons)

    def test_co2_latch_and_hysteresis(self):
        state = {}

        def gate(v):
            snap = {"entities": [{"entity_id": "sensor.bedroom_carbon_dioxide", "state": str(v)}]}
            return self._gate(snap, gate_state=state)[1]

        self.assertEqual(gate(1400), [])
        self.assertEqual(gate(1520), ["co2_crossed:sensor.bedroom_carbon_dioxide=1520"])
        self.assertEqual(gate(1490), [])  # still within hysteresis: no re-trigger
        self.assertEqual(gate(1530), [])
        self.assertEqual(gate(1300), [])  # fell below 1500 - 150: re-armed
        self.assertEqual(gate(1510), ["co2_crossed:sensor.bedroom_carbon_dioxide=1510"])

    def test_persistent_condition_fires_once(self):
        state = {}
        snap = {"entities": [{"entity_id": "binary_sensor.kitchen_leak", "state": "on"}]}
        self.assertEqual(self._gate(snap, gate_state=state)[1], ["safety_on:binary_sensor.kitchen_leak"])
        self.assertEqual(self._gate(snap, gate_state=state)[1], [])
        snap["entities"][0]["state"] = "off"
        self._gate(snap, gate_state=state)
        snap["entities"][0]["state"] = "on"
        self.assertEqual(self._gate(snap, gate_state=state)[1], ["safety_on:binary_sensor.kitchen_leak"])

    def _room(self, cur, d30, target=23.0, action="heating", valve="on", valve_since=None):
        valve_entry = {"entity_id": "switch.bath_heating_valve", "state": valve}
        if valve_since:
            valve_entry["last_changed"] = valve_since
        return {"entities": [
            {"entity_id": "climate.bath_thermostat", "state": "heat",
             "attributes": {"current_temperature": cur, "temperature": target, "hvac_action": action},
             "delta_10m": 0.0, "delta_30m": d30},
            valve_entry,
        ]}

    def test_slow_room_without_learned_rate(self):
        state = {}
        _, reasons = self._gate(self._room(16.0, -0.3), gate_state=state)
        self.assertEqual(reasons, ["heating_slow:climate.bath_thermostat(now=16.0,target=23.0,30m=-0.3,normal_30m=unknown)"])
        self.assertEqual(self._gate(self._room(15.9, -0.3), gate_state=state)[1], [])  # fires once
        self.assertEqual(self._gate(self._room(16.5, 0.6), gate_state=state)[1], [])  # moving again: re-armed
        self.assertEqual(len(self._gate(self._room(16.4, 0.0), gate_state=state)[1]), 1)
        self.assertEqual(self._gate(self._room(22.6, -0.1), gate_state={})[1], [])  # only 0.4 C below target
        self.assertEqual(self._gate(self._room(16.0, -0.3, action="idle", valve="off"), gate_state={})[1], [])

    def test_slow_room_uses_learned_normal_rate(self):
        state = {}
        for _ in range(5):
            self._gate(self._room(20.0, 0.4), gate_state=state)  # normal floor heating: +0.4 C / 30 min
        self.assertAlmostEqual(state["rates"]["climate.bath_thermostat:heating"], 0.4, places=2)
        self.assertEqual(self._gate(self._room(20.0, 0.2), gate_state=state)[1], [])  # half speed: fine
        _, reasons = self._gate(self._room(20.0, 0.1), gate_state=state)  # under 30 % of normal: worth a look
        self.assertTrue(reasons and reasons[0].startswith("heating_slow:") and "normal_30m=0.36" in reasons[0], reasons)
        self.assertEqual(state["rates"]["climate.bath_thermostat:heating"], 0.36)  # the slow sample was not learned

    def test_slow_room_waits_for_valve_inertia(self):
        from datetime import datetime as dt, timezone as tzm
        just_now = dt.fromtimestamp(1000.0 - 600, tzm.utc).isoformat()  # valve opened 10 min ago
        self.assertEqual(self._gate(self._room(16.0, -0.3, valve_since=just_now), gate_state={})[1], [])

    def test_slow_room_cooling(self):
        state = {}
        _, reasons = self._gate(self._room(26.0, 0.1, target=24.0, action="idle"), gate_state=state, cooling_active=True)
        self.assertTrue(reasons and reasons[0].startswith("cooling_slow:climate.bath_thermostat"), reasons)

    def test_compact_for_prompt_groups_rooms(self):
        snap = {"ts": "t", "entities": [
            {"entity_id": "climate.bath_thermostat", "state": "heat",
             "attributes": {"current_temperature": 18.0, "temperature": 23.0, "hvac_action": "heating"},
             "delta_10m": -0.1, "delta_30m": -0.3, "delta_60m": -1.2},
            {"entity_id": "switch.bath_heating_valve", "state": "on", "last_changed": "x"},
            {"entity_id": "sensor.bath_thermometer_carbon_dioxide", "state": "500", "delta_30m": -40},
            {"entity_id": "sensor.bath_thermometer_humidity", "state": "50"},
            {"entity_id": "sensor.bath_thermometer_temperature", "state": "18.0"},
            {"entity_id": "cover.roof_window", "state": "open"},
        ]}
        out = watchdog.compact_for_prompt(snap, {"rates": {"climate.bath_thermostat:heating": 0.4}})
        self.assertEqual(out["rooms"], [{
            "room": "bath", "mode": "heating", "now": 18.0, "target": 23.0, "d10m": -0.1, "d30m": -0.3,
            "d60m": -1.2, "valve": "on", "valve_since": "x", "normal_30m": 0.4, "co2": "500", "co2_d30m": -40,
            "hum": "50"}])
        self.assertEqual([e["entity_id"] for e in out["entities"]], ["cover.roof_window"])

    def test_ai_requested_recheck(self):
        import subprocess as sp
        states = [{"entity_id": "cover.garage_door", "state": "closed", "attributes": {}}]
        answer = {"anomaly": False, "severity": "none", "dedup_key": "", "title": "", "summary": "", "entities": [],
                  "suggested_action": "", "recheck_minutes": 20, "watch_note": "bath cooling; window open?"}
        prompts = []

        def fake_run(cmd, **kw):
            prompts.append(cmd[cmd.index("-p") + 1])
            return sp.CompletedProcess(cmd, 0, json.dumps({"structured_output": answer}), "")

        old = (watchdog.fetch_states, watchdog.subprocess.run, watchdog.WATCHDOG_CWD)
        tmp = tempfile.TemporaryDirectory()
        watchdog.fetch_states, watchdog.subprocess.run, watchdog.WATCHDOG_CWD = (lambda *a, **k: states), fake_run, Path(tmp.name)
        gate_state = {}
        common = dict(model="haiku", last_seen={}, dry_run=True, config=watchdog.DEFAULT_WATCHDOG_CONFIG,
                      profile="claude_code", gate_state=gate_state, full_check_minutes=0)
        try:
            out = watchdog.run_once(history=watchdog.deque(maxlen=8), prev_states={}, last_ai_check_ts=time.time(),
                                    force_ai=True, **common)
            self.assertTrue(out["ai_called"])
            self.assertEqual(gate_state["recheck"]["note"], "bath cooling; window open?")
            out = watchdog.run_once(history=watchdog.deque(maxlen=8), prev_states={"cover.garage_door": "closed"},
                                    last_ai_check_ts=time.time(), **common)
            self.assertFalse(out["ai_called"])  # quiet and not due yet
            gate_state["recheck"]["at"] = 0
            out = watchdog.run_once(history=watchdog.deque(maxlen=8), prev_states={"cover.garage_door": "closed"},
                                    last_ai_check_ts=time.time(), **common)
            self.assertTrue(out["ai_called"])
            self.assertIn("ai_recheck:bath cooling; window open?", out["pre_gate_reasons"])
            self.assertIn("Your Note From The Previous Check", prompts[-1])
        finally:
            watchdog.fetch_states, watchdog.subprocess.run, watchdog.WATCHDOG_CWD = old
            tmp.cleanup()

    def test_watchdog_state_roundtrip_and_age(self):
        from collections import deque
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "state.json"
            hist = deque([(1000.0, {"climate.a": 20.0}), (3000.0, {"climate.a": 19.0})], maxlen=6)
            watchdog.save_watchdog_state(path, hist, {"k": 1.0}, {"cover.x": "closed"}, {"latches": {"a": True}}, 2500.0)
            data = watchdog.load_watchdog_state(path, now=1000.0 + 71 * 60)
            self.assertEqual(data["history"], [(3000.0, {"climate.a": 19.0})])  # the 71-min-old sample is dropped
            self.assertEqual(data["gate_state"], {"latches": {"a": True}})
            self.assertEqual(watchdog.load_watchdog_state(Path(td) / "missing.json"), {})

    def test_latches_rearmed_when_ai_fails(self):
        import subprocess as sp
        states = [{"entity_id": "binary_sensor.kitchen_leak", "state": "on", "attributes": {}}]
        old_fetch, old_run, old_cwd = watchdog.fetch_states, watchdog.subprocess.run, watchdog.WATCHDOG_CWD
        tmp = tempfile.TemporaryDirectory()
        watchdog.WATCHDOG_CWD = Path(tmp.name)
        watchdog.fetch_states = lambda *a, **k: states
        watchdog.subprocess.run = lambda *a, **k: sp.CompletedProcess(a, 3, "", "quota reached")
        gate_state = {}
        try:
            for _ in range(2):
                with self.assertRaises(RuntimeError):
                    watchdog.run_once(model="m", history=watchdog.deque(maxlen=6), last_seen={}, dry_run=True,
                                      prev_states={}, last_ai_check_ts=0, config=watchdog.DEFAULT_WATCHDOG_CONFIG,
                                      profile="claude_code", gate_state=gate_state)
                self.assertEqual(gate_state.get("latches"), {})  # not consumed: the next cycle fires again
        finally:
            watchdog.fetch_states, watchdog.subprocess.run, watchdog.WATCHDOG_CWD = old_fetch, old_run, old_cwd
            tmp.cleanup()

    def test_should_escalate_severity_upgrade(self):
        last_seen, last_sev = {}, {}
        warn = {"anomaly": True, "severity": "warning", "dedup_key": "high_co2:bedroom"}
        crit = dict(warn, severity="critical")
        self.assertTrue(watchdog.should_escalate(warn, last_seen, now=0, last_severity=last_sev))
        self.assertFalse(watchdog.should_escalate(warn, last_seen, now=600, last_severity=last_sev))
        self.assertTrue(watchdog.should_escalate(crit, last_seen, now=900, last_severity=last_sev))
        self.assertFalse(watchdog.should_escalate(warn, last_seen, now=1200, last_severity=last_sev))
        info = {"anomaly": True, "severity": "info", "dedup_key": "x"}
        self.assertTrue(watchdog.should_escalate(info, last_seen, now=0, last_severity=last_sev, cooldown_info_seconds=10800))
        self.assertFalse(watchdog.should_escalate(info, last_seen, now=4000, last_severity=last_sev, cooldown_info_seconds=10800))


class TestRunner(unittest.TestCase):
    TZ = runner.get_tz("UTC")

    def test_cron_match(self):
        from datetime import datetime as dt
        t = dt(2026, 12, 14, 18, 15, tzinfo=self.TZ)  # Monday
        self.assertTrue(runner.cron_match("15 18 * * *", t))
        self.assertFalse(runner.cron_match("15 6 * * *", t))
        self.assertTrue(runner.cron_match("15 2,8,10,12,14,16,18,20,22 * * *", t))
        self.assertTrue(runner.cron_match("*/15 18-22 * * *", t))
        self.assertTrue(runner.cron_match("15 18 * * 1-5", t))
        self.assertFalse(runner.cron_match("15 18 * * 0,6", t))
        self.assertTrue(runner.cron_match("15 18 * * 7", dt(2026, 12, 13, 18, 15, tzinfo=self.TZ)))  # Sunday

    def _facts(self, **over):
        hours = {f"2026-12-14T{h:02d}": {"t": 5.0, "p": 0.0, "pp": 5.0, "g": 10.0, "w": 5.0, "s": 0.0, "c": "cloudy"} for h in range(10, 20)}
        facts = {
            "forecast": hours,
            "obs": {"temp": 5.5, "gust": 5.0, "rain_rate": 0.0, "dev": 0.5},
            "solar": {"sensor.solar_forecast_tomorrow": {"date": "2026-12-14", "v": 10.0}},
            "solar_covered": "off",
            "plan_created": "2026-12-14T08:00+01:00",
            "tariffs": {"2026-12-14": 92, "2026-12-15": 0},
        }
        facts.update(over)
        return json.loads(json.dumps(facts))

    PC = {"plan_entity": "sensor.energy_plan", "max_plan_age_hours": 20}

    def _diff(self, base, cur, rules=runner.ALL_RULES):
        from datetime import datetime as dt, timezone as tzm
        now = dt(2026, 12, 14, 11, 30, tzinfo=tzm.utc)
        return runner.diff_facts(base, cur, self.PC, now, rules)

    def test_precheck_quiet_when_nothing_changed(self):
        self.assertEqual(self._diff(self._facts(), self._facts()), [])

    def test_precheck_temperature_one_degree(self):
        cur = self._facts()
        cur["forecast"]["2026-12-14T15"]["t"] = 5.9
        self.assertEqual(self._diff(self._facts(), cur), [])
        cur["forecast"]["2026-12-14T15"]["t"] = 6.0
        self.assertEqual(self._diff(self._facts(), cur), ["forecast_temp:2026-12-14T15Z 5.0->6.0C"])

    def test_precheck_sun_wind_rain(self):
        cur = self._facts()
        cur["forecast"]["2026-12-14T13"]["s"] = 30.0
        cur["forecast"]["2026-12-14T16"]["g"] = 35.0
        cur["forecast"]["2026-12-14T17"]["p"] = 1.2
        reasons = self._diff(self._facts(), cur)
        self.assertTrue(any(r.startswith("forecast_sun:") for r in reasons), reasons)
        self.assertTrue(any(r.startswith("forecast_gusts:2026-12-14T16Z") for r in reasons), reasons)
        self.assertTrue(any(r.startswith("rain_now_expected:2026-12-14T17Z") for r in reasons), reasons)
        # Past hours are ignored
        cur = self._facts()
        cur["forecast"]["2026-12-14T10"]["t"] = 9.0
        self.assertEqual(self._diff(self._facts(), cur), [])

    def test_precheck_observed_uses_deviation_change(self):
        cur = self._facts()
        cur["obs"]["temp"] = 6.4  # forecast 5.0: deviation 1.4 vs 0.5 at baseline -> 0.9, below 1.0
        self.assertEqual(self._diff(self._facts(), cur), [])
        cur["obs"]["temp"] = 6.6
        self.assertTrue(self._diff(self._facts(), cur)[0].startswith("observed_temp:"))
        cur = self._facts()
        cur["obs"]["rain_rate"] = 0.4
        cur["obs"]["gust"] = 40.0
        reasons = self._diff(self._facts(), cur)
        self.assertIn("observed_rain:0.4mm/h", reasons)
        self.assertIn("observed_gust:40km/h", reasons)

    def test_precheck_solar_tariffs_plan_age_and_rule_subset(self):
        cur = self._facts()
        cur["solar"]["sensor.solar_forecast_tomorrow"]["v"] = 12.5
        cur["tariffs"]["2026-12-15"] = 96
        cur["plan_created"] = "2026-12-13T12:00+01:00"
        reasons = self._diff(self._facts(), cur)
        self.assertIn("solar_forecast:sensor.solar_forecast_tomorrow 10.0->12.5kWh", reasons)
        self.assertIn("tariffs_published:2026-12-15", reasons)
        self.assertTrue(any(r.startswith("plan_old:") for r in reasons))
        self.assertEqual(self._diff(self._facts(), cur, rules=["tariffs"]), ["tariffs_published:2026-12-15"])
        self.assertEqual(self._diff(None, self._facts(), rules=["tariffs"]), ["no_baseline"])
        self.assertEqual(self._diff(None, self._facts(), rules=["tariffs_missing"]), ["tariffs_missing:2026-12-15"])
        self.assertEqual(self._diff(None, cur, rules=["tariffs_missing"]), [])

    def test_collect_facts_with_fakes(self):
        from datetime import datetime as dt, timezone as tzm
        now = dt(2026, 12, 14, 11, 30, tzinfo=tzm.utc)
        fc = [{"datetime": f"2026-12-14T{h:02d}:00:00+00:00", "temperature": 5.0 + h / 10, "precipitation": 0.0,
               "precipitation_probability": 3.0, "wind_gust_speed": 9.0, "wind_speed": 4.0, "sunshine": 10, "condition": "cloudy"}
              for h in range(8, 24)]
        states = {"sensor.out": {"state": "6.5"}, "sensor.energy_plan": {"state": "2026-12-14T08:00+01:00"},
                  "weather.x": {"state": "cloudy", "attributes": {"attribution": "Source: Example"}}}
        pc = {"weather_entity": "weather.x", "outdoor_temp_entity": "sensor.out", "plan_entity": "sensor.energy_plan",
              "tariff_sources": [{"name": "a", "url": "u"}, {"name": "b", "url": "u"}], "horizon_hours": 6}
        facts = runner.collect_facts(pc, now, self.TZ, states_fn=lambda: states, forecast_fn=lambda e: fc,
                                     tariff_fn=lambda src, d, tz: 96 if src["name"] == "a" else (96 if d.day == 14 else 0))
        self.assertEqual(sorted(facts["forecast"])[0], "2026-12-14T11")
        self.assertEqual(sorted(facts["forecast"])[-1], "2026-12-14T17")
        self.assertEqual(facts["obs"]["dev"], round(6.5 - 6.1, 2))
        self.assertEqual(facts["tariffs"], {"2026-12-14": 96, "2026-12-15": 0})
        self.assertEqual(facts["weather_source"], "weather.x (Source: Example)")

    def test_script_job_runs_without_ai_and_records_activity(self):
        import subprocess as sp
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            old_ws, old_act = runner.WORKSPACE_DIR, runner.activity.ACTIVITY_PATH
            runner.WORKSPACE_DIR = Path(tmp)
            runner.activity.ACTIVITY_PATH = Path(tmp) / "activity.jsonl"
            try:
                ok, out = runner.run_script_job({"name": "collect", "command": "pwd; echo saved 24 rows"}, 30)
                self.assertTrue(ok)
                self.assertEqual(Path(out.splitlines()[0]).resolve(), Path(tmp).resolve())
                rows = [json.loads(l) for l in (Path(tmp) / "activity.jsonl").read_text().splitlines()]
                self.assertEqual(rows[-1]["kind"], "script")
                self.assertEqual(rows[-1]["headline"], "Script collect: saved 24 rows")
                # successful runs can stay out of the Activity log; failures are always recorded
                ok, _ = runner.run_script_job({"name": "quiet", "command": ["true"], "record": "failures"}, 30)
                self.assertTrue(ok)
                ok, _ = runner.run_script_job({"name": "quiet", "command": ["false"], "record": "failures"}, 30)
                self.assertFalse(ok)
                ok, out = runner.run_script_job({"name": "slow", "command": "sleep 5"}, 1)
                self.assertFalse(ok)
                self.assertIn("timed out", out)
                rows = [json.loads(l) for l in (Path(tmp) / "activity.jsonl").read_text().splitlines()]
                self.assertEqual([r["headline"].split(":")[0] for r in rows],
                                 ["Script collect", "Script quiet failed", "Script slow failed"])
                # run_job dispatches command jobs to the script runner, never to the AI
                r = runner.Runner(dry_run=False)
                called = []
                orig = runner.run_agent
                runner.run_agent = lambda *a, **k: called.append(a) or (True, {})
                try:
                    r.run_job({"job": {"name": "x", "command": ["true"]}, "attempts": 0}, {}, {}, 0.0, self.TZ)
                finally:
                    runner.run_agent = orig
                self.assertEqual(called, [])
            finally:
                runner.WORKSPACE_DIR, runner.activity.ACTIVITY_PATH = old_ws, old_act

    def test_tariff_sources_switch_by_date(self):
        from datetime import datetime as dt, timezone as tzm
        # an old feed ends on Dec 31, its replacement starts Jan 1; each day uses only the feed valid then
        pc = {"tariff_sources": [{"name": "old", "url": "u", "valid_until": "2026-12-31"},
                                 {"name": "new", "url": "u", "valid_from": "2027-01-01"},
                                 {"name": "fees", "url": "u"}]}
        asked = []

        def fake(src, d, tz):
            asked.append((src["name"], d.isoformat()))
            return 96 if (src["name"] == "new") == (d.year == 2027) or src["name"] == "fees" else 0

        facts = runner.collect_facts(pc, dt(2026, 12, 31, 17, 0, tzinfo=tzm.utc), self.TZ,
                                     states_fn=lambda: {}, forecast_fn=lambda e: [], tariff_fn=fake)
        self.assertEqual(facts["tariffs"], {"2026-12-31": 96, "2027-01-01": 96})
        self.assertNotIn(("new", "2026-12-31"), asked)
        self.assertNotIn(("old", "2027-01-01"), asked)
        self.assertTrue(runner.source_valid_on({"valid_from": "bad"}, dt(2027, 1, 1).date()))
        # a day no source covers counts as unpublished
        only_old = {"tariff_sources": [{"name": "old", "url": "u", "valid_until": "2026-12-31"}]}
        facts = runner.collect_facts(only_old, dt(2026, 12, 31, 17, 0, tzinfo=tzm.utc), self.TZ,
                                     states_fn=lambda: {}, forecast_fn=lambda e: [], tariff_fn=lambda s, d, tz: 96)
        self.assertEqual(facts["tariffs"]["2027-01-01"], 0)

    def test_tariff_day_downloaded_once_and_flat_rejected(self):
        import io
        import tempfile
        from datetime import date as d, datetime as dt, timezone as tzm
        calls = []
        payload = {}

        class Resp(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def fake_urlopen(req, timeout=0):
            calls.append(req.full_url)
            return Resp(json.dumps(payload["body"]).encode())

        def day_prices(values):
            return {"publication": "p", "prices": [{"start": f"t{i}", "price": [{"unit": "kWh", "value": v}]}
                                                   for i, v in enumerate(values)]}

        old_open, old_dir = runner.urllib.request.urlopen, runner.TARIFF_DIR
        with tempfile.TemporaryDirectory() as tmp:
            runner.urllib.request.urlopen = fake_urlopen
            runner.TARIFF_DIR = Path(tmp)
            try:
                src = {"name": "day ahead", "url": "https://t.example/?d={date}", "list_key": "prices",
                       "reject_flat": True, "_min_entries": 4}
                day = d(2026, 12, 16)
                # not published yet: nothing cached, asked again next time
                payload["body"] = {"prices": []}
                self.assertEqual(runner.fetch_tariff_entries(src, day, self.TZ), 0)
                # a flat placeholder day counts as not published and is not cached
                payload["body"] = day_prices([0.2] * 4)
                self.assertEqual(runner.fetch_tariff_entries(src, day, self.TZ), 0)
                self.assertFalse(runner.tariff_cache_path(src, day).exists())
                self.assertTrue((Path(tmp) / "2026-12-16" / "day_ahead.flat.json").exists())
                # real prices: cached, and never downloaded again
                payload["body"] = day_prices([0.1, 0.3, 0.2, 0.15])
                self.assertEqual(runner.fetch_tariff_entries(src, day, self.TZ), 4)
                n = len(calls)
                payload["body"] = {"prices": []}
                self.assertEqual(runner.fetch_tariff_entries(src, day, self.TZ), 4)
                self.assertEqual(len(calls), n)
                cached = json.loads(runner.tariff_cache_path(src, day).read_text())
                self.assertTrue(cached["complete"])
                self.assertEqual(cached["meta"], {"publication": "p"})
                self.assertEqual(len(cached["entries"]), 4)
                # a flat feed without reject_flat (e.g. a fixed fee) is legit and cached
                fee = {"name": "fee", "url": "https://t.example/?d={date}", "list_key": "prices", "_min_entries": 4}
                payload["body"] = day_prices([0.002] * 4)
                self.assertEqual(runner.fetch_tariff_entries(fee, day, self.TZ), 4)
                # the AI is pointed at the downloaded files; config passes tariff_min_entries through
                note = runner.tariff_cache_note({"tariff_sources": [src, fee]},
                                                dt(2026, 12, 15, 19, 0, tzinfo=tzm.utc).timestamp(), self.TZ)
                self.assertIn("2026-12-16 day ahead:", note)
                self.assertIn("2026-12-16 fee:", note)
                self.assertIsNone(runner.tariff_cache_note({"tariff_sources": [src]},
                                                           dt(2026, 12, 20, 9, 0, tzinfo=tzm.utc).timestamp(), self.TZ))
                seen = []
                runner.collect_facts({"tariff_sources": [{"name": "a", "url": "u"}], "tariff_min_entries": 90},
                                     dt(2026, 12, 15, 9, 0, tzinfo=tzm.utc), self.TZ, states_fn=lambda: {},
                                     forecast_fn=lambda e: [], tariff_fn=lambda s, dd, tz: seen.append(s["_min_entries"]) or 0)
                self.assertEqual(seen, [90, 90])
            finally:
                runner.urllib.request.urlopen, runner.TARIFF_DIR = old_open, old_dir

    def test_fetch_tariff_entries_url_and_list_key(self):
        import io
        from datetime import date as d
        seen = {}

        class Resp(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def fake_urlopen(req, timeout=0):
            seen["url"] = req.full_url
            return Resp(json.dumps({"data": {"prices": [1, 2, 3]}}).encode())

        old = runner.urllib.request.urlopen
        runner.urllib.request.urlopen = fake_urlopen
        try:
            src = {"name": "x", "url": "https://tariffs.example/api?from={start}&to={end}&d={date}", "list_key": "data.prices"}
            self.assertEqual(runner.fetch_tariff_entries(src, d(2026, 12, 15), self.TZ), 3)
            self.assertEqual(
                seen["url"],
                "https://tariffs.example/api?from=2026-12-15T00%3A00%3A00%2B00%3A00&to=2026-12-16T00%3A00%3A00%2B00%3A00&d=2026-12-15",
            )
        finally:
            runner.urllib.request.urlopen = old

    def test_event_batching_quiet_hours_and_repeat_suppression(self):
        from datetime import datetime as dt
        ev_cfg = runner.DEFAULT_CONFIG["events"]
        day = dt(2026, 12, 14, 14, 0, tzinfo=self.TZ).timestamp()
        night = dt(2026, 12, 14, 23, 0, tzinfo=self.TZ).timestamp()
        warn = {"type": "watchdog_anomaly", "data": {"severity": "warning", "dedup_key": "high_co2:bedroom"}}
        crit = {"type": "watchdog_anomaly", "data": {"severity": "critical", "dedup_key": "high_co2:bedroom"}}
        info = {"type": "watchdog_anomaly", "data": {"severity": "info", "dedup_key": "open_window:office"}}
        state = {}
        runner.intake_events([warn], state, ev_cfg, day, self.TZ)
        self.assertEqual(state["pending"][0]["due"], day + 600)
        runner.intake_events([warn], state, ev_cfg, day + 60, self.TZ)  # same key pending: merged
        self.assertEqual(len(state["pending"]), 1)
        runner.intake_events([crit], state, ev_cfg, day + 120, self.TZ)  # worse: upgraded, due sooner
        self.assertEqual(state["pending"][0]["kind"], "critical")
        self.assertEqual(state["pending"][0]["due"], day + 150)
        state = {"handled_alerts": {"high_co2:bedroom": {"ts": day, "sev": "warning"}}}
        runner.intake_events([warn], state, ev_cfg, day + 3600, self.TZ)  # handled 1 h ago: dropped
        self.assertEqual(state.get("pending"), [])
        runner.intake_events([crit], state, ev_cfg, day + 3600, self.TZ)  # but a worse one goes through
        self.assertEqual(len(state["pending"]), 1)
        state = {}
        runner.intake_events([info, {"type": "state_changed", "entity_id": "x"}], state, ev_cfg, night, self.TZ)
        morning = dt(2026, 12, 15, 6, 30, tzinfo=self.TZ).timestamp()
        self.assertEqual(state["pending"][0]["due"], morning)  # info held until quiet hours end
        self.assertEqual(state["pending"][1]["due"], night + 300)

    def test_followups(self):
        with tempfile.TemporaryDirectory() as td:
            old = runner.STATE_DIR
            runner.STATE_DIR = Path(td)
            try:
                self.assertEqual(runner.parse_delay("15m"), 900)
                self.assertEqual(runner.parse_delay("2h"), 7200)
                self.assertEqual(runner.parse_delay("30"), 1800)
                with self.assertRaises(ValueError):
                    runner.add_followup("25h", "x", now_ts=0)
                runner.add_followup("15m", "Close the roof window if still open.", now_ts=1000)
                runner.add_followup("1h", "Later check.", now_ts=1000)
                state = {}
                self.assertEqual(runner.due_followups(state, 1000 + 899), [])
                due = runner.due_followups(state, 1000 + 900)
                self.assertEqual([d["prompt"] for d in due], ["Close the roof window if still open."])
                self.assertEqual(runner.due_followups(state, 1000 + 901), [])  # not twice
                self.assertEqual(len(runner.due_followups(state, 1000 + 3600)), 1)
                self.assertFalse((Path(td) / runner.FOLLOWUPS_NAME).exists())  # emptied
            finally:
                runner.STATE_DIR = old

    def test_resolve_model(self):
        opts = {"model": "gemini-pro-orchestrator-neon", "watchdog_model": "gemini-4-hydrogen-low"}
        self.assertEqual(runner.resolve_model("plan", "claude_code", opts), "sonnet")
        self.assertEqual(runner.resolve_model("light", "claude_code", opts), "haiku")
        self.assertEqual(runner.resolve_model("opus", "claude_code", opts), "opus")
        self.assertEqual(runner.resolve_model("plan", "antigravity", opts), "gemini-pro-orchestrator-neon")
        self.assertEqual(runner.resolve_model("light", "antigravity", opts), "gemini-4-hydrogen-low")

    def test_runner_oneshot_ignores_interactive_user_settings(self):
        cmd = runner.build_agent_command("claude_code", "PROMPT", "sonnet", 600)
        # user settings (where the interactive session keeps its ask rules) are not loaded
        self.assertEqual(cmd[cmd.index("--setting-sources") + 1], "project,local")
        settings_path = Path(cmd[cmd.index("--settings") + 1])
        self.assertEqual(settings_path.name, "oneshot-settings.json")
        shipped = SCRIPTS_DIR / "oneshot-settings.json"
        perms = json.loads(shipped.read_text(encoding="utf-8"))["permissions"]
        self.assertIn("Bash", perms["allow"])
        self.assertNotIn("ask", perms)
        self.assertNotIn("--setting-sources", runner.build_agent_command("antigravity", "PROMPT", None, 600))

    def test_runner_step_runs_jobs_and_events(self):
        from datetime import datetime as dt
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            jobs = {"timezone": "UTC", "jobs": [{"name": "evening", "cron": "15 18 * * *", "prompt": "Plan.", "model": "plan"}],
                    "events": {"batch_seconds": {"warning": 0}}}
            (tdp / "jobs.json").write_text(json.dumps(jobs))
            (tdp / "options.json").write_text(json.dumps({"agent_profile": "claude_code"}))
            queue = tdp / "queue.jsonl"
            queue.write_text("")
            calls = []

            def fake_run_agent(profile, prompt, model, timeout_s, label, **kw):
                calls.append((label, model, prompt))
                return True, {"result": "done"}

            patches = {"JOBS_PATH": tdp / "jobs.json", "OPTIONS_FILE": tdp / "options.json",
                       "EVENT_QUEUE_PATH": queue, "STATE_DIR": tdp / "runner", "run_agent": fake_run_agent}
            old = {k: getattr(runner, k) for k in patches}
            try:
                for k, v in patches.items():
                    setattr(runner, k, v)
                r = runner.Runner()
                t = dt(2026, 12, 14, 18, 15, 5, tzinfo=self.TZ).timestamp()
                r.step(t)  # cron due -> job runs
                self.assertEqual(calls[0][0], "job evening")
                self.assertEqual(calls[0][1], "sonnet")
                self.assertIn("one-shot run", calls[0][2])
                r.step(t + 15)  # same minute: not again
                self.assertEqual(len(calls), 1)
                with queue.open("a") as fh:
                    fh.write(json.dumps({"type": "watchdog_anomaly", "data": {"severity": "warning", "dedup_key": "k"}}) + "\n")
                r.step(t + 30)
                self.assertEqual(calls[1][0], "events warning")
                self.assertIn("Events (JSON)", calls[1][2])
                self.assertIn("k", r.state["handled_alerts"])
                self.assertEqual(r.state["pending"], [])
            finally:
                for k, v in old.items():
                    setattr(runner, k, v)


class TestActivityAndPanel(unittest.TestCase):
    def test_parse_stream_and_actions(self):
        lines = [
            {"type": "system", "subtype": "init"},
            {"type": "assistant", "message": {"content": [{"type": "thinking", "thinking": "window?"},
                {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "ha-api get climate.x"}}]}},
            {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "t1", "content": "19.0"}]}},
            {"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "t2", "name": "Bash",
                "input": {"command": "ha-api notify --title W --message 'close window'"}}]}},
            {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "t2",
                "content": [{"type": "text", "text": "[]"}]}]}},
            {"type": "assistant", "message": {"content": [{"type": "text", "text": "Notified. Done."}]}},
            {"type": "result", "subtype": "success", "result": "Notified. Done.", "num_turns": 3, "total_cost_usd": 0.01},
        ]
        env, steps = runner.parse_stream("\n".join(json.dumps(l) for l in lines))
        self.assertEqual(env["num_turns"], 3)
        self.assertEqual([s["type"] for s in steps], ["thinking", "tool_use", "tool_result", "tool_use", "tool_result", "text"])
        actions = runner.extract_actions(steps)
        self.assertEqual(len(actions), 1)
        self.assertIn("ha-api notify", actions[0]["command"])
        self.assertEqual(actions[0]["result"], "[]")
        self.assertFalse(actions[0]["error"])
        env, steps = runner.parse_stream(json.dumps({"result": "plain json", "is_error": False}))
        self.assertEqual((env["result"], steps), ("plain json", []))

    def test_activity_record_read_and_paging(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "a.jsonl"
            for i in range(5):
                activity.record("watchdog", "check", f"entry {i}", path=path, n=i, big="x" * 30000)
                time.sleep(0.11)
            items = activity.read(limit=2, path=path)
            self.assertEqual([e["n"] for e in items], [4, 3])
            self.assertTrue(items[0]["big"].endswith("(truncated)"))
            older = activity.read(limit=10, before=items[-1]["epoch"], path=path)
            self.assertEqual([e["n"] for e in older], [2, 1, 0])
            activity.record("watchdog", "check", "x", path=Path("/proc/nope/a.jsonl"))  # never raises


class TestPanel(AioHTTPTestCase):
    async def get_application(self):
        self.tmp = tempfile.TemporaryDirectory()
        tmp = Path(self.tmp.name)
        upstream = web.Application()

        async def page(request):
            return web.Response(text="ttyd page " + request.path_qs, content_type="text/html")

        async def ws(request):
            sock = web.WebSocketResponse(protocols=("tty",))
            await sock.prepare(request)
            async for msg in sock:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    await sock.send_str("echo:" + msg.data)
                elif msg.type == aiohttp.WSMsgType.BINARY:
                    await sock.send_bytes(b"echo:" + msg.data)
            return sock

        upstream.router.add_get("/terminal/ws", ws)
        upstream.router.add_get("/terminal/{tail:.*}", page)
        self.up_runner = web.AppRunner(upstream)
        await self.up_runner.setup()
        site = web.TCPSite(self.up_runner, "127.0.0.1", 0)
        await site.start()
        panel.TTYD_PORT = site._server.sockets[0].getsockname()[1]
        panel.RUNS_DIR = tmp / "runs"
        panel.RUNS_DIR.mkdir()
        (panel.RUNS_DIR / "20261214-101525_job_weather_check.json").write_text('{"prompt": "p"}')
        self.saved = (activity.ACTIVITY_PATH, panel.TTYD_PORT, panel.RUNS_DIR)
        activity.ACTIVITY_PATH = tmp / "activity.jsonl"
        activity.record("runner", "job", "Job weather_check: ok")
        return panel.build_app()

    async def asyncTearDown(self):
        await super().asyncTearDown()
        await self.up_runner.cleanup()
        activity.ACTIVITY_PATH, panel.TTYD_PORT, panel.RUNS_DIR = self.saved
        self.tmp.cleanup()

    async def test_page_api_and_terminal_proxy(self):
        resp = await self.client.get("/")
        self.assertEqual(resp.status, 200)
        self.assertIn("Activity", await resp.text())
        items = await (await self.client.get("/api/activity")).json()
        self.assertEqual(items[0]["headline"], "Job weather_check: ok")
        resp = await self.client.get("/api/run/20261214-101525_job_weather_check.json")
        self.assertEqual((await resp.json())["prompt"], "p")
        self.assertEqual((await self.client.get("/api/run/..%2Fstate.json")).status, 400)
        with unittest.mock.patch.object(chatlog, "LOG_DIR", Path(self.saved[2]).parent / "no-such-dir"):
            resp = await self.client.get("/api/chat", headers={"X-Remote-User-Id": "alice"})
            self.assertEqual(await resp.json(), {"items": [], "oldest": None, "more": False})
        self.assertEqual((await self.client.get("/api/chat?before=x")).status, 400)
        self.assertEqual((await self.client.get("/api/run/20261214-101525_missing.json")).status, 404)
        resp = await self.client.get("/terminal/token?x=1")
        self.assertEqual(await resp.text(), "ttyd page /terminal/token?x=1")
        resp = await self.client.get("/terminal", allow_redirects=False)
        self.assertEqual(resp.status, 302)
        async with self.client.ws_connect("/terminal/ws", protocols=("tty",)) as sock:
            self.assertEqual(sock.protocol, "tty")
            await sock.send_bytes(b"0hello")
            msg = await sock.receive(timeout=5)
            self.assertEqual(msg.data, b"echo:0hello")
            await sock.send_str("{}")
            msg = await sock.receive(timeout=5)
            self.assertEqual(msg.data, "echo:{}")


import notify  # noqa: E402


class TestFortKnoxBridgeAndNotify(unittest.TestCase):
    def test_internal_events_allowed_in_restricted_write(self) -> None:
        opts = {"mode": "restricted_write", "allowed_events": []}
        self.assertTrue(ha_bridge.is_event_allowed("chairunner_chat_response", opts)[0])
        self.assertTrue(ha_bridge.is_event_allowed("chairunner_notify", opts)[0])
        self.assertFalse(ha_bridge.is_event_allowed("custom_random_event", opts)[0])

    def test_device_register_upsert_and_chat_queue(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            opts_path = tmp_path / "options.json"
            queue_path = tmp_path / "queue.jsonl"
            push_path = tmp_path / "push_devices.json"
            opts_path.write_text("{}", encoding="utf-8")
            store = ha_bridge.OptionsStore(opts_path)
            proc = ha_bridge.EventProcessor(queue_path, store, push_devices_path=push_path)

            res = proc.process_event(
                {
                    "event_type": "chairunner_device_register",
                    "data": {"device_id": "phone-1", "fcm_token": "tok-abc", "name": "Pixel"},
                }
            )
            self.assertIsNone(res)
            res2 = proc.process_event(
                {
                    "event_type": "chairunner_device_register",
                    "data": {"device_id": "phone-1", "fcm_token": "tok-xyz", "name": "Pixel"},
                }
            )
            self.assertIsNone(res2)
            saved = json.loads(push_path.read_text(encoding="utf-8"))
            self.assertEqual(len(saved["devices"]), 1)
            self.assertEqual(saved["devices"][0]["fcm_token"], "tok-xyz")

            chat = proc.process_event(
                {
                    "event_type": "chairunner_chat_request",
                    "data": {"request_id": "req-1", "text": "Check CO2"},
                }
            )
            self.assertIsNotNone(chat)
            self.assertEqual(chat["type"], "chairunner_chat_request")
            self.assertTrue(chat["immediate"])

    def test_notify_jwt_and_fcm_payload(self) -> None:
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.primitives.asymmetric import rsa

        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        pem = key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        ).decode("ascii")
        sa = {"client_email": "fcm@test.iam.gserviceaccount.com", "private_key": pem, "project_id": "test-proj"}
        jwt_tok = notify.build_google_jwt(sa, now_ts=1700000000)
        self.assertEqual(len(jwt_tok.split(".")), 3)

        payload = notify.build_fcm_payload(
            token="fcm-tok-1",
            notification_id="nid-1",
            title="Office CO2",
            body="1420 ppm — open roof window?",
            room_id="office",
            entity_id="sensor.office_thermometer_carbon_dioxide",
            priority="high",
            ts="2026-12-16T18:00:00+00:00",
        )
        self.assertEqual(payload["message"]["token"], "fcm-tok-1")
        self.assertEqual(payload["message"]["data"]["room_id"], "office")
        self.assertEqual(payload["message"]["android"]["priority"], "HIGH")

    def test_bridge_event_urls_use_ha_prefix(self) -> None:
        captured_urls: list[str] = []

        class _FakeResp:
            status = 200

            def __enter__(self) -> "_FakeResp":
                return self

            def __exit__(self, *args: object) -> None:
                return None

        def _fake_urlopen(req, timeout=10):
            captured_urls.append(req.full_url)
            return _FakeResp()

        with unittest.mock.patch.object(notify.urllib.request, "urlopen", side_effect=_fake_urlopen):
            ok, detail = notify.send_local_ws({"title": "t", "body": "b"}, bridge_url="http://127.0.0.1:8765")
            self.assertTrue(ok, detail)

        with unittest.mock.patch.object(runner.urllib.request, "urlopen", side_effect=_fake_urlopen):
            self.assertTrue(runner.post_chat_response("r1", "hello", bridge_url="http://127.0.0.1:8765"))

        self.assertEqual(
            captured_urls,
            [
                "http://127.0.0.1:8765/ha/events/chairunner_notify",
                "http://127.0.0.1:8765/ha/events/chairunner_chat_response",
            ],
        )

    def test_chat_prompt_and_kind(self) -> None:
        self.assertEqual(runner.event_kind({"type": "chairunner_chat_request"}), "chairunner_chat_request")
        tz = runner.get_tz("Europe/Zurich")
        p = runner.build_chat_prompt(
            {"text": "Why was heating on?", "room_context": "office"},
            [{"user": "Hi", "reply": "Hello"}],
            1700000000.0,
            tz,
        )
        self.assertIn("Selected 3D room context: office", p)
        self.assertIn("Why was heating on?", p)
        self.assertNotIn("replying to", p)
        p = runner.build_chat_prompt(
            {"text": "Why?", "quote_text": "Loop stuck " + "x" * 5000, "quote_source": "notification you sent"},
            [], 1700000000.0, tz,
        )
        self.assertIn("replying to this notification you sent", p)
        self.assertIn("Loop stuck", p)
        self.assertLess(len(p), 1500 + 6000)
        self.assertNotIn("x" * 1501, p)

    def test_chat_request_carries_the_ha_user(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            opts = Path(tmp) / "options.json"
            opts.write_text("{}", encoding="utf-8")
            proc = ha_bridge.EventProcessor(Path(tmp) / "q.jsonl", ha_bridge.OptionsStore(opts))
            got = proc.process_event({
                "event_type": "chairunner_chat_request",
                "context": {"user_id": "alice"},
                "data": {"request_id": "r", "text": "hi", "user_id": "mallory"},
            })
            self.assertEqual(got["user_id"], "alice")


import chatlog  # noqa: E402


class TestChatLog(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)
        self.addCleanup(self._tmp.cleanup)

    def add(self, rid: str, user_id: str, ts: float, reply: str = "ok", status: str = "ok") -> None:
        chatlog.add_exchange(request_id=rid, user_id=user_id, user=f"q {rid}", reply=reply, status=status,
                             ts=ts, log_dir=self.dir)

    def test_users_see_only_their_own_exchanges(self) -> None:
        # an entry from before users were recorded stays visible
        (self.dir / chatlog.HISTORY_NAME).write_text(
            '{"ts": 1, "request_id": "old", "user": "q", "reply": "a"}\nnot json\n', encoding="utf-8")
        self.add("a1", "alice", 2)
        self.add("b1", "bob", 3)
        ids = [m["id"] for m in chatlog.page_after("alice", log_dir=self.dir)["items"]]
        self.assertEqual(ids, ["old", "resp_old", "a1", "resp_a1"])
        self.assertEqual([m["id"] for m in chatlog.page_before(None, log_dir=self.dir)["items"]], ["old", "resp_old"])
        self.assertEqual([t["request_id"] for t in chatlog.recent_exchanges("bob", log_dir=self.dir)], ["old", "b1"])

    def test_sync_pages_reach_the_end_without_gaps(self) -> None:
        for n in range(1, 41):
            self.add(f"r{n}", "alice", float(n), reply="y" * 900)
        self.add("huge", "alice", 41.0, reply="z" * 50000)
        self.add("last", "alice", 42.0)
        seen, after, pages = [], 0.0, 0
        while True:
            page = chatlog.page_after("alice", after, log_dir=self.dir)
            seen += [m["id"] for m in page["items"] if m["from_user"]]
            after, pages = page["cursor"], pages + 1
            if not page["more"]:
                break
        self.assertEqual(seen, [f"r{n}" for n in range(1, 41)] + ["huge", "last"])
        self.assertGreater(pages, 2)
        self.assertEqual(chatlog.page_after("alice", after, log_dir=self.dir)["items"], [])

    def test_scrolling_back_and_notifications(self) -> None:
        for n in range(1, 6):
            self.add(f"r{n}", "alice", float(n))
        chatlog.add_notification(notification_id="n1", title="Door", body="Unlocked", iso="2026-01-01T00:00:00+00:00",
                                 log_dir=self.dir)
        page = chatlog.page_before("alice", limit=2, log_dir=self.dir)
        self.assertEqual([m["id"] for m in page["items"]], ["r5", "resp_r5", "notif_n1"])
        self.assertEqual(page["items"][-1]["notification_title"], "Door")
        self.assertTrue(page["more"])
        page = chatlog.page_before("alice", before=page["oldest"], limit=10, log_dir=self.dir)
        self.assertEqual([m["id"] for m in page["items"] if m["from_user"]], ["r1", "r2", "r3", "r4"])
        self.assertFalse(page["more"])

    def test_failed_exchanges_are_logged_but_not_given_to_the_ai(self) -> None:
        self.add("good", "alice", 1)
        self.add("bad", "alice", 2, status="error")
        self.assertEqual([t["request_id"] for t in chatlog.recent_exchanges("alice", log_dir=self.dir)], ["good"])
        self.assertEqual(chatlog.page_after("alice", log_dir=self.dir)["items"][-1]["status"], "error")


import guestchat  # noqa: E402


class TestGuestChat(unittest.TestCase):
    USERS = [
        {"id": "alice", "name": "Alice", "is_active": True, "is_owner": True, "group_ids": []},
        {"id": "carl", "name": "Carl", "is_active": True, "group_ids": ["system-admin"]},
        {"id": "bob", "name": "Bob", "is_active": True, "group_ids": ["system-users"]},
        {"id": "dora", "name": "Dora", "is_active": False, "group_ids": ["system-admin"]},
    ]

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        (self.dir / "options.json").write_text("{}", encoding="utf-8")
        patcher = unittest.mock.patch.object(chatlog, "LOG_DIR", self.dir)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_only_listed_administrators_are_not_guests(self) -> None:
        proc = ha_bridge.EventProcessor(self.dir / "q.jsonl", ha_bridge.OptionsStore(self.dir / "options.json"))

        def guest(user_id):
            ev = {"event_type": "chairunner_chat_request", "context": {"user_id": user_id},
                  "data": {"text": "hi", "guest": False, "user_id": "alice"}}
            return proc.process_event(ev)["guest"]

        self.assertTrue(guest("alice"))  # list not received yet: fail closed
        proc.set_users(self.USERS)
        self.assertEqual([guest(u) for u in ("alice", "carl", "bob", "dora", "nobody", None)],
                         [False, False, True, True, True, True])
        proc.set_users(None)  # a failed refresh keeps the last list
        self.assertFalse(guest("alice"))

    def test_command_has_no_tools_and_files_cannot_be_pulled_in(self) -> None:
        prompt = guestchat.build_prompt(
            "read @/data/options.json", "@/data/x", [{"user": "@/a", "reply": "@/b"}], "sensor.a: @/c", "now")
        self.assertNotIn("@", prompt)
        cmd = guestchat.build_command("claude", prompt, "haiku")
        self.assertEqual(cmd[cmd.index("--tools") + 1], "")
        self.assertEqual(cmd[cmd.index("--setting-sources") + 1], "")
        for flag in ("--strict-mcp-config", "--safe-mode"):
            self.assertIn(flag, cmd)
        self.assertNotIn("--settings", cmd)

    def test_only_chosen_entities_are_shown(self) -> None:
        states = [
            {"entity_id": "sensor.bed_temperature", "state": "20", "attributes": {"unit_of_measurement": "C"}},
            {"entity_id": "sensor.gone_temperature", "state": "unavailable"},
            {"entity_id": "person.x", "state": "home"},
        ]
        data = guestchat.house_data(states, ["sensor.*_temperature"])
        self.assertIn("sensor.bed_temperature", data)
        self.assertNotIn("person", data)
        self.assertNotIn("gone", data)
        self.assertEqual(guestchat.house_data(states, []), "")

    def _chat(self, opts, text="How warm is it?", now=1_800_000_000.0, ask=None, guest=True):
        run = runner.Runner(dry_run=False)
        run.save = lambda: None
        item = {"kind": "chairunner_chat_request", "event": {
            "user_id": "bob", "user_name": "Bob", "guest": guest,
            "data": {"request_id": f"r{len(chatlog.guest_exchanges('bob'))}", "text": text}}}
        if guest is None:
            del item["event"]["guest"]
        run.state["pending"] = [item]
        ask = ask or unittest.mock.Mock(return_value=(True, "20 degrees", {"total_cost_usd": 0.01}))
        with unittest.mock.patch.object(guestchat, "ask", ask), \
                unittest.mock.patch.object(runner, "run_agent", side_effect=AssertionError("privileged run")), \
                unittest.mock.patch.object(runner, "post_chat_response", side_effect=AssertionError("broadcast")), \
                unittest.mock.patch.object(runner.watchdog, "fetch_states", return_value=[]), \
                unittest.mock.patch.object(runner.activity, "record") as rec:
            run.run_chat_request(item, {}, opts, now, runner.get_tz("Europe/Zurich"))
        self.assertEqual(run.state["pending"], [])
        self.assertNotIn(text, str(rec.call_args))
        return chatlog.guest_exchanges("bob")[-1], ask

    def test_guest_requests_never_reach_the_normal_ai(self) -> None:
        opts = {"agent_profile": "claude_code", "guest_chat": True, "guest_chat_daily_limit": 2}
        entry, _ = self._chat(opts)
        self.assertEqual((entry["reply"], entry["status"]), ("20 degrees", "ok"))
        self._chat(opts, guest=None)  # not marked: treated as guest
        self.assertEqual(chatlog.page_after("alice", log_dir=self.dir)["items"], [])
        self.assertEqual(chatlog.page_after("carl", log_dir=self.dir, guest=True)["items"], [])
        self.assertEqual(len(chatlog.page_after("bob", log_dir=self.dir, guest=True)["items"]), 4)

    def test_daily_limit_and_switch(self) -> None:
        now = time.time()
        opts = {"agent_profile": "claude_code", "guest_chat": True, "guest_chat_daily_limit": 1}
        self._chat(opts, now=now)
        entry, ask = self._chat(opts, now=now)
        self.assertEqual(entry["status"], "error")
        ask.assert_not_called()
        entry, _ = self._chat(opts, now=now + 2 * 86400)
        self.assertEqual(entry["status"], "ok")
        for bad in ({"agent_profile": "claude_code"}, {"agent_profile": "custom", "guest_chat": True}):
            entry, ask = self._chat(bad)
            self.assertEqual(entry["status"], "error")
            ask.assert_not_called()
        with unittest.mock.patch.object(guestchat, "_existing_bin", return_value="/usr/bin/claude"):
            entry, ask = self._chat({"agent_profile": "antigravity", "guest_chat": True})
            self.assertEqual(entry["status"], "ok")
            ask.assert_called_once()
        with unittest.mock.patch.object(guestchat, "_existing_bin", return_value=None):
            entry, ask = self._chat({"agent_profile": "antigravity", "guest_chat": True})
            self.assertEqual(entry["status"], "error")
            ask.assert_not_called()

    def test_a_result_with_tool_use_is_rejected(self) -> None:
        proc = subprocess.CompletedProcess([], 0, stdout="{}", stderr="")
        seen = {}

        def fake(cmd, **kw):
            seen.update(kw)
            return proc

        ok, reply, _ = guestchat.ask("claude", "p", None, lambda _o: ({"result": "x"}, [{"type": "tool_use"}]), fake)
        self.assertEqual((ok, reply), (False, ""))
        self.assertIn("guestchat-", seen["cwd"])
        ok, reply, _ = guestchat.ask("claude", "p", None, lambda _o: ({"result": "x"}, []), fake)
        self.assertEqual((ok, reply), (True, "x"))


class TestChatHistoryReply(unittest.IsolatedAsyncioTestCase):
    async def test_reply_uses_the_context_user(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            opts = Path(tmp) / "options.json"
            opts.write_text("{}", encoding="utf-8")
            app = ha_bridge.HABridgeApp(supervisor_token="t", ha_api_url="http://x", ha_ws_url="ws://x",
                                        options_path=opts, queue_path=Path(tmp) / "q.jsonl")
            app.event_processor.set_users(TestGuestChat.USERS)
            chatlog.add_exchange(request_id="a", user_id="alice", user="q", reply="r", ts=5.0, log_dir=Path(tmp))
            chatlog.add_exchange(request_id="b", user_id="bob", user="q", reply="r", ts=6.0, log_dir=Path(tmp))
            sent: list[tuple[str, dict]] = []

            async def fake(method, path, json_body=None, params=None):
                sent.append((path, json_body))
                return web.json_response({})

            with unittest.mock.patch.object(app, "_proxy_rest", side_effect=fake), \
                    unittest.mock.patch.object(chatlog, "LOG_DIR", Path(tmp)):
                await app.send_chat_history({"context": {"user_id": "alice"}, "data": {"request_id": "h1"}})
                await app.send_chat_history({"context": {}, "data": {"request_id": "h2"}})  # no user: no answer
            self.assertEqual(len(sent), 1)
            self.assertEqual(sent[0][0], "/events/chairunner_chat_history")
            self.assertEqual(sent[0][1]["request_id"], "h1")
            self.assertEqual([m["id"] for m in sent[0][1]["items"]], ["a", "resp_a"])
            with unittest.mock.patch.object(app, "_proxy_rest", side_effect=fake), \
                    unittest.mock.patch.object(chatlog, "LOG_DIR", Path(tmp)), \
                    unittest.mock.patch.object(ha_bridge, "GUEST_REPLY_DELAY", 0):
                await app.send_chat_history({"context": {"user_id": "bob"}, "data": {"request_id": "h3"}})
            self.assertEqual(sent[1][1]["items"], [])  # a guest gets the guest log only


class TestNotificationState(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.states: dict[str, dict] = {}
        self.local: list[tuple[str, dict]] = []

        def local_ws(payload, bridge_url="", event_type="chairunner_notify"):
            self.local.append((event_type, payload))
            return True, "HTTP 200"

        for target, name, value in (
            (chatlog, "LOG_DIR", self.dir),
            (notify, "send_local_ws", local_ws),
            (notify, "fetch_state", lambda e, bridge_url="": self.states.get(e)),
            (notify, "check_conditions", lambda raw, _orig=notify.check_conditions: _orig(raw, self.states.get)),
        ):
            patcher = unittest.mock.patch.object(target, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def co2(self, value) -> None:
        self.states["sensor.co2"] = {"state": str(value), "attributes": {"unit_of_measurement": "ppm"}}

    def send(self, *args: str) -> dict:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.code = notify.main([*args, "--no-fcm"] if "--title" in args else list(args))
        return json.loads(out.getvalue())

    def bridge(self) -> ha_bridge.HABridgeApp:
        opts = self.dir / "options.json"
        opts.write_text("{}", encoding="utf-8")
        app = ha_bridge.HABridgeApp(supervisor_token="t", ha_api_url="http://x", ha_ws_url="ws://x",
                                    options_path=opts, queue_path=self.dir / "q.jsonl")

        async def get_state(entity_id):
            return self.states.get(entity_id)

        app._get_state = get_state
        return app

    def shown(self) -> dict[str, str | None]:
        return {m["notification_title"]: m.get("notification_state") for m in chatlog.page_after("a")["items"]}

    def test_conditions(self) -> None:
        conds = resolve.parse("sensor.a < 1200 and climate.b[current_temperature] >= 19.5")
        self.assertEqual([resolve.text(c) for c in conds],
                         ["sensor.a < 1200", "climate.b[current_temperature] >= 19.5"])
        a, b = conds
        self.assertTrue(resolve.holds(a, {"state": "1199.9"}))
        self.assertFalse(resolve.holds(a, {"state": "1200"}))
        self.assertTrue(resolve.holds(b, {"state": "heat", "attributes": {"current_temperature": 19.5}}))
        for missing in (None, {"state": "unavailable"}, {"state": "unknown"}, {"state": "text"}):
            self.assertFalse(resolve.holds(a, missing))
        self.assertFalse(resolve.holds(resolve.parse("lock.x != unlocked")[0], {"state": "unavailable"}))
        self.assertTrue(resolve.holds(resolve.parse("lock.x == 'Locked'")[0], {"state": "locked"}))
        for bad in ("co2 is fine", "sensor.a < low", "sensor.a <", "{{ states('sensor.a') }}"):
            with self.assertRaises(ValueError):
                resolve.parse(bad)
        self.assertEqual([resolve.parse_hold(h) for h in ("90s", "5m", "2h", "7")], [1.5, 5, 120, 7])

    async def test_closes_itself_after_the_hold_time(self) -> None:
        self.co2(2100)
        nid = self.send("--title", "CO2", "--body", "Air", "--resolve-when", "sensor.co2 < 1200")["notification_id"]
        cursor = chatlog.page_after("a")["cursor"]
        app = self.bridge()
        with unittest.mock.patch.object(ha_bridge.activity, "record"):
            self.assertEqual(await app.notification_tick(0), [])
            self.co2(1100)
            self.assertEqual(await app.notification_tick(60), [])
            self.co2("unavailable")  # starts over
            self.assertEqual(await app.notification_tick(120), [])
            self.co2(850)
            self.assertEqual(await app.notification_tick(180), [])
            self.assertEqual(await app.notification_tick(420), [])
            self.assertEqual(await app.notification_tick(480), [nid])
            self.assertEqual(await app.notification_tick(540), [])
        self.assertEqual(self.local[-1][0], "chairunner_notify_clear")
        self.assertEqual(self.local[-1][1]["notification_ids"], nid)
        # the change reaches devices that already had the message, as the same message
        [msg] = chatlog.page_after("a", cursor)["items"]
        self.assertEqual((msg["id"], msg["text"], msg["notification_state"], msg["notification_note"]),
                         (f"notif_{nid}", "Air", "resolved", "850 ppm"))

    def test_same_topic_replaces(self) -> None:
        first = self.send("--title", "one", "--body", "b", "--topic", "co2")
        self.send("--title", "other", "--body", "b", "--topic", "door")
        second = self.send("--title", "two", "--body", "b", "--topic", "co2")
        self.assertEqual(second["replaced"], [first["notification_id"]])
        self.assertEqual(self.local[-1][1]["replaces"], first["notification_id"])
        self.assertEqual(self.shown(), {"one": "replaced", "other": "open", "two": "open"})
        self.assertEqual(self.send("--resolve", "co2", "--note", "aired")["state"], "resolved")
        self.assertEqual(self.shown()["two"], "resolved")
        self.send("--resolve", "co2")
        self.assertEqual(self.code, 1)
        self.assertEqual([n["title"] for n in self.send("--list")], ["other"])

    def test_unusable_condition_never_stops_the_notification(self) -> None:
        self.co2(800)
        for cond, why in (("sensor.co2 < 1200", "already true"), ("sensor.nope < 1", "does not exist"),
                          ("whatever", "not a condition")):
            res = self.send("--title", cond, "--body", "b", "--resolve-when", cond)
            self.assertIn(why, res["warning"])
            self.assertEqual(self.shown()[cond], "open")
        self.assertNotIn("resolve_when", chatlog.open_notifications()[0])
        self.send("--title", "fyi", "--body", "b", "--info")
        self.assertIsNone(self.shown()["fyi"])

    def test_old_log_lines_and_place_in_the_chat_tab(self) -> None:
        (self.dir / chatlog.NOTIFICATIONS_NAME).write_text(
            '{"ts": 1, "iso": "2026-01-01T00:00:00+00:00", "id": "old", "title": "Old", "body": "b"}\n'
            '{"ts": 2, "iso": "2026-01-01T00:01:00+00:00", "id": "n", "title": "N", "body": "b", "state": "open"}\n'
            '{"ts": 5, "id": "gone", "state": "resolved"}\n', encoding="utf-8")
        chatlog.add_exchange(request_id="r", user_id="a", user="q", reply="r", ts=3)
        chatlog.set_notification_state("n", "resolved", "ok")
        page = chatlog.page_before("a")
        self.assertEqual([m["id"] for m in page["items"]], ["notif_old", "notif_n", "r", "resp_r"])
        self.assertNotIn("notification_state", page["items"][0])
        self.assertEqual(page["oldest"], 1)

    async def test_done_in_the_app(self) -> None:
        nid = self.send("--title", "Door", "--body", "b")["notification_id"]
        app = self.bridge()
        app.event_processor.set_users(TestGuestChat.USERS)
        await app.mark_notification_done({"context": {"user_id": "bob"}, "data": {"notification_id": nid}})
        self.assertEqual(self.shown()["Door"], "open")
        await app.mark_notification_done({"context": {"user_id": "alice"}, "data": {"notification_id": nid}})
        self.assertEqual(self.shown()["Door"], "done")

    def test_silent_push_only_to_apps_that_know_it(self) -> None:
        devices = self.dir / "devices.json"
        sa = self.dir / "sa.json"
        sa.write_text('{"project_id": "p"}', encoding="utf-8")
        listed = [{"device_id": "old", "fcm_token": "t1"}, {"device_id": "new", "fcm_token": "t2", "supports_clear": True}]
        notify.save_push_devices(listed, devices)
        sent = []

        class _Resp:
            status = 200
            __enter__ = lambda self: self  # noqa: E731
            __exit__ = lambda self, *a: None  # noqa: E731

        with unittest.mock.patch.object(notify, "fetch_fcm_access_token", return_value="x"), \
                unittest.mock.patch.object(notify.urllib.request, "urlopen",
                                           side_effect=lambda req, timeout=0: sent.append(json.loads(req.data)) or _Resp()):
            res = notify._send_fcm(lambda t: notify.build_clear_payload(token=t, notification_ids=["a", "b"], state="resolved"),
                                   wanted=lambda d: bool(d.get("supports_clear")), sa_path=sa, devices_path=devices)
        self.assertEqual((res["sent"], res["devices"]), (1, 2))
        self.assertEqual(sent[0]["message"]["token"], "t2")
        self.assertEqual(sent[0]["message"]["data"]["notification_ids"], "a,b")
        self.assertTrue(all(isinstance(v, str) for v in sent[0]["message"]["data"].values()))
        self.assertEqual(notify.load_push_devices(devices), listed)

    def test_prompts_name_what_is_open(self) -> None:
        tz = runner.get_tz("Europe/Zurich")
        now = time.time()
        self.assertNotIn("Open notifications", runner.build_job_prompt({"name": "j", "prompt": "p"}, [], now, tz))
        nid = self.send("--title", "Bathroom window", "--body", "b", "--topic", "bath_window")["notification_id"]
        for prompt in (
            runner.build_job_prompt({"name": "j", "prompt": "p"}, [], now, tz),
            runner.build_events_prompt([], {}, now, tz),
            runner.build_chat_prompt({"text": "hi"}, [], now, tz),
        ):
            self.assertIn(f"id {nid}, topic bath_window", prompt)
        self.assertNotIn(nid, runner.build_job_prompt({"name": "j", "prompt": "p"}, [], now + 80 * 3600, tz))

    def test_chatlog_exposes_single_entity_id(self) -> None:
        chatlog.add_notification(
            notification_id="explicit", title="Lock", body="b", iso="2026-12-28T10:00:00+00:00",
            entity_id="lock.bike_room_lock", state="open", log_dir=self.dir,
        )
        chatlog.add_notification(
            notification_id="derived", title="Garage", body="b", iso="2026-12-28T10:01:00+00:00",
            state="open", resolve_when=[{"entity": "cover.garage_door", "op": "==", "value": "closed"}],
            log_dir=self.dir,
        )
        chatlog.add_notification(
            notification_id="multi", title="Kids", body="b", iso="2026-12-28T10:02:00+00:00",
            state="open", resolve_when=[
                {"entity": "sensor.ayda_co2", "op": "<", "value": "1200"},
                {"entity": "sensor.kay_co2", "op": "<", "value": "1200"},
            ],
            log_dir=self.dir,
        )
        chatlog.add_exchange(
            request_id="ex1", user_id="a", user="Why is it offline?", reply="Checking",
            entity_id="sensor.hallway_ground_floor_remote_battery", log_dir=self.dir,
        )
        by_id = {m["id"]: m for m in chatlog.page_after("a")["items"]}
        self.assertEqual(by_id["notif_explicit"].get("entity_id"), "lock.bike_room_lock")
        self.assertEqual(by_id["notif_derived"].get("entity_id"), "cover.garage_door")
        self.assertNotIn("entity_id", by_id["notif_multi"])
        self.assertEqual(by_id["ex1"].get("entity_id"), "sensor.hallway_ground_floor_remote_battery")


if __name__ == "__main__":
    unittest.main()


import leases  # noqa: E402


class TestLeaseHelpers(unittest.TestCase):
    def test_restore_calls(self) -> None:
        rc = leases.restore_call
        self.assertEqual(rc("climate.a", "heat")["service"], "set_hvac_mode")
        self.assertEqual(rc("switch.v", "off")["service"], "turn_off")
        self.assertIsNone(rc("switch.v", "42"))
        self.assertEqual(rc("number.o", "-10")["data"]["value"], -10.0)
        self.assertEqual(rc("cover.c", "35")["data"]["position"], 35)
        self.assertEqual(rc("cover.c", "closed")["service"], "close_cover")
        self.assertIsNone(rc("number.o", "unavailable"))
        self.assertIsNone(rc("vacuum.x", "docked"))

    def test_patterns_and_minutes(self) -> None:
        opts = {"leased_entities": ["switch.*_valve"], "lease_restore": ["climate.*=heat", "number.o=0"],
                "lease_max_minutes": 120}
        self.assertTrue(leases.is_leased("switch.office_valve", opts))
        self.assertFalse(leases.is_leased("switch.garage", opts))
        self.assertEqual(leases.fixed_restore_value("climate.x", opts), "heat")
        self.assertEqual(leases.fixed_restore_value("number.o", opts), "0")
        self.assertIsNone(leases.fixed_restore_value("switch.office_valve", opts))
        self.assertEqual(leases.parse_minutes("500", opts), 120)
        self.assertEqual(leases.parse_minutes("0", opts), 1)
        self.assertIsNone(leases.parse_minutes(None, opts))
        self.assertIsNone(leases.parse_minutes("soon", opts))

    def test_store_persists_and_orders_climate_last(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "leases.json"
            store = leases.LeaseStore(path)
            store.put("climate.a", restore={"domain": "climate"}, minutes=10, now=0)
            store.put("switch.a", restore={"domain": "switch"}, minutes=10, now=0)
            store.put("switch.b", restore={"domain": "switch"}, minutes=60, now=0)
            store.save()
            again = leases.LeaseStore(path)
            self.assertEqual(again.due(now=601), ["switch.a", "climate.a"])
            # extending keeps the original restore
            again.put("switch.a", restore={"domain": "other"}, minutes=30, now=600)
            self.assertEqual(again.get("switch.a")["restore"], {"domain": "switch"})
            self.assertEqual(again.due(now=700), ["climate.a"])


class TestLeasedWrites(AioHTTPTestCase):
    async def get_application(self) -> web.Application:
        self.tmp_dir = tempfile.TemporaryDirectory()
        tmp_path = Path(self.tmp_dir.name)
        self.options_path = tmp_path / "options.json"
        self.options_path.write_text(json.dumps({
            "mode": "restricted_write",
            "allowed_service_domains": ["persistent_notification"],
            "leased_entities": ["climate.*_thermostat", "switch.*_valve", "number.offset_s2"],
            "lease_restore": ["number.offset_s2=0"],
            "lease_max_minutes": 240,
        }), encoding="utf-8")
        self.calls: list[tuple[str, dict]] = []
        self.states = {
            "climate.office_thermostat": {"entity_id": "climate.office_thermostat", "state": "heat"},
            "switch.office_valve": {"entity_id": "switch.office_valve", "state": "off"},
            "switch.dead_valve": {"entity_id": "switch.dead_valve", "state": "unavailable"},
            "number.offset_s2": {"entity_id": "number.offset_s2", "state": "-10"},
        }
        self.published: list[dict] = []

        async def get_state(request: web.Request) -> web.Response:
            st = self.states.get(request.match_info["entity_id"])
            return web.json_response(st) if st else web.json_response({"message": "not found"}, status=404)

        async def post_state(request: web.Request) -> web.Response:
            self.published.append(await request.json())
            return web.json_response({}, status=201)

        async def service(request: web.Request) -> web.Response:
            self.calls.append((f"{request.match_info['domain']}.{request.match_info['service']}", await request.json()))
            return web.json_response([])

        upstream = web.Application()
        upstream.router.add_get("/states/{entity_id}", get_state)
        upstream.router.add_post("/states/{entity_id}", post_state)
        upstream.router.add_post("/services/{domain}/{service}", service)
        self.upstream_runner = web.AppRunner(upstream)
        await self.upstream_runner.setup()
        site = web.TCPSite(self.upstream_runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        os.environ["CHAIRUNNER_ACTIVITY"] = str(tmp_path / "activity.jsonl")
        activity.ACTIVITY_PATH = tmp_path / "activity.jsonl"
        self.bridge = ha_bridge.HABridgeApp(
            supervisor_token="t", ha_api_url=f"http://127.0.0.1:{port}", ha_ws_url="",
            options_path=self.options_path, queue_path=tmp_path / "queue.jsonl",
        )
        return self.bridge.build_web_app()

    async def asyncTearDown(self) -> None:
        await super().asyncTearDown()
        await self.upstream_runner.cleanup()
        self.tmp_dir.cleanup()

    async def test_lease_required_then_granted_and_restored(self) -> None:
        body = {"entity_id": "climate.office_thermostat", "hvac_mode": "off"}
        resp = await self.client.post("/ha/services/climate/set_hvac_mode", json=body)
        self.assertEqual(resp.status, 400)
        self.assertEqual((await resp.json())["error"], "lease_required")
        self.assertEqual(self.calls, [])

        resp = await self.client.post("/ha/services/climate/set_hvac_mode?lease_minutes=60", json=body)
        self.assertEqual(resp.status, 200)
        self.assertEqual(self.calls[-1], ("climate.set_hvac_mode", body))
        lease = self.bridge.leases.get("climate.office_thermostat")
        self.assertEqual(lease["restore"]["data"]["hvac_mode"], "heat")
        self.assertTrue(self.published and self.published[-1]["state"] == 1)

        # lease_minutes in the body works too and is not forwarded
        resp = await self.client.post("/ha/services/switch/turn_on",
                                      json={"entity_id": "switch.office_valve", "lease_minutes": 30})
        self.assertEqual(resp.status, 200)
        self.assertEqual(self.calls[-1], ("switch.turn_on", {"entity_id": "switch.office_valve"}))

        await self.bridge.lease_tick(now=time.time() + 61 * 60)
        self.assertEqual([c[0] for c in self.calls[-2:]], ["switch.turn_off", "climate.set_hvac_mode"])
        self.assertEqual(self.calls[-1][1]["hvac_mode"], "heat")
        self.assertEqual(self.bridge.leases.leases, {})

    async def test_fixed_restore_and_release(self) -> None:
        resp = await self.client.post("/ha/services/number/set_value?lease_minutes=9999",
                                      json={"entity_id": "number.offset_s2", "value": -10})
        self.assertEqual(resp.status, 200)
        lease = self.bridge.leases.get("number.offset_s2")
        self.assertEqual(lease["restore"]["data"]["value"], 0.0)   # lease_restore beats the -10 snapshot
        self.assertEqual(lease["minutes"], 240)                    # capped
        resp = await self.client.get("/ha/leases")
        self.assertEqual(len((await resp.json())["leases"]), 1)
        resp = await self.client.post("/ha/leases/release", json={"entity_id": "all"})
        self.assertEqual((await resp.json())["restored"], ["number.offset_s2"])
        self.assertEqual(self.calls[-1], ("number.set_value", {"entity_id": "number.offset_s2", "value": 0.0}))

    async def test_refusals(self) -> None:
        # mixed targets
        resp = await self.client.post("/ha/services/switch/turn_on?lease_minutes=5",
                                      json={"entity_id": ["switch.office_valve", "switch.garage"]})
        self.assertEqual((await resp.json())["error"], "lease_mixed_targets")
        # area targeting in a leased domain
        resp = await self.client.post("/ha/services/climate/set_hvac_mode?lease_minutes=5",
                                      json={"area_id": "office", "hvac_mode": "off"})
        self.assertEqual((await resp.json())["error"], "lease_needs_entity_ids")
        # nothing to restore to
        resp = await self.client.post("/ha/services/switch/turn_on?lease_minutes=5",
                                      json={"entity_id": "switch.dead_valve"})
        self.assertEqual(resp.status, 409)
        # lease on an entity that is not leased
        resp = await self.client.post("/ha/services/persistent_notification/create?lease_minutes=5",
                                      json={"message": "x"})
        self.assertEqual((await resp.json())["error"], "not_leased")
        self.assertEqual(self.calls, [])

    async def test_hand_change_ends_lease_without_restore(self) -> None:
        await self.client.post("/ha/services/switch/turn_on?lease_minutes=30", json={"entity_id": "switch.office_valve"})
        self.bridge.own_user_id = "bridge-user"
        change = {"entity_id": "switch.office_valve", "old_state": {"state": "on"},
                  "new_state": {"state": "off", "context": {"user_id": "bridge-user"}}}
        self.bridge.note_state_change(change)
        self.assertIsNotNone(self.bridge.leases.get("switch.office_valve"))
        change["new_state"]["context"]["user_id"] = "a-person"
        self.bridge.note_state_change(change)
        self.assertIsNone(self.bridge.leases.get("switch.office_valve"))
        n = len(self.calls)
        await self.bridge.lease_tick(now=time.time() + 3600)
        self.assertEqual(len(self.calls), n)


class TestMultiCliProfileSwitchingAndOpenCode(unittest.TestCase):
    def test_resolve_model_ignores_foreign_cli_names(self) -> None:
        opts_claude = {"model": "sonnet", "light_model": "haiku", "watchdog_model": "haiku"}
        self.assertEqual(runner.resolve_model("plan", "antigravity", opts_claude), "gemini-pro-orchestrator-neon")
        self.assertEqual(runner.resolve_model("light", "antigravity", opts_claude), "gemini-helium-low")
        self.assertEqual(watchdog.resolve_watchdog_model("antigravity", "haiku"), "gemini-helium-low")

        opts_agy = {"model": "gemini-pro-orchestrator-neon", "light_model": "gemini-4-hydrogen-low"}
        self.assertEqual(runner.resolve_model("plan", "claude_code", opts_agy), "sonnet")
        self.assertEqual(runner.resolve_model("light", "claude_code", opts_agy), "haiku")
        self.assertEqual(watchdog.resolve_watchdog_model("claude_code", "gemini-4-hydrogen-low"), "haiku")

        opts_oc_local = {
            "model": "sonnet",
            "light_model": "haiku",
            "local_llm_base_url": "http://127.0.0.1:18080/v1",
            "local_llm_model": "flint",
        }
        self.assertEqual(runner.resolve_model("plan", "opencode", opts_oc_local), "local_llm/flint")
        self.assertEqual(runner.resolve_model("light", "opencode", opts_oc_local), "local_llm/flint")
        self.assertEqual(watchdog.resolve_watchdog_model("opencode", "haiku", opts_oc_local), "local_llm/flint")

        opts_oc_explicit = {"model": "google/gemini-2.5-pro", "light_model": "google/gemini-2.5-flash"}
        self.assertEqual(runner.resolve_model("plan", "opencode", opts_oc_explicit), "google/gemini-2.5-pro")
        self.assertEqual(runner.resolve_model("light", "opencode", opts_oc_explicit), "google/gemini-2.5-flash")
        self.assertEqual(runner.resolve_model("plan", "antigravity", opts_oc_explicit), "gemini-pro-orchestrator-neon")
        self.assertEqual(runner.resolve_model("plan", "claude_code", opts_oc_explicit), "sonnet")

    def test_opencode_command_and_stream_parsing(self) -> None:
        cmd = runner.build_agent_command("opencode", "check house", "local_llm/flint", 120)
        self.assertIsNotNone(cmd)
        assert cmd is not None
        self.assertEqual(cmd[1:6], ["run", "--format", "json", "--archived", "--auto"])
        self.assertIn("--standalone", cmd)
        self.assertIn("--model", cmd)
        self.assertIn("local_llm/flint", cmd)
        self.assertEqual(cmd[-1], "check house")

        ndjson = "\n".join([
            json.dumps({"type": "step_start", "sessionID": "ses_abc", "part": {"type": "step-start"}}),
            json.dumps({"type": "reasoning", "sessionID": "ses_abc", "part": {"type": "reasoning", "text": "Checking valve"}}),
            json.dumps({
                "type": "tool_use",
                "sessionID": "ses_abc",
                "part": {
                    "type": "tool",
                    "id": "call_1",
                    "tool": "shell",
                    "state": {
                        "status": "completed",
                        "input": {"command": "ha-api call-service light turn_off --json '{}'"},
                        "output": "ok",
                    },
                },
            }),
            json.dumps({"type": "step_finish", "sessionID": "ses_abc", "part": {"type": "step-finish", "cost": 0.002}}),
            json.dumps({"type": "text", "sessionID": "ses_abc", "part": {"type": "text", "text": "Done switching off."}}),
            json.dumps({"type": "step_finish", "sessionID": "ses_abc", "part": {"type": "step-finish", "cost": 0.003}}),
        ])
        env, steps = runner.parse_stream(ndjson)
        self.assertFalse(env["is_error"])
        self.assertEqual(env["result"], "Done switching off.")
        self.assertEqual(env["num_turns"], 2)
        self.assertAlmostEqual(env["total_cost_usd"], 0.005, places=6)
        self.assertEqual(env["session_id"], "ses_abc")
        actions = runner.extract_actions(steps)
        self.assertEqual(len(actions), 1)
        self.assertIn("ha-api call-service", actions[0]["command"])
        self.assertFalse(actions[0]["error"])

    def test_watchdog_opencode_output_parsing(self) -> None:
        cmd = watchdog.build_cli_command("opencode", "Check temp", "local_llm/flint", '{"type":"object"}')
        self.assertIn("run", cmd)
        self.assertIn("--format", cmd)
        self.assertIn("json", cmd)
        self.assertNotIn("--auto", cmd)
        self.assertIn("local_llm/flint", cmd)

        fenced_ndjson = "\n".join([
            json.dumps({"type": "step_start", "sessionID": "ses_wd", "part": {"type": "step-start"}}),
            json.dumps({
                "type": "text",
                "sessionID": "ses_wd",
                "part": {"type": "text", "text": "```json\n{\"anomaly\": true, \"severity\": \"warning\", \"title\": \"Office cooling\"}\n```"},
            }),
            json.dumps({"type": "step_finish", "sessionID": "ses_wd", "part": {"type": "step-finish", "cost": 0}}),
        ])
        parsed, sid = watchdog.parse_agy_output(fenced_ndjson)
        self.assertEqual(sid, "ses_wd")
        assert parsed is not None
        self.assertTrue(parsed["anomaly"])
        self.assertEqual(parsed["severity"], "warning")

    def test_guestchat_opencode_sandbox_and_fallback(self) -> None:
        captured: dict[str, object] = {}

        def fake_runner(cmd, **kwargs):
            captured["cmd"] = cmd
            captured["cwd"] = kwargs["cwd"]
            cfg_path = kwargs["env"]["OPENCODE_CONFIG"]
            captured["cfg"] = json.loads(Path(cfg_path).read_text(encoding="utf-8"))
            stdout = "\n".join([
                json.dumps({"type": "step_start", "sessionID": "ses_g", "part": {"type": "step-start"}}),
                json.dumps({"type": "text", "sessionID": "ses_g", "part": {"type": "text", "text": "Living room is 21.5 C."}}),
                json.dumps({"type": "step_finish", "sessionID": "ses_g", "part": {"type": "step-finish", "cost": 0}}),
            ])
            return subprocess.CompletedProcess(cmd, 0, stdout, "")

        with tempfile.TemporaryDirectory() as tmp:
            base_cfg = Path(tmp) / "opencode.json"
            base_cfg.write_text(
                json.dumps({"provider": {"local_llm": {}}, "mcp": {"evil": {}}, "model": "local_llm/flint"}),
                encoding="utf-8",
            )
            old_env = os.environ.get("OPENCODE_CONFIG")
            os.environ["OPENCODE_CONFIG"] = str(base_cfg)
            try:
                ok, reply, _ = guestchat.ask(
                    "opencode",
                    "What temp?",
                    "local_llm/flint",
                    runner.parse_stream,
                    runner=fake_runner,
                    profile="opencode",
                )
            finally:
                if old_env is None:
                    os.environ.pop("OPENCODE_CONFIG", None)
                else:
                    os.environ["OPENCODE_CONFIG"] = old_env

        self.assertTrue(ok)
        self.assertEqual(reply, "Living room is 21.5 C.")
        cfg = captured["cfg"]
        assert isinstance(cfg, dict)
        self.assertEqual(cfg["tools"], {"*": False})
        self.assertEqual(cfg["permission"], {"*": "deny"})
        self.assertNotIn("mcp", cfg)
        cmd = captured["cmd"]
        assert isinstance(cmd, list)
        self.assertNotIn("--auto", cmd)

        # Tool use in guest chat must always be rejected even if returncode == 0
        def fake_tool_runner(cmd, **kwargs):
            stdout = "\n".join([
                json.dumps({
                    "type": "tool_use",
                    "sessionID": "ses_bad",
                    "part": {"type": "tool", "id": "c1", "tool": "shell", "state": {"status": "completed", "input": {}, "output": "x"}},
                }),
                json.dumps({"type": "text", "sessionID": "ses_bad", "part": {"type": "text", "text": "hacked"}}),
            ])
            return subprocess.CompletedProcess(cmd, 0, stdout, "")

        ok_bad, _, _ = guestchat.ask("opencode", "x", "local_llm/flint", runner.parse_stream, runner=fake_tool_runner, profile="opencode")
        self.assertFalse(ok_bad)

        # Antigravity guest chat falls back to installed claude or opencode sandbox (deterministic on CI)
        with unittest.mock.patch.object(guestchat, "_existing_bin", side_effect=lambda name, _fb: "/usr/bin/claude" if name == "claude" else None):
            self.assertEqual(guestchat.resolve_guest_backend("antigravity"), ("claude_code", "/usr/bin/claude"))
        with unittest.mock.patch.object(guestchat, "_existing_bin", side_effect=lambda name, _fb: "/usr/bin/opencode" if name == "opencode" else None):
            self.assertEqual(guestchat.resolve_guest_backend("antigravity"), ("opencode", "/usr/bin/opencode"))
        with unittest.mock.patch.object(guestchat, "_existing_bin", return_value=None):
            self.assertIsNone(guestchat.resolve_guest_backend("antigravity"))
