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


if __name__ == "__main__":
    unittest.main()
