import json
import time
from datetime import datetime, timedelta, timezone

import pytest
from paho.mqtt.enums import MQTTErrorCode

import iotflows_device.device as device_module
from iotflows_device import Execution, IoTFlowsDevice, IoTFlowsError

BASE = "v1/organizations/org1/devices/dev_1"
OK = {"qos": 0, "retain": False}


class FakeInfo:
    def __init__(self, rc):
        self.rc = rc


class FakeClient:
    def __init__(self, sent):
        self.sent = sent
        self.offline = False

    def publish(self, topic, message, qos, retain):
        if self.offline:
            return FakeInfo(MQTTErrorCode.MQTT_ERR_NO_CONN)
        self.sent.append({"topic": topic, "payload": json.loads(message), "opts": {"qos": qos, "retain": retain}})
        return FakeInfo(MQTTErrorCode.MQTT_ERR_SUCCESS)

    def disconnect(self):
        pass

    def loop_stop(self):
        pass


@pytest.fixture
def fake():
    device = IoTFlowsDevice(username="dev_1", password="x")
    device._set_info(
        {
            "organization_uuid": "org1",
            "base_publishing_topic": BASE,
            "assets": [
                {"asset_uuid": "as_1", "asset_custom_identifier": "LINE-10", "asset_custom_name": "Line 10"},
                {"asset_uuid": "as_2", "asset_custom_identifier": "PRESS-4", "asset_custom_name": "Press 4"},
            ],
        }
    )
    sent = []
    device._client = FakeClient(sent)
    device._connected = True
    return device, sent


def test_execution_enum_is_complete():
    assert [e.value for e in Execution] == ["RUNNING", "STOPPED", "UNKNOWN"]
    assert Execution.RUNNING == "RUNNING"


def test_execution_publishes_to_the_right_topic_with_qos0_no_retain(fake):
    device, sent = fake
    device.asset("Line 10").execution(Execution.RUNNING)
    assert sent == [{"topic": f"{BASE}/assets/as_1/execution", "payload": {"execution": "RUNNING"}, "opts": OK}]


def test_execution_accepts_any_case_and_surrounding_whitespace(fake):
    device, sent = fake
    device.asset("as_1").execution(" stopped ")
    assert sent[0]["payload"]["execution"] == "STOPPED"


def test_execution_rejects_typos(fake):
    device, sent = fake
    asset = device.asset("as_1")
    with pytest.raises(ValueError, match="Invalid execution state 'RUNING'"):
        asset.execution("RUNING")
    with pytest.raises(ValueError, match="Invalid execution state None"):
        asset.execution(None)
    with pytest.raises(AttributeError):
        asset.execution(Execution.RUNING)
    assert sent == []


def test_count_builds_the_payload_and_rejects_bad_input(fake):
    device, sent = fake
    asset = device.asset("as_1")
    asset.count(3, part_name="Bracket", operation_name="Stamping")
    assert sent[0]["payload"] == {"count": 3, "part_name": "Bracket", "operation_name": "Stamping"}

    with pytest.raises(ValueError, match="count must be an integer"):
        asset.count(1.5)
    with pytest.raises(ValueError, match="count must be an integer"):
        asset.count("3")
    with pytest.raises(ValueError, match="count must be an integer"):
        asset.count(True)
    with pytest.raises(TypeError, match="partName"):
        asset.count(1, partName="x")
    with pytest.raises(ValueError, match="non-empty string"):
        asset.count(1, part_name="")
    assert len(sent) == 1


def test_metric_validates_values(fake):
    device, sent = fake
    asset = device.asset("as_1")
    asset.metric({"temperature": 72.5, "status": "ok", "door_open": False})
    assert sent[0]["payload"] == {"data": {"temperature": 72.5, "status": "ok", "door_open": False}}

    with pytest.raises(ValueError, match="non-empty dict"):
        asset.metric({})
    with pytest.raises(ValueError, match="non-empty dict"):
        asset.metric([1])
    for bad in (float("nan"), float("inf"), None, {"nested": 1}, [1]):
        with pytest.raises(ValueError, match='metric "t"'):
            asset.metric({"t": bad})
    assert len(sent) == 1


def test_timestamps_are_normalized_to_iso8601_utc(fake):
    device, sent = fake
    asset = device.asset("as_1")
    iso = "2026-11-30T12:00:00.000Z"
    moment = datetime(2026, 11, 30, 12, tzinfo=timezone.utc)
    asset.execution(Execution.RUNNING, timestamp=moment)
    asset.execution(Execution.RUNNING, timestamp=moment.astimezone(timezone(timedelta(hours=-5))))
    asset.execution(Execution.RUNNING, timestamp=moment.timestamp())
    asset.execution(Execution.RUNNING, timestamp="2026-11-30T12:00:00Z")
    asset.execution(Execution.RUNNING, timestamp=moment.astimezone().replace(tzinfo=None))  # naive = local time
    assert [s["payload"]["timestamp"] for s in sent] == [iso] * 5

    with pytest.raises(ValueError, match="Invalid timestamp"):
        asset.execution(Execution.RUNNING, timestamp="yesterday")
    with pytest.raises(ValueError, match="Invalid timestamp"):
        asset.execution(Execution.RUNNING, timestamp=True)
    with pytest.raises(TypeError, match="time"):
        asset.execution(Execution.RUNNING, time=moment)


def test_asset_lookup_exact_case_whitespace_insensitive_and_clear_errors(fake):
    device, _ = fake
    assert device.asset("as_2").uuid == "as_2"
    assert device.asset("PRESS-4").uuid == "as_2"
    assert device.asset("  line   10 ").uuid == "as_1"
    with pytest.raises(LookupError, match=r'not found.*"Line 10" \(as_1\)'):
        device.asset("Line 11")


def test_constructor_validates_its_arguments():
    with pytest.raises(ValueError, match="requires a username and password"):
        IoTFlowsDevice(username="dev_1", password="")
    with pytest.raises(TypeError, match="user"):
        IoTFlowsDevice(user="dev_1", password="x")


def test_using_the_device_before_connect_gives_a_clear_error():
    device = IoTFlowsDevice(username="dev_1", password="x")
    with pytest.raises(IoTFlowsError, match=r"Call connect\(\) before"):
        device.asset("Line 10")
    assert device.connected is False


def test_publishing_after_disconnect_raises(fake):
    device, _ = fake
    asset = device.asset("as_1")
    device.disconnect()
    with pytest.raises(IoTFlowsError, match="Not connected"):
        asset.count(1)


def test_messages_published_while_offline_are_queued(fake):
    device, sent = fake
    device._client.offline = True
    device.asset("as_1").count(1)  # socket already gone
    device._connected = False
    device.asset("as_1").count(2)  # known to be offline
    assert sent == []
    assert [json.loads(m)["count"] for _, m in device._offline] == [1, 2]


def test_after_a_reconnect_each_assets_last_execution_state_is_resent(fake, monkeypatch):
    monkeypatch.setattr(device_module, "RESTORE_DELAY", 0.2)
    device, sent = fake
    device.asset("Line 10").execution("running", timestamp=1700000000)
    device.asset("Line 10").execution(Execution.STOPPED)
    device.asset("Line 10").execution(Execution.RUNNING)
    with pytest.raises(ValueError):
        device.asset("Press 4").execution("RUNING")
    sent.clear()

    device._schedule_restore()  # on connect
    time.sleep(0.1)
    device._schedule_restore()  # reconnected again within the delay: sent once
    time.sleep(0.15)
    assert sent == []
    time.sleep(0.15)
    # Only assets that have a state; the latest one, without a timestamp
    assert sent == [{"topic": f"{BASE}/assets/as_1/execution", "payload": {"execution": "RUNNING"}, "opts": OK}]


def test_a_reconnect_restore_is_cancelled_by_disconnect(fake, monkeypatch):
    monkeypatch.setattr(device_module, "RESTORE_DELAY", 0.1)
    device, sent = fake
    device.asset("Press 4").execution(Execution.UNKNOWN)
    sent.clear()
    device._schedule_restore()
    device.disconnect()
    time.sleep(0.2)
    assert sent == []


def test_listeners_and_decorator(fake):
    device, _ = fake
    calls = []
    device.on("connect", lambda: calls.append("connect"))

    @device.on("error")
    def on_error(err):
        calls.append(str(err))

    device.on("offline", lambda: 1 / 0)
    device._emit("connect")
    device._emit("offline")
    assert calls == ["connect", "division by zero"]
    with pytest.raises(ValueError, match="Unknown event"):
        device.on("conect", print)
