from __future__ import annotations

import base64
import json
import math
import re
import secrets
import ssl
import threading
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Union

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion, MQTTErrorCode

DEFAULT_API_URL = "https://api.iotflows.com"
DEFAULT_MQTT_URL = "mqtts://mqtts.connections.iotflows.com:443"
DEFAULT_CONNECT_TIMEOUT = 30.0
RECONNECT_DELAY = 5
# IoTFlows sets every asset to STOPPED when the device connects, so each asset's last state is re-sent after this delay
RESTORE_DELAY = 2.0
# Messages published while offline are kept (oldest dropped first) and sent once reconnected
MAX_OFFLINE_MESSAGES = 1000

EVENTS = ("connect", "offline", "close", "error")

Timestamp = Union[datetime, str, int, float]
MetricValue = Union[int, float, str, bool]


class Execution(str, Enum):
    """Asset execution states."""

    RUNNING = "RUNNING"
    STOPPED = "STOPPED"
    UNKNOWN = "UNKNOWN"
    """Offline, disconnected or unknown."""

    def __str__(self) -> str:
        return self.value


class IoTFlowsError(Exception):
    """Connecting to IoTFlows failed, or the device is used while not connected."""


def _fetch_device(api_url: str, username: str, password: str, timeout: float) -> dict:
    auth = base64.b64encode(f"{username}:{password}".encode()).decode()
    request = urllib.request.Request(
        f"{api_url}/v1/devices/{urllib.parse.quote(username, safe='')}",
        headers={"Authorization": f"Basic {auth}", "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.load(response)["data"]
    except urllib.error.HTTPError as err:
        if err.code == 401:
            raise IoTFlowsError("Wrong device username or password") from None
        body = err.read().decode(errors="replace")
        raise IoTFlowsError(f"Failed to fetch device info (HTTP {err.code}): {body}") from None
    except urllib.error.URLError as err:
        raise IoTFlowsError(f"Failed to fetch device info: {err.reason}") from None


class IoTFlowsDevice:
    """A device or gateway connected to IoTFlows.

    Usage::

        device = IoTFlowsDevice(username="dev_xxxxxxxx", password="xxxxxxxx")
        device.connect()
        device.asset("Line 10").execution(Execution.RUNNING)
    """

    def __init__(
        self,
        username: str,
        password: str,
        *,
        api_url: str = DEFAULT_API_URL,
        mqtt_url: str = DEFAULT_MQTT_URL,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
    ) -> None:
        if not username or not password:
            raise ValueError("IoTFlowsDevice requires a username and password")

        self.uuid: str = username
        self.organization_uuid: Optional[str] = None
        self.base_topic: Optional[str] = None
        self.assets: List[Asset] = []
        self._password = password
        self._api_url = api_url.rstrip("/")
        self._mqtt_url = mqtt_url
        self._connect_timeout = connect_timeout
        self._client: Optional[mqtt.Client] = None
        self._connected = False
        self._lock = threading.Lock()
        self._offline: deque = deque(maxlen=MAX_OFFLINE_MESSAGES)
        self._restore_timer: Optional[threading.Timer] = None
        self._listeners: Dict[str, List[Callable[..., Any]]] = {event: [] for event in EVENTS}

    @property
    def connected(self) -> bool:
        return self._connected

    def on(self, event: str, listener: Optional[Callable[..., Any]] = None):
        """Listen for 'connect', 'offline', 'close' or 'error' (called with the exception).

        Listeners run on the MQTT network thread, so keep them short. Also works as a decorator::

            @device.on("offline")
            def offline():
                print("offline")
        """
        if event not in self._listeners:
            raise ValueError(f'Unknown event "{event}". Use one of: {", ".join(EVENTS)}')
        if listener is None:
            return lambda fn: self.on(event, fn)
        self._listeners[event].append(listener)
        return listener

    def connect(self) -> None:
        """Fetch the device's info (organization, topic, assets) and open the MQTT connection.

        Returns once connected. After that the client reconnects on its own if the connection drops.
        """
        if self._client:
            raise IoTFlowsError("Already connected. Call disconnect() first.")
        self._set_info(_fetch_device(self._api_url, self.uuid, self._password, self._connect_timeout))
        self._connect()

    def asset(self, key: str) -> Asset:
        """Find an asset by asset_uuid, custom identifier or custom name.

        Exact matches win; otherwise matching ignores case and extra whitespace.
        """
        if not self.base_topic:
            raise IoTFlowsError("Call connect() before looking up assets")
        for a in self.assets:
            if key in (a.uuid, a.custom_identifier, a.custom_name):
                return a

        k = _normalize_name(key)
        loose = [
            a for a in self.assets
            if _normalize_name(a.custom_identifier) == k or _normalize_name(a.custom_name) == k
        ]
        if len(loose) == 1:
            return loose[0]

        names = ", ".join(f'"{a.custom_name}" ({a.uuid})' for a in self.assets)
        if loose:
            raise LookupError(f'Asset "{key}" matches more than one asset: {names}. Use its asset_uuid.')
        raise LookupError(f'Asset "{key}" not found on this device. Available: {names or "none"}')

    def disconnect(self) -> None:
        """Close the MQTT connection. IoTFlows then sets the device's assets to UNKNOWN."""
        self._cancel_restore()
        client, self._client = self._client, None
        self._connected = False
        self._offline.clear()
        if client is None:
            return
        client.disconnect()
        client.loop_stop()

    def __enter__(self) -> IoTFlowsDevice:
        self.connect()
        return self

    def __exit__(self, *exc: Any) -> None:
        self.disconnect()

    def _set_info(self, info: dict) -> None:
        self.organization_uuid = info.get("organization_uuid")
        self.base_topic = info.get("base_publishing_topic")
        self.assets = [Asset(self, a) for a in info.get("assets") or []]

    def _connect(self) -> None:
        url = urllib.parse.urlparse(self._mqtt_url)
        if url.scheme not in ("mqtt", "mqtts"):
            raise ValueError(f"mqtt_url must start with mqtt:// or mqtts://, got {self._mqtt_url}")
        tls = url.scheme == "mqtts"

        client = mqtt.Client(
            CallbackAPIVersion.VERSION2,
            client_id=f"{self.uuid}_{secrets.token_hex(6)}",
            protocol=mqtt.MQTTv5,
        )
        client.username_pw_set(self.uuid, self._password)
        if tls:
            client.tls_set_context(ssl.create_default_context())
        client.reconnect_delay_set(RECONNECT_DELAY, RECONNECT_DELAY)

        first = threading.Event()
        failure: List[str] = []

        def on_connect(client, userdata, flags, reason_code, properties):
            if reason_code.is_failure:
                if not first.is_set():
                    failure.append(f"IoTFlows refused the connection: {reason_code}")
                    first.set()
                else:
                    self._emit("error", IoTFlowsError(f"IoTFlows refused the connection: {reason_code}"))
                return
            first.set()
            with self._lock:
                self._connected = True
                while self._offline:
                    topic, payload = self._offline.popleft()
                    client.publish(topic, payload, qos=0, retain=False)
            self._schedule_restore()
            self._emit("connect")

        def on_disconnect(client, userdata, flags, reason_code, properties):
            if self._client is not client:  # disconnect() was called
                self._emit("close")
                return
            was_connected = self._connected
            self._connected = False
            self._cancel_restore()
            if was_connected:
                self._emit("offline")
                self._emit("close")

        client.on_connect = on_connect
        client.on_disconnect = on_disconnect
        self._client = client
        client.connect_async(url.hostname, url.port or (8883 if tls else 1883), keepalive=60, clean_start=True)
        client.loop_start()

        if not first.wait(self._connect_timeout) or failure:
            self._client = None
            client.disconnect()
            client.loop_stop()
            if failure:
                raise IoTFlowsError(failure[0])
            raise IoTFlowsError(f"Timed out connecting to {self._mqtt_url} after {self._connect_timeout:g} s")

    def _schedule_restore(self) -> None:
        """After every (re)connect, re-send each asset's last execution state, which IoTFlows has just reset to STOPPED."""
        self._cancel_restore()
        timer = threading.Timer(RESTORE_DELAY, self._restore)
        timer.daemon = True
        self._restore_timer = timer
        timer.start()

    def _cancel_restore(self) -> None:
        if self._restore_timer:
            self._restore_timer.cancel()
            self._restore_timer = None

    def _restore(self) -> None:
        for asset in self.assets:
            if asset._execution is None:
                continue
            try:
                self._publish(asset, "execution", {"execution": asset._execution.value})
            except Exception as err:  # noqa: BLE001 - reported to 'error' listeners
                self._emit("error", err)

    def _publish(self, asset: Asset, action: str, payload: dict) -> None:
        if not self._client:
            raise IoTFlowsError("Not connected. Call connect() first.")
        topic = f"{self.base_topic}/assets/{asset.uuid}/{action}"
        message = json.dumps(payload, separators=(",", ":"))
        with self._lock:
            if self._connected:
                info = self._client.publish(topic, message, qos=0, retain=False)
                if info.rc == MQTTErrorCode.MQTT_ERR_SUCCESS:
                    return
                if info.rc != MQTTErrorCode.MQTT_ERR_NO_CONN:
                    raise IoTFlowsError(f"Publish failed: {mqtt.error_string(info.rc)}")
            self._offline.append((topic, message))

    def _emit(self, event: str, *args: Any) -> None:
        for listener in list(self._listeners[event]):
            try:
                listener(*args)
            except Exception as err:  # noqa: BLE001 - a listener error must not kill the network thread
                if event != "error":
                    self._emit("error", err)


class Asset:
    """An asset (machine) the device can publish to. Get one with ``device.asset(key)``."""

    def __init__(self, device: IoTFlowsDevice, info: dict) -> None:
        self._device = device
        self.uuid: str = info.get("asset_uuid")
        self.custom_identifier: Optional[str] = info.get("asset_custom_identifier")
        self.custom_name: Optional[str] = info.get("asset_custom_name")
        self.machine_name: Optional[str] = info.get("machine_name")
        self.machine_identifier: Optional[str] = info.get("machine_identifier")
        self._execution: Optional[Execution] = None  # the last state set, re-sent after a reconnect

    def __repr__(self) -> str:
        return f"Asset(uuid={self.uuid!r}, custom_name={self.custom_name!r})"

    def execution(self, state: Union[Execution, str], *, timestamp: Optional[Timestamp] = None) -> None:
        """Publish the execution state: Execution.RUNNING, Execution.STOPPED or Execution.UNKNOWN."""
        value = _execution(state)
        payload = _with_timestamp({"execution": value.value}, timestamp)
        self._execution = value
        self._device._publish(self, "execution", payload)

    def count(
        self,
        count: int,
        *,
        operation_uuid: Optional[str] = None,
        part_name: Optional[str] = None,
        operation_name: Optional[str] = None,
        timestamp: Optional[Timestamp] = None,
    ) -> None:
        """Add to the production count (incremental, not a total)."""
        if not isinstance(count, int) or isinstance(count, bool):
            raise ValueError(f"count must be an integer, got {count!r}")

        payload: Dict[str, Any] = {"count": count}
        for key, value in (("operation_uuid", operation_uuid), ("part_name", part_name), ("operation_name", operation_name)):
            if value is None:
                continue
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f'count() option "{key}" must be a non-empty string')
            payload[key] = value
        self._device._publish(self, "count", _with_timestamp(payload, timestamp))

    def metric(self, data: Dict[str, MetricValue], *, timestamp: Optional[Timestamp] = None) -> None:
        """Publish metrics, e.g. {"temperature": 72.5, "pressure": 101}.

        Values must be finite numbers, strings or booleans.
        """
        if not isinstance(data, dict) or not data:
            raise ValueError('metric data must be a non-empty dict, e.g. {"temperature": 72.5}')
        for key, value in data.items():
            if not isinstance(key, str):
                raise ValueError(f"metric names must be strings, got {key!r}")
            ok = isinstance(value, (str, bool)) or (
                isinstance(value, (int, float)) and math.isfinite(value)
            )
            if not ok:
                raise ValueError(f'metric "{key}" must be a finite number, string or boolean, got {value!r}')
        self._device._publish(self, "metric", _with_timestamp({"data": dict(data)}, timestamp))


def _execution(state: Any) -> Execution:
    if isinstance(state, Execution):
        return state
    if isinstance(state, str):
        try:
            return Execution(state.strip().upper())
        except ValueError:
            pass
    raise ValueError(
        f"Invalid execution state {state!r}. Use Execution.RUNNING, Execution.STOPPED or Execution.UNKNOWN"
    )


def _with_timestamp(payload: dict, timestamp: Any) -> dict:
    """Accept a datetime, ISO 8601 string or epoch seconds, and send it as an ISO 8601 UTC string."""
    if timestamp is None:
        return payload
    try:
        if isinstance(timestamp, datetime):
            date = timestamp
        elif isinstance(timestamp, str):
            # Python < 3.11 doesn't accept a trailing "Z"
            date = datetime.fromisoformat(re.sub(r"[zZ]$", "+00:00", timestamp.strip()))
        elif isinstance(timestamp, (int, float)) and not isinstance(timestamp, bool):
            date = datetime.fromtimestamp(timestamp, timezone.utc)
        else:
            raise TypeError
        # A naive datetime is taken as local time
        date = date.astimezone(timezone.utc)
    except (TypeError, ValueError, OverflowError, OSError):
        raise ValueError(
            f"Invalid timestamp {timestamp!r}. Use a datetime, ISO 8601 string or epoch seconds (time.time())"
        ) from None
    payload["timestamp"] = date.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return payload


def _normalize_name(name: Any) -> str:
    return " ".join(str(name if name is not None else "").split()).lower()
