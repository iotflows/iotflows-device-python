# iotflows-device

Connect a device or gateway to [IoTFlows](https://iotflows.com) and publish machine data: execution state, production counts and metrics.

```bash
pip install iotflows-device
```

Requires Python 3.9+. Includes type hints.

## Quick start

```python
from iotflows_device import IoTFlowsDevice, Execution

device = IoTFlowsDevice(
    username="dev_xxxxxxxx",  # your device username
    password="xxxxxxxx",      # your device password
)
device.connect()

line = device.asset("Line 10")  # by name, custom identifier or asset_uuid

line.execution(Execution.RUNNING)
line.count(1)                                  # add 1 to the production count
line.metric({"temperature": 72.5, "rpm": 1200})
```

Or as a context manager, which connects and disconnects for you:

```python
with IoTFlowsDevice(username="dev_xxxxxxxx", password="xxxxxxxx") as device:
    device.asset("Line 10").count(1)
```

## Assets

After `connect()`, `device.assets` lists every asset (machine) this device can publish to:

```python
for asset in device.assets:
    print(asset.uuid, asset.custom_name, asset.custom_identifier, asset.machine_name)
```

`device.asset(key)` finds one by `asset_uuid`, custom identifier or custom name. Name matching ignores case and extra spaces, so `"line 10"` finds `Line 10`. It raises a `LookupError` listing the available assets if there's no match.

## Publishing

Every method accepts an optional `timestamp`: a `datetime`, an ISO 8601 string, or epoch seconds (`time.time()`). A `datetime` without a time zone is taken as local time. If you leave it out, IoTFlows uses the time the message arrives.

Invalid input raises a `ValueError` and nothing is sent. A misspelled option name such as `partName` instead of `part_name` raises a `TypeError`.

### Execution state

```python
from iotflows_device import Execution

asset.execution(Execution.RUNNING)
asset.execution(Execution.STOPPED, timestamp=datetime.now(timezone.utc))
asset.execution(Execution.UNKNOWN)  # offline / disconnected / unknown
```

Use the `Execution` enum. Plain strings also work and are case-insensitive (`"running"`), but anything that isn't a valid state is rejected.

When the device connects, IoTFlows sets all of its assets to `STOPPED`. When it disconnects, they're set to `UNKNOWN`. You don't need to publish either one yourself.

After every connect and reconnect, the client re-sends each asset's last execution state (2 seconds later, once IoTFlows has reset it to `STOPPED`). So a machine that was running shows `RUNNING` again after a network drop, and a state set while offline is sent once the connection is back.

### Production count

`count` is **incremental**: it adds to the asset's count. It doesn't set a total.

```python
asset.count(1)
asset.count(5, part_name="Bracket A", operation_name="Stamping")
asset.count(1, operation_uuid="op_xxxxxxxx")
```

IoTFlows picks the operation in this order:
1. `operation_uuid`, if given.
2. Otherwise `part_name` and/or `operation_name`, if given. An operation with those names is looked up, or created.
3. Otherwise the operation currently selected for the asset.
4. Otherwise a new unnamed part operation is created.

### Metrics

```python
asset.metric({"temperature": 72.5, "pressure": 101.3, "status": "ok", "door_open": False})
```

Values must be finite numbers, strings or booleans.

## Connection

The client runs its network connection on a background thread and reconnects on its own if the connection drops. Messages published while offline are queued (up to 1000) and sent once it reconnects. Publishing is thread-safe.

Add listeners before calling `connect()` so you don't miss the first event. They run on the network thread, so keep them short:

```python
device.on("connect", lambda: print("connected"))
device.on("offline", lambda: print("offline"))

@device.on("error")
def on_error(err):
    print(err)

device.connect()
device.connected  # bool
device.disconnect()  # IoTFlows sets the assets to UNKNOWN; you can connect() again later
```

`connect()` raises `IoTFlowsError` if the credentials are wrong or the broker can't be reached within `connect_timeout` (default 30 seconds).

## See also

- [`iotflows-mtconnect`](https://pypi.org/project/iotflows-mtconnect/): read execution state and part counts from an MTConnect agent, with a ready-to-run gateway to IoTFlows.
- [`@iotflows/device`](https://www.npmjs.com/package/@iotflows/device): the same client for Node.js.

## Development

```bash
pip install -e ".[test]"
pytest                                                                     # offline unit tests
IOTFLOWS_USERNAME=dev_... IOTFLOWS_PASSWORD=... python tests/live.py        # publishes real data
```

To build a client in another language, see [PROTOCOL.md](./PROTOCOL.md).

## License

Apache-2.0
