# IoTFlows Device Protocol

This is the language-neutral contract every IoTFlows device SDK implements (JS, Python, C++/ESP32, …).

## 1. Credentials

A device has a **username** (which is also its `device_uuid`, e.g. `dev_…`) and a **password**. The same pair is used for HTTP Basic Auth and for MQTT.

## 2. Fetch device info

```
GET https://api.iotflows.com/v1/devices/{device_uuid}
Authorization: Basic base64(username:password)
```

Response:

```json
{
  "data": {
    "organization_uuid": "92c2…",
    "base_publishing_topic": "v1/organizations/{org_uuid}/devices/{device_uuid}",
    "assets": [
      {
        "asset_uuid": "as_…",
        "asset_custom_identifier": "Line 10",
        "asset_custom_name": "Line 10",
        "machine_name": "Lidar",
        "machine_identifier": "generic_lidar"
      }
    ]
  }
}
```

A `401` response means the credentials are wrong.

## 3. MQTT connection

| Setting       | Value                                         |
|---------------|-----------------------------------------------|
| Host          | `mqtts.connections.iotflows.com`              |
| Port          | `443` (TLS)                                   |
| Protocol      | MQTT 5 (3.1.1 is also accepted)               |
| Client ID     | `{username}_{random hex}`                     |
| Username      | device username                               |
| Password      | device password                               |
| Clean session | `true`                                        |
| QoS / retain  | QoS 0, retain `false`                         |

The server handles connection state:
- **On connect:** all of the device's assets are set to `STOPPED`.
- **On disconnect:** all of the device's assets are set to `UNKNOWN`.

Clients don't need a Last Will message.

SDKs remember each asset's last execution state and re-send it 2 seconds after every connect and reconnect, so the server's reset to `STOPPED` doesn't hide a running machine. The delay lets the server finish handling the connect first. It's re-sent without a timestamp, because it's the state as of now.

## 4. Publishing

Topic: `{base_publishing_topic}/assets/{asset_uuid}/{action}`. The payload is JSON. `timestamp` is always optional and is an ISO 8601 UTC string.

SDKs validate everything before publishing. Because QoS 0 gives no server feedback, a bad message would otherwise be silently dropped:
- Execution states are an enum. Strings are matched case-insensitively and anything else is rejected.
- Unknown option names are rejected (e.g. `partName`), not ignored.
- Timestamps that don't parse are rejected.

### `execution`

```json
{ "execution": "RUNNING", "timestamp": "2026-11-30T12:00:00.000Z" }
```

`execution` is one of `RUNNING`, `STOPPED` or `UNKNOWN`.

### `count`

```json
{ "count": 1, "operation_uuid": "…", "part_name": "…", "operation_name": "…", "timestamp": "…" }
```

`count` is an integer that is **added** to the production count. Every other field is optional. The operation is resolved in this order:
1. `operation_uuid`
2. `part_name` and/or `operation_name` (looked up, or created)
3. the asset's currently selected operation
4. a new unnamed part operation

### `metric`

```json
{ "data": { "temperature": 72.5, "rpm": 1200 }, "timestamp": "…" }
```

`data` is a flat object. Each value is a finite number, a string or a boolean.

## 5. SDK surface (keep the same across languages)

```
Execution enum                 RUNNING | STOPPED | UNKNOWN
IoTFlowsDevice(username, password)
IoTFlowsDevice.connect()       fetch device info, then connect MQTT
IoTFlowsDevice.assets          list of Asset (after connect)
IoTFlowsDevice.asset(key)      lookup by asset_uuid, custom identifier, or custom name
                               (exact match first, then case/whitespace-insensitive)
IoTFlowsDevice.disconnect()
Asset.execution(Execution, timestamp?)
Asset.count(count, operation_uuid?, part_name?, operation_name?, timestamp?)
Asset.metric(data, timestamp?)
```
