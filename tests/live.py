# Live smoke test against IoTFlows. Publishes real data to the device's first asset.
#   IOTFLOWS_USERNAME=dev_... IOTFLOWS_PASSWORD=... python tests/live.py
import os
import sys
import time
from datetime import datetime, timezone

from iotflows_device import Execution, IoTFlowsDevice

device = IoTFlowsDevice(username=os.environ["IOTFLOWS_USERNAME"], password=os.environ["IOTFLOWS_PASSWORD"])
device.connect()
print("connected; assets:", [a.custom_name for a in device.assets])

# Echo our own messages back to confirm the broker accepted and routed them.
received = []
device._client.on_message = lambda client, userdata, msg: received.append(
    f"{msg.topic.split('/')[-1]} {msg.payload.decode()}"
)
device._client.subscribe(f"{device.base_topic}/#", qos=0)
time.sleep(1)

asset = device.assets[0]
asset.execution(Execution.RUNNING)
asset.count(1, part_name="SDK Test Part")
asset.metric({"temperature": 72.5, "vibration": 0.12}, timestamp=datetime.now(timezone.utc))
time.sleep(2)

print(f'echoed from "{asset.custom_name}":\n  ' + "\n  ".join(received))
device.disconnect()
if len(received) != 3:
    sys.exit(f"expected 3 echoed messages, got {len(received)}")
print("OK")
