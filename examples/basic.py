# IOTFLOWS_USERNAME=dev_... IOTFLOWS_PASSWORD=... python examples/basic.py
import os
import time

from iotflows_device import Execution, IoTFlowsDevice

device = IoTFlowsDevice(
    username=os.environ["IOTFLOWS_USERNAME"],
    password=os.environ["IOTFLOWS_PASSWORD"],
)
device.connect()

asset = device.asset("Line 10")

# Set asset to running
asset.execution(Execution.RUNNING)
time.sleep(30)

# Set asset to stopped
asset.execution(Execution.STOPPED)
time.sleep(30)

# Increment production count by 3
asset.count(3)

# Publish some data points
asset.metric({"temperature": 72.5})

# Disconnect (Auto UNKNOWN state will be set to assets)
device.disconnect()
