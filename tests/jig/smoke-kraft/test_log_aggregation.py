#!/usr/bin/env python3
# Every `filtered*` transform of the aggregator has received events, except `filteredInvalidEvents`,
# which must have received none. Names every empty filter at once, so one run shows every container
# that lost its output.
import json
import subprocess

response = subprocess.run(
    [
        "grpcurl",
        "-plaintext",
        "-d",
        '{"limit": 100}',
        "kafka-vector-aggregator:8686",
        "vector.observability.v1.ObservabilityService/GetComponents",
    ],
    capture_output=True,
    text=True,
    check=True,
    timeout=20,
)
components = json.loads(response.stdout).get("components", [])
transforms = [
    c for c in components if c.get("componentType") == "COMPONENT_TYPE_TRANSFORM"
]

empty = []
per_container = 0
for transform in transforms:
    name = transform["componentId"]
    sent = transform["metrics"]["sentEventsTotal"]
    if name == "filteredInvalidEvents":
        assert sent is None or int(sent) == 0, f"{sent} invalid log events were sent"
    elif name.startswith("filtered"):
        per_container += 1
        if sent is None or int(sent) == 0:
            empty.append(name)

assert per_container > 0, "no per-container filter found in the aggregator"
assert not empty, "no events were sent in: " + ", ".join(sorted(empty))
print(f"{per_container} filters received events")
