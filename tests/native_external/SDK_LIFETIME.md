# MQTT Agent SDK ownership contracts

The `mqtt_agent_idf_lifetime` executable compiles the **actual production
`Agent.cpp` ESP_PLATFORM branch**. It links the real MQTT client, private
coreMQTT and Grasp, plus the existing independent ScriptedBroker. A narrow
TaskScheduler/FreeRTOS API-contract fixture supplies deterministic delayed task
entry and create/join/release failures. This is a lifecycle fixture, not a
replacement FreeRTOS implementation or physical scheduler timing benchmark.

Six cases cover failed task creation with safe retry; stop before first worker
entry; failed join retaining the native record/borrowed ownership; failed release
retaining restart exclusion; timeout with a real pending MQTT operation; and
callback self-stop rejecting a blocking join with `WouldDeadlock`.

The delayed-entry test first runs a positive control that stops a scheduler task
before entry and verifies its callback is skipped, matching the production
TaskScheduler contract. It then proves Agent's entered guard avoids that native
stop, lets its cleanup callback run, cancels pending commands and disconnects the
client. Failed joins/releases/timeouts retain task/control storage until a later
successful stop. Native record and mutex counters return to zero in every case.

Run these with the existing six portable Agent protocol/queue tests:

```sh
cmake -S ESPOS/tests/mqtt_agent -B build/mqtt-agent-native -DCMAKE_BUILD_TYPE=Release
cmake --build build/mqtt-agent-native --config Release
ctest --test-dir build/mqtt-agent-native -C Release --output-on-failure
```

The separate ESP-IDF 6.1.1 build checks real SDK headers, TaskScheduler and link
integration. These host tests send no LAN traffic and do not flash hardware.
