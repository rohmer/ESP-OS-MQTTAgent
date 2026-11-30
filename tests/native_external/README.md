# MQTT Agent tests

Build with a C++20 compiler and CMake:

```sh
cmake -S ESPOS/tests/mqtt_agent -B build/mqtt-agent-native -DCMAKE_BUILD_TYPE=Release
cmake --build build/mqtt-agent-native --config Release
ctest --test-dir build/mqtt-agent-native -C Release --output-on-failure
```

The actual Agent and MQTT client exchange MQTT 3.1.1 frames with an independent,
thread-safe broker fixture. Cases cover queue copies, QoS acknowledgements,
full queues, stop timeout/retry, cancellation, callback enqueue and self-stop,
lost connections, repeated restart, and joining before destruction. Protocol
connections stay local to the test fixture; no external broker or device is used.

Six additional [SDK lifetime cases](SDK_LIFETIME.md) compile the real ESP_PLATFORM
Agent branch against controlled TaskScheduler/FreeRTOS contracts, testing partial
creation, early cancellation, timeout and failed join/release ownership.
