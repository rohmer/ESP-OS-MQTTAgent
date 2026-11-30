# MQTT Agent

Optional ESP-OS C++20 worker that serializes calls to a connected `mqtt::Client`.
Eight commands own copied topic/payload data. Completion and message callbacks
can enqueue work or request a cooperative stop without reentering the client.

See [documentation](docs/mqtt-agent.md), [examples](../../examples/mqtt_agent)
and [native tests](../../tests/mqtt_agent). ESP-IDF builds use TaskScheduler;
desktop verification uses one standard worker thread. Grasp owns agent storage.
