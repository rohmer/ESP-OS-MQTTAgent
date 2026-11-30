# MQTT command worker example

Enable MQTT Agent in Project Creator. Copy `AgentDemo.h/.cpp` into the application
and compile `AgentDemo.cpp` with an `mqtt_agent` dependency. Open a transport and
connect the client using the [MQTT example](../mqtt/README.md), then call:

```cpp
auto result = example::start_mqtt_commands(client);
if (!result) { /* report mqtt_agent::errorName(result.error) */ }
```

To reply to received payloads, register this callback when connecting the client:

```cpp
void received(void*, const mqtt::Message& message) noexcept {
    const auto queued = example::publish_mqtt_reply(message.payload);
    // The queue copies payload bytes before returning. Handle QueueFull.
}
```

The worker subscribes to `espos/demo/in` and publishes replies to `espos/demo/out`.
Use binary payloads of at most 1024 bytes. Client/transport storage must remain
alive. After `start_mqtt_commands`, no other task should use the client directly.
Messages can arrive during initial connection, before the agent starts; an early
reply request returns NotRunning and the application chooses whether to retry.

Before destroying or reconnecting the client, call `stop_mqtt_commands` from an
external application task. On Timeout, retain every object and retry later.
Callbacks may queue work and request cooperative cancellation; they must not
destroy owners or block waiting for themselves. The worker prints completion
IDs and status, never credentials or payload contents.

Example component declaration:

```cmake
idf_component_register(SRCS main.cpp AgentDemo.cpp PRIV_REQUIRES mqtt_agent)
target_compile_features(${COMPONENT_LIB} PRIVATE cxx_std_20)
```

See [MQTT Agent](../docs/mqtt-agent.md) for queue limits and ownership.
