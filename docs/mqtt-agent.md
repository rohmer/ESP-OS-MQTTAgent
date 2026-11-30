# MQTT Agent

Enable **MQTT Agent** under Project Creator's ESP-OS Libraries. This also includes
MQTT, Grasp and Task Scheduler. Its library-only mode creates no broker connection
or boot worker. The separate [automatic startup setup](mqtt-startup.md) can
connect a configured broker after Wi-Fi and manage reconnection.
[MQTT](mqtt.md) supplies the protocol client and transport;
the agent gives that connected client one owner and accepts commands from other
application tasks, UI callbacks and MQTT callbacks.

## Start and submit

```cpp
#include <mqtt_agent/Agent.h>

static mqtt_agent::Agent agent;

void completed(void*, const mqtt_agent::Completion& reply) noexcept {
    // Runs on the agent worker. Inspect both reply.error and reply.result.
    // Publish/subscribe enqueue and requestStop() are safe here.
}

mqtt_agent::Result start_commands(mqtt::Client& connected_client) {
    mqtt_agent::Config options;
    options.completion = completed;
    options.pollIntervalMs = 20;
    return agent.start(connected_client, options);
}

void send_temperature() {
    static constexpr std::uint8_t payload[] = {'2', '1', '.', '5'};
    const auto queued = agent.publish("panel/temperature", payload,
                                      mqtt::QoS::AtLeastOnce);
    // queued.commandId identifies the later Completion. The queue owns a copy.
    if (!queued) { /* handle QueueFull, NotRunning or invalid arguments */ }
}
```

Open a transport and call `mqtt::Client::connect` before `Agent::start`. After a
successful start, use only the agent until `stop` joins successfully. The client,
transport, message callback and completion context must all remain alive. The
agent neither allocates nor destroys the borrowed client/transport objects.

Enqueue accepts a command; it does not confirm broker delivery. Completion
contains the command ID, operation, agent error and exact MQTT result, including
the broker packet ID. QoS 1 completes after the matching PUBACK/SUBACK/UNSUBACK.
QoS 0 confirms sending, not receipt by the broker. Message delivery remains
subject to MQTT's QoS semantics.

## Bounds and behavior

| Resource | Bound/default |
| --- | --- |
| Waiting commands | 8, plus one executing command |
| Topic/filter | 1–255 bytes, copied |
| Publish payload | 0–1024 bytes, binary-safe, copied |
| Command timeout | 1–120000 ms, default 3000 ms |
| Poll interval | 1–1000 ms, default 20 ms |
| ESP-IDF worker stack | 12288 bytes, configurable; measure callback high-water usage |
| Disconnect timeout | 1000 ms by default |

The queue never waits for free space. `QueueFull` leaves caller data untouched;
retry or apply an application drop/coalescing policy. The worker invokes one
command at a time and services incoming messages and keepalive between commands.
ESP-IDF command latency can include one poll interval. Protocol syntax checks
also happen in the client; an accepted malformed topic can complete with an
MQTT argument error. QoS 2 is unsupported.

Grasp owns the small internal control object and the bounded queue allocation
using `PreferExternal`. Queue storage can fall back to internal RAM. The SDK
TaskScheduler owns its native task allocation/release. No global allocator is
overridden. Agent storage remains allocated across stop/restart and is released
when the owner is destroyed. A command's temporary payload copies are wiped
after use; do not treat payload storage as encrypted memory.

## Callbacks, stopping and reconnecting

MQTT message views expire when their callback returns. Enqueue copies them, so
an agent reply can be submitted directly from that callback. Callbacks execute
on the worker and must return promptly; post display work to the LVGL task.
Never call the underlying client's operations directly while the agent owns it.

`requestStop()` is nonblocking and callback-safe. It stops accepting commands.
An executing command can finish; pending commands complete as `Cancelled`.
`stop(timeoutMs)` requests this stop and joins/releases the worker. Calling it
on the worker requests cancellation but returns `WouldDeadlock`; an external
task must finish the join. Never delete the agent, client or transport from a
callback. Lifecycle calls require external serialization; enqueue, status and
requestStop can run concurrently while the owner remains alive.

If `stop` times out or native cleanup fails, it retains storage and borrowed
ownership. Retry from an external task and keep every borrowed object alive.
The destructor waits for a successful join; call `stop` explicitly when a bounded
shutdown is required. Deleting an owner from its own callback violates the
lifetime contract and aborts instead of leaving a worker using freed storage.

By default, stopping disconnects MQTT and closes its connection. Set
`disconnectOnStop=false` to return a connected client to its caller after join.
Network failure marks status `Failed` and completes waiting commands as
`ConnectionLost`. Reconnect is an application decision: stop/join, reopen the
transport, connect a fresh clean session, start the agent and resubscribe.
Commands and subscriptions are not replayed automatically across sessions.

## Example and verification

[AgentDemo](../examples/README.md) provides a reusable worker example.
The native suite uses the real MQTT client and private coreMQTT backend against
an independent broker fixture, covering copied data, acknowledgements, full
queues, cancellation, callback enqueue/self-stop, failed ACKs, repeated ownership
handoffs and destruction. Run:

```sh
cmake -S ESPOS/tests/mqtt_agent -B build/mqtt-agent-native -DCMAKE_BUILD_TYPE=Release
cmake --build build/mqtt-agent-native --config Release
ctest --test-dir build/mqtt-agent-native -C Release --output-on-failure
```

See the client guide for MQTT protocol/TLS references and supported limits.
