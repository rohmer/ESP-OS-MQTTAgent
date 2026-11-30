#pragma once
#include <mqtt/Mqtt.h>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace mqtt_agent {
inline constexpr std::size_t QueueCapacity=8, MaximumTopicBytes=255, MaximumPayloadBytes=1024;
using CommandId=std::uint64_t;
enum class Error {None, InvalidArgument, NoMemory, NotConnected, NotRunning, Busy, QueueFull,
                  Timeout, WorkerFailure, WouldDeadlock, Cancelled, ConnectionLost, MqttFailure};
struct Result {
    Error error{Error::None}; CommandId commandId{}; int nativeError{};
    [[nodiscard]] explicit operator bool() const noexcept {return error==Error::None;}
};
enum class Operation {Publish, Subscribe, Unsubscribe};
struct Completion {CommandId commandId{};Operation operation{};Error error{Error::None};mqtt::Result result{};};
// Invoked on the agent worker, outside queue locks. May enqueue or requestStop.
// Never destroy the Agent/Client/transport here; blocking stop returns WouldDeadlock.
using CompletionCallback=void(*)(void*,const Completion&) noexcept;
struct Config {
    std::uint32_t pollIntervalMs{20}; // 1..1000; incoming messages/keepalive are serviced regularly.
    std::uint32_t stackBytes{12288}; // ESP-IDF TaskScheduler bytes; measure your callback workload.
    std::uint32_t priority{1};
    bool disconnectOnStop{true};
    std::uint32_t disconnectTimeoutMs{1000};
    CompletionCallback completion{};void* context{};
};
enum class State {Stopped, Running, StopRequested, Failed};
struct Status {
    State state{State::Stopped};bool connected{};std::size_t queued{};
    std::uint64_t accepted{},completed{},cancelled{};mqtt::Result lastResult{};
};
struct AgentImpl;
// A single worker owns an already-connected, borrowed Client. After start,
// exclusively use this queue until stop joins successfully. No automatic reconnect.
// Lifecycle calls are externally serialized. Enqueue/status/requestStop may run
// concurrently, including from the Client's message callback. No method is ISR safe.
// Client, transport and callback contexts must outlive a successful stop/join.
class Agent final {
    std::atomic<AgentImpl*> impl_{nullptr};
public:
    Agent() noexcept=default;
    ~Agent() noexcept; // Joins; do not destroy while another caller uses this object.
    Agent(const Agent&)=delete;Agent& operator=(const Agent&)=delete;
    [[nodiscard]] Result start(mqtt::Client&,const Config& config={}) noexcept;
    // Payload and topic/filter are copied before returning; zero wait for space.
    // Acceptance is not a broker acknowledgement; inspect completion.result.
    [[nodiscard]] Result publish(std::string_view,mqtt::Bytes,mqtt::QoS=mqtt::QoS::AtMostOnce,
                                 bool retain=false,std::uint32_t timeoutMs=3000) noexcept;
    [[nodiscard]] Result subscribe(std::string_view,mqtt::QoS=mqtt::QoS::AtMostOnce,
                                   std::uint32_t timeoutMs=3000) noexcept;
    [[nodiscard]] Result unsubscribe(std::string_view,std::uint32_t timeoutMs=3000) noexcept;
    void requestStop() noexcept;
    // Timeout retains all live storage and borrowed ownership; retry stop later.
    // UINT32_MAX waits indefinitely. Pending commands complete as Cancelled.
    [[nodiscard]] Result stop(std::uint32_t timeoutMs=5000) noexcept;
    [[nodiscard]] Status status() const noexcept;
};
[[nodiscard]] std::string_view errorName(Error) noexcept;
} // namespace mqtt_agent
