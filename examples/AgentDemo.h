#pragma once
#include <mqtt_agent/Agent.h>

namespace example {
// The connected client/transport and its message callback must outlive stop.
[[nodiscard]] mqtt_agent::Result start_mqtt_commands(mqtt::Client&) noexcept;
[[nodiscard]] mqtt_agent::Result publish_mqtt_reply(mqtt::Bytes) noexcept;
[[nodiscard]] mqtt_agent::Result stop_mqtt_commands(std::uint32_t timeout_ms=5000) noexcept;
} // namespace example
