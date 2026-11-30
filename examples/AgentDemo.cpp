#include "AgentDemo.h"
#ifdef ESP_PLATFORM
#include <esp_log.h>
#else
#include <cstdio>
#endif

namespace example {
namespace {
mqtt_agent::Agent agent;
void completed(void*,const mqtt_agent::Completion& reply) noexcept {
    const auto error=mqtt_agent::errorName(reply.error);
#ifdef ESP_PLATFORM
    ESP_LOGI("mqtt_commands","Command %llu: %.*s (MQTT %u)",
        static_cast<unsigned long long>(reply.commandId),static_cast<int>(error.size()),error.data(),
        static_cast<unsigned>(reply.result.error));
#else
    std::printf("Command %llu: %.*s (MQTT %u)\n",static_cast<unsigned long long>(reply.commandId),
        static_cast<int>(error.size()),error.data(),static_cast<unsigned>(reply.result.error));
#endif
}
}
mqtt_agent::Result start_mqtt_commands(mqtt::Client& client) noexcept {
    mqtt_agent::Config config;config.completion=completed;
    const auto started=agent.start(client,config);if(!started)return started;
    const auto queued=agent.subscribe("espos/demo/in",mqtt::QoS::AtLeastOnce);
    if(!queued){(void)agent.stop();return queued;}
    return started;
}
mqtt_agent::Result publish_mqtt_reply(mqtt::Bytes bytes) noexcept {
    return agent.publish("espos/demo/out",bytes,mqtt::QoS::AtLeastOnce);
}
mqtt_agent::Result stop_mqtt_commands(std::uint32_t timeout_ms) noexcept {return agent.stop(timeout_ms);}
} // namespace example
