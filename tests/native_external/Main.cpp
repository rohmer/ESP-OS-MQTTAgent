#include <mqtt_agent/Agent.h>
#include "../mqtt/ScriptedBroker.h"
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <stdexcept>
#include <thread>

namespace {
unsigned checks{};
#define CHECK(x) do{++checks;if(!(x))throw std::runtime_error(std::string("line ")+std::to_string(__LINE__)+": "+#x);}while(false)
template<class Predicate> bool wait(Predicate predicate){const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(4);while(!predicate()){if(std::chrono::steady_clock::now()>until)return false;std::this_thread::sleep_for(std::chrono::milliseconds(1));}return true;}
class Broker final:public mqtt::Transport {
    std::mutex auditMutex_;std::thread::id owner_{};
    void audit(){if(!auditing)return;std::lock_guard lock(auditMutex_);if(owner_==std::thread::id{})owner_=std::this_thread::get_id();else if(owner_!=std::this_thread::get_id())wrongThread=true;}
public:
    ScriptedBroker protocol;
    std::atomic<bool> hold{},blocked{},auditing{},wrongThread{};
    std::int32_t send(mqtt::Bytes bytes)noexcept override {audit();if(hold){blocked=true;return 0;}return protocol.send(bytes);}
    std::int32_t receive(std::span<std::uint8_t> bytes)noexcept override{audit();return protocol.receive(bytes);}
    bool secure()const noexcept override{return true;}
    void close()noexcept override{audit();protocol.close();}
    void resetAudit(){std::lock_guard lock(auditMutex_);owner_={};wrongThread=false;auditing=true;}
};
struct Replies {
    std::mutex mutex;std::condition_variable changed;std::vector<mqtt_agent::Completion> entries;
    mqtt_agent::Agent* stopOnCompletion{};std::atomic<bool> stoppedFromCallback{},deadlockRejected{};
    static void callback(void* context,const mqtt_agent::Completion& completion)noexcept {
        auto& self=*static_cast<Replies*>(context);
        {std::lock_guard lock(self.mutex);self.entries.push_back(completion);}
        if(self.stopOnCompletion){self.deadlockRejected=self.stopOnCompletion->stop(0).error==mqtt_agent::Error::WouldDeadlock;self.stoppedFromCallback=true;}
        self.changed.notify_all();
    }
    bool await(std::size_t size){std::unique_lock lock(mutex);return changed.wait_for(lock,std::chrono::seconds(4),[&]{return entries.size()>=size;});}
    std::vector<mqtt_agent::Completion> copy(){std::lock_guard lock(mutex);return entries;}
};
mqtt_agent::Config agentConfig(Replies& replies){mqtt_agent::Config config;config.pollIntervalMs=2;config.completion=Replies::callback;config.context=&replies;return config;}
void connect(mqtt::Client& client,Broker& broker,mqtt::MessageCallback callback=nullptr,void* context=nullptr){mqtt::ConnectOptions config;config.clientId="agent-test";config.timeoutMs=200;CHECK(client.connect(broker,config,callback,context));broker.resetAudit();}
void commands(){
    mqtt_agent::Agent agent;mqtt::Client client;Broker broker;Replies replies;
    CHECK(agent.publish("topic",{}).error==mqtt_agent::Error::NotRunning);
    CHECK(agent.start(client).error==mqtt_agent::Error::NotConnected);
    connect(client,broker);auto config=agentConfig(replies);CHECK(agent.start(client,config));
    CHECK(agent.start(client,config).error==mqtt_agent::Error::Busy);
    std::array<std::uint8_t,4> payload{0,1,2,255};
    auto a=agent.publish("copied/topic",payload,mqtt::QoS::AtLeastOnce);payload.fill(9);
    auto b=agent.subscribe("copied/+",mqtt::QoS::AtLeastOnce);auto c=agent.unsubscribe("copied/+");
    CHECK(a&&b&&c&&a.commandId<b.commandId&&b.commandId<c.commandId);CHECK(replies.await(3));CHECK(agent.stop());
    const auto entries=replies.copy();CHECK(entries.size()==3);for(const auto& entry:entries)CHECK(entry.error==mqtt_agent::Error::None&&entry.result);
    CHECK(broker.protocol.lastTopic=="copied/topic"&&broker.protocol.lastPayload==std::vector<std::uint8_t>({0,1,2,255}));
    CHECK(broker.protocol.subscriptions==1&&broker.protocol.unsubscriptions==1&&broker.protocol.closed&&!broker.wrongThread);
    CHECK(agent.status().accepted==3&&agent.status().completed==3&&agent.status().queued==0);
    CHECK(agent.publish("x",std::vector<std::uint8_t>(1025)).error==mqtt_agent::Error::InvalidArgument);
    CHECK(agent.subscribe(std::string(256,'a')).error==mqtt_agent::Error::InvalidArgument);
    CHECK(agent.publish("x",{},mqtt::QoS::AtMostOnce,false,0).error==mqtt_agent::Error::InvalidArgument);
    config.pollIntervalMs=0;CHECK(agent.start(client,config).error==mqtt_agent::Error::InvalidArgument);
}
void backpressure(){
    Broker broker;mqtt::Client client;mqtt_agent::Agent agent;Replies replies;connect(client,broker);broker.hold=true;
    CHECK(agent.start(client,agentConfig(replies)));CHECK(agent.publish("blocked",{},mqtt::QoS::AtMostOnce,false,2000));
    CHECK(wait([&]{return broker.blocked.load();}));
    for(std::size_t i=0;i<mqtt_agent::QueueCapacity;++i)CHECK(agent.publish("pending",{}));
    CHECK(agent.publish("overflow",{}).error==mqtt_agent::Error::QueueFull);
    CHECK(agent.stop(1).error==mqtt_agent::Error::Timeout);CHECK(agent.status().state==mqtt_agent::State::StopRequested);
    CHECK(agent.publish("late",{}).error==mqtt_agent::Error::NotRunning);
    broker.hold=false;CHECK(agent.stop(4000));CHECK(replies.await(9));
    const auto entries=replies.copy();std::size_t cancelled{};
    for(const auto& entry:entries)if(entry.error==mqtt_agent::Error::Cancelled)++cancelled;
    CHECK(cancelled==8&&agent.status().cancelled==8&&broker.protocol.closed&&!broker.wrongThread);
}
struct Incoming {
    mqtt_agent::Agent& agent;std::atomic<bool> called{},accepted{};
    static void callback(void* context,const mqtt::Message& message)noexcept {
        auto& self=*static_cast<Incoming*>(context);
        self.accepted=static_cast<bool>(self.agent.publish("callback/reply",message.payload));self.called=true;
    }
};
void callbacks(){
    Broker broker;mqtt::Client client;mqtt_agent::Agent agent;Replies replies;Incoming incoming{agent};
    connect(client,broker,Incoming::callback,&incoming);replies.stopOnCompletion=&agent;
    CHECK(agent.start(client,agentConfig(replies)));const std::array<std::uint8_t,2> data{8,9};broker.protocol.message("callback/event",data);
    CHECK(wait([&]{return incoming.called.load();}));CHECK(incoming.accepted);CHECK(replies.await(1));
    CHECK(wait([&]{return replies.stoppedFromCallback.load();}));CHECK(replies.deadlockRejected);CHECK(agent.stop(4000));
    CHECK(broker.protocol.lastTopic=="callback/reply"&&broker.protocol.lastPayload==std::vector<std::uint8_t>({8,9}));
    CHECK(!broker.wrongThread&&broker.protocol.closed);
}
void failure(){
    Broker broker;mqtt::Client client;mqtt_agent::Agent agent;Replies replies;connect(client,broker);broker.protocol.dropAcks=true;
    CHECK(agent.start(client,agentConfig(replies)));CHECK(agent.subscribe("timeout/#",mqtt::QoS::AtLeastOnce,30));
    CHECK(agent.publish("cancelled",{}));CHECK(replies.await(2));CHECK(agent.stop());
    const auto entries=replies.copy();CHECK(entries[0].error==mqtt_agent::Error::MqttFailure);
    CHECK(entries[0].result.error==mqtt::Error::Timeout);CHECK(entries[1].error==mqtt_agent::Error::ConnectionLost);
    CHECK(agent.status().state==mqtt_agent::State::Failed&&!agent.status().connected&&broker.protocol.closed);
}
void restart(){
    Broker broker;mqtt::Client client;mqtt_agent::Agent agent;Replies replies;connect(client,broker);
    auto config=agentConfig(replies);config.disconnectOnStop=false;mqtt_agent::CommandId previous{};
    for(unsigned i=0;i<20;++i){broker.auditing=false;broker.resetAudit();CHECK(agent.start(client,config));
        const auto result=agent.publish("restart",{});CHECK(result&&result.commandId>previous);previous=result.commandId;
        CHECK(replies.await(i+1));CHECK(agent.stop());CHECK(agent.status().connected&&!broker.wrongThread);}
    broker.auditing=false;CHECK(client.disconnect());CHECK(broker.protocol.publishes==20);
}
void destructor(){
    Broker broker;mqtt::Client client;Replies replies;connect(client,broker);
    {mqtt_agent::Agent agent;CHECK(agent.start(client,agentConfig(replies)));CHECK(agent.publish("scope",{}));CHECK(replies.await(1));}
    CHECK(broker.protocol.closed&&!broker.wrongThread);
    Broker earlyBroker;mqtt::Client earlyClient;connect(earlyClient,earlyBroker);
    {mqtt_agent::Agent early;CHECK(early.start(earlyClient));early.requestStop();CHECK(early.stop());CHECK(early.status().state==mqtt_agent::State::Stopped);}
    CHECK(earlyBroker.protocol.closed);
}
}
int main(int argc,char** argv){try{CHECK(argc==2);const std::string_view scenario=argv[1];if(scenario=="commands")commands();else if(scenario=="backpressure")backpressure();else if(scenario=="callbacks")callbacks();else if(scenario=="failure")failure();else if(scenario=="restart")restart();else if(scenario=="destructor")destructor();else CHECK(false);std::printf("MQTT Agent: %u checks passed\n",checks);}catch(const std::exception& error){std::fprintf(stderr,"MQTT Agent: %s\n",error.what());return 1;}}
