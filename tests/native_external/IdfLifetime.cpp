#include <mqtt_agent/Agent.h>
#include <espos/TaskScheduler.h>
#include "../mqtt/ScriptedBroker.h"
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string_view>
#include <thread>

namespace {
std::atomic<unsigned> checks{};
#define CHECK(x) do{++checks;if(!(x)){std::fprintf(stderr,"%s:%d: %s\n",__FILE__,__LINE__,#x);std::exit(1);}}while(0)
template<class Predicate>bool wait(Predicate predicate){const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(3);
    while(!predicate()){if(std::chrono::steady_clock::now()>until)return false;std::this_thread::sleep_for(std::chrono::milliseconds(1));}return true;}
class Broker final:public mqtt::Transport {
public:
    ScriptedBroker protocol;std::atomic<bool> hold{},blocked{};
    std::int32_t send(mqtt::Bytes bytes)noexcept override{if(hold){blocked=true;return 0;}return protocol.send(bytes);}
    std::int32_t receive(std::span<std::uint8_t> bytes)noexcept override{return protocol.receive(bytes);}
    bool secure()const noexcept override{return true;}
    void close()noexcept override{protocol.close();}
};
void connect(mqtt::Client& client,Broker& broker){mqtt::ConnectOptions options;options.clientId="agent-idf-lifetime";options.timeoutMs=200;CHECK(client.connect(broker,options));}
struct Replies {
    std::atomic<unsigned> completed{},cancelled{};
    mqtt_agent::Agent* self{};std::atomic<bool> deadlock{},callback_done{};
    static void callback(void* context,const mqtt_agent::Completion& result)noexcept {
        auto& replies=*static_cast<Replies*>(context);
        ++replies.completed;if(result.error==mqtt_agent::Error::Cancelled)++replies.cancelled;
        if(replies.self){replies.deadlock=replies.self->stop(0).error==mqtt_agent::Error::WouldDeadlock;replies.callback_done=true;}
    }
};
mqtt_agent::Config config(Replies& replies){mqtt_agent::Config settings;settings.pollIntervalMs=1;settings.completion=Replies::callback;settings.context=&replies;return settings;}
void create_failure(){
    Broker broker;mqtt::Client client;connect(client,broker);
    {mqtt_agent::Agent agent;idf_fixture::create_error=ESP_ERR_NO_MEM;const auto failed=agent.start(client);
        CHECK(failed.error==mqtt_agent::Error::WorkerFailure && failed.nativeError==ESP_ERR_NO_MEM);
        CHECK(client.connected() && idf_fixture::counters.live_records==0);CHECK(agent.status().state==mqtt_agent::State::Stopped);
        CHECK(agent.publish("no-worker",{}).error==mqtt_agent::Error::NotRunning);
        CHECK(agent.stop());CHECK(agent.start(client));CHECK(agent.stop(1000));CHECK(broker.protocol.closed);}
    CHECK(idf_fixture::counters.live_mutexes==0);
}
void early_stop(){
    // Positive control proves the scheduler fixture would skip a callback if
    // Agent incorrectly requested native stop before its own entry/cleanup.
    idf_fixture::block_entry(true);std::atomic<bool> called{};espos::TaskId control{};
    CHECK(espos::TaskScheduler::instance().create({"skip-control",4096,1,tskNO_AFFINITY},
        [](espos::TaskContext&,void* context){static_cast<std::atomic<bool>*>(context)->store(true);},&called,control)==ESP_OK);
    CHECK(espos::TaskScheduler::instance().request_stop(control)==ESP_OK);idf_fixture::allow_entry();
    CHECK(espos::TaskScheduler::instance().join(control,2000)==ESP_OK);
    CHECK(espos::TaskScheduler::instance().release(control)==ESP_OK);CHECK(!called && idf_fixture::counters.skipped==1);
    const auto requests_before=idf_fixture::counters.requests.load();
    Broker broker;mqtt::Client client;Replies replies;connect(client,broker);idf_fixture::block_entry(true);
    {mqtt_agent::Agent agent;CHECK(agent.start(client,config(replies)));
        for(unsigned n=0;n<3;++n)CHECK(agent.publish("pending",{}));
        agent.requestStop();CHECK(idf_fixture::counters.requests==requests_before);
        CHECK(agent.stop(0).error==mqtt_agent::Error::Timeout);CHECK(idf_fixture::counters.requests==requests_before);
        CHECK(client.connected() && agent.status().queued==3 && idf_fixture::counters.live_records==1);
        idf_fixture::allow_entry();CHECK(agent.stop(2000));
        CHECK(idf_fixture::counters.entered==1 && idf_fixture::counters.skipped==1);
        CHECK(replies.cancelled==3 && replies.completed==3);CHECK(agent.status().state==mqtt_agent::State::Stopped);
        CHECK(broker.protocol.closed && broker.protocol.publishes==0);}
    CHECK(idf_fixture::counters.live_records==0 && idf_fixture::counters.live_mutexes==0);
}
void join_failure(){
    Broker broker;mqtt::Client client;connect(client,broker);idf_fixture::block_entry(true);
    {mqtt_agent::Agent agent;CHECK(agent.start(client));idf_fixture::join_error=ESP_FAIL;
        const auto failed=agent.stop(0);CHECK(failed.error==mqtt_agent::Error::WorkerFailure && failed.nativeError==ESP_FAIL);
        CHECK(agent.start(client).error==mqtt_agent::Error::Busy);CHECK(idf_fixture::counters.live_records==1 && client.connected());
        idf_fixture::allow_entry();CHECK(agent.stop(2000));CHECK(broker.protocol.closed);}
    CHECK(idf_fixture::counters.live_records==0 && idf_fixture::counters.live_mutexes==0);
}
void release_failure(){
    Broker broker;mqtt::Client client;connect(client,broker);
    {mqtt_agent::Agent agent;CHECK(agent.start(client));idf_fixture::release_error=ESP_FAIL;
        const auto failed=agent.stop(2000);CHECK(failed.error==mqtt_agent::Error::WorkerFailure && failed.nativeError==ESP_FAIL);
        CHECK(agent.status().state==mqtt_agent::State::Stopped && idf_fixture::counters.live_records==1);
        CHECK(agent.start(client).error==mqtt_agent::Error::Busy);CHECK(agent.publish("late",{}).error==mqtt_agent::Error::NotRunning);
        CHECK(agent.stop(1000));CHECK(idf_fixture::counters.live_records==0);CHECK(broker.protocol.closed);}
    CHECK(idf_fixture::counters.live_mutexes==0);
}
void timeout(){
    Broker broker;mqtt::Client client;Replies replies;connect(client,broker);broker.hold=true;
    {mqtt_agent::Agent agent;CHECK(agent.start(client,config(replies)));CHECK(agent.publish("blocked",{},mqtt::QoS::AtMostOnce,false,2000));
        CHECK(wait([&]{return broker.blocked.load();}));CHECK(agent.publish("cancel-me",{}));
        CHECK(agent.stop(0).error==mqtt_agent::Error::Timeout);CHECK(idf_fixture::counters.requests>=1);
        CHECK(idf_fixture::counters.live_records==1 && idf_fixture::counters.live_mutexes==1);
        CHECK(agent.start(client).error==mqtt_agent::Error::Busy);broker.hold=false;CHECK(agent.stop(3000));
        CHECK(replies.completed==2 && replies.cancelled==1);CHECK(broker.protocol.closed);}
    CHECK(idf_fixture::counters.live_records==0 && idf_fixture::counters.live_mutexes==0);
}
void callback(){
    Broker broker;mqtt::Client client;Replies replies;connect(client,broker);
    {mqtt_agent::Agent agent;replies.self=&agent;CHECK(agent.start(client,config(replies)));CHECK(agent.publish("self-stop",{}));
        CHECK(wait([&]{return replies.callback_done.load();}));CHECK(replies.deadlock);
        CHECK(idf_fixture::counters.requests>=1);CHECK(agent.stop(2000));CHECK(broker.protocol.closed);}
    CHECK(idf_fixture::counters.live_records==0 && idf_fixture::counters.live_mutexes==0);
}
}
int main(int argc,char** argv){CHECK(argc==2);const std::string_view scenario=argv[1];
    if(scenario=="create_failure")create_failure();else if(scenario=="early_stop")early_stop();else if(scenario=="join_failure")join_failure();
    else if(scenario=="release_failure")release_failure();else if(scenario=="timeout")timeout();else if(scenario=="callback")callback();else CHECK(false);
    std::printf("MQTT_AGENT_IDF_%.*s_PASS %u checks\n",static_cast<int>(scenario.size()),scenario.data(),checks.load());
}
