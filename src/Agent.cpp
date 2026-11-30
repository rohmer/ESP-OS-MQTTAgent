#include <mqtt_agent/Agent.h>
#include <grasp/Allocation.h>
#include <grasp/Buffer.h>
#include <array>
#include <cstring>
#include <cstdlib>
#include <limits>
#include <memory>
#include <mutex>
#ifdef ESP_PLATFORM
#include <espos/TaskScheduler.h>
#else
#include <chrono>
#include <condition_variable>
#include <thread>
#endif

namespace mqtt_agent {
namespace {
#ifdef ESP_PLATFORM
class Mutex {
    StaticSemaphore_t storage_{};
    SemaphoreHandle_t handle_{xSemaphoreCreateMutexStatic(&storage_)};
public:
    ~Mutex(){if(handle_)vSemaphoreDelete(handle_);}
    void lock(){while(xSemaphoreTake(handle_,portMAX_DELAY)!=pdTRUE){}}
    void unlock(){(void)xSemaphoreGive(handle_);}
};
#else
using Mutex=std::mutex;
#endif
struct Command {
    CommandId id{};Operation operation{};mqtt::QoS qos{};bool retain{};
    std::uint32_t timeoutMs{};std::size_t topicBytes{},payloadBytes{};
    std::array<char,MaximumTopicBytes+1> topic{};
    std::array<std::uint8_t,MaximumPayloadBytes> payload{};
};
void erase(void* memory,std::size_t bytes) noexcept {
    auto* cursor=static_cast<volatile unsigned char*>(memory);while(bytes--)*cursor++=0;
}
thread_local AgentImpl* currentWorker=nullptr;
}
struct AgentImpl {
    Mutex mutex;
    grasp::Buffer storage{sizeof(Command)*QueueCapacity,grasp::Placement::PreferExternal};
    mqtt::Client* client{};Config config{};Status status{};
    std::size_t first{},count{};CommandId nextId{1};
    std::atomic<bool> stopping{false},entered{false};bool accepting{},finished{true};
#ifdef ESP_PLATFORM
    std::atomic<espos::TaskId> taskId{espos::invalid_task_id};
#else
    std::thread worker;std::condition_variable changed;
#endif
    AgentImpl(){if(storage.size())for(std::size_t i=0;i<QueueCapacity;++i)std::construct_at(storage.data<Command>()+i);}
    ~AgentImpl(){if(storage.size())erase(storage.data(),storage.size());}
    Command& command(std::size_t i){return storage.data<Command>()[i];}
    void complete(const Command& command,Error error,mqtt::Result result) noexcept {
        {
            std::lock_guard lock(mutex);
            if(error==Error::Cancelled || error==Error::ConnectionLost)++status.cancelled;
            else ++status.completed;
            status.lastResult=result;
        }
        if(config.completion)config.completion(config.context,{command.id,command.operation,error,result});
    }
    bool take(Command& output,bool cancel=false) noexcept {
        std::lock_guard lock(mutex);
        if(!count || (!cancel && stopping.load()))return false;
        output=command(first);erase(&command(first),sizeof(Command));
        first=(first+1)%QueueCapacity;--count;status.queued=count;return true;
    }
    void run(
#ifdef ESP_PLATFORM
        espos::TaskContext& task
#endif
    ) noexcept {
        currentWorker=this;
        entered=true;
        bool failed=false;mqtt::Result last{};
        Command work{};
        while(!stopping.load()) {
            if(!client->connected()){last={mqtt::Error::NotConnected};failed=true;break;}
            if(take(work)) {
                const std::string_view topic{work.topic.data(),work.topicBytes};
                switch(work.operation) {
                case Operation::Publish:last=client->publish(topic,{work.payload.data(),work.payloadBytes},work.qos,work.retain,work.timeoutMs);break;
                case Operation::Subscribe:last=client->subscribe(topic,work.qos,work.timeoutMs);break;
                case Operation::Unsubscribe:last=client->unsubscribe(topic,work.timeoutMs);break;
                }
                complete(work,last?Error::None:Error::MqttFailure,last);erase(&work,sizeof(work));
                if(!client->connected()){failed=true;break;}
            }
            if(stopping.load())break;
            last=client->poll(0);
            if(!last){failed=true;break;}
            {
                std::lock_guard lock(mutex);status.connected=client->connected();
            }
#ifdef ESP_PLATFORM
            if(!task.delay(pdMS_TO_TICKS(config.pollIntervalMs)?pdMS_TO_TICKS(config.pollIntervalMs):1))break;
#else
            std::unique_lock lock(mutex);
            changed.wait_for(lock,std::chrono::milliseconds(config.pollIntervalMs),[&]{return stopping.load()||count;});
#endif
        }
        {
            std::lock_guard lock(mutex);accepting=false;
        }
        while(take(work,true)) {complete(work,failed?Error::ConnectionLost:Error::Cancelled,
            failed?last:mqtt::Result{mqtt::Error::NotConnected});erase(&work,sizeof(work));}
        if(config.disconnectOnStop && client->connected()) {
            const auto result=client->disconnect(config.disconnectTimeoutMs);
            if(!result){last=result;failed=true;}
        }
        {
            std::lock_guard lock(mutex);finished=true;status.connected=client->connected();
            status.state=failed?State::Failed:State::Stopped;status.lastResult=last;
        }
        currentWorker=nullptr;
#ifndef ESP_PLATFORM
        changed.notify_all();
#endif
    }
};
namespace {
Result enqueue(AgentImpl* impl,Operation operation,std::string_view topic,mqtt::Bytes payload,
               mqtt::QoS qos,bool retain,std::uint32_t timeout) noexcept {
    if(topic.empty()||topic.size()>MaximumTopicBytes||topic.find('\0')!=topic.npos||payload.size()>MaximumPayloadBytes||
       timeout<1||timeout>120000||(qos!=mqtt::QoS::AtMostOnce&&qos!=mqtt::QoS::AtLeastOnce))return {Error::InvalidArgument};
    if(!impl)return {Error::NotRunning};
    std::lock_guard lock(impl->mutex);
    if(!impl->accepting)return {Error::NotRunning};
    if(impl->count==QueueCapacity)return {Error::QueueFull};
    if(impl->nextId==0)return {Error::Busy};
    auto& command=impl->command((impl->first+impl->count)%QueueCapacity);
    command={};command.id=impl->nextId++;command.operation=operation;command.qos=qos;
    command.retain=retain;command.timeoutMs=timeout;command.topicBytes=topic.size();command.payloadBytes=payload.size();
    std::memcpy(command.topic.data(),topic.data(),topic.size());
    if(!payload.empty())std::memcpy(command.payload.data(),payload.data(),payload.size());
    ++impl->count;++impl->status.accepted;impl->status.queued=impl->count;
#ifndef ESP_PLATFORM
    impl->changed.notify_one();
#endif
    return {Error::None,command.id};
}
}
Agent::~Agent() noexcept {
    auto* impl=impl_.load();if(!impl)return;
    if(currentWorker==impl || !stop(std::numeric_limits<std::uint32_t>::max()))std::abort();
    std::destroy_at(impl);grasp::free(impl);
}
Result Agent::start(mqtt::Client& client,const Config& config) noexcept {
    if(!config.pollIntervalMs||config.pollIntervalMs>1000||config.stackBytes<4096||config.stackBytes>262144||
       !config.disconnectTimeoutMs||config.disconnectTimeoutMs>120000)return {Error::InvalidArgument};
    auto* impl=impl_.load();
    if(impl && currentWorker==impl)return {Error::Busy};
    if(!impl) {
        auto* memory=grasp::allocate(sizeof(AgentImpl),grasp::Placement::Internal);if(!memory)return {Error::NoMemory};
#ifdef ESP_PLATFORM
        impl=std::construct_at(static_cast<AgentImpl*>(memory));
#else
        try{impl=std::construct_at(static_cast<AgentImpl*>(memory));}catch(...){grasp::free(memory);return {Error::NoMemory};}
#endif
        if(!impl->storage.size()){std::destroy_at(impl);grasp::free(impl);return {Error::NoMemory};}
        impl_.store(impl);
    }
    std::lock_guard lock(impl->mutex);
#ifdef ESP_PLATFORM
    if(impl->taskId.load()!=espos::invalid_task_id)return {Error::Busy};
#else
    if(impl->worker.joinable())return {Error::Busy};
#endif
    if(!client.connected())return {Error::NotConnected};
    impl->client=&client;impl->config=config;impl->stopping=false;impl->entered=false;impl->accepting=true;impl->finished=false;
    impl->status={};impl->status.state=State::Running;impl->status.connected=true;impl->first=impl->count=0;
#ifdef ESP_PLATFORM
    espos::TaskId id{};
    const auto created=espos::TaskScheduler::instance().create({"mqtt_agent",config.stackBytes,
        static_cast<UBaseType_t>(config.priority),tskNO_AFFINITY},[](espos::TaskContext& task,void* context){
            static_cast<AgentImpl*>(context)->run(task);
        },impl,id);
    if(created!=ESP_OK){impl->accepting=false;impl->finished=true;impl->status.state=State::Stopped;return {Error::WorkerFailure,0,created};}
    impl->taskId=id;
#else
    try{impl->worker=std::thread([impl]{impl->run();});}
    catch(...){impl->accepting=false;impl->finished=true;impl->status.state=State::Stopped;return {Error::WorkerFailure};}
#endif
    return {};
}
Result Agent::publish(std::string_view topic,mqtt::Bytes payload,mqtt::QoS qos,bool retain,std::uint32_t timeout) noexcept {
    return enqueue(impl_.load(),Operation::Publish,topic,payload,qos,retain,timeout);
}
Result Agent::subscribe(std::string_view topic,mqtt::QoS qos,std::uint32_t timeout) noexcept {
    return enqueue(impl_.load(),Operation::Subscribe,topic,{},qos,false,timeout);
}
Result Agent::unsubscribe(std::string_view topic,std::uint32_t timeout) noexcept {
    return enqueue(impl_.load(),Operation::Unsubscribe,topic,{},mqtt::QoS::AtMostOnce,false,timeout);
}
void Agent::requestStop() noexcept {
    auto* impl=impl_.load();if(!impl)return;
#ifdef ESP_PLATFORM
    espos::TaskId id{};
#endif
    {
        std::lock_guard lock(impl->mutex);impl->accepting=false;impl->stopping=true;
        if(!impl->finished)impl->status.state=State::StopRequested;
#ifdef ESP_PLATFORM
        // TaskScheduler may skip a callback stopped before its first entry.
        // Let that first entry run our cleanup; only wake an entered worker.
        if(impl->entered.load())id=impl->taskId.load();
#endif
    }
#ifdef ESP_PLATFORM
    if(id!=espos::invalid_task_id)(void)espos::TaskScheduler::instance().request_stop(id);
#else
    impl->changed.notify_all();
#endif
}
Result Agent::stop(std::uint32_t timeout) noexcept {
    auto* impl=impl_.load();if(!impl)return {};
    requestStop();if(currentWorker==impl)return {Error::WouldDeadlock};
#ifdef ESP_PLATFORM
    const auto id=impl->taskId.load();if(id==espos::invalid_task_id)return {};
    auto& scheduler=espos::TaskScheduler::instance();
    const auto ticks=timeout==std::numeric_limits<std::uint32_t>::max()?portMAX_DELAY:
        static_cast<TickType_t>((static_cast<std::uint64_t>(timeout)*configTICK_RATE_HZ+999)/1000);
    auto result=scheduler.join(id,ticks);if(result==ESP_ERR_TIMEOUT)return {Error::Timeout};
    if(result==ESP_OK)result=scheduler.release(id);
    if(result!=ESP_OK)return {Error::WorkerFailure,0,result};
    impl->taskId=espos::invalid_task_id;
#else
    {
        std::unique_lock lock(impl->mutex);
        if(!impl->worker.joinable())return {};
        if(timeout==std::numeric_limits<std::uint32_t>::max())impl->changed.wait(lock,[&]{return impl->finished;});
        else if(!impl->changed.wait_for(lock,std::chrono::milliseconds(timeout),[&]{return impl->finished;}))return {Error::Timeout};
    }
    impl->worker.join();
#endif
    return {};
}
Status Agent::status()const noexcept {
    auto* impl=impl_.load();if(!impl)return {};
    std::lock_guard lock(impl->mutex);return impl->status;
}
std::string_view errorName(Error error) noexcept {
    switch(error){
#define MQTT_AGENT_ERROR(name) case Error::name:return #name;
    MQTT_AGENT_ERROR(None) MQTT_AGENT_ERROR(InvalidArgument) MQTT_AGENT_ERROR(NoMemory) MQTT_AGENT_ERROR(NotConnected)
    MQTT_AGENT_ERROR(NotRunning) MQTT_AGENT_ERROR(Busy) MQTT_AGENT_ERROR(QueueFull) MQTT_AGENT_ERROR(Timeout)
    MQTT_AGENT_ERROR(WorkerFailure) MQTT_AGENT_ERROR(WouldDeadlock) MQTT_AGENT_ERROR(Cancelled)
    MQTT_AGENT_ERROR(ConnectionLost) MQTT_AGENT_ERROR(MqttFailure)
#undef MQTT_AGENT_ERROR
    }return "Unknown";
}
} // namespace mqtt_agent
