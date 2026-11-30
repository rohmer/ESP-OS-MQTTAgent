#include <espos/TaskScheduler.h>
#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <thread>

namespace {
void require(bool value){if(!value){std::fputs("Invalid SDK fixture lifetime\n",stderr);std::abort();}}
}
SemaphoreHandle_t xSemaphoreCreateMutexStatic(StaticSemaphore_t* storage){require(storage && !storage->live);storage->live=true;++idf_fixture::counters.live_mutexes;return storage;}
void vSemaphoreDelete(SemaphoreHandle_t handle){require(handle && handle->live);handle->live=false;--idf_fixture::counters.live_mutexes;}
int xSemaphoreTake(SemaphoreHandle_t handle,TickType_t){require(handle && handle->live);handle->mutex.lock();return pdTRUE;}
int xSemaphoreGive(SemaphoreHandle_t handle){require(handle && handle->live);handle->mutex.unlock();return pdTRUE;}

namespace idf_fixture {
struct Record {
    std::mutex mutex;std::condition_variable changed;std::thread worker;
    espos::TaskFunction callback{};void* argument{};espos::TaskId id{};
    bool used{},entered{},allow{},stopping{},done{},joined{};
};
Counters counters;
std::atomic<int> create_error{},join_error{},release_error{};
std::mutex registry_mutex;
std::array<Record,4> records;
bool delayed{};
espos::TaskId next_id{1};
Record* find(espos::TaskId id){for(auto& record:records)if(record.used && record.id==id)return &record;return nullptr;}
void block_entry(bool value){std::lock_guard lock(registry_mutex);delayed=value;}
void allow_entry(){std::lock_guard registry(registry_mutex);for(auto& record:records)if(record.used){std::lock_guard lock(record.mutex);record.allow=true;record.changed.notify_all();}}
}
namespace espos {
TaskScheduler& TaskScheduler::instance(){static TaskScheduler scheduler;return scheduler;}
esp_err_t TaskScheduler::create(const TaskOptions&,TaskFunction function,void* argument,TaskId& output){
    ++idf_fixture::counters.creates;output=invalid_task_id;
    const auto failure=idf_fixture::create_error.exchange(0);if(failure)return failure;
    std::lock_guard registry(idf_fixture::registry_mutex);
    auto* record=static_cast<idf_fixture::Record*>(nullptr);
    for(auto& candidate:idf_fixture::records)if(!candidate.used){record=&candidate;break;}
    if(!record)return ESP_ERR_NO_MEM;
    record->used=true;record->entered=false;record->allow=!idf_fixture::delayed;record->stopping=record->done=record->joined=false;
    record->callback=function;record->argument=argument;record->id=idf_fixture::next_id++;output=record->id;
    ++idf_fixture::counters.live_records;
    record->worker=std::thread([record]{
        bool call{};
        {std::unique_lock lock(record->mutex);record->changed.wait(lock,[&]{return record->allow;});call=!record->stopping;record->entered=true;}
        if(call){++idf_fixture::counters.entered;TaskContext context(record);record->callback(context,record->argument);}
        else ++idf_fixture::counters.skipped;
        {std::lock_guard lock(record->mutex);record->done=true;}record->changed.notify_all();
    });return ESP_OK;
}
esp_err_t TaskScheduler::request_stop(TaskId id){
    ++idf_fixture::counters.requests;
    std::lock_guard registry(idf_fixture::registry_mutex);auto* record=idf_fixture::find(id);if(!record)return ESP_ERR_NOT_FOUND;
    {std::lock_guard lock(record->mutex);record->stopping=true;}record->changed.notify_all();return ESP_OK;
}
esp_err_t TaskScheduler::join(TaskId id,TickType_t ticks){
    ++idf_fixture::counters.joins;
    const auto failure=idf_fixture::join_error.exchange(0);if(failure)return failure;
    idf_fixture::Record* record{};
    {std::lock_guard registry(idf_fixture::registry_mutex);record=idf_fixture::find(id);}
    if(!record)return ESP_ERR_NOT_FOUND;
    if(record->worker.get_id()==std::this_thread::get_id())return ESP_ERR_INVALID_STATE;
    {std::unique_lock lock(record->mutex);
        if(ticks==portMAX_DELAY)record->changed.wait(lock,[&]{return record->done;});
        else if(!record->changed.wait_for(lock,std::chrono::milliseconds(ticks),[&]{return record->done;}))return ESP_ERR_TIMEOUT;}
    if(record->worker.joinable())record->worker.join();record->joined=true;return ESP_OK;
}
esp_err_t TaskScheduler::release(TaskId id){
    ++idf_fixture::counters.releases;
    const auto failure=idf_fixture::release_error.exchange(0);if(failure)return failure;
    std::lock_guard registry(idf_fixture::registry_mutex);auto* record=idf_fixture::find(id);if(!record)return ESP_ERR_NOT_FOUND;
    {std::lock_guard lock(record->mutex);if(!record->done || !record->joined)return ESP_ERR_INVALID_STATE;}
    record->used=false;record->callback=nullptr;record->argument=nullptr;--idf_fixture::counters.live_records;return ESP_OK;
}
bool TaskContext::delay(TickType_t ticks)const {
    std::unique_lock lock(record_->mutex);record_->changed.wait_for(lock,std::chrono::milliseconds(ticks),[&]{return record_->stopping;});
    return !record_->stopping;
}
}
