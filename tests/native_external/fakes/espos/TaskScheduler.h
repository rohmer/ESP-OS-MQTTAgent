#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include "esp_err.h"

using UBaseType_t=unsigned;
using BaseType_t=int;
using TickType_t=std::uint32_t;
inline constexpr TickType_t portMAX_DELAY=0xffffffffU;
inline constexpr unsigned configTICK_RATE_HZ=1000;
inline constexpr int pdTRUE=1;
inline constexpr int tskNO_AFFINITY=-1;
constexpr TickType_t pdMS_TO_TICKS(std::uint32_t ms){return ms;}
struct StaticSemaphore_t {std::mutex mutex;bool live{};};
using SemaphoreHandle_t=StaticSemaphore_t*;
SemaphoreHandle_t xSemaphoreCreateMutexStatic(StaticSemaphore_t*);
void vSemaphoreDelete(SemaphoreHandle_t);
int xSemaphoreTake(SemaphoreHandle_t,TickType_t);
int xSemaphoreGive(SemaphoreHandle_t);

namespace idf_fixture {
struct Record;
struct Counters {
    std::atomic<unsigned> creates{},requests{},joins{},releases{},entered{},skipped{},live_records{},live_mutexes{};
};
extern Counters counters;
extern std::atomic<int> create_error,join_error,release_error;
// Each fixture process is independent. Delayed entry faithfully models the
// production TaskScheduler contract: a stop before entry skips its callback.
void block_entry(bool);
void allow_entry();
}
namespace espos {
using TaskId=std::uint64_t;
inline constexpr TaskId invalid_task_id=0;
struct TaskOptions {const char* name{};std::uint32_t stack_bytes{};UBaseType_t priority{};BaseType_t core{};};
class TaskContext {
    idf_fixture::Record* record_;
    friend class TaskScheduler;
    explicit TaskContext(idf_fixture::Record* record):record_(record){}
public:
    bool delay(TickType_t)const;
};
using TaskFunction=void(*)(TaskContext&,void*);
class TaskScheduler {
public:
    static TaskScheduler& instance();
    esp_err_t create(const TaskOptions&,TaskFunction,void*,TaskId&);
    esp_err_t request_stop(TaskId);
    esp_err_t join(TaskId,TickType_t);
    esp_err_t release(TaskId);
};
}
