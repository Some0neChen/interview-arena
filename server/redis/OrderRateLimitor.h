#pragma once

#include "AsioRuntime.h"
#include <boost/asio/awaitable.hpp>
#include <boost/asio/cancel_after.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/redis/config.hpp>
#include <boost/redis/connection.hpp>
#include <boost/redis/logger.hpp>
#include <boost/redis/request.hpp>
#include <boost/redis/response.hpp>
#include <boost/system/detail/error_code.hpp>
#include <chrono>
#include <cstdint>

struct AdmitResult {
    bool allowed;
    std::chrono::milliseconds retry_after;
};

class AdmitRateLimitor {
    std::string script_;
    std::string name_space_;
    boost::asio::strand<boost::asio::io_context::executor_type> strand_;
    boost::redis::connection conn_;
    constexpr static const char* script_path = "server/reids/admit_new_order.lua";
    constexpr static const char* redis_addr = "127.0.0.1";
    constexpr static const char* redis_port = "6379";

    void init();
    boost::asio::awaitable<AdmitResult> async_admit_impl(std::string key, uint64_t limit, uint64_t window_ms);
public:
    AdmitRateLimitor(AsioRuntime* runtime, std::string name_space);
    // 析构需要主动调用stop
    ~AdmitRateLimitor() = default;

    void stop();
    boost::asio::awaitable<AdmitResult> async_admit(std::string key, uint64_t limit, uint64_t window_ms);
};
