#include "OrderRateLimitor.h"
#include <array>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <format>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <boost/redis/src.hpp>
#include <utility>

AdmitRateLimitor::AdmitRateLimitor(AsioRuntime* runtime, std::string name_space) 
    : strand_(boost::asio::make_strand(runtime->get_io_context().get_executor())), conn_(strand_), name_space_(name_space) {
    init();
}

void AdmitRateLimitor::init() {
    // 加载脚本文件
    std::ifstream ifs(script_path);
    if (!ifs.is_open()) {
        std::cerr << "AdmitRateLimitor script dosen't exist." << std::endl;
        throw std::runtime_error(std::format("Failed to open lua script:{}", script_path));
    }

    std::ostringstream oss;
    ifs >> oss.rdbuf();
    script_ = oss.str();

    // 连接redis
    boost::redis::config cfg;
    cfg.addr.host = redis_addr;
    cfg.addr.port = redis_port;
    conn_.async_run(cfg, boost::redis::logger(boost::redis::logger::level::err), [](boost::system::error_code ec) {
        std::clog << "Redis connection loop ended: " << ec.message() << std::endl;
    });
}

void AdmitRateLimitor::stop()
{
    auto close_conn = [this]() -> boost::asio::awaitable<void> {
        this->conn_.cancel();
        co_return;
    };
    auto fut = boost::asio::co_spawn(strand_, close_conn(), boost::asio::use_future);
    fut.get();
}

boost::asio::awaitable<AdmitResult> AdmitRateLimitor::async_admit_impl(std::string key, uint64_t limit, uint64_t window_ms)
{
    AdmitResult result {
        .allowed = false,
        .retry_after = std::chrono::milliseconds(0)
    };
    boost::asio::steady_timer timer(strand_);

    std::string local_key = std::format("arena:{}:admit:{}", name_space_, key);

    boost::redis::request req;  
    boost::redis::response<std::array<long long, 2>> resp;
    req.push("EVAL", script_, 1, local_key, limit, window_ms);
    // 设置如果当前连接不可用，立刻抛异常
    req.get_config().cancel_if_not_connected = true;

    co_await conn_.async_exec(req, resp,
        boost::asio::cancel_after(timer, std::chrono::seconds(3), boost::asio::use_awaitable));

    const auto& [allow, interval] = std::get<0>(resp).value();
    result.allowed = allow != 0;
    result.retry_after = std::chrono::milliseconds(interval);

    co_return result;
}


boost::asio::awaitable<AdmitResult> AdmitRateLimitor::async_admit(std::string key, uint64_t limit, uint64_t window_ms) 
{
    co_return co_await boost::asio::co_spawn(strand_, this->async_admit_impl(std::move(key), limit, window_ms),
        boost::asio::use_awaitable);
}