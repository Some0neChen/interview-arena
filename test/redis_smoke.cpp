#include <boost/asio/awaitable.hpp>
#include <boost/asio/cancel_after.hpp>
#include <boost/asio/cancel_at.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/use_future.hpp>
#include <boost/redis/config.hpp>
#include <boost/redis/connection.hpp>
#include <boost/redis/logger.hpp>
#include <boost/redis/request.hpp>
#include <boost/redis/response.hpp>
#include <boost/redis/src.hpp>
#include <boost/system/detail/error_code.hpp>
#include <boost/asio/steady_timer.hpp>
#include <chrono>
#include <exception>
#include <format>
#include <iostream>
#include <ostream>
#include <thread>

boost::asio::awaitable<void> redis_smoke_test(boost::redis::connection& conn, boost::asio::io_context& ctx)
{
    try {
        boost::redis::config cfg;
        cfg.addr.host = "127.0.0.1";
        cfg.addr.port = "6379";
        // conn.async_run(cfg, {}, [](boost::system::error_code ec) {
        //     std::clog << "Redis connection loop ended: " << ec.message() << std::endl;
        // });
        conn.async_run(cfg, boost::redis::logger{boost::redis::logger::level::disabled}, [](boost::system::error_code ec) {
            std::clog << "Redis connection loop ended: " << ec.message() << std::endl;
        });

        boost::asio::steady_timer timer(ctx);

        boost::redis::request req;
        boost::redis::response<std::string> set_resp;
        req.push("SET", "arena:smoke:note", "Hello from M3~");
        co_await conn.async_exec(req, set_resp,
            boost::asio::cancel_after(timer, std::chrono::seconds(3), boost::asio::use_awaitable));
        std::cout << std::get<0>(set_resp).value() << std::endl;

        req.clear();
        req.push("GET", "arena:smoke:note");
        co_await conn.async_exec(req, set_resp,
            boost::asio::cancel_after(timer, std::chrono::seconds(3), boost::asio::use_awaitable));
        std::cout << std::get<0>(set_resp).value() << std::endl;
    } catch (std::exception& e) {
        std::cerr << std::format("Redis excute err:{}", e.what());
    }
    conn.cancel();
    co_return;
}

int main() {
    boost::asio::io_context ctx;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> guard(boost::asio::make_work_guard(ctx));
    boost::redis::connection conn(ctx);
    std::thread th([&]() {
        ctx.run();
    });

    auto fut = boost::asio::co_spawn(ctx, redis_smoke_test(conn, ctx), boost::asio::use_future);
    fut.get();

    guard.reset();
    if (th.joinable()) {
        th.join();
    }

    return 0;
}