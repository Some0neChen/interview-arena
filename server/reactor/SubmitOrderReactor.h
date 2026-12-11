
#include "OrderRateLimitor.h"
#include "TradeAccountRepository.h"
#include "trade_account.pb.h"
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/strand.hpp>
#include <boost/redis/error.hpp>
#include <boost/system/system_error.hpp>
#include <exception>
#include <format>
#include <grpcpp/support/server_callback.h>
#include <grpcpp/support/status.h>
#include <grpcpp/server_context.h>
#include <spdlog/spdlog.h>
#include <string>

class SubmitOrderReactor final : public grpc::ServerUnaryReactor {
    boost::asio::strand<boost::asio::io_context::executor_type> strand_;

    SubmitOrderReactor(boost::asio::io_context& io_context) :
        strand_(boost::asio::make_strand(io_context.get_executor())) {}
    
    boost::asio::awaitable<void> async_submit_order(const trade::SubmitOrderRequest& request,
        grpc::CallbackServerContext* context, trade::SubmitOrderResponse* response, TradeAccountRepository* rp, AdmitRateLimitor& limitor)
    {
        if (request.account_id() == 0 ||
            request.client_order_id().empty() ||
            request.symbol().empty() ||
            request.quantity() == 0||
            request.limit_price_cent() == 0) {
            Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid account ID."));
            co_return;
        }
        if (context->IsCancelled()) {
            SPDLOG_INFO("Client already cancelled the request.");
            Finish(grpc::Status(grpc::StatusCode::CANCELLED, "Client cancelled the request."));
            co_return;
        }

        const auto& [existed_code, order] = co_await rp->async_get_order(request.account_id(), request.client_order_id());
        if (existed_code == grpc::StatusCode::OK) {
            // 重复下单确认
            if (order->symbol == request.symbol() &&
                order->limit_price_cent == request.limit_price_cent() &&
                order->quantity == request.quantity()) {
                response->set_order_id(order->order_id);
                response->set_state(order->state);
                Finish(grpc::Status(grpc::Status::OK));
                co_return;
            }
            // 前后下单，客户单号一致但内容不同
            Finish(grpc::Status(grpc::StatusCode::ALREADY_EXISTS,
                std::format("SubmitOrderReactor submit account_id:{} client_order_id:{} already existed.",
                    request.account_id(), request.client_order_id())));
            co_return;
        }
        if (existed_code != grpc::StatusCode::NOT_FOUND) {
            Finish(grpc::Status(existed_code,
                std::format("SubmitOrderReactor submit account_id:{} client_order_id:{} getting old order occur error.",
                    request.account_id(), request.client_order_id())));
            co_return;
        }

        try {
            auto rate_check_res = co_await limitor.async_admit(std::to_string(request.account_id()),
                TradeAccountRepository::kSubmitRateMaxPerAccount, TradeAccountRepository::kSubmitRateLimitSecond);
            if (!rate_check_res.allowed) {
                SPDLOG_WARN("SubmitOrderReactor submit account_id:{} limited. Retry millsecondes:{}.",
                    request.account_id(), rate_check_res.retry_after.count());
                Finish(grpc::Status(grpc::StatusCode::RESOURCE_EXHAUSTED,
                    std::format("SubmitOrderReactor submit account_id:{} limited. Retry millsecondes:{}.",
                        request.account_id(), rate_check_res.retry_after.count())));
                co_return;
            }
        } catch (boost::system::system_error& e) {
            SPDLOG_ERROR("SubmitOrderReactor submit account_id:{} redis occur exception:{}", request.account_id(), e.what());
            // redis连接不可用或者连接超时返回 UNAVAILABLE，否则返回INTERNAL
            Finish(grpc::Status(e.code() == boost::redis::error::not_connected || e.code() == boost::asio::error::operation_aborted ?
                grpc::StatusCode::UNAVAILABLE : grpc::StatusCode::INTERNAL, "Server abnormal."));
            co_return;
        }

        // 提交订单
        auto [ret_code, res] = co_await rp->submit_order(request.account_id(),
            request.client_order_id(), request.symbol(),
            request.quantity(), request.limit_price_cent());
        if (!res.has_value()) {
            Finish(grpc::Status(grpc::StatusCode::NOT_FOUND, "Account has not createn."));
            co_return;
        }

        response->set_order_id(res->order_id);
        response->set_state(static_cast<trade::OrderState>(res->execute_state));
        if (context->IsCancelled()) {
            SPDLOG_INFO("Client already cancelled the request.");
            Finish(grpc::Status(grpc::StatusCode::CANCELLED, "Client cancelled the request."));
            co_return;
        }
        Finish(ret_code == grpc::StatusCode::OK ? grpc::Status::OK : grpc::Status(ret_code, ""));
        co_return;
    }
public:
    static SubmitOrderReactor* CreateSubmitOrderTask(const trade::SubmitOrderRequest& request, trade::SubmitOrderResponse* response,
        grpc::CallbackServerContext* context, boost::asio::io_context& ioc, TradeAccountRepository* rp, AdmitRateLimitor& limitor)
    {
        auto reactor = new SubmitOrderReactor(ioc);
        boost::asio::co_spawn(reactor->strand_,
            reactor->async_submit_order(request, context, response, rp, limitor),
                [reactor](std::exception_ptr e) {
                    if (!e) {
                        return;
                    }
                    SPDLOG_ERROR("mysql submit order coroutine failed\n");
                    reactor->Finish(grpc::Status(grpc::StatusCode::INTERNAL, "mysql submit order coroutine failed"));
                    return;
                }
        );
        return reactor;
    }

    void OnDone() override {
        delete this;
    }
};