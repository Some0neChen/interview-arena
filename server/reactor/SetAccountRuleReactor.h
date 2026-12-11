#pragma once

#include "TradeAccountRepository.h"
#include "trade_account.pb.h"
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detail/chrono.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/system/detail/error_code.hpp>
#include <exception>
#include <grpcpp/server_context.h>
#include <grpcpp/support/server_callback.h>
#include <grpcpp/support/status.h>
#include <grpcpp/server_context.h>
#include <utility>

class SetAccountRuleReactor final : public grpc::ServerUnaryReactor {
    boost::asio::strand<boost::asio::io_context::executor_type> strand_;

    SetAccountRuleReactor(boost::asio::io_context& ioc) :
        strand_(boost::asio::make_strand(ioc.get_executor())) {}

    boost::asio::awaitable<void> async_set_account_rule(const trade::AccountRuleInfo& request,
        trade::AccountRuleVersion* response, grpc::CallbackServerContext* context, TradeAccountRepository* rp)
    {
        if (request.account_id() == 0 || request.max_order_cent() == 0) {
            Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid get order argument."));
            co_return;
        }
        if (context->IsCancelled()) {
            SPDLOG_INFO("Client already cancelled the request.");
            Finish(grpc::Status(grpc::StatusCode::CANCELLED, "Client cancelled the request."));
            co_return;
        }


        AccountRuleUpdate info;
        info.account_id = request.account_id();
        info.based_version = request.version();
        info.limit_order_cent = request.max_order_cent();
        info.paused = request.paused();
        auto res = co_await rp->async_set_account_rule(info);
        if (!res.has_value()) {
            Finish(grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "Account rule version uncompatible or insert error."));
            co_return;
        }

        *response = std::move(res.value());

        if (context->IsCancelled()) {
            SPDLOG_INFO("Client already cancelled the request.");
            Finish(grpc::Status(grpc::StatusCode::CANCELLED, "Client cancelled the request."));
            co_return;
        }
        Finish(grpc::Status::OK);
        co_return;
    }
public:
    static SetAccountRuleReactor* CreateSetAccountRuleTask(const trade::AccountRuleInfo& request, trade::AccountRuleVersion* response,
        grpc::CallbackServerContext* context, boost::asio::io_context& ioc, TradeAccountRepository* rp)
    {
        auto reactor = new SetAccountRuleReactor(ioc);
        boost::asio::co_spawn(reactor->strand_,
            reactor->async_set_account_rule(request, response, context, rp),
                [reactor](std::exception_ptr e) {
                    if (!e) {
                        return;
                    }
                    SPDLOG_ERROR("mysql get order coroutine failed\n");
                    reactor->Finish(grpc::Status(grpc::StatusCode::INTERNAL, "mysql get order coroutine failed"));
                    return;
                }
        );
        return reactor;
    }

    void OnDone() override {
        delete this;
    }
};