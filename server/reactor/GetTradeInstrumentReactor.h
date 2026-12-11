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

class GetTradeInstrumentReactor final : public grpc::ServerUnaryReactor {
    boost::asio::strand<boost::asio::io_context::executor_type> strand_;

    GetTradeInstrumentReactor(boost::asio::io_context& ioc) :
        strand_(boost::asio::make_strand(ioc.get_executor())) {}

    boost::asio::awaitable<void> async_get_trade_Instrument(const trade::GetInstrumentRequest& request,
        trade::InstrumentInfo* response, grpc::CallbackServerContext* context, TradeAccountRepository* rp)
    {
        if (request.symbol().empty() || request.symbol().size() > 32) {
            Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid get instrument argument."));
            co_return;
        }
        if (context->IsCancelled()) {
            SPDLOG_INFO("Client already cancelled the request.");
            Finish(grpc::Status(grpc::StatusCode::CANCELLED, "Client cancelled the request."));
            co_return;
        }

        auto res = co_await rp->async_get_instrument_info(request);
        if (!res.has_value()) {
            Finish(grpc::Status(grpc::StatusCode::NOT_FOUND, "Instrument not found."));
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
    static GetTradeInstrumentReactor* CreateGetTradeInstrumentTask(const trade::GetInstrumentRequest& request, trade::InstrumentInfo* response,
        grpc::CallbackServerContext* context, boost::asio::io_context& ioc, TradeAccountRepository* rp)
    {
        auto reactor = new GetTradeInstrumentReactor(ioc);
        boost::asio::co_spawn(reactor->strand_,
            reactor->async_get_trade_Instrument(request, response, context, rp),
                [reactor](std::exception_ptr e) {
                    if (!e) {
                        return;
                    }
                    SPDLOG_ERROR("mysql get instrument coroutine failed\n");
                    reactor->Finish(grpc::Status(grpc::StatusCode::INTERNAL, "mysql get instrument coroutine failed"));
                    return;
                }
        );
        return reactor;
    }

    void OnDone() override {
        delete this;
    }
};