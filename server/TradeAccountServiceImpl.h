#pragma once

#include "GetAccountReactor.h"
#include "GetAccountRuleReactor.h"
#include "GetTradeInstrumentReactor.h"
#include "OrderRateLimitor.h"
#include "SetAccountRuleReactor.h"
#include "TradeAccountRepository.h"
#include "trade_account.grpc.pb.h"
#include "trade_account.pb.h"
#include <boost/asio/io_context.hpp>
#include <grpcpp/server_context.h>
#include <grpcpp/support/server_callback.h>
#include "SubmitOrderReactor.h"
#include "GetOrderReactor.h"
#include "CancelOrderReactor.h"

class TradeAccountServiceImpl final : public trade::TradeAccount::CallbackService {
    boost::asio::io_context* ioc_;
    TradeAccountRepository* pr_;
    AdmitRateLimitor& rate_limitor_;
public:
    TradeAccountServiceImpl(boost::asio::io_context* io_context, TradeAccountRepository* pr, AdmitRateLimitor& limitor)
        : ioc_(io_context), pr_(pr), rate_limitor_(limitor) {}

    grpc::ServerUnaryReactor* GetAccount(grpc::CallbackServerContext* context,
        const trade::GetTradeAccountRequest* request, trade::GetTradeAccountResponse* response)
    {
        return GetAccountReacotr::CreateGetAccountTask(*request, response, context, *ioc_, pr_);
    }

    grpc::ServerUnaryReactor* SubmitOrder(grpc::CallbackServerContext* context, const trade::SubmitOrderRequest* request, trade::SubmitOrderResponse* response)
    {
        return SubmitOrderReactor::CreateSubmitOrderTask(*request, response, context, *ioc_, pr_, this->rate_limitor_);
    }

    grpc::ServerUnaryReactor* GetOrder(grpc::CallbackServerContext* context, const trade::GetOrderRequest* request, trade::GetOrderResponse* response)
    {
        return GetOrderReactor::CreateGetOrderTask(*request, response, context, *ioc_, pr_);
    }

    grpc::ServerUnaryReactor* CancelOrder(grpc::CallbackServerContext* context, const trade::CancelOrderRequest* request, trade::CancelOrderResponse* response)
    {
        return CancelOrderReactor::CreateCancelOrderTask(*request, response, context, *ioc_, pr_);
    }

    grpc::ServerUnaryReactor* GetAccountRule(grpc::CallbackServerContext* context, const trade::AccountRuleRequest* request, trade::AccountRuleInfo* response)
    {
        return GetAccountRuleReactor::CreateGetAccountRuleTask(*request, response, context, *ioc_, pr_);
    }

    grpc::ServerUnaryReactor* SetAccountRule(grpc::CallbackServerContext* context, const trade::AccountRuleInfo* request, trade::AccountRuleVersion* response)
    {
        return SetAccountRuleReactor::CreateSetAccountRuleTask(*request, response, context, *ioc_, pr_);
    }

    grpc::ServerUnaryReactor* GetInstrument(grpc::CallbackServerContext* context, const trade::GetInstrumentRequest* request, trade::InstrumentInfo* response)
    {
        return GetTradeInstrumentReactor::CreateGetTradeInstrumentTask(*request, response, context, *ioc_, pr_);
    }
};
