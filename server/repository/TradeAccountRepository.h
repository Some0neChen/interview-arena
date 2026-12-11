#pragma once

#include "trade_account.pb.h"
#include <boost/asio/awaitable.hpp>
#include <boost/asio/cancel_after.hpp>
#include <boost/asio/cancel_at.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detail/chrono.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/mysql/common_server_errc.hpp>
#include <boost/mysql/connection.hpp>
#include <boost/mysql/connection_pool.hpp>
#include <boost/mysql/error_code.hpp>
#include <boost/mysql/error_with_diagnostics.hpp>
#include <boost/mysql/pool_params.hpp>
#include <boost/mysql/results.hpp>
#include <boost/mysql/with_params.hpp>
#include <boost/system/system_error.hpp>
#include <chrono>
#include <cstdint>
#include <grpcpp/support/status.h>
#include <optional>
#include <spdlog/spdlog.h>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

struct Account {
    uint64_t account_id;
    std::string account_name;
    uint64_t initial_budget_cent;
    uint64_t available_cent;
    uint64_t frozen_cent;
    uint64_t spent_cent;
};

struct SubmitResult {
    uint64_t order_id;
    trade::OrderState execute_state;
};

struct Order {
    uint64_t order_id;
    std::string symbol;
    uint64_t account_id;
    uint64_t limit_price_cent;
    uint64_t quantity;
    uint64_t reserved_cent;
    trade::OrderState state;
    uint64_t version;
};

struct CancelOrderResult {
    uint64_t order_id;
    trade::OrderState order_state;
};

enum class LEDGER_ENTRY_TYPE : uint8_t {
    ORDER_NONE          = 0,
    ORDER_FREEZE        = 1,
    ORDER_CANCELLED     = 2,
    ORDER_FILLED        = 3,
    ORDER_REJECTED      = 4,
    ORDER_PRICE_REFUND  = 5
};

enum class OUTBOX_EVENT_TYPE : uint8_t {
    OUTBOX_EVENT_NONE               = 0, 
    OUTBOX_EVENT_RECEIVED           = 1,
    OUTBOX_EVENT_CANCELLED          = 2,
    OUTBOX_EVENT_DISPATCHED         = 3,
    OUTBOX_EVENT_REJECTED           = 4,
    OUTBOX_EVENT_FILLED             = 5,
    OUTBOX_EVENT_DISPATCH_STARTED   = 6,
};

enum class BrokerUpdateDecision {
    APPLY = 0,
    IGNORE,
    REJECT,
    REFRESH
};

enum class SQL_EXCUTED_CODE {
    OK = 0,
    ERR
};

enum class RET_CODE {
    OK = 0,
    SKIP,
    ERR
};

template<typename T>
constexpr inline uint8_t cast_type(T Type) {
    return static_cast<uint8_t>(Type);
}

struct BrokerOrderTerms {
    uint64_t account_id;
    uint64_t broker_order_id;           // 券商端落盘的订单ID 
    uint64_t quantity;
    uint64_t limit_price_cent;
    uint64_t broker_version;
    std::string reject_reason;
    std::string symbol;
    uint8_t broker_state;
};

// OrderDispatch 通知修改本地表
struct OrderRefreshPkg {
    uint64_t order_id;                  // 刷新订单ID
    uint64_t unfreeze_cent          = 0; // 解除冻结金额
    uint64_t spent_cent             = 0; // 已扣除的花费金额
    uint64_t fill_price_cent        = 0; // 订单成交的价格
    uint64_t filled_quntity         = 0; // 成功交易的数量
    trade::OrderState target_state;
    LEDGER_ENTRY_TYPE ledger_type;
    OUTBOX_EVENT_TYPE outbox_type;
    BrokerOrderTerms broker_terms{};
};

struct OrderSubmitBrief {
    uint64_t account_id;
    uint64_t limit_price_cent;
    uint64_t quantity;
    uint64_t reserved_cent;
    std::string symbol;
};

// 查询待处理 order 信息短包
struct OrderStatusInfo {
    uint64_t order_id;
    uint64_t retry_count;
    trade::OrderState state;
};

struct AccountRuleUpdate {
    uint64_t account_id;
    uint64_t limit_order_cent;
    uint64_t based_version;
    bool paused;
};

class TradeAccountRepository {
    boost::asio::strand<boost::asio::io_context::executor_type> strand_;
    boost::mysql::connection_pool pool_;
    uint64_t scan_after_id_ = 0;    // 当前搜寻需更新的 id 的最小起始点
    uint64_t scan_upper_id_ = 0;    // 当前搜寻需更新的 id 的最大终止点

    static constexpr auto kRepositoryExcutionLimitInterval = std::chrono::seconds(3);

    using TimePoint = std::chrono::steady_clock::time_point;

    BrokerUpdateDecision decide_broker_state_update(trade::OrderState cur_state, trade::OrderState target_state);
    BrokerUpdateDecision decide_broker_snapshot_update(OrderRefreshPkg& pkg, uint64_t broker_version, uint8_t broker_state, uint64_t filled_quantiy,
        uint64_t fill_price_cent, std::string reject_reason);
public:
    TradeAccountRepository(boost::mysql::pool_params params, boost::asio::io_context& ioc);
    ~TradeAccountRepository();

    void stop();

    boost::asio::awaitable<bool> check_account_exist_by_id(uint64_t id, boost::mysql::pooled_connection& conn,
        boost::asio::chrono::time_point<std::chrono::steady_clock>& deadline);
    boost::asio::awaitable<std::optional<Account>> async_get_account_by_id(uint64_t id);
    boost::asio::awaitable<std::pair<grpc::StatusCode, std::optional<SubmitResult>>> submit_order(uint64_t account_id,
        std::string client_order_id, std::string symbol, uint64_t quantity, uint64_t price);
    boost::asio::awaitable<std::pair<grpc::StatusCode, std::optional<Order>>> async_get_order(
        uint64_t account_id, const std::string& client_order_id);
    boost::asio::awaitable<std::pair<grpc::StatusCode, std::optional<CancelOrderResult>>> async_cancel_order(
        uint64_t account_id, const std::string& client_order_id);
    // 将订单状态从本地接收改为派送中
    boost::asio::awaitable<std::optional<OrderSubmitBrief>> async_prepare_order_dispatch(uint64_t order_id, bool refresh_order_state = true);
    boost::asio::awaitable<std::vector<OrderStatusInfo>> async_list_handle_order(uint16_t limit);
    boost::asio::awaitable<RET_CODE> async_dispatcher_refresh_data(OrderRefreshPkg refresh_pkg);
    boost::asio::awaitable<bool> async_bind_broker_order_id(uint64_t order_id, uint64_t broker_order_id);
    // 刷新订单检测状态 指数退避重试 时间
    boost::asio::awaitable<bool> async_update_retry_info(uint64_t order_id, uint64_t retry_count, RET_CODE status);
    // 账户设置交易管制规则
    boost::asio::awaitable<std::optional<trade::AccountRuleVersion>> async_set_account_rule(AccountRuleUpdate);
    // 账户获取自己当前交易管制规则
    boost::asio::awaitable<std::optional<trade::AccountRuleInfo>> async_get_account_rule(uint64_t account_id);
    // 获取网关存储的标的信息
    boost::asio::awaitable<std::optional<trade::InstrumentInfo>> async_get_instrument_info(const trade::GetInstrumentRequest& request);

    static constexpr uint16_t kSubmitRateMaxPerAccount = 5;
    static constexpr uint16_t kSubmitRateLimitSecond = 10000;

private:
    // 事务类型函数，第一个参数为 mysql 连接的引用，第二个参数为到期时间
    template<typename Handler>
        auto with_transaction(Handler&& handler)
            -> boost::asio::awaitable<typename std::invoke_result_t<Handler, boost::mysql::pooled_connection&, TimePoint&>::value_type::second_type>
    {
        auto deadline = boost::asio::chrono::steady_clock::now() + kRepositoryExcutionLimitInterval;
        boost::mysql::pooled_connection conn;
        std::exception_ptr failure;
        bool closed_signal = false;
        // 第一个参数为执行后返回码，第二个为返回给外界的值
        using payload_t = typename std::invoke_result_t<Handler, boost::mysql::pooled_connection&, TimePoint&>::value_type::second_type;
        try {
            conn = co_await pool_.async_get_connection(
                boost::asio::cancel_at(deadline, boost::asio::use_awaitable));
            boost::mysql::results result;
            co_await conn->async_execute("START TRANSACTION;", result,
                    boost::asio::cancel_at(deadline, boost::asio::use_awaitable));

            auto [code, res] = co_await handler(conn, deadline);

            if (code == SQL_EXCUTED_CODE::OK) {
                co_await conn->async_execute("COMMIT;", result,
                    boost::asio::cancel_at(deadline, boost::asio::use_awaitable));
            } else {
                co_await conn->async_execute("ROLLBACK;", result,
                    boost::asio::cancel_at(deadline, boost::asio::use_awaitable));
            }
            co_return res;
        } catch (const boost::mysql::error_with_diagnostics& diag) {
            failure = std::current_exception();
            closed_signal = boost::mysql::is_fatal_error(diag.code());
            SPDLOG_ERROR("MySQL error: {}.", diag.what());
            SPDLOG_ERROR("Server message: {}", diag.get_diagnostics().server_message());
        } catch (const boost::system::system_error& e) {
            failure = std::current_exception();
            closed_signal = true;
            SPDLOG_ERROR("mysql system_error failed: {}", e.what());
        }
        catch (std::exception& e) {
            failure = std::current_exception();
            closed_signal = true;
            SPDLOG_ERROR("mysql exception failed: {}", e.what());
        }
        if (failure) {
            if (conn.valid() && closed_signal) {
                // 判断为需要清理连接类型的异常错误
                boost::system::error_code close_ec;
                co_await conn->async_close(boost::asio::cancel_after(
                    std::chrono::milliseconds(300),
                    boost::asio::redirect_error(boost::asio::use_awaitable, close_ec)));
            }
            std::rethrow_exception(failure);
        }
        co_return payload_t{};
    }

    // 不需要事务类型的sql业务使用模板函数，第一个参数为 mysql 连接的引用，第二个参数为到期时间
    template<typename Handler>
        auto with_connection(Handler&& handler)
            -> boost::asio::awaitable<typename std::invoke_result_t<Handler, boost::mysql::pooled_connection&, TimePoint&>::value_type>
    {
        auto deadline = boost::asio::chrono::steady_clock::now() + kRepositoryExcutionLimitInterval;
        boost::mysql::pooled_connection conn;
        std::exception_ptr failure;
        bool closed_signal = false;
        // 第一个参数为执行后返回码，第二个为返回给外界的值
        using payload_t = typename std::invoke_result_t<Handler, boost::mysql::pooled_connection&, TimePoint&>::value_type;
        try {
            conn = co_await pool_.async_get_connection(
                boost::asio::cancel_at(deadline, boost::asio::use_awaitable));
            auto res = co_await handler(conn, deadline);
            co_return res;
        } catch (const boost::mysql::error_with_diagnostics& diag) {
            failure = std::current_exception();
            closed_signal = boost::mysql::is_fatal_error(diag.code());
            SPDLOG_ERROR("MySQL error: {}.", diag.what());
            SPDLOG_ERROR("Server message: {}", diag.get_diagnostics().server_message());
        } catch (const boost::system::system_error& e) {
            failure = std::current_exception();
            closed_signal = true;
            SPDLOG_ERROR("mysql system_error failed: {}", e.what());
        }
        catch (std::exception& e) {
            failure = std::current_exception();
            closed_signal = true;
            SPDLOG_ERROR("mysql exception failed: {}", e.what());
        }
        if (failure) {
            if (conn.valid() && closed_signal) {
                // 判断为需要清理连接类型的异常错误
                boost::system::error_code close_ec;
                co_await conn->async_close(boost::asio::cancel_after(
                    std::chrono::milliseconds(300),
                    boost::asio::redirect_error(boost::asio::use_awaitable, close_ec)));
            }
            std::rethrow_exception(failure);
        }
        co_return payload_t{};
    }
};