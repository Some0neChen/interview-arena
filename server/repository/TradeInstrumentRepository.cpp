/*
 *  文件功能：TradeInstruments表相关处理业务抽离
*/
#include "TradeAccountRepository.h"
#include "trade_account.pb.h"
#include <boost/asio/awaitable.hpp>
#include <utility>

boost::asio::awaitable<std::optional<trade::InstrumentInfo>> TradeAccountRepository::async_get_instrument_info(const trade::GetInstrumentRequest& request)
{
    co_return co_await this->with_connection([symbol = request.symbol()](boost::mysql::pooled_connection& conn, TimePoint& deadline)
        mutable -> boost::asio::awaitable<std::optional<trade::InstrumentInfo>> {
        boost::mysql::results result;
        co_await conn->async_execute(
            boost::mysql::with_params(
                "SELECT display_name, description, metadata_version FROM trade_instruments WHERE symbol = {};",
                symbol),
            result,
            boost::asio::cancel_at(deadline, boost::asio::use_awaitable));
        if (result.rows().empty()) {
            co_return std::nullopt;
        }

        trade::InstrumentInfo ret_info;
        ret_info.set_symbol(std::move(symbol));
        ret_info.set_display_name(result.rows()[0][0].as_string());
        ret_info.set_description(result.rows()[0][1].as_string());
        ret_info.set_metadata_version(result.rows()[0][2].as_uint64());

        co_return std::move(ret_info);
    });
}