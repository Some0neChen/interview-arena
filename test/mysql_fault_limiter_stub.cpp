// Linked only into trade_fault_server in place of the production limiter.
#include "OrderRateLimitor.h"
#include <boost/redis/src.hpp>

AdmitRateLimitor::AdmitRateLimitor(AsioRuntime* runtime)
    : strand_(boost::asio::make_strand(runtime->get_io_context())), conn(strand_) {}

boost::asio::awaitable<AdmitResult> AdmitRateLimitor::async_admit(
    std::string, std::uint64_t, std::uint64_t) {
    co_return AdmitResult{true, std::chrono::milliseconds{0}};
}
