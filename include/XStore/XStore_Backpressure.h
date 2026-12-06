#pragma once

#include <atomic>
#include <chrono>
#include <thread>

#include "include/XStore/XStore_Tunables.h"

namespace xstore::backpressure {

// Request threads that have waited WAL_STUCK_POLLS polls for room in a full WAL queue and are still waiting. While many are, the server
// lets non-insert requests use its spare request threads (ZMQ_Broker.h, SpareLane).
inline std::atomic<int> stuck_inserts{0};

// Sleeps while `full()` is true. When it is false at the first check, that check is all that happens.
template <class Full>
void WaitWhile(Full &&full) {
    unsigned polls = 0;   // stops at WAL_STUCK_POLLS: from then on this thread is counted
    while (full()) {
        std::this_thread::sleep_for(std::chrono::microseconds(XStoreTunables::WAL_BACKPRESSURE_POLL_US));
        if (polls < XStoreTunables::WAL_STUCK_POLLS && ++polls == XStoreTunables::WAL_STUCK_POLLS) stuck_inserts.fetch_add(1, std::memory_order_relaxed);
    }
    if (polls == XStoreTunables::WAL_STUCK_POLLS) [[unlikely]] stuck_inserts.fetch_sub(1, std::memory_order_relaxed);
}

}  // namespace xstore::backpressure
