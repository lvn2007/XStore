#ifndef XSTORE_ZMQ_BROKER_H
#define XSTORE_ZMQ_BROKER_H

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <zmq.hpp>

#include "include/Networking/ZMQ_GoneClients.h"
#include "include/Networking/ZMQ_ParkedReplies.h"

// Ready-based request dispatch between a client-facing ROUTER (`frontend`) and a worker-facing ROUTER (`backend`).
// Workers are DEALER sockets with a unique routing id; each sends one single-frame READY, then answers every request
// [client_id][empty][body] with exactly one multipart reply [client_id][empty][frame...]. A request is forwarded only
// to an idle worker (most recently freed first); while none is idle, requests wait in the frontend's queue.
// `max_workers` only pre-sizes the idle stack. For `spin_window` after the last relayed message the broker spins on
// zero-timeout polls instead of blocking, which skips the poll wake-up latency at low load; 0 = always block.
// Heavy requests: a request whose frames add up to `min_bytes` or more (0 = none is heavy) is only handed to a worker while
// fewer than `max_in_flight` heavy requests are being served (at least 1); the others wait in the broker, in arrival order,
// and lighter requests are dispatched past them. A heavy request can block its worker for a long time (it may wait for the
// memory pool), and without this a burst of them leaves no worker for a small query or delete.
struct HeavyRequestLimit {
    size_t min_bytes = 0;
    size_t max_in_flight = 0;
};
// Park and resume (ZMQ_ParkedReplies.h; docs/superpowers/specs/2026-11-01-park-resume-replies-design.md). With a `registry`, a worker message whose
// delimiter is RELEASED_MARK + token is relayed to the client like any streamed message and the worker is idle again; the registry is told
// (OnReleased) after the relay, and a reply the registry reports ready is resumed on an idle worker as [worker][token]['R'][empty], alternating with
// new requests when both wait. Replies released for `max_age` without draining are made ready as expired. While nothing is parked the broker polls
// and works exactly as without a registry.
struct ParkSettings {
    xstore::parked::ParkedReplies *registry = nullptr;
    std::chrono::milliseconds max_age{120000};
};
// A client that is gone (ZMQ_GoneClients.h): with ZMQ_ROUTER_MANDATORY set on `frontend`, relaying a reply message to a client whose connection is closed
// fails with EHOSTUNREACH. The broker then skips the rest of that message (its frames are consumed, never sent: they would start a new message), still
// does everything else it does for the message (a release is told to the registry, a last message frees the worker), and with `gone` cancels the replies
// registered under that client id. Without ZMQ_ROUTER_MANDATORY the router drops such messages silently, as before.
// Spare request threads (docs/superpowers/specs/2026-12-05-read-reserve-threads-design.md): workers whose routing id starts with SPARE_ID_PREFIX
// are kept apart and are idle as long as `*stuck` is below `threshold`; dispatch is then exactly as without them. While no other worker is idle,
// a spare is, and `*stuck >= threshold`, the broker reads the frontend anyway: a request that is neither an insert (IsInsertRequestByte on its
// last frame) nor heavy goes to a spare; the others are held, in arrival order, and are dispatched to the other workers before anything newer.
// At `max_held_bytes` held the frontend is left unread again. nullptr `stuck`: no spare threads, prefix ignored.
struct SpareLane {
    const std::atomic<int> *stuck = nullptr;
    int threshold = 1;
    size_t max_held_bytes = 0;
};
inline constexpr char SPARE_ID_PREFIX = 's';
// The first byte of a Request that is an insert (field unaryInsert, batchInsert, rangeInsert) or of a compressed request frame
// (XStore_WireFrame.h), which only big requests are.
[[nodiscard]] constexpr bool IsInsertRequestByte(uint8_t first) {
    return first == 0x2A || first == 0x42 || first == 0x5A || first == 0x00;
}
// Never returns normally: throws zmq::error_t (ETERM after zmq_ctx_shutdown, like zmq::proxy).
[[noreturn]] void RunReadyBroker(zmq::socket_t &frontend, zmq::socket_t &backend, size_t max_workers,
                                 std::chrono::microseconds spin_window, HeavyRequestLimit heavy = {}, ParkSettings park = {},
                                 xstore::streamflow::GoneClients *gone = nullptr, SpareLane spare = {});

#endif  // XSTORE_ZMQ_BROKER_H
