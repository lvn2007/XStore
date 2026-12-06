#ifndef XSTORE_ZMQ_SERVER_H
#define XSTORE_ZMQ_SERVER_H

#include <include/XStore/XStore.h>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <zmq.hpp>
#include "XStore.pb.h"
#include <zmq_addon.hpp>
#include "include/Logger/Logger.h"
#include "include/Networking/XStore_Curve.h"
#include "include/Networking/ZMQ_GoneClients.h"
#include "include/Networking/ZMQ_ParkedReplies.h"

class ZmqServer {
    private:
        // Prepare ZMQ context & Sockets
        zmq::context_t ctx;

        int num_threads;
        std::string server_addr;

        // Streamed replies parked by their worker (ZMQ_ParkedReplies.h): shared with the broker, and with the drain callbacks that run on libzmq's
        // threads, which can outlive this object.
        std::shared_ptr<xstore::parked::ParkedReplies> parked_ = std::make_shared<xstore::parked::ParkedReplies>();
        // The streamed replies in progress by client id: the broker cancels those of a client that is gone (ZMQ_GoneClients.h).
        std::shared_ptr<xstore::streamflow::GoneClients> gone_ = std::make_shared<xstore::streamflow::GoneClients>();

        // Worker threads are detached, so shutdown waits on this counter
        // instead of joining. shared_ptr: a worker's final decrement/notify
        // can run after this ZmqServer is destroyed.
        struct WorkerLatch {
            std::mutex mutex;
            std::condition_variable cv;
            int running = 0;
        };
        std::shared_ptr<WorkerLatch> latch_ = std::make_shared<WorkerLatch>();

        // Work routine run by each worker thread: counts the worker out of
        // latch_ on every exit path and swallows ETERM (server stopping).
        void WorkerRoutine(std::string server_addr, int worker_index);
        // The worker's request loop (DEALER with routing id "w<worker_index>", or SPARE_ID_PREFIX + index for an index of
        // num_threads or more, behind RunReadyBroker); throws zmq::error_t(ETERM) on shutdown.
        void WorkerLoop(const std::string &server_addr, int worker_index);
        // Sockets + broker; throws zmq::error_t(ETERM) once RequestStop() ran.
        void Serve(const std::string &listen_addr, const std::string &listen_port,
                   const std::optional<XStoreCurveKeyPair> &curve_identity,
                   const std::shared_ptr<KeyStore> &curve_keystore);

    public:
        ZmqServer(int num_threads);

        // curve_identity/curve_keystore both absent (default): identical to
        // today's behavior, NULL mechanism, no ZAP handler spawned. Both
        // present: CURVE_SERVER mode on the external ROUTER socket, ZAP
        // domain "xstore" set so ZAP is actually invoked, and an
        // XStoreZapHandler is started (bound to this instance's ctx) before
        // the socket binds. Passing only one of the two is a caller error
        // (asserted, not silently half-applied).
        //
        // Blocks serving requests until RequestStop() is called, then waits up
        // to XStoreTunables::ZMQ_SHUTDOWN_DRAIN_TIMEOUT_S for every worker to
        // finish its in-flight request and exit. Returns true if all workers
        // exited (the server is quiescent: safe to XStore::Shutdown()), false
        // on timeout (a worker may still be mutating data: do not Shutdown).
        [[nodiscard]] bool StartServer(std::string listen_addr, std::string listen_port,
                                      std::optional<XStoreCurveKeyPair> curve_identity = std::nullopt,
                                      std::shared_ptr<KeyStore> curve_keystore = nullptr);

        // Thread-safe, idempotent, and valid at any time (even before
        // StartServer): shuts down the ZMQ context, so the broker and every
        // worker's blocking recv fail with ETERM and StartServer winds down.
        // In-flight requests still execute, but their replies can no longer
        // be sent (a SYNC-acked insert may be durable yet unacknowledged).
        void RequestStop();

        // Default ZMQ worker count: one per LOGICAL core (hardware_concurrency()), at least 1. A SYNC insert holds its
        // worker for the whole fsync, so the number of workers is the number of SYNC calls in flight, and more in flight
        // means bigger group commits. Callers needing a SPECIFIC count (tests wanting a small, deterministic pool) should
        // keep passing an explicit value to the constructor instead of this. See the .cpp for the measurements.
        static int DefaultThreadCount();

        // How many requests of XStoreTunables::ZMQ_HEAVY_REQUEST_BYTES or more the broker lets the workers serve at once:
        // the worker count minus ZMQ_HEAVY_REQUEST_RESERVED_WORKERS_PERCENT of it (rounded down), at least 1. The reserved
        // workers only ever take lighter requests, so a burst of huge inserts waiting for memory cannot starve a query.
        static size_t HeavyRequestCap(int workers);
        // How many spare request threads a server of `workers` workers starts (XStoreTunables::ZMQ_SPARE_WORKERS_PERCENT). `env` is
        // XSTORE_RESERVED_THREADS: a number of threads (0 = none) that replaces it; anything else is ignored.
        [[nodiscard]] static int SpareThreadCount(int workers, const char *env);

        // Physical (not logical/SMT) CPU core count on this host, from /proc/cpuinfo; half the logical count (at least 1)
        // when that is unavailable. Used to charge the BatchQuery pread pool, see PreadPoolReserved.
        static int PhysicalCoreCount();

        // How many threads to tell XStorePreadPool::Init the ZMQ server claims: the worker count, but never more than the
        // physical core count. The pool is sized as cores minus this; workers beyond the physical cores mostly wait in
        // fsync, and charging them would shrink the pool (32 workers on 32 logical cores left it at its floor of 2:
        // -60% BatchQuery throughput, measured).
        [[nodiscard]] static size_t PreadPoolReserved(int workers, int physical_cores);
};

#endif //XSTORE_ZMQ_SERVER_H