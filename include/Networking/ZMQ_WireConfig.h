#pragma once
// Server-side wire compression settings and counters (docs/superpowers/specs/2026-11-22-wire-compression-design.md).
// Environment (read once): XSTORE_WIRE_CODECS (capability mask; 0 turns wire compression off in this server), XSTORE_WIRE_ZSTD_LEVEL,
// XSTORE_WIRE_COMPRESS_MIN_BYTES, XSTORE_WIRE_COMPRESS_MAX_BUSY (0..1, the busy fraction above which replies go raw).
#include "include/Networking/XStore_WireFrame.h"

#include <atomic>
#include <cctype>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdlib>

namespace xstore::wire {

struct Config {
    uint32_t codecs = xstore_wire::CODEC_MASK_ZSTD;
    int level = xstore_wire::DEFAULT_LEVEL;
    size_t min_bytes = xstore_wire::MIN_COMPRESS_BYTES;
    double max_busy = 0.7;
};

namespace detail {

[[nodiscard]] inline Config FromEnv() {
    Config c;
    if (const char *env = std::getenv("XSTORE_WIRE_CODECS")) {
        // strtoull accepts "-1" (as ULLONG_MAX) and an out-of-range value would be truncated by the narrowing: both are refused (default kept),
        // otherwise 4294967297 would read as 1. Bits of codecs this build does not implement are dropped.
        const char *digits = env;
        while (std::isspace(static_cast<unsigned char>(*digits))) ++digits;
        char *end = nullptr;
        errno = 0;
        const unsigned long long value = std::strtoull(digits, &end, 10);
        if (*digits != '-' && end != digits && *end == '\0' && errno != ERANGE && value <= UINT32_MAX)
            c.codecs = static_cast<uint32_t>(value & xstore_wire::CODEC_MASK_ZSTD);
    }
    if (const char *env = std::getenv("XSTORE_WIRE_ZSTD_LEVEL")) {
        char *end = nullptr;
        const long value = std::strtol(env, &end, 10);
        if (end != env && *end == '\0' && value >= -131072 && value <= 22) c.level = static_cast<int>(value);
    }
    if (const char *env = std::getenv("XSTORE_WIRE_COMPRESS_MIN_BYTES")) {
        char *end = nullptr;
        const unsigned long long value = std::strtoull(env, &end, 10);
        if (end != env && *end == '\0') c.min_bytes = static_cast<size_t>(value);
    }
    if (const char *env = std::getenv("XSTORE_WIRE_COMPRESS_MAX_BUSY")) {
        char *end = nullptr;
        const double value = std::strtod(env, &end);
        if (end != env && *end == '\0' && value >= 0.0 && value <= 1.0) c.max_busy = value;   // written so that nan fails it
    }
    return c;
}

// Atomics (relaxed): a test changes the settings while the server's workers are idle, and a plain struct would be a data race TSAN reports.
struct Stored {
    std::atomic<uint32_t> codecs;
    std::atomic<int> level;
    std::atomic<size_t> min_bytes;
    std::atomic<double> max_busy;
    explicit Stored(const Config &c) : codecs(c.codecs), level(c.level), min_bytes(c.min_bytes), max_busy(c.max_busy) {}
};

inline Stored &Instance() {
    static Stored stored(FromEnv());
    return stored;
}

}  // namespace detail

[[nodiscard]] inline Config Get() {
    detail::Stored &s = detail::Instance();
    return Config{s.codecs.load(std::memory_order_relaxed), s.level.load(std::memory_order_relaxed), s.min_bytes.load(std::memory_order_relaxed),
                  s.max_busy.load(std::memory_order_relaxed)};
}

inline void SetForTests(const Config &c) {
    detail::Stored &s = detail::Instance();
    s.codecs.store(c.codecs, std::memory_order_relaxed);
    s.level.store(c.level, std::memory_order_relaxed);
    s.min_bytes.store(c.min_bytes, std::memory_order_relaxed);
    s.max_busy.store(c.max_busy, std::memory_order_relaxed);
}

inline void ResetForTests() { SetForTests(detail::FromEnv()); }

// Process-wide, cumulative. "raw" = the uncompressed message size, "wire" = the frame size, both only for messages that were sent as frames.
struct Stats {
    std::atomic<uint64_t> requests_compressed{0};
    std::atomic<uint64_t> request_raw_bytes{0};
    std::atomic<uint64_t> request_wire_bytes{0};
    std::atomic<uint64_t> replies_compressed{0};
    std::atomic<uint64_t> reply_raw_bytes{0};
    std::atomic<uint64_t> reply_wire_bytes{0};
    std::atomic<uint64_t> replies_sent_raw_incompressible{0};   // qualified, but the frame would have been over 90 % of the raw size
    std::atomic<uint64_t> reply_compress_errors{0};             // qualified, but zstd failed (no context, compression error): sent raw
    std::atomic<uint64_t> frames_rejected{0};                   // a request frame that failed a check (unknown codec, too large, corrupt)
};

[[nodiscard]] inline Stats &GlobalStats() {
    static Stats stats;
    return stats;
}

}  // namespace xstore::wire
