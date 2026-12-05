#pragma once
#include <pthread.h>
#include <system_error>

namespace xstore {

// A reader/writer lock in which a waiting writer shuts new readers out. std::shared_mutex is glibc's reader-preferring
// rwlock: a steady stream of readers would starve every writer. Works with std::lock_guard and std::shared_lock
// (hence the standard library's method names). A thread must never take it twice: a second shared lock deadlocks if a
// writer waits in between.
class WriterPreferredMutex {
public:
    WriterPreferredMutex() {
        pthread_rwlockattr_t attr;
        pthread_rwlockattr_init(&attr);
        pthread_rwlockattr_setkind_np(&attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
        const int error = pthread_rwlock_init(&lock_, &attr);
        pthread_rwlockattr_destroy(&attr);
        if (error != 0) throw std::system_error(error, std::system_category(), "pthread_rwlock_init");
    }
    ~WriterPreferredMutex() { pthread_rwlock_destroy(&lock_); }
    WriterPreferredMutex(const WriterPreferredMutex &) = delete;
    WriterPreferredMutex &operator=(const WriterPreferredMutex &) = delete;

    void lock() { Check(pthread_rwlock_wrlock(&lock_)); }
    void unlock() { pthread_rwlock_unlock(&lock_); }
    void lock_shared() { Check(pthread_rwlock_rdlock(&lock_)); }
    [[nodiscard]] bool try_lock_shared() { return pthread_rwlock_tryrdlock(&lock_) == 0; }
    void unlock_shared() { pthread_rwlock_unlock(&lock_); }

private:
    static void Check(int error) {
        if (error != 0) [[unlikely]] throw std::system_error(error, std::system_category(), "pthread_rwlock");
    }

    pthread_rwlock_t lock_;
};

}  // namespace xstore
