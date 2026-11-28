#include "mini_test.hpp"
#include "pp/bench.hpp"
#include "pp/lab02.hpp"

#include <stdexcept>

TEST("spinlock: взаимное исключение при 4 потоках") {
    const auto result = pp::lab02::run_mutex(pp::lab02::Impl::Spin, 4, 2000);
    CHECK_EQ(result.total, 8000u);
    CHECK_EQ(result.expected, 8000u);
    CHECK_EQ(result.max_inside, 1u);
}

TEST("spinlock: try_lock ведёт себя как захват") {
    pp::lab02::SpinLock lock;
    CHECK(lock.try_lock());
    CHECK(!lock.try_lock());
    lock.unlock();
    CHECK(lock.try_lock());
    lock.unlock();
}

TEST("mutex: точность счётчика на 1, 2, 8, 16 и 33 потоках") {
    CHECK_EQ(pp::lab02::run_mutex(pp::lab02::Impl::Mutex, 1, 10000).total, 10000u);
    CHECK_EQ(pp::lab02::run_mutex(pp::lab02::Impl::Mutex, 2, 10000).total, 20000u);
    CHECK_EQ(pp::lab02::run_mutex(pp::lab02::Impl::Mutex, 8, 10000).total, 80000u);
    CHECK_EQ(pp::lab02::run_mutex(pp::lab02::Impl::Mutex, 16, 5000).total, 80000u);
    CHECK_EQ(pp::lab02::run_mutex(pp::lab02::Impl::Mutex, 33, 2000).total, 66000u);
}

TEST("mutex: внутри критической секции всегда не больше одного потока") {
    const auto result = pp::lab02::run_mutex(pp::lab02::Impl::Mutex, 8, 5000);
    CHECK_EQ(result.max_inside, 1u);
    CHECK_EQ(result.total, result.expected);
}

TEST("mutex: try_lock не блокируется и уважает занятость") {
    pp::lab02::Mutex mutex;
    CHECK(mutex.try_lock());
    CHECK(!mutex.try_lock());
    mutex.unlock();
    CHECK(mutex.try_lock());
    mutex.unlock();
}

TEST("mutex: LockGuard освобождает блокировку на выходе из области видимости") {
    pp::lab02::Mutex mutex;
    {
        pp::lab02::LockGuard guard(mutex);
        CHECK(!mutex.try_lock());
    }
    CHECK(mutex.try_lock());
    mutex.unlock();
}

TEST("rwlock: нет нарушений инварианта и записи доходят все") {
    const auto result = pp::lab02::run_rwlock(4, 2, 2000);
    CHECK_EQ(result.violations, 0u);
    CHECK_EQ(result.writes, result.expected_writes);
    CHECK_EQ(result.expected_writes, 4000u);
    CHECK_EQ(result.max_writers, 1u);
}

TEST("rwlock: читатели действительно идут параллельно") {
    const auto result = pp::lab02::run_rw_parallel(4, 2000);
    CHECK(result.max_concurrent_readers > 1);
}

TEST("rwlock: писатель не голодает под непрерывным потоком читателей") {
    const auto result = pp::lab02::run_rw_nostarve(8, 200);
    CHECK(result.writer_acquisitions > 0);
    CHECK(result.total_ms >= 200.0);
}

TEST("rwlock: try-варианты уважают занятость") {
    pp::lab02::RWLock lock;
    CHECK(lock.try_lock_read());
    CHECK(lock.try_lock_read());
    CHECK(!lock.try_lock_write());
    lock.unlock_read();
    lock.unlock_read();
    CHECK(lock.try_lock_write());
    CHECK(!lock.try_lock_read());
    lock.unlock_write();
    CHECK_EQ(lock.raw_state(), 0u);
}

TEST("guard: исключение внутри секции не оставляет блокировку захваченной") {
    pp::lab02::Mutex mutex;
    try {
        pp::lab02::LockGuard guard(mutex);
        throw std::runtime_error("сбой внутри критической секции");
    } catch (const std::runtime_error&) {
    }
    CHECK(mutex.try_lock());
    mutex.unlock();
}

TEST("baseline: стандартный мьютекс даёт то же число операций") {
    const auto result = pp::lab02::run_mutex_baseline(4, 5000);
    CHECK_EQ(result.total, 20000u);
    CHECK_EQ(result.expected, 20000u);
    CHECK_EQ(result.max_inside, 1u);
}

TEST("bench: три реализации выполняют заявленный объём работы") {
    const auto custom = pp::lab02::run_bench(pp::lab02::Impl::Mutex, 2, 20000);
    CHECK_EQ(custom.ops, 40000u);
    CHECK(custom.ops_per_sec > 0.0);

    const auto spin = pp::lab02::run_bench(pp::lab02::Impl::Spin, 2, 20000);
    CHECK_EQ(spin.ops, 40000u);

    const auto standard = pp::lab02::run_bench(pp::lab02::Impl::Std, 2, 20000);
    CHECK_EQ(standard.ops, 40000u);
}

TEST("trylock: полная самопроверка проходит") {
    const auto result = pp::lab02::run_trylock();
    CHECK(result.ok);
    CHECK(result.checks >= 10);
}

int main() {
    return mini::run_all();
}
