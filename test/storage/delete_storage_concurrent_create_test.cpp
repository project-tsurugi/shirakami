
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <mutex>
#include <string>
#include <thread>

#include "test_tool.h"

#include "shirakami/interface.h"

#include "glog/logging.h"
#include "gtest/gtest.h"

using namespace shirakami;

// While delete_storage() is deleting a storage with many records, a
// get_storage()/create_storage() for an unrelated key should not wait until
// the deletion completes. This mimics what Tsurugi does on
//   DROP TABLE t;           -- jogasaki calls delete_storage() in background
//   CREATE TABLE t2 (...);  -- sharksfin calls get_storage() and create_storage()

namespace shirakami::testing {

class delete_storage_concurrent_create_test : public ::testing::Test { // NOLINT
public:
    static void call_once_f() {
        google::InitGoogleLogging(
                "shirakami-test-storage-delete_storage_concurrent_create_test");
        // FLAGS_stderrthreshold = 0;
    }

    void SetUp() override {
        std::call_once(init_, call_once_f);
        init(); // NOLINT
    }

    void TearDown() override { fin(); }

private:
    static inline std::once_flag init_; // NOLINT
};

namespace {

std::string make_key(std::uint64_t i) {
    // 8-byte big endian, as jogasaki encodes BIGINT keys (sign bit aside)
    std::string ret(sizeof(i), '\0');
    for (std::size_t b = 0; b < sizeof(i); ++b) {
        ret[sizeof(i) - 1 - b] = static_cast<char>((i >> (b * 8U)) & 0xffU);
    }
    return ret;
}

std::int64_t elapsed_ms(std::chrono::steady_clock::time_point from,
                        std::chrono::steady_clock::time_point to) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(to - from)
            .count();
}

} // namespace

TEST_F(delete_storage_concurrent_create_test, create_while_deleting) { // NOLINT
    // records inserted by one session (one thread), as by a single
    // INSERT ... SELECT statement
    constexpr std::uint64_t record_count = 500'000;
    constexpr std::uint64_t records_per_tx = 10'000;

    Storage st{};
    ASSERT_OK(create_storage("t", st));
    Token s{};
    ASSERT_OK(enter(s));
    for (std::uint64_t i = 0; i < record_count; i += records_per_tx) {
        ASSERT_OK(tx_begin({s, transaction_options::transaction_type::SHORT}));
        for (std::uint64_t j = i; j < i + records_per_tx; ++j) {
            ASSERT_OK(insert(s, st, make_key(j), "0123456789abcdef"));
        }
        ASSERT_OK(commit(s)); // NOLINT
    }
    ASSERT_OK(leave(s));

    // DROP TABLE t
    std::atomic_bool delete_done{false};
    Status delete_rc{};
    auto delete_begin = std::chrono::steady_clock::now();
    std::chrono::steady_clock::time_point delete_end{};
    std::thread deleter{[&] {
        delete_rc = delete_storage(st);
        delete_end = std::chrono::steady_clock::now();
        delete_done = true;
    }};

    // let delete_storage() start its work
    std::this_thread::sleep_for(std::chrono::milliseconds(100)); // NOLINT
    bool deleted_too_fast = delete_done.load();

    // CREATE TABLE t2
    auto create_begin = std::chrono::steady_clock::now();
    Storage st2{};
    auto get_rc = get_storage("t2", st2);
    auto create_rc = create_storage("t2", st2);
    auto create_end = std::chrono::steady_clock::now();
    bool deleted_before_create_returned = delete_done.load();

    deleter.join();

    std::printf("delete_storage: %lld ms, get_storage+create_storage: %lld ms"
                " (started %lld ms after delete_storage)\n",
                static_cast<long long>(elapsed_ms(delete_begin, delete_end)),
                static_cast<long long>(elapsed_ms(create_begin, create_end)),
                static_cast<long long>(
                        elapsed_ms(delete_begin, create_begin)));

    ASSERT_OK(delete_rc);
    ASSERT_EQ(get_rc, Status::WARN_NOT_FOUND);
    ASSERT_OK(create_rc);
    if (deleted_too_fast) {
        GTEST_SKIP() << "delete_storage finished within 100 ms;"
                        " increase record_count";
    }
    // create_storage for another key must not wait for the deletion
    EXPECT_FALSE(deleted_before_create_returned);
}

} // namespace shirakami::testing
