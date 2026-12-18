/**
 * @file
 * @brief test about transactional create
 */

#include <mutex>

#include "test_tool.h"

#include "concurrency_control/include/ongoing_tx.h"

#include "storage.h"

#include "shirakami/interface.h"


using namespace shirakami;

namespace shirakami::testing {

class transactional_create_storage_test : public ::testing::Test { // NOLINT
public:
    static void call_once_f() {
        google::InitGoogleLogging("shirakami-test-storage-storage_test");
        // FLAGS_stderrthreshold = 0; // output more than INFO
    }

    void SetUp() override {
        std::call_once(init_, call_once_f);
        init(); // NOLINT
    }

    void TearDown() override { fin(); }

private:
    static inline std::once_flag init_; // NOLINT
};

TEST_F(transactional_create_storage_test, create_storage_commit_test) { // NOLINT
    Token s{};
    Storage st{};
    ASSERT_OK(enter(s));
    ASSERT_OK(tx_begin({s, transaction_options::transaction_type::SHORT}));
    ASSERT_OK(create_storage(s, "s", st));
    ASSERT_OK(upsert(s, st, "k", "v")); // can write to this storage
    ASSERT_OK(commit(s));

    // after commit, storage exists
    ASSERT_EQ(Status::OK, storage::exist_storage(st));

    ASSERT_OK(leave(s));
}

TEST_F(transactional_create_storage_test, create_storage_abort_test) { // NOLINT
    Token s{};
    Storage st{};
    ASSERT_OK(enter(s));
    ASSERT_OK(tx_begin({s, transaction_options::transaction_type::SHORT}));
    ASSERT_OK(create_storage(s, "s", st));
    ASSERT_OK(upsert(s, st, "k", "v")); // can write to this storage
    ASSERT_OK(abort(s));

    // after abort, storage does not exist
    ASSERT_EQ(Status::WARN_NOT_FOUND, storage::exist_storage(st));

    ASSERT_OK(leave(s));
}

TEST_F(transactional_create_storage_test, create_storage_crush_test) { // NOLINT
#ifndef PWAL
    GTEST_SKIP() << "only with PWAL";
#endif

    // very fragile test: no way to fully control wal flush timing
    //if (true) { GTEST_SKIP() << "depends log flush timing"; } // NOLINT

    // wait lpwal background worker flushing all
    wait_epoch_update();
    wait_epoch_update();
    lpwal::set_stopping(true); // stop lpwal background worker
    wait_epoch_update();
    wait_epoch_update();

    std::map<log_operation, int> cnt;
    int cnt_all;

    auto op_count = [&cnt, &cnt_all] {
        cnt.clear();
        cnt_all = 0;
        for (auto&& es : session_table::get_session_table()) {
            auto& h = es.get_lpwal_handle();
            std::unique_lock<std::mutex> lk{h.get_mtx_logs()};
            for (auto&& l : h.get_logs()) {
                VLOG(10) << l.get_operation();
                cnt[l.get_operation()]++;
                cnt_all++;
            }
        }
    };

    Token s{};
    Storage st{};
    ASSERT_OK(enter(s));
    ASSERT_OK(enter(s));
    ASSERT_OK(tx_begin({s, transaction_options::transaction_type::SHORT}));
    ASSERT_OK(create_storage(s, "s", st));
    ASSERT_OK(upsert(s, st, "k", "v")); // can write to this storage

    op_count();
    EXPECT_EQ(cnt_all, 0);

    ASSERT_OK(commit(s));

    op_count();
    EXPECT_EQ(cnt[log_operation::UPSERT], 1);
    EXPECT_EQ(cnt[log_operation::ADD_STORAGE], 1);
    EXPECT_EQ(cnt_all, 2);

    ASSERT_OK(leave(s));
}

} // namespace shirakami::testing
