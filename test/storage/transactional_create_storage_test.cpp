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

} // namespace shirakami::testing
