
#include <emmintrin.h>
#include <mutex>
#include <string>

#include "test_tool.h"
#include "concurrency_control/include/epoch.h"
#include "shirakami/interface.h"
#include "shirakami/api_storage.h"
#include "shirakami/binary_printer.h"
#include "shirakami/scheme.h"
#include "shirakami/storage_options.h"
#include "shirakami/transaction_options.h"

namespace shirakami::testing {

using namespace shirakami;

class search_wp : public ::testing::Test { // NOLINT
public:
    static void call_once_f() {
        google::InitGoogleLogging(
                "shirakami-test-concurrency_control-hybrid-search_wp-"
                "search_wp_test");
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

TEST_F(search_wp, short_search_find_wp) { // NOLINT
    Token short_s{};
    Token long_s{};
    Storage st{};
    ASSERT_EQ(Status::OK, create_storage("s", st));
    ASSERT_EQ(Status::OK, enter(short_s));
    ASSERT_EQ(Status::OK, enter(long_s));
    ASSERT_EQ(Status::OK, tx_begin({long_s,
                                    transaction_options::transaction_type::LONG,
                                    {st}}));
    wait_epoch_update(); // valid ^^ wp.
    std::string vb{};
    ASSERT_EQ(
            Status::OK,
            tx_begin({short_s, transaction_options::transaction_type::SHORT}));
    ASSERT_EQ(Status::ERR_CC, search_key(short_s, st, "k", vb));
    ASSERT_EQ(transaction_result_info(short_s)->get_reason_code(), reason_code::CC_OCC_WP_VERIFY);
    ASSERT_EQ(transaction_result_info(short_s)->get_storage_name(), "s");
    ASSERT_EQ(transaction_result_info(short_s)->get_key(), "k");
    ASSERT_EQ(Status::OK, leave(short_s));
    ASSERT_EQ(Status::OK, leave(long_s));
}

TEST_F(search_wp, short_commit_wp_verify) {
    Token short_s{};
    Token long_s{};
    Storage st{};
    ASSERT_OK(create_storage("s", st));
    ASSERT_OK(enter(short_s));
    ASSERT_OK(enter(long_s));
    ASSERT_OK(tx_begin({short_s, transaction_options::transaction_type::SHORT}));
    ASSERT_OK(upsert(short_s, st, "k", "v"));
    ASSERT_OK(commit(short_s));

    ASSERT_OK(tx_begin({short_s, transaction_options::transaction_type::SHORT}));
    std::string vb{};
    ASSERT_OK(search_key(short_s, st, "k", vb));
    ASSERT_OK(tx_begin({long_s, transaction_options::transaction_type::LONG, {st}}));
    wait_epoch_update();
    ASSERT_EQ(Status::ERR_CC, commit(short_s));
    ASSERT_EQ(transaction_result_info(short_s)->get_reason_code(), reason_code::CC_OCC_WP_VERIFY);
    ASSERT_EQ(transaction_result_info(short_s)->get_storage_name(), "s");
    ASSERT_EQ(transaction_result_info(short_s)->get_key(), "k");
    ASSERT_OK(commit(long_s));
    ASSERT_OK(leave(short_s));
    ASSERT_OK(leave(long_s));
}

} // namespace shirakami::testing
