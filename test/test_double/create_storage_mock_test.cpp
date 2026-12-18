
#include "concurrency_control/include/session.h"
#include "storage.h"

#include "gtest/gtest.h"
#include "glog/logging.h"

#include "test_tool.h"
#include "doubles/limestone_double.h"

namespace shirakami::testing {

using namespace shirakami;

class create_storage_mock_test : public ::testing::Test {
public:
    static void call_once_f() {
        google::InitGoogleLogging("shirakami-test-test_double-create_storage_mock_test");
        // FLAGS_stderrthreshold = 0; // output more than INFO
    }
    void SetUp() override {
        std::call_once(init_google_, call_once_f);
        init(); // NOLINT
    }

    void TearDown() override {
        fin();
        test_double::log_channel_add_entry1::hook_func = nullptr;
        test_double::log_channel_add_entry2::hook_func = nullptr;
        test_double::log_channel_add_storage::hook_func = nullptr;
        test_double::datastore_switch_available_boundary_version::hook_func = nullptr;
    }

private:
    static inline std::once_flag init_google_;
};

TEST_F(create_storage_mock_test, create_storage_crush_test) {
    std::mutex mtx_ops;
    std::vector<std::tuple<std::string, limestone::api::storage_id_type, std::string>> ops;
    // prepare

    // test double
    test_double::log_channel_add_entry1::hook_func = [&mtx_ops, &ops] (
            [[maybe_unused]] test_double::log_channel_add_entry1::orig_type orig_func,
            [[maybe_unused]] limestone::api::log_channel* this_ptr,
            [[maybe_unused]] limestone::api::storage_id_type storage_id,
            [[maybe_unused]] std::string_view key, [[maybe_unused]] std::string_view value,
            [[maybe_unused]] limestone::api::write_version_type write_version) -> void {
        VLOG(40) << "add_entry 1 storage_id:" << storage_id << " key:" << key;
        std::unique_lock lk{mtx_ops};
        ops.emplace_back("add_entry", storage_id, key);
    };
    test_double::log_channel_add_entry2::hook_func = [&mtx_ops, &ops] (
            [[maybe_unused]] test_double::log_channel_add_entry2::orig_type orig_func,
            [[maybe_unused]] limestone::api::log_channel* this_ptr,
            [[maybe_unused]] limestone::api::storage_id_type storage_id,
            [[maybe_unused]] std::string_view key, [[maybe_unused]] std::string_view value,
            [[maybe_unused]] limestone::api::write_version_type write_version,
            [[maybe_unused]] const std::vector<limestone::api::blob_id_type>& large_objects) -> void {
        VLOG(40) << "add_entry 2 storage_id:" << storage_id << " key:" << key;
        std::unique_lock lk{mtx_ops};
        ops.emplace_back("add_entry", storage_id, key);
    };
    test_double::log_channel_add_storage::hook_func = [&mtx_ops, &ops] (
            [[maybe_unused]] test_double::log_channel_add_storage::orig_type orig_func,
            [[maybe_unused]] limestone::api::log_channel* this_ptr,
            [[maybe_unused]] limestone::api::storage_id_type storage_id,
            [[maybe_unused]] limestone::api::write_version_type write_version) -> void {
        VLOG(40) << "add_storage storage_id:" << storage_id;
        std::unique_lock lk{mtx_ops};
        ops.emplace_back("add_storage", storage_id, "");
    };

    // non-transactional
    Storage st0;
    ASSERT_OK(create_storage("0", st0));
    wait_epoch_update();
    wait_epoch_update();
    ASSERT_EQ(ops.size(), 2);
    EXPECT_EQ(std::get<0>(ops[0]), "add_storage");
    EXPECT_EQ(std::get<0>(ops[1]), "add_entry");
    EXPECT_EQ(std::get<1>(ops[1]), storage::meta_storage);

    // cleanup
    std::unique_lock lk{mtx_ops};
    ops.clear();
    lk.unlock();

    // transactional
    Token s{};
    Storage st{};
    ASSERT_OK(enter(s));
    ASSERT_OK(tx_begin({s, transaction_options::transaction_type::SHORT}));
    ASSERT_OK(create_storage(s, "s", st));
    ASSERT_OK(upsert(s, st, "k", "v")); // can write to this storage

    wait_epoch_update();
    wait_epoch_update();
    EXPECT_EQ(ops.size(), 0);

    ASSERT_OK(commit(s));

    wait_epoch_update();
    wait_epoch_update();
    ASSERT_EQ(ops.size(), 3);
    EXPECT_EQ(std::get<0>(ops[0]), "add_entry");
    EXPECT_EQ(std::get<0>(ops[1]), "add_storage");
    EXPECT_EQ(std::get<1>(ops[0]), std::get<1>(ops[1]));
    EXPECT_EQ(std::get<0>(ops[2]), "add_entry");
    EXPECT_EQ(std::get<1>(ops[2]), storage::meta_storage);

    ASSERT_OK(leave(s));
}

} // namespace shirakami::testing
