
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
        test_double::log_channel_remove_entry::hook_func = nullptr;
        test_double::log_channel_add_storage::hook_func = nullptr;
        test_double::log_channel_remove_storage::hook_func = nullptr;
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
    test_double::log_channel_remove_entry::hook_func = [&mtx_ops, &ops] (
            [[maybe_unused]] test_double::log_channel_remove_entry::orig_type orig_func,
            [[maybe_unused]] limestone::api::log_channel* this_ptr,
            [[maybe_unused]] limestone::api::storage_id_type storage_id,
            [[maybe_unused]] std::string_view key,
            [[maybe_unused]] limestone::api::write_version_type write_version) -> void {
        VLOG(40) << "remove_entry storage_id:" << storage_id << " key:" << key;
        std::unique_lock lk{mtx_ops};
        ops.emplace_back("remove_entry", storage_id, key);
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
    test_double::log_channel_remove_storage::hook_func = [&mtx_ops, &ops] (
            [[maybe_unused]] test_double::log_channel_add_storage::orig_type orig_func,
            [[maybe_unused]] limestone::api::log_channel* this_ptr,
            [[maybe_unused]] limestone::api::storage_id_type storage_id,
            [[maybe_unused]] limestone::api::write_version_type write_version) -> void {
        VLOG(40) << "remove_storage storage_id:" << storage_id;
        std::unique_lock lk{mtx_ops};
        ops.emplace_back("remove_storage", storage_id, "");
    };

    // non-transactional create
    Storage st0;
    ASSERT_OK(create_storage("0", st0));
    wait_epoch_update();
    wait_epoch_update();
    {
        ASSERT_EQ(ops.size(), 2);
        int idx_storage = 0;
        int idx_entry = 1;
        if (std::get<0>(ops[0]) != "add_storage") { idx_storage = 1; idx_entry = 0; }
        EXPECT_EQ(std::get<0>(ops[idx_storage]), "add_storage");
        EXPECT_EQ(std::get<1>(ops[idx_storage]), st0);
        EXPECT_EQ(std::get<0>(ops[idx_entry]), "add_entry");
        EXPECT_EQ(std::get<1>(ops[idx_entry]), storage::meta_storage);
    }

    // cleanup
    ops.clear();

    // remove
    ASSERT_OK(delete_storage(st0));
    wait_epoch_update();
    wait_epoch_update();
    {
        ASSERT_EQ(ops.size(), 2);
        int idx_storage = 0;
        int idx_entry = 1;
        if (std::get<0>(ops[0]) != "remove_storage") { idx_storage = 1; idx_entry = 0; }
        EXPECT_EQ(std::get<0>(ops[idx_storage]), "remove_storage");
        EXPECT_EQ(std::get<1>(ops[idx_storage]), st0);
        EXPECT_EQ(std::get<0>(ops[idx_entry]), "remove_entry");
        EXPECT_EQ(std::get<1>(ops[idx_entry]), storage::meta_storage);
    }

    // cleanup
    ops.clear();

    // transactional create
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
    {
        ASSERT_EQ(ops.size(), 3);
        int idx_storage = -1;
        int idx_ms_entry = -1;
        int idx_st_entry = -1;
        for (int i = 0; i < 3; i++) {
            if (std::get<0>(ops[i]) == "add_storage") { idx_storage = i; }
            else if (std::get<1>(ops[i]) == storage::meta_storage) { idx_ms_entry = i; }
            else { idx_st_entry = i; }
        }
        ASSERT_NE(idx_storage, -1);
        ASSERT_NE(idx_ms_entry, -1);
        ASSERT_NE(idx_st_entry, -1);
        EXPECT_EQ(std::get<0>(ops[idx_storage]), "add_storage");
        EXPECT_EQ(std::get<1>(ops[idx_storage]), st);
        EXPECT_EQ(std::get<0>(ops[idx_ms_entry]), "add_entry");
        EXPECT_EQ(std::get<1>(ops[idx_ms_entry]), storage::meta_storage);
        EXPECT_EQ(std::get<0>(ops[idx_st_entry]), "add_entry");
        EXPECT_EQ(std::get<1>(ops[idx_st_entry]), st);
    }

    ASSERT_OK(leave(s));
}

} // namespace shirakami::testing
