
#include <algorithm>

#include "atomic_wrapper.h"
#include "storage.h"

#include "concurrency_control/interface/short_tx/include/short_tx.h"

#include "concurrency_control/include/helper.h"
#include "concurrency_control/include/session.h"
#include "concurrency_control/include/wp.h"

#include "database/include/logging.h"

#include "index/yakushima/include/interface.h"

#include "shirakami/logging.h"

#include "glog/logging.h"

namespace shirakami::short_tx {

// ==========
// locking
static void unlock_write_set(session* const ti) {
    auto process = [](Record* rec_ptr) {
        // detail info
        if (logging::get_enable_logging_detail_info()) {
            VLOG(log_trace)
                    << log_location_prefix_detail_info
                    << "unlock key " + std::string(rec_ptr->get_key_view());
        }
        rec_ptr->get_tidw_ref().unlock();
    };
    {
        std::shared_lock<std::shared_mutex> lk{ti->get_write_set().get_mtx()};
        if (ti->get_write_set().get_for_batch()) {
            for (auto&& itr : ti->get_write_set().get_ref_cont_for_bt()) {
                process(itr.first);
            }
        } else {
            for (auto&& itr : ti->get_write_set().get_ref_cont_for_occ()) {
                process(itr.get_rec_ptr());
            }
        }
    }
}


static void unlock_records(session* const ti, std::size_t num_locked) {
    auto process = [&num_locked](write_set_obj* wso_ptr) {
        if (num_locked == 0) { return; }
        // detail info
        if (logging::get_enable_logging_detail_info()) {
            VLOG(log_trace)
                    << log_location_prefix_detail_info
                    << "unlock key " +
                               std::string(
                                       wso_ptr->get_rec_ptr()->get_key_view());
        }

        wso_ptr->get_rec_ptr()->get_tidw_ref().unlock();

        // detail info
        if (logging::get_enable_logging_detail_info()) {
            VLOG(log_trace)
                    << log_location_prefix_detail_info
                    << "unlocked key " +
                               std::string(
                                       wso_ptr->get_rec_ptr()->get_key_view());
        }

        --num_locked;
    };
    {
        std::shared_lock<std::shared_mutex> lk{ti->get_write_set().get_mtx()};
        if (ti->get_write_set().get_for_batch()) {
            for (auto&& itr : ti->get_write_set().get_ref_cont_for_bt()) {
                process(&itr.second);
                if (num_locked == 0) { break; }
            }
        } else {
            for (auto&& itr : ti->get_write_set().get_ref_cont_for_occ()) {
                process(&itr);
                if (num_locked == 0) { break; }
            }
        }
    }
}

/**
 * This is called by only abort function
 */
static void change_inserting_records_state(session* const ti) {
    std::unordered_set<Storage> dirty{};
    auto process = [&dirty](write_set_obj* wso_ptr) {
        Record* rec_ptr = wso_ptr->get_rec_ptr();
        if (wso_ptr->get_op() == OP_TYPE::INSERT ||
            wso_ptr->get_op() == OP_TYPE::UPSERT) {
            // about tombstone count
            if (wso_ptr->get_inc_tombstone()) { // did inc
                rec_ptr->get_tidw_ref().lock();
                if (rec_ptr->get_shared_tombstone_count() == 0) {
                    LOG_FIRST_N(ERROR, 1)
                            << log_location_prefix << "unreachable path.";
                } else {
                    --rec_ptr->get_shared_tombstone_count();
                }
                rec_ptr->get_tidw_ref().unlock();
            }

            tid_word check{loadAcquire(rec_ptr->get_tidw_ref().get_obj())};
            // pre-check
            auto check_cd = [&check]() {
                return check.get_latest() && check.get_absent();
            };
            if (check_cd()) { // inserting state
                rec_ptr->get_tidw_ref().lock();
                check = loadAcquire(rec_ptr->get_tidw_ref().get_obj());

                // detail info
                if (logging::get_enable_logging_detail_info()) {
                    VLOG(log_trace)
                            << log_location_prefix_detail_info
                            << "unlock key " +
                                       std::string(rec_ptr->get_key_view());
                }

                // consider sharing tombstone
                if (rec_ptr->get_shared_tombstone_count() > 0) {
                    rec_ptr->get_tidw_ref().unlock();
                    return;
                }

                // main-check
                if (check_cd()) {
                    // inserting yet
                    tid_word tid{};
                    tid.set_absent(true);
                    tid.set_latest(false);
                    tid.set_lock(false);
                    tid.set_epoch(check.get_epoch());
                    tid.set_tid(check.get_tid());
                    rec_ptr->set_tid(tid); // and unlock
                    dirty.insert(wso_ptr->get_storage());
                } else {
                    // some operations interrupt and this is normal state.
                    rec_ptr->get_tidw_ref().unlock();
                }
            }
        }
    };
    {
        std::shared_lock<std::shared_mutex> lk{ti->get_write_set().get_mtx()};
        if (ti->get_write_set().get_for_batch()) {
            for (auto&& itr : ti->get_write_set().get_ref_cont_for_bt()) {
                process(&itr.second);
            }
        } else {
            for (auto&& itr : ti->get_write_set().get_ref_cont_for_occ()) {
                process(&itr);
            }
        }
    }
    garbage::set_dirty(dirty);
}
// ==========

Status abort(session* ti) { // NOLINT
    // about tx state
    ti->set_tx_state_if_valid(TxState::StateKind::ABORTED);

    /**
     * About inserted records.
     * This is for read phase user abort.
     * If this is not, the inserting record's inserting state will be not changed.
     */
    change_inserting_records_state(ti);

    // discard local storage
    for (auto& [new_st, key, options] : ti->get_created_storage_set()) {
VLOG(40) << new_st;
        auto rc = storage::delete_storage(new_st);
        if (rc != Status::OK) { // NOLINT
            LOG_FIRST_N(ERROR, 1)
                    << log_location_prefix << rc << ", unreachable path";
        }
    }

    ti->clean_up();
    return Status::OK;
}

static Status read_verify(session* ti, tid_word read_tid, tid_word check,
                          const Record* const rec_ptr, Storage storage) {
    if (
            // different tid
            read_tid.get_tid() != check.get_tid() ||
            // different epoch
            read_tid.get_epoch() != check.get_epoch() ||
            // locked and it's not own.
            (check.get_lock() &&
             ti->get_write_set().search(rec_ptr) == nullptr)) {
        return Status::ERR_CC;
    }
    // supplementary check for absent record
    if (check.get_absent()) {
        // Record GC may unhook the record pointed from local read sets.
        // If unhooked, rec_ptr in read set points to the Record in garbage::container_rec,
        // and not detect newly inserted alive record on yakushima.
        Record* rec_ptr2{};
        auto rc = get<Record>(storage, rec_ptr->get_key_view(), rec_ptr2);
        if (rc == Status::OK && rec_ptr2 != rec_ptr) {
            // another record is inserted at the same location (key) on yakushima

            // allow if rec_ptr2 is inserting record
            tid_word check2{};
            std::string unused{};
            auto rr = read_record(rec_ptr2, check2, unused, false);
            if (rr == Status::WARN_CONCURRENT_INSERT) { return Status::OK; }

            // the record is modified
            return Status::ERR_CC;
        }
    }
    return Status::OK;
}

static Status wp_verify(Storage const st, epoch::epoch_t const commit_epoch) {
    wp::wp_meta* wm{};
    auto rc{find_wp_meta(st, wm)};
    if (rc != Status::OK) {
        LOG(ERROR) << log_location_prefix
                   << "unreachable path. It strongly suspect that DML and DDL "
                      "are mixed."
                   << " rc:" << rc;
    }
    auto wps{wm->get_wped()};
    auto find_min_ep{wp::wp_meta::find_min_ep(wps)};
    if (find_min_ep != 0 && find_min_ep <= commit_epoch) {
        return Status::ERR_CC;
    }
    return Status::OK;
}

static Status read_wp_verify(session* const ti, epoch::epoch_t ce,
                             tid_word& commit_tid) {
    tid_word check{};
    std::vector<Storage> accessed_st{};
    for (auto&& itr : ti->get_read_set_for_stx()) {
        // wp verify (must do before read verify)
        auto read_st = itr.get_storage();
        // record read storage, and check wp once for each storage
        // note: if read from many storages, using unordered_set will be faster
        auto dup_it = std::find(accessed_st.begin(), accessed_st.end(), read_st);
        if (dup_it == accessed_st.end()) {
            accessed_st.emplace_back(read_st);
            if (wp_verify(read_st, ce) != Status::OK) {
                unlock_write_set(ti);
                std::unique_lock<std::mutex> lk{ti->get_mtx_result_info()};
                ti->get_result_info().set_key_storage_name(itr.get_rec_ptr()->get_key_view(), read_st);
                ti->set_result(reason_code::CC_OCC_WP_VERIFY);
                short_tx::abort(ti);
                return Status::ERR_CC;
            }
        }

        // read verify
        auto* rec_ptr = itr.get_rec_ptr();
        check.get_obj() = loadAcquire(rec_ptr->get_tidw_ref().get_obj());

        while (check.get_lock_by_gc()) {
            // gc takes locks equal or less than one lock.
            _mm_pause();
            check.get_obj() = loadAcquire(rec_ptr->get_tidw_ref().get_obj());
        }

        // verify
        // ==============================
        if (read_verify(ti, itr.get_tid(), check, rec_ptr, itr.get_storage()) != Status::OK) {
            unlock_write_set(ti);
            std::unique_lock<std::mutex> lk{ti->get_mtx_result_info()};
            ti->get_result_info().set_key_storage_name(rec_ptr->get_key_view(),
                                                       itr.get_storage());
            ti->set_result(reason_code::CC_OCC_READ_VERIFY);
            short_tx::abort(ti);
            return Status::ERR_CC;
        }
        // ==============================

        // compute timestamp
        commit_tid = std::max(check, commit_tid);
    }

    return Status::OK;
}

static Status sert_process_at_write_lock(write_set_obj* wso) {
    // check key exists yet
    std::string key{};
    wso->get_rec_ptr()->get_key(key);
    Record* rec_ptr{};
    auto rc = get<Record>(wso->get_storage(), key, rec_ptr);
    if (rc == Status::OK) {
        // the key exists and is hooked.
        // point (*1)
        if (wso->get_rec_ptr() != rec_ptr) {
            /**
             * if insert, it already incremented shared tombstone count.
             * if upsert, it cant be unhooked.
             */
            LOG_FIRST_N(ERROR, 1) << log_location_prefix << "unreachable path";
            wso->set_rec_ptr(rec_ptr); // for fail safe
        }

        // check ts
        tid_word check{loadAcquire(rec_ptr->get_tidw_ref().get_obj())};

        // detail info
        if (logging::get_enable_logging_detail_info()) {
            VLOG(log_trace)
                    << log_location_prefix_detail_info
                    << "lock key " + std::string(rec_ptr->get_key_view());
        }

    RE_LOCK: // NOLINT
        // locking
        rec_ptr->get_tidw_ref().lock();

        /**
         * recheck hooked yet. maybe unhooked between checking hooking and lock
         */
        rc = get<Record>(wso->get_storage(), key, rec_ptr);
        if (rc == Status::OK) {
            if (wso->get_rec_ptr() != rec_ptr) {
                LOG_FIRST_N(ERROR, 1)
                        << log_location_prefix << "unreachable path";
                // for fail safe
                wso->get_rec_ptr()->unlock();
                wso->set_rec_ptr(rec_ptr);
                goto RE_LOCK; // NOLINT
            }
        } else {
            // already unhooked
            LOG_FIRST_N(ERROR, 1) << log_location_prefix << "unreachable path";
            return Status::ERR_CC; // for fail safe
        }

        // locked and it is hooked yet

        // detail info
        if (logging::get_enable_logging_detail_info()) {
            VLOG(log_trace)
                    << log_location_prefix_detail_info
                    << "locked key " + std::string(rec_ptr->get_key_view());
        }

        check = loadAcquire(rec_ptr->get_tidw_ref().get_obj());
        if ((check.get_latest() && check.get_absent()) || // inserting state
            (!check.get_absent())                         // normal state
        ) {
            return Status::OK;
        }
        // it is deleted state
        // change it to inserting state.
        check.set_latest(true);
        rec_ptr->set_tid(check);

        return Status::OK;
    }
    LOG_FIRST_N(ERROR, 1) << log_location_prefix << "unreachable path";
    return Status::ERR_CC; // for fail safe
}

static Status write_lock(session* ti, tid_word& commit_tid) {
    std::size_t num_locked{0};
    // sorf if occ for deadlock avoidance
    ti->get_write_set().sort_if_ol();

    auto process = [ti, &commit_tid, &num_locked](write_set_obj* wso_ptr) {
        auto* rec_ptr{wso_ptr->get_rec_ptr()};
        auto abort_process = [ti, &num_locked]() {
            if (num_locked > 0) { unlock_records(ti, num_locked); }
            short_tx::abort(ti);
        };
        if (wso_ptr->get_op() == OP_TYPE::INSERT ||
            wso_ptr->get_op() == OP_TYPE::UPSERT) {
            // about sert common process
            auto rc = sert_process_at_write_lock(wso_ptr);
            ++num_locked;
            /**
             * NOTE: sert_process_at_write_lock must have locked the record
             */
            if (rc == Status::OK) {
                // may change op type, so should do continue explicitly.

                // about insert process
                if (wso_ptr->get_op() == OP_TYPE::INSERT) {
                    tid_word tid{rec_ptr->get_tidw_ref()};
                    if (tid.get_latest() && !tid.get_absent()) {
                        // the record is existing record (not inserting, deleted)
                        abort_process();
                        std::unique_lock<std::mutex> lk{
                                ti->get_mtx_result_info()};
                        ti->get_result_info().set_reason_code(
                                reason_code::KVS_INSERT);
                        ti->get_result_info().set_key_storage_name(
                                rec_ptr->get_key_view(),
                                wso_ptr->get_storage());
                        return Status::ERR_KVS;
                    }
                }
                // check Record version to update
                if (!rec_ptr->get_tidw_ref().get_absent()) {
                    commit_tid = std::max(commit_tid, rec_ptr->get_tidw_ref());
                }
                return Status::OK;
            }
            if (rc == Status::ERR_CC) {
                abort_process();
                return Status::ERR_CC;
            }
        } else if (wso_ptr->get_op() == OP_TYPE::UPDATE ||
                   wso_ptr->get_op() == OP_TYPE::DELETE) {
            // detail info
            if (logging::get_enable_logging_detail_info()) {
                VLOG(log_trace)
                        << log_location_prefix_detail_info
                        << "lock key " + std::string(rec_ptr->get_key_view());
            }

            // lock the record
            rec_ptr->get_tidw_ref().lock();

            // detail info
            if (logging::get_enable_logging_detail_info()) {
                VLOG(log_trace)
                        << log_location_prefix_detail_info
                        << "locked key " + std::string(rec_ptr->get_key_view());
            }

            commit_tid = std::max(commit_tid, rec_ptr->get_tidw_ref());
            ++num_locked;
            if (rec_ptr->get_tidw_ref().get_absent()) {
                abort_process();
                if (wso_ptr->get_op() == OP_TYPE::UPDATE) {
                    ti->set_result(reason_code::KVS_UPDATE);
                } else if (wso_ptr->get_op() == OP_TYPE::DELETE) {
                    ti->set_result(reason_code::KVS_DELETE);
                }
                std::unique_lock<std::mutex> lk{ti->get_mtx_result_info()};
                ti->get_result_info().set_key_storage_name(
                        rec_ptr->get_key_view(), wso_ptr->get_storage());
                return Status::ERR_KVS;
            }
        } else {
            LOG_FIRST_N(ERROR, 1) << log_location_prefix << "unreachable path";
            return Status::ERR_FATAL;
        }

        return Status::OK;
    };
    {
        std::shared_lock<std::shared_mutex> lk{ti->get_write_set().get_mtx()};
        if (ti->get_write_set().get_for_batch()) {
            for (auto&& itr : ti->get_write_set().get_ref_cont_for_bt()) {
                auto rc = process(&itr.second);
                if (rc != Status::OK) { return rc; }
            }
        } else {
            for (auto&& itr : ti->get_write_set().get_ref_cont_for_occ()) {
                auto rc = process(&itr);
                if (rc != Status::OK) { return rc; }
            }
        }
    }

    return Status::OK;
}

static Status write_phase(session* ti, epoch::epoch_t ce) {
    std::unordered_set<Storage> dirty{};
    auto process = [ti, ce, &dirty](write_set_obj* wso_ptr) {
        tid_word update_tid{ti->get_mrc_tid()};
        VLOG(log_trace) << "write. op type: " << wso_ptr->get_op() << ", key: \""
                        << binary_printer(wso_ptr->get_rec_ptr()->get_key_view())
                        << "\", value: \""
                        << binary_printer(wso_ptr->get_value_view()) << "\"";
        dirty.insert(wso_ptr->get_storage());
        switch (wso_ptr->get_op()) {
            case OP_TYPE::UPSERT:
            case OP_TYPE::INSERT: {
                // about tombstone count
                if (wso_ptr->get_inc_tombstone()) {
                    auto* rec_ptr = wso_ptr->get_rec_ptr();
                    // already locked tid
                    if (rec_ptr->get_shared_tombstone_count() == 0) {
                        LOG_FIRST_N(ERROR, 1)
                                << log_location_prefix << "unreachable path.";
                    } else {
                        --rec_ptr->get_shared_tombstone_count();
                    }
                }

                tid_word old_tid{wso_ptr->get_rec_ptr()->get_tidw_ref()};
                if (old_tid.get_latest() && old_tid.get_absent() &&
                    // DELETE'd Record (not-absent -> deleted) has non-zero epoch/tid
                    old_tid.get_epoch() == 0 && old_tid.get_tid() == 0) {
                    // set value
                    std::string vb{};
                    wso_ptr->get_value(vb);
                    wso_ptr->get_rec_ptr()->set_value(vb);

                    // set timestamp and unlock
                    wso_ptr->get_rec_ptr()->set_tid(update_tid);
                    break;
                }
                [[fallthrough]];
                // upsert is update
            }
            case OP_TYPE::DELETE: {
                if (wso_ptr->get_op() == OP_TYPE::DELETE) {
                    if (wso_ptr->get_rec_ptr()->get_shared_tombstone_count() ==
                        0) {
                        update_tid.set_absent(true);
                        update_tid.set_latest(false);
                    } else {
                        // consider for sharing tombstone by insert, block gc
                        update_tid.set_absent(true);
                        update_tid.set_latest(true);
                    }
                }
                [[fallthrough]];
            }
            case OP_TYPE::UPDATE: {
                tid_word old_tid{wso_ptr->get_rec_ptr()->get_tidw_ref()};
                if (ce > old_tid.get_epoch()) {
                    Record* rec_ptr{wso_ptr->get_rec_ptr()};
                    // append new version
                    // gen new version
                    std::string vb{};
                    if (wso_ptr->get_op() != OP_TYPE::DELETE) {
                        wso_ptr->get_value(vb);
                    }
                    version* new_v{
                            new version(update_tid, vb, rec_ptr->get_latest())};

                    // update old version tid
                    tid_word old_version_tid{old_tid};
                    old_version_tid.set_latest(false);
                    old_version_tid.set_lock(false);
                    rec_ptr->get_latest()->set_tid(old_version_tid);

                    // set version to latest
                    rec_ptr->set_latest(new_v);
                } else {
                    // update existing version
                    if (wso_ptr->get_op() != OP_TYPE::DELETE) {
                        std::string vb{};
                        wso_ptr->get_value(vb);
                        wso_ptr->get_rec_ptr()->set_value(vb);
                    }
                }
                // detail info
                if (logging::get_enable_logging_detail_info()) {
                    VLOG(log_trace)
                            << log_location_prefix_detail_info
                            << "unlock key " << wso_ptr->get_rec_ptr()->get_key_view();
                }

                // unlock the record
                wso_ptr->get_rec_ptr()->set_tid(update_tid);

                // detail info
                if (logging::get_enable_logging_detail_info()) {
                    VLOG(log_trace)
                            << log_location_prefix_detail_info
                            << "unlocked key " << wso_ptr->get_rec_ptr()->get_key_view();
                }

                break;
            }
            default: {
                LOG_FIRST_N(ERROR, 1)
                        << log_location_prefix << "impossible code path.";
                return Status::ERR_FATAL;
            }
        }
#ifdef PWAL
        // add log records to local wal buffer
        std::string key{};
        wso_ptr->get_rec_ptr()->get_key(key);
        std::string val{};
        wso_ptr->get_value(val);
        log_operation lo{};
        switch (wso_ptr->get_op()) {
            case OP_TYPE::INSERT: {
                lo = log_operation::INSERT;
                break;
            }
            case OP_TYPE::UPDATE: {
                lo = log_operation::UPDATE;
                break;
            }
            case OP_TYPE::UPSERT: {
                lo = log_operation::UPSERT;
                break;
            }
            case OP_TYPE::DELETE: {
                lo = log_operation::DELETE;
                break;
            }
            default: {
                LOG_FIRST_N(ERROR, 1)
                        << log_location_prefix << "unknown operation type.";
                return Status::ERR_FATAL;
            }
        }
        lpwal::write_version_type::minor_write_version_type minor_version = 1;
        auto st = wso_ptr->get_storage();
        if (st == storage::sequence_storage) {
            SequenceVersion version{};
            memcpy(&version, val.data(), sizeof(version));
            minor_version = version;
        } else {
            /**
             * To be larger than LTX.
             * Ltx's minor version is ltx id.
             */
            minor_version <<= 63; // NOLINT
            minor_version |= update_tid.get_tid();
            if (st == storage::meta_storage) {
                auto sm = storage_metadata(val);
                if (sm.get_storage() == storage_id_undefined && sm.get_options().id() == storage_id_undefined) {
                    LOG_FIRST_N(ERROR, 1) << log_location_prefix << "unreachable path";
                }
                // note for REMOVE_STORAGE: this write-version is calculated without reading any Records in
                // this storage, so it may be smaller than that of concurrent transactions writing this storage.
                ti->get_lpwal_handle().push_log(shirakami::lpwal::log_record(
                        (lo == log_operation::DELETE) ? log_operation::REMOVE_STORAGE : log_operation::ADD_STORAGE,
                        lpwal::write_version_type(update_tid.get_epoch(), minor_version),
                        sm.get_storage(), {}, {}, {}));
            }
        }
        ti->get_lpwal_handle().push_log(shirakami::lpwal::log_record(
                lo,
                lpwal::write_version_type(update_tid.get_epoch(),
                                          minor_version),
                st, key, val, wso_ptr->get_lobs()));
#endif
        return Status::OK;
    };

    {
#ifdef PWAL
        std::unique_lock<std::mutex> lk0{ti->get_lpwal_handle().get_mtx_logs()};
#endif
        std::shared_lock<std::shared_mutex> lk{ti->get_write_set().get_mtx()};
        if (ti->get_write_set().get_for_batch()) {
            for (auto&& itr : ti->get_write_set().get_ref_cont_for_bt()) {
                auto rc = process(&itr.second);
                if (rc == Status::OK) { continue; }
                if (rc == Status::ERR_FATAL) { return Status::ERR_FATAL; }
                LOG_FIRST_N(ERROR, 1)
                        << log_location_prefix << "impossible code path.";
                return Status::ERR_FATAL;
            }
        } else {
            for (auto&& itr : ti->get_write_set().get_ref_cont_for_occ()) {
                auto rc = process(&itr);
                if (rc == Status::OK) { continue; }
                if (rc == Status::ERR_FATAL) { return Status::ERR_FATAL; }
                LOG_FIRST_N(ERROR, 1)
                        << log_location_prefix << "impossible code path.";
                return Status::ERR_FATAL;
            }
        }
    }
    garbage::set_dirty(dirty);

    return Status::OK;
}

static void compute_commit_tid(session* ti, epoch::epoch_t ce, tid_word& commit_tid) {
    // about tid
    auto tid_a{commit_tid};
    tid_a.inc_tid();

    // about linearizable for same worker
    auto tid_b{ti->get_mrc_tid()};
    tid_b.inc_tid();

    // about epoch
    tid_word tid_c{};
    tid_c.set_epoch(ce);

    commit_tid = std::max({tid_a, tid_b, tid_c});
    commit_tid.set_lock(false);
    commit_tid.set_absent(false);
    commit_tid.set_latest(true);
    commit_tid.set_by_short(true);

    ti->set_mrc_tid(commit_tid);
}

static void register_point_read_by_short(session* const ti) {
    auto ce{ti->get_mrc_tid().get_epoch()};

    std::set<Record*> recs{};
    for (auto&& itr : ti->get_read_set_for_stx()) {
        recs.insert(itr.get_rec_ptr());
    }

    for (auto&& itr : recs) {
        auto& ro{itr->get_read_by()};
        ro.push(ce);
    }
}

static void register_range_read_by_short(session* const ti) {
    auto ce{ti->get_mrc_tid().get_epoch()};

    {
        //take read lock
        std::shared_lock<std::shared_mutex> lk{
                ti->get_mtx_range_read_by_short_set()};
        for (auto&& itr : ti->get_range_read_by_short_set()) { itr->push(ce); }
    }
}

static void process_tx_state(session* ti,
                             [[maybe_unused]] epoch::epoch_t durable_epoch) {
    if (ti->get_has_current_tx_state_handle()) {
// this tx state is checked
#ifdef PWAL
        ti->get_current_tx_state_ptr()->set_durable_epoch(durable_epoch);
        ti->get_current_tx_state_ptr()->set_kind(
                TxState::StateKind::WAITING_DURABLE);
#else
        ti->get_current_tx_state_ptr()->set_kind(TxState::StateKind::DURABLE);
#endif
    }
}

extern Status commit(session* const ti) {
    auto abort_and_call_ccb = [ti](Status rc) {
        short_tx::abort(ti);
        ti->call_commit_callback(rc, ti->get_result_info().get_reason_code(),
                                 0);
    };

    // expose local storage (write_storage_metadata)
    if (!ti->get_created_storage_set().empty()) {
        for (auto& [new_st, key, options] : ti->get_created_storage_set()) {
            write_storage_metadata(ti, key, new_st, options);
        }
    }

    // write lock phase
    tid_word commit_tid{};
    auto rc{write_lock(ti, commit_tid)};
    if (rc != Status::OK) {
        abort_and_call_ccb(rc);
        return rc;
    }

    // lock before get global epoch (for Record epoch)
    ti->lock_short_expose_ongoing();

    epoch::epoch_t ce{epoch::get_global_epoch()};

    // read wp verify
    rc = read_wp_verify(ti, ce, commit_tid);
    if (rc != Status::OK) {
        unlock_write_set(ti);
        ti->unlock_short_expose_ongoing_and_refresh_epoch();
        abort_and_call_ccb(rc);
        return rc;
    }

    // node verify
    rc = ti->get_node_set().node_verify();
    if (rc != Status::OK) {
        unlock_write_set(ti);
        ti->set_result(reason_code::CC_OCC_PHANTOM_AVOIDANCE);
        ti->unlock_short_expose_ongoing_and_refresh_epoch();
        abort_and_call_ccb(rc);
        return rc;
    }

    compute_commit_tid(ti, ce, commit_tid);

    // check local storage conflict
    std::unique_lock st_lk{storage::get_mtx_key_handle_map(), std::defer_lock};
    if (!ti->get_created_storage_set().empty()) {
        st_lk.lock();
        // check
        for (auto& [new_st, key, opts] : ti->get_created_storage_set()) {
            Storage st{};
            if (storage::key_handle_map_get_storage_without_lock(key, st) ==
                Status::OK) {
                abort_and_call_ccb(Status::ERR_CC);
                return Status::ERR_CC;
            }
        }
    }

    // all verify done, then expose

    // expose local storage
    if (!ti->get_created_storage_set().empty()) {
        for (auto& [new_st, key, options] : ti->get_created_storage_set()) {
            if (storage::key_handle_map_push_storage_without_lock(key, new_st) != Status::OK) {
                LOG_FIRST_N(ERROR, 1) << log_location_prefix << "unreachable path";
                abort_and_call_ccb(Status::ERR_FATAL);
                return Status::ERR_FATAL;
            }
//            write_storage_metadata(ti, key, new_st, options);
        }
        st_lk.unlock();
    }

    // write phase
    rc = write_phase(ti, ce);
    if (rc != Status::OK) {
        ti->unlock_short_expose_ongoing_and_refresh_epoch();
        if (rc == Status::ERR_FATAL) { return Status::ERR_FATAL; }
        LOG_FIRST_N(ERROR, 1) << log_location_prefix << "impossible code path.";
        return Status::ERR_FATAL;
    }

    // This calculation can be done outside the critical section.
    register_point_read_by_short(ti);
    register_range_read_by_short(ti);

    // sequence process
    // This must be after cc commit and before log process
    ti->commit_sequence(ti->get_mrc_tid());
    ti->unlock_short_expose_ongoing_and_refresh_epoch();

    auto this_dm = epoch::get_global_epoch();
#if defined(PWAL)
    {
        auto& handle = ti->get_lpwal_handle();
        std::unique_lock lk{handle.get_mtx_logs()};
        if (handle.get_begun_session()) { this_dm = handle.get_durable_epoch(); }
    }
#endif

    // about tx state
    process_tx_state(ti, this_dm);

    // clean up local set
    ti->clean_up();

    // set transaction result
    ti->set_result(reason_code::UNKNOWN);

    ti->call_commit_callback(rc, {}, this_dm);

    // flush log if need
#if defined(PWAL)
    auto oldest_log_epoch{ti->get_lpwal_handle().get_min_log_epoch()};
    // think the wal buffer is empty due to background thread's work
    if (oldest_log_epoch != 0 && // mean the wal buffer is not empty.
        // buffering-disabled OR buffered-log-is-old
        (!session::optflag_occ_epoch_buffering || oldest_log_epoch != epoch::get_global_epoch())) {
        // should flush
        shirakami::lpwal::flush_log(static_cast<void*>(ti));
    }
#endif

    return Status::OK;
}

} // namespace shirakami::short_tx
