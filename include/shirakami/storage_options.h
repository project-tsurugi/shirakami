#pragma once

#include <cstdint>
#include <cstring>
#include <ostream>

#include "logging.h"

namespace shirakami {

/**
 * @brief Storage Handle
 * @details Lower 32 bits is used for user specifying id, higher 32 bits is used
 * for shirakami specifying id.
 */
using Storage = std::uint64_t;

/**
 * @brief Special storage handle.
 * @details When user uses create_storage, user can select to use 2nd arg.
 * If user uses this for that, storage id is specified by shirakami, otherwise,
 *  storage id is specified by user.
 */
constexpr Storage storage_id_undefined{UINT64_MAX};

class storage_option {
public:
    using id_t = std::uint64_t;

    // constructor
    storage_option() = default;

    storage_option(id_t id) : id_(id) {} // NOLINT

    storage_option(id_t id, std::string_view pl)
        : id_(id), payload_(pl) {} // NOLINT

    // setter / getter
    void id(id_t id) { id_ = id; }

    [[nodiscard]] id_t id() const { return id_; }

    void payload(std::string_view sv) { payload_ = sv; }

    [[nodiscard]] std::string_view payload() const { return payload_; }

private:
    id_t id_{storage_id_undefined};

    std::string payload_{};
};

inline std::ostream& operator<<(std::ostream& out,
                                storage_option const& options) {
    out << "storage_option: id: " << std::to_string(options.id())
        << ", payload: " << shirakami_binstring(options.payload());
    return out;
}

class storage_metadata {
public:
    storage_metadata(Storage st, storage_option const& options)
            : st_(st), id_(options.id()), payload_(options.payload()) {}

    explicit storage_metadata(const std::string& val) {
        if (val.size() < (sizeof(st_) + sizeof(id_))) {
            // val size < Storage + id_t + payload
            st_ = storage_id_undefined;
            id_ = storage_id_undefined;
            payload_ = {};
            return;
        }
        constexpr std::size_t off_st = 0;
        constexpr std::size_t off_id = off_st + sizeof(st_);
        constexpr std::size_t off_payload = off_id + sizeof(id_);
        memcpy(&st_, val.data() + off_st, sizeof(st_)); // NOLINT
        memcpy(&id_, val.data() + off_id, sizeof(id_)); // NOLINT
        payload_ = val.substr(off_payload);
    }

    [[nodiscard]] std::string get_value() const {
        std::string value{};
        value.reserve(sizeof(st_) + sizeof(id_) + payload_.size());
        value.append(reinterpret_cast<const char*>(&st_), sizeof(st_)); // NOLINT
        value.append(reinterpret_cast<const char*>(&id_), sizeof(id_)); // NOLINT
        value.append(payload_);
        return value;
    }

    [[nodiscard]] Storage get_storage() const { return st_; }
    [[nodiscard]] storage_option get_options() const { return {id_, payload_}; }

    [[nodiscard]] bool is_invalid() const {
        return st_ == storage_id_undefined && id_ == storage_id_undefined;
    }

private:
    Storage st_{};
    storage_option::id_t id_{};
    std::string payload_{};
};

} // namespace shirakami
