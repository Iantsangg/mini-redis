#pragma once

#include "mini_redis/value.hpp"

#include <chrono>
#include <cstdint>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace mini_redis {

struct SnapshotRecord {
    std::string key;
    Value value;
    std::optional<std::int64_t> ttl_seconds;
};

enum class StoreStatus {
    Ok,
    Missing,
    WrongType,
    NotInteger,
};

struct StringResult {
    StoreStatus status{StoreStatus::Ok};
    std::optional<std::string> value;
};

struct IntegerResult {
    StoreStatus status{StoreStatus::Ok};
    std::int64_t value{0};
};

struct ListResult {
    StoreStatus status{StoreStatus::Ok};
    std::vector<std::string> values;
};

class Store {
public:
    using Clock = std::chrono::steady_clock;

    void set(std::string key, std::string value);
    [[nodiscard]] StringResult get(std::string_view key);
    [[nodiscard]] std::size_t del(std::string_view key);
    [[nodiscard]] bool exists(std::string_view key);
    [[nodiscard]] bool expire(std::string_view key, std::chrono::seconds ttl);
    [[nodiscard]] std::int64_t ttl(std::string_view key);
    [[nodiscard]] IntegerResult increment(std::string_view key, std::int64_t delta);
    [[nodiscard]] IntegerResult lpush(std::string key, std::string value);
    [[nodiscard]] StringResult rpop(std::string_view key);
    [[nodiscard]] ListResult lrange(std::string_view key, std::int64_t start, std::int64_t stop);

    void clear();
    void cleanupExpired();
    [[nodiscard]] std::vector<SnapshotRecord> snapshot();
    void loadSnapshot(const std::vector<SnapshotRecord>& records);

private:
    struct Entry {
        Value value;
        std::optional<Clock::time_point> expires_at;
    };

    [[nodiscard]] static bool isExpired(const Entry& entry, Clock::time_point now) noexcept;
    [[nodiscard]] bool eraseIfExpired(std::string_view key, Clock::time_point now);

    mutable std::shared_mutex mutex_;
    std::unordered_map<std::string, Entry> entries_;
};

} // namespace mini_redis

