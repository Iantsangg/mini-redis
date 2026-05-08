#include "mini_redis/store.hpp"

#include <charconv>
#include <limits>
#include <mutex>

namespace mini_redis {

bool Value::isString() const noexcept {
    return std::holds_alternative<std::string>(data);
}

bool Value::isList() const noexcept {
    return std::holds_alternative<List>(data);
}

const std::string* Value::asString() const noexcept {
    return std::get_if<std::string>(&data);
}

std::string* Value::asString() noexcept {
    return std::get_if<std::string>(&data);
}

const List* Value::asList() const noexcept {
    return std::get_if<List>(&data);
}

List* Value::asList() noexcept {
    return std::get_if<List>(&data);
}

namespace {

[[nodiscard]] std::string ownedKey(std::string_view key) {
    return std::string(key.data(), key.size());
}

[[nodiscard]] bool parseInt64(std::string_view text, std::int64_t& value) {
    const char* begin = text.data();
    const char* end = begin + text.size();
    const auto [ptr, ec] = std::from_chars(begin, end, value);
    return ec == std::errc{} && ptr == end;
}

[[nodiscard]] std::int64_t remainingSecondsRoundedUp(Store::Clock::time_point expires_at, Store::Clock::time_point now) {
    if (expires_at <= now) {
        return 0;
    }
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(expires_at - now);
    return static_cast<std::int64_t>((remaining.count() + 999) / 1000);
}

} // namespace

void Store::set(std::string key, std::string value) {
    std::unique_lock lock(mutex_);
    entries_[std::move(key)] = Entry{Value{std::move(value)}, std::nullopt};
}

StringResult Store::get(std::string_view key) {
    const auto now = Clock::now();
    {
        std::shared_lock lock(mutex_);
        const auto it = entries_.find(ownedKey(key));
        if (it == entries_.end()) {
            return {StoreStatus::Missing, std::nullopt};
        }
        if (isExpired(it->second, now)) {
            // Fall through and erase under an exclusive lock.
        } else if (const auto* value = it->second.value.asString()) {
            return {StoreStatus::Ok, *value};
        } else {
            return {StoreStatus::WrongType, std::nullopt};
        }
    }

    if (eraseIfExpired(key, now)) {
        return {StoreStatus::Missing, std::nullopt};
    }

    std::shared_lock lock(mutex_);
    const auto it = entries_.find(ownedKey(key));
    if (it == entries_.end()) {
        return {StoreStatus::Missing, std::nullopt};
    }
    if (const auto* value = it->second.value.asString()) {
        return {StoreStatus::Ok, *value};
    }
    return {StoreStatus::WrongType, std::nullopt};
}

std::size_t Store::del(std::string_view key) {
    const auto now = Clock::now();
    std::unique_lock lock(mutex_);
    const auto it = entries_.find(ownedKey(key));
    if (it == entries_.end()) {
        return 0;
    }
    if (isExpired(it->second, now)) {
        entries_.erase(it);
        return 0;
    }
    entries_.erase(it);
    return 1;
}

bool Store::exists(std::string_view key) {
    const auto now = Clock::now();
    {
        std::shared_lock lock(mutex_);
        const auto it = entries_.find(ownedKey(key));
        if (it == entries_.end()) {
            return false;
        }
        if (!isExpired(it->second, now)) {
            return true;
        }
    }
    (void)eraseIfExpired(key, now);
    return false;
}

bool Store::expire(std::string_view key, std::chrono::seconds ttl) {
    const auto now = Clock::now();
    std::unique_lock lock(mutex_);
    const auto it = entries_.find(ownedKey(key));
    if (it == entries_.end()) {
        return false;
    }
    if (isExpired(it->second, now)) {
        entries_.erase(it);
        return false;
    }
    it->second.expires_at = now + ttl;
    return true;
}

std::int64_t Store::ttl(std::string_view key) {
    const auto now = Clock::now();
    {
        std::shared_lock lock(mutex_);
        const auto it = entries_.find(ownedKey(key));
        if (it == entries_.end()) {
            return -2;
        }
        if (isExpired(it->second, now)) {
            // Fall through and erase under an exclusive lock.
        } else if (!it->second.expires_at.has_value()) {
            return -1;
        } else {
            return remainingSecondsRoundedUp(*it->second.expires_at, now);
        }
    }
    (void)eraseIfExpired(key, now);
    return -2;
}

IntegerResult Store::increment(std::string_view key, std::int64_t delta) {
    const auto now = Clock::now();
    std::unique_lock lock(mutex_);
    const auto owned_key = ownedKey(key);
    auto it = entries_.find(owned_key);
    if (it == entries_.end() || isExpired(it->second, now)) {
        if (it != entries_.end()) {
            entries_.erase(it);
        }
        const std::int64_t value = delta;
        entries_[owned_key] = Entry{Value{std::to_string(value)}, std::nullopt};
        return {StoreStatus::Ok, value};
    }

    auto* current = it->second.value.asString();
    if (current == nullptr) {
        return {StoreStatus::WrongType, 0};
    }

    std::int64_t value = 0;
    if (!parseInt64(*current, value)) {
        return {StoreStatus::NotInteger, 0};
    }
    if ((delta > 0 && value > std::numeric_limits<std::int64_t>::max() - delta) ||
        (delta < 0 && value < std::numeric_limits<std::int64_t>::min() - delta)) {
        return {StoreStatus::NotInteger, 0};
    }

    value += delta;
    *current = std::to_string(value);
    return {StoreStatus::Ok, value};
}

IntegerResult Store::lpush(std::string key, std::string value) {
    const auto now = Clock::now();
    std::unique_lock lock(mutex_);
    auto it = entries_.find(key);
    if (it == entries_.end() || isExpired(it->second, now)) {
        if (it != entries_.end()) {
            entries_.erase(it);
        }
        List list;
        list.push_front(std::move(value));
        const auto length = static_cast<std::int64_t>(list.size());
        entries_[std::move(key)] = Entry{Value{std::move(list)}, std::nullopt};
        return {StoreStatus::Ok, length};
    }

    auto* list = it->second.value.asList();
    if (list == nullptr) {
        return {StoreStatus::WrongType, 0};
    }
    list->push_front(std::move(value));
    return {StoreStatus::Ok, static_cast<std::int64_t>(list->size())};
}

StringResult Store::rpop(std::string_view key) {
    const auto now = Clock::now();
    std::unique_lock lock(mutex_);
    const auto it = entries_.find(ownedKey(key));
    if (it == entries_.end()) {
        return {StoreStatus::Missing, std::nullopt};
    }
    if (isExpired(it->second, now)) {
        entries_.erase(it);
        return {StoreStatus::Missing, std::nullopt};
    }
    auto* list = it->second.value.asList();
    if (list == nullptr) {
        return {StoreStatus::WrongType, std::nullopt};
    }
    if (list->empty()) {
        return {StoreStatus::Missing, std::nullopt};
    }
    std::string value = std::move(list->back());
    list->pop_back();
    return {StoreStatus::Ok, std::move(value)};
}

ListResult Store::lrange(std::string_view key, std::int64_t start, std::int64_t stop) {
    const auto now = Clock::now();
    {
        std::shared_lock lock(mutex_);
        const auto it = entries_.find(ownedKey(key));
        if (it == entries_.end()) {
            return {StoreStatus::Ok, {}};
        }
        if (isExpired(it->second, now)) {
            // Readers stay cheap: only pay for a writer lock when a key actually expired.
        } else if (const auto* list = it->second.value.asList()) {
            const auto size = static_cast<std::int64_t>(list->size());
            if (size == 0) {
                return {StoreStatus::Ok, {}};
            }
            if (start < 0) {
                start += size;
            }
            if (stop < 0) {
                stop += size;
            }
            if (start < 0) {
                start = 0;
            }
            if (stop < 0 || start >= size) {
                return {StoreStatus::Ok, {}};
            }
            if (stop >= size) {
                stop = size - 1;
            }
            if (start > stop) {
                return {StoreStatus::Ok, {}};
            }
            std::vector<std::string> values;
            values.reserve(static_cast<std::size_t>(stop - start + 1));
            for (auto i = start; i <= stop; ++i) {
                values.push_back((*list)[static_cast<std::size_t>(i)]);
            }
            return {StoreStatus::Ok, std::move(values)};
        } else {
            return {StoreStatus::WrongType, {}};
        }
    }

    (void)eraseIfExpired(key, now);
    return {StoreStatus::Ok, {}};
}

void Store::clear() {
    std::unique_lock lock(mutex_);
    entries_.clear();
}

void Store::cleanupExpired() {
    const auto now = Clock::now();
    std::unique_lock lock(mutex_);
    for (auto it = entries_.begin(); it != entries_.end();) {
        if (isExpired(it->second, now)) {
            it = entries_.erase(it);
        } else {
            ++it;
        }
    }
}

std::vector<SnapshotRecord> Store::snapshot() {
    const auto now = Clock::now();
    std::unique_lock lock(mutex_);
    std::vector<SnapshotRecord> records;
    records.reserve(entries_.size());

    for (auto it = entries_.begin(); it != entries_.end();) {
        if (isExpired(it->second, now)) {
            it = entries_.erase(it);
            continue;
        }

        std::optional<std::int64_t> ttl_seconds;
        if (it->second.expires_at.has_value()) {
            ttl_seconds = remainingSecondsRoundedUp(*it->second.expires_at, now);
        }
        records.push_back(SnapshotRecord{it->first, it->second.value, ttl_seconds});
        ++it;
    }

    return records;
}

void Store::loadSnapshot(const std::vector<SnapshotRecord>& records) {
    const auto now = Clock::now();
    std::unique_lock lock(mutex_);
    entries_.clear();

    for (const auto& record : records) {
        std::optional<Clock::time_point> expires_at;
        if (record.ttl_seconds.has_value()) {
            if (*record.ttl_seconds <= 0) {
                continue;
            }
            expires_at = now + std::chrono::seconds(*record.ttl_seconds);
        }
        entries_[record.key] = Entry{record.value, expires_at};
    }
}

bool Store::isExpired(const Entry& entry, Clock::time_point now) noexcept {
    return entry.expires_at.has_value() && *entry.expires_at <= now;
}

bool Store::eraseIfExpired(std::string_view key, Clock::time_point now) {
    std::unique_lock lock(mutex_);
    const auto it = entries_.find(ownedKey(key));
    if (it == entries_.end() || !isExpired(it->second, now)) {
        return false;
    }
    entries_.erase(it);
    return true;
}

} // namespace mini_redis
