#pragma once

#include "mini_redis/store.hpp"

#include <filesystem>
#include <stdexcept>
#include <vector>

namespace mini_redis {

class PersistenceError : public std::runtime_error {
public:
    explicit PersistenceError(const std::string& message);
};

class SnapshotPersistence {
public:
    static void save(const std::filesystem::path& path, const std::vector<SnapshotRecord>& records);
    [[nodiscard]] static std::vector<SnapshotRecord> load(const std::filesystem::path& path);
};

} // namespace mini_redis
