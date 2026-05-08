#pragma once

#include "mini_redis/store.hpp"

#include <filesystem>
#include <string>
#include <vector>

namespace mini_redis {

struct CommandResult {
    std::string response;
    bool close_after_response{false};
};

class CommandExecutor {
public:
    CommandExecutor(Store& store, std::filesystem::path snapshot_path);

    [[nodiscard]] CommandResult execute(const std::vector<std::string>& tokens);
    [[nodiscard]] const std::filesystem::path& snapshotPath() const noexcept;

private:
    Store& store_;
    std::filesystem::path snapshot_path_;
};

} // namespace mini_redis

