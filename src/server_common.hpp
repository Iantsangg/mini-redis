#pragma once

#include "mini_redis/command_executor.hpp"
#include "mini_redis/parser.hpp"
#include "mini_redis/response.hpp"

#include <cstddef>
#include <string>

namespace mini_redis {

constexpr std::size_t kMaxCommandLineLength = 1024 * 1024;

[[nodiscard]] inline std::string stripNetworkLineEnding(std::string line) {
    if (!line.empty() && line.back() == '\r') {
        line.pop_back();
    }
    return line;
}

[[nodiscard]] inline CommandResult executeClientLine(CommandExecutor& executor, std::string line) {
    try {
        return executor.execute(parseCommandLine(stripNetworkLineEnding(std::move(line))));
    } catch (const ParseError& ex) {
        return {resp::error(ex.what()), false};
    }
}

} // namespace mini_redis
