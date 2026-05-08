#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace mini_redis::resp {

[[nodiscard]] inline std::string simple(std::string_view value) {
    return "+" + std::string(value) + "\r\n";
}

[[nodiscard]] inline std::string error(std::string_view value) {
    return "-ERR " + std::string(value) + "\r\n";
}

[[nodiscard]] inline std::string wrongType() {
    return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
}

[[nodiscard]] inline std::string integer(std::int64_t value) {
    return ":" + std::to_string(value) + "\r\n";
}

[[nodiscard]] inline std::string bulk(const std::optional<std::string>& value) {
    if (!value.has_value()) {
        return "$-1\r\n";
    }
    return "$" + std::to_string(value->size()) + "\r\n" + *value + "\r\n";
}

[[nodiscard]] inline std::string bulk(std::string_view value) {
    return "$" + std::to_string(value.size()) + "\r\n" + std::string(value) + "\r\n";
}

[[nodiscard]] inline std::string array(const std::vector<std::string>& values) {
    std::string out = "*" + std::to_string(values.size()) + "\r\n";
    for (const auto& value : values) {
        out += bulk(std::string_view(value));
    }
    return out;
}

} // namespace mini_redis::resp
