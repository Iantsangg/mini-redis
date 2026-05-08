#pragma once

#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace mini_redis {

class ParseError : public std::runtime_error {
public:
    explicit ParseError(const std::string& message);
};

[[nodiscard]] std::vector<std::string> parseCommandLine(std::string_view line);
[[nodiscard]] std::string toUpperAscii(std::string_view value);

} // namespace mini_redis

