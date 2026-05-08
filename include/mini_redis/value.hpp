#pragma once

#include <deque>
#include <string>
#include <variant>

namespace mini_redis {

using List = std::deque<std::string>;

struct Value {
    std::variant<std::string, List> data;

    [[nodiscard]] bool isString() const noexcept;
    [[nodiscard]] bool isList() const noexcept;
    [[nodiscard]] const std::string* asString() const noexcept;
    [[nodiscard]] std::string* asString() noexcept;
    [[nodiscard]] const List* asList() const noexcept;
    [[nodiscard]] List* asList() noexcept;
};

} // namespace mini_redis

