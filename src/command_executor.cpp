#include "mini_redis/command_executor.hpp"

#include "mini_redis/parser.hpp"
#include "mini_redis/persistence.hpp"
#include "mini_redis/response.hpp"

#include <charconv>
#include <chrono>

namespace mini_redis {

namespace {

[[nodiscard]] bool parseInt64(std::string_view text, std::int64_t& value) {
    const char* begin = text.data();
    const char* end = begin + text.size();
    const auto [ptr, ec] = std::from_chars(begin, end, value);
    return ec == std::errc{} && ptr == end;
}

[[nodiscard]] std::string arityError(std::string_view command) {
    return resp::error("wrong number of arguments for '" + std::string(command) + "'");
}

[[nodiscard]] std::string integerError() {
    return resp::error("value is not an integer or out of range");
}

[[nodiscard]] std::string replyToStringResult(const StringResult& result) {
    switch (result.status) {
        case StoreStatus::Ok:
            return resp::bulk(result.value);
        case StoreStatus::Missing:
            return resp::bulk(std::optional<std::string>{});
        case StoreStatus::WrongType:
            return resp::wrongType();
        case StoreStatus::NotInteger:
            return integerError();
    }
    return resp::error("unknown store status");
}

[[nodiscard]] std::string replyToIntegerResult(const IntegerResult& result) {
    switch (result.status) {
        case StoreStatus::Ok:
            return resp::integer(result.value);
        case StoreStatus::WrongType:
            return resp::wrongType();
        case StoreStatus::NotInteger:
            return integerError();
        case StoreStatus::Missing:
            return resp::bulk(std::optional<std::string>{});
    }
    return resp::error("unknown store status");
}

} // namespace

CommandExecutor::CommandExecutor(Store& store, std::filesystem::path snapshot_path)
    : store_(store), snapshot_path_(std::move(snapshot_path)) {}

const std::filesystem::path& CommandExecutor::snapshotPath() const noexcept {
    return snapshot_path_;
}

CommandResult CommandExecutor::execute(const std::vector<std::string>& tokens) {
    if (tokens.empty()) {
        return {resp::error("empty command"), false};
    }

    const auto command = toUpperAscii(tokens[0]);

    if (command == "PING") {
        if (tokens.size() != 1) {
            return {arityError(command), false};
        }
        return {resp::simple("PONG"), false};
    }

    if (command == "SET") {
        if (tokens.size() != 3) {
            return {arityError(command), false};
        }
        store_.set(tokens[1], tokens[2]);
        return {resp::simple("OK"), false};
    }

    if (command == "GET") {
        if (tokens.size() != 2) {
            return {arityError(command), false};
        }
        return {replyToStringResult(store_.get(tokens[1])), false};
    }

    if (command == "DEL") {
        if (tokens.size() != 2) {
            return {arityError(command), false};
        }
        return {resp::integer(static_cast<std::int64_t>(store_.del(tokens[1]))), false};
    }

    if (command == "EXISTS") {
        if (tokens.size() != 2) {
            return {arityError(command), false};
        }
        return {resp::integer(store_.exists(tokens[1]) ? 1 : 0), false};
    }

    if (command == "EXPIRE") {
        if (tokens.size() != 3) {
            return {arityError(command), false};
        }
        std::int64_t seconds = 0;
        if (!parseInt64(tokens[2], seconds) || seconds < 0) {
            return {integerError(), false};
        }
        const bool updated = store_.expire(tokens[1], std::chrono::seconds(seconds));
        return {resp::integer(updated ? 1 : 0), false};
    }

    if (command == "TTL") {
        if (tokens.size() != 2) {
            return {arityError(command), false};
        }
        return {resp::integer(store_.ttl(tokens[1])), false};
    }

    if (command == "INCR" || command == "DECR") {
        if (tokens.size() != 2) {
            return {arityError(command), false};
        }
        return {replyToIntegerResult(store_.increment(tokens[1], command == "INCR" ? 1 : -1)), false};
    }

    if (command == "LPUSH") {
        if (tokens.size() != 3) {
            return {arityError(command), false};
        }
        return {replyToIntegerResult(store_.lpush(tokens[1], tokens[2])), false};
    }

    if (command == "RPOP") {
        if (tokens.size() != 2) {
            return {arityError(command), false};
        }
        return {replyToStringResult(store_.rpop(tokens[1])), false};
    }

    if (command == "LRANGE") {
        if (tokens.size() != 4) {
            return {arityError(command), false};
        }
        std::int64_t start = 0;
        std::int64_t stop = 0;
        if (!parseInt64(tokens[2], start) || !parseInt64(tokens[3], stop)) {
            return {integerError(), false};
        }
        const auto result = store_.lrange(tokens[1], start, stop);
        if (result.status == StoreStatus::WrongType) {
            return {resp::wrongType(), false};
        }
        return {resp::array(result.values), false};
    }

    if (command == "SAVE") {
        if (tokens.size() != 1) {
            return {resp::error("SAVE does not accept path arguments"), false};
        }
        try {
            SnapshotPersistence::save(snapshot_path_, store_.snapshot());
        } catch (const std::exception& ex) {
            return {resp::error(ex.what()), false};
        }
        return {resp::simple("OK"), false};
    }

    if (command == "LOAD") {
        if (tokens.size() != 1) {
            return {resp::error("LOAD does not accept path arguments"), false};
        }
        try {
            store_.loadSnapshot(SnapshotPersistence::load(snapshot_path_));
        } catch (const std::exception& ex) {
            return {resp::error(ex.what()), false};
        }
        return {resp::simple("OK"), false};
    }

    if (command == "QUIT") {
        if (tokens.size() != 1) {
            return {arityError(command), false};
        }
        return {resp::simple("OK"), true};
    }

    return {resp::error("unknown command '" + command + "'"), false};
}

} // namespace mini_redis
