#include "mini_redis/command_executor.hpp"
#include "mini_redis/parser.hpp"
#include "mini_redis/persistence.hpp"
#include "mini_redis/server.hpp"
#include "mini_redis/socket.hpp"

#include <cassert>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <netinet/in.h>
#include <optional>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

using mini_redis::CommandExecutor;
using mini_redis::EventedServer;
using mini_redis::ServerConfig;
using mini_redis::Socket;
using mini_redis::Store;

constexpr std::array<char, 8> kSnapshotMagic{'M', 'R', 'D', 'B', '0', '0', '1', '\n'};
constexpr std::uint8_t kSnapshotListType = 2;
constexpr std::size_t kMaxCommandLineLengthForTest = 1024 * 1024;

std::string run(CommandExecutor& executor, std::string_view line) {
    return executor.execute(mini_redis::parseCommandLine(line)).response;
}

void expectEq(const std::string& actual, const std::string& expected) {
    if (actual != expected) {
        std::cerr << "Expected:\n" << expected << "\nActual:\n" << actual << '\n';
        assert(actual == expected);
    }
}

std::filesystem::path tempPath(std::string_view stem) {
    static std::atomic_uint counter{0};
    const auto suffix = std::to_string(::getpid()) + "_" + std::to_string(counter.fetch_add(1));
    return std::filesystem::temp_directory_path() /
           ("mini_redis_" + std::string(stem) + "_" + suffix + ".rdb");
}

template <typename T>
void writePod(std::ofstream& out, T value) {
    out.write(reinterpret_cast<const char*>(&value), sizeof(T));
    assert(out);
}

void writeSnapshotString(std::ofstream& out, std::string_view value) {
    writePod<std::uint64_t>(out, static_cast<std::uint64_t>(value.size()));
    out.write(value.data(), static_cast<std::streamsize>(value.size()));
    assert(out);
}

template <typename Body>
void writeSnapshotFile(const std::filesystem::path& path, Body body) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    assert(out);
    out.write(kSnapshotMagic.data(), static_cast<std::streamsize>(kSnapshotMagic.size()));
    assert(out);
    body(out);
    out.close();
    assert(out);
}

template <typename Fn>
void expectPersistenceErrorContains(Fn fn, std::string_view expected) {
    bool threw = false;
    try {
        fn();
    } catch (const mini_redis::PersistenceError& ex) {
        threw = true;
        const std::string message = ex.what();
        if (message.find(expected) == std::string::npos) {
            std::cerr << "Expected persistence error containing '" << expected
                      << "', got '" << message << "'\n";
            assert(false);
        }
    }
    assert(threw);
}

std::uint16_t availableLoopbackPort() {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    assert(fd >= 0);

    int enabled = 1;
    assert(::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled)) == 0);

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    assert(::bind(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == 0);

    socklen_t addr_len = sizeof(addr);
    assert(::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &addr_len) == 0);
    const auto port = static_cast<std::uint16_t>(ntohs(addr.sin_port));
    assert(::close(fd) == 0);
    return port;
}

Socket connectWithRetry(std::uint16_t port) {
    for (int attempt = 0; attempt < 100; ++attempt) {
        try {
            return Socket::connectTo("127.0.0.1", port);
        } catch (const mini_redis::SocketError&) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }
    throw std::runtime_error("server did not accept connections");
}

std::string readUntilClosedOrTimedOut(Socket& socket) {
    socket.setReceiveTimeoutMs(3000);
    std::string output;
    char buffer[4096];
    for (;;) {
        const ssize_t n = ::recv(socket.fd(), buffer, sizeof(buffer), 0);
        if (n > 0) {
            output.append(buffer, static_cast<std::size_t>(n));
            continue;
        }
        if (n == 0) {
            break;
        }
        if (errno == EINTR) {
            continue;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            break;
        }
        throw std::runtime_error("recv failed");
    }
    return output;
}

void testParser() {
    const auto tokens = mini_redis::parseCommandLine("SET greeting \"hello world\"");
    assert(tokens.size() == 3);
    assert(tokens[0] == "SET");
    assert(tokens[1] == "greeting");
    assert(tokens[2] == "hello world");

    const auto escaped = mini_redis::parseCommandLine(R"(SET path "c:\\tmp\\file")");
    assert(escaped.size() == 3);
    assert(escaped[2] == R"(c:\tmp\file)");

    const auto empty = mini_redis::parseCommandLine(R"(SET empty "")");
    assert(empty.size() == 3);
    assert(empty[2].empty());

    bool threw = false;
    try {
        (void)mini_redis::parseCommandLine("SET x \"unterminated");
    } catch (const mini_redis::ParseError&) {
        threw = true;
    }
    assert(threw);
}

void testStrings() {
    Store store;
    CommandExecutor executor(store, "unused.rdb");
    expectEq(run(executor, "PING"), "+PONG\r\n");
    expectEq(run(executor, "SET name ian"), "+OK\r\n");
    expectEq(run(executor, "GET name"), "$3\r\nian\r\n");
    expectEq(run(executor, "EXISTS name"), ":1\r\n");
    expectEq(run(executor, "DEL name"), ":1\r\n");
    expectEq(run(executor, "GET name"), "$-1\r\n");
    expectEq(run(executor, "EXISTS name"), ":0\r\n");
}

void testWrongType() {
    Store store;
    CommandExecutor executor(store, "unused.rdb");
    expectEq(run(executor, "LPUSH tasks one"), ":1\r\n");
    expectEq(run(executor, "GET tasks"),
             "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n");
    expectEq(run(executor, "SET scalar nope"), "+OK\r\n");
    expectEq(run(executor, "LPUSH scalar x"),
             "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n");
}

void testExpiration() {
    Store store;
    CommandExecutor executor(store, "unused.rdb");
    expectEq(run(executor, "SET temp value"), "+OK\r\n");
    expectEq(run(executor, "TTL temp"), ":-1\r\n");
    expectEq(run(executor, "EXPIRE temp 1"), ":1\r\n");
    const auto ttl = run(executor, "TTL temp");
    assert(ttl == ":1\r\n" || ttl == ":0\r\n");
    std::this_thread::sleep_for(std::chrono::milliseconds(1150));
    expectEq(run(executor, "GET temp"), "$-1\r\n");
    expectEq(run(executor, "TTL temp"), ":-2\r\n");
    expectEq(run(executor, "EXISTS temp"), ":0\r\n");
}

void testCounters() {
    Store store;
    CommandExecutor executor(store, "unused.rdb");
    expectEq(run(executor, "INCR visits"), ":1\r\n");
    expectEq(run(executor, "INCR visits"), ":2\r\n");
    expectEq(run(executor, "DECR visits"), ":1\r\n");
    expectEq(run(executor, "SET text hello"), "+OK\r\n");
    expectEq(run(executor, "INCR text"), "-ERR value is not an integer or out of range\r\n");
}

void testLists() {
    Store store;
    CommandExecutor executor(store, "unused.rdb");
    expectEq(run(executor, "LPUSH letters a"), ":1\r\n");
    expectEq(run(executor, "LPUSH letters b"), ":2\r\n");
    expectEq(run(executor, "LPUSH letters c"), ":3\r\n");
    expectEq(run(executor, "LRANGE letters 0 -1"),
             "*3\r\n$1\r\nc\r\n$1\r\nb\r\n$1\r\na\r\n");
    expectEq(run(executor, "RPOP letters"), "$1\r\na\r\n");
    expectEq(run(executor, "LRANGE letters 0 10"), "*2\r\n$1\r\nc\r\n$1\r\nb\r\n");
    expectEq(run(executor, "LRANGE letters 0 -5"), "*0\r\n");
}

void testPersistence() {
    const auto path = tempPath("snapshot");
    std::filesystem::remove(path);

    {
        Store store;
        CommandExecutor executor(store, path);
        expectEq(run(executor, "SET durable yes"), "+OK\r\n");
        expectEq(run(executor, "LPUSH queue first"), ":1\r\n");
        expectEq(run(executor, "LPUSH queue second"), ":2\r\n");
        expectEq(run(executor, "SET expired gone"), "+OK\r\n");
        expectEq(run(executor, "EXPIRE expired 0"), ":1\r\n");
        expectEq(run(executor, "SAVE"), "+OK\r\n");
    }

    {
        Store store;
        CommandExecutor executor(store, path);
        expectEq(run(executor, "LOAD"), "+OK\r\n");
        expectEq(run(executor, "GET durable"), "$3\r\nyes\r\n");
        expectEq(run(executor, "GET expired"), "$-1\r\n");
        expectEq(run(executor, "LRANGE queue 0 -1"),
                 "*2\r\n$6\r\nsecond\r\n$5\r\nfirst\r\n");
    }

    std::filesystem::remove(path);
}

void testSnapshotPathRejection() {
    const auto configured_path = tempPath("configured_snapshot");
    const auto forbidden_path = tempPath("forbidden_snapshot");
    std::filesystem::remove(configured_path);
    std::filesystem::remove(forbidden_path);

    Store store;
    CommandExecutor executor(store, configured_path);
    expectEq(run(executor, "SAVE " + forbidden_path.string()),
             "-ERR SAVE does not accept path arguments\r\n");
    expectEq(run(executor, "LOAD ../forbidden_snapshot.rdb"),
             "-ERR LOAD does not accept path arguments\r\n");
    assert(!std::filesystem::exists(forbidden_path));

    std::filesystem::remove(configured_path);
}

void testMalformedSnapshotBounds() {
    const auto too_many_records = tempPath("too_many_records");
    writeSnapshotFile(too_many_records, [](std::ofstream& out) {
        writePod<std::uint64_t>(out, std::numeric_limits<std::uint64_t>::max());
    });
    expectPersistenceErrorContains(
        [&]() { (void)mini_redis::SnapshotPersistence::load(too_many_records); },
        "record count");
    std::filesystem::remove(too_many_records);

    const auto too_large_string = tempPath("too_large_string");
    writeSnapshotFile(too_large_string, [](std::ofstream& out) {
        writePod<std::uint64_t>(out, 1);
        writePod<std::uint64_t>(out, 32ULL * 1024ULL * 1024ULL);
    });
    expectPersistenceErrorContains(
        [&]() { (void)mini_redis::SnapshotPersistence::load(too_large_string); },
        "string is too large");
    std::filesystem::remove(too_large_string);

    const auto too_large_list = tempPath("too_large_list");
    writeSnapshotFile(too_large_list, [](std::ofstream& out) {
        writePod<std::uint64_t>(out, 1);
        writeSnapshotString(out, "list");
        writePod<std::int64_t>(out, -1);
        writePod<std::uint8_t>(out, kSnapshotListType);
        writePod<std::uint64_t>(out, std::numeric_limits<std::uint64_t>::max());
    });
    expectPersistenceErrorContains(
        [&]() { (void)mini_redis::SnapshotPersistence::load(too_large_list); },
        "list length");
    std::filesystem::remove(too_large_list);
}

void testEventedOversizedInput() {
    const auto snapshot_path = tempPath("evented_oversized");
    std::filesystem::remove(snapshot_path);

    ServerConfig config;
    config.port = availableLoopbackPort();
    config.snapshot_path = snapshot_path;

    EventedServer server(config);
    std::atomic_bool stop_requested{false};
    std::exception_ptr server_error;
    std::thread server_thread([&]() {
        try {
            server.run(stop_requested);
        } catch (...) {
            server_error = std::current_exception();
        }
    });

    std::string output;
    try {
        Socket client = connectWithRetry(config.port);
        std::string input(kMaxCommandLineLengthForTest + 1, 'x');
        input += "\nPING\n";
        try {
            (void)client.sendAll(input);
        } catch (const mini_redis::SocketError&) {
        }
        (void)::shutdown(client.fd(), SHUT_WR);
        output = readUntilClosedOrTimedOut(client);
    } catch (...) {
        stop_requested.store(true);
        if (server_thread.joinable()) {
            server_thread.join();
        }
        std::filesystem::remove(snapshot_path);
        throw;
    }

    stop_requested.store(true);
    if (server_thread.joinable()) {
        server_thread.join();
    }
    if (server_error) {
        std::rethrow_exception(server_error);
    }
    std::filesystem::remove(snapshot_path);

    expectEq(output, "-ERR command line too large\r\n");
}

void testConcurrentAccess() {
    Store store;
    constexpr int thread_count = 8;
    constexpr int increments_per_thread = 2000;
    std::vector<std::thread> threads;
    threads.reserve(thread_count);

    for (int i = 0; i < thread_count; ++i) {
        threads.emplace_back([&store]() {
            for (int j = 0; j < increments_per_thread; ++j) {
                const auto result = store.increment("counter", 1);
                assert(result.status == mini_redis::StoreStatus::Ok);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    const auto result = store.get("counter");
    assert(result.status == mini_redis::StoreStatus::Ok);
    assert(result.value == std::to_string(thread_count * increments_per_thread));
}

} // namespace

int main() {
    testParser();
    testStrings();
    testWrongType();
    testExpiration();
    testCounters();
    testLists();
    testPersistence();
    testSnapshotPathRejection();
    testMalformedSnapshotBounds();
    testEventedOversizedInput();
    testConcurrentAccess();
    std::cout << "All Mini Redis tests passed\n";
    return 0;
}
