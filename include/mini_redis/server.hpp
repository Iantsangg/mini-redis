#pragma once

#include "mini_redis/command_executor.hpp"
#include "mini_redis/socket.hpp"
#include "mini_redis/store.hpp"

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

namespace mini_redis {

struct ServerConfig {
    std::string host{"127.0.0.1"};
    std::uint16_t port{6379};
    std::filesystem::path snapshot_path{"mini_redis.snapshot"};
};

class ThreadedServer {
public:
    explicit ThreadedServer(ServerConfig config);
    void run(const std::atomic_bool& stop_requested);

private:
    void handleClient(Socket client);
    void cleanupLoop();
    void stopClients();

    ServerConfig config_;
    Store store_;
    CommandExecutor executor_;
    std::atomic_bool running_{false};
    std::mutex client_mutex_;
    std::unordered_set<int> client_fds_;
    std::vector<std::thread> client_threads_;
    std::thread cleanup_thread_;
};

class EventedServer {
public:
    explicit EventedServer(ServerConfig config);
    void run(const std::atomic_bool& stop_requested);

private:
    struct ClientState;

    void cleanupLoop();

    ServerConfig config_;
    Store store_;
    CommandExecutor executor_;
    std::atomic_bool running_{false};
    std::thread cleanup_thread_;
};

} // namespace mini_redis

