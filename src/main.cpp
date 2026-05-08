#include "mini_redis/server.hpp"

#include <atomic>
#include <csignal>
#include <cstdint>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>

namespace {

std::atomic_bool g_stop_requested{false};

void handleSignal(int) {
    g_stop_requested.store(true);
}

void printUsage(const char* program) {
    std::cerr << "Usage: " << program
              << " [--host 127.0.0.1] [--port 6379] [--mode threaded|evented]"
                 " [--snapshot mini_redis.snapshot]\n";
}

bool parsePort(const std::string& value, std::uint16_t& port) {
    try {
        const auto parsed = std::stoul(value);
        if (parsed > 65535) {
            return false;
        }
        port = static_cast<std::uint16_t>(parsed);
        return true;
    } catch (...) {
        return false;
    }
}

} // namespace

int main(int argc, char* argv[]) {
    std::signal(SIGINT, handleSignal);
    std::signal(SIGTERM, handleSignal);

    mini_redis::ServerConfig config;
    std::string mode = "threaded";

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto require_value = [&](std::string_view name) -> std::string {
            if (i + 1 >= argc) {
                throw std::runtime_error("missing value for " + std::string(name));
            }
            return argv[++i];
        };

        try {
            if (arg == "--host") {
                config.host = require_value(arg);
            } else if (arg == "--port") {
                std::uint16_t port = 0;
                if (!parsePort(require_value(arg), port)) {
                    throw std::runtime_error("invalid port");
                }
                config.port = port;
            } else if (arg == "--mode") {
                mode = require_value(arg);
                if (mode != "threaded" && mode != "evented") {
                    throw std::runtime_error("mode must be threaded or evented");
                }
            } else if (arg == "--snapshot") {
                config.snapshot_path = require_value(arg);
            } else if (arg == "--help" || arg == "-h") {
                printUsage(argv[0]);
                return 0;
            } else {
                throw std::runtime_error("unknown argument: " + arg);
            }
        } catch (const std::exception& ex) {
            std::cerr << ex.what() << '\n';
            printUsage(argv[0]);
            return 2;
        }
    }

    try {
        if (mode == "threaded") {
            mini_redis::ThreadedServer server(config);
            server.run(g_stop_requested);
        } else {
            mini_redis::EventedServer server(config);
            server.run(g_stop_requested);
        }
    } catch (const std::exception& ex) {
        std::cerr << "server error: " << ex.what() << '\n';
        return 1;
    }

    return 0;
}
