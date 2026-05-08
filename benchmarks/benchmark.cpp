#include "mini_redis/socket.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

#include <cerrno>
#include <cstring>
#include <sys/socket.h>

namespace {

struct Options {
    std::string host{"127.0.0.1"};
    std::uint16_t port{6379};
    int operations{10000};
    int clients{1};
    int set_ratio{50};
    int keyspace{10000};
};

struct ClientWork {
    int first_operation{0};
    int operations{0};
};

void usage(const char* program) {
    std::cerr << "Usage: " << program
              << " [--host 127.0.0.1] [--port 6379] [--ops 10000]"
                 " [--clients 1] [--set-ratio 50] [--keyspace 10000]\n";
}

bool parseInt(const std::string& value, int& out) {
    try {
        const auto parsed = std::stoi(value);
        out = parsed;
        return true;
    } catch (...) {
        return false;
    }
}

Options parseOptions(int argc, char* argv[]) {
    Options options;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto value = [&](std::string_view name) -> std::string {
            if (i + 1 >= argc) {
                throw std::runtime_error("missing value for " + std::string(name));
            }
            return argv[++i];
        };

        if (arg == "--host") {
            options.host = value(arg);
        } else if (arg == "--port") {
            int port = 0;
            if (!parseInt(value(arg), port) || port < 1 || port > 65535) {
                throw std::runtime_error("invalid port");
            }
            options.port = static_cast<std::uint16_t>(port);
        } else if (arg == "--ops") {
            if (!parseInt(value(arg), options.operations) || options.operations <= 0) {
                throw std::runtime_error("invalid operation count");
            }
        } else if (arg == "--clients") {
            if (!parseInt(value(arg), options.clients) || options.clients <= 0) {
                throw std::runtime_error("invalid client count");
            }
        } else if (arg == "--set-ratio") {
            if (!parseInt(value(arg), options.set_ratio) || options.set_ratio < 0 || options.set_ratio > 100) {
                throw std::runtime_error("invalid set ratio");
            }
        } else if (arg == "--keyspace") {
            if (!parseInt(value(arg), options.keyspace) || options.keyspace <= 0) {
                throw std::runtime_error("invalid keyspace");
            }
        } else if (arg == "--help" || arg == "-h") {
            usage(argv[0]);
            std::exit(0);
        } else {
            throw std::runtime_error("unknown argument: " + arg);
        }
    }
    return options;
}

ClientWork workForClient(const Options& options, int client_id) {
    const int base = options.operations / options.clients;
    const int remainder = options.operations % options.clients;
    const int extra = client_id < remainder ? 1 : 0;
    const int first = client_id * base + std::min(client_id, remainder);
    return {first, base + extra};
}

std::string commandForOperation(const Options& options, int operation_id) {
    const bool use_set = (operation_id % 100) < options.set_ratio;
    const int key_id = operation_id % options.keyspace;
    if (use_set) {
        return "SET bench:" + std::to_string(key_id) + " value:" + std::to_string(operation_id) + "\n";
    }
    return "GET bench:" + std::to_string(key_id) + "\n";
}

class RespReader {
public:
    explicit RespReader(int fd) : fd_(fd) {}

    void readResponse() {
        const char prefix = readByte();
        switch (prefix) {
            case '+':
            case '-':
            case ':':
                (void)readLine();
                return;
            case '$': {
                const auto len = std::stoll(readLine());
                if (len >= 0) {
                    readExact(static_cast<std::size_t>(len) + 2);
                }
                return;
            }
            case '*': {
                const auto count = std::stoll(readLine());
                for (long long i = 0; i < count; ++i) {
                    readResponse();
                }
                return;
            }
            default:
                throw std::runtime_error("invalid RESP response");
        }
    }

private:
    char readByte() {
        while (buffer_.empty()) {
            readMore();
        }
        const char ch = buffer_.front();
        buffer_.erase(buffer_.begin());
        return ch;
    }

    std::string readLine() {
        for (;;) {
            const auto pos = buffer_.find('\n');
            if (pos != std::string::npos) {
                std::string line = buffer_.substr(0, pos);
                buffer_.erase(0, pos + 1);
                if (!line.empty() && line.back() == '\r') {
                    line.pop_back();
                }
                return line;
            }
            readMore();
        }
    }

    void readExact(std::size_t bytes) {
        while (buffer_.size() < bytes) {
            readMore();
        }
        buffer_.erase(0, bytes);
    }

    void readMore() {
        char chunk[4096];
        const ssize_t n = ::recv(fd_, chunk, sizeof(chunk), 0);
        if (n > 0) {
            buffer_.append(chunk, static_cast<std::size_t>(n));
            return;
        }
        if (n == 0) {
            throw std::runtime_error("server closed connection");
        }
        if (errno == EINTR) {
            return readMore();
        }
        throw std::runtime_error(std::string("recv: ") + std::strerror(errno));
    }

    int fd_;
    std::string buffer_;
};

void sendAll(int fd, std::string_view data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
        const ssize_t n = ::send(fd, data.data() + sent, data.size() - sent, SO_NOSIGPIPE);
        if (n > 0) {
            sent += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        throw std::runtime_error(std::string("send: ") + std::strerror(errno));
    }
}

double percentile(const std::vector<double>& sorted, double p) {
    if (sorted.empty()) {
        return 0.0;
    }
    const auto index = static_cast<std::size_t>((p / 100.0) * static_cast<double>(sorted.size() - 1));
    return sorted[index];
}

} // namespace

int main(int argc, char* argv[]) {
    Options options;
    try {
        options = parseOptions(argc, argv);
    } catch (const std::exception& ex) {
        std::cerr << ex.what() << '\n';
        usage(argv[0]);
        return 2;
    }

    std::vector<std::vector<double>> per_client_latencies(static_cast<std::size_t>(options.clients));
    std::atomic<int> completed{0};
    std::atomic<int> failures{0};
    std::vector<std::thread> workers;
    workers.reserve(static_cast<std::size_t>(options.clients));

    const auto benchmark_start = std::chrono::steady_clock::now();
    for (int client_id = 0; client_id < options.clients; ++client_id) {
        workers.emplace_back([&, client_id]() {
            try {
                auto socket = mini_redis::Socket::connectTo(options.host, options.port);
                RespReader reader(socket.fd());
                const ClientWork work = workForClient(options, client_id);
                auto& latencies = per_client_latencies[static_cast<std::size_t>(client_id)];
                latencies.reserve(static_cast<std::size_t>(work.operations));

                for (int i = 0; i < work.operations; ++i) {
                    const std::string command = commandForOperation(options, work.first_operation + i);

                    const auto start = std::chrono::steady_clock::now();
                    sendAll(socket.fd(), command);
                    reader.readResponse();
                    const auto stop = std::chrono::steady_clock::now();
                    latencies.push_back(
                        static_cast<double>(std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start).count()) /
                        1000.0);
                    completed.fetch_add(1, std::memory_order_relaxed);
                }
                sendAll(socket.fd(), "QUIT\n");
                reader.readResponse();
            } catch (const std::exception& ex) {
                failures.fetch_add(1, std::memory_order_relaxed);
                std::cerr << "client " << client_id << " failed: " << ex.what() << '\n';
            }
        });
    }

    for (auto& worker : workers) {
        worker.join();
    }
    const auto benchmark_stop = std::chrono::steady_clock::now();

    std::vector<double> latencies;
    std::size_t total_samples = 0;
    for (const auto& client_latencies : per_client_latencies) {
        total_samples += client_latencies.size();
    }
    latencies.reserve(total_samples);
    for (auto& client_latencies : per_client_latencies) {
        latencies.insert(latencies.end(), client_latencies.begin(), client_latencies.end());
    }
    std::sort(latencies.begin(), latencies.end());

    const double elapsed_seconds =
        static_cast<double>(std::chrono::duration_cast<std::chrono::microseconds>(benchmark_stop - benchmark_start).count()) /
        1'000'000.0;
    const double throughput = elapsed_seconds > 0.0 ? static_cast<double>(completed.load()) / elapsed_seconds : 0.0;
    const double average = latencies.empty()
                               ? 0.0
                               : std::accumulate(latencies.begin(), latencies.end(), 0.0) / static_cast<double>(latencies.size());

    std::cout << "Mini Redis benchmark\n";
    std::cout << "host=" << options.host << " port=" << options.port
              << " ops=" << options.operations << " clients=" << options.clients
              << " set_ratio=" << options.set_ratio << "% keyspace=" << options.keyspace << '\n';
    std::cout << "completed=" << completed.load() << " failures=" << failures.load()
              << " elapsed_sec=" << elapsed_seconds << '\n';
    std::cout << "throughput_ops_sec=" << throughput << '\n';
    std::cout << "latency_us avg=" << average
              << " p50=" << percentile(latencies, 50)
              << " p95=" << percentile(latencies, 95)
              << " p99=" << percentile(latencies, 99) << '\n';

    return failures.load() == 0 ? 0 : 1;
}
