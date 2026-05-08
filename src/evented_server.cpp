#include "mini_redis/server.hpp"

#include "mini_redis/response.hpp"
#include "server_common.hpp"

#include <cerrno>
#include <cstring>
#include <deque>
#include <iostream>
#include <poll.h>
#include <sys/socket.h>
#include <unordered_map>
#include <unistd.h>

namespace mini_redis {

struct EventedServer::ClientState {
    Socket socket;
    std::string input;
    std::deque<std::string> output;
    std::size_t output_offset{0};
    bool closing{false};
};

EventedServer::EventedServer(ServerConfig config)
    : config_(std::move(config)), executor_(store_, config_.snapshot_path) {}

void EventedServer::run(const std::atomic_bool& stop_requested) {
    Socket listener = Socket::listenOn(config_.host, config_.port);
    listener.setNonBlocking(true);
    running_.store(true);
    cleanup_thread_ = std::thread(&EventedServer::cleanupLoop, this);

    std::unordered_map<int, ClientState> clients;
    std::cout << "Mini Redis listening on " << config_.host << ':' << config_.port
              << " in evented mode\n";

    while (running_.load() && !stop_requested.load()) {
        std::vector<pollfd> pollfds;
        pollfds.reserve(clients.size() + 1);
        pollfds.push_back(pollfd{listener.fd(), POLLIN, 0});
        for (auto& [fd, client] : clients) {
            short events = client.closing ? 0 : POLLIN;
            if (!client.output.empty()) {
                events |= POLLOUT;
            }
            pollfds.push_back(pollfd{fd, events, 0});
        }

        const int ready = ::poll(pollfds.data(), static_cast<nfds_t>(pollfds.size()), 200);
        if (ready < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw SocketError(std::string("poll: ") + std::strerror(errno));
        }
        if (ready == 0) {
            continue;
        }

        if ((pollfds[0].revents & POLLIN) != 0) {
            for (;;) {
                auto maybe_client = listener.accept();
                if (!maybe_client.has_value()) {
                    break;
                }
                maybe_client->setNonBlocking(true);
                const int fd = maybe_client->fd();
                clients.emplace(fd, ClientState{std::move(*maybe_client), {}, {}, 0, false});
            }
        }

        std::vector<int> to_remove;
        for (std::size_t i = 1; i < pollfds.size(); ++i) {
            const int fd = pollfds[i].fd;
            auto it = clients.find(fd);
            if (it == clients.end()) {
                continue;
            }
            auto& client = it->second;
            const auto revents = pollfds[i].revents;

            if ((revents & (POLLERR | POLLNVAL)) != 0) {
                to_remove.push_back(fd);
                continue;
            }
            // A hangup can arrive with readable bytes still waiting. Keep the client
            // alive long enough to parse that final batch and flush queued replies.
            if ((revents & POLLHUP) != 0 && (revents & POLLIN) == 0 && client.output.empty()) {
                to_remove.push_back(fd);
                continue;
            }

            if ((revents & POLLIN) != 0) {
                char chunk[4096];
                bool peer_closed = false;
                for (;;) {
                    const ssize_t n = ::recv(fd, chunk, sizeof(chunk), 0);
                    if (n > 0) {
                        if (client.input.size() + static_cast<std::size_t>(n) > kMaxCommandLineLength) {
                            client.input.clear();
                            client.output.push_back(resp::error("command line too large"));
                            client.closing = true;
                            break;
                        }
                        client.input.append(chunk, static_cast<std::size_t>(n));
                    } else if (n == 0) {
                        peer_closed = true;
                        break;
                    } else if (errno == EINTR) {
                        continue;
                    } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
                        break;
                    } else {
                        to_remove.push_back(fd);
                        break;
                    }
                }

                if (!client.closing) {
                    std::size_t newline = std::string::npos;
                    while ((newline = client.input.find('\n')) != std::string::npos) {
                        auto line = client.input.substr(0, newline);
                        client.input.erase(0, newline + 1);

                        CommandResult result = executeClientLine(executor_, std::move(line));

                        client.output.push_back(std::move(result.response));
                        if (result.close_after_response) {
                            client.closing = true;
                            break;
                        }
                    }
                }

                if (peer_closed) {
                    client.closing = true;
                }
            }

            // Flush opportunistically. Waiting for another POLLOUT cycle makes short
            // lived piped clients feel flaky even though the socket is writable now.
            if (!client.output.empty()) {
                while (!client.output.empty()) {
                    auto& front = client.output.front();
                    const auto remaining = front.size() - client.output_offset;
                    const ssize_t n = ::send(fd, front.data() + client.output_offset, remaining, SO_NOSIGPIPE);
                    if (n > 0) {
                        client.output_offset += static_cast<std::size_t>(n);
                        if (client.output_offset == front.size()) {
                            client.output.pop_front();
                            client.output_offset = 0;
                        }
                        continue;
                    }
                    if (n < 0 && errno == EINTR) {
                        continue;
                    }
                    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                        break;
                    }
                    to_remove.push_back(fd);
                    break;
                }
            }

            if (client.closing && client.output.empty()) {
                to_remove.push_back(fd);
            }
        }

        for (const int fd : to_remove) {
            clients.erase(fd);
        }
    }

    running_.store(false);
    listener.close();
    for (auto& [_, client] : clients) {
        client.socket.shutdownBoth();
    }
    clients.clear();
    if (cleanup_thread_.joinable()) {
        cleanup_thread_.join();
    }
    std::cout << "Mini Redis evented server stopped\n";
}

void EventedServer::cleanupLoop() {
    while (running_.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        store_.cleanupExpired();
    }
}

} // namespace mini_redis
