#include "mini_redis/server.hpp"

#include "mini_redis/response.hpp"
#include "server_common.hpp"

#include <cerrno>
#include <cstring>
#include <iostream>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace mini_redis {

ThreadedServer::ThreadedServer(ServerConfig config)
    : config_(std::move(config)), executor_(store_, config_.snapshot_path) {}

void ThreadedServer::run(const std::atomic_bool& stop_requested) {
    Socket listener = Socket::listenOn(config_.host, config_.port);
    listener.setNonBlocking(true);
    running_.store(true);
    cleanup_thread_ = std::thread(&ThreadedServer::cleanupLoop, this);

    std::cout << "Mini Redis listening on " << config_.host << ':' << config_.port
              << " in threaded mode\n";

    while (running_.load() && !stop_requested.load()) {
        pollfd pfd{listener.fd(), POLLIN, 0};
        const int ready = ::poll(&pfd, 1, 200);
        if (ready < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw SocketError(std::string("poll: ") + std::strerror(errno));
        }
        if (ready == 0 || (pfd.revents & POLLIN) == 0) {
            continue;
        }

        for (;;) {
            auto maybe_client = listener.accept();
            if (!maybe_client.has_value()) {
                break;
            }
            maybe_client->setNonBlocking(true);
            const int client_fd = maybe_client->fd();
            {
                std::lock_guard lock(client_mutex_);
                client_fds_.insert(client_fd);
                client_threads_.emplace_back(&ThreadedServer::handleClient, this, std::move(*maybe_client));
            }
        }
    }

    running_.store(false);
    listener.close();
    stopClients();
    if (cleanup_thread_.joinable()) {
        cleanup_thread_.join();
    }
    for (auto& thread : client_threads_) {
        if (thread.joinable()) {
            thread.join();
        }
    }
    std::cout << "Mini Redis threaded server stopped\n";
}

void ThreadedServer::handleClient(Socket client) {
    const int client_fd = client.fd();
    std::string buffer;
    char chunk[4096];

    auto remove_client = [&]() {
        std::lock_guard lock(client_mutex_);
        client_fds_.erase(client_fd);
    };

    while (running_.load()) {
        pollfd pfd{client.fd(), POLLIN, 0};
        const int ready = ::poll(&pfd, 1, 250);
        if (ready < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        if (ready == 0) {
            continue;
        }
        if ((pfd.revents & (POLLERR | POLLNVAL)) != 0) {
            break;
        }
        // Some clients send a batch and immediately half-close. If POLLIN is set too,
        // drain the commands first so piped tools like nc get their replies.
        if ((pfd.revents & POLLHUP) != 0 && (pfd.revents & POLLIN) == 0) {
            break;
        }
        if ((pfd.revents & POLLIN) == 0) {
            continue;
        }

        bool peer_closed = false;
        for (;;) {
            const ssize_t n = ::recv(client.fd(), chunk, sizeof(chunk), 0);
            if (n > 0) {
                buffer.append(chunk, static_cast<std::size_t>(n));
            } else if (n == 0) {
                peer_closed = true;
                break;
            } else if (errno == EINTR) {
                continue;
            } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            } else {
                remove_client();
                return;
            }
        }

        if (buffer.size() > kMaxCommandLineLength) {
            try {
                (void)client.sendAll(resp::error("command line too large"));
            } catch (...) {
            }
            break;
        }

        std::size_t newline = std::string::npos;
        while ((newline = buffer.find('\n')) != std::string::npos) {
            auto line = buffer.substr(0, newline);
            buffer.erase(0, newline + 1);

            const CommandResult result = executeClientLine(executor_, std::move(line));

            try {
                (void)client.sendAll(result.response);
            } catch (...) {
                remove_client();
                return;
            }

            if (result.close_after_response) {
                remove_client();
                return;
            }
        }

        if (peer_closed) {
            remove_client();
            return;
        }
    }

    remove_client();
}

void ThreadedServer::cleanupLoop() {
    while (running_.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        store_.cleanupExpired();
    }
}

void ThreadedServer::stopClients() {
    std::lock_guard lock(client_mutex_);
    for (const int fd : client_fds_) {
        ::shutdown(fd, SHUT_RDWR);
    }
}

} // namespace mini_redis
