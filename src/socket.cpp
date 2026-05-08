#include "mini_redis/socket.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdexcept>
#include <sys/socket.h>
#include <unistd.h>

namespace mini_redis {

SocketError::SocketError(const std::string& message) : std::runtime_error(message) {}

namespace {

[[nodiscard]] std::string errnoMessage(std::string_view prefix) {
    return std::string(prefix) + ": " + std::strerror(errno);
}

[[nodiscard]] sockaddr_in makeAddress(std::string_view host, std::uint16_t port) {
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    const auto owned_host = std::string(host);
    if (::inet_pton(AF_INET, owned_host.c_str(), &addr.sin_addr) != 1) {
        throw SocketError("invalid IPv4 address: " + owned_host);
    }
    return addr;
}

} // namespace

Socket::Socket(int fd) noexcept : fd_(fd) {}

Socket::~Socket() {
    close();
}

Socket::Socket(Socket&& other) noexcept : fd_(other.fd_) {
    other.fd_ = -1;
}

Socket& Socket::operator=(Socket&& other) noexcept {
    if (this != &other) {
        close();
        fd_ = other.fd_;
        other.fd_ = -1;
    }
    return *this;
}

Socket Socket::listenOn(std::string_view host, std::uint16_t port, int backlog) {
    Socket sock(::socket(AF_INET, SOCK_STREAM, 0));
    if (!sock.valid()) {
        throw SocketError(errnoMessage("socket"));
    }

    sock.setReuseAddress();
    const auto addr = makeAddress(host, port);
    if (::bind(sock.fd_, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) < 0) {
        throw SocketError(errnoMessage("bind"));
    }
    if (::listen(sock.fd_, backlog) < 0) {
        throw SocketError(errnoMessage("listen"));
    }
    return sock;
}

Socket Socket::connectTo(std::string_view host, std::uint16_t port) {
    Socket sock(::socket(AF_INET, SOCK_STREAM, 0));
    if (!sock.valid()) {
        throw SocketError(errnoMessage("socket"));
    }

    const auto addr = makeAddress(host, port);
    if (::connect(sock.fd_, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) < 0) {
        throw SocketError(errnoMessage("connect"));
    }
    return sock;
}

int Socket::fd() const noexcept {
    return fd_;
}

bool Socket::valid() const noexcept {
    return fd_ >= 0;
}

void Socket::close() noexcept {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

void Socket::shutdownBoth() noexcept {
    if (fd_ >= 0) {
        ::shutdown(fd_, SHUT_RDWR);
    }
}

void Socket::setNonBlocking(bool enabled) {
    const int flags = ::fcntl(fd_, F_GETFL, 0);
    if (flags < 0) {
        throw SocketError(errnoMessage("fcntl(F_GETFL)"));
    }
    int updated = flags;
    if (enabled) {
        updated |= O_NONBLOCK;
    } else {
        updated &= ~O_NONBLOCK;
    }
    if (::fcntl(fd_, F_SETFL, updated) < 0) {
        throw SocketError(errnoMessage("fcntl(F_SETFL)"));
    }
}

void Socket::setReuseAddress() {
    int enabled = 1;
    if (::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled)) < 0) {
        throw SocketError(errnoMessage("setsockopt(SO_REUSEADDR)"));
    }
}

void Socket::setReceiveTimeoutMs(int timeout_ms) {
    timeval timeout{};
    timeout.tv_sec = timeout_ms / 1000;
    timeout.tv_usec = (timeout_ms % 1000) * 1000;
    if (::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) < 0) {
        throw SocketError(errnoMessage("setsockopt(SO_RCVTIMEO)"));
    }
}

std::optional<Socket> Socket::accept() {
    for (;;) {
        sockaddr_in client_addr{};
        socklen_t client_len = sizeof(client_addr);
        const int client_fd = ::accept(fd_, reinterpret_cast<sockaddr*>(&client_addr), &client_len);
        if (client_fd >= 0) {
            return Socket(client_fd);
        }
        if (errno == EINTR) {
            continue;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return std::nullopt;
        }
        throw SocketError(errnoMessage("accept"));
    }
}

std::size_t Socket::sendAll(std::string_view data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
        const auto remaining = data.size() - sent;
        const ssize_t n = ::send(fd_, data.data() + sent, remaining, SO_NOSIGPIPE);
        if (n > 0) {
            sent += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            pollfd pfd{fd_, POLLOUT, 0};
            const int ready = ::poll(&pfd, 1, 1000);
            if (ready > 0) {
                continue;
            }
            if (ready == 0) {
                throw SocketError("send timed out");
            }
            if (errno == EINTR) {
                continue;
            }
        }
        throw SocketError(errnoMessage("send"));
    }
    return sent;
}

} // namespace mini_redis

