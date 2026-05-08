#pragma once

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

namespace mini_redis {

class SocketError : public std::runtime_error {
public:
    explicit SocketError(const std::string& message);
};

class Socket {
public:
    Socket() noexcept = default;
    explicit Socket(int fd) noexcept;
    ~Socket();

    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;

    Socket(Socket&& other) noexcept;
    Socket& operator=(Socket&& other) noexcept;

    [[nodiscard]] static Socket listenOn(std::string_view host, std::uint16_t port, int backlog = 128);
    [[nodiscard]] static Socket connectTo(std::string_view host, std::uint16_t port);

    [[nodiscard]] int fd() const noexcept;
    [[nodiscard]] bool valid() const noexcept;

    void close() noexcept;
    void shutdownBoth() noexcept;
    void setNonBlocking(bool enabled);
    void setReuseAddress();
    void setReceiveTimeoutMs(int timeout_ms);
    [[nodiscard]] std::optional<Socket> accept();
    [[nodiscard]] std::size_t sendAll(std::string_view data);

private:
    int fd_{-1};
};

} // namespace mini_redis
