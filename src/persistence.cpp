#include "mini_redis/persistence.hpp"

#include <array>
#include <fstream>
#include <limits>

namespace mini_redis {

PersistenceError::PersistenceError(const std::string& message) : std::runtime_error(message) {}

namespace {

constexpr std::array<char, 8> kMagic{'M', 'R', 'D', 'B', '0', '0', '1', '\n'};
constexpr std::uint8_t kStringType = 1;
constexpr std::uint8_t kListType = 2;
constexpr std::uint64_t kMaxSnapshotRecords = 1'000'000;
constexpr std::uint64_t kMaxSnapshotStringBytes = 16 * 1024 * 1024;
constexpr std::uint64_t kMaxSnapshotListItems = 1'000'000;

template <typename T>
void writePod(std::ostream& out, T value) {
    out.write(reinterpret_cast<const char*>(&value), sizeof(T));
    if (!out) {
        throw PersistenceError("failed to write snapshot");
    }
}

template <typename T>
T readPod(std::istream& in) {
    T value{};
    in.read(reinterpret_cast<char*>(&value), sizeof(T));
    if (!in) {
        throw PersistenceError("corrupt or truncated snapshot");
    }
    return value;
}

void writeString(std::ostream& out, const std::string& value) {
    writePod<std::uint64_t>(out, static_cast<std::uint64_t>(value.size()));
    out.write(value.data(), static_cast<std::streamsize>(value.size()));
    if (!out) {
        throw PersistenceError("failed to write snapshot string");
    }
}

std::string readString(std::istream& in) {
    const auto size = readPod<std::uint64_t>(in);
    if (size > kMaxSnapshotStringBytes) {
        throw PersistenceError("snapshot string is too large");
    }
    if (size > static_cast<std::uint64_t>(std::numeric_limits<std::streamsize>::max())) {
        throw PersistenceError("snapshot string is too large");
    }
    std::string value(size, '\0');
    in.read(value.data(), static_cast<std::streamsize>(size));
    if (!in) {
        throw PersistenceError("corrupt or truncated snapshot string");
    }
    return value;
}

} // namespace

void SnapshotPersistence::save(const std::filesystem::path& path, const std::vector<SnapshotRecord>& records) {
    const auto temp_path = path.string() + ".tmp";
    std::ofstream out(temp_path, std::ios::binary | std::ios::trunc);
    if (!out) {
        throw PersistenceError("failed to open snapshot for writing: " + path.string());
    }

    out.write(kMagic.data(), static_cast<std::streamsize>(kMagic.size()));
    writePod<std::uint64_t>(out, static_cast<std::uint64_t>(records.size()));
    for (const auto& record : records) {
        writeString(out, record.key);
        writePod<std::int64_t>(out, record.ttl_seconds.value_or(-1));

        if (const auto* value = record.value.asString()) {
            writePod<std::uint8_t>(out, kStringType);
            writeString(out, *value);
        } else if (const auto* list = record.value.asList()) {
            writePod<std::uint8_t>(out, kListType);
            writePod<std::uint64_t>(out, static_cast<std::uint64_t>(list->size()));
            for (const auto& item : *list) {
                writeString(out, item);
            }
        } else {
            throw PersistenceError("unknown value type");
        }
    }
    out.close();
    if (!out) {
        throw PersistenceError("failed to flush snapshot: " + path.string());
    }

    std::filesystem::rename(temp_path, path);
}

std::vector<SnapshotRecord> SnapshotPersistence::load(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        throw PersistenceError("failed to open snapshot for reading: " + path.string());
    }

    std::array<char, kMagic.size()> magic{};
    in.read(magic.data(), static_cast<std::streamsize>(magic.size()));
    if (magic != kMagic) {
        throw PersistenceError("invalid snapshot header");
    }

    const auto count = readPod<std::uint64_t>(in);
    if (count > kMaxSnapshotRecords) {
        throw PersistenceError("snapshot record count is too large");
    }
    std::vector<SnapshotRecord> records;
    records.reserve(static_cast<std::size_t>(count));

    for (std::uint64_t i = 0; i < count; ++i) {
        SnapshotRecord record;
        record.key = readString(in);
        const auto ttl = readPod<std::int64_t>(in);
        if (ttl >= 0) {
            record.ttl_seconds = ttl;
        }

        const auto type = readPod<std::uint8_t>(in);
        if (type == kStringType) {
            record.value = Value{readString(in)};
        } else if (type == kListType) {
            const auto list_size = readPod<std::uint64_t>(in);
            if (list_size > kMaxSnapshotListItems) {
                throw PersistenceError("snapshot list length is too large");
            }
            List list;
            for (std::uint64_t item = 0; item < list_size; ++item) {
                list.push_back(readString(in));
            }
            record.value = Value{std::move(list)};
        } else {
            throw PersistenceError("unknown snapshot value type");
        }
        records.push_back(std::move(record));
    }

    return records;
}

} // namespace mini_redis
