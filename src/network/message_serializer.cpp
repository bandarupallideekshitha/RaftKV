

#include "network/message_serializer.h"

#include <algorithm>
#include <cstdint>
#include <type_traits>
#include <set>

namespace {

constexpr std::uint32_t MESSAGE_MAGIC = 0x524B564D;
constexpr std::uint8_t MESSAGE_VERSION = 3;

constexpr std::uint32_t REQUEST_VOTE = 1;
constexpr std::uint32_t REQUEST_VOTE_RESPONSE = 2;
constexpr std::uint32_t APPEND_ENTRIES = 3;
constexpr std::uint32_t APPEND_ENTRIES_RESPONSE = 4;
constexpr std::uint32_t INSTALL_SNAPSHOT = 5;
constexpr std::uint32_t INSTALL_SNAPSHOT_RESPONSE = 6;
constexpr std::uint32_t INSTALL_SNAPSHOT_CHUNK = 7;
constexpr std::uint32_t INSTALL_SNAPSHOT_CHUNK_RESPONSE = 8;

constexpr std::size_t MAX_CHUNK_PAYLOAD = 1024 * 1024;
constexpr std::uint64_t MAX_SNAPSHOT_PAYLOAD = 512ULL * 1024 * 1024;
constexpr std::uint32_t MAX_SNAPSHOT_CHUNKS = 512;

constexpr std::uint32_t MAX_ENTRIES = 100000;
constexpr std::uint32_t MAX_STRING_SIZE = 1024 * 1024;
constexpr std::size_t MAX_MESSAGE_SIZE = 10 * 1024 * 1024;

class Writer {
public:
    std::vector<char> data;

    template <typename T>
    void writeNumber(T value) {
        static_assert(std::is_integral_v<T>);

        using U = std::make_unsigned_t<T>;
        U number = static_cast<U>(value);

        for (std::size_t i = 0; i < sizeof(T); i++) {
            data.push_back(
                static_cast<char>(
                    (number >> (i * 8)) & 0xFF
                )
            );
        }
    }

    void writeString(const std::string& value) {
        writeNumber<std::uint32_t>(
            static_cast<std::uint32_t>(value.size())
        );

        data.insert(
            data.end(),
            value.begin(),
            value.end()
        );
    }

    void writeBool(bool value) {
        writeNumber<std::uint8_t>(value ? 1 : 0);
    }

    void writeBytes(const std::vector<char>& value) {
        writeNumber<std::uint32_t>(
            static_cast<std::uint32_t>(value.size())
        );

        data.insert(data.end(), value.begin(), value.end());
    }
};

class Reader {
private:
    const std::vector<char>& data;
    std::size_t position = 0;

public:
    explicit Reader(const std::vector<char>& input)
        : data(input) {}

    template <typename T>
    bool readNumber(T& value) {
        static_assert(std::is_integral_v<T>);

        if (position > data.size() ||
            data.size() - position < sizeof(T)) {
            return false;
        }

        using U = std::make_unsigned_t<T>;
        U number = 0;

        for (std::size_t i = 0; i < sizeof(T); i++) {
            number |=
                static_cast<U>(
                    static_cast<unsigned char>(
                        data[position++]
                    )
                ) << (i * 8);
        }

        value = static_cast<T>(number);
        return true;
    }

    bool readString(std::string& value) {
        std::uint32_t length = 0;

        if (!readNumber(length) ||
            length > MAX_STRING_SIZE ||
            position > data.size() ||
            length > data.size() - position) {
            return false;
        }

        value.assign(
            data.data() + position,
            length
        );

        position += length;
        return true;
    }

    bool readBool(bool& value) {
        std::uint8_t number = 0;

        if (!readNumber(number) || number > 1) {
            return false;
        }

        value = number == 1;
        return true;
    }

    bool readBytes(
        std::vector<char>& value,
        std::size_t maxSize
    ) {
        std::uint32_t length = 0;

        if (!readNumber(length) ||
            length > maxSize ||
            position > data.size() ||
            length > data.size() - position) {
            return false;
        }

        value.assign(
            data.begin() + position,
            data.begin() + position + length
        );

        position += length;
        return true;
    }

    bool finished() const {
        return position == data.size();
    }
};

void writeHeader(Writer& writer, std::uint32_t type) {
    writer.writeNumber(MESSAGE_MAGIC);
    writer.writeNumber(MESSAGE_VERSION);
    writer.writeNumber(type);
}

bool readHeader(Reader& reader, std::uint32_t expectedType) {
    std::uint32_t magic = 0;
    std::uint8_t version = 0;
    std::uint32_t type = 0;

    return reader.readNumber(magic) &&
           reader.readNumber(version) &&
           reader.readNumber(type) &&
           magic == MESSAGE_MAGIC &&
           version == MESSAGE_VERSION &&
           type == expectedType;
}

bool validNodeId(int id) {
    return id > 0;
}

bool validLogEntry(const LogEntry& entry) {

    const bool validOperation =
        ((entry.operation == LogOperation::PUT ||
          entry.operation == LogOperation::DELETE) &&
         !entry.key.empty()) ||
        (entry.operation == LogOperation::NOOP &&
         entry.key.empty() &&
         entry.value.empty());

    const bool validClientMetadata =
        (entry.clientId.empty() && entry.requestId == 0) ||
        (!entry.clientId.empty() && entry.requestId > 0);

    const bool validNoopMetadata =
        entry.operation != LogOperation::NOOP ||
        (entry.clientId.empty() && entry.requestId == 0);

    return entry.index > 0 &&
           entry.key.size() <= MAX_STRING_SIZE &&
           entry.value.size() <= MAX_STRING_SIZE &&
           entry.clientId.size() <= MAX_STRING_SIZE &&
           validOperation &&
           validClientMetadata &&
           validNoopMetadata &&
           entry.term > 0;
}

void writeLogEntry(Writer& writer, const LogEntry& entry) {
    writer.writeNumber(entry.index);
    writer.writeNumber(entry.term);

    writer.writeNumber<std::uint8_t>(
        static_cast<std::uint8_t>(entry.operation)
    );

    writer.writeString(entry.key);
    writer.writeString(entry.value);
    writer.writeString(entry.clientId);
    writer.writeNumber(entry.requestId);
}

bool readLogEntry(Reader& reader, LogEntry& entry) {
    std::uint8_t operation = 0;

    if (!reader.readNumber(entry.index) ||
        !reader.readNumber(entry.term) ||
        !reader.readNumber(operation) ||
        operation > static_cast<std::uint8_t>(
            LogOperation::NOOP
        ) ||
        !reader.readString(entry.key) ||
        !reader.readString(entry.value) ||
        !reader.readString(entry.clientId) ||
        !reader.readNumber(entry.requestId)) {
        return false;
    }

    entry.operation = static_cast<LogOperation>(operation);

    return validLogEntry(entry);
}


// Validate snapshot contents before encoding or accepting them.
bool validSnapshot(const RaftSnapshot& snapshot) {

    if (snapshot.lastIncludedIndex == 0 ||
        snapshot.lastIncludedTerm == 0 ||
        snapshot.keyValues.size() > MAX_ENTRIES ||
        snapshot.deduplicationEntries.size() > MAX_ENTRIES) {
        return false;
    }

    for (const auto& entry : snapshot.keyValues) {
        if (entry.first.empty() ||
            entry.first.size() > MAX_STRING_SIZE ||
            entry.second.size() > MAX_STRING_SIZE) {
            return false;
        }
    }

    std::set<std::pair<std::string, std::uint64_t>> identities;
    std::set<std::uint64_t> indexes;

    for (const LogEntry& entry : snapshot.deduplicationEntries) {

        if (!validLogEntry(entry) ||
            entry.index > snapshot.lastIncludedIndex ||
            entry.clientId.empty() ||
            entry.requestId == 0 ||
            entry.operation == LogOperation::NOOP) {
            return false;
        }

        if (!identities.emplace(
                entry.clientId,
                entry.requestId
            ).second ||
            !indexes.insert(entry.index).second) {
            return false;
        }
    }

    return true;
}

void writeSnapshot(Writer& writer, const RaftSnapshot& snapshot) {

    writer.writeNumber(snapshot.lastIncludedIndex);
    writer.writeNumber(snapshot.lastIncludedTerm);

    writer.writeNumber<std::uint32_t>(
        static_cast<std::uint32_t>(snapshot.keyValues.size())
    );

    for (const auto& entry : snapshot.keyValues) {
        writer.writeString(entry.first);
        writer.writeString(entry.second);
    }

    writer.writeNumber<std::uint32_t>(
        static_cast<std::uint32_t>(
            snapshot.deduplicationEntries.size()
        )
    );

    for (const LogEntry& entry : snapshot.deduplicationEntries) {
        writeLogEntry(writer, entry);
    }
}

bool readSnapshot(Reader& reader, RaftSnapshot& snapshot) {

    RaftSnapshot result;

    std::uint32_t keyValueCount = 0;
    std::uint32_t deduplicationCount = 0;

    if (!reader.readNumber(result.lastIncludedIndex) ||
        !reader.readNumber(result.lastIncludedTerm) ||
        !reader.readNumber(keyValueCount) ||
        keyValueCount > MAX_ENTRIES) {
        return false;
    }

    for (std::uint32_t i = 0; i < keyValueCount; i++) {

        std::string key;
        std::string value;

        if (!reader.readString(key) ||
            !reader.readString(value) ||
            key.empty()) {
            return false;
        }

        if (!result.keyValues.emplace(
                std::move(key),
                std::move(value)
            ).second) {
            return false;
        }
    }

    if (!reader.readNumber(deduplicationCount) ||
        deduplicationCount > MAX_ENTRIES) {
        return false;
    }

    result.deduplicationEntries.reserve(deduplicationCount);

    for (std::uint32_t i = 0; i < deduplicationCount; i++) {

        LogEntry entry{};

        if (!readLogEntry(reader, entry)) {
            return false;
        }

        result.deduplicationEntries.push_back(std::move(entry));
    }

    if (!validSnapshot(result)) {
        return false;
    }

    snapshot = std::move(result);
    return true;
}


std::uint64_t snapshotChecksum(const std::vector<char>& data) {
    std::uint64_t hash = 14695981039346656037ULL;

    for (unsigned char byte : data) {
        hash ^= byte;
        hash *= 1099511628211ULL;
    }

    return hash;
}

} // namespace

std::vector<char> MessageSerializer::serialize(
    const RequestVoteMessage& message
) {
    if (!validNodeId(message.from) ||
        !validNodeId(message.to)) {
        return {};
    }

    Writer writer;
    writeHeader(writer, REQUEST_VOTE);

    writer.writeNumber<std::int32_t>(message.from);
    writer.writeNumber<std::int32_t>(message.to);
    writer.writeNumber(message.term);
    writer.writeNumber(message.lastLogIndex);
    writer.writeNumber(message.lastLogTerm);

    return writer.data;
}

bool MessageSerializer::deserialize(
    const std::vector<char>& data,
    RequestVoteMessage& message
) {
    Reader reader(data);
    RequestVoteMessage result{};

    if (!readHeader(reader, REQUEST_VOTE) ||
        !reader.readNumber(result.from) ||
        !reader.readNumber(result.to) ||
        !reader.readNumber(result.term) ||
        !reader.readNumber(result.lastLogIndex) ||
        !reader.readNumber(result.lastLogTerm) ||
        !reader.finished() ||
        !validNodeId(result.from) ||
        !validNodeId(result.to)) {
        return false;
    }

    message = result;
    return true;
}

std::vector<char> MessageSerializer::serialize(
    const RequestVoteResponseMessage& message
) {
    if (!validNodeId(message.from) ||
        !validNodeId(message.to)) {
        return {};
    }

    Writer writer;
    writeHeader(writer, REQUEST_VOTE_RESPONSE);

    writer.writeNumber<std::int32_t>(message.from);
    writer.writeNumber<std::int32_t>(message.to);
    writer.writeNumber(message.term);
    writer.writeBool(message.voteGranted);

    return writer.data;
}

bool MessageSerializer::deserialize(
    const std::vector<char>& data,
    RequestVoteResponseMessage& message
) {
    Reader reader(data);
    RequestVoteResponseMessage result{};

    if (!readHeader(reader, REQUEST_VOTE_RESPONSE) ||
        !reader.readNumber(result.from) ||
        !reader.readNumber(result.to) ||
        !reader.readNumber(result.term) ||
        !reader.readBool(result.voteGranted) ||
        !reader.finished() ||
        !validNodeId(result.from) ||
        !validNodeId(result.to)) {
        return false;
    }

    message = result;
    return true;
}

std::vector<char> MessageSerializer::serialize(
    const AppendEntriesMessage& message
) {
    if (!validNodeId(message.from) ||
        !validNodeId(message.to) ||
        message.entries.size() > MAX_ENTRIES) {
        return {};
    }

    Writer writer;
    writeHeader(writer, APPEND_ENTRIES);

    writer.writeNumber<std::int32_t>(message.from);
    writer.writeNumber<std::int32_t>(message.to);
    writer.writeNumber(message.term);
    writer.writeNumber(message.prevLogIndex);
    writer.writeNumber(message.prevLogTerm);
    writer.writeNumber(message.leaderCommit);

    // New field: identifies this replication request.
    writer.writeNumber(message.requestId);

    writer.writeNumber<std::uint32_t>(
        static_cast<std::uint32_t>(message.entries.size())
    );

    for (const LogEntry& entry : message.entries) {
        if (!validLogEntry(entry)) {
            return {};
        }

        writeLogEntry(writer, entry);
    }

    return writer.data;
}

bool MessageSerializer::deserialize(
    const std::vector<char>& data,
    AppendEntriesMessage& message
) {
    Reader reader(data);
    AppendEntriesMessage result{};

    std::uint32_t entryCount = 0;

    if (!readHeader(reader, APPEND_ENTRIES) ||
        !reader.readNumber(result.from) ||
        !reader.readNumber(result.to) ||
        !reader.readNumber(result.term) ||
        !reader.readNumber(result.prevLogIndex) ||
        !reader.readNumber(result.prevLogTerm) ||
        !reader.readNumber(result.leaderCommit) ||
        !reader.readNumber(result.requestId) ||
        !reader.readNumber(entryCount) ||
        entryCount > MAX_ENTRIES ||
        !validNodeId(result.from) ||
        !validNodeId(result.to)) {
        return false;
    }

    result.entries.reserve(entryCount);

    for (std::uint32_t i = 0; i < entryCount; i++) {
        LogEntry entry{};

        if (!readLogEntry(reader, entry)) {
            return false;
        }

        result.entries.push_back(entry);
    }

    if (!reader.finished()) {
        return false;
    }

    message = result;
    return true;
}

std::vector<char> MessageSerializer::serialize(
    const AppendEntriesResponseMessage& message
) {
    if (!validNodeId(message.from) ||
        !validNodeId(message.to)) {
        return {};
    }

    Writer writer;
    writeHeader(writer, APPEND_ENTRIES_RESPONSE);

    writer.writeNumber<std::int32_t>(message.from);
    writer.writeNumber<std::int32_t>(message.to);
    writer.writeNumber(message.term);
    writer.writeBool(message.success);

    // New fields: identify the request and confirm replicated index.
    writer.writeNumber(message.requestId);
    writer.writeNumber(message.matchIndex);

    return writer.data;
}

bool MessageSerializer::deserialize(
    const std::vector<char>& data,
    AppendEntriesResponseMessage& message
) {
    Reader reader(data);
    AppendEntriesResponseMessage result{};

    if (!readHeader(reader, APPEND_ENTRIES_RESPONSE) ||
        !reader.readNumber(result.from) ||
        !reader.readNumber(result.to) ||
        !reader.readNumber(result.term) ||
        !reader.readBool(result.success) ||
        !reader.readNumber(result.requestId) ||
        !reader.readNumber(result.matchIndex) ||
        !reader.finished() ||
        !validNodeId(result.from) ||
        !validNodeId(result.to)) {
        return false;
    }

    message = result;
    return true;
}

std::vector<char> MessageSerializer::serialize(
    const InstallSnapshotMessage& message
) {

    if (!validNodeId(message.from) ||
        !validNodeId(message.to) ||
        message.term == 0 ||
        message.requestId == 0 ||
        !validSnapshot(message.snapshot)) {
        return {};
    }

    Writer writer;
    writeHeader(writer, INSTALL_SNAPSHOT);

    writer.writeNumber<std::int32_t>(message.from);
    writer.writeNumber<std::int32_t>(message.to);
    writer.writeNumber(message.term);
    writer.writeNumber(message.requestId);

    writeSnapshot(writer, message.snapshot);

    if (writer.data.size() > MAX_MESSAGE_SIZE) {
        return {};
    }

    return writer.data;
}

bool MessageSerializer::deserialize(
    const std::vector<char>& data,
    InstallSnapshotMessage& message
) {

    if (data.empty() || data.size() > MAX_MESSAGE_SIZE) {
        return false;
    }

    Reader reader(data);
    InstallSnapshotMessage result{};

    if (!readHeader(reader, INSTALL_SNAPSHOT) ||
        !reader.readNumber(result.from) ||
        !reader.readNumber(result.to) ||
        !reader.readNumber(result.term) ||
        !reader.readNumber(result.requestId) ||
        !validNodeId(result.from) ||
        !validNodeId(result.to) ||
        result.term == 0 ||
        result.requestId == 0 ||
        !readSnapshot(reader, result.snapshot) ||
        !reader.finished()) {
        return false;
    }

    message = std::move(result);
    return true;
}

std::vector<char> MessageSerializer::serialize(
    const InstallSnapshotResponseMessage& message
) {

    if (!validNodeId(message.from) ||
        !validNodeId(message.to) ||
        message.term == 0 ||
        message.requestId == 0 ||
        (message.success && message.lastIncludedIndex == 0)) {
        return {};
    }

    Writer writer;
    writeHeader(writer, INSTALL_SNAPSHOT_RESPONSE);

    writer.writeNumber<std::int32_t>(message.from);
    writer.writeNumber<std::int32_t>(message.to);
    writer.writeNumber(message.term);
    writer.writeBool(message.success);
    writer.writeNumber(message.requestId);
    writer.writeNumber(message.lastIncludedIndex);

    return writer.data;
}

bool MessageSerializer::deserialize(
    const std::vector<char>& data,
    InstallSnapshotResponseMessage& message
) {

    if (data.empty() || data.size() > MAX_MESSAGE_SIZE) {
        return false;
    }

    Reader reader(data);
    InstallSnapshotResponseMessage result{};

    if (!readHeader(reader, INSTALL_SNAPSHOT_RESPONSE) ||
        !reader.readNumber(result.from) ||
        !reader.readNumber(result.to) ||
        !reader.readNumber(result.term) ||
        !reader.readBool(result.success) ||
        !reader.readNumber(result.requestId) ||
        !reader.readNumber(result.lastIncludedIndex) ||
        !reader.finished() ||
        !validNodeId(result.from) ||
        !validNodeId(result.to) ||
        result.term == 0 ||
        result.requestId == 0 ||
        (result.success && result.lastIncludedIndex == 0)) {
        return false;
    }

    message = result;
    return true;
}


std::vector<char> MessageSerializer::serializeSnapshotPayload(
    const RaftSnapshot& snapshot
) {
    if (!validSnapshot(snapshot)) {
        return {};
    }

    Writer writer;
    writeSnapshot(writer, snapshot);

    if (writer.data.empty() ||
        writer.data.size() > MAX_SNAPSHOT_PAYLOAD) {
        return {};
    }

    return std::move(writer.data);
}

bool MessageSerializer::deserializeSnapshotPayload(
    const std::vector<char>& data,
    RaftSnapshot& snapshot
) {
    if (data.empty() ||
        data.size() > MAX_SNAPSHOT_PAYLOAD) {
        return false;
    }

    Reader reader(data);
    RaftSnapshot result;

    if (!readSnapshot(reader, result) ||
        !reader.finished()) {
        return false;
    }

    snapshot = std::move(result);
    return true;
}


std::vector<char> MessageSerializer::serialize(
    const InstallSnapshotChunkMessage& message
) {
    if (!validNodeId(message.from) ||
        !validNodeId(message.to) ||
        message.term == 0 ||
        message.transferId == 0 ||
        message.lastIncludedIndex == 0 ||
        message.lastIncludedTerm == 0 ||
        message.totalSize == 0 ||
        message.totalSize > MAX_SNAPSHOT_PAYLOAD ||
        message.totalChunks == 0 ||
        message.totalChunks > MAX_SNAPSHOT_CHUNKS ||
        message.chunkIndex >= message.totalChunks ||
        message.payload.empty() ||
        message.payload.size() > MAX_CHUNK_PAYLOAD) {
        return {};
    }

    const std::uint64_t expectedChunks =
        (message.totalSize + MAX_CHUNK_PAYLOAD - 1) /
        MAX_CHUNK_PAYLOAD;

    const std::uint64_t offset =
        static_cast<std::uint64_t>(message.chunkIndex) *
        MAX_CHUNK_PAYLOAD;

    if (message.totalChunks != expectedChunks ||
        offset >= message.totalSize) {
        return {};
    }

    const std::uint64_t expectedPayloadSize =
        std::min<std::uint64_t>(
            MAX_CHUNK_PAYLOAD,
            message.totalSize - offset
        );

    if (message.payload.size() != expectedPayloadSize) {
        return {};
    }

    Writer writer;
    writeHeader(writer, INSTALL_SNAPSHOT_CHUNK);

    writer.writeNumber<std::int32_t>(message.from);
    writer.writeNumber<std::int32_t>(message.to);
    writer.writeNumber(message.term);
    writer.writeNumber(message.transferId);
    writer.writeNumber(message.lastIncludedIndex);
    writer.writeNumber(message.lastIncludedTerm);
    writer.writeNumber(message.chunkIndex);
    writer.writeNumber(message.totalChunks);
    writer.writeNumber(message.totalSize);
    writer.writeNumber(message.checksum);
    writer.writeBytes(message.payload);

    if (writer.data.size() > MAX_MESSAGE_SIZE) {
        return {};
    }

    return std::move(writer.data);
}

bool MessageSerializer::deserialize(
    const std::vector<char>& data,
    InstallSnapshotChunkMessage& message
) {
    if (data.empty() || data.size() > MAX_MESSAGE_SIZE) {
        return false;
    }

    Reader reader(data);
    InstallSnapshotChunkMessage result{};

    if (!readHeader(reader, INSTALL_SNAPSHOT_CHUNK) ||
        !reader.readNumber(result.from) ||
        !reader.readNumber(result.to) ||
        !reader.readNumber(result.term) ||
        !reader.readNumber(result.transferId) ||
        !reader.readNumber(result.lastIncludedIndex) ||
        !reader.readNumber(result.lastIncludedTerm) ||
        !reader.readNumber(result.chunkIndex) ||
        !reader.readNumber(result.totalChunks) ||
        !reader.readNumber(result.totalSize) ||
        !reader.readNumber(result.checksum) ||
        !reader.readBytes(result.payload, MAX_CHUNK_PAYLOAD) ||
        !reader.finished() ||
        !validNodeId(result.from) ||
        !validNodeId(result.to) ||
        result.term == 0 ||
        result.transferId == 0 ||
        result.lastIncludedIndex == 0 ||
        result.lastIncludedTerm == 0 ||
        result.totalSize == 0 ||
        result.totalSize > MAX_SNAPSHOT_PAYLOAD ||
        result.totalChunks == 0 ||
        result.totalChunks > MAX_SNAPSHOT_CHUNKS ||
        result.chunkIndex >= result.totalChunks ||
        result.payload.empty()) {
        return false;
    }

    const std::uint64_t expectedChunks =
        (result.totalSize + MAX_CHUNK_PAYLOAD - 1) /
        MAX_CHUNK_PAYLOAD;

    const std::uint64_t offset =
        static_cast<std::uint64_t>(result.chunkIndex) *
        MAX_CHUNK_PAYLOAD;

    if (result.totalChunks != expectedChunks ||
        offset >= result.totalSize) {
        return false;
    }

    const std::uint64_t expectedPayloadSize =
        std::min<std::uint64_t>(
            MAX_CHUNK_PAYLOAD,
            result.totalSize - offset
        );

    if (result.payload.size() != expectedPayloadSize) {
        return false;
    }

    message = std::move(result);
    return true;
}

std::vector<char> MessageSerializer::serialize(
    const InstallSnapshotChunkResponseMessage& message
) {
    if (!validNodeId(message.from) ||
        !validNodeId(message.to) ||
        message.term == 0 ||
        message.transferId == 0 ||
        message.chunkIndex >= MAX_SNAPSHOT_CHUNKS ||
        (message.complete && !message.success) ||
        (message.complete && message.lastIncludedIndex == 0) ||
        (!message.complete && message.lastIncludedIndex != 0)) {
        return {};
    }

    Writer writer;
    writeHeader(writer, INSTALL_SNAPSHOT_CHUNK_RESPONSE);

    writer.writeNumber<std::int32_t>(message.from);
    writer.writeNumber<std::int32_t>(message.to);
    writer.writeNumber(message.term);
    writer.writeNumber(message.transferId);
    writer.writeNumber(message.chunkIndex);
    writer.writeBool(message.success);
    writer.writeBool(message.complete);
    writer.writeNumber(message.lastIncludedIndex);

    return std::move(writer.data);
}

bool MessageSerializer::deserialize(
    const std::vector<char>& data,
    InstallSnapshotChunkResponseMessage& message
) {
    if (data.empty() || data.size() > MAX_MESSAGE_SIZE) {
        return false;
    }

    Reader reader(data);
    InstallSnapshotChunkResponseMessage result{};

    if (!readHeader(reader, INSTALL_SNAPSHOT_CHUNK_RESPONSE) ||
        !reader.readNumber(result.from) ||
        !reader.readNumber(result.to) ||
        !reader.readNumber(result.term) ||
        !reader.readNumber(result.transferId) ||
        !reader.readNumber(result.chunkIndex) ||
        !reader.readBool(result.success) ||
        !reader.readBool(result.complete) ||
        !reader.readNumber(result.lastIncludedIndex) ||
        !reader.finished() ||
        !validNodeId(result.from) ||
        !validNodeId(result.to) ||
        result.term == 0 ||
        result.transferId == 0 ||
        result.chunkIndex >= MAX_SNAPSHOT_CHUNKS ||
        (result.complete && !result.success) ||
        (result.complete && result.lastIncludedIndex == 0) ||
        (!result.complete && result.lastIncludedIndex != 0)) {
        return false;
    }

    message = result;
    return true;
}
