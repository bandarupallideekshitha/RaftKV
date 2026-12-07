

#include "network/message_serializer.h"

#include <cstdint>
#include <type_traits>

namespace {

constexpr std::uint32_t MESSAGE_MAGIC = 0x524B564D;
constexpr std::uint8_t MESSAGE_VERSION = 3;

constexpr std::uint32_t REQUEST_VOTE = 1;
constexpr std::uint32_t REQUEST_VOTE_RESPONSE = 2;
constexpr std::uint32_t APPEND_ENTRIES = 3;
constexpr std::uint32_t APPEND_ENTRIES_RESPONSE = 4;

constexpr std::uint32_t MAX_ENTRIES = 100000;
constexpr std::uint32_t MAX_STRING_SIZE = 1024 * 1024;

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
