#include "client/client_serializer.h"

#include <cstdint>
#include <limits>
#include <string>
#include <utility>

namespace {

constexpr std::uint32_t MAGIC = 0x524B5643;
constexpr std::uint8_t VERSION = 2;
constexpr std::uint8_t REQUEST_TYPE = 1;
constexpr std::uint8_t RESPONSE_TYPE = 2;
constexpr std::uint32_t MAX_STRING_SIZE = 1024 * 1024;

class Writer {
public:
    std::vector<char> data;

    void writeU8(std::uint8_t value) {
        data.push_back(static_cast<char>(value));
    }

    void writeU16(std::uint16_t value) {
        writeU8(static_cast<std::uint8_t>(value));
        writeU8(static_cast<std::uint8_t>(value >> 8));
    }

    void writeU32(std::uint32_t value) {
        for (int i = 0; i < 4; ++i) {
            writeU8(static_cast<std::uint8_t>(value >> (i * 8)));
        }
    }

    void writeU64(std::uint64_t value) {
        for (int i = 0; i < 8; ++i) {
            writeU8(static_cast<std::uint8_t>(value >> (i * 8)));
        }
    }

    void writeString(const std::string& value) {
        writeU32(static_cast<std::uint32_t>(value.size()));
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

    bool readU8(std::uint8_t& value) {
        if (position >= data.size()) {
            return false;
        }

        value = static_cast<std::uint8_t>(
            static_cast<unsigned char>(data[position++])
        );
        return true;
    }

    bool readU16(std::uint16_t& value) {
        std::uint8_t a, b;

        if (!readU8(a) || !readU8(b)) {
            return false;
        }

        value = static_cast<std::uint16_t>(
            a | (static_cast<std::uint16_t>(b) << 8)
        );
        return true;
    }

    bool readU32(std::uint32_t& value) {
        value = 0;

        for (int i = 0; i < 4; ++i) {
            std::uint8_t byte;

            if (!readU8(byte)) {
                return false;
            }

            value |= static_cast<std::uint32_t>(byte) << (i * 8);
        }

        return true;
    }

    bool readU64(std::uint64_t& value) {
        value = 0;

        for (int i = 0; i < 8; ++i) {
            std::uint8_t byte;

            if (!readU8(byte)) {
                return false;
            }

            value |= static_cast<std::uint64_t>(byte) << (i * 8);
        }

        return true;
    }

    bool readString(std::string& value) {
        std::uint32_t length = 0;

        if (!readU32(length) || length > MAX_STRING_SIZE) {
            return false;
        }

        if (length > data.size() - position) {
            return false;
        }

        value.assign(
            data.data() + position,
            static_cast<std::size_t>(length)
        );

        position += length;
        return true;
    }

    bool finished() const {
        return position == data.size();
    }
};

bool validOperation(ClientOperation operation) {
    return operation == ClientOperation::PUT ||
           operation == ClientOperation::GET ||
           operation == ClientOperation::REMOVE;
}

bool validStatus(ClientStatus status) {
    return status >= ClientStatus::SUCCESS &&
           status <= ClientStatus::TIMEOUT;
}

void writeHeader(Writer& writer, std::uint8_t type) {
    writer.writeU32(MAGIC);
    writer.writeU8(VERSION);
    writer.writeU8(type);
}

bool readHeader(
    Reader& reader,
    std::uint8_t expectedType
) {
    std::uint32_t magic = 0;
    std::uint8_t version = 0;
    std::uint8_t type = 0;

    return reader.readU32(magic) &&
           reader.readU8(version) &&
           reader.readU8(type) &&
           magic == MAGIC &&
           version == VERSION &&
           type == expectedType;
}

} // namespace

bool ClientMessageSerializer::serializeRequest(
    const ClientRequest& request,
    std::vector<char>& output
) {
    output.clear();

    if (request.requestId == 0 ||
        !validOperation(request.operation) ||
        request.key.empty() ||
        request.key.size() > MAX_STRING_SIZE ||
        request.value.size() > MAX_STRING_SIZE ||
        request.clientId.empty() ||
        request.clientId.size() > MAX_STRING_SIZE) {
        return false;
    }

    if (request.operation != ClientOperation::PUT &&
        !request.value.empty()) {
        return false;
    }

    Writer writer;
    writeHeader(writer, REQUEST_TYPE);

    writer.writeU64(request.requestId);
    writer.writeU8(static_cast<std::uint8_t>(request.operation));
    writer.writeString(request.key);
    writer.writeString(request.value);
    writer.writeString(request.clientId);

    output = std::move(writer.data);
    return true;
}

bool ClientMessageSerializer::deserializeRequest(
    const std::vector<char>& input,
    ClientRequest& request
) {
    Reader reader(input);
    ClientRequest temporary;

    std::uint8_t operation = 0;

    if (!readHeader(reader, REQUEST_TYPE) ||
        !reader.readU64(temporary.requestId) ||
        !reader.readU8(operation)) {
        return false;
    }

    temporary.operation = static_cast<ClientOperation>(operation);

    if (!reader.readString(temporary.key) ||
        !reader.readString(temporary.value) ||
        !reader.readString(temporary.clientId) ||

        !reader.finished()) {
        return false;
    }

    if (temporary.requestId == 0 ||
        !validOperation(temporary.operation) ||
        temporary.key.empty() ||
        temporary.clientId.empty()) {
        return false;
    }

    if (temporary.operation != ClientOperation::PUT &&
        !temporary.value.empty()) {
        return false;
    }

    request = std::move(temporary);
    return true;
}

bool ClientMessageSerializer::serializeResponse(
    const ClientResponse& response,
    std::vector<char>& output
) {
    output.clear();

    if (response.requestId == 0 ||
        !validStatus(response.status) ||
        response.leaderId < -1 ||
        response.leaderHost.size() > MAX_STRING_SIZE ||
        response.value.size() > MAX_STRING_SIZE ||
        response.message.size() > MAX_STRING_SIZE) {
        return false;
    }

    Writer writer;
    writeHeader(writer, RESPONSE_TYPE);

    writer.writeU64(response.requestId);
    writer.writeU8(static_cast<std::uint8_t>(response.status));
    writer.writeU32(static_cast<std::uint32_t>(
        static_cast<std::int32_t>(response.leaderId)
    ));
    writer.writeU16(response.leaderPort);
    writer.writeString(response.leaderHost);
    writer.writeString(response.value);
    writer.writeString(response.message);

    output = std::move(writer.data);
    return true;
}

bool ClientMessageSerializer::deserializeResponse(
    const std::vector<char>& input,
    ClientResponse& response
) {
    Reader reader(input);
    ClientResponse temporary;

    std::uint8_t status = 0;
    std::uint32_t leaderId = 0;

    if (!readHeader(reader, RESPONSE_TYPE) ||
        !reader.readU64(temporary.requestId) ||
        !reader.readU8(status) ||
        !reader.readU32(leaderId) ||
        !reader.readU16(temporary.leaderPort)) {
        return false;
    }

    temporary.status = static_cast<ClientStatus>(status);
    temporary.leaderId = static_cast<std::int32_t>(leaderId);

    if (!reader.readString(temporary.leaderHost) ||
        !reader.readString(temporary.value) ||

        !reader.readString(temporary.message) ||
        !reader.finished()) {
        return false;
    }

    if (temporary.requestId == 0 ||
        !validStatus(temporary.status) ||
        temporary.leaderId < -1) {
        return false;
    }

    response = std::move(temporary);
    return true;
}
