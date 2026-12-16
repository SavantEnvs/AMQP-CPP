// Shared pieces of the AMQP-CPP fuzz harnesses: a no-I/O ConnectionHandler and helpers that feed
// broker bytes to AMQP::Connection::parse() the way an application's socket loop does.
#pragma once
#include <amqpcpp.h>
#include <cstddef>
#include <cstdint>
#include <sstream>
#include <string>

namespace fuzzamqp {

// A ConnectionHandler with no socket: the client's outgoing frames are dropped, everything the
// library reports is accepted. Nothing in it outlives one input.
class NullHandler : public AMQP::ConnectionHandler {
public:
    size_t sent = 0;
    bool ready = false;
    void onData(AMQP::Connection *, const char *, size_t size) override { sent += size; }
    void onError(AMQP::Connection *, const char *) override {}
    void onReady(AMQP::Connection *) override { ready = true; }
    void onProperties(AMQP::Connection *, const AMQP::Table &server, AMQP::Table &) override {
        // render the server-properties table the broker sent (Field::output for every field type)
        std::ostringstream os;
        os << server;
    }
};

// The application read loop: hand the buffered bytes to parse() until it consumes nothing more
// (incomplete frame or a failed connection).
inline void feed(AMQP::Connection &connection, const uint8_t *data, size_t size) {
    size_t offset = 0;
    while (offset < size) {
        uint64_t used = connection.parse(reinterpret_cast<const char *>(data) + offset, size - offset);
        if (used == 0) break;
        offset += used;
    }
}

// Touch everything a consumer reads from a delivered message.
inline void touch(const AMQP::Message &message) {
    std::ostringstream os;
    os << message.headers() << message.exchange() << message.routingkey() << message.contentType()
       << message.correlationID() << message.messageID() << message.expiration();
    volatile uint64_t sum = 0;
    const char *body = message.body();
    for (uint64_t i = 0; body && i < message.bodySize(); ++i) sum += (uint8_t)body[i];
}

// connection.start, connection.tune, connection.open-ok, channel.open-ok (channel 1): the replies a
// broker sends to bring a fresh Connection plus one Channel to the ready state.
static const uint8_t kHandshake[] = {
    0x01,0x00,0x00,0x00,0x00,0x00,0x1c,0x00,0x0a,0x00,0x0a,0x00,0x09,0x00,0x00,0x00,0x00,0x00,0x00,
    0x00,0x05,'P','L','A','I','N',0x00,0x00,0x00,0x05,'e','n','_','U','S',0xce,
    0x01,0x00,0x00,0x00,0x00,0x00,0x0c,0x00,0x0a,0x00,0x1e,0x00,0x00,0x00,0x00,0x10,0x00,0x00,0x00,0xce,
    0x01,0x00,0x00,0x00,0x00,0x00,0x05,0x00,0x0a,0x00,0x29,0x00,0xce,
    0x01,0x00,0x01,0x00,0x00,0x00,0x08,0x00,0x14,0x00,0x0b,0x00,0x00,0x00,0x00,0xce,
};

} // namespace fuzzamqp
