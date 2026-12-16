// Fuzz target: broker frames after a completed handshake, on a channel wrapped in publisher confirms
// with AMQP::Reliable<AMQP::Throttle>. The fuzz input is the stream of frames the broker sends next
// (confirm.select-ok, basic.ack / basic.nack with any delivery tag and "multiple" flag, returns,
// deliveries, channel.close, ...). The ack/nack/lost callbacks publish more messages, the re-entrant
// use that include/amqpcpp/reliable.h has to survive.
#include "amqp_fuzz_common.h"

extern "C" int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    fuzzamqp::NullHandler handler;
    AMQP::Connection connection(&handler, AMQP::Login("guest", "guest"), "/");
    AMQP::Channel channel(&connection);
    channel.onError([](const char *) {});
    channel.consume("q").onReceived([](const AMQP::Message &m, uint64_t, bool) { fuzzamqp::touch(m); });

    // bring connection and channel to the ready state with fixed broker replies
    fuzzamqp::feed(connection, fuzzamqp::kHandshake, sizeof(fuzzamqp::kHandshake));

    AMQP::Reliable<AMQP::Throttle> reliable(channel, 4);
    reliable.onError([](const char *) {});
    int budget = 64;  // bounded re-publishing from inside callbacks, reset per input
    std::function<void(int)> publish = [&](int n) {
        for (int i = 0; i < n && budget > 0; ++i, --budget) {
            reliable.publish("ex", "rk", "message")
                .onAck([&]() { publish(2); })
                .onNack([&]() { publish(1); })
                .onLost([&]() { publish(1); })
                .onError([](const char *) {});
        }
    };
    publish(8);
    reliable.flush(2);

    fuzzamqp::feed(connection, data, size);
    reliable.unacknowledged();
    return 0;
}
