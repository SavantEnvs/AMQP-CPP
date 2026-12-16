// Fuzz target: the broker byte stream into AMQP::Connection::parse() from the first byte, i.e. the
// connection.start/tune/open handshake, every frame type and method class, field tables
// (Field::decode), and the channel-level receivers (consume, get, queue/exchange declare, confirms,
// returns, flow, close). The input is exactly the bytes a broker would send.
#include "amqp_fuzz_common.h"

extern "C" int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    fuzzamqp::NullHandler handler;
    AMQP::Connection connection(&handler, AMQP::Login("guest", "guest"), "/");
    AMQP::Channel channel(&connection);

    channel.onError([](const char *) {});
    channel.onReady([]() {});
    channel.declareExchange("ex", AMQP::topic).onError([](const char *) {});
    channel.declareQueue("q").onSuccess([](const std::string &, uint32_t, uint32_t) {});
    channel.bindQueue("ex", "q", "rk");
    channel.setQos(10);
    channel.consume("q")
        .onReceived([&channel](const AMQP::Message &m, uint64_t tag, bool) {
            fuzzamqp::touch(m);
            channel.ack(tag);
        })
        .onCancelled([](const std::string &) {});
    channel.get("q")
        .onReceived([](const AMQP::Message &m, uint64_t, bool) { fuzzamqp::touch(m); })
        .onEmpty([]() {});
    channel.recall().onReceived([](const AMQP::Message &m, int16_t, const std::string &) { fuzzamqp::touch(m); });
    channel.confirmSelect().onAck([](uint64_t, bool) {}).onNack([](uint64_t, bool, bool) {});
    channel.publish("ex", "rk", "hello");
    channel.removeQueue("q").onSuccess([](uint32_t) {});

    fuzzamqp::feed(connection, data, size);
    return 0;
}
