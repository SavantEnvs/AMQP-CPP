// Fuzz target: the amqp:// / amqps:// URL parser AMQP::Address(const char *, size_t) (login,
// host, port, vhost, ?options), plus formatting and re-parsing the result.
// The input is copied to an exact-size heap buffer: the constructor takes (data, size), so it may
// not read past size bytes.
#include <amqpcpp.h>
#include <cstring>
#include <memory>
#include <sstream>
#include <stdexcept>

extern "C" int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    std::unique_ptr<char[]> copy(new char[size ? size : 1]);
    if (size) memcpy(copy.get(), data, size);
    try {
        AMQP::Address address(copy.get(), size);
        std::string text(address);
        std::ostringstream os;
        os << address << address.login().user() << address.hostname() << address.port() << address.vhost();
        os << address.option("heartbeat", 0) << (address.option("x") ? 1 : 0);
        AMQP::Address again(text);
        (void)(again == address);
        (void)(again < address);
    } catch (const std::runtime_error &) {
    }
    return 0;
}
