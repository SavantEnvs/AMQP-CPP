// Known-answer functional test for AMQP-CPP (upstream ships no runnable test suite).
// Prints one "name: value" line per check; mayhem/test.sh compares the output line by line with
// mayhem/selftest/expected.txt. Covers the URL parser, field-table encode/decode, and a scripted
// broker conversation through Connection::parse (handshake, delivery, publisher confirms).
#include <amqpcpp.h>
#include <cstdio>
#include <functional>
#include <iostream>
#include <sstream>
#include <string>

namespace {

class StringOut : public AMQP::OutBuffer {
public:
    std::string bytes;
protected:
    void append(const void *data, size_t size) override { bytes.append(static_cast<const char *>(data), size); }
};

std::string hex(const std::string &s) {
    static const char *digits = "0123456789abcdef";
    std::string out;
    for (unsigned char c : s) { out.push_back(digits[c >> 4]); out.push_back(digits[c & 15]); }
    return out;
}

class Handler : public AMQP::ConnectionHandler {
public:
    std::string sent;
    std::string errors;
    bool ready = false;
    std::string product;
    void onData(AMQP::Connection *, const char *buffer, size_t size) override { sent.append(buffer, size); }
    void onError(AMQP::Connection *, const char *message) override { errors += message; }
    void onReady(AMQP::Connection *) override { ready = true; }
    void onProperties(AMQP::Connection *, const AMQP::Table &server, AMQP::Table &) override {
        product = server.get("product").operator const std::string &();
    }
};

// broker frame builders (AMQP 0-9-1 wire format)
std::string u8(unsigned v) { return std::string(1, (char)v); }
std::string u16(unsigned v) { return u8(v >> 8) + u8(v & 255); }
std::string u32(unsigned long v) { return u16(v >> 16) + u16(v & 65535); }
std::string u64(unsigned long long v) { return u32(v >> 32) + u32(v & 0xffffffffULL); }
std::string sstr(const std::string &s) { return u8(s.size()) + s; }
std::string lstr(const std::string &s) { return u32(s.size()) + s; }
std::string frame(unsigned type, unsigned ch, const std::string &payload) { return u8(type) + u16(ch) + u32(payload.size()) + payload + "\xce"; }
std::string method(unsigned ch, unsigned cls, unsigned m, const std::string &args = "") { return frame(1, ch, u16(cls) + u16(m) + args); }

void feed(AMQP::Connection &c, const std::string &bytes) {
    size_t off = 0;
    while (off < bytes.size()) {
        uint64_t n = c.parse(bytes.data() + off, bytes.size() - off);
        if (n == 0) break;
        off += n;
    }
}

void line(const std::string &name, const std::string &value) { std::cout << name << ": " << value << "\n"; }

void testAddress() {
    AMQP::Address a("amqps://user:secret@Broker.example:5671/vhost?heartbeat=30&x=y");
    line("address.secure", a.secure() ? "yes" : "no");
    line("address.user", a.login().user());
    line("address.password", a.login().password());
    line("address.host", a.hostname());
    line("address.port", std::to_string(a.port()));
    line("address.vhost", a.vhost());
    line("address.option.heartbeat", std::to_string(a.option("heartbeat", 0)));
    line("address.option.X", a.option("X") ? a.option("X") : "(none)");
    line("address.string", std::string(a));
    AMQP::Address b("amqp://localhost");
    line("address.default.port", std::to_string(b.port()));
    line("address.default.vhost", b.vhost());
    line("address.default.user", b.login().user());
    line("address.equal", AMQP::Address("amqp://h:5672/") == AMQP::Address("amqp://H/") ? "yes" : "no");
    try { AMQP::Address bad("http://nope"); line("address.reject", "accepted"); }
    catch (const std::runtime_error &) { line("address.reject", "thrown"); }
}

void testTable() {
    AMQP::Table t;
    t.set("b", true).set("n", 42).set("s", "hi").set("neg", (int64_t)-5);
    AMQP::Table inner;
    inner.set("k", "v");
    t.set("inner", inner);
    StringOut out;
    t.fill(out);
    line("table.size", std::to_string(t.size()));
    line("table.encoded", hex(out.bytes));
    AMQP::ByteBuffer buffer(out.bytes.data(), out.bytes.size());
    AMQP::InBuffer in(buffer);
    AMQP::Table d(in);
    std::string keys;
    for (const auto &k : d.keys()) keys += k + ",";
    line("table.keys", keys);
    line("table.n", std::to_string((int64_t)d.get("n")));
    line("table.s", d.get("s").operator const std::string &());
    line("table.neg", std::to_string((int64_t)d.get("neg")));
    line("table.inner.k", d.get("inner").operator const AMQP::Table &().get("k").operator const std::string &());
    std::ostringstream os;
    os << d.get("b");
    line("table.b", os.str());
    // 'x' (byte array) decodes like a long string
    std::string xt = u32(1 + 1 + 1 + 4 + 3) + sstr("x") + "x" + lstr("abc");
    AMQP::ByteBuffer xb(xt.data(), xt.size());
    AMQP::InBuffer xin(xb);
    AMQP::Table xd(xin);
    line("table.x", xd.get("x").operator const std::string &());
    std::string shortbuf = u32(100) + sstr("k");
    AMQP::ByteBuffer sb(shortbuf.data(), shortbuf.size());
    AMQP::InBuffer sin(sb);
    try { AMQP::Table bad(sin); line("table.truncated", "accepted"); }
    catch (const AMQP::ProtocolException &) { line("table.truncated", "thrown"); }
}

void testConnection() {
    Handler h;
    AMQP::Connection c(&h, AMQP::Login("guest", "guest"), "/");
    line("conn.protocol_header", hex(h.sent.substr(0, 8)));
    AMQP::Channel ch(&c);
    std::string got;
    std::string queue;
    ch.declareQueue("q").onSuccess([&](const std::string &name, uint32_t msgs, uint32_t cons) {
        queue = name + "/" + std::to_string(msgs) + "/" + std::to_string(cons);
    });
    ch.consume("q").onReceived([&](const AMQP::Message &m, uint64_t tag, bool redelivered) {
        got += std::string(m.body(), m.bodySize()) + "|" + m.contentType() + "|" + m.exchange() + "|" + m.routingkey() + "|" +
               std::to_string(tag) + "|" + (redelivered ? "r" : "-") + "|" + m.headers().get("h").operator const std::string &() + ";";
    });
    std::string start = method(0, 10, 10, u8(0) + u8(9) + u32(1 + 7 + 1 + 4 + 8) + sstr("product") + "S" + lstr("RabbitMQ") + lstr("PLAIN") + lstr("en_US"));
    std::string tune = method(0, 10, 30, u16(0) + u32(4096) + u16(0));
    std::string openok = method(0, 10, 41, sstr(""));
    std::string chok = method(1, 20, 11, lstr(""));
    feed(c, start + tune + openok + chok);
    line("conn.ready", h.ready ? "yes" : "no");
    line("conn.product", h.product);
    line("conn.maxframe", std::to_string(c.maxFrame()));
    std::string headers = u32(1 + 1 + 1 + 1 + 3) + sstr("h") + "s" + sstr("hdr");
    std::string props = u8(0xa0) + u8(0) + sstr("text/plain") + headers;
    std::string deliver = method(1, 50, 11, sstr("q") + u32(3) + u32(1)) +
        method(1, 60, 21, sstr("ctag")) +
        method(1, 60, 60, sstr("ctag") + u64(7) + u8(1) + sstr("ex") + sstr("rk")) +
        frame(2, 1, u16(60) + u16(0) + u64(11) + props) + frame(3, 1, "hello ") + frame(3, 1, "world");
    feed(c, deliver);
    line("conn.queue", queue);
    line("conn.delivered", got);

    // publisher confirms through Reliable<>: ack 1, nack 2, multiple-ack up to 4
    AMQP::Reliable<> reliable(ch);
    std::string results;
    for (int i = 1; i <= 4; ++i) {
        reliable.publish("ex", "rk", "m")
            .onAck([&results, i]() { results += "a" + std::to_string(i); })
            .onNack([&results, i]() { results += "n" + std::to_string(i); });
    }
    line("conn.unacked.before", std::to_string(reliable.unacknowledged()));
    feed(c, method(1, 85, 11) + method(1, 60, 80, u64(1) + u8(0)) + method(1, 60, 120, u64(2) + u8(0)) + method(1, 60, 80, u64(4) + u8(1)));
    line("conn.confirms", results);
    line("conn.unacked.after", std::to_string(reliable.unacknowledged()));
    std::string err;
    ch.onError([&err](const char *m) { err = m; });
    feed(c, method(1, 20, 40, u16(404) + sstr("NOT_FOUND") + u16(50) + u16(10)));
    line("conn.channel_error", err);
    line("conn.errors", h.errors.empty() ? "(none)" : h.errors);
}

}  // namespace

int main() {
    testAddress();
    testTable();
    testConnection();
    return 0;
}
