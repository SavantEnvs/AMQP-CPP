// Fuzz target: the AMQP field-table decoder (AMQP::Table(InBuffer&) -> Field::decode for every
// type tag, nested tables and arrays), then rendering, copying and re-encoding the decoded table.
// Input: an encoded table as it appears inside a frame (uint32 length + name/type/value records).
#include <amqpcpp.h>
#include <cstdlib>
#include <sstream>
#include <string>

namespace {
// OutBuffer that collects the encoding in memory.
class StringOut : public AMQP::OutBuffer {
public:
    std::string bytes;
protected:
    void append(const void *data, size_t size) override { bytes.append(static_cast<const char *>(data), size); }
};
}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    AMQP::ByteBuffer buffer(reinterpret_cast<const char *>(data), size);
    AMQP::InBuffer in(buffer);
    try {
        AMQP::Table table(in);
        std::ostringstream os;
        os << table;
        for (const auto &key : table.keys()) os << table.get(key);
        AMQP::Table copy(table);
        StringOut out;
        copy.fill(out);
        // frames are allocated with Field::size() bytes before fill() writes into them: a size that
        // disagrees with what fill() writes is a buffer overflow in the frame encoder
        if (out.bytes.size() != copy.size()) abort();
    } catch (const AMQP::ProtocolException &) {
    }
    return 0;
}
