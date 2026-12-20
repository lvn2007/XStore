#include "include/XStore/XStore_FrozenColumns.h"

#include "include/XStore/XStore_Tunables.h"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>
#include <vector>

namespace xstore::frozen::columns {
namespace {

__extension__ typedef unsigned __int128 Uint128;

constexpr double POWERS_OF_TEN[] = {1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14};
constexpr unsigned MAX_EXPONENT = 14;
constexpr size_t MAX_DICTIONARY = 4096;
constexpr unsigned MAX_DICTIONARY_BITS = 12;

constexpr uint64_t Mask(unsigned bits) { return bits >= 64 ? ~uint64_t{0} : (uint64_t{1} << bits) - 1; }
constexpr size_t PackedBytes(size_t count, unsigned bits) { return (count * bits + 7) / 8; }
// A two's-complement difference as an unsigned number that is small when the difference is small, either way.
constexpr uint64_t Zigzag(uint64_t difference) { return (difference << 1) ^ (0 - (difference >> 63)); }
constexpr uint64_t Unzigzag(uint64_t packed) { return (packed >> 1) ^ (0 - (packed & 1)); }

template <class T>
void Put(std::string &out, T value) { out.append(reinterpret_cast<const char *>(&value), sizeof value); }
void PutValue(std::string &out, uint64_t value, unsigned width) { out.append(reinterpret_cast<const char *>(&value), width); }   // little-endian
template <class T>
T Take(const char *data) {
    T value;
    std::memcpy(&value, data, sizeof value);
    return value;
}
uint64_t TakeValue(const char *data, unsigned width) {
    uint64_t value = 0;
    std::memcpy(&value, data, width);
    return value;
}

void PutVar(std::string &out, uint64_t value) {
    while (value >= 0x80) { out.push_back(static_cast<char>((value & 0x7f) | 0x80)); value >>= 7; }
    out.push_back(static_cast<char>(value));
}
bool GetVar(std::string_view data, size_t &pos, uint64_t &value) {
    value = 0;
    for (unsigned shift = 0; shift < 70; shift += 7) {
        if (pos >= data.size()) return false;
        const uint8_t byte = static_cast<uint8_t>(data[pos++]);
        value |= static_cast<uint64_t>(byte & 0x7f) << shift;
        if ((byte & 0x80) == 0) return true;
    }
    return false;
}

// ---- Huffman-coded residuals: class = bit_length(residual) (0..64), code over the classes (length <= HUFF_MAX), then class-1 raw low bits.
constexpr unsigned HUFF_MAX = 9;
constexpr unsigned HUFF_CLASSES = 65;

// Code lengths for counts (zero = unused), limited to HUFF_MAX. False: fewer than 2 used classes.
bool HuffmanLengths(const uint64_t *counts, size_t k, uint8_t *lens) {
    std::vector<uint64_t> c(counts, counts + k);
    size_t used = 0;
    for (const uint64_t x : c) used += x != 0;
    if (used < 2) return false;
    for (int attempt = 0; attempt < 12; ++attempt) {
        struct Node { uint64_t weight; int left, right; };
        std::vector<Node> nodes;
        std::vector<int> heap;
        const auto greater = [&nodes](int a, int b) { return nodes[a].weight > nodes[b].weight || (nodes[a].weight == nodes[b].weight && a > b); };
        for (size_t i = 0; i < k; ++i) {
            nodes.push_back({c[i], -1, -1});
            if (c[i] != 0) heap.push_back(static_cast<int>(i));
        }
        std::make_heap(heap.begin(), heap.end(), greater);
        while (heap.size() > 1) {
            std::pop_heap(heap.begin(), heap.end(), greater);
            const int a = heap.back();
            heap.pop_back();
            std::pop_heap(heap.begin(), heap.end(), greater);
            const int b = heap.back();
            heap.pop_back();
            nodes.push_back({nodes[a].weight + nodes[b].weight, a, b});
            heap.push_back(static_cast<int>(nodes.size()) - 1);
            std::push_heap(heap.begin(), heap.end(), greater);
        }
        std::fill(lens, lens + k, uint8_t{0});
        unsigned deepest = 0;
        std::vector<std::pair<int, unsigned>> stack{{heap[0], 0}};
        while (!stack.empty()) {
            const auto [n, d] = stack.back();
            stack.pop_back();
            if (nodes[n].left < 0) {
                lens[n] = static_cast<uint8_t>(d);
                deepest = std::max(deepest, d);
            } else {
                stack.push_back({nodes[n].left, d + 1});
                stack.push_back({nodes[n].right, d + 1});
            }
        }
        if (deepest <= HUFF_MAX) return true;
        for (uint64_t &x : c) {
            if (x != 0) x = (x + 1) / 2;   // flatten the distribution and try again
        }
    }
    return false;
}

// Canonical codes, bit-reversed for an LSB-first stream. False: the lengths over-subscribe the code space.
bool HuffmanCodes(const uint8_t *lens, size_t k, uint16_t *codes) {
    unsigned per_length[HUFF_MAX + 2] = {};
    for (size_t i = 0; i < k; ++i) {
        if (lens[i] > HUFF_MAX) return false;
        ++per_length[lens[i]];
    }
    per_length[0] = 0;
    unsigned next[HUFF_MAX + 2] = {};
    unsigned code = 0;
    for (unsigned l = 1; l <= HUFF_MAX; ++l) {
        code = (code + per_length[l - 1]) << 1;
        next[l] = code;
        if (per_length[l] != 0 && code + per_length[l] > (1u << l)) return false;
    }
    for (size_t i = 0; i < k; ++i) {
        if (lens[i] == 0) continue;
        const unsigned c = next[lens[i]]++;
        unsigned rev = 0;
        for (unsigned b = 0; b < lens[i]; ++b) rev |= ((c >> b) & 1u) << (lens[i] - 1 - b);
        codes[i] = static_cast<uint16_t>(rev);
    }
    return true;
}

struct BitWriter {
    std::string &out;
    uint64_t acc = 0;
    unsigned have = 0;
    void Put(uint64_t value, unsigned bits) {   // bits <= 32
        acc |= value << have;
        have += bits;
        while (have >= 8) {
            out.push_back(static_cast<char>(acc & 0xff));
            acc >>= 8;
            have -= 8;
        }
    }
    void Flush() {
        if (have != 0) out.push_back(static_cast<char>(acc & 0xff));
        acc = 0;
        have = 0;
    }
};

// Appends [u8 classes][nibble code lengths][bitstream] for the residuals. False: not codable (one class only, or the code does not fit).
bool AppendHuffman(std::span<const uint64_t> residuals, std::string &out) {
    uint64_t counts[HUFF_CLASSES] = {};
    unsigned top = 0;
    for (const uint64_t r : residuals) {
        const unsigned c = static_cast<unsigned>(std::bit_width(r));
        ++counts[c];
        top = std::max(top, c);
    }
    const size_t k = top + 1;
    uint8_t lens[HUFF_CLASSES] = {};
    uint16_t codes[HUFF_CLASSES] = {};
    if (!HuffmanLengths(counts, k, lens) || !HuffmanCodes(lens, k, codes)) return false;
    out.push_back(static_cast<char>(k));
    for (size_t i = 0; i < k; i += 2) out.push_back(static_cast<char>(lens[i] | ((i + 1 < k ? lens[i + 1] : 0) << 4)));
    BitWriter w{out};
    for (const uint64_t r : residuals) {
        const unsigned c = static_cast<unsigned>(std::bit_width(r));
        w.Put(codes[c], lens[c]);
        if (c >= 2) {
            const unsigned raw = c - 1;   // the bits below the leading one
            const uint64_t low = r & ((uint64_t{1} << raw) - 1);
            if (raw > 32) {
                w.Put(low & 0xffffffffu, 32);
                w.Put(low >> 32, raw - 32);
            } else {
                w.Put(low, raw);
            }
        }
    }
    w.Flush();
    return true;
}

// Calls sink(i, residual) for the first `limit` of count residuals of a stream AppendHuffman wrote; false if the bytes are not one. With limit == count
// they must also be exactly its length; a shorter read stops early and leaves the rest of the stream to the image's CRC.
template <class Sink>
bool UnpackHuffman(const char *data, size_t size, size_t count, size_t limit, Sink sink) {
    if (size < 2) return false;
    const size_t k = static_cast<uint8_t>(data[0]);
    if (k == 0 || k > HUFF_CLASSES || size < 1 + (k + 1) / 2) return false;
    uint8_t lens[HUFF_CLASSES] = {};
    unsigned kraft = 0;   // the code space the lengths use, in units of 2^-HUFF_MAX
    for (size_t i = 0; i < k; ++i) {
        lens[i] = (static_cast<uint8_t>(data[1 + i / 2]) >> (4 * (i & 1))) & 15u;
        if (lens[i] > HUFF_MAX) return false;
        if (lens[i] != 0) kraft += 1u << (HUFF_MAX - lens[i]);
    }
    uint16_t codes[HUFF_CLASSES] = {};
    if (kraft > (1u << HUFF_MAX) || !HuffmanCodes(lens, k, codes)) return false;
    // entry: code length (4 bits), raw bit count (6), 1 if the class is not 0 (1); 0 is an unused code
    uint32_t table[1u << HUFF_MAX];
    if (kraft != (1u << HUFF_MAX)) std::memset(table, 0, sizeof table);   // an incomplete code leaves holes; a complete one fills every slot
    for (size_t i = 0; i < k; ++i) {
        if (lens[i] == 0) continue;
        const uint32_t entry = lens[i] | (static_cast<uint32_t>(i == 0 ? 0 : i - 1) << 4) | (i == 0 ? 0u : 1u << 10);
        for (unsigned idx = codes[i]; idx < (1u << HUFF_MAX); idx += 1u << lens[i]) table[idx] = entry;
    }
    const uint8_t *start = reinterpret_cast<const uint8_t *>(data) + 1 + (k + 1) / 2;
    const uint8_t *p = start;
    const uint8_t *end = reinterpret_cast<const uint8_t *>(data) + size;
    const uint64_t real_bits = static_cast<uint64_t>(end - start) * 8;
    uint64_t acc = 0, phantom = 0;   // phantom: zero bytes fed past the end, caught by the final length check
    unsigned have = 0;
    const auto refill = [&] {
        if (end - p >= 8) {   // bits above `have` are the next bytes' own, so the partial byte is merged again unchanged
            uint64_t w;
            std::memcpy(&w, p, sizeof w);
            acc |= w << have;
            p += (63 - have) >> 3;
            have |= 56;
            return;
        }
        while (have <= 56) {
            if (p < end) acc |= static_cast<uint64_t>(*p++) << have; else ++phantom;
            have += 8;
        }
    };
    for (size_t i = 0; i < limit; ++i) {
        refill();   // at least 56 bits
        const uint32_t entry = table[acc & ((1u << HUFF_MAX) - 1)];
        if (entry == 0) [[unlikely]] return false;
        const unsigned len = entry & 15u, raw = (entry >> 4) & 63u, lead = (entry >> 10) & 1u;
        acc >>= len;
        have -= len;   // at least 47 bits left
        uint64_t low;
        if (raw <= have) [[likely]] {   // always for a residual of up to 47 bits
            low = acc & ((uint64_t{1} << raw) - 1);
            acc >>= raw;
            have -= raw;
        } else {   // a residual of more than 47 bits: take what is there, refill, take the rest
            const unsigned first = have;
            low = acc & ((uint64_t{1} << first) - 1);
            acc = 0;
            have = 0;
            refill();
            const unsigned rest = raw - first;
            low |= (acc & ((uint64_t{1} << rest) - 1)) << first;
            acc >>= rest;
            have -= rest;
        }
        sink(i, (static_cast<uint64_t>(lead) << raw) | low);
    }
    if (limit != count) return true;
    const uint64_t consumed = static_cast<uint64_t>(p - start) * 8 + phantom * 8 - have;
    return consumed <= real_bits && real_bits - consumed < 8;
}

void AppendPacked(std::string &out, std::span<const uint64_t> values, unsigned bits) {
    const size_t at = out.size();
    out.resize(at + PackedBytes(values.size(), bits), '\0');
    if (bits == 0) return;
    for (size_t i = 0; i < values.size(); ++i) {
        const size_t bit = i * bits;
        const unsigned shift = static_cast<unsigned>(bit & 7);
        const Uint128 word = static_cast<Uint128>(values[i] & Mask(bits)) << shift;
        const size_t touched = (shift + bits + 7) / 8;
        char *byte = out.data() + at + (bit >> 3);
        for (size_t k = 0; k < touched; ++k) byte[k] = static_cast<char>(static_cast<uint8_t>(byte[k]) | static_cast<uint8_t>(word >> (8 * k)));
    }
}

// Calls sink(i, value) in order for the `count` values packed at data (exactly PackedBytes(count, bits) bytes); never reads past them. Values of up
// to 56 bits, with the 7-bit shift, fit one 64-bit load; wider ones and the last few take the bounded 128-bit path. sink is taken by value, so that
// the state it carries stays in registers although it writes through char pointers.
template <class Sink>
void Unpack(const char *data, size_t count, size_t limit, unsigned bits, Sink sink) {
    const size_t size = PackedBytes(count, bits);
    size_t i = 0;
    if (bits != 0 && bits <= 56 && size >= sizeof(uint64_t)) {
        const size_t fast = std::min(limit, ((size - sizeof(uint64_t)) * 8) / bits + 1);
        const uint64_t mask = Mask(bits);
        for (; i < fast; ++i) {
            const size_t bit = i * bits;
            uint64_t word;
            std::memcpy(&word, data + (bit >> 3), sizeof word);
            sink(i, (word >> (bit & 7)) & mask);
        }
    }
    for (; i < limit; ++i) {
        const size_t bit = i * bits, byte = bit >> 3;
        Uint128 word = 0;
        if (bits != 0) std::memcpy(&word, data + byte, std::min(sizeof word, size - byte));
        sink(i, static_cast<uint64_t>(word >> (bit & 7)) & Mask(bits));
    }
}

void EncodeRaw(std::span<const uint64_t> values, unsigned width, std::string &out) {
    out.resize(values.size() * width);
    for (size_t i = 0; i < values.size(); ++i) std::memcpy(out.data() + i * width, &values[i], width);
}

// The kept values of a run-length stream: [u8 sub-encoding][its data]; raw, integer or decimal only.
void EncodeKept(std::span<const uint64_t> kept, unsigned width, std::string &out);
bool EncodeRunLength(std::span<const uint64_t> values, unsigned width, std::string &out) {
    std::vector<uint16_t> ends;
    std::vector<uint64_t> kept;
    for (size_t i = 0; i < values.size(); ++i) {
        if (i != 0 && values[i] == values[i - 1]) continue;
        if (i != 0) ends.push_back(static_cast<uint16_t>(i));
        kept.push_back(values[i]);
        if (kept.size() * (2 + width) >= values.size() * width) return false;
    }
    ends.push_back(static_cast<uint16_t>(values.size()));
    out.clear();
    Put(out, static_cast<uint16_t>(kept.size()));
    uint16_t previous_end = 0;
    for (const uint16_t end : ends) {
        PutVar(out, static_cast<uint16_t>(end - previous_end));   // run lengths, not ends: mostly one byte
        previous_end = end;
    }
    std::string sub;
    EncodeKept(kept, width, sub);
    out += sub;
    return true;
}

bool EncodeDictionary(std::span<const uint64_t> values, unsigned width, std::string &out) {
    std::vector<uint64_t> entries(values.begin(), values.end());
    std::sort(entries.begin(), entries.end());
    entries.erase(std::unique(entries.begin(), entries.end()), entries.end());
    if (entries.size() > MAX_DICTIONARY || entries.size() * 2 > values.size()) return false;
    const unsigned bits = static_cast<unsigned>(std::bit_width(entries.size() - 1));
    std::vector<uint64_t> indices(values.size());
    for (size_t i = 0; i < values.size(); ++i) {
        indices[i] = static_cast<uint64_t>(std::lower_bound(entries.begin(), entries.end(), values[i]) - entries.begin());
    }
    out.clear();
    Put(out, static_cast<uint16_t>(entries.size()));
    Put(out, static_cast<uint8_t>(bits));
    for (const uint64_t entry : entries) PutValue(out, entry, width);
    AppendPacked(out, indices, bits);
    return true;
}

// Frame of reference (offsets from the smallest value) or differences between neighbors; returns the width in bits and the base.
unsigned Reduce(std::span<const uint64_t> values, bool delta, std::vector<uint64_t> &packed, uint64_t &base, bool &min_mode, uint64_t &dmin, bool allow_min = true) {
    packed.resize(values.size());
    uint64_t top = 0;
    min_mode = false;
    dmin = 0;
    if (delta) {
        base = values[0];
        packed[0] = 0;
        int64_t low = 0, high = 0;
        for (size_t i = 1; i < values.size(); ++i) {
            const int64_t d = static_cast<int64_t>(values[i] - values[i - 1]);
            if (i == 1 || d < low) low = d;
            if (i == 1 || d > high) high = d;
            packed[i] = Zigzag(static_cast<uint64_t>(d));
            top = std::max(top, packed[i]);
        }
        if (allow_min && values.size() > 1 && static_cast<uint64_t>(high) - static_cast<uint64_t>(low) < top / 2 + 1 &&
            std::bit_width(static_cast<uint64_t>(high) - static_cast<uint64_t>(low)) < std::bit_width(top)) {
            min_mode = true;
            dmin = static_cast<uint64_t>(low);
            top = 0;
            for (size_t i = 1; i < values.size(); ++i) {
                packed[i] = (values[i] - values[i - 1]) - dmin;
                top = std::max(top, packed[i]);
            }
        }
    } else {
        int64_t low = static_cast<int64_t>(values[0]);
        for (const uint64_t value : values) low = std::min(low, static_cast<int64_t>(value));
        base = static_cast<uint64_t>(low);
        for (size_t i = 0; i < values.size(); ++i) {
            packed[i] = values[i] - base;
            top = std::max(top, packed[i]);
        }
    }
    return static_cast<unsigned>(std::bit_width(top));
}

bool EncodeIntegerImpl(std::span<const uint64_t> values, bool delta, std::string &out, bool entropy, bool allow_min) {
    std::vector<uint64_t> packed;
    uint64_t base = 0, dmin = 0;
    bool min_mode = false;
    const unsigned bits = Reduce(values, delta, packed, base, min_mode, dmin, allow_min);
    out.clear();
    Put(out, static_cast<uint8_t>(bits | (min_mode ? 0x80u : 0u)));
    PutVar(out, Zigzag(min_mode ? base - dmin : base));   // element 0 also gets dmin added back by the decoder
    if (min_mode) PutVar(out, Zigzag(dmin));
    if (entropy) return AppendHuffman(packed, out);
    AppendPacked(out, packed, bits);
    return true;
}

bool EncodeInteger(std::span<const uint64_t> values, bool delta, std::string &out, bool entropy = false) {
    if (!EncodeIntegerImpl(values, delta, out, entropy, true)) {
        return entropy && delta && EncodeIntegerImpl(values, delta, out, entropy, false);   // the minimum step left one class: zigzag has two
    }
    if (entropy && delta && (static_cast<uint8_t>(out[0]) & 0x80u) != 0) {   // min-subtracted residuals suit one-sided steps, zigzag classes signed ones
        std::string alt;
        if (EncodeIntegerImpl(values, delta, alt, entropy, false) && alt.size() < out.size()) out.swap(alt);
    }
    return true;
}

// Whether the double with these bits is integer / scale exactly (NaN, infinities and -0.0 are not).
bool AsDecimal(uint64_t bits, double scale, int64_t &integer) {
    const double scaled = std::bit_cast<double>(bits) * scale;
    if (!(std::fabs(scaled) < 4.0e18)) return false;
    integer = std::llround(scaled);
    return std::bit_cast<uint64_t>(static_cast<double>(integer) / scale) == bits;
}

// The values as integers at one exponent, and the positions that have none. False: more than 1/8 have none.
bool ScaleAt(std::span<const uint64_t> values, unsigned exponent, std::vector<uint64_t> &integers, std::vector<uint16_t> &exceptions) {
    const double scale = POWERS_OF_TEN[exponent];
    int64_t previous = 0;
    for (const uint64_t value : values) {
        if (AsDecimal(value, scale, previous)) break;
    }
    integers.resize(values.size());
    exceptions.clear();
    for (size_t i = 0; i < values.size(); ++i) {   // an exception repeats its neighbor, so it costs no extra bits
        int64_t integer = 0;
        if (AsDecimal(values[i], scale, integer)) previous = integer; else exceptions.push_back(static_cast<uint16_t>(i));
        integers[i] = static_cast<uint64_t>(previous);
    }
    return exceptions.size() <= values.size() / 8;
}

// The decimal form of a stream at its best exponent. False: more than 1/8 of the values have none.
bool ScaleDecimals(std::span<const uint64_t> values, unsigned &exponent, std::vector<uint64_t> &integers, std::vector<uint16_t> &exceptions) {
    const size_t limit = values.size() / 8;
    size_t best = values.size() + 1;
    for (unsigned e = 0; e <= MAX_EXPONENT && best != 0; ++e) {
        size_t missed = 0;
        int64_t ignored = 0;
        for (size_t i = 0; i < values.size() && missed <= limit; ++i) missed += AsDecimal(values[i], POWERS_OF_TEN[e], ignored) ? 0u : 1u;
        if (missed < best) {
            best = missed;
            exponent = e;
        }
    }
    return best <= limit && ScaleAt(values, exponent, integers, exceptions);
}

bool EncodeDecimalImpl(std::span<const uint64_t> values, unsigned exponent, std::span<const uint64_t> integers, std::span<const uint16_t> exceptions,
                       bool delta, std::string &out, bool entropy, bool allow_min) {
    std::vector<uint64_t> packed;
    uint64_t base = 0, dmin = 0;
    bool min_mode = false;
    const unsigned bits = Reduce(integers, delta, packed, base, min_mode, dmin, allow_min);
    out.clear();
    Put(out, static_cast<uint8_t>(exponent));
    Put(out, static_cast<uint8_t>(bits | (min_mode ? 0x80u : 0u)));
    PutVar(out, exceptions.size());
    PutVar(out, Zigzag(min_mode ? base - dmin : base));   // element 0 also gets dmin added back by the decoder
    if (min_mode) PutVar(out, Zigzag(dmin));
    if (entropy) {
        if (!AppendHuffman(packed, out)) return false;
    } else {
        AppendPacked(out, packed, bits);
    }
    for (const uint16_t position : exceptions) Put(out, position);
    for (const uint16_t position : exceptions) Put(out, values[position]);
    return true;
}

bool EncodeDecimal(std::span<const uint64_t> values, unsigned exponent, std::span<const uint64_t> integers, std::span<const uint16_t> exceptions,
                   bool delta, std::string &out, bool entropy = false) {
    if (!EncodeDecimalImpl(values, exponent, integers, exceptions, delta, out, entropy, true)) {
        return entropy && delta && EncodeDecimalImpl(values, exponent, integers, exceptions, delta, out, entropy, false);
    }
    if (entropy && delta && (static_cast<uint8_t>(out[1]) & 0x80u) != 0) {
        std::string alt;
        if (EncodeDecimalImpl(values, exponent, integers, exceptions, delta, alt, entropy, false) && alt.size() < out.size()) out.swap(alt);
    }
    return true;
}

void EncodeKept(std::span<const uint64_t> kept, unsigned width, std::string &out) {
    std::string best, trial;
    best.push_back(static_cast<char>(Encoding::kRaw));
    for (const uint64_t v : kept) PutValue(best, v, width);
    const auto consider = [&](Encoding encoding) {
        if (trial.size() + 1 < best.size()) {
            best.assign(1, static_cast<char>(encoding));
            best += trial;
        }
    };
    if (kept.size() > 1) {
        EncodeInteger(kept, false, trial);
        consider(Encoding::kIntegerFor);
        EncodeInteger(kept, true, trial);
        consider(Encoding::kIntegerDelta);
        if (width == 8) {
            unsigned exponent = 0;
            std::vector<uint64_t> integers;
            std::vector<uint16_t> exceptions;
            if (ScaleDecimals(kept, exponent, integers, exceptions)) {
                EncodeDecimal(kept, exponent, integers, exceptions, false, trial);
                consider(Encoding::kDecimalFor);
                EncodeDecimal(kept, exponent, integers, exceptions, true, trial);
                consider(Encoding::kDecimalDelta);
            }
        }
    }
    out = best;
}

// Where decoded values go: a uint64 array, or the low Width bytes of each into cells `stride` apart.
struct ArrayStore {
    uint64_t *values;
    void operator()(size_t i, uint64_t value) const { values[i] = value; }
};
template <unsigned Width>
struct CellStore {
    char *first;
    size_t stride;
    void operator()(size_t i, uint64_t value) const { std::memcpy(first + i * stride, &value, Width); }
};

// Every decoder takes count (the stream's length, all of it checked) and limit <= count: store is called for the first `limit` values only.
template <class Store>
bool Decode(Encoding encoding, std::string_view data, unsigned width, size_t count, size_t limit, Store store);

template <class Store>
bool DecodeRunLength(std::string_view data, unsigned width, size_t count, size_t limit, Store store) {
    if (data.size() < 3) return false;
    const size_t runs = Take<uint16_t>(data.data());
    if (runs == 0 || runs > count) return false;
    thread_local std::vector<uint16_t> ends;
    ends.resize(runs);
    size_t pos = 2, total = 0;
    for (size_t r = 0; r < runs; ++r) {
        uint64_t length = 0;
        if (!GetVar(data, pos, length) || length == 0 || length > count - total) return false;
        total += length;
        ends[r] = static_cast<uint16_t>(total);
    }
    if (total != count || pos >= data.size()) return false;
    const Encoding sub = static_cast<Encoding>(static_cast<uint8_t>(data[pos]));
    if (sub != Encoding::kRaw && sub != Encoding::kIntegerFor && sub != Encoding::kIntegerDelta && sub != Encoding::kDecimalFor &&
        sub != Encoding::kDecimalDelta) {
        return false;
    }
    size_t needed = 0;   // the runs that hold the first `limit` values
    while (needed < runs && (needed == 0 || ends[needed - 1] < limit)) ++needed;
    thread_local std::vector<uint64_t> kept;
    kept.resize(runs);
    if (!Decode(sub, data.substr(pos + 1), width, runs, needed, ArrayStore{kept.data()})) return false;
    size_t from = 0;
    for (size_t r = 0; r < needed; ++r) {
        const size_t to = std::min<size_t>(ends[r], limit);
        const uint64_t value = kept[r];
        for (size_t i = from; i < to; ++i) store(i, value);
        from = to;
    }
    return true;
}

template <class Store>
bool DecodeDictionary(std::string_view data, unsigned width, size_t count, size_t limit, Store store) {
    if (data.size() < 3) return false;
    const size_t entries = Take<uint16_t>(data.data());
    const unsigned bits = static_cast<uint8_t>(data[2]);
    if (entries == 0 || entries > MAX_DICTIONARY || bits > MAX_DICTIONARY_BITS || data.size() != 3 + entries * width + PackedBytes(count, bits)) {
        return false;
    }
    const char *table = data.data() + 3;
    bool valid = true;
    Unpack(table + entries * width, count, limit, bits, [&valid, table, entries, width, store](size_t i, uint64_t index) {
        if (index < entries) store(i, TakeValue(table + index * width, width)); else valid = false;
    });
    return valid;
}

// Unpacks count residuals: fixed-width packed (body is PackedBytes then) or Huffman-coded.
template <class Sink>
bool Residuals(bool entropy, const char *at, size_t body, size_t count, size_t limit, unsigned bits, Sink sink) {
    if (entropy) return UnpackHuffman(at, body, count, limit, sink);
    Unpack(at, count, limit, bits, sink);
    return true;
}

template <class Store>
bool DecodeInteger(std::string_view data, bool delta, size_t count, size_t limit, Store store, bool entropy = false) {
    if (data.size() < 2) return false;
    const unsigned bits = static_cast<uint8_t>(data[0]) & 0x7fu;
    const bool min_mode = (static_cast<uint8_t>(data[0]) & 0x80u) != 0;
    size_t pos = 1;
    uint64_t zigzag_base = 0, zigzag_min = 0;
    if (!GetVar(data, pos, zigzag_base) || (min_mode && (!delta || !GetVar(data, pos, zigzag_min))) || bits > 64) return false;
    const size_t body = data.size() - pos;
    if (!entropy && body != PackedBytes(count, bits)) return false;
    const uint64_t base = Unzigzag(zigzag_base), dmin = Unzigzag(zigzag_min);
    const char *packed = data.data() + pos;
    if (delta && min_mode) {
        return Residuals(entropy, packed, body, count, limit, bits, [current = base, dmin, store](size_t i, uint64_t v) mutable {
            current += v + dmin;
            store(i, current);
        });
    }
    if (delta) {
        return Residuals(entropy, packed, body, count, limit, bits, [current = base, store](size_t i, uint64_t v) mutable {
            current += Unzigzag(v);
            store(i, current);
        });
    }
    return Residuals(entropy, packed, body, count, limit, bits, [base, store](size_t i, uint64_t v) { store(i, base + v); });
}

template <class Store>
bool DecodeDecimal(std::string_view data, bool delta, size_t count, size_t limit, Store store, bool entropy = false) {
    if (data.size() < 4) return false;
    const unsigned exponent = static_cast<uint8_t>(data[0]), bits = static_cast<uint8_t>(data[1]) & 0x7fu;
    const bool min_mode = (static_cast<uint8_t>(data[1]) & 0x80u) != 0;
    size_t pos = 2;
    uint64_t exception_count = 0, zigzag_base = 0, zigzag_min = 0;
    if (!GetVar(data, pos, exception_count) || !GetVar(data, pos, zigzag_base) || (min_mode && (!delta || !GetVar(data, pos, zigzag_min)))) return false;
    const size_t exceptions = exception_count;
    if (exponent > MAX_EXPONENT || bits > 64 || exception_count > count || data.size() < pos + exceptions * 10) return false;
    const size_t body = data.size() - pos - exceptions * 10;
    if (!entropy && body != PackedBytes(count, bits)) return false;
    const uint64_t base = Unzigzag(zigzag_base), dmin = Unzigzag(zigzag_min);
    const double scale = POWERS_OF_TEN[exponent];
    const auto as_bits = [scale](uint64_t integer) { return std::bit_cast<uint64_t>(static_cast<double>(static_cast<int64_t>(integer)) / scale); };
    const char *packed = data.data() + pos;
    bool ok;
    if (delta && min_mode) {
        ok = Residuals(entropy, packed, body, count, limit, bits, [current = base, dmin, as_bits, store](size_t i, uint64_t v) mutable {
            current += v + dmin;
            store(i, as_bits(current));
        });
    } else if (delta) {
        ok = Residuals(entropy, packed, body, count, limit, bits, [current = base, as_bits, store](size_t i, uint64_t v) mutable {
            current += Unzigzag(v);
            store(i, as_bits(current));
        });
    } else {
        ok = Residuals(entropy, packed, body, count, limit, bits, [base, as_bits, store](size_t i, uint64_t v) { store(i, as_bits(base + v)); });
    }
    if (!ok) return false;
    const char *positions = packed + body, *originals = positions + 2 * exceptions;
    for (size_t k = 0; k < exceptions; ++k) {
        const size_t position = Take<uint16_t>(positions + 2 * k);
        if (position >= count) return false;
        if (position < limit) store(position, Take<uint64_t>(originals + 8 * k));
    }
    return true;
}

template <class Store>
bool Decode(Encoding encoding, std::string_view data, unsigned width, size_t count, size_t limit, Store store) {
    switch (encoding) {
        case Encoding::kRaw:
            if (data.size() != count * width) return false;
            for (size_t i = 0; i < limit; ++i) store(i, TakeValue(data.data() + i * width, width));
            return true;
        case Encoding::kConstant: {
            if (data.size() != width) return false;
            const uint64_t value = TakeValue(data.data(), width);
            for (size_t i = 0; i < limit; ++i) store(i, value);
            return true;
        }
        case Encoding::kRunLength: return DecodeRunLength(data, width, count, limit, store);
        case Encoding::kDictionary: return DecodeDictionary(data, width, count, limit, store);
        case Encoding::kDecimalFor: return DecodeDecimal(data, false, count, limit, store);
        case Encoding::kDecimalDelta: return DecodeDecimal(data, true, count, limit, store);
        case Encoding::kIntegerFor: return DecodeInteger(data, false, count, limit, store);
        case Encoding::kIntegerDelta: return DecodeInteger(data, true, count, limit, store);
        case Encoding::kIntegerForH: return DecodeInteger(data, false, count, limit, store, true);
        case Encoding::kIntegerDeltaH: return DecodeInteger(data, true, count, limit, store, true);
        case Encoding::kDecimalForH: return DecodeDecimal(data, false, count, limit, store, true);
        case Encoding::kDecimalDeltaH: return DecodeDecimal(data, true, count, limit, store, true);
        case Encoding::kShuffledZstd: break;
    }
    return false;
}

bool AllSame(std::span<const uint64_t> values) {
    return std::all_of(values.begin(), values.end(), [&](uint64_t v) { return v == values[0]; });
}

Encoding SearchStream(std::span<const uint64_t> values, unsigned width, std::string &out) {
    if (AllSame(values)) {
        out.clear();
        PutValue(out, values[0], width);
        return Encoding::kConstant;
    }
    EncodeRaw(values, width, out);
    Encoding best = Encoding::kRaw;
    if (width == 1) return best;
    thread_local std::string trial;
    const auto consider = [&](Encoding encoding) {
        if (trial.size() < out.size()) {
            out.swap(trial);
            best = encoding;
        }
    };
    if (EncodeRunLength(values, width, trial)) consider(Encoding::kRunLength);
    if (EncodeDictionary(values, width, trial)) consider(Encoding::kDictionary);
    if (width == 8) {
        unsigned exponent = 0;
        std::vector<uint64_t> integers;
        std::vector<uint16_t> exceptions;
        if (ScaleDecimals(values, exponent, integers, exceptions)) {
            EncodeDecimal(values, exponent, integers, exceptions, false, trial);
            consider(Encoding::kDecimalFor);
            EncodeDecimal(values, exponent, integers, exceptions, true, trial);
            consider(Encoding::kDecimalDelta);
            // Huffman-coded bytes do not shrink under the group's zstd frame, packed ones do (a little): measured on 128 decimal columns the
            // smaller stream still wins by far, so the two kinds compete on their own size.
            if (EncodeDecimal(values, exponent, integers, exceptions, false, trial, true)) consider(Encoding::kDecimalForH);
            if (EncodeDecimal(values, exponent, integers, exceptions, true, trial, true)) consider(Encoding::kDecimalDeltaH);
        }
    }
    EncodeInteger(values, false, trial);
    consider(Encoding::kIntegerFor);
    EncodeInteger(values, true, trial);
    consider(Encoding::kIntegerDelta);
    if (EncodeInteger(values, false, trial, true)) consider(Encoding::kIntegerForH);
    if (EncodeInteger(values, true, trial, true)) consider(Encoding::kIntegerDeltaH);
    return best;
}

// The hinted encoding only. False: it does not apply to these values, or its output is more than a tenth (plus 16 bytes) over what the search got.
bool EncodeHinted(std::span<const uint64_t> values, unsigned width, const StreamHint &hint, std::string &out) {
    const Encoding encoding = static_cast<Encoding>(hint.encoding);
    switch (encoding) {
        case Encoding::kRaw: EncodeRaw(values, width, out); break;
        case Encoding::kRunLength:
            if (!EncodeRunLength(values, width, out)) return false;
            break;
        case Encoding::kDictionary:
            if (!EncodeDictionary(values, width, out)) return false;
            break;
        case Encoding::kDecimalFor:
        case Encoding::kDecimalDelta: {
            thread_local std::vector<uint64_t> integers;
            thread_local std::vector<uint16_t> exceptions;
            if (!ScaleAt(values, hint.exponent, integers, exceptions)) return false;
            EncodeDecimal(values, hint.exponent, integers, exceptions, encoding == Encoding::kDecimalDelta, out);
            break;
        }
        case Encoding::kIntegerFor: EncodeInteger(values, false, out); break;
        case Encoding::kIntegerDelta: EncodeInteger(values, true, out); break;
        case Encoding::kIntegerForH:
            if (!EncodeInteger(values, false, out, true)) return false;
            break;
        case Encoding::kIntegerDeltaH:
            if (!EncodeInteger(values, true, out, true)) return false;
            break;
        case Encoding::kDecimalForH:
        case Encoding::kDecimalDeltaH: {
            thread_local std::vector<uint64_t> integers;
            thread_local std::vector<uint16_t> exceptions;
            if (!ScaleAt(values, hint.exponent, integers, exceptions)) return false;
            if (!EncodeDecimal(values, hint.exponent, integers, exceptions, encoding == Encoding::kDecimalDeltaH, out, true)) return false;
            break;
        }
        case Encoding::kConstant:
        case Encoding::kShuffledZstd: return false;   // a constant stream is found before; the other is the rest stream's
    }
    const uint64_t expected = uint64_t{hint.bytes} * values.size() / hint.count;
    return out.size() <= expected + expected / 10 + 16;
}

}  // namespace

Encoding EncodeStream(std::span<const uint64_t> values, unsigned width, std::string &out, StreamHint *hint, bool search) {
    if (hint != nullptr && !search && hint->width == width && hint->count != 0 && !AllSame(values) && EncodeHinted(values, width, *hint, out)) {
        const Encoding hinted = static_cast<Encoding>(hint->encoding);
        // A column can turn into long runs for a block and back; the hint's size guard cannot see that, and run length is one pass that gives up early.
        thread_local std::string runs;
        if (hinted != Encoding::kRunLength && width != 1 && EncodeRunLength(values, width, runs) && runs.size() < out.size()) {
            out.swap(runs);
            return Encoding::kRunLength;
        }
        return hinted;
    }
    const Encoding best = SearchStream(values, width, out);
    if (hint != nullptr) {
        hint->width = static_cast<uint8_t>(width);
        hint->encoding = static_cast<uint8_t>(best);
        hint->exponent = best == Encoding::kDecimalFor || best == Encoding::kDecimalDelta || best == Encoding::kDecimalForH || best == Encoding::kDecimalDeltaH
                             ? static_cast<uint8_t>(out[0]) : 0;
        hint->bytes = static_cast<uint32_t>(out.size());
        hint->count = static_cast<uint32_t>(values.size());
    }
    return best;
}

bool EncodeStreamAs(Encoding encoding, std::span<const uint64_t> values, unsigned width, std::string &out) {
    if (values.empty() || values.size() > COLUMNS_MAX_ROWS || (width != 1 && width != 2 && width != 4 && width != 8)) return false;
    switch (encoding) {
        case Encoding::kRaw: EncodeRaw(values, width, out); return true;
        case Encoding::kConstant:
            if (!AllSame(values)) return false;
            out.clear();
            PutValue(out, values[0], width);
            return true;
        case Encoding::kRunLength: return EncodeRunLength(values, width, out);
        case Encoding::kDictionary: return EncodeDictionary(values, width, out);
        case Encoding::kIntegerFor: return EncodeInteger(values, false, out);
        case Encoding::kIntegerDelta: return EncodeInteger(values, true, out);
        case Encoding::kIntegerForH: return EncodeInteger(values, false, out, true);
        case Encoding::kIntegerDeltaH: return EncodeInteger(values, true, out, true);
        case Encoding::kDecimalFor:
        case Encoding::kDecimalDelta:
        case Encoding::kDecimalForH:
        case Encoding::kDecimalDeltaH: {
            unsigned exponent = 0;
            std::vector<uint64_t> integers;
            std::vector<uint16_t> exceptions;
            if (width != 8 || !ScaleDecimals(values, exponent, integers, exceptions)) return false;
            const bool delta = encoding == Encoding::kDecimalDelta || encoding == Encoding::kDecimalDeltaH;
            return EncodeDecimal(values, exponent, integers, exceptions, delta, out, encoding >= Encoding::kIntegerForH);
        }
        case Encoding::kShuffledZstd: return false;
    }
    return false;
}

bool DecodeStream(Encoding encoding, std::string_view data, unsigned width, std::span<uint64_t> values, size_t limit) {
    if (width != 1 && width != 2 && width != 4 && width != 8) return false;
    return Decode(encoding, data, width, values.size(), std::min(limit, values.size()), ArrayStore{values.data()});
}

bool DecodeCells(Encoding encoding, std::string_view data, unsigned width, char *first, size_t stride, size_t count, size_t limit) {
    limit = std::min(limit, count);
    switch (width) {
        case 1: return Decode(encoding, data, 1, count, limit, CellStore<1>{first, stride});
        case 2: return Decode(encoding, data, 2, count, limit, CellStore<2>{first, stride});
        case 4: return Decode(encoding, data, 4, count, limit, CellStore<4>{first, stride});
        case 8: return Decode(encoding, data, 8, count, limit, CellStore<8>{first, stride});
        default: return false;
    }
}

}  // namespace xstore::frozen::columns

namespace xstore::frozen {
namespace {

using columns::Encoding;

constexpr uint8_t FLAG_HOLES_SUBSTITUTED = 1;

struct Stream {
    size_t offset = 0;
    unsigned width = 0;
    bool is_signed = false;
};

bool ValidWidth(unsigned width) { return width == 1 || width == 2 || width == 4 || width == 8; }

// Marks the cell's bytes; false when it leaves the slot or overlaps another.
bool Claim(std::vector<bool> &used, size_t offset, size_t width) {
    if (offset + width > used.size()) return false;
    for (size_t i = offset; i < offset + width; ++i) {
        if (used[i]) return false;
        used[i] = true;
    }
    return true;
}

void PutVarint(std::string &out, uint64_t value) {
    while (value >= 0x80) {
        out.push_back(static_cast<char>((value & 0x7f) | 0x80));
        value >>= 7;
    }
    out.push_back(static_cast<char>(value));
}

// A cursor over the payload that refuses to pass its end.
struct Reader {
    const char *data;
    size_t size;
    size_t at = 0;
    template <class T>
    bool Take(T &value) {
        if (size - at < sizeof value) return false;
        std::memcpy(&value, data + at, sizeof value);
        at += sizeof value;
        return true;
    }
    bool Varint(uint64_t &value) {
        value = 0;
        for (unsigned shift = 0; shift < 35; shift += 7) {
            uint8_t byte = 0;
            if (!Take(byte)) return false;
            value |= static_cast<uint64_t>(byte & 0x7f) << shift;
            if ((byte & 0x80) == 0) return true;
        }
        return false;
    }
};

}  // namespace

ColumnLayout ColumnsOf(const layout::RowLayout &rows) {
    ColumnLayout out;
    for (const layout::TypedColumn &t : rows.Typed()) {
        if (t.cls == layout::Cls::kInline || !ValidWidth(t.width)) continue;
        const bool is_signed = t.cls == layout::Cls::kI64 || t.cls == layout::Cls::kI32 || t.cls == layout::Cls::kI16 || t.cls == layout::Cls::kI8;
        out.typed.push_back({static_cast<uint16_t>(t.offset), static_cast<uint8_t>(t.width), is_signed});
    }
    out.declared = static_cast<uint16_t>(rows.TypedColumns());
    out.dynamic_start = static_cast<uint16_t>(rows.DynamicStart());
    out.dynamic_capacity = static_cast<uint16_t>((rows.RowLength() - rows.DynamicStart()) / layout::RowLayout::DYNAMIC_CELL_BYTES);
    return out;
}

CellBytes BytesOfColumn(const layout::RowLayout &rows, uint32_t column) {
    if (column < rows.TypedColumns()) {
        const layout::TypedColumn &t = rows.Typed()[column];
        return {t.offset, t.width};
    }
    const size_t cell = layout::RowLayout::DYNAMIC_CELL_BYTES;
    return {static_cast<uint32_t>(rows.DynamicStart() + cell * (column - rows.TypedColumns())), static_cast<uint32_t>(cell)};
}

bool EncodeColumns(const char *rows, uint32_t row_count, uint32_t row_length, const ColumnLayout &cells, std::string &out, ColumnHints *hints) {
    if (row_count == 0 || row_count > COLUMNS_MAX_ROWS || row_length == 0 || row_length > UINT16_MAX) return false;
    const size_t length = row_length;

    // Dynamic columns: as many as the widest live row of this block has and the slot can hold.
    size_t dynamic = 0;
    bool clean_holes = true;
    for (size_t r = 0; r < row_count; ++r) {
        const char *slot = rows + r * length;
        if (slot[0] == 0) {
            clean_holes = clean_holes && std::all_of(slot, slot + length, [](char c) { return c == 0; });
        } else if (length >= layout::RowLayout::HEADER_BYTES && static_cast<uint8_t>(slot[0]) == layout::RowLayout::MARKER) {
            const size_t n = layout::RowLayout::ColumnCount(slot);
            if (n > cells.declared) dynamic = std::max(dynamic, std::min<size_t>(n - cells.declared, cells.dynamic_capacity));
        }
    }

    std::vector<bool> used(length, false);
    std::vector<Stream> streams;
    for (const ColumnCell &cell : cells.typed) {
        if (!ValidWidth(cell.width) || !Claim(used, cell.offset, cell.width)) return false;
        streams.push_back({cell.offset, cell.width, cell.is_signed});
    }
    for (size_t k = 0; k < dynamic; ++k) {
        const size_t at = cells.dynamic_start + layout::RowLayout::DYNAMIC_CELL_BYTES * k;
        if (!Claim(used, at, layout::RowLayout::DYNAMIC_CELL_BYTES)) return false;
        streams.push_back({at, 1, false});
        streams.push_back({at + 1, 8, false});
    }
    if (used[0]) clean_holes = false;   // the decoder knows a hole by byte 0, which must then come from the row itself (the rest stream)

    // source[r]: the row whose cells row r is encoded with. A hole borrows the previous live row's (the first live row's before it).
    std::vector<uint32_t> source(row_count);
    uint32_t previous = 0;
    if (clean_holes) {
        while (previous + 1 < row_count && rows[previous * length] == 0) ++previous;
    }
    for (uint32_t r = 0; r < row_count; ++r) {
        const bool hole = rows[r * length] == 0;
        if (!hole) previous = r;
        source[r] = clean_holes && hole ? previous : r;
    }

    std::string directory, data;
    directory.push_back(static_cast<char>(clean_holes ? FLAG_HOLES_SUBSTITUTED : 0));
    const auto put16 = [&directory](size_t value) {
        const uint16_t v = static_cast<uint16_t>(value);
        directory.append(reinterpret_cast<const char *>(&v), sizeof v);
    };
    put16(cells.typed.size());
    for (const ColumnCell &cell : cells.typed) {
        put16(cell.offset);
        directory.push_back(static_cast<char>(cell.width));
    }
    put16(cells.dynamic_start);
    put16(dynamic);

    std::vector<uint64_t> values(row_count);
    std::string stream;
    const bool search = hints == nullptr || hints->blocks % XStoreTunables::FREEZE_COLUMN_SEARCH_EVERY == 0;
    if (hints != nullptr && hints->streams.size() < streams.size()) hints->streams.resize(streams.size());
    for (size_t i = 0; i < streams.size(); ++i) {
        const Stream &s = streams[i];
        columns::StreamHint *hint = hints == nullptr ? nullptr : &hints->streams[i];
        if (hint != nullptr && hint->offset != s.offset) *hint = columns::StreamHint{.offset = static_cast<uint16_t>(s.offset)};
        const unsigned unused_bits = 64 - 8 * s.width;
        for (size_t r = 0; r < row_count; ++r) {
            uint64_t v = 0;
            std::memcpy(&v, rows + source[r] * length + s.offset, s.width);
            if (s.is_signed) v = static_cast<uint64_t>(static_cast<int64_t>(v << unused_bits) >> unused_bits);
            values[r] = v;
        }
        const Encoding encoding = columns::EncodeStream(values, s.width, stream, hint, search);
        directory.push_back(static_cast<char>(encoding));
        PutVarint(directory, stream.size());
        data += stream;
    }

    // The rest stream: every byte no cell claims, from the row itself.
    std::vector<size_t> rest;
    for (size_t i = 0; i < length; ++i) {
        if (!used[i]) rest.push_back(i);
    }
    std::string packed(rest.size() * row_count, '\0');
    for (size_t r = 0; r < row_count; ++r) {
        for (size_t j = 0; j < rest.size(); ++j) packed[r * rest.size() + j] = rows[r * length + rest[j]];
    }
    bool same = true;
    for (size_t r = 1; r < row_count && same; ++r) same = std::memcmp(packed.data(), packed.data() + r * rest.size(), rest.size()) == 0;
    stream.clear();
    if (same) {
        stream.assign(packed.data(), rest.size());
    } else {
        std::string planes(packed.size(), '\0');
        detail::ShuffleBytes(packed.data(), row_count, rest.size(), planes.data());
        if (!detail::AppendZstd(planes.data(), planes.size(), XStoreTunables::FREEZE_SHUFFLE_ZSTD_LEVEL, stream)) return false;
    }
    directory.push_back(static_cast<char>(same ? Encoding::kConstant : Encoding::kShuffledZstd));
    PutVarint(directory, stream.size());
    data += stream;

    out += directory;
    out += data;
    if (hints != nullptr) ++hints->blocks;
    return true;
}

namespace {

// The directory of a column payload: flags, the cells, the dynamic columns, then each stream's encoding and byte length (the rest stream last).
struct Directory {
    uint8_t flags = 0;
    std::vector<bool> used;
    std::vector<Stream> streams;
    std::vector<std::pair<uint8_t, uint64_t>> entries;   // encoding, length; the rest stream last
    size_t bytes = 0;                                    // the directory's own length
};

bool ParseDirectory(const char *payload, size_t size, size_t length, Directory &out) {
    Reader reader{payload, size};
    uint16_t typed = 0;
    if (!reader.Take(out.flags) || (out.flags & ~FLAG_HOLES_SUBSTITUTED) != 0 || !reader.Take(typed)) return false;
    out.used.assign(length, false);
    for (size_t c = 0; c < typed; ++c) {
        uint16_t offset = 0;
        uint8_t width = 0;
        if (!reader.Take(offset) || !reader.Take(width) || !ValidWidth(width) || !Claim(out.used, offset, width)) return false;
        out.streams.push_back({offset, width, false});
    }
    uint16_t dynamic_start = 0, dynamic = 0;
    if (!reader.Take(dynamic_start) || !reader.Take(dynamic)) return false;
    for (size_t k = 0; k < dynamic; ++k) {
        const size_t at = dynamic_start + layout::RowLayout::DYNAMIC_CELL_BYTES * k;
        if (!Claim(out.used, at, layout::RowLayout::DYNAMIC_CELL_BYTES)) return false;
        out.streams.push_back({at, 1, false});
        out.streams.push_back({at + 1, 8, false});
    }
    out.entries.resize(out.streams.size() + 1);
    for (auto &[encoding, bytes] : out.entries) {
        if (!reader.Take(encoding) || !reader.Varint(bytes) || encoding > static_cast<uint8_t>(Encoding::kDecimalDeltaH)) return false;
    }
    out.bytes = reader.at;
    return true;
}

// A grouped payload (header flag FLAG_ZSTD_COLUMNS): [u32 directory length][u32 stored length][directory, a zstd frame when shorter]
// [u16 streams per group][u16 groups][per group: u32 length, u32 stored length][the groups, each a zstd frame when shorter][the rest stream].
// A group holds the bytes of consecutive streams, so a one-column decode inflates only the groups of the streams it needs.
constexpr size_t GROUP_TABLE_ENTRY = 8;
constexpr uint32_t DIRECTORY_MAX = 1u << 20;

// Appends the bytes to out as a zstd frame when that is shorter, else as they are. Returns the stored length.
uint32_t AppendFramed(const char *bytes, size_t size, std::string &out) {
    const size_t at = out.size();
    if (!detail::AppendZstd(bytes, size, XStoreTunables::FREEZE_COLUMNS_ZSTD_LEVEL, out) || out.size() - at >= size) {
        out.resize(at);
        out.append(bytes, size);
    }
    return static_cast<uint32_t>(out.size() - at);
}

}  // namespace

bool GroupColumns(const std::string &plain, uint32_t row_length, std::string &out) {
    Directory dir;
    if (row_length == 0 || !ParseDirectory(plain.data(), plain.size(), row_length, dir) || dir.bytes > DIRECTORY_MAX) return false;
    uint64_t total = 0;
    for (const auto &entry : dir.entries) total += entry.second;
    if (total != plain.size() - dir.bytes) return false;
    const size_t group_streams = XStoreTunables::FREEZE_COLUMNS_GROUP_STREAMS;
    const size_t groups = (dir.streams.size() + group_streams - 1) / group_streams;
    if (groups > UINT16_MAX) return false;
    const auto put = [&out](auto value) { out.append(reinterpret_cast<const char *>(&value), sizeof value); };

    out.clear();
    put(static_cast<uint32_t>(dir.bytes));
    const size_t directory_stored_at = out.size();
    put(uint32_t{0});
    const uint32_t directory_stored = AppendFramed(plain.data(), dir.bytes, out);
    std::memcpy(out.data() + directory_stored_at, &directory_stored, sizeof directory_stored);
    put(static_cast<uint16_t>(group_streams));
    put(static_cast<uint16_t>(groups));
    const size_t table = out.size();
    out.append(groups * GROUP_TABLE_ENTRY, '\0');
    const char *data = plain.data() + dir.bytes;
    for (size_t g = 0; g < groups; ++g) {
        size_t raw = 0;
        for (size_t i = g * group_streams; i < std::min(dir.streams.size(), (g + 1) * group_streams); ++i) raw += dir.entries[i].second;
        const uint32_t sizes[2] = {static_cast<uint32_t>(raw), AppendFramed(data, raw, out)};
        std::memcpy(out.data() + table + g * GROUP_TABLE_ENTRY, sizes, sizeof sizes);
        data += raw;
    }
    out.append(data, dir.entries.back().second);   // the rest stream is zstd already, or constant
    return true;
}

DecodeStatus DecodeColumns(const char *payload, size_t size, uint32_t row_count, uint32_t row_length, char *rows, const CellBytes *want, bool grouped,
                           uint32_t row_limit) {
    if (row_count == 0 || row_count > COLUMNS_MAX_ROWS || row_length == 0) return DecodeStatus::kCorrupt;
    const size_t limit = std::min<size_t>(row_limit == 0 ? row_count : row_limit, row_count);   // rows written: the first `limit`
    const size_t length = row_length;

    // Where the directory and the stream bytes are: in the payload itself (plain: one group of every stream, stored as it is), or in a grouped payload.
    struct Group {
        uint32_t raw, stored;
    };
    std::vector<Group> groups;
    size_t group_streams = 0;
    const char *frames = nullptr;       // the first group
    size_t frames_size = 0;
    const char *directory_bytes = payload;
    size_t directory_size = size;
    thread_local std::string directory_buffer;
    if (grouped) {
        Reader wrapper{payload, size};
        uint32_t raw = 0, stored = 0;
        uint16_t per_group = 0, count = 0;
        if (!wrapper.Take(raw) || !wrapper.Take(stored) || raw > DIRECTORY_MAX || stored > raw || size - wrapper.at < stored) return DecodeStatus::kCorrupt;
        directory_bytes = payload + wrapper.at;
        directory_size = raw;
        wrapper.at += stored;
        if (stored != raw) {
            directory_buffer.resize(raw);
            const DecodeStatus status = detail::Unzstd(directory_bytes, stored, directory_buffer.data(), raw);
            if (status != DecodeStatus::kOk) return status;
            directory_bytes = directory_buffer.data();
        }
        if (!wrapper.Take(per_group) || !wrapper.Take(count) || per_group == 0 || (size - wrapper.at) / GROUP_TABLE_ENTRY < count) return DecodeStatus::kCorrupt;
        group_streams = per_group;
        groups.resize(count);
        for (Group &group : groups) {
            if (!wrapper.Take(group.raw) || !wrapper.Take(group.stored) || group.stored > group.raw) return DecodeStatus::kCorrupt;
        }
        frames = payload + wrapper.at;
        frames_size = size - wrapper.at;
    }

    Directory dir;
    if (!ParseDirectory(directory_bytes, directory_size, length, dir)) return DecodeStatus::kCorrupt;
    const std::vector<Stream> &streams = dir.streams;
    const auto &entries = dir.entries;
    const uint8_t flags = dir.flags;
    const std::vector<bool> &used = dir.used;
    if (!grouped) {
        uint64_t all = 0;
        for (size_t i = 0; i < streams.size(); ++i) all += entries[i].second;
        if (all > UINT32_MAX) return DecodeStatus::kCorrupt;
        groups.assign(1, Group{static_cast<uint32_t>(all), static_cast<uint32_t>(all)});
        group_streams = std::max<size_t>(1, streams.size());
        frames = payload + dir.bytes;
        frames_size = size - dir.bytes;
    } else if (groups.size() != (streams.size() + group_streams - 1) / group_streams) {
        return DecodeStatus::kCorrupt;
    }
    uint64_t stored_total = 0;
    for (size_t g = 0; g < groups.size(); ++g) {
        uint64_t raw = 0;
        for (size_t i = g * group_streams; i < std::min(streams.size(), (g + 1) * group_streams); ++i) raw += entries[i].second;
        if (raw != groups[g].raw) return DecodeStatus::kCorrupt;
        stored_total += groups[g].stored;
    }
    if (stored_total > frames_size || entries.back().second != frames_size - stored_total) return DecodeStatus::kCorrupt;

    const char *data = frames;
    thread_local std::string group_buffer;
    for (size_t g = 0; g < groups.size(); ++g) {
        const size_t first = g * group_streams, last = std::min(streams.size(), first + group_streams);
        const char *base = groups[g].stored == groups[g].raw ? data : nullptr;   // the group's bytes, once they are there
        size_t at = 0;
        for (size_t i = first; i < last; ++i) {
            const Stream &s = streams[i];
            const auto [encoding, bytes] = entries[i];
            // Byte 0 always: a layout may hold a cell there, and it is the row marker. Skipped streams are covered by the image CRC.
            const bool needed = want == nullptr || s.offset == 0 || (s.offset < size_t{want->offset} + want->width && want->offset < s.offset + s.width);
            if (needed) {
                if (base == nullptr) {
                    group_buffer.resize(groups[g].raw);
                    const DecodeStatus status = detail::Unzstd(data, groups[g].stored, group_buffer.data(), groups[g].raw);
                    if (status != DecodeStatus::kOk) return status;
                    base = group_buffer.data();
                }
                if (!columns::DecodeCells(static_cast<Encoding>(encoding), std::string_view(base + at, bytes), s.width, rows + s.offset, length, row_count, limit)) {
                    return DecodeStatus::kCorrupt;
                }
            }
            at += bytes;
        }
        data += groups[g].stored;
    }

    // The rest stream goes back as runs of neighboring bytes: {offset in the slot, length}.
    thread_local std::vector<std::pair<size_t, size_t>> runs;
    runs.clear();
    size_t rest = 0;
    for (size_t i = 0; i < length; ++i) {
        if (used[i]) continue;
        if (runs.empty() || runs.back().first + runs.back().second != i) runs.emplace_back(i, 0);
        ++runs.back().second;
        ++rest;
    }
    const auto [encoding, bytes] = entries.back();
    const char *packed = data;   // one row's rest bytes, or every row's
    size_t step = 0;             // from one row's rest bytes to the next's
    if (static_cast<Encoding>(encoding) == Encoding::kConstant) {
        if (bytes != rest) return DecodeStatus::kCorrupt;
    } else if (static_cast<Encoding>(encoding) == Encoding::kShuffledZstd) {
        thread_local std::string planes, unpacked;
        planes.resize(rest * row_count);
        const DecodeStatus status = detail::Unzstd(data, bytes, planes.data(), planes.size());
        if (status != DecodeStatus::kOk) return status;
        unpacked.resize(planes.size());
        detail::UnshuffleBytes(planes.data(), row_count, rest, unpacked.data());
        packed = unpacked.data();
        step = rest;
    } else {
        return DecodeStatus::kCorrupt;
    }
    size_t from = 0;
    for (const auto &[offset, count] : runs) {
        for (size_t r = 0; r < limit; ++r) std::memcpy(rows + r * length + offset, packed + r * step + from, count);
        from += count;
    }
    if ((flags & FLAG_HOLES_SUBSTITUTED) != 0) {
        for (size_t r = 0; r < limit; ++r) {
            if (rows[r * length] == 0) std::memset(rows + r * length, 0, length);
        }
    }
    return DecodeStatus::kOk;
}

}  // namespace xstore::frozen
