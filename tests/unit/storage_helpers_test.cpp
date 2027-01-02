#include <gtest/gtest.h>

#include "statekv/common/file_io.h"
#include "statekv/common/little_endian.h"

namespace statekv {
namespace {

TEST(StorageEncoding, FixedWidthsMatchExistingLittleEndianBytes) {
    std::string bytes;
    appendLE<std::uint16_t>(bytes, 0xff01);
    appendLE<std::uint32_t>(bytes, 0x80030201);
    appendLE<std::uint64_t>(bytes, 0xfe07060504030201ULL);
    EXPECT_EQ(bytes, "\x01\xff\x01\x02\x03\x80\x01\x02\x03\x04\x05\x06\x07\xfe");

    std::size_t offset = 6;
    std::uint64_t value = 0;
    ASSERT_TRUE(readLE(bytes, offset, value));
    EXPECT_EQ(value, 0xfe07060504030201ULL);
    EXPECT_EQ(offset, bytes.size());
    offset = 7;
    EXPECT_FALSE(readLE(bytes, offset, value));
    EXPECT_EQ(offset, 7U);
    EXPECT_EQ(value, 0xfe07060504030201ULL);
}

TEST(StorageTransfer, RetriesInterruptedAndShortOperationsWithoutSkippingBytes) {
    int calls = 0;
    EXPECT_TRUE(transferAll(5, [&](std::size_t pos, std::size_t left) {
        EXPECT_EQ(pos + left, 5U);
        if (++calls == 1) {
            errno = EINTR;
            return -1;
        }
        EXPECT_EQ(pos, calls == 2 ? 0U : 2U);
        return calls == 2 ? 2 : 3;
    }));
    EXPECT_EQ(calls, 3);
    EXPECT_FALSE(transferAll(1, [](auto, auto) { return 0; }));
    EXPECT_FALSE(transferAll(1, [](auto, auto) {
        errno = EIO;
        return -1;
    }));
}

}  // namespace
}  // namespace statekv
