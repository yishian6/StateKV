/**
 * @file common_test.cpp
 * @brief 验证校验和、状态返回值以及文件描述符所有权。
 */

#include <gtest/gtest.h>

#include <cerrno>
#include <fcntl.h>
#include <unistd.h>
#include <utility>

#include "statekv/common/crc32.h"
#include "statekv/common/status.h"
#include "statekv/common/unique_fd.h"

namespace statekv {
namespace {

TEST(Crc32, ChecksKnownBytes) {
    // 标准校验向量锁定多项式变体，内嵌 NUL 用例防止按 C 字符串截断。
    EXPECT_EQ(crc32("123456789"), 0xcbf43926U);
    EXPECT_EQ(crc32(""), 0U);
    EXPECT_EQ(crc32(std::string_view("\0", 1)), 0xd202ef8dU);
}

TEST(StatusOr, CarriesValueOrError) {
    const StatusOr<int> value(42);
    const StatusOr<int> error(Status::NotFound);
    EXPECT_EQ(value.status(), Status::Ok);
    EXPECT_EQ(value.value(), 42);
    EXPECT_EQ(error.status(), Status::NotFound);
    EXPECT_THROW(error.value(), std::bad_optional_access);
    // 用 lambda 包住显式构造，避免部分编译器把函数式转换误解析为声明。
    const auto constructInvalid = [] { return StatusOr<int>(Status::Ok); };
    EXPECT_THROW(constructInvalid(), std::invalid_argument);
}

TEST(UniqueFd, TransfersOwnershipAndClosesReplacedDescriptor) {
    UniqueFd source(::open("/dev/null", O_RDONLY));
    UniqueFd destination(::open("/dev/null", O_RDONLY));
    ASSERT_TRUE(source);
    ASSERT_TRUE(destination);
    const int transferred = source.get();
    const int replaced = destination.get();

    // 移动赋值同时覆盖两个生命周期：旧资源立即关闭，新资源留到目标释放。
    destination = std::move(source);
    EXPECT_FALSE(source);
    EXPECT_EQ(destination.get(), transferred);
    EXPECT_EQ(::fcntl(replaced, F_GETFD), -1);
    EXPECT_EQ(errno, EBADF);
    destination.reset();
    EXPECT_EQ(::fcntl(transferred, F_GETFD), -1);
    EXPECT_EQ(errno, EBADF);
}

}  // namespace
}  // namespace statekv
