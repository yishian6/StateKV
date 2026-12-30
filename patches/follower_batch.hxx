#pragma once
#include "log_entry.hxx"
#include <vector>

namespace nuraft {
// Optional synchronous store extension for an entirely new AppendEntries range.
// False means no mutation, use the regular path. True replaces append and
// end_of_append_batch: every entry must already be durable. Errors must abort.
class follower_batch {
public:
    virtual ~follower_batch() = default;
    virtual bool append_follower_batch(ulong first, const std::vector<ptr<log_entry>>& entries) = 0;
};
} // namespace nuraft
