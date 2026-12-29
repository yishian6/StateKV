#pragma once
#include "log_entry.hxx"
#include <vector>

namespace nuraft {
// Optional StateKV extension. The commit thread calls prepare once for a
// committed range, then consumes its durable results via commit_ext in order.
class commit_batch {
public:
    virtual ~commit_batch() = default;
    virtual size_t batch_limit() const = 0;
    virtual bool prepare_batch(ulong first, const std::vector<ptr<log_entry>>& entries) = 0;
};
} // namespace nuraft
