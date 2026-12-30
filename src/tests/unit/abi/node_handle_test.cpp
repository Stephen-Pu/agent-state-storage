// Handles of different node processes must not be mistaken for each other: a
// node that forwards calls keeps the handles of its peers next to its own.
#include <gtest/gtest.h>

#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <vector>

#include "kvcache/kv_abi.h"

namespace {

constexpr uint64_t kHandlesPerNode = 1u << 20;

// The first handle that a node process of its own gives out; 0 on failure.
uint64_t FirstHandleOfNewNode() {
    int fd[2];
    if (pipe(fd) != 0) return 0;
    const pid_t child = fork();
    if (child == 0) {
        kv_ctx_config_t cfg{};
        cfg.abi_version = KVCACHE_ABI_VERSION;
        cfg.tenant_id   = "t";
        cfg.model_id    = "m";
        kv_ctx_t*        ctx = nullptr;
        kv_locator_t     loc{};
        kv_buffer_desc_t slot{};
        kv_handle_t      h = 0;
        loc.version = 1;
        if (kv_ctx_open(&cfg, &ctx) == KV_OK) kv_reserve(ctx, &loc, 4096, &h, &slot);
        const ssize_t n = write(fd[1], &h, sizeof(h));
        _exit(n == sizeof(h) ? 0 : 1);
    }
    close(fd[1]);
    uint64_t h = 0;
    if (child < 0 || read(fd[0], &h, sizeof(h)) != sizeof(h)) h = 0;
    close(fd[0]);
    if (child > 0) waitpid(child, nullptr, 0);
    return h;
}

}  // namespace

TEST(NodeHandle, NodesUseDifferentNumbers) {
    std::vector<uint64_t> first;
    for (int i = 0; i < 4; ++i) first.push_back(FirstHandleOfNewNode());
    std::sort(first.begin(), first.end());
    ASSERT_NE(first[0], 0u);
    for (std::size_t i = 1; i < first.size(); ++i) {
        EXPECT_GT(first[i] - first[i - 1], kHandlesPerNode);
    }
}
