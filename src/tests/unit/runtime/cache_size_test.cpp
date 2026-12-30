#include "runtime/cache_size.h"

#include <cstdlib>
#ifdef __GLIBC__
#include <malloc.h>
#endif

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <map>
#include <string>

using kvcache::node::runtime::CacheSize;
#ifdef __GLIBC__
using kvcache::node::runtime::GiveBackLargeBlocks;
#endif
using kvcache::node::runtime::MemoryLimit;
using kvcache::node::runtime::ParseBytes;
using kvcache::node::runtime::ReadCacheSize;

namespace {

constexpr uint64_t kMi = 1ull << 20, kGi = 1ull << 30;

struct Result {
    bool        ok;
    CacheSize   size;
    std::string error;
};

Result Read(const std::map<std::string, std::string>& env, uint64_t memory = 1024 * kGi) {
    Result r{};
    r.ok = ReadCacheSize(
        [&](const char* name) {
            const auto it = env.find(name);
            return it == env.end() ? nullptr : it->second.c_str();
        },
        memory, &r.size, &r.error);
    return r;
}

struct Root {
    std::filesystem::path dir;
    explicit Root(const std::string& name)
        : dir(std::filesystem::temp_directory_path() / ("cache_size_" + name)) {
        std::filesystem::remove_all(dir);
    }
    ~Root() { std::filesystem::remove_all(dir); }
    void Put(const std::string& path, const std::string& text) const {
        std::filesystem::create_directories((dir / path).parent_path());
        std::ofstream(dir / path) << text;
    }
};

}  // namespace

TEST(ParseBytes, TakesTheFormsThatKubernetesUses) {
    EXPECT_EQ(ParseBytes("1"), 1u);
    EXPECT_EQ(ParseBytes("67108864"), 64 * kMi);
    EXPECT_EQ(ParseBytes("3Ki"), 3u * 1024);
    EXPECT_EQ(ParseBytes("64Mi"), 64 * kMi);
    EXPECT_EQ(ParseBytes("128Gi"), 128 * kGi);
    EXPECT_EQ(ParseBytes("2Ti"), 2048 * kGi);
    EXPECT_EQ(ParseBytes("5k"), 5000u);
    EXPECT_EQ(ParseBytes("5M"), 5000000u);
    EXPECT_EQ(ParseBytes("5G"), 5000000000u);
    EXPECT_EQ(ParseBytes("5T"), 5000000000000u);
}

TEST(ParseBytes, RefusesEverythingElse) {
    for (const char* s : {"", "0", "0Gi", "-1", "+1", " 1", "1 ", "1.5Gi", "Gi", "1GB", "1gi", "1K",
                          "1Gii", "0x10", "1e9", "lots", "18446744073709551616", "16777216Ti"}) {
        EXPECT_FALSE(ParseBytes(s).has_value()) << s;
    }
}

TEST(ReadCacheSize, KeepsTheSmallDefaultWithoutSettings) {
    for (const auto& env : {std::map<std::string, std::string>{},
                            {{"KVCACHE_TIER_DRAM_BYTES", ""}, {"KVCACHE_TIER_PINNED_BYTES", ""}}}) {
        // Also on a machine where even that is a lot: nobody asked for it.
        const auto r = Read(env, 50 * kMi);
        ASSERT_TRUE(r.ok) << r.error;
        EXPECT_EQ(r.size.write_buffer_bytes, 32 * kMi);
        EXPECT_EQ(r.size.max_entry_bytes, 4 * kMi);
        EXPECT_EQ(r.size.dram_bytes, 64 * kMi);
    }
}

TEST(ReadCacheSize, TakesEachSetting) {
    const auto r = Read({{"KVCACHE_TIER_PINNED_BYTES", "8Gi"},
                         {"KVCACHE_TIER_DRAM_BYTES", "96Gi"},
                         {"KVCACHE_MAX_ENTRY_BYTES", "64Mi"}});
    ASSERT_TRUE(r.ok) << r.error;
    EXPECT_EQ(r.size.write_buffer_bytes, 8 * kGi);
    EXPECT_EQ(r.size.dram_bytes, 96 * kGi);
    EXPECT_EQ(r.size.max_entry_bytes, 64 * kMi);

    const auto one = Read({{"KVCACHE_TIER_DRAM_BYTES", "1Gi"}});
    ASSERT_TRUE(one.ok) << one.error;
    EXPECT_EQ(one.size.dram_bytes, kGi);
    EXPECT_EQ(one.size.write_buffer_bytes, 32 * kMi);
}

TEST(ReadCacheSize, NamesTheSettingItCannotRead) {
    for (const char* name :
         {"KVCACHE_TIER_PINNED_BYTES", "KVCACHE_TIER_DRAM_BYTES", "KVCACHE_MAX_ENTRY_BYTES"}) {
        const auto r = Read({{name, "1.5Gi"}});
        EXPECT_FALSE(r.ok);
        EXPECT_NE(r.error.find(name), std::string::npos) << r.error;
        EXPECT_NE(r.error.find("1.5Gi"), std::string::npos) << r.error;
    }
}

TEST(ReadCacheSize, RefusesSizesThatDoNotFitTogether) {
    // An entry has to fit into the write buffer, which is cut into such pieces,
    // and into the DRAM tier.
    EXPECT_FALSE(Read({{"KVCACHE_MAX_ENTRY_BYTES", "64Mi"}}).ok);
    EXPECT_FALSE(Read({{"KVCACHE_MAX_ENTRY_BYTES", "3Mi"}}).ok);
    EXPECT_FALSE(Read({{"KVCACHE_MAX_ENTRY_BYTES", "1Ki"}}).ok);
    EXPECT_FALSE(Read({{"KVCACHE_TIER_DRAM_BYTES", "2Mi"}}).ok);
    EXPECT_TRUE(Read({{"KVCACHE_TIER_DRAM_BYTES", "4Mi"}}).ok);
    EXPECT_TRUE(Read({{"KVCACHE_MAX_ENTRY_BYTES", "32Mi"}}).ok);
}

TEST(ReadCacheSize, LeavesATenthOfTheMemoryForTheRest) {
    const std::map<std::string, std::string> env = {{"KVCACHE_TIER_PINNED_BYTES", "1Gi"},
                                                    {"KVCACHE_TIER_DRAM_BYTES", "8Gi"}};
    EXPECT_TRUE(Read(env, 10 * kGi).ok);
    EXPECT_TRUE(Read(env, 0).ok) << "an unknown limit cannot refuse anything";
    const auto r = Read(env, 10 * kGi - kMi);
    EXPECT_FALSE(r.ok);
    EXPECT_NE(r.error.find("KVCACHE_TIER_DRAM_BYTES"), std::string::npos) << r.error;

    // The sum must not wrap around.
    EXPECT_FALSE(Read({{"KVCACHE_TIER_PINNED_BYTES", "16777215Ti"},
                       {"KVCACHE_TIER_DRAM_BYTES", "16777215Ti"}}).ok);
}

TEST(MemoryLimit, IsTheMachineWithoutALimit) {
    Root r("none");
    EXPECT_EQ(MemoryLimit(r.dir.string(), 7 * kGi), 7 * kGi);
    r.Put("proc/self/cgroup", "0::/\n");
    r.Put("sys/fs/cgroup/memory.max", "max\n");
    EXPECT_EQ(MemoryLimit(r.dir.string(), 7 * kGi), 7 * kGi);
}

TEST(MemoryLimit, IsTheLowestLimitAboveTheProcess) {
    Root r("v2");
    r.Put("proc/self/cgroup", "0::/pods/one/node\n");
    r.Put("sys/fs/cgroup/pods/one/node/memory.max", "max\n");
    r.Put("sys/fs/cgroup/pods/one/memory.max", "3221225472\n");
    r.Put("sys/fs/cgroup/pods/memory.max", "5368709120\n");
    r.Put("sys/fs/cgroup/other/memory.max", "1024\n");
    EXPECT_EQ(MemoryLimit(r.dir.string(), 7 * kGi), 3 * kGi);
    EXPECT_EQ(MemoryLimit(r.dir.string(), 2 * kGi), 2 * kGi);
}

TEST(MemoryLimit, WorksInAContainerThatSeesOnlyItsOwnGroup) {
    // The path is the one of the host; only the top directory is mounted.
    Root v2("v2c");
    v2.Put("proc/self/cgroup", "0::/kubepods/burstable/pod1/abc\n");
    v2.Put("sys/fs/cgroup/memory.max", "1073741824\n");
    EXPECT_EQ(MemoryLimit(v2.dir.string(), 7 * kGi), kGi);

    Root v1("v1c");
    v1.Put("proc/self/cgroup", "12:cpu,cpuacct:/kubepods/x\n5:memory:/kubepods/pod1/abc\n");
    v1.Put("sys/fs/cgroup/memory/memory.limit_in_bytes", "2147483648\n");
    EXPECT_EQ(MemoryLimit(v1.dir.string(), 7 * kGi), 2 * kGi);
}

#ifdef __GLIBC__
TEST(GiveBackLargeBlocks, HoldsAfterALargerBlockWasFreed) {
    GiveBackLargeBlocks();
    // This is what makes glibc keep blocks of up to that size.
    void* volatile large = std::malloc(30u << 20);
    std::free(large);
    const auto     mapped = mallinfo2().hblks;
    void* volatile entry  = std::malloc(2u << 20);
    EXPECT_EQ(mallinfo2().hblks, mapped + 1);
    std::free(entry);
    EXPECT_EQ(mallinfo2().hblks, mapped);
}
#endif
