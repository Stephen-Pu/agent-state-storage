// How long writes of the session log take while it is compacted.
//
//   bench_state_log [--keys N] [--value-bytes N] [--writers N] [--pause-us N]
//                   [--rounds N] [--dir DIR] [--format 1|2]
//
// Fills a log with N keys. Then each writer adds one small record after the other, as an
// append of a session does, and waits --pause-us in between. Each round measures them for two seconds without a compaction
// and then during one. The disk decides most of it, so DIR must be on the one that counts.
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "bench_common.h"
#include "session/ordered_log_store.h"

using Clock = std::chrono::steady_clock;
using kvcache::node::session::LogFormat;
using kvcache::node::session::Mutation;
using kvcache::node::session::OrderedLogStore;

namespace {

double Ms(Clock::duration d) { return std::chrono::duration<double, std::milli>(d).count(); }

// What the writers saw while `during` ran.
template <typename Fn>
std::vector<uint64_t> Measure(OrderedLogStore& s, long writers, long pause_us, Fn during) {
    std::atomic<bool>        stop{false}, failed{false};
    std::mutex               mu;
    std::vector<uint64_t>    all;
    std::vector<std::thread> threads;
    for (long t = 0; t < writers; ++t) {
        threads.emplace_back([&, t] {
            std::vector<uint64_t> mine;
            const std::string     key = "w/" + std::to_string(t) + "/", value(200, 'w');
            for (int i = 0; !stop && !failed; ++i) {
                std::string err;
                const auto  start = Clock::now();
                // Few keys, so that the live data stays as large as it is.
                if (!s.Apply({{Mutation::kPut, key + std::to_string(i % 100), value}}, &err)) {
                    std::fprintf(stderr, "write: %s\n", err.c_str());
                    failed = true;
                }
                mine.push_back(static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count()));
                if (pause_us > 0) std::this_thread::sleep_for(std::chrono::microseconds(pause_us));
            }
            std::lock_guard<std::mutex> lk(mu);
            all.insert(all.end(), mine.begin(), mine.end());
        });
    }
    during();
    stop = true;
    for (auto& t : threads) t.join();
    if (failed) std::exit(1);
    return all;
}

}  // namespace

int main(int argc, char** argv) {
    long        keys = 1000000, value_bytes = 200, writers = 8, pause_us = 1000, rounds = 3, format = 2;
    std::string dir = ".";
    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string a = argv[i];
        if (a == "--keys") keys = std::atol(argv[i + 1]);
        else if (a == "--value-bytes") value_bytes = std::atol(argv[i + 1]);
        else if (a == "--writers") writers = std::atol(argv[i + 1]);
        else if (a == "--pause-us") pause_us = std::atol(argv[i + 1]);
        else if (a == "--rounds") rounds = std::atol(argv[i + 1]);
        else if (a == "--format") format = std::atol(argv[i + 1]);
        else if (a == "--dir") dir = argv[i + 1];
        else return std::fprintf(stderr, "unknown option %s\n", a.c_str()), 2;
    }
    const std::string path = dir + "/bench_state_log_" + std::to_string(::getpid()) + ".log";
    std::string       err;
    // No compaction but the ones that it asks for.
    auto s = OrderedLogStore::Open(path, format == 1 ? LogFormat::kV1 : LogFormat::kV2, &err,
                                   /*compact_min_bytes=*/std::size_t{1} << 40);
    if (!s) return std::fprintf(stderr, "%s\n", err.c_str()), 1;
    std::vector<Mutation> batch;
    for (long i = 0; i < keys; ++i) {
        char key[64];
        std::snprintf(key, sizeof key, "tenant/session-%06ld/%010ld", i / 1000, i);
        batch.push_back({Mutation::kPut, key, std::string(static_cast<std::size_t>(value_bytes), 'v')});
        if (batch.size() == 10000 || i + 1 == keys) {
            if (!s->Apply(batch, &err)) return std::fprintf(stderr, "%s\n", err.c_str()), 1;
            batch.clear();
        }
    }
    std::printf("%ld keys, %.0f MB live, %ld writers, %ld us between writes, format %ld\n", keys,
                static_cast<double>(s->LiveBytes()) / 1e6, writers, pause_us, format);
    bool ok = true;
    for (long r = 0; r < rounds && ok; ++r) {
        kvcache::bench::PrintLatencyTable("without a compaction", kvcache::bench::Summarise(Measure(
            *s, writers, pause_us, [] { std::this_thread::sleep_for(std::chrono::seconds(2)); })));
        double took = 0;
        kvcache::bench::PrintLatencyTable("during one", kvcache::bench::Summarise(Measure(*s, writers, pause_us, [&] {
            const auto start = Clock::now();
            ok   = s->CompactNow(&err);
            took = Ms(Clock::now() - start);
        })));
        std::printf("the compaction took %.0f ms\n", took);
    }
    if (!ok) std::fprintf(stderr, "compaction: %s\n", err.c_str());
    s.reset();
    ::unlink(path.c_str());
    return ok ? 0 : 1;
}
