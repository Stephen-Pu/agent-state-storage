// LLD §5.2 — reports the calls of this process.
#include "cluster/identity_reporter.h"

#include <nlohmann/json.hpp>

#include <cstdio>
#include <random>
#include <utility>

namespace kvcache::node::cluster {

namespace {

constexpr int                       kSchemaVersion = 1;
constexpr std::chrono::milliseconds kRetry{200};
constexpr std::size_t               kMaxBody = 1 << 20;  // etcd takes 1.5 MiB in one request

std::string NewInstance() {
    std::random_device random;
    char               out[33];
    std::snprintf(out, sizeof(out), "%08x%08x%08x%08x", random(), random(), random(), random());
    return out;
}

}  // namespace

IdentityReporter::IdentityReporter(IEtcdClient& etcd, const security::IdentityCheck& check, Options opts)
    : etcd_(etcd),
      check_(check),
      opts_(std::move(opts)),
      instance_(NewInstance()),
      key_("/kvcache/identity-checks/" + opts_.cluster + "/" + opts_.node_id + "/" + instance_) {}

IdentityReporter::~IdentityReporter() { StopWorker(); }

bool IdentityReporter::Write(bool last) {
    const auto     seen = check_.Calls();
    nlohmann::json report{{"schema_version", kSchemaVersion},
                          {"rule", security::IdentityCheck::kRule},
                          {"node", opts_.node_id},
                          {"instance", instance_},
                          {"list_version", seen.version},
                          {"round", seen.round},
                          {"complete", seen.complete},
                          {"last", last},
                          {"calls", nlohmann::json::array()}};
    for (const auto& c : seen.calls) {
        auto ids = c.cert.uri_sans;
        if (ids.empty() && c.cert.spiffe_id) ids.push_back(*c.cert.spiffe_id);
        report["calls"].push_back({{"api", security::IdentityCheck::Name(c.api)},
                                   {"cn", c.cert.cn},
                                   {"spiffe_ids", ids},
                                   {"tenant", c.named},
                                   {"result", security::IdentityCheck::Name(c.result)},
                                   {"live", c.live}});
    }
    // Clients choose the names, and a certificate can have any bytes in them.
    const auto  text = [&] { return report.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace); };
    std::string body = text();
    if (body.size() > kMaxBody) {
        report["complete"] = false;
        report["calls"]    = nlohmann::json::array();
        body               = text();
    }
    if (body == written_ && ++unchanged_ < opts_.rewrite_after) return true;
    std::string err;
    if (!etcd_.Put(key_, body, kNoLease, nullptr, &err)) {
        if (!failed_ && opts_.log) opts_.log("identity check: etcd does not take the report: " + err);
        failed_ = true;
        written_.clear();
        return false;
    }
    failed_    = false;
    unchanged_ = 0;
    written_   = std::move(body);
    return true;
}

void IdentityReporter::Start() {
    if (worker_.joinable()) return;
    Write(/*last=*/false);
    worker_ = std::thread([this] { WorkerLoop(); });
}

void IdentityReporter::WorkerLoop() {
    for (;;) {
        {
            std::unique_lock lk(mu_);
            cv_.wait_for(lk, opts_.period, [&] { return stop_ || wake_; });
            if (stop_) return;
            wake_ = false;
        }
        Write(/*last=*/false);
    }
}

void IdentityReporter::Wake() {
    {
        std::lock_guard lk(mu_);
        wake_ = true;
    }
    cv_.notify_all();
}

void IdentityReporter::StopWorker() {
    if (!worker_.joinable()) return;
    {
        std::lock_guard lk(mu_);
        stop_ = true;
    }
    cv_.notify_all();
    worker_.join();
}

bool IdentityReporter::Finish(std::chrono::milliseconds limit) {
    StopWorker();
    const auto end = std::chrono::steady_clock::now() + limit;
    while (!Write(/*last=*/true)) {
        if (std::chrono::steady_clock::now() + kRetry > end) return false;
        std::this_thread::sleep_for(kRetry);
    }
    return true;
}

}  // namespace kvcache::node::cluster
