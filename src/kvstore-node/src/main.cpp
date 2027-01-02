// kvstore-node entrypoint.
//
// Phase M-1 scope: bind the NodeData gRPC service (LLD §3) onto the
// container's grpc port. The agent talks to the binary through this
// service. The KV bytes flow over gRPC too, or over NIXL.
//
// What this binary does today:
//
//   1. Parses --config / --grpc-port / --metrics-port flags. The
//      operator-emitted ConfigMap path is stored for future use; the
//      consumer isn't wired yet (Phase M-2 reads it).
//   2. Opens a kv_ctx_t for the "default" tenant — the agent's
//      auth context is bound at ctx-open time inside libkvcache.
//      For Phase M-1 we use a single default ctx for all RPCs.
//   3. Starts a NodeData gRPC server bound to the grpc port and a
//      NodeRuntime running the metrics / healthz HTTP server on
//      the metrics port. NodeRuntime is told to skip the grpc-port
//      placeholder so the grpc::Server can claim it.
//   4. Blocks on SIGTERM (K8s pod evict) / SIGINT (Ctrl-C).
//
// Builds without grpc still produce a working binary — the grpc
// section is gated on KVCACHE_HAVE_GRPC. Without grpc the binary
// falls back to the L-1 accept-and-close placeholder (pods still
// pass readiness; the agent just can't talk to it).
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "cluster/etcd_client.h"
#include "metrics.h"
#include "runtime/cache_size.h"
#include "runtime/node_runtime.h"
// A10 — Regulated Mode flag plumbing (Task 3).
#include "runtime/regulated_flags.h"
#include "security/boundary_deny_observer.h"
#include "security/boundary_guard.h"
#include "security/boundary_policy_builder.h"
#include "security/mtls.h"
#include "tier/cold_tier.h"
#include "tier/guarded_transport.h"

#if defined(KVCACHE_HAVE_GRPC)
#include "cluster/bloom_publisher.h"
#include "cluster/identity_reporter.h"
#include "cluster/identity_watcher.h"
#include "cluster/node_directory.h"
#include "cluster/node_registrar.h"
#include "kvcache/kv_abi.h"
#include "grpc/grpc_server.h"
#include "grpc/node_data_service.h"
#include "security/identity_check.h"
#include "security/identity_gate.h"
#include "session/agent_state_service.h"
#include "session/every.h"
#include "session/state_dir.h"
#include "routing/hrw.h"
#endif

namespace {

void Usage(const char* argv0) {
    std::fprintf(stderr,
        "usage: %s [--config PATH] [--grpc-port N] [--metrics-port N]\n"
        "       [--listen-address IPV4]  for both ports (default: 0.0.0.0, all)\n"
        "       [--tls-ca PEM] [--tls-cert PEM] [--tls-key PEM]\n"
        "       [--node-id ID --etcd-endpoints ep1,ep2 --advertise-host H]\n"
        "       [--regulated-mode] [--boundary-allow RULE ...]\n"
        "       [--cold-base-url URL]\n"
        "       [--state-dir DIR]\n"
        "       [--state-format 1|2]  of an empty DIR (default: 1). 2 is still in\n"
        "       development: a later version may not be able to read it\n"
        "       [--upgrade-state]  bring DIR from format 1 to 2. Make a backup first:\n"
        "       there is no way back once the node has written\n"
        "       [--old-blob-names FILE]  with a line \"<tenant><TAB><name>\" for each blob\n"
        "       that format 1 left, to give these an owner and a checksum\n"
        "       [--new-store-id]  only give DIR a new identity and end. Needed after\n"
        "       DIR was restored from a backup\n"
        "       [--drop-damaged-end]  only for a DIR that the node refuses because the\n"
        "       end of its log is damaged: give up what was there, give DIR a new\n"
        "       identity and end. Make a copy of DIR first\n"
        "       [--writer-idle-hours N]  how long a client can repeat a request whose\n"
        "       answer it has not got (default: 24). Needs format 2\n"
        "       [--only-listed-tenants]  only the identities of KVCACHE_CLUSTER_NAME in\n"
        "       etcd get in, and only to the data that they are listed for. Needs mTLS\n"
        "environment: KVCACHE_TLS_PEER_NAME, the name in the certificates of other\n"
        "       nodes (default: the address they advertise)\n"
        "       KVCACHE_KV_FORWARDING=off: register with etcd, but serve cached KV\n"
        "       from this node only (default: on)\n"
        "       KVCACHE_ETCD_CA: the CA of an https etcd (default: those of the system)\n"
        "       KVCACHE_ETCD_USER, KVCACHE_ETCD_PASSWORD_FILE: for an etcd with\n"
        "       authentication on\n"
        "       KVCACHE_CLUSTER_NAME: compare each request with the identities of this\n"
        "       KVCacheCluster in etcd, with mTLS only; nothing is refused without\n"
        "       --only-listed-tenants\n"
        "       KVCACHE_TENANT_LIST_MAX_AGE_SECONDS: how long the list counts after the\n"
        "       operator last said that it is the current one (default: no limit, not\n"
        "       with --only-listed-tenants)\n"
        "       KVCACHE_TIER_DRAM_BYTES: memory for cached KV (default: 64Mi)\n"
        "       KVCACHE_TIER_PINNED_BYTES: memory for cached KV that is being written\n"
        "       (default: 32Mi)\n"
        "       KVCACHE_MAX_ENTRY_BYTES: the largest cached entry (default: 4Mi). Each\n"
        "       write takes this much of KVCACHE_TIER_PINNED_BYTES\n",
        argv0);
}

bool TryFlag(int& i, int argc, char** argv,
              const char* flag, std::string* out) {
    if (std::strcmp(argv[i], flag) != 0) return false;
    if (i + 1 >= argc) return false;
    *out = argv[i + 1];
    ++i;
    return true;
}

// The domain in spiffe://<domain>/node/<id>, the ID in this certificate. Empty if it is
// not that of a node.
std::string DomainOfNode(const std::string& cert_path) {
    using kvcache::node::security::MtlsRegistry;
    std::ostringstream pem;
    pem << std::ifstream(cert_path).rdbuf();
    const auto cert = MtlsRegistry::ParsePem(pem.str());
    if (!cert) return {};
    const auto id = MtlsRegistry::VerifyInternalPeer(*cert, /*required_trust_domain=*/{});
    return id && id->kind == MtlsRegistry::WorkloadKind::kNode ? id->trust_domain : std::string();
}

}  // namespace

int Run(int argc, char** argv) {
    kvcache::node::runtime::NodeRuntime::Options o;
    std::string grpc_port_s    = "7000";
    std::string metrics_port_s = "9090";
    // mTLS paths — the operator-emitted StatefulSet passes the trio
    // because Phase H-3 wired a self-signed Secret into the pod spec.
    // All three or none: GrpcServer refuses an incomplete set.
    std::string tls_ca, tls_cert, tls_key;
    // Phase Q-1 — cluster identity / discovery flags. Empty values
    // mean "single-node mode" (no etcd registration, no fan-out); the
    // binary still works for tests that don't need clustering.
    std::string node_id, etcd_endpoints, advertise_host;
    // A10 — Regulated Mode flags (Task 3).
    //   --regulated-mode          : activate the boundary gate (R4: off by default)
    //   --boundary-allow <rule>   : repeatable; operator allowlist (host glob / CIDR)
    //   --cold-base-url <url>     : cold-tier object-store base URL (used to derive
    //                               the kColdTier egress sink for the startup gate)
    kvcache::node::runtime::RegulatedFlags reg_flags;
    std::string cold_base_url;
    std::string state_dir;  // M1 — agentstate.v1 durability
    std::string state_format = "1", old_blob_names, writer_idle_hours = "24";
    bool        upgrade_state = false, new_store_id = false, drop_damaged_end = false;
    // A flag, so that a node too old to know it does not start and let everybody in.
    bool only_listed = false;
    for (int i = 1; i < argc; ++i) {
        if (TryFlag(i, argc, argv, "--config",          &o.config_path)) continue;
        if (TryFlag(i, argc, argv, "--grpc-port",       &grpc_port_s))   continue;
        if (TryFlag(i, argc, argv, "--metrics-port",    &metrics_port_s)) continue;
        if (TryFlag(i, argc, argv, "--listen-address",  &o.bind_host))    continue;
        if (TryFlag(i, argc, argv, "--tls-ca",          &tls_ca))   continue;
        if (TryFlag(i, argc, argv, "--tls-cert",        &tls_cert)) continue;
        if (TryFlag(i, argc, argv, "--tls-key",         &tls_key))  continue;
        if (TryFlag(i, argc, argv, "--node-id",         &node_id))          continue;
        if (TryFlag(i, argc, argv, "--etcd-endpoints",  &etcd_endpoints))   continue;
        if (TryFlag(i, argc, argv, "--advertise-host",  &advertise_host))   continue;
        if (std::strcmp(argv[i], "--only-listed-tenants") == 0) {
            only_listed = true;
            continue;
        }
        // A10 — parse boundary flags.
        if (std::strcmp(argv[i], "--regulated-mode") == 0) {
            reg_flags.enabled = true;
            continue;
        }
        {
            std::string rule;
            if (TryFlag(i, argc, argv, "--boundary-allow", &rule)) {
                reg_flags.allow_rules.push_back(std::move(rule));
                continue;
            }
        }
        if (TryFlag(i, argc, argv, "--cold-base-url",   &cold_base_url))    continue;
        if (TryFlag(i, argc, argv, "--state-dir",       &state_dir))        continue;
        if (TryFlag(i, argc, argv, "--state-format",    &state_format))     continue;
        if (TryFlag(i, argc, argv, "--old-blob-names",  &old_blob_names))   continue;
        if (TryFlag(i, argc, argv, "--writer-idle-hours", &writer_idle_hours)) continue;
        if (std::strcmp(argv[i], "--upgrade-state") == 0) {
            upgrade_state = true;
            continue;
        }
        if (std::strcmp(argv[i], "--new-store-id") == 0) {
            new_store_id = true;
            continue;
        }
        if (std::strcmp(argv[i], "--drop-damaged-end") == 0) {
            drop_damaged_end = true;
            continue;
        }
        if (std::strcmp(argv[i], "-h") == 0 ||
            std::strcmp(argv[i], "--help") == 0) {
            Usage(argv[0]);
            return 0;
        }
        std::fprintf(stderr, "unknown arg: %s\n", argv[i]);
        Usage(argv[0]);
        return 2;
    }
    if (state_format != "1" && state_format != "2") {
        std::fprintf(stderr, "kvstore-node: --state-format is '%s', not 1 or 2\n", state_format.c_str());
        return 2;
    }
    char*        end        = nullptr;
    const double idle_hours = std::strtod(writer_idle_hours.c_str(), &end);
    if (writer_idle_hours.empty() || *end != '\0' || !(idle_hours > 0 && idle_hours <= 1e6)) {
        std::fprintf(stderr, "kvstore-node: --writer-idle-hours is '%s', not a number of hours\n", writer_idle_hours.c_str());
        return 2;
    }
    if (state_dir.empty() && (upgrade_state || new_store_id || drop_damaged_end || !old_blob_names.empty())) {
        std::fprintf(stderr,
            "kvstore-node: --upgrade-state, --old-blob-names, --new-store-id and --drop-damaged-end\n"
            "need --state-dir\n");
        return 2;
    }
    if (new_store_id && drop_damaged_end) {
        std::fprintf(stderr, "kvstore-node: --drop-damaged-end also does what --new-store-id does\n");
        return 2;
    }
#if defined(KVCACHE_HAVE_GRPC)
    if (new_store_id || drop_damaged_end) {
        using kvcache::node::session::StateDir;
        const char* flag = new_store_id ? "--new-store-id" : "--drop-damaged-end";
        std::string serr;
        const auto  id = new_store_id ? StateDir::NewStoreId(state_dir, &serr) : StateDir::DropDamagedEnd(state_dir, &serr);
        if (!id) {
            std::fprintf(stderr, "kvstore-node: %s: %s\n", flag, serr.c_str());
            return 1;
        }
        std::fprintf(stderr, "kvstore-node: %s has the store id %s now. Start the node without %s\n",
                     state_dir.c_str(), id->c_str(), flag);
        return 0;
    }
#endif
    if (!tls_ca.empty() && !tls_cert.empty() && !tls_key.empty()) {
        std::fprintf(stderr,
            "kvstore-node: mTLS configured (ca=%s cert=%s key=%s)\n",
            tls_ca.c_str(), tls_cert.c_str(), tls_key.c_str());
    }
    // Not a flag: a node that does not know it must still start when the chart
    // or the operator is newer.
    bool forward_kv = true;
    if (const char* v = std::getenv("KVCACHE_KV_FORWARDING")) {
        forward_kv = std::strcmp(v, "off") != 0;
        if (forward_kv && std::strcmp(v, "on") != 0) {
            std::fprintf(stderr, "kvstore-node: KVCACHE_KV_FORWARDING is '%s', not on or off\n", v);
            return 2;
        }
    }
    const char* cluster_name = std::getenv("KVCACHE_CLUSTER_NAME");
    std::chrono::seconds list_max_age{0};
    if (const char* v = std::getenv("KVCACHE_TENANT_LIST_MAX_AGE_SECONDS"); v && *v) {
        char* end = nullptr;
        list_max_age = std::chrono::seconds(std::strtol(v, &end, 10));
        if (*end || list_max_age.count() < 1 || list_max_age > std::chrono::hours(24)) {
            std::fprintf(stderr, "kvstore-node: KVCACHE_TENANT_LIST_MAX_AGE_SECONDS is '%s', not a number of "
                                 "seconds from 1 to 86400\n", v);
            return 2;
        }
    }
    std::string trust_domain;  // of the nodes that pass cached KV on to this one
    if (only_listed) {
        std::string missing;
        if (forward_kv) trust_domain = DomainOfNode(tls_cert);
        if (tls_ca.empty() || tls_cert.empty() || tls_key.empty()) {
            missing = "--tls-ca, --tls-cert and --tls-key";
        } else if (node_id.empty() || etcd_endpoints.empty() || advertise_host.empty()) {
            missing = "--node-id, --etcd-endpoints and --advertise-host";
        } else if (!cluster_name || !*cluster_name) {
            missing = "KVCACHE_CLUSTER_NAME";
        } else if (list_max_age.count() == 0) {
            missing = "KVCACHE_TENANT_LIST_MAX_AGE_SECONDS";
        } else if (const char* v = std::getenv("KVCACHE_NIXL_BACKEND"); v && *v && std::strcmp(v, "loopback") != 0) {
            missing = "KVCACHE_NIXL_BACKEND=loopback: the other memory transports do not ask who "
                      "connects";
        } else if (forward_kv && trust_domain.empty()) {
            missing = "a certificate with the ID spiffe://<domain>/node/<id> to pass cached KV on "
                      "to other nodes, or KVCACHE_KV_FORWARDING=off";
        }
        if (!missing.empty()) {
            std::fprintf(stderr, "kvstore-node: --only-listed-tenants needs %s\n", missing.c_str());
            return 2;
        }
    }
    kvcache::node::runtime::CacheSize cache;
    if (std::string err; !kvcache::node::runtime::ReadCacheSize(
            [](const char* name) { return std::getenv(name); },
            kvcache::node::runtime::MemoryLimit(), &cache, &err)) {
        std::fprintf(stderr, "kvstore-node: %s\n", err.c_str());
        return 2;
    }
    std::fprintf(stderr,
        "kvstore-node: cached KV: %llu MiB of memory, %llu MiB for writes, entries up to %llu KiB\n",
        static_cast<unsigned long long>(cache.dram_bytes >> 20),
        static_cast<unsigned long long>(cache.write_buffer_bytes >> 20),
        static_cast<unsigned long long>(cache.max_entry_bytes >> 10));
    for (const char* name : {"KVCACHE_TIER_NVME_PATH", "KVCACHE_TIER_NVME_BYTES"}) {
        if (const char* v = std::getenv(name); v && *v) {
            std::fprintf(stderr,
                "kvstore-node: WARNING: %s has no effect: cached KV stays in memory, the "
                "NVMe tier is not connected yet\n", name);
        }
    }
    if (const char* v = std::getenv("KVCACHE_NIXL_BACKEND"); v && std::strcmp(v, "tcp") == 0) {
        std::fprintf(stderr,
            "kvstore-node: WARNING: the tcp memory transport (KVCACHE_NIXL_BACKEND) has no "
            "authentication and no encryption. Clients can do without it: NodeData.Write "
            "and Read carry cached KV over gRPC\n");
    }
    if (!cold_base_url.empty()) {
        std::fprintf(stderr,
            "kvstore-node: WARNING: --cold-base-url stores nothing: the cold tier is not "
            "connected yet\n");
    }
    o.grpc_port    = static_cast<uint16_t>(std::atoi(grpc_port_s.c_str()));
    o.metrics_port = static_cast<uint16_t>(std::atoi(metrics_port_s.c_str()));

    // ---- A10: Regulated Mode — assemble egress sinks + build shared guard ----
    //
    // Sinks: every statically-configured egress endpoint the node dials at runtime.
    //   * kColdTier  — the object-store URL supplied via --cold-base-url.
    //   * kEtcd      — every etcd address supplied via --etcd-endpoints.
    // A URL without a readable host goes in with an empty one, which the gate
    // refuses.
    // Additional seams (telemetry exporter, gRPC peer dials, replication) follow
    // the same pattern; add their Endpoints here when those flags land.
    std::vector<kvcache::node::security::Endpoint> egress_sinks;
    if (!cold_base_url.empty()) {
        uint16_t cold_port = 0;
        std::string cold_host = kvcache::node::tier::HostFromUrl(cold_base_url, &cold_port);
        egress_sinks.push_back({.host    = std::move(cold_host),
                                .port    = cold_port,
                                .purpose = kvcache::node::security::Purpose::kColdTier});
    }
    for (const std::string& url :
         kvcache::node::cluster::HttpEtcdClient::SplitEndpoints(etcd_endpoints)) {
        uint16_t etcd_port = 0;
        std::string etcd_host = kvcache::node::tier::HostFromUrl(url, &etcd_port);
        egress_sinks.push_back({.host    = std::move(etcd_host),
                                .port    = etcd_port,
                                .purpose = kvcache::node::security::Purpose::kEtcd});
    }

    auto reg_cfg = kvcache::node::runtime::BuildRegulatedModeConfig(reg_flags, egress_sinks);
    o.regulated  = reg_cfg;   // Task 2 seam: startup gate reads this in NodeRuntime ctor.

    // Build the shared guard + deny observer when Regulated Mode is active.
    // Both are injected into every guarded egress seam (Task 1 cold-tier transport,
    // and any future per-dial seam that wraps its own transport).
    std::shared_ptr<const kvcache::node::security::BoundaryGuard> guard;
    kvcache::node::tier::GuardedHttpTransport::DenyObserver deny_obs;
    if (reg_cfg.enabled) {
        guard = std::make_shared<kvcache::node::security::BoundaryGuard>(
            kvcache::node::security::BuildPolicy(reg_cfg.allow_rules, /*default_deny=*/true));
        // MakeBoundaryDenyObserver: pass {} for the metric-increment lambda (wire
        // the real counter from the metrics::Registry when main owns one) and
        // nullptr for the AuditLog (wire the real log here when main owns one).
        deny_obs = kvcache::node::security::MakeBoundaryDenyObserver(
            /*incr_metric=*/{}, /*audit=*/nullptr);
        std::fprintf(stderr,
            "kvstore-node: regulated-mode ON (%zu allow-rules, %zu sinks)\n",
            reg_cfg.allow_rules.size(), reg_cfg.configured_sinks.size());
    }

    // Task 1 seam: when a cold tier is constructed directly by this binary
    // (e.g., via TierManager::Create), populate its guard + deny_observer fields
    // from the shared objects built above.  Today main.cpp routes the cold tier
    // through the C ABI (kv_ctx_open → HeadlessNode → TierManager); the direct
    // wiring below is the seam that future phases will connect to.
    kvcache::node::tier::ColdTierOptions cold_opts;
    if (!cold_base_url.empty()) {
        cold_opts.type           = "native-rest";
        cold_opts.rest.base_url  = cold_base_url;
    }
    cold_opts.guard         = guard;      // nullptr when regulated-mode is off
    cold_opts.deny_observer = deny_obs;   // empty when regulated-mode is off
    // (cold_opts is fully wired for when CreateColdTier / TierManager::Create is
    // called directly from this binary; currently unused because the C ABI path
    // owns the TierManager.)
    (void)cold_opts;  // suppress unused-variable warning until the seam is connected
    // ---- end A10 wiring ----

    std::fprintf(stderr,
        "kvstore-node: starting (config=%s grpc=%u metrics=%u)\n",
        o.config_path.c_str(), o.grpc_port, o.metrics_port);

#if defined(KVCACHE_HAVE_GRPC)
    o.skip_grpc_listener = true;  // GrpcServer below has that port
#endif
    // The startup gate and the metrics port. First, so that a node that must
    // not start has served nobody, opened no data and not talked to etcd.
    kvcache::node::runtime::NodeRuntime rt(o);
    if (!rt.Ok()) {
        std::fprintf(stderr, "kvstore-node: %s\n", rt.error().c_str());
        return 1;
    }

#if defined(KVCACHE_HAVE_GRPC)
    // Open a default kv_ctx_t for the agent — Phase M-2 will cache one
    // per (tenant, model) keyed off the request fields. The default
    // tenant_id / model_id are placeholders today.
    kv_ctx_config_t cfg{};
    cfg.abi_version    = KVCACHE_ABI_VERSION;
    cfg.agent_endpoint = nullptr;
    cfg.tenant_id      = "kvstore-node-default";
    cfg.model_id       = "kvstore-node-default";
    cfg.flags          = 0;
    kvcache::node::runtime::GiveBackLargeBlocks();
    // The first open decides the sizes for every later one.
    kv_ctx_tuning_t tuning{};
    tuning.pinned_pool_bytes   = cache.write_buffer_bytes;
    tuning.pinned_slot_bytes   = cache.max_entry_bytes;
    tuning.dram_capacity_bytes = cache.dram_bytes;
    cfg.tuning = &tuning;
    kv_ctx_t* ctx = nullptr;
    if (const int rc = kv_ctx_open(&cfg, &ctx); rc != 0 || !ctx) {
        std::fprintf(stderr,
            "kvstore-node: kv_ctx_open failed (status=%d)\n", rc);
        return 1;
    }

    kvcache::node::grpc_server::NodeDataServiceImpl svc(ctx);
    // TODO(A9 multi-cluster follow-on): wire SetReplicaFetchBackend to the
    // in-process HeadlessNode; blocked by dylib hidden visibility —
    // HeadlessNode::Active() / ::ReplicaFetch() are compiled into libkvcache
    // with CXX_VISIBILITY_PRESET hidden and are unreachable from this TU.
    // Fix: add a wiring TU that compiles headless_node.cpp directly (not
    // via the dylib) into kvstore-node, or export a thin C-ABI shim.
    // Tracked with the deferred cross-cluster E2E.
    // Until wired, ReplicaFetch returns INTERNAL "no backend installed".
    kvcache::node::grpc_server::GrpcServer::Options grpc_opts;
    grpc_opts.bind_host         = o.bind_host;
    grpc_opts.port              = o.grpc_port;
    grpc_opts.tls_ca_pem_path   = tls_ca;
    grpc_opts.tls_cert_pem_path = tls_cert;
    grpc_opts.tls_key_pem_path  = tls_key;
    // M1 — agentstate.v1 (items, records, blobs) on the same listener.
    // Durable under --state-dir; in memory only without it.
    if (state_dir.empty()) {
        std::fprintf(stderr, "kvstore-node: --state-dir not set; agent state is in memory only\n");
    }
    kvcache::node::session::StateDirOptions state_opts;
    if (state_format == "2") state_opts.create = kvcache::node::session::LogFormat::kV2;
    state_opts.upgrade        = upgrade_state;
    state_opts.old_blob_names = old_blob_names;
    std::string serr;
    const auto  state = kvcache::node::session::StateDir::Open(state_dir, state_opts, &serr);
    if (!state) {
        std::fprintf(stderr, "kvstore-node: agent state: %s\n", serr.c_str());
        kv_ctx_close(ctx);
        return 1;
    }
    for (const auto& note : state->notes) std::fprintf(stderr, "kvstore-node: %s\n", note.c_str());
    kvcache::node::session::AgentStateServiceImpl agent_state(*state);
    const auto idle = std::chrono::milliseconds(static_cast<int64_t>(idle_hours * 3600 * 1000));
    const kvcache::node::session::Every forget_what_is_old(std::chrono::minutes(10), [&state, idle] {
        std::string err;
        const auto  n = state->sessions->DropIdleWriters(idle, &err);
        if (n > 0) std::fprintf(stderr, "kvstore-node: %zu writers of sessions were idle and are forgotten\n", n);
        if (!err.empty()) std::fprintf(stderr, "kvstore-node: idle writers: %s\n", err.c_str());
        if (!state->deleted) return;
        const auto deleted = state->deleted->Forget(idle, &err);
        if (deleted > 0) std::fprintf(stderr, "kvstore-node: %zu names of deleted blobs are forgotten\n", deleted);
        if (!err.empty()) std::fprintf(stderr, "kvstore-node: deleted blobs: %s\n", err.c_str());
    });
    if (!tls_ca.empty() && !tls_cert.empty() && !tls_key.empty()) {
        // The listener requires client certs: take the tenant from them.
        agent_state.EnableCertTenant(nullptr);
    }

    // ---- Phase Q-1: optional cluster registration + fan-out, part 1 --
    // Calls arrive as soon as `grpc` exists, and the service reads what is
    // set here without a lock. So nothing may be set later. Declared before
    // `grpc`, so that these outlive the last call.
    std::unique_ptr<kvcache::node::cluster::HttpEtcdClient> etcd;
    std::unique_ptr<kvcache::node::routing::HrwRing>        ring;
    std::unique_ptr<kvcache::node::cluster::NodeDirectory>  directory;
    std::unique_ptr<kvcache::node::cluster::NodeRegistrar>  registrar;
    std::unique_ptr<kvcache::node::cluster::BloomPublisher> publisher;
    if (!node_id.empty() && !etcd_endpoints.empty() && !advertise_host.empty()) {
        kvcache::node::cluster::HttpEtcdClient::Options eo;
        eo.endpoint = etcd_endpoints;
        eo.UseEnvironment();
        // The in-cluster etcd StatefulSet may still be pulling its image when
        // this pod starts. Serve meanwhile; the registrar, the directory and
        // the publisher each keep trying until etcd is there.
        eo.require_reply = false;
        std::string eerr;
        etcd = kvcache::node::cluster::HttpEtcdClient::Create(eo, &eerr);
        if (!etcd && only_listed) {
            std::fprintf(stderr, "kvstore-node: --etcd-endpoints: %s\n", eerr.c_str());
            kv_ctx_close(ctx);
            return 1;
        }
        if (!etcd) {
            std::fprintf(stderr, "kvstore-node: --etcd-endpoints: %s; running single-node\n",
                         eerr.c_str());
        }
    }

    // What would happen if only the list of tenants counted. With only_listed that is
    // what happens; until the list has been read, nobody gets in.
    const auto  identities_owner = std::make_shared<kvcache::node::security::MtlsRegistry>();
    auto&       identities       = *identities_owner;
    const kvcache::node::security::IdentityGate               gate(&identities, list_max_age);
    std::unique_ptr<kvcache::node::security::IdentityCheck>   identity_check;
    std::unique_ptr<kvcache::node::cluster::IdentityReporter> identity_reporter;
    std::unique_ptr<kvcache::node::cluster::IdentityWatcher>  identity_watcher;
    if (only_listed) {
        agent_state.SetIdentityGate(&gate);
        svc.SetIdentityGate(&gate, trust_domain);
        // Until then this node lets nobody in, so the next one should not restart yet.
        rt.SetReady([identities_owner, list_max_age] {
            return kvcache::node::security::IdentityGate(identities_owner.get(), list_max_age).HasCurrentList();
        });
    }
    if (etcd && cluster_name && *cluster_name &&
        !tls_ca.empty() && !tls_cert.empty() && !tls_key.empty()) {
        const auto log = [](const std::string& line) {
            std::fprintf(stderr, "kvstore-node: %s\n", line.c_str());
        };
        identity_check = std::make_unique<kvcache::node::security::IdentityCheck>(&identities, log, only_listed);
        kvcache::node::cluster::IdentityReporter::Options so;
        so.cluster        = cluster_name;
        so.node_id        = node_id;
        so.log            = log;
        identity_reporter = std::make_unique<kvcache::node::cluster::IdentityReporter>(
            *etcd, *identity_check, so);
        kvcache::node::cluster::IdentityWatcher::Options io;
        io.cluster = cluster_name;
        io.log     = log;
        io.node_id = node_id;
        io.max_age     = list_max_age;
        io.only_listed = only_listed;
        if (list_max_age.count() > 0) {
            kvcache::metrics::Registry::Default().RegisterScrapeHook([identities_owner](std::string& out) {
                using kvcache::node::security::BootClock;
                const auto since = identities_owner->List().confirmed;
                out += "# HELP kvcache_identity_list_age_seconds Time since the list of tenants of this node was "
                       "last known to be the current one. +Inf: it never was.\n"
                       "# TYPE kvcache_identity_list_age_seconds gauge\n"
                       "kvcache_identity_list_age_seconds ";
                out += since == BootClock::time_point::min()
                           ? "+Inf"
                           : std::to_string(std::chrono::duration<double>(BootClock::now() - since).count());
                out += '\n';
            });
        }
        io.changed = [&check = *identity_check, &reporter = *identity_reporter, &identities] {
            check.ListChanged();
            reporter.Wake();
            std::fprintf(stderr, "kvstore-node: identity check: list of tenants, version %llu\n",
                         static_cast<unsigned long long>(identities.List().version));
        };
        identity_watcher = std::make_unique<kvcache::node::cluster::IdentityWatcher>(
            *etcd, identities, io);
        agent_state.SetIdentityCheck(identity_check.get());
        svc.SetIdentityCheck(identity_check.get());
        std::fprintf(stderr,
            only_listed ? "kvstore-node: identity check: only whom %s names gets in\n"
                        : "kvstore-node: identity check: comparing requests with %s; nothing is refused\n",
            identity_watcher->ListKey().c_str());
    }
    if (etcd && forward_kv) {
        ring      = std::make_unique<kvcache::node::routing::HrwRing>();
        directory = std::make_unique<kvcache::node::cluster::NodeDirectory>(etcd.get(), ring.get());
        svc.EnableForwarding(node_id, ring.get(), directory.get());
        std::fprintf(stderr, "kvstore-node: cross-node Lookup fan-out enabled\n");

        // Phase N-2 — dial peers with the TLS material the server listens
        // with, so that forwarding is encrypted and mutually authenticated.
        if (!tls_ca.empty() && !tls_cert.empty() && !tls_key.empty()) {
            std::string terr;
            auto creds = kvcache::node::grpc_server::PeerCredentials(
                tls_ca, tls_cert, tls_key, grpc_opts.tls_refresh_sec, &terr);
            if (!creds) {
                std::fprintf(stderr, "kvstore-node: %s\n", terr.c_str());
                kv_ctx_close(ctx);
                return 1;
            }
            // Not a flag: a node that does not know it must still start when
            // the operator is newer.
            const char* peer_name = std::getenv("KVCACHE_TLS_PEER_NAME");
            svc.EnableMtlsClient(std::move(creds), peer_name ? peer_name : "");
            std::fprintf(stderr, "kvstore-node: peer-stub mTLS enabled\n");
        }

        // Phase K-8 — bloom sketch, under the registrar's lease so that it
        // disappears with the node.
        kvcache::node::cluster::BloomPublisher::Options bo;
        bo.node_id = node_id;
        bo.lease   = [&registrar] { return registrar->Lease(); };  // set before Start()
        publisher  = std::make_unique<kvcache::node::cluster::BloomPublisher>(etcd.get(), bo);
        svc.EnableSketchPublishing(publisher.get());
        std::fprintf(stderr, "kvstore-node: bloom-sketch fan-out enabled\n");
    }

    kvcache::node::grpc_server::GrpcServer grpc(
        grpc_opts, std::vector<::grpc::Service*>{&svc, &agent_state});
    if (!grpc.Ok()) {
        std::fprintf(stderr, "kvstore-node: grpc: %s\n", grpc.error().c_str());
        kv_ctx_close(ctx);
        return 1;
    }
    std::fprintf(stderr, "kvstore-node: grpc tls=%s\n",
                  grpc.TlsEnabled() ? "on" : "off");
    if (!grpc.TlsEnabled() && grpc_opts.bind_host != "127.0.0.1") {
        std::fprintf(stderr,
            "kvstore-node: WARNING: gRPC is plaintext on %s:%u and agentstate.v1 "
            "trusts the tenant named in each request; anyone who can reach this "
            "port can read or erase any tenant's state. Use --tls-ca/--tls-cert/"
            "--tls-key, or --listen-address 127.0.0.1 on a single trusted machine.\n",
            grpc_opts.bind_host.c_str(), static_cast<unsigned>(grpc.BoundPort()));
    }

    // ---- Phase Q-1: optional cluster registration, part 2 ------------
    // These may wait for etcd, so the node serves already.
    if (etcd) {
        std::string cerr;
        if (directory && !directory->Start(&cerr)) {
            std::fprintf(stderr, "kvstore-node: directory start failed: %s\n", cerr.c_str());
        }
        kvcache::node::cluster::NodeRegistrar::Options ro;
        ro.node_id        = node_id;
        ro.advertise_host = advertise_host;
        ro.grpc_port      = grpc.BoundPort();
        registrar = std::make_unique<kvcache::node::cluster::NodeRegistrar>(etcd.get(), ro);
        if (!registrar->Start(&cerr)) {
            std::fprintf(stderr, "kvstore-node: node registrar failed: %s\n", cerr.c_str());
            registrar.reset();
        } else if (registrar->Lease() != kvcache::node::cluster::kNoLease) {
            std::fprintf(stderr, "kvstore-node: registered as '%s' at %s:%u\n",
                         node_id.c_str(), advertise_host.c_str(), grpc.BoundPort());
        }
        if (identity_watcher) {
            identity_reporter->Start();  // first: then nothing is compared by a process that nobody knows of
            identity_watcher->Start();
        }
        if (registrar && publisher && !publisher->Start(&cerr)) {
            std::fprintf(stderr, "kvstore-node: bloom publisher start failed: %s\n",
                         cerr.c_str());
        }
    }
    const uint16_t grpc_port = grpc.BoundPort();
#else
    const uint16_t grpc_port = rt.GrpcPort();
#endif

    rt.Start();
    std::fprintf(stderr,
        "kvstore-node: listening (grpc=%u metrics=%u); SIGTERM to stop\n",
        grpc_port, rt.MetricsPort());
    const int sig = rt.Wait();
    std::fprintf(stderr, "kvstore-node: stopped (signal=%d)\n", sig);

#if defined(KVCACHE_HAVE_GRPC)
    // Tear down in reverse order. Registrar.Stop revokes the etcd
    // lease so peers stop routing to us within the next watch tick;
    // directory.Stop cancels the watcher; then the gRPC server.
    if (registrar)  registrar->Stop();
    if (directory)  directory->Stop();
    if (identity_watcher) identity_watcher->Stop();
    grpc.Stop();
    if (identity_reporter && !identity_reporter->Finish(std::chrono::seconds(3))) {
        std::fprintf(stderr, "kvstore-node: identity check: the last report is not written\n");
    }
    kv_ctx_close(ctx);
#endif
    return 0;
}

int main(int argc, char** argv) {
    const int rc = Run(argc, argv);
    // Everything is stopped, closed and synced here. Leave without the exit
    // handlers of libraries: gRPC threads that are still ending use the state
    // that OpenSSL frees there, which crashed the process now and then.
    std::fflush(nullptr);
    std::_Exit(rc);
}
