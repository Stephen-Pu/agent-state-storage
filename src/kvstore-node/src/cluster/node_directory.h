// Phase Q-1 — etcd-driven view of the cluster's live nodes.
//
// On Start the directory does a one-shot GetPrefix to seed the table,
// then opens a Watch on the same prefix. Every PUT becomes an upsert,
// every DELETE (or lease-expiry, which etcd surfaces as DELETE) drops
// the entry. The HrwRing is refreshed from the table after each mutation.
//
// Lookup paths (and any other RPC handler that needs to know "who owns
// this key?") query Primary() / endpoint_for(). Threading model:
//
//   * Mutations land on the Watch dispatcher thread inside the etcd
//     client. We serialise table updates under `mu_` and rebuild the
//     HrwRing's node set inline.
//   * Reads hold `mu_` briefly to copy out the snapshot they need;
//     because the table is tiny (a handful of nodes) this is cheap.
//
// The directory does NOT itself initiate any gRPC connections — that
// is the forwarding layer's job (see node_data_service.cpp).
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <string>
#include <memory>
#include <span>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cluster/etcd_client.h"
#include "routing/bloom_sketch.h"
#include "routing/hrw.h"

namespace kvcache::node::cluster {

struct NodeEndpoint {
    std::string host;
    uint16_t    grpc_port = 0;
    // "host:port" — precomputed because the forwarding layer reads it
    // on every fan-out hop.
    std::string dial_target;
};

class NodeDirectory {
   public:
    struct Options {
        std::string key_prefix = "/kvcache/nodes/";
        // Phase K-3 — the etcd key the CP leader writes the
        // ClusterView snapshot to. When this key is present, the
        // directory adopts the snapshot wholesale (atomic table
        // replace). The /kvcache/nodes/ prefix watch stays armed in
        // parallel so the table keeps converging when no leader has
        // published yet (or the leader's lease expired mid-failover).
        // Empty disables the ClusterView path entirely.
        std::string view_key = "/kvcache/cluster/view";
        // Phase K-5 — prefix the directory watches for peer
        // bloom-sketch publications. Each entry is a BloomPublisher
        // blob (header + bit array). Empty disables the sketch path.
        std::string sketch_prefix = "/kvcache/sketches/";
        // How long to wait before reading again what etcd did not return.
        std::chrono::milliseconds retry_period{1000};
    };

    NodeDirectory(IEtcdClient* etcd, routing::HrwRing* ring);
    NodeDirectory(IEtcdClient* etcd, routing::HrwRing* ring, Options opts);
    ~NodeDirectory();

    NodeDirectory(const NodeDirectory&)            = delete;
    NodeDirectory& operator=(const NodeDirectory&) = delete;

    // Reads the current state and follows its changes. What etcd does not
    // return now is read later. Returns false if nothing can be watched.
    bool Start(std::string* err);
    void Stop();

    // Snapshot of current node ids — sorted for deterministic iteration.
    std::vector<std::string> NodeIds() const;

    // Resolve a node id to its dial target. Returns nullopt if unknown.
    std::optional<NodeEndpoint> Resolve(const std::string& node_id) const;

    std::size_t NodeCount() const noexcept;

    // Phase K-5 — query a peer's published bloom sketch. Returns
    // false when (a) we have no sketch from `node_id` (the peer
    // hasn't published yet, or its lease expired), or (b) the
    // sketch says it doesn't have the key. Returns true if the
    // peer's sketch says "I MIGHT have it" — false positives are
    // tolerable; the caller routes a probe to that peer and
    // verifies with a real Lookup.
    bool PeerMaybeHas(const std::string& node_id,
                       std::span<const uint8_t> key) const;

    // Number of peers whose sketch we have observed. Useful for
    // tests + metrics.
    std::size_t SketchCount() const noexcept;

   private:
    enum class Source { kNodes, kView, kSketches };
    struct Event {
        Source     source;
        WatchEvent ev;
    };

    // Subscribes; the callback only queues the event for the worker.
    WatchHandle Subscribe(Source source, const std::string& prefix);
    // Applies events in order, and reads again what could not be read before.
    // The only thread that talks to etcd after Start(). No call to etcd is made
    // with `mu_` held, so a slow etcd does not hold up lookups.
    void WorkerLoop();
    void Apply(const Event& e);
    // Opens or closes the subscription to the node prefix, and reads what is
    // still missing. Returns false if something could not be read.
    bool CatchUp();
    // Subscribe first, then read: a change in between is seen by one of the two.
    bool ReadNodes();
    bool ReadView();
    bool ReadSketches();

    void OnNode(const WatchEvent& ev);
    void OnView(const WatchEvent& ev);
    void OnSketch(const WatchEvent& ev);
    void ApplySketch(const std::string& node_id, const std::string& blob);
    // Replaces the table with the membership in a ClusterView. Ignores a view
    // that is stale or malformed.
    void ApplyView(const std::string& json);
    void ReplaceTable(std::unordered_map<std::string, NodeEndpoint> table);
    // Re-build the HrwRing's node set from the current table. Caller
    // holds `mu_`.
    void RebuildRingLocked();

    IEtcdClient*      etcd_;
    routing::HrwRing* ring_;  // not owned
    Options           opts_;

    // ---- used by Start() and Stop(), and by the worker in between ----
    WatchHandle nodes_watch_    = 0;
    WatchHandle view_watch_     = 0;
    WatchHandle sketches_watch_ = 0;
    bool        read_nodes_     = false;  // still to be read
    bool        read_view_      = false;
    bool        read_sketches_  = false;
    // Phase K-3 — last ClusterView epoch we've applied. Stale or
    // re-ordered events (from leader churn) are dropped if their
    // epoch isn't greater than this. Reset to 0 on leader_id
    // change so a brand-new leader's epoch=1 always wins.
    std::string last_view_leader_;
    uint64_t    last_view_epoch_ = 0;
    // Phase K-4 — when true, the directory is driven by ClusterView events
    // alone, and the node prefix is not watched, to save etcd traffic. Flips
    // back to false when the view is deleted (leader lease expiry).
    bool view_active_ = false;

    std::mutex              queue_mu_;  // no other lock is taken while it is held
    std::condition_variable queue_cv_;
    std::deque<Event>       queue_;
    bool                    stop_ = false;
    std::thread             worker_;

    mutable std::mutex                            mu_;
    std::unordered_map<std::string, NodeEndpoint> table_;
    // Phase K-5 — per-peer sketches keyed by node_id. An AggregatedBloom has
    // its own mutex; `mu_` guards the map. Shared: a lookup may still use a
    // sketch that is being removed.
    std::unordered_map<std::string, std::shared_ptr<routing::AggregatedBloom>> sketches_;
    std::atomic<bool>                                                          running_{false};
};

}  // namespace kvcache::node::cluster
