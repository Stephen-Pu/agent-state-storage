// Phase Q-1 — NodeDirectory implementation.
#include "cluster/node_directory.h"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <thread>

#include "cluster/bloom_publisher.h"  // DecodeBloomSnapshot
#include "cluster/node_registrar.h"  // for Decode/EncodeNodeValue

namespace kvcache::node::cluster {

namespace {

std::string DialTarget(const std::string& host, uint16_t port) {
    return host + ":" + std::to_string(port);
}

std::string KeyToNodeId(const std::string& key, const std::string& prefix) {
    if (key.size() <= prefix.size() ||
        key.compare(0, prefix.size(), prefix) != 0) {
        return {};
    }
    return key.substr(prefix.size());
}

}  // namespace

NodeDirectory::NodeDirectory(IEtcdClient* etcd, routing::HrwRing* ring)
    : NodeDirectory(etcd, ring, Options{}) {}

NodeDirectory::NodeDirectory(IEtcdClient* etcd, routing::HrwRing* ring,
                              Options opts)
    : etcd_(etcd), ring_(ring), opts_(std::move(opts)) {}

NodeDirectory::~NodeDirectory() { Stop(); }

bool NodeDirectory::Start(std::string* err) {
    if (running_.exchange(true)) return true;
    if (!etcd_ || !ring_) {
        if (err) *err = "node_directory: null etcd or ring";
        running_.store(false);
        return false;
    }

    // Phase K-4 — ONE primary source of truth. If the CP leader has published a
    // ClusterView, adopt it and watch only the view. Otherwise follow the
    // /kvcache/nodes/ prefix; the first view that appears takes over.
    // Phase K-5 — peer bloom sketches are independent of both: they are routing
    // hints, not membership data.
    stop_          = false;
    read_view_     = !opts_.view_key.empty();
    read_nodes_    = true;
    read_sketches_ = !opts_.sketch_prefix.empty();
    CatchUp();
    if (nodes_watch_ == 0 && !view_active_) {
        if (err) *err = "node_directory: WatchPrefix failed";
        Stop();
        return false;
    }
    worker_ = std::thread([this] { WorkerLoop(); });
    return true;
}

void NodeDirectory::Stop() {
    if (!running_.exchange(false)) return;
    {
        std::lock_guard lk(queue_mu_);
        stop_ = true;
    }
    queue_cv_.notify_all();
    if (worker_.joinable()) worker_.join();
    for (WatchHandle* h : {&nodes_watch_, &view_watch_, &sketches_watch_}) {
        if (*h != 0) etcd_->Unwatch(*h);
        *h = 0;
    }
    std::lock_guard lk(queue_mu_);
    queue_.clear();
}

WatchHandle NodeDirectory::Subscribe(Source source, const std::string& prefix) {
    return etcd_->WatchPrefix(prefix, [this, source](const WatchEvent& ev) {
        // etcd clients may hold their own lock here, and take it in every call.
        {
            std::lock_guard lk(queue_mu_);
            queue_.push_back({source, ev});
        }
        queue_cv_.notify_all();
    });
}

void NodeDirectory::WorkerLoop() {
    for (;;) {
        const bool        complete = CatchUp();
        std::deque<Event> events;
        {
            std::unique_lock lk(queue_mu_);
            const auto       ready = [&] { return stop_ || !queue_.empty(); };
            if (complete) {
                queue_cv_.wait(lk, ready);
            } else {
                queue_cv_.wait_for(lk, opts_.retry_period, ready);
            }
            if (stop_) return;
            events.swap(queue_);
        }
        for (const Event& e : events) Apply(e);
    }
}

void NodeDirectory::Apply(const Event& e) {
    switch (e.source) {
        case Source::kNodes:    OnNode(e.ev); break;
        case Source::kView:     OnView(e.ev); break;
        case Source::kSketches: OnSketch(e.ev); break;
    }
}

bool NodeDirectory::CatchUp() {
    if (read_view_) read_view_ = !ReadView();
    if (view_active_) {
        read_nodes_ = false;
        if (nodes_watch_ != 0) etcd_->Unwatch(nodes_watch_);
        nodes_watch_ = 0;
    } else if (read_nodes_) {
        read_nodes_ = !ReadNodes();
    }
    if (read_sketches_) read_sketches_ = !ReadSketches();
    return !read_view_ && !read_nodes_ && !read_sketches_;
}

bool NodeDirectory::ReadNodes() {
    if (nodes_watch_ == 0) nodes_watch_ = Subscribe(Source::kNodes, opts_.key_prefix);
    if (nodes_watch_ == 0) return false;
    std::string err;
    const auto  kvs = etcd_->GetPrefix(opts_.key_prefix, &err);
    if (!err.empty()) return false;  // keep the nodes that are known
    std::unordered_map<std::string, NodeEndpoint> table;
    for (const auto& kv : kvs) {
        const std::string id = KeyToNodeId(kv.key, opts_.key_prefix);
        std::string       host;
        uint16_t          port = 0;
        if (id.empty() || !DecodeNodeValue(kv.value, &host, &port)) continue;
        table[id] = NodeEndpoint{host, port, DialTarget(host, port)};
    }
    ReplaceTable(std::move(table));
    return true;
}

bool NodeDirectory::ReadView() {
    if (view_watch_ == 0) view_watch_ = Subscribe(Source::kView, opts_.view_key);
    if (view_watch_ == 0) return false;
    std::string err;
    const auto  kv = etcd_->Get(opts_.view_key, &err);
    if (!kv) return err.empty();
    ApplyView(kv->value);
    return true;
}

bool NodeDirectory::ReadSketches() {
    if (sketches_watch_ == 0) sketches_watch_ = Subscribe(Source::kSketches, opts_.sketch_prefix);
    if (sketches_watch_ == 0) return false;
    std::string err;
    const auto  kvs = etcd_->GetPrefix(opts_.sketch_prefix, &err);
    if (!err.empty()) return false;
    for (const auto& kv : kvs) {
        const std::string id = KeyToNodeId(kv.key, opts_.sketch_prefix);
        if (!id.empty()) ApplySketch(id, kv.value);
    }
    return true;
}

// Phase K-5 — PUT installs a peer's sketch, DELETE drops it.
void NodeDirectory::OnSketch(const WatchEvent& ev) {
    const std::string node_id = KeyToNodeId(ev.kv.key, opts_.sketch_prefix);
    if (node_id.empty()) return;
    if (ev.type == WatchEventType::kDelete) {
        std::lock_guard lk(mu_);
        sketches_.erase(node_id);
        return;
    }
    ApplySketch(node_id, ev.kv.value);
}

void NodeDirectory::ApplySketch(const std::string& node_id, const std::string& blob) {
    routing::BloomParams params{0, 0};
    std::vector<uint8_t> bytes;
    if (!DecodeBloomSnapshot(blob, &params, &bytes)) return;
    std::lock_guard lk(mu_);
    auto&           sketch = sketches_[node_id];
    if (!sketch) sketch = std::make_shared<routing::AggregatedBloom>(params);
    sketch->Set(params, std::move(bytes));
}

bool NodeDirectory::PeerMaybeHas(const std::string& node_id,
                                   std::span<const uint8_t> key) const {
    // AggregatedBloom's own mutex handles the read. Our reference keeps the
    // sketch alive if the peer's entry is removed meanwhile.
    std::shared_ptr<routing::AggregatedBloom> sketch;
    {
        std::lock_guard lk(mu_);
        auto it = sketches_.find(node_id);
        if (it == sketches_.end()) return false;
        sketch = it->second;
    }
    return sketch->MaybeContains(key);
}

std::size_t NodeDirectory::SketchCount() const noexcept {
    std::lock_guard lk(mu_);
    return sketches_.size();
}

// Phase K-3 — incoming events on /kvcache/cluster/view. Delete is the
// signal that the leader's lease expired (or someone explicitly
// dropped it). The node prefix is the source of truth again, and the epoch
// tracking is reset: a fresh leader's epoch=1 will be accepted next. The table
// keeps the nodes of the view until the prefix has been read.
void NodeDirectory::OnView(const WatchEvent& ev) {
    if (ev.kv.key != opts_.view_key) return;
    if (ev.type != WatchEventType::kDelete) {
        ApplyView(ev.kv.value);
        return;
    }
    last_view_leader_.clear();
    last_view_epoch_ = 0;
    if (view_active_) read_nodes_ = true;
    view_active_ = false;
}

void NodeDirectory::ApplyView(const std::string& json) {
    std::string                                   leader_id;
    uint64_t                                      epoch = 0;
    std::unordered_map<std::string, NodeEndpoint> table;
    try {
        const auto doc = nlohmann::json::parse(json);
        leader_id      = doc.value("leader_id", std::string{});
        epoch          = doc.value("epoch", uint64_t{0});
        for (const auto& n : doc.value("nodes", nlohmann::json::array())) {
            const auto     id   = n.value("node_id", std::string{});
            const auto     host = n.value("host", std::string{});
            const uint16_t port = static_cast<uint16_t>(n.value("grpc_port", uint32_t{0}));
            if (id.empty() || host.empty() || port == 0) continue;
            table[id] = NodeEndpoint{host, port, DialTarget(host, port)};
        }
    } catch (const nlohmann::json::exception&) {
        // A bad view shouldn't sink the directory: what it knows stays.
        return;
    }
    if (leader_id == last_view_leader_ && epoch <= last_view_epoch_) return;  // stale
    last_view_leader_ = leader_id;
    last_view_epoch_  = epoch;
    view_active_      = true;  // CatchUp() ends the watch of the node prefix
    ReplaceTable(std::move(table));
}

void NodeDirectory::OnNode(const WatchEvent& ev) {
    // While a view is live it is the sole source of truth. Events of the prefix
    // may still be queued then.
    if (view_active_) return;
    const std::string node_id = KeyToNodeId(ev.kv.key, opts_.key_prefix);
    if (node_id.empty()) return;

    std::lock_guard lk(mu_);
    if (ev.type == WatchEventType::kDelete) {
        table_.erase(node_id);
    } else {
        std::string host;
        uint16_t    port = 0;
        if (!DecodeNodeValue(ev.kv.value, &host, &port)) return;
        table_[node_id] = NodeEndpoint{host, port, DialTarget(host, port)};
    }
    RebuildRingLocked();
}

void NodeDirectory::ReplaceTable(std::unordered_map<std::string, NodeEndpoint> table) {
    std::lock_guard lk(mu_);
    table_ = std::move(table);
    RebuildRingLocked();
}

void NodeDirectory::RebuildRingLocked() {
    std::vector<routing::NodeEntry> entries;
    entries.reserve(table_.size());
    for (const auto& [id, ep] : table_) {
        entries.push_back(routing::NodeEntry{id, /*traffic_weight=*/1.0});
    }
    ring_->SetNodes(std::move(entries));
}

std::vector<std::string> NodeDirectory::NodeIds() const {
    std::lock_guard lk(mu_);
    std::vector<std::string> ids;
    ids.reserve(table_.size());
    for (const auto& [id, _] : table_) ids.push_back(id);
    std::sort(ids.begin(), ids.end());
    return ids;
}

std::optional<NodeEndpoint> NodeDirectory::Resolve(
    const std::string& node_id) const {
    std::lock_guard lk(mu_);
    auto it = table_.find(node_id);
    if (it == table_.end()) return std::nullopt;
    return it->second;
}

std::size_t NodeDirectory::NodeCount() const noexcept {
    std::lock_guard lk(mu_);
    return table_.size();
}

}  // namespace kvcache::node::cluster
