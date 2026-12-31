package controller

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// Each process of a node writes to etcd which calls it has seen, and what would happen
// to them (src/kvstore-node/src/cluster/identity_reporter.h). This puts the reports
// together. It knows only of processes that have reached etcd once.

const (
	nodeReportSchema = 1
	maxReportedCalls = 256 << 10 // bytes; a ConfigMap has room for 1 MiB
	maxEarlierRounds = 20
)

func nodeReportsPrefix(cluster string) string { return "/kvcache/identity-checks/" + cluster + "/" }

type nodeReports struct {
	Revision   int64 // of etcd, when it was read
	Processes  []nodeReport
	Registered map[string]bool // the nodes that etcd has heard of in the last seconds
}

type nodeReport struct {
	SchemaVersion int              `json:"schema_version"`
	Rule          int              `json:"rule"`
	Node          string           `json:"node"`
	Instance      string           `json:"instance"`
	ListVersion   int64            `json:"list_version"`
	Round         int64            `json:"round"`    // that it got with the list
	Complete      bool             `json:"complete"` // all calls fit
	Last          bool             `json:"last"`     // written after the last call had ended
	Calls         []reportedByNode `json:"calls"`

	key               string
	created, modified int64
}

type reportedByNode struct {
	tenantCall
	Result string `json:"result"`
	Live   bool   `json:"live"` // since the node has this list and round, and not only before
}

// What a node is, or why its report does not count.
const (
	nodeCompared     = "compared"
	nodeNotReported  = "has not reported"
	nodeStopped      = "has stopped"
	nodeAway         = "is not registered in etcd"
	nodeUnreadable   = "has a report that this operator does not understand"
	nodeOtherRule    = "compares by another rule"
	nodeOtherVersion = "has another version of the list"
	nodeNotInRound   = "has not reported in this round yet"
	nodeMissesCalls  = "has seen more calls than fit in its report"
)

type reportedNode struct {
	Node  string `json:"node"`
	State string `json:"state"`
}

// missingProcess has ended, or was cut off, without a complete last report. No is for
// expectedCallsRound.endedUpTo.
type missingProcess struct {
	No       int64  `json:"no"`
	Node     string `json:"node"`
	Instance string `json:"instance"`
}

type reportedRound struct {
	// The nodes get it with the list, and return it. A number of the spec can come twice.
	ID        int64       `json:"id"`
	Number    int64       `json:"number"`
	Reason    string      `json:"reason,omitempty"`
	Started   metav1.Time `json:"started"`
	StartedAt int64       `json:"startedAt"` // revision of etcd
	// Whose calls are not missed any more. They must not report again.
	Ended []string `json:"ended,omitempty"`
}

type earlierRound struct {
	reportedRound
	Missing    int `json:"missing"`
	Unexpected int `json:"unexpected"`
}

type unexpectedCall struct {
	tenantCall
	Result string `json:"result"`
}

type differentResult struct {
	tenantCall
	Node     string `json:"node"`
	Result   string `json:"result"`
	Expected string `json:"expected"`
}

type nodesReport struct {
	Round         reportedRound     `json:"round"`
	EarlierRounds []earlierRound    `json:"earlierRounds,omitempty"`
	Nodes         []reportedNode    `json:"nodes"`
	Missing       []missingProcess  `json:"missing"`
	LastMissing   int64             `json:"lastMissing"` // the highest No so far
	Differ        []differentResult `json:"differ"`      // as many as fit
	DifferTotal   int               `json:"differTotal"`
	// Calls that nobody has listed. They stay until somebody does. As many as fit.
	Unexpected      []unexpectedCall `json:"unexpected"`
	UnexpectedTotal int              `json:"unexpectedTotal"`
}

func (p nodeReport) readable() bool { return p.SchemaVersion == nodeReportSchema }

// addNodes adds to r what the nodes say, and returns the keys that nobody needs once
// the report is written. `before` is the last report, if there is one.
func (r *callReport) addNodes(l tenantList, cluster *kvcachev1alpha1.KVCacheCluster, reports nodeReports,
	before *callReport, now time.Time) (unneeded []string) {
	r.startRound(cluster.Spec.ExpectedCallsRound, reports.Revision, before, now)

	members := map[string]bool{}
	for i := range cluster.Spec.NodeReplicas {
		members[fmt.Sprintf("%s-%d", childName(cluster.Name, "nodes"), i)] = true
	}
	newest := newestProcesses(reports.Processes)
	for node := range members {
		r.Nodes = append(r.Nodes, reportedNode{node, r.stateOf(newest[node], reports.Registered[node])})
	}
	r.Missing = []missingProcess{}
	numbers := map[string]int64{}
	if before != nil {
		r.LastMissing = before.LastMissing
		for _, m := range before.Missing {
			numbers[m.Instance] = m.No
		}
	}
	for _, p := range reports.Processes {
		if newest[p.Node].Instance == p.Instance {
			if members[p.Node] {
				continue
			}
			if reports.Registered[p.Node] && !p.Last {
				r.Nodes = append(r.Nodes, reportedNode{p.Node, r.stateOf(p, true)})
				continue
			}
		}
		ended := slices.Contains(r.Round.Ended, p.Instance) && p.modified <= r.Round.StartedAt
		if !ended && !(p.readable() && p.Last && p.Complete) {
			no := numbers[p.Instance]
			if no == 0 {
				r.LastMissing++
				no = r.LastMissing
			}
			r.Missing = append(r.Missing, missingProcess{no, p.Node, p.Instance})
		} else if ended || p.ListVersion != l.Version {
			unneeded = append(unneeded, p.key)
		}
	}
	slices.SortFunc(r.Nodes, func(a, b reportedNode) int { return strings.Compare(a.Node, b.Node) })

	r.addCalls(l, cluster.Spec.ExpectedCalls, reports.Processes, before)
	return unneeded
}

// startRound goes on with the round of the last report, or starts one.
func (r *callReport) startRound(want *kvcachev1alpha1.ExpectedCallsRound, revision int64, before *callReport, now time.Time) {
	if want == nil {
		want = &kvcachev1alpha1.ExpectedCallsRound{}
	}
	r.Round = reportedRound{ID: newRoundID(), Number: want.Number, Reason: want.Reason, Started: metav1.NewTime(now.UTC().Truncate(time.Second)), StartedAt: revision}
	if before == nil {
		return
	}
	r.EarlierRounds = before.EarlierRounds
	// An etcd that was made anew counts from the start.
	if before.Round.ID != 0 && before.Round.Number == want.Number && before.Round.StartedAt <= revision {
		r.Round = before.Round
		return
	}
	r.EarlierRounds = append(slices.Clone(r.EarlierRounds), earlierRound{before.Round, len(before.Missing), before.UnexpectedTotal})
	r.EarlierRounds = r.EarlierRounds[max(0, len(r.EarlierRounds)-maxEarlierRounds):]
	if before.Round.Number != want.Number && want.EndedUpTo <= before.LastMissing {
		for _, m := range before.Missing { // only those that could be seen there
			if m.No <= want.EndedUpTo {
				r.Round.Ended = append(r.Round.Ended, m.Instance)
			}
		}
	}
}

// newRoundID has 52 bits: some readers of JSON take no more.
func newRoundID() int64 {
	var b [8]byte
	_, _ = rand.Read(b[:]) // does not fail
	return int64(binary.BigEndian.Uint64(b[:])>>12) | 1
}

func newestProcesses(all []nodeReport) map[string]nodeReport {
	newest := map[string]nodeReport{}
	for _, p := range all {
		if p.created > newest[p.Node].created {
			newest[p.Node] = p
		}
	}
	return newest
}

// supersededReports are of processes that another one of the same name came after.
func supersededReports(all []nodeReport) (keys []string) {
	newest := newestProcesses(all)
	for _, p := range all {
		if newest[p.Node].Instance != p.Instance {
			keys = append(keys, p.key)
		}
	}
	return keys
}

func (r *callReport) stateOf(p nodeReport, registered bool) string {
	switch {
	case p.Instance == "":
		return nodeNotReported
	case !p.readable():
		return nodeUnreadable
	case p.Last:
		return nodeStopped
	case !registered: // it cannot tell what it sees now
		return nodeAway
	case p.Rule != callRule:
		return nodeOtherRule
	case p.ListVersion != r.ListVersion || p.ListVersion == 0:
		return nodeOtherVersion
	case p.Round != r.Round.ID:
		return nodeNotInRound
	case !p.Complete:
		return nodeMissesCalls
	}
	return nodeCompared
}

func (c tenantCall) key() string {
	b, _ := json.Marshal(c)
	return string(b)
}

func (r *callReport) addCalls(l tenantList, expected []kvcachev1alpha1.ExpectedCall, all []nodeReport, before *callReport) {
	listed := map[string]int{}
	for i, c := range r.Calls {
		listed[c.tenantCall.key()] = i
		if c.API == "kv" && c.Tenant != "" {
			for _, hash := range insteadOf(c.Tenant) {
				same := c.tenantCall
				same.Tenant = hash
				listed[same.key()] = i
			}
		}
	}
	r.Differ, r.Unexpected = []differentResult{}, []unexpectedCall{}
	room, known := maxReportedCalls, map[string]bool{}
	note := func(c tenantCall, result string) {
		_, ok := listed[c.key()]
		if ok || known[c.key()] || result == callStillRefused {
			return // nothing changes for a call that is refused already
		}
		known[c.key()] = true
		r.UnexpectedTotal++
		if room -= len(c.key()); room > 0 {
			r.Unexpected = append(r.Unexpected, unexpectedCall{c, result})
		}
	}
	if before != nil {
		for _, c := range before.Unexpected {
			note(c.tenantCall, l.judge(c.tenantCall).Result)
		}
	}
	for _, p := range all {
		if !p.readable() {
			continue
		}
		for _, c := range p.Calls {
			result := l.judge(c.tenantCall).Result
			note(c.tenantCall, result)
			if p.ListVersion != l.Version || p.Rule != callRule || l.Version == 0 {
				continue
			}
			if c.Result != result {
				r.DifferTotal++
				if room -= len(c.key()); room > 0 {
					r.Differ = append(r.Differ, differentResult{c.tenantCall, p.Node, c.Result, result})
				}
				continue
			}
			if i, ok := listed[c.key()]; ok && r.Calls[i].Seen != "live" {
				r.Calls[i].Seen = map[bool]string{true: "live", false: "earlier"}[c.Live && p.Round == r.Round.ID]
			}
		}
	}
	slices.SortFunc(r.Unexpected, func(a, b unexpectedCall) int { return cmp.Compare(a.key(), b.key()) })
}

func (r *callReport) comparedCondition(name string) metav1.Condition {
	compared, seen, live := 0, 0, 0
	for _, n := range r.Nodes {
		if n.State == nodeCompared {
			compared++
		}
	}
	for _, c := range r.Calls {
		if c.Seen != "" {
			seen++
		}
		if c.Seen == "live" {
			live++
		}
	}
	count := func(n int, one, many string) string {
		if n == 1 {
			return "1 " + one
		}
		return fmt.Sprintf("%d %s", n, many)
	}
	cond := metav1.Condition{Status: metav1.ConditionFalse, Message: fmt.Sprintf(
		"%d of %d nodes have compared their calls with version %d of the list of tenants. %d of %d expected calls were seen, %d of them in this round; "+
			"%s what was worked out; %s expected; %s without a complete last report. "+
			"This covers only the processes that reported. See ConfigMap %s",
		compared, len(r.Nodes), r.ListVersion, seen, len(r.Calls), live,
		count(r.DifferTotal, "result is not", "results are not"),
		count(r.UnexpectedTotal, "call is not", "calls are not"),
		count(len(r.Missing), "process ended", "processes ended"), name)}
	switch {
	case r.DifferTotal > 0:
		cond.Reason = "ResultsDiffer"
	case r.UnexpectedTotal > 0:
		cond.Reason = "UnexpectedCalls"
	case len(r.Missing) > 0:
		cond.Reason = "CallsMissing"
	case compared < len(r.Nodes) || compared == 0:
		cond.Reason = "NotConfirmed"
	default:
		cond.Status, cond.Reason = metav1.ConditionTrue, "Compared"
	}
	return cond
}

// ---- etcd ------------------------------------------------------------------

func (e *etcdTenantList) Reports(ctx context.Context) (nodeReports, error) {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	prefix := nodeReportsPrefix(e.cluster)
	resp, err := e.Txn(ctx).Then(clientv3.OpGet(prefix, clientv3.WithPrefix()), opGetRegistered()).Commit()
	if err != nil {
		return nodeReports{}, fmt.Errorf("etcd get: %w", err)
	}
	all := nodeReports{Revision: resp.Header.Revision, Registered: registeredNodes(resp.Responses[1].GetResponseRange())}
	for _, kv := range resp.Responses[0].GetResponseRange().Kvs {
		var p nodeReport
		if json.Unmarshal(kv.Value, &p) != nil {
			p = nodeReport{} // not readable, but it is there
		}
		p.key, p.created, p.modified = string(kv.Key), kv.CreateRevision, kv.ModRevision
		p.Node, p.Instance, _ = strings.Cut(strings.TrimPrefix(p.key, prefix), "/")
		all.Processes = append(all.Processes, p)
	}
	return all, nil
}

// Where each node says every few seconds that it is there.
const registeredNodesPrefix = "/kvcache/nodes/"

func opGetRegistered() clientv3.Op {
	return clientv3.OpGet(registeredNodesPrefix, clientv3.WithPrefix(), clientv3.WithKeysOnly())
}

func registeredNodes(r *etcdserverpb.RangeResponse) map[string]bool {
	nodes := map[string]bool{}
	for _, kv := range r.Kvs {
		nodes[strings.TrimPrefix(string(kv.Key), registeredNodesPrefix)] = true
	}
	return nodes
}

func (e *etcdTenantList) DeleteReports(ctx context.Context, keys []string) error {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	for _, key := range keys {
		if _, err := e.Client.Delete(ctx, key); err != nil {
			return fmt.Errorf("etcd delete: %w", err)
		}
	}
	return nil
}
