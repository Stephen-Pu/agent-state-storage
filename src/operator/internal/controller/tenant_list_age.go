package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// How old is the list of a node? That etcd answers it does not say: this operator may
// be gone, or not reach the API server. So each process of a node asks a random
// question (src/kvstore-node/src/cluster/identity_watcher.h). The operator reads the
// questions, then the cluster, the record and the tenants, and writes the answers in
// one step with the list that it worked out. The process that finds its answer knows
// that this list was the current one after it had asked, by its own clock.

const (
	tenantListQuestionsPrefix = "/kvcache/identity-questions/"
	tenantListAnswersSchema   = 1
	maxQuestionLength         = 64 // of the nodes: 32
)

func tenantListAnswersKey(cluster string) string { return tenantListEtcdPrefix(cluster) + "answers" }

type tenantListAnswers struct {
	SchemaVersion int               `json:"schema_version"`
	Version       int64             `json:"version"` // of the list
	Answers       map[string]string `json:"answers"` // the question of each process
}

// askingNodes is what the processes of the nodes have written.
type askingNodes struct {
	Processes  []askingProcess
	Registered map[string]bool // the nodes that etcd has heard of in the last seconds
}

type askingProcess struct {
	Node       string `json:"node"`
	Question   string `json:"question"`
	OnlyListed bool   `json:"only_listed"` // it refuses everybody else
	List       int64  `json:"list"`        // the version that it goes by; 0 if it has none that counts
	First      int64  `json:"first"`       // the version that it started with; 0 if it has none yet
	MaxAge     int64  `json:"max_age"`     // how long a list counts for it, in seconds; 0 if it does not say so

	id      string
	created int64
}

func answersFor(version int64, asked askingNodes) string {
	if len(asked.Processes) == 0 {
		return ""
	}
	a := tenantListAnswers{tenantListAnswersSchema, version, map[string]string{}}
	for _, p := range asked.Processes {
		a.Answers[p.id] = p.Question
	}
	body, _ := json.Marshal(a) // strings do not fail
	return string(body)
}

// questionsReadTime is how often to look for questions. A node asks three times in the
// limit, so that more than half of it is left for a time without an operator.
func questionsReadTime(limit int32) time.Duration {
	return min(max(time.Duration(limit)*time.Second/12, time.Second), 10*time.Second)
}

func (e *etcdTenantList) Questions(ctx context.Context) (askingNodes, error) {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	prefix := tenantListQuestionsPrefix + e.cluster + "/"
	resp, err := e.Txn(ctx).Then(clientv3.OpGet(prefix, clientv3.WithPrefix()), opGetRegistered()).Commit()
	if err != nil {
		return askingNodes{}, fmt.Errorf("etcd get: %w", err)
	}
	asked := askingNodes{Registered: registeredNodes(resp.Responses[1].GetResponseRange())}
	for _, kv := range resp.Responses[0].GetResponseRange().Kvs {
		p := askingProcess{id: strings.TrimPrefix(string(kv.Key), prefix), created: kv.CreateRevision}
		if json.Unmarshal(kv.Value, &p) == nil && p.Question != "" && max(len(p.id), len(p.Question)) <= maxQuestionLength {
			asked.Processes = append(asked.Processes, p)
		}
	}
	return asked, nil
}
