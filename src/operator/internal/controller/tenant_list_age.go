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

func answersFor(version int64, asked map[string]string) string {
	if len(asked) == 0 {
		return ""
	}
	body, _ := json.Marshal(tenantListAnswers{tenantListAnswersSchema, version, asked}) // strings do not fail
	return string(body)
}

// questionsReadTime is how often to look for questions. A node asks three times in the
// limit, so that more than half of it is left for a time without an operator.
func questionsReadTime(limit int32) time.Duration {
	return min(max(time.Duration(limit)*time.Second/12, time.Second), 10*time.Second)
}

func (e *etcdTenantList) Questions(ctx context.Context) (map[string]string, error) {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	prefix := tenantListQuestionsPrefix + e.cluster + "/"
	resp, err := e.Client.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("etcd get: %w", err)
	}
	asked := map[string]string{}
	for _, kv := range resp.Kvs {
		var q struct {
			Question string `json:"question"`
		}
		process := strings.TrimPrefix(string(kv.Key), prefix)
		if json.Unmarshal(kv.Value, &q) == nil && q.Question != "" && max(len(process), len(q.Question)) <= maxQuestionLength {
			asked[process] = q.Question
		}
	}
	return asked, nil
}
