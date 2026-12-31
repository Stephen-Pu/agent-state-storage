package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

const (
	expectedCallsConditionType = "ExpectedCallsKept"
	callsComparedConditionType = "ExpectedCallsCompared"
	nodeReportsReadTime        = 30 * time.Second
	callReportKey              = "report.json"
	maxCallsInMessage          = 3
)

// CallReportName is the ConfigMap that says what would happen to each expected call.
func CallReportName(cluster string) string { return childName(cluster, "expected-calls") }

type callReport struct {
	// The list that this is about.
	RecordID    string         `json:"recordID"`
	ListVersion int64          `json:"listVersion"`
	Calls       []reportedCall `json:"calls"`
	nodesReport
}

type reportedCall struct {
	tenantCall
	callVerdict
	Accepted bool `json:"accepted"`
	Open     bool `json:"open"` // this call would not get what it gets today, and nobody has accepted that
	// "live": a node has got it since it has this list, and comes to the same result.
	// "earlier": it did before, and has worked out the result again.
	Seen string `json:"seen,omitempty"`
}

// judgeCalls works out what would happen. Nothing here was measured.
func judgeCalls(l tenantList, record string, expected []kvcachev1alpha1.ExpectedCall) callReport {
	r := callReport{RecordID: record, ListVersion: l.Version, Calls: []reportedCall{}}
	for _, e := range expected {
		c := reportedCall{tenantCall: tenantCall{API: e.API, CN: e.CN, SpiffeIDs: e.SpiffeIDs, Tenant: e.Tenant}}
		c.callVerdict = l.judge(c.tenantCall)
		switch c.Result {
		case callSame, callStillRefused:
		case callRefused, callCNOnly, callNewAccess:
			c.Accepted = e.Accepted != nil && *e.Accepted == kvcachev1alpha1.AcceptedResult{
				Result: c.Result, RecordID: record, ListVersion: l.Version}
			c.Open = !c.Accepted
		default: // other data: who accepts that has not seen it yet
			c.Open = true
		}
		r.Calls = append(r.Calls, c)
	}
	return r
}

func (r callReport) condition(name string) metav1.Condition {
	accepted := 0
	var open []string
	for _, c := range r.Calls {
		if c.Accepted {
			accepted++
		}
		if c.Open {
			open = append(open, c.String())
		}
	}
	about := fmt.Sprintf("with version %d of the list of tenants. This is worked out; %s has what the nodes found", r.ListVersion, callsComparedConditionType)
	if len(open) == 0 {
		return metav1.Condition{Status: metav1.ConditionTrue, Reason: "Kept",
			Message: fmt.Sprintf("%d calls would get what they get today, or what was accepted (%d accepted), %s",
				len(r.Calls), accepted, about)}
	}
	shown := open[:min(len(open), maxCallsInMessage)]
	if n := len(open) - len(shown); n > 0 {
		shown = append(shown[:len(shown):len(shown)], fmt.Sprintf("and %d more", n))
	}
	return metav1.Condition{Status: metav1.ConditionFalse, Reason: "CallsChange",
		Message: fmt.Sprintf("%d of %d calls would not get what they get today, %s: %s. See ConfigMap %s",
			len(open), len(r.Calls), about, strings.Join(shown, "; "), name)}
}

func (c reportedCall) String() string {
	s := c.API
	if c.CN != "" {
		s += ", " + describeKey("CN "+c.CN)
	}
	for _, id := range c.SpiffeIDs[:min(len(c.SpiffeIDs), 2)] {
		s += ", " + describeKey("spiffe "+id)
	}
	if c.Tenant != "" {
		s += fmt.Sprintf(", tenant %.200q", c.Tenant)
	}
	return s + ": " + c.Result
}

// reportCalls writes the report, and the conditions of the cluster. With listErr it is
// not known what would happen, and the report stays the one of an earlier list.
func (r *TenantListReconciler) reportCalls(ctx context.Context, etcd TenantListKey, cluster *kvcachev1alpha1.KVCacheCluster,
	record *corev1.ConfigMap, list tenantList, listErr error) error {
	name := CallReportName(cluster.Name)
	if len(cluster.Spec.ExpectedCalls) == 0 {
		return errors.Join(r.dropCallReport(ctx, cluster, name), dropSuperseded(ctx, etcd, listErr))
	}

	var kept, compared metav1.Condition
	err := listErr
	if err == nil {
		kept, compared, err = r.review(ctx, etcd, cluster, string(record.UID), list)
	}
	failed := metav1.Condition{Status: metav1.ConditionFalse, Reason: "NotJudged"}
	if err != nil {
		failed.Message = fmt.Sprintf("%.1000s", err.Error())
	}
	changed := false
	for typ, cond := range map[string]metav1.Condition{expectedCallsConditionType: kept, callsComparedConditionType: compared} {
		if cond.Reason == "" {
			cond = failed
		}
		cond.Type, cond.ObservedGeneration = typ, cluster.Generation
		changed = meta.SetStatusCondition(&cluster.Status.Conditions, cond) || changed
	}
	if changed {
		if statusErr := client.IgnoreNotFound(r.Status().Update(ctx, cluster)); statusErr != nil {
			return statusErr
		}
	}
	if listErr != nil {
		return nil // the caller has it
	}
	return err
}

// review returns the conditions that it could work out.
func (r *TenantListReconciler) review(ctx context.Context, etcd TenantListKey, cluster *kvcachev1alpha1.KVCacheCluster,
	record string, list tenantList) (kept, compared metav1.Condition, err error) {
	var old corev1.ConfigMap
	name := CallReportName(cluster.Name)
	err = r.reader().Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: name}, &old)
	exists := err == nil
	if client.IgnoreNotFound(err) != nil {
		return kept, compared, err
	}
	if exists && !metav1.IsControlledBy(&old, cluster) {
		return kept, compared, fmt.Errorf("ConfigMap %s belongs to somebody else", name)
	}
	before := &callReport{}
	if !exists || json.Unmarshal([]byte(old.Data[callReportKey]), before) != nil {
		before = nil
	}

	report := judgeCalls(list, record, cluster.Spec.ExpectedCalls)
	reports, err := etcd.Reports(ctx)
	if err != nil {
		return report.condition(name), compared, err
	}
	unneeded := report.addNodes(list, cluster, reports, before, time.Now())
	body, err := json.MarshalIndent(report, "", " ")
	if err != nil {
		return kept, compared, err
	}
	if !exists {
		want := &corev1.ConfigMap{ObjectMeta: childObjectMeta(cluster, "expected-calls"), Data: map[string]string{callReportKey: string(body)}}
		if err := controllerutil.SetControllerReference(cluster, want, r.Scheme()); err != nil {
			return kept, compared, err
		}
		err = r.Create(ctx, want)
	} else if old.Data[callReportKey] != string(body) {
		old.Data = map[string]string{callReportKey: string(body)}
		err = r.Update(ctx, &old)
	}
	if err != nil {
		return kept, compared, err
	}
	// Not before the report has what they say.
	return report.condition(name), report.comparedCondition(name), etcd.DeleteReports(ctx, unneeded)
}

func (r *TenantListReconciler) dropCallReport(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster, name string) error {
	if meta.FindStatusCondition(cluster.Status.Conditions, expectedCallsConditionType) == nil {
		return nil
	}
	old := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: cluster.Namespace, Name: name}}
	if err := r.Delete(ctx, old); client.IgnoreNotFound(err) != nil {
		return err
	}
	meta.RemoveStatusCondition(&cluster.Status.Conditions, expectedCallsConditionType)
	meta.RemoveStatusCondition(&cluster.Status.Conditions, callsComparedConditionType)
	return client.IgnoreNotFound(r.Status().Update(ctx, cluster))
}

// dropSuperseded is for a cluster where nobody reads the reports. Each process leaves one.
func dropSuperseded(ctx context.Context, etcd TenantListKey, listErr error) error {
	if listErr != nil {
		return nil
	}
	reports, err := etcd.Reports(ctx)
	if err != nil {
		return err
	}
	return etcd.DeleteReports(ctx, supersededReports(reports.Processes))
}
