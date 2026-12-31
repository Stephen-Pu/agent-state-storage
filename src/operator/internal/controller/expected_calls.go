package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

const (
	expectedCallsConditionType = "ExpectedCallsKept"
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
}

type reportedCall struct {
	tenantCall
	callVerdict
	Accepted bool `json:"accepted"`
	Open     bool `json:"open"` // this call would not get what it gets today, and nobody has accepted that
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
	about := fmt.Sprintf("with version %d of the list of tenants. This is worked out; no node has confirmed it", r.ListVersion)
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

// reportCalls writes the report, and the condition of the cluster. With listErr it is
// not known what would happen, and the report stays the one of an earlier list.
func (r *TenantListReconciler) reportCalls(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster,
	record *corev1.ConfigMap, list tenantList, listErr error) error {
	name := CallReportName(cluster.Name)
	if len(cluster.Spec.ExpectedCalls) == 0 {
		if meta.FindStatusCondition(cluster.Status.Conditions, expectedCallsConditionType) == nil {
			return nil
		}
		old := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: cluster.Namespace, Name: name}}
		if err := r.Delete(ctx, old); client.IgnoreNotFound(err) != nil {
			return err
		}
		meta.RemoveStatusCondition(&cluster.Status.Conditions, expectedCallsConditionType)
		return client.IgnoreNotFound(r.Status().Update(ctx, cluster))
	}

	var cond metav1.Condition
	err := listErr
	if err == nil {
		report := judgeCalls(list, string(record.UID), cluster.Spec.ExpectedCalls)
		cond = report.condition(name)
		err = r.writeReport(ctx, cluster, report)
	}
	if err != nil {
		cond = metav1.Condition{Status: metav1.ConditionFalse, Reason: "NotJudged", Message: fmt.Sprintf("%.1000s", err.Error())}
	}
	cond.Type, cond.ObservedGeneration = expectedCallsConditionType, cluster.Generation
	if meta.SetStatusCondition(&cluster.Status.Conditions, cond) {
		if statusErr := client.IgnoreNotFound(r.Status().Update(ctx, cluster)); statusErr != nil {
			return statusErr
		}
	}
	if listErr != nil {
		return nil // the caller has it
	}
	return err
}

func (r *TenantListReconciler) writeReport(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster, report callReport) error {
	body, err := json.MarshalIndent(report, "", " ")
	if err != nil {
		return err
	}
	want := &corev1.ConfigMap{ObjectMeta: childObjectMeta(cluster, "expected-calls"), Data: map[string]string{callReportKey: string(body)}}
	if err := controllerutil.SetControllerReference(cluster, want, r.Scheme()); err != nil {
		return err
	}
	var have corev1.ConfigMap
	err = r.reader().Get(ctx, types.NamespacedName{Namespace: want.Namespace, Name: want.Name}, &have)
	if apierrors.IsNotFound(err) {
		return r.Create(ctx, want)
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(&have, cluster) {
		return fmt.Errorf("ConfigMap %s belongs to somebody else", want.Name)
	}
	if have.Data[callReportKey] == string(body) {
		return nil
	}
	have.Data = want.Data
	return r.Update(ctx, &have)
}
