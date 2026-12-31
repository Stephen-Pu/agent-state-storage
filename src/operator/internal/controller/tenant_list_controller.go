// Writes the list of tenants of a cluster: first to its record, a ConfigMap, then
// to etcd, where the nodes read it.
//
// The record is what the next version starts from. etcd alone will not do for
// that: turning on access control replaces it by an empty one. Like the volumes
// with the sessions, the record stays when the cluster is deleted, because it says
// whose they are.
//
// If the record gets lost, nobody can tell any more whose data the volumes hold.
// So the approvals name the record that they are for: the metadata.uid of the
// ConfigMap, which is another one after it was made again or restored. Old content
// that is written back into the same ConfigMap is only noticed while etcd has a
// newer version.
//
// Two operators may run at the same time. Each write names the version that it
// replaces, so the slower one fails and starts again.
package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

const (
	dataBoundConditionType           = "DataBound"
	identitiesPublishedConditionType = "IdentitiesPublished"

	tenantListKey       = "list.json"
	aboutAnnotation     = "kvcache.io/about"
	tenantListRetryTime = 30 * time.Second
)

var errTenantListChanged = errors.New("the list of tenants or the approvals were changed at the same time")

// TenantListRecordName is the ConfigMap with the list of a cluster.
func TenantListRecordName(cluster string) string { return childName(cluster, "tenants") }

// TenantListEtcdKey is where the nodes of a cluster read the list.
func TenantListEtcdKey(cluster string) string { return tenantListEtcdPrefix(cluster) + "list" }

func tenantListEtcdPrefix(cluster string) string { return "/kvcache/identities/" + cluster + "/" }

// TenantListEtcd reaches the list in the etcd of a cluster.
type TenantListEtcd interface {
	Open(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster) (TenantListKey, error)
}

type TenantListKey interface {
	Get(ctx context.Context) (publishedKeys, error)
	// Put writes the list, and the answers if there are any, in one step. It does so
	// only if the list is still the one of `live`, and else returns errTenantListChanged.
	Put(ctx context.Context, live publishedKeys, list, answers string) (publishedKeys, error)
	// Questions returns what each process of a node asks (tenant_list_age.go).
	Questions(ctx context.Context) (askingNodes, error)
	// Reports returns what the nodes have written about the calls that they have seen.
	Reports(ctx context.Context) (nodeReports, error)
	DeleteReports(ctx context.Context, keys []string) error
	Close() error
}

// publishedKeys is what the nodes find in etcd. "" and 0 if there is none.
type publishedKeys struct {
	list, answers string
	revision      int64 // of the list
}

// TenantListReconciler works on one cluster at a time, not on one tenant: only who
// sees all of them can tell whether two ask for the same thing.
type TenantListReconciler struct {
	client.Client
	// APIReader reads the tenants, the record and the approvals past the cache. A
	// tenant that the cache does not know yet would look like a deleted one.
	APIReader client.Reader
	Etcd      TenantListEtcd
}

func (r *TenantListReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *TenantListReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var cluster kvcachev1alpha1.KVCacheCluster // past the cache: an approval can be withdrawn
	if err := r.reader().Get(ctx, req.NamespacedName, &cluster); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !cluster.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	// The questions before all that the list is made of, the approvals included.
	var asked askingNodes
	etcd, etcdErr := r.Etcd.Open(ctx, &cluster)
	if etcdErr == nil {
		defer etcd.Close()
		if cluster.Spec.TenantListMaxAgeSeconds != nil {
			asked, etcdErr = etcd.Questions(ctx)
			was := cluster.DeepCopy()
			if err := r.reader().Get(ctx, req.NamespacedName, &cluster); err != nil {
				return ctrl.Result{}, client.IgnoreNotFound(err)
			}
			if cluster.UID != was.UID || !equality.Semantic.DeepEqual(cluster.Spec, was.Spec) || !cluster.DeletionTimestamp.IsZero() {
				return ctrl.Result{}, errTenantListChanged // maybe it has another etcd now
			}
		}
	}

	// The record first: then the tenants are never older than what it says.
	record, listErr := r.ensureRecord(ctx, &cluster)
	var all kvcachev1alpha1.KVCacheTenantList
	if err := r.reader().List(ctx, &all, client.InNamespace(cluster.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	var claims []tenantClaim
	for i := range all.Items {
		t := &all.Items[i]
		if t.Spec.ClusterRef != cluster.Name || !t.DeletionTimestamp.IsZero() {
			continue
		}
		reason, _ := validateTenantSpec(t.Spec)
		claims = append(claims, tenantClaim{tenant: t, valid: reason == ""})
	}

	if listErr == nil {
		listErr = etcdErr
	}
	var list tenantList
	var outcomes map[types.UID]tenantOutcome
	published := r.roundToPublish(ctx, &cluster)
	if listErr == nil {
		list, outcomes, listErr = r.write(ctx, etcd, &cluster, record, claims, published, asked)
	}
	if apierrors.IsConflict(listErr) || apierrors.IsAlreadyExists(listErr) || errors.Is(listErr, errTenantListChanged) {
		return ctrl.Result{}, listErr // somebody else was faster: again from the start
	}

	var statusErr error
	for _, c := range claims {
		if !c.valid {
			continue // its conditions are about the spec that is in force
		}
		changed := false
		for _, cond := range tenantListConditions(c.tenant, outcomes[c.tenant.UID], listErr) {
			changed = meta.SetStatusCondition(&c.tenant.Status.Conditions, cond) || changed
		}
		if changed {
			statusErr = errors.Join(statusErr, client.IgnoreNotFound(r.Status().Update(ctx, c.tenant)))
		}
	}
	again := func(after time.Duration) ctrl.Result { // nobody says when a node asks, either
		if wantsOnlyListed(&cluster) && (after == 0 || after > tenantListRetryTime) { // nor when the last thing is there
			after = tenantListRetryTime
		}
		if limit := cluster.Spec.TenantListMaxAgeSeconds; limit != nil && (after == 0 || after > questionsReadTime(*limit)) {
			after = questionsReadTime(*limit)
		}
		return ctrl.Result{RequeueAfter: after}
	}
	round, reportErr := r.reportCalls(ctx, etcd, &cluster, record, list, listErr)
	statusErr = errors.Join(statusErr, reportErr, r.reportAccess(ctx, &cluster, all.Items, asked, listErr))
	if listErr != nil {
		ctrl.LoggerFrom(ctx).Error(listErr, "the list of tenants is not written")
		return again(tenantListRetryTime), statusErr
	}
	if round != published && statusErr == nil {
		return again(roundStartTime), nil
	}
	if len(cluster.Spec.ExpectedCalls) > 0 { // nobody says when a node has reported
		return again(nodeReportsReadTime), statusErr
	}
	return again(0), statusErr
}

func tenantListConditions(t *kvcachev1alpha1.KVCacheTenant, o tenantOutcome, err error) []metav1.Condition {
	ids := metav1.Condition{Type: identitiesPublishedConditionType, ObservedGeneration: t.Generation,
		Status: metav1.ConditionFalse}
	if err != nil {
		ids.Reason, ids.Message = "NotPublished", err.Error()
		return []metav1.Condition{ids} // whose data it is does not change
	}
	data := metav1.Condition{Type: dataBoundConditionType, ObservedGeneration: t.Generation,
		Status: metav1.ConditionTrue, Reason: "Bound", Message: fmt.Sprintf("the data is stored under %q", o.data)}
	if o.why != "" {
		data.Status, data.Reason, data.Message = metav1.ConditionFalse, o.reason, o.why
	}
	switch total := o.listed + len(o.refused); {
	case o.data == "":
		ids.Reason, ids.Message = "NotListed", "the tenant is not on the list; see DataBound"
	case len(o.refused) > 0:
		left := o.refused
		if n := len(left) - maxIdentitiesInMessage; n > 0 {
			left = append(left[:maxIdentitiesInMessage:maxIdentitiesInMessage], fmt.Sprintf("and %d more", n))
		}
		ids.Reason = "IdentityTaken"
		ids.Message = fmt.Sprintf("%d of %d identities; left out: %s", o.listed, total, strings.Join(left, "; "))
		if o.waits {
			ids.Reason = "WaitsForNodes"
		}
		if o.unapproved {
			ids.Reason = "NeedsApproval" // the others wait anyway
			ids.Message += fmt.Sprintf(". To approve one, copy its entry of allowedIdentities to spec.tenantIdentities "+
				"of the KVCacheCluster and add tenantUID: %s", t.UID)
		}
	default:
		ids.Status, ids.Reason, ids.Message = metav1.ConditionTrue, "Published", fmt.Sprintf("%d identities", o.listed)
	}
	return []metav1.Condition{data, ids}
}

// write brings the record and etcd to the list that the claims ask for. Every
// version gets to etcd, also one that an earlier attempt left in the record. Only the
// one that the claims ask for gets the answers: an earlier one was the current one
// before the questions, and may have an identity that was withdrawn since.
func (r *TenantListReconciler) write(ctx context.Context, etcd TenantListKey, cluster *kvcachev1alpha1.KVCacheCluster,
	record *corev1.ConfigMap, claims []tenantClaim, round int64, asked askingNodes) (tenantList, map[types.UID]tenantOutcome, error) {
	live, err := etcd.Get(ctx)
	if err != nil {
		return tenantList{}, nil, err
	}

	if round == sameRound {
		var there publishedList
		_ = json.Unmarshal([]byte(live.list), &there) // none if that is not a list
		round = there.Round
	}

	list := tenantList{Namespace: cluster.Namespace}
	if body, ok := record.Data[tenantListKey]; ok {
		if list, err = parseTenantList(body); err != nil {
			return tenantList{}, nil, fmt.Errorf("ConfigMap %s: %w", record.Name, err)
		}
	}
	if there, err := parseTenantList(live.list); err == nil {
		if there.Namespace != cluster.Namespace {
			return tenantList{}, nil, fmt.Errorf("a KVCacheCluster %q of namespace %q uses the same etcd; give one of the two another name",
				cluster.Name, there.Namespace)
		}
		if there.Version > list.Version { // the record is lost, or an old one was restored
			list = there
		}
	}

	nodes, err := r.nodeLists(ctx, cluster, asked, listVersion(live.list)) // after the read of the list
	if err != nil {
		return tenantList{}, nil, err
	}
	rules := tenantRules{record: string(record.UID), identities: cluster.Spec.TenantIdentities, nodes: nodes}
	if cluster.Spec.TenantData != nil {
		rules.approvals = cluster.Spec.TenantData.Approvals
	}
	for range [maxListSteps]int{} {
		next, outcomes := nextTenantList(list, claims, rules)
		current := next.Version == list.Version
		if list.Version > 0 {
			body, err := json.Marshal(list)
			if err != nil {
				return tenantList{}, nil, err
			}
			if record.Data[tenantListKey] != string(body) {
				// An approval that is withdrawn after this check may still count: these are
				// two requests. Once the record has it, it does.
				if err := r.checkApprovals(ctx, cluster); err != nil {
					return tenantList{}, nil, err
				}
				record = record.DeepCopy()
				record.Data = map[string]string{tenantListKey: string(body)}
				if err := r.Update(ctx, record); err != nil { // fails if it was changed since it was read
					return tenantList{}, nil, err
				}
			}
			if body, err = json.Marshal(publishedList{list, round}); err != nil {
				return tenantList{}, nil, err
			}
			answers := ""
			if current {
				answers = answersFor(list.Version, asked)
			}
			if live.list != string(body) || (answers != "" && answers != live.answers) {
				if live, err = etcd.Put(ctx, live, string(body), answers); err != nil {
					return tenantList{}, nil, err
				}
			}
		}
		if current {
			return list, outcomes, nil
		}
		list = next
	}
	return tenantList{}, nil, errors.New("the list of tenants does not settle") // a bug: see maxListSteps
}

// listVersion is 0 if that is no list.
func listVersion(body string) int64 {
	l, _ := parseTenantList(body)
	return l.Version
}

func parseTenantList(body string) (tenantList, error) {
	var l tenantList
	if err := json.Unmarshal([]byte(body), &l); err != nil {
		return l, fmt.Errorf("no list of tenants: %w", err)
	}
	if l.SchemaVersion != tenantListSchemaVersion || l.Version <= 0 {
		return l, fmt.Errorf("a list of tenants of schema %d, version %d, which this operator does not know",
			l.SchemaVersion, l.Version)
	}
	return l, nil
}

// ensureRecord returns the record, and makes an empty one if there is none: the
// approvals have to name its uid.
func (r *TenantListReconciler) ensureRecord(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster) (*corev1.ConfigMap, error) {
	record := &corev1.ConfigMap{}
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: TenantListRecordName(cluster.Name)}, record)
	if apierrors.IsNotFound(err) {
		record = &corev1.ConfigMap{ObjectMeta: childObjectMeta(cluster, "tenants")}
		record.Annotations = map[string]string{aboutAnnotation: "Says which tenant owns which data of this cluster. " +
			"Keep it for as long as the volumes with the sessions."}
		err = r.Create(ctx, record)
	}
	return record, err
}

// checkApprovals tells whether the cluster and its approvals are still what they
// were when the list was worked out. The mode as well: nodes that go by the list can
// only have started after it changed, so with a list that is in etcd by now.
func (r *TenantListReconciler) checkApprovals(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster) error {
	var now kvcachev1alpha1.KVCacheCluster
	if err := r.reader().Get(ctx, client.ObjectKeyFromObject(cluster), &now); client.IgnoreNotFound(err) != nil {
		return err
	}
	if now.UID != cluster.UID || !now.DeletionTimestamp.IsZero() ||
		!equality.Semantic.DeepEqual(now.Spec.TenantAccess, cluster.Spec.TenantAccess) ||
		!equality.Semantic.DeepEqual(now.Spec.TenantData, cluster.Spec.TenantData) ||
		!equality.Semantic.DeepEqual(now.Spec.TenantIdentities, cluster.Spec.TenantIdentities) {
		return errTenantListChanged
	}
	return nil
}

// clusterOfTenant is also called with what a tenant was before a change.
func clusterOfTenant(_ context.Context, o client.Object) []ctrl.Request {
	t, ok := o.(*kvcachev1alpha1.KVCacheTenant)
	if !ok || t.Spec.ClusterRef == "" {
		return nil
	}
	return []ctrl.Request{{NamespacedName: types.NamespacedName{Namespace: t.Namespace, Name: t.Spec.ClusterRef}}}
}

func (r *TenantListReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("tenant-list").
		For(&kvcachev1alpha1.KVCacheCluster{},
			builder.WithPredicates(predicate.Or(predicate.GenerationChangedPredicate{}, etcdAccessChanged))).
		Watches(&kvcachev1alpha1.KVCacheTenant{}, handler.EnqueueRequestsFromMapFunc(clusterOfTenant),
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		// An etcd that does not answer must not make the lists of other clusters old.
		WithOptions(controller.Options{MaxConcurrentReconciles: 8}).
		Complete(r)
}

// ---- etcd ------------------------------------------------------------------

// EtcdTenantLists reaches the etcd of a cluster like EtcdTenantPublisher.
type EtcdTenantLists struct {
	K8s         client.Reader
	DialTimeout time.Duration
}

var _ TenantListEtcd = (*EtcdTenantLists)(nil)

func (e *EtcdTenantLists) Open(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster) (TenantListKey, error) {
	timeout := e.DialTimeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	cli, err := dialClusterEtcd(ctx, e.K8s, cluster, timeout)
	if err != nil {
		return nil, err
	}
	return &etcdTenantList{cli, cluster.Name, timeout}, nil
}

type etcdTenantList struct {
	*clientv3.Client
	cluster string
	timeout time.Duration
}

func (e *etcdTenantList) Get(ctx context.Context) (publishedKeys, error) {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	list, answers := TenantListEtcdKey(e.cluster), tenantListAnswersKey(e.cluster)
	resp, err := e.Txn(ctx).Then(clientv3.OpGet(list), clientv3.OpGet(answers)).Commit()
	if err != nil {
		return publishedKeys{}, fmt.Errorf("etcd get: %w", err)
	}
	var live publishedKeys
	for _, r := range resp.Responses {
		for _, kv := range r.GetResponseRange().Kvs {
			if string(kv.Key) == list {
				live.list, live.revision = string(kv.Value), kv.ModRevision
			} else {
				live.answers = string(kv.Value)
			}
		}
	}
	return live, nil
}

func (e *etcdTenantList) Put(ctx context.Context, live publishedKeys, list, answers string) (publishedKeys, error) {
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	key, answersKey, prefix := TenantListEtcdKey(e.cluster), tenantListAnswersKey(e.cluster), tenantListEtcdPrefix(e.cluster)
	ops := []clientv3.Op{ // older operators wrote one entry per identity beside these keys
		clientv3.OpDelete(prefix, clientv3.WithRange(answersKey)),
		clientv3.OpDelete(answersKey+"\x00", clientv3.WithRange(key)),
		clientv3.OpDelete(key+"\x00", clientv3.WithRange(clientv3.GetPrefixRangeEnd(prefix))),
	}
	now := live
	if list != live.list {
		now.list = list
		ops = append(ops, clientv3.OpPut(key, list))
	}
	if answers != "" {
		now.answers = answers
		ops = append(ops, clientv3.OpPut(answersKey, answers))
	}
	resp, err := e.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(key), "=", live.revision)).Then(ops...).Commit()
	if err != nil {
		return live, fmt.Errorf("etcd put: %w", err)
	}
	if !resp.Succeeded {
		return live, errTenantListChanged
	}
	if list != live.list {
		now.revision = resp.Header.Revision
	}
	return now, nil
}
