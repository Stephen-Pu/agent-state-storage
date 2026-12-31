package controller

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// fakeEtcdAccess stands for the etcd of the cluster.
type fakeEtcdAccess struct {
	err   error
	calls int
}

func (f *fakeEtcdAccess) SetUp(context.Context, []string, *corev1.Secret) error {
	f.calls++
	return f.err
}

func child(t *testing.T, cli client.Client, c *kvcachev1alpha1.KVCacheCluster, suffix string) *appsv1.StatefulSet {
	t.Helper()
	var sts appsv1.StatefulSet
	err := cli.Get(context.Background(),
		client.ObjectKey{Namespace: c.Namespace, Name: childName(c.Name, suffix)}, &sts)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return &sts
}

func accessSecret(t *testing.T, cli client.Client, c *kvcachev1alpha1.KVCacheCluster) *corev1.Secret {
	t.Helper()
	var s corev1.Secret
	if err := cli.Get(context.Background(),
		client.ObjectKey{Namespace: c.Namespace, Name: EtcdAccessSecretName(c.Name)}, &s); err != nil {
		t.Fatal(err)
	}
	return &s
}

func expectEtcdAccess(t *testing.T, cli client.Client, c *kvcachev1alpha1.KVCacheCluster,
	status metav1.ConditionStatus, reason, message string) {
	t.Helper()
	var live kvcachev1alpha1.KVCacheCluster
	if err := cli.Get(context.Background(), client.ObjectKeyFromObject(c), &live); err != nil {
		t.Fatal(err)
	}
	got := meta.FindStatusCondition(live.Status.Conditions, "EtcdAccessControl")
	if got == nil || got.Status != status || got.Reason != reason || !strings.Contains(got.Message, message) {
		t.Errorf("condition %+v, want %s %s with %q", got, status, reason, message)
	}
}

// openEtcd is the etcd of a cluster made by an earlier operator.
func openEtcd(t *testing.T, r *KVCacheClusterReconciler, c *kvcachev1alpha1.KVCacheCluster) *appsv1.StatefulSet {
	t.Helper()
	sts := DesiredEtcdStatefulSet(c, false)
	if err := controllerutil.SetControllerReference(c, sts, r.Scheme); err != nil {
		t.Fatal(err)
	}
	if err := r.Create(context.Background(), sts); err != nil {
		t.Fatal(err)
	}
	return sts
}

// mounted returns which keys of which Secrets the pods get.
func mounted(sts *appsv1.StatefulSet) map[string][]string {
	out := map[string][]string{}
	for _, v := range sts.Spec.Template.Spec.Volumes {
		if v.Secret == nil {
			continue
		}
		keys := []string{}
		for _, i := range v.Secret.Items {
			keys = append(keys, i.Key)
		}
		out[v.Secret.SecretName] = keys
	}
	return out
}

func envOf(sts *appsv1.StatefulSet) map[string]string {
	out := map[string]string{}
	for _, e := range sts.Spec.Template.Spec.Containers[0].Env {
		out[e.Name] = e.Value
	}
	return out
}

func TestNewClusterHasEtcdWithAccessControl(t *testing.T) {
	c := sampleCluster()
	r, cli := newReconciler(t, c)
	reconcileOnce(t, r, c)

	secret := EtcdAccessSecretName(c.Name)
	etcd := child(t, cli, c, "etcd")
	args := strings.Join(etcd.Spec.Template.Spec.Containers[0].Args, "\n") + "\n"
	if strings.Contains(args, "http://") {
		t.Errorf("etcd without TLS:\n%s", args)
	}
	dir := "/etc/kvcache/etcd"
	for _, want := range []string{
		"--listen-client-urls=https://0.0.0.0:2379\n",
		"--listen-peer-urls=https://0.0.0.0:2380\n",
		"--cert-file=" + dir + "/tls.crt\n", "--key-file=" + dir + "/tls.key\n",
		// Whoever can speak to the peer port can write everything.
		"--peer-client-cert-auth\n", "--peer-trusted-ca-file=" + dir + "/ca.crt\n",
		"--peer-cert-file=" + dir + "/tls.crt\n", "--peer-key-file=" + dir + "/tls.key\n",
	} {
		if !strings.Contains(args, want) {
			t.Errorf("etcd has no %s in:\n%s", want, args)
		}
	}
	// With it, a certificate that says "root" is the root user.
	if strings.Contains(args, "\n--client-cert-auth") {
		t.Error("etcd takes users from certificates")
	}

	for _, tc := range []struct{ suffix, user string }{{"nodes", "node"}, {"cp", "control-plane"}} {
		sts := child(t, cli, c, tc.suffix)
		if got := strings.Join(sts.Spec.Template.Spec.Containers[0].Args, " "); strings.Contains(got, "http://") ||
			!strings.Contains(got, "https://demo-etcd-2.demo-etcd.kvcache.svc.cluster.local:2379") {
			t.Errorf("%s: %s", tc.suffix, got)
		}
		env := envOf(sts)
		if env["KVCACHE_ETCD_CA"] != dir+"/ca.crt" || env["KVCACHE_ETCD_USER"] != tc.user ||
			env["KVCACHE_ETCD_PASSWORD_FILE"] != dir+"/password" {
			t.Errorf("%s: environment %v", tc.suffix, env)
		}
	}
	// Each gets what it needs, and nobody the CA key or the password of root.
	for suffix, want := range map[string]map[string][]string{
		"etcd":  {secret: {"ca.crt", "tls.crt", "tls.key"}},
		"nodes": {secret: {"ca.crt", "node.password"}, "demo-mtls": {"ca.crt", "tls.crt", "tls.key"}},
		"cp":    {secret: {"ca.crt", "control-plane.password"}, "demo-mtls": {"ca.crt", "tls.crt", "tls.key"}},
	} {
		sts := child(t, cli, c, suffix)
		if got := mounted(sts); !reflect.DeepEqual(got, want) {
			t.Errorf("%s mounts %v, want %v", suffix, got, want)
		}
		found := false
		for _, m := range sts.Spec.Template.Spec.Containers[0].VolumeMounts {
			found = found || m.MountPath == dir && m.ReadOnly
		}
		if !found {
			t.Errorf("%s: nothing at %s", suffix, dir)
		}
	}
	var cm corev1.ConfigMap
	if err := cli.Get(context.Background(),
		client.ObjectKey{Namespace: c.Namespace, Name: "demo-config"}, &cm); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(cm.Data[configFileName], "http://") {
		t.Error(cm.Data[configFileName])
	}
}

func TestEtcdAccessSecret(t *testing.T) {
	c := sampleCluster()
	r, cli := newReconciler(t, c)
	reconcileOnce(t, r, c)
	first := accessSecret(t, cli, c)
	if !metav1.IsControlledBy(first, c) {
		t.Error("the Secret has no owner")
	}

	seen := map[string]bool{}
	for _, user := range []string{"root", "node", "control-plane", "kvctl", "agent"} {
		p := string(first.Data[user+".password"])
		if len(p) < 32 || len(p) > 72 || seen[p] { // etcd uses the first 72 bytes only
			t.Errorf("password of %s: %d bytes, seen before: %t", user, len(p), seen[p])
		}
		seen[p] = true
	}

	// Clients and members check the name that they dial.
	block, _ := pem.Decode(first.Data["tls.crt"])
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(first.Data["ca.crt"])
	names := []string{"localhost", "127.0.0.1"} // for kubectl port-forward
	for _, e := range EtcdEndpointsFor(c, true) {
		u, err := url.Parse(e)
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, u.Hostname())
	}
	for _, n := range names {
		if _, err := leaf.Verify(x509.VerifyOptions{DNSName: n, Roots: pool,
			KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}); err != nil {
			t.Error(err)
		}
	}
	// Its CA signs nothing else. Tenants have certificates from the other one.
	var mtls corev1.Secret
	if err := cli.Get(context.Background(),
		client.ObjectKey{Namespace: c.Namespace, Name: MtlsSecretName(c.Name)}, &mtls); err != nil {
		t.Fatal(err)
	}
	if string(mtls.Data["ca.crt"]) == string(first.Data["ca.crt"]) {
		t.Error("etcd trusts the CA of the clients")
	}

	reconcileOnce(t, r, c)
	if second := accessSecret(t, cli, c); !reflect.DeepEqual(first.Data, second.Data) {
		t.Error("the Secret changed without a reason")
	}

	// Only the certificate is replaced before it ends. A lost password comes back.
	old, oldKey, _, err := issueLeaf("old", []string{"x"}, first.Data["ca.crt"], first.Data["ca.key"], time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	changed := first.DeepCopy()
	changed.Data["tls.crt"], changed.Data["tls.key"] = old, oldKey
	delete(changed.Data, "kvctl.password")
	if err := cli.Update(context.Background(), changed); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, c)
	third := accessSecret(t, cli, c)
	if notAfter, err := parseLeafNotAfter(third.Data["tls.crt"]); err != nil || time.Until(notAfter) < 24*time.Hour {
		t.Errorf("certificate ends at %v (%v)", notAfter, err)
	}
	for _, k := range []string{"ca.crt", "ca.key", "root.password", "node.password"} {
		if string(third.Data[k]) != string(first.Data[k]) {
			t.Errorf("%s changed", k)
		}
	}
	if len(third.Data["kvctl.password"]) < 32 {
		t.Error("no password for kvctl")
	}
}

// Turning it on restarts all pods and starts with an empty etcd. A new operator
// must not do that by itself.
func TestExistingEtcdStaysAsItIs(t *testing.T) {
	c := sampleCluster()
	r, cli := newReconciler(t, c)
	before := openEtcd(t, r, c)
	access := &fakeEtcdAccess{}
	r.EtcdAccess = access
	reconcileOnce(t, r, c)
	reconcileOnce(t, r, c)

	if after := child(t, cli, c, "etcd"); !reflect.DeepEqual(after.Spec, before.Spec) {
		t.Errorf("etcd changed to %+v", after.Spec)
	}
	for _, suffix := range []string{"nodes", "cp"} {
		sts := child(t, cli, c, suffix)
		if _, ok := envOf(sts)["KVCACHE_ETCD_USER"]; ok ||
			!strings.Contains(strings.Join(sts.Spec.Template.Spec.Containers[0].Args, " "), "=http://demo-etcd-0") &&
				!strings.Contains(strings.Join(sts.Spec.Template.Spec.Containers[0].Args, " "), " http://demo-etcd-0") {
			t.Errorf("%s expects access control: %+v", suffix, sts.Spec.Template.Spec.Containers[0])
		}
	}
	if access.calls != 0 {
		t.Error("changed an etcd without access control")
	}
	expectEtcdAccess(t, cli, c, metav1.ConditionFalse, "NotEnabled", "spec.etcd.accessControl")
}

func setEtcdAccess(t *testing.T, cli client.Client, c *kvcachev1alpha1.KVCacheCluster, v string) {
	t.Helper()
	change(t, cli, c, func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.Etcd = &kvcachev1alpha1.EtcdSpec{AccessControl: v}
	})
}

func TestSwitchingReplacesEtcdAndKeepsItsVolumes(t *testing.T) {
	c := sampleCluster()
	r, cli := newReconciler(t, c)
	open := openEtcd(t, r, c)
	reconcileOnce(t, r, c)
	setEtcdAccess(t, cli, c, "Enabled")

	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)})
	if err != nil {
		t.Fatal(err)
	}
	if child(t, cli, c, "etcd") != nil {
		t.Fatal("the etcd without access control is still there")
	}
	if res.RequeueAfter == 0 || res.RequeueAfter > time.Minute {
		t.Errorf("comes back after %v", res.RequeueAfter)
	}
	expectEtcdAccess(t, cli, c, metav1.ConditionFalse, "Replacing", "etcd-data-demo-etcd-")

	reconcileOnce(t, r, c)
	secured := child(t, cli, c, "etcd")
	// Its members have other addresses, so it cannot use the old volumes.
	if secured == nil || secured.Spec.VolumeClaimTemplates[0].Name == open.Spec.VolumeClaimTemplates[0].Name {
		t.Fatalf("etcd %+v", secured)
	}
	if envOf(child(t, cli, c, "nodes"))["KVCACHE_ETCD_USER"] != "node" {
		t.Error("the nodes have no user")
	}

	// And back.
	setEtcdAccess(t, cli, c, "Disabled")
	reconcileOnce(t, r, c)
	reconcileOnce(t, r, c)
	if back := child(t, cli, c, "etcd"); back == nil || !reflect.DeepEqual(back.Spec, open.Spec) {
		t.Errorf("etcd %+v", back)
	}
	expectEtcdAccess(t, cli, c, metav1.ConditionFalse, "Disabled", "")
}

func TestEtcdOfAnotherOwnerIsNotReplaced(t *testing.T) {
	deleted := sampleCluster()
	deleted.UID = "uid-a"
	c := sampleCluster()
	c.UID = "uid-b"
	c.Spec.Etcd = &kvcachev1alpha1.EtcdSpec{AccessControl: "Enabled"}
	r, cli := newReconciler(t, c)
	withSecrets(t, r, c)
	openEtcd(t, r, deleted)
	reconcileOnce(t, r, c)
	if child(t, cli, c, "etcd") == nil {
		t.Error("deleted the etcd of another cluster")
	}
	expectEtcdAccess(t, cli, c, metav1.ConditionFalse, "NotOwned", "demo-etcd")
}

func TestEtcdWithoutAccessControl(t *testing.T) {
	off := sampleCluster()
	off.Spec.Etcd = &kvcachev1alpha1.EtcdSpec{AccessControl: "Disabled"}
	own := sampleCluster()
	own.Spec.ByoEtcd, own.Spec.EtcdEndpoints = true, []string{"http://etcd.example:2379"}
	for reason, c := range map[string]*kvcachev1alpha1.KVCacheCluster{"Disabled": off, "ExternalEtcd": own} {
		r, cli := newReconciler(t, c)
		reconcileOnce(t, r, c)
		expectEtcdAccess(t, cli, c, metav1.ConditionFalse, reason, "")
		if _, ok := envOf(child(t, cli, c, "nodes"))["KVCACHE_ETCD_USER"]; ok {
			t.Errorf("%s: the nodes have a user", reason)
		}
		var s corev1.Secret
		if err := cli.Get(context.Background(), client.ObjectKey{Namespace: c.Namespace,
			Name: EtcdAccessSecretName(c.Name)}, &s); !apierrors.IsNotFound(err) {
			t.Errorf("%s: a Secret that nobody uses (%v)", reason, err)
		}
	}
}

func TestReportsAccessControlOnceItIsSetUp(t *testing.T) {
	c := sampleCluster()
	r, cli := newReconciler(t, c)
	access := &fakeEtcdAccess{err: errors.New("no route to etcd")}
	r.EtcdAccess = access
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}
	step := func(calls int, soon bool) {
		t.Helper()
		res, err := r.Reconcile(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if access.calls != calls || (res.RequeueAfter < time.Minute) != soon {
			t.Errorf("%d calls, back after %v", access.calls, res.RequeueAfter)
		}
	}
	step(0, true) // etcd is not running yet
	expectEtcdAccess(t, cli, c, metav1.ConditionUnknown, "NotVerified", "not ready")

	etcd := child(t, cli, c, "etcd")
	etcd.Status.ReadyReplicas = 1
	if err := cli.Status().Update(context.Background(), etcd); err != nil {
		t.Fatal(err)
	}
	step(1, true)
	expectEtcdAccess(t, cli, c, metav1.ConditionUnknown, "NotVerified", "no route to etcd")
	access.err = nil
	step(2, false)
	expectEtcdAccess(t, cli, c, metav1.ConditionTrue, "Enforced", "")
}

func TestCRDHasTheEtcdAccessSetting(t *testing.T) {
	for _, dir := range []string{"../../config/crd", "../../../deploy/helm/kvcache/crds"} {
		body, err := os.ReadFile(dir + "/kvcacheclusters.kvcache.io.yaml")
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(body),
			"accessControl: {type: string, enum: [Enabled, Disabled]}\n") {
			t.Errorf("%s: no such setting", dir)
		}
	}
}

// Right after a cluster is deleted, one of the same name still finds its Secrets. With the
// passwords or the CA in them, whoever could use the deleted cluster could use the new one.
func TestSecretsOfAnotherOwnerAreNotUsed(t *testing.T) {
	ctx := context.Background()
	deleted, c := sampleCluster(), sampleCluster()
	deleted.UID, c.UID = "uid-a", "uid-b"
	mtls, err := PlanMtlsSecret(deleted, nil)
	if err != nil {
		t.Fatal(err)
	}
	ca, key := mtls.Desired.Data[mtlsKeyCACert], mtls.Desired.Data[mtlsKeyCAKey]
	short := mtls.Desired.DeepCopy() // this one would be renewed
	short.Data[mtlsKeyTLSCert], short.Data[mtlsKeyTLSKey] = mintShortLivedLeaf(t, deleted, ca, key, 30*time.Minute)
	access, err := planEtcdAccessSecret(deleted, nil)
	if err != nil {
		t.Fatal(err)
	}
	delete(access.Data, "kvctl.password")
	for name, x := range map[string]struct {
		secret *corev1.Secret
		owner  bool
	}{
		"certificates": {mtls.Desired, true}, "old certificates": {short, true}, "passwords": {access, true},
		"certificates of nobody": {mtls.Desired, false}, "passwords of nobody": {access, false},
	} {
		old := x.secret.DeepCopy()
		if x.owner {
			old.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(deleted, kvcachev1alpha1.GroupVersion.WithKind("KVCacheCluster"))}
		}
		r, cli := newReconciler(t, c.DeepCopy(), old.DeepCopy())
		users := &fakeEtcdAccess{}
		r.EtcdAccess = users
		live := func() *corev1.Secret {
			var s corev1.Secret
			if err := cli.Get(ctx, client.ObjectKeyFromObject(old), &s); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			return &s
		}
		for range 2 {
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)})
			if err != nil || res.RequeueAfter == 0 || res.RequeueAfter > heldRequeueInterval {
				t.Errorf("%s: nobody says when it is gone, but it looks again after %v: %v", name, res.RequeueAfter, err)
			}
		}
		var pods appsv1.StatefulSetList
		if err := cli.List(ctx, &pods); err != nil || len(pods.Items) != 0 {
			t.Errorf("%s: %d StatefulSets start with it: %v", name, len(pods.Items), err)
		}
		if s := live(); !reflect.DeepEqual(s.Data, old.Data) || !reflect.DeepEqual(s.OwnerReferences, old.OwnerReferences) {
			t.Errorf("%s: it was changed", name)
		}
		ready := meta.FindStatusCondition(liveCluster(t, cli, c).Status.Conditions, "Ready")
		if ready == nil || ready.Status != "False" || ready.Reason != "NotOwned" || !strings.Contains(ready.Message, "Secret "+old.Name+" ") {
			t.Errorf("%s: %+v", name, ready)
		}

		if x.secret == access { // the etcd of the deleted cluster can still be there, too
			left := DesiredEtcdStatefulSet(deleted, true)
			if err := cli.Create(ctx, left); err != nil {
				t.Fatal(err)
			}
			if _, err := (&EtcdTenantLists{K8s: cli}).Open(ctx, c); !errors.As(err, &notOwned{}) {
				t.Errorf("%s: the operator logs in with it: %v", name, err)
			}
			if err := cli.Delete(ctx, left); err != nil {
				t.Fatal(err)
			}
		}

		if err := cli.Delete(ctx, live()); err != nil {
			t.Fatal(err)
		}
		reconcileOnce(t, r, c)
		etcd := child(t, cli, c, "etcd")
		etcd.Status.ReadyReplicas = 3
		if err := cli.Status().Update(ctx, etcd); err != nil {
			t.Fatal(err)
		}
		reconcileOnce(t, r, c)
		if child(t, cli, c, "nodes") == nil {
			t.Errorf("%s: it was gone, but there are no nodes", name)
		}
		if s := live(); !metav1.IsControlledBy(s, c) || bytes.Equal(s.Data[mtlsKeyCACert], old.Data[mtlsKeyCACert]) || users.calls != 1 {
			t.Errorf("%s: after it was gone: owned by %+v, etcd got passwords %d times", name, s.OwnerReferences, users.calls)
		}
	}
}

// A pod mounts a Secret by its name. One that a deleted cluster has left would get the new
// Secret as soon as there is one: the CA, a certificate of a node and a password of etcd.
func TestLeftoversOfADeletedClusterDoNotGetTheNewSecrets(t *testing.T) {
	ctx := context.Background()
	deleted, c, other := sampleCluster(), sampleCluster(), sampleCluster()
	deleted.UID, c.UID, other.UID, other.Name = "uid-a", "uid-b", "uid-c", "demo-2"
	podOf := func(sts *appsv1.StatefulSet, phase corev1.PodPhase) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: sts.Namespace, Name: sts.Name + "-0", Labels: sts.Spec.Template.Labels,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(sts, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))}},
			Spec: sts.Spec.Template.Spec, Status: corev1.PodStatus{Phase: phase}}
	}
	set := func(c *kvcachev1alpha1.KVCacheCluster, sts *appsv1.StatefulSet) *appsv1.StatefulSet {
		sts.UID = "sts-of-" + c.UID
		return ownedBy(c, sts)
	}
	nodes := set(deleted, DesiredStatefulSet(deleted, false, true))
	etcd := set(deleted, DesiredEtcdStatefulSet(deleted, true))
	cp := set(deleted, DesiredControlPlaneStatefulSet(deleted, "cp:1", true))
	orphan, unlabelled := podOf(nodes, corev1.PodRunning), podOf(nodes, corev1.PodPending)
	orphan.OwnerReferences = nil
	unlabelled.Name, unlabelled.Labels = "client", map[string]string{"app": "client"}
	onVolume := set(deleted, DesiredStatefulSet(deleted, true, true))
	withVolume := podOf(onVolume, corev1.PodRunning)
	withVolume.Spec.Volumes = append(slices.Clone(withVolume.Spec.Volumes), corev1.Volume{Name: agentStateVolume, VolumeSource: corev1.VolumeSource{ // as Kubernetes does
		PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "agent-state-demo-nodes-0"}}})
	oldNode := podOf(nodes, corev1.PodRunning)
	oldNode.Labels = labelsFor(deleted) // an earlier operator did not say what the pod is
	certificatesOnly := set(deleted, DesiredStatefulSet(deleted, false, false))
	for name, x := range map[string]struct {
		left  client.Object
		waits string
		has   int  // Secrets that the new cluster has already
		loses bool // whoever deletes it loses sessions
	}{
		"StatefulSet of the nodes":     {nodes, "StatefulSet demo-nodes ", 0, true},
		"StatefulSet with volumes":     {onVolume, "StatefulSet demo-nodes ", 0, false},
		"StatefulSet of etcd":          {etcd, "StatefulSet demo-etcd ", 0, false},
		"control plane":                {cp, "StatefulSet demo-cp ", 0, false},
		"node":                         {podOf(nodes, corev1.PodRunning), "Pod demo-nodes-0 ", 0, true},
		"node with a volume":           {withVolume, "Pod demo-nodes-0 ", 0, false},
		"node without a component":     {oldNode, "Pod demo-nodes-0 ", 0, true},
		"node without a user of etcd":  {podOf(certificatesOnly, corev1.PodRunning), "Pod demo-nodes-0 ", 0, true},
		"node of nobody":               {orphan, "Pod demo-nodes-0 ", 0, true},
		"node that nobody hears of":    {podOf(nodes, corev1.PodUnknown), "Pod demo-nodes-0 ", 0, true},
		"etcd":                         {podOf(etcd, corev1.PodRunning), "Pod demo-etcd-0 ", 0, false},
		"etcd, only no passwords yet":  {podOf(etcd, corev1.PodRunning), "Pod demo-etcd-0 ", 1, false},
		"node that has ended":          {podOf(nodes, corev1.PodFailed), "", 0, false},
		"client that waits for the CA": {unlabelled, "", 0, false},
		"node of another cluster":      {podOf(set(other, DesiredStatefulSet(other, false, true)), corev1.PodRunning), "", 0, false},
	} {
		r, cli := newReconciler(t, c.DeepCopy())
		if x.has > 0 {
			if _, err := r.ensureMtlsSecret(ctx, c); err != nil {
				t.Fatal(err)
			}
		}
		if err := cli.Create(ctx, x.left.DeepCopyObject().(client.Object)); err != nil {
			t.Fatal(err)
		}
		r.EtcdAccess = &fakeEtcdAccess{}
		secrets := func() (n int) {
			for _, s := range []string{MtlsSecretName(c.Name), EtcdAccessSecretName(c.Name)} {
				if err := cli.Get(ctx, client.ObjectKey{Namespace: c.Namespace, Name: s}, &corev1.Secret{}); err == nil {
					n++
				}
			}
			return n
		}
		for range 2 {
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)})
			if err != nil || x.waits != "" && (res.RequeueAfter == 0 || res.RequeueAfter > heldRequeueInterval) {
				t.Errorf("%s: it looks again after %v: %v", name, res.RequeueAfter, err)
			}
		}
		ready := meta.FindStatusCondition(liveCluster(t, cli, c).Status.Conditions, "Ready")
		if x.waits == "" {
			if secrets() != 2 || ready.Reason == "NotOwned" {
				t.Errorf("%s: %d Secrets, %+v", name, secrets(), ready)
			}
			continue
		}
		if n := secrets(); n != x.has {
			t.Errorf("%s: gets %d new Secrets", name, n-x.has)
		}
		if ready == nil || ready.Status != "False" || ready.Reason != "NotOwned" || !strings.HasPrefix(ready.Message, x.waits) {
			t.Errorf("%s: %+v", name, ready)
		} else if strings.Contains(ready.Message, "lost with it") != x.loses {
			t.Errorf("%s: does deleting it lose sessions? %s", name, ready.Message)
		}
		if err := cli.Delete(ctx, x.left.DeepCopyObject().(client.Object)); err != nil {
			t.Fatal(err)
		}
		reconcileOnce(t, r, c)
		if secrets() != 2 || child(t, cli, c, "nodes") == nil {
			t.Errorf("%s: it is gone, but there are %d Secrets", name, secrets())
		}
	}
}

// Whoever deletes a Secret of a running cluster gets a new one. But not while a StatefulSet of
// this cluster has a process of a deleted one as its pod: an earlier operator let it take that.
func TestADeletedSecretIsMadeAgain(t *testing.T) {
	ctx := context.Background()
	for _, takenOver := range []string{"", "nodes", "etcd"} {
		c := sampleCluster()
		c.UID, c.CreationTimestamp = "uid-b", metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
		r, cli := newReconciler(t, c)
		r.EtcdAccess = &fakeEtcdAccess{}
		cli = interceptor.NewClient(cli.(client.WithWatch), interceptor.Funcs{
			Create: func(ctx context.Context, w client.WithWatch, o client.Object, opts ...client.CreateOption) error {
				o.SetUID(types.UID("made-" + o.GetName()))
				return w.Create(ctx, o, opts...)
			}})
		r.Client = cli
		reconcileOnce(t, r, c)
		var old *corev1.Pod
		for _, suffix := range []string{"nodes", "etcd"} {
			sts := child(t, cli, c, suffix)
			made := c.CreationTimestamp // in the same second at the earliest
			if suffix == takenOver {
				made = metav1.NewTime(made.Add(-time.Second))
			}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: sts.Namespace, Name: sts.Name + "-0", Labels: sts.Spec.Template.Labels, CreationTimestamp: made,
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(sts, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))}},
				Spec: sts.Spec.Template.Spec, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
			if err := cli.Create(ctx, pod); err != nil {
				t.Fatal(err)
			}
			if suffix == takenOver {
				old = pod
			}
		}
		for _, name := range []string{MtlsSecretName(c.Name), EtcdAccessSecretName(c.Name)} {
			key := client.ObjectKey{Namespace: c.Namespace, Name: name}
			var s corev1.Secret
			if err := cli.Get(ctx, key, &s); err != nil {
				t.Fatal(err)
			}
			if err := cli.Delete(ctx, &s); err != nil {
				t.Fatal(err)
			}
			reconcileOnce(t, r, c)
			err := cli.Get(ctx, key, &s)
			if takenOver == "" && err != nil || takenOver != "" && !apierrors.IsNotFound(err) {
				t.Errorf("%q, %s: %v", takenOver, name, err)
			}
		}
		if old == nil {
			continue
		}
		ready := meta.FindStatusCondition(liveCluster(t, cli, c).Status.Conditions, "Ready")
		if ready.Reason != "NotOwned" || !strings.HasPrefix(ready.Message, "Pod "+old.Name+" ") {
			t.Errorf("%s: %+v", takenOver, ready)
		}
		if err := cli.Delete(ctx, old); err != nil {
			t.Fatal(err)
		}
		reconcileOnce(t, r, c)
		for _, name := range []string{MtlsSecretName(c.Name), EtcdAccessSecretName(c.Name)} {
			if err := cli.Get(ctx, client.ObjectKey{Namespace: c.Namespace, Name: name}, &corev1.Secret{}); err != nil {
				t.Errorf("%s is gone, but %v", old.Name, err)
			}
		}
	}
}

func TestASecretThatCannotBeReadIsAnError(t *testing.T) {
	for _, secret := range []string{"demo-mtls", "demo-etcd-access"} {
		c := sampleCluster()
		r, cli := newReconciler(t, c)
		r.Client = interceptor.NewClient(cli.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, w client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
				if key.Name == secret {
					return errors.New("no answer")
				}
				return w.Get(ctx, key, o, opts...)
			}})
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}); err == nil {
			t.Errorf("%s: no error", secret)
		}
	}
}

// A new etcd is empty, so the tenants have to be written again.
func TestTenantsAreWrittenAgainForANewEtcd(t *testing.T) {
	c := sampleCluster()
	with := func(status metav1.ConditionStatus, reason string) *kvcachev1alpha1.KVCacheCluster {
		x := c.DeepCopy()
		if reason != "" {
			meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{
				Type: "EtcdAccessControl", Status: status, Reason: reason})
		}
		return x
	}
	none, waiting := with("", ""), with(metav1.ConditionUnknown, "NotVerified")
	enforced := with(metav1.ConditionTrue, "Enforced")
	other := enforced.DeepCopy()
	other.Status.NodesActive++
	for name, tc := range map[string]struct {
		old, new *kvcachev1alpha1.KVCacheCluster
		want     bool
	}{
		"first":      {none, waiting, true},
		"set up":     {waiting, enforced, true},
		"other news": {enforced, other, false},
	} {
		if got := etcdAccessChanged.Update(event.UpdateEvent{ObjectOld: tc.old, ObjectNew: tc.new}); got != tc.want {
			t.Errorf("%s: %t", name, got)
		}
	}

	tenant := func(name, namespace, cluster string) *kvcachev1alpha1.KVCacheTenant {
		return &kvcachev1alpha1.KVCacheTenant{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Spec:       kvcachev1alpha1.KVCacheTenantSpec{ClusterRef: cluster},
		}
	}
	_, cli := newReconciler(t, c, tenant("a", c.Namespace, c.Name), tenant("b", c.Namespace, "x"),
		tenant("c", "elsewhere", c.Name))
	got := (&KVCacheTenantReconciler{Client: cli}).tenantsOf(context.Background(), c)
	if len(got) != 1 || got[0].Name != "a" || got[0].Namespace != c.Namespace {
		t.Errorf("tenants %v", got)
	}
}
