// Access control for the etcd that the operator creates.
//
// etcd holds the tenants, who may act for them, and which nodes there are. So
// its clients log in: each kind has a user that can write its own keys only.
//
//   - Users have passwords. etcd could take them from client certificates, but
//     not at its HTTP interface, which the nodes use. And tenants have
//     certificates from the CA of the cluster: one that names "root" would be
//     the administrator of etcd.
//   - Members prove to each other that they are members. The CA for this signs
//     nothing else.
//
// Everything secret is in the Secret <cluster>-etcd-access. A pod gets only the
// keys that it needs.
//
// An etcd that is already running stays as it is until
// spec.etcd.accessControl says otherwise: see planEtcd.
package controller

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

const (
	accessControlEnabled  = "Enabled"
	accessControlDisabled = "Disabled"

	conditionEtcdAccess = "EtcdAccessControl"

	etcdAccessVolume    = "etcd-access"
	etcdAccessMountPath = "/etc/kvcache/etcd"
	etcdPasswordFile    = "password"
	// The volumes of an etcd with access control have another name. The member
	// addresses in the old ones are http, so it could not start on them.
	etcdSecuredDataVolume = "etcd-data-tls"

	etcdRoot = "root" // the operator; etcd gives this name all rights
	// Only root can read or write it. See dropWhatWasThereBefore.
	etcdSetUpKey = "/kvcache-access-control/set-up"

	etcdSetUpTimeout  = 15 * time.Second
	etcdRetryInterval = 10 * time.Second
)

type etcdGrant struct {
	prefix string
	write  bool
}

// etcdUsers are the users besides root. Each has a role of the same name.
var etcdUsers = map[string][]etcdGrant{
	"node": {
		{prefix: "/kvcache/"},
		{prefix: "/kvcache/nodes/", write: true},
		{prefix: "/kvcache/sketches/", write: true},
		{prefix: "/kvcache/identity-checks/", write: true},
		{prefix: tenantListQuestionsPrefix, write: true},
	},
	"control-plane": {
		{prefix: "/kvcache/"},
		{prefix: "/kvcache/nodes/", write: true},
		{prefix: "/kvcache/cluster/", write: true},
		{prefix: "/cp/leader/", write: true},
	},
	"kvctl": {
		{prefix: "/kvcache/"},
		{prefix: "/kvcache/drain/", write: true},
	},
	"agent": {
		{prefix: "/kvcache/cluster/"},
	},
}

// EtcdAccessSecretName is the Secret with the certificates of etcd and the
// passwords of its users.
func EtcdAccessSecretName(cluster string) string { return childName(cluster, "etcd-access") }

func etcdPasswordKey(user string) string { return user + ".password" }

// ---- which etcd a cluster has ----------------------------------------------

type etcdPlan struct {
	secured bool
	// The live StatefulSet is of the other kind. Kubernetes does not allow the
	// volumes of a StatefulSet to change, so it has to be made anew.
	replace bool
}

func planEtcd(cluster *kvcachev1alpha1.KVCacheCluster, live *appsv1.StatefulSet) etcdPlan {
	if cluster.Spec.ByoEtcd {
		return etcdPlan{}
	}
	want := ""
	if cluster.Spec.Etcd != nil {
		want = cluster.Spec.Etcd.AccessControl
	}
	if live == nil {
		return etcdPlan{secured: want != accessControlDisabled}
	}
	is := isSecuredEtcd(live)
	switch want {
	case accessControlEnabled:
		return etcdPlan{secured: true, replace: !is}
	case accessControlDisabled:
		return etcdPlan{secured: false, replace: is}
	}
	return etcdPlan{secured: is}
}

func isSecuredEtcd(sts *appsv1.StatefulSet) bool { return hasClaimTemplate(sts, etcdSecuredDataVolume) }

// ---- certificates and passwords --------------------------------------------

// planEtcdAccessSecret returns the Secret with what is missing or about to end
// filled in. It never replaces a password: etcd would not know the new one.
func planEtcdAccessSecret(cluster *kvcachev1alpha1.KVCacheCluster, live *corev1.Secret) (*corev1.Secret, error) {
	data := map[string][]byte{}
	if live != nil {
		maps.Copy(data, live.Data)
	}
	if len(data[mtlsKeyCACert]) == 0 || len(data[mtlsKeyCAKey]) == 0 {
		ca, key, err := generateCA(EtcdAccessSecretName(cluster.Name))
		if err != nil {
			return nil, fmt.Errorf("etcd access: %w", err)
		}
		data[mtlsKeyCACert], data[mtlsKeyCAKey] = ca, key
		delete(data, mtlsKeyTLSCert)
	}
	notAfter, err := parseLeafNotAfter(data[mtlsKeyTLSCert])
	if err != nil || len(data[mtlsKeyTLSKey]) == 0 || needsRotation(notAfter) {
		// The last two are for kubectl port-forward.
		names := append(dnsNamesOf(cluster, "etcd"), "localhost", "127.0.0.1")
		cert, key, _, err := issueLeaf(childName(cluster.Name, "etcd"), names,
			data[mtlsKeyCACert], data[mtlsKeyCAKey], mtlsLeafValidity)
		if err != nil {
			return nil, fmt.Errorf("etcd access: %w", err)
		}
		data[mtlsKeyTLSCert], data[mtlsKeyTLSKey] = cert, key
	}
	for _, user := range append([]string{etcdRoot}, sortedUsers()...) {
		if len(data[etcdPasswordKey(user)]) > 0 {
			continue
		}
		random := make([]byte, 32)
		if _, err := rand.Read(random); err != nil {
			return nil, fmt.Errorf("etcd access: %w", err)
		}
		data[etcdPasswordKey(user)] = []byte(hex.EncodeToString(random))
	}
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      EtcdAccessSecretName(cluster.Name),
			Namespace: cluster.Namespace,
			Labels:    childLabelsFor(cluster, "etcd"),
		},
		Type: corev1.SecretTypeOpaque,
		Data: data,
	}, nil
}

func sortedUsers() []string {
	users := []string{}
	for u := range etcdUsers {
		users = append(users, u)
	}
	slices.Sort(users)
	return users
}

// ensureEtcdAccessSecret returns the Secret, which can belong to another owner:
// a cluster of the same name that is being deleted. That one is left alone.
func (r *KVCacheClusterReconciler) ensureEtcdAccessSecret(ctx context.Context,
	cluster *kvcachev1alpha1.KVCacheCluster) (*corev1.Secret, error) {
	live := &corev1.Secret{}
	err := r.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: EtcdAccessSecretName(cluster.Name)}, live)
	if apierrors.IsNotFound(err) {
		live = nil
	} else if err != nil {
		return nil, err
	}
	if live != nil && !metav1.IsControlledBy(live, cluster) {
		return live, nil
	}
	desired, err := planEtcdAccessSecret(cluster, live)
	if err != nil {
		return nil, err
	}
	if live == nil {
		if err := controllerutil.SetControllerReference(cluster, desired, r.Scheme); err != nil {
			return nil, err
		}
		return desired, r.Create(ctx, desired)
	}
	if reflect.DeepEqual(live.Data, desired.Data) {
		return live, nil
	}
	live.Data = desired.Data
	return live, r.Update(ctx, live)
}

// etcdAccessVolumeFor gives a pod these keys of the Secret, each as the file
// that it maps to.
func etcdAccessVolumeFor(cluster *kvcachev1alpha1.KVCacheCluster, files ...corev1.KeyToPath) (corev1.Volume, corev1.VolumeMount) {
	return corev1.Volume{
			Name: etcdAccessVolume,
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: EtcdAccessSecretName(cluster.Name),
					Items:      files,
				},
			},
		}, corev1.VolumeMount{
			Name:      etcdAccessVolume,
			MountPath: etcdAccessMountPath,
			ReadOnly:  true,
		}
}

// addEtcdUser lets a pod log in to etcd.
func addEtcdUser(cluster *kvcachev1alpha1.KVCacheCluster, pod *corev1.PodSpec, user string) {
	volume, mount := etcdAccessVolumeFor(cluster,
		corev1.KeyToPath{Key: mtlsKeyCACert, Path: mtlsKeyCACert},
		corev1.KeyToPath{Key: etcdPasswordKey(user), Path: etcdPasswordFile})
	pod.Volumes = append(pod.Volumes, volume)
	c := &pod.Containers[0]
	c.VolumeMounts = append(c.VolumeMounts, mount)
	// Not flags: an older image exits when it gets one that it does not know.
	c.Env = append(c.Env,
		corev1.EnvVar{Name: "KVCACHE_ETCD_CA", Value: etcdAccessMountPath + "/" + mtlsKeyCACert},
		corev1.EnvVar{Name: "KVCACHE_ETCD_USER", Value: user},
		corev1.EnvVar{Name: "KVCACHE_ETCD_PASSWORD_FILE", Value: etcdAccessMountPath + "/" + etcdPasswordFile})
}

// ---- the reconcile step ----------------------------------------------------

// ensureEtcd creates the etcd of the cluster and its access control, and says
// how far that is.
func (r *KVCacheClusterReconciler) ensureEtcd(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster,
	live *appsv1.StatefulSet, plan etcdPlan, secret *corev1.Secret) (metav1.Condition, error) {
	say := func(status metav1.ConditionStatus, reason, format string, args ...any) metav1.Condition {
		return metav1.Condition{Type: conditionEtcdAccess, Status: status, Reason: reason,
			Message: fmt.Sprintf(format, args...)}
	}
	const open = "whoever can connect to etcd can change its tenants, identities and nodes"
	if cluster.Spec.ByoEtcd {
		return say(metav1.ConditionFalse, "ExternalEtcd",
			"The operator does not set up access control in an etcd that it did not create. Without it, %s.", open), nil
	}
	if err := r.ensureOwned(ctx, cluster, DesiredEtcdService(cluster), mergeService); err != nil {
		return metav1.Condition{}, err
	}
	desired := DesiredEtcdStatefulSet(cluster, plan.secured)
	if plan.replace {
		if !metav1.IsControlledBy(live, cluster) {
			return say(metav1.ConditionFalse, "NotOwned",
				"StatefulSet %s belongs to another owner, so it is not replaced.", live.Name), nil
		}
		if live.DeletionTimestamp.IsZero() {
			if err := r.Delete(ctx, live, client.PropagationPolicy(metav1.DeletePropagationForeground),
				client.Preconditions{UID: &live.UID}); client.IgnoreNotFound(err) != nil {
				return metav1.Condition{}, err
			}
		}
		return say(metav1.ConditionFalse, "Replacing",
			"etcd is replaced by an empty one, and nodes, tenants and identities are written again. Marks of "+
				"kvctl drain are lost. The volumes %s-%s-* are kept; delete them when nothing needs them.",
			live.Spec.VolumeClaimTemplates[0].Name, live.Name), nil
	}
	if err := r.ensureOwned(ctx, cluster, desired, mergeStatefulSet); err != nil {
		return metav1.Condition{}, err
	}
	switch {
	case !plan.secured && cluster.Spec.Etcd != nil && cluster.Spec.Etcd.AccessControl == accessControlDisabled:
		return say(metav1.ConditionFalse, accessControlDisabled, "Turned off in the spec: %s.", open), nil
	case !plan.secured:
		return say(metav1.ConditionFalse, "NotEnabled",
			"This etcd was created without access control: %s. To replace it, set spec.etcd.accessControl to "+
				"Enabled; the operator's README says what that does.", open), nil
	case !metav1.IsControlledBy(secret, cluster):
		return say(metav1.ConditionFalse, "NotOwned",
			"Secret %s belongs to another owner, so etcd does not get the passwords in it. If no other cluster "+
				"needs it, delete it.", secret.Name), nil
	case live == nil || live.Status.ReadyReplicas == 0 || r.EtcdAccess == nil:
		return say(metav1.ConditionUnknown, "NotVerified", "etcd is not ready."), nil
	}
	if err := r.EtcdAccess.SetUp(ctx, EtcdEndpointsFor(cluster, true), secret); err != nil {
		if errors.Is(err, errEtcdPassword) {
			err = fmt.Errorf("%w in Secret %s: the volumes of etcd are from another cluster, or the Secret was changed. "+
				"To start with an empty etcd, delete StatefulSet %s and its volumes", err, secret.Name, desired.Name)
		}
		return say(metav1.ConditionUnknown, "NotVerified", "%v.", err), nil
	}
	return say(metav1.ConditionTrue, "Enforced", ""), nil
}

// ---- connecting ------------------------------------------------------------

var errEtcdPassword = errors.New("etcd does not accept the password of root")

// Tests connect to etcd at another address than the one in the cluster.
var etcdDialOptions []grpc.DialOption

// dialEtcdAsRoot connects to an etcd with access control.
func dialEtcdAsRoot(ctx context.Context, endpoints []string, secret *corev1.Secret,
	timeout time.Duration) (*clientv3.Client, error) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(secret.Data[mtlsKeyCACert]) {
		return nil, fmt.Errorf("no certificate of the CA in Secret %s", secret.Name)
	}
	cli, err := newEtcdClient(ctx, endpoints, timeout, func(c *clientv3.Config) {
		c.TLS = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
		c.Username, c.Password = etcdRoot, string(secret.Data[etcdPasswordKey(etcdRoot)])
	})
	if errors.Is(err, rpctypes.ErrAuthFailed) {
		return nil, errEtcdPassword
	}
	return cli, err
}

func newEtcdClient(ctx context.Context, endpoints []string, timeout time.Duration,
	more func(*clientv3.Config)) (*clientv3.Client, error) {
	cfg := clientv3.Config{Context: ctx, DialTimeout: timeout, DialOptions: etcdDialOptions}
	for _, e := range endpoints {
		cfg.Endpoints = append(cfg.Endpoints, stripScheme(e))
	}
	if more != nil {
		more(&cfg)
	}
	cli, err := clientv3.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("etcd dial: %w", err)
	}
	return cli, nil
}

// dialClusterEtcd connects to the etcd of a cluster with the rights to write
// tenants. While access control is not set up yet it fails: what is written
// before would be dropped.
func dialClusterEtcd(ctx context.Context, k8s client.Reader, cluster *kvcachev1alpha1.KVCacheCluster,
	timeout time.Duration) (*clientv3.Client, error) {
	if cluster.Spec.ByoEtcd {
		endpoints := EtcdEndpointsFor(cluster, false)
		if len(endpoints) == 0 {
			return nil, fmt.Errorf("etcd endpoints unavailable for cluster %q", cluster.Name)
		}
		return newEtcdClient(ctx, endpoints, timeout, nil)
	}
	var sts appsv1.StatefulSet
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace,
		Name: childName(cluster.Name, "etcd")}, &sts); err != nil {
		return nil, fmt.Errorf("etcd of cluster %q: %w", cluster.Name, err)
	}
	if plan := planEtcd(cluster, &sts); plan.replace || !sts.DeletionTimestamp.IsZero() {
		return nil, errors.New("etcd is being replaced")
	}
	if !isSecuredEtcd(&sts) {
		return newEtcdClient(ctx, EtcdEndpointsFor(cluster, false), timeout, nil)
	}
	var secret corev1.Secret
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace,
		Name: EtcdAccessSecretName(cluster.Name)}, &secret); err != nil {
		return nil, fmt.Errorf("etcd of cluster %q: %w", cluster.Name, err)
	}
	cli, err := dialEtcdAsRoot(ctx, EtcdEndpointsFor(cluster, true), &secret, timeout)
	if err != nil {
		return nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if done, err := isSetUp(cctx, cli, &secret); err != nil || !done {
		cli.Close()
		if err != nil {
			return nil, fmt.Errorf("etcd get: %w", err)
		}
		return nil, errors.New("the access control of etcd is not set up yet")
	}
	return cli, nil
}

// ---- users and roles -------------------------------------------------------

// EtcdAccess sets up the access control in an etcd that is running.
type EtcdAccess interface {
	SetUp(ctx context.Context, endpoints []string, secret *corev1.Secret) error
}

// EtcdUsers makes the users and roles of etcd what etcdUsers and the Secret say.
type EtcdUsers struct{}

var _ EtcdAccess = EtcdUsers{}

func (EtcdUsers) SetUp(ctx context.Context, endpoints []string, secret *corev1.Secret) error {
	ctx, cancel := context.WithTimeout(ctx, etcdSetUpTimeout)
	defer cancel()
	cli, err := dialEtcdAsRoot(ctx, endpoints, secret, 5*time.Second)
	if err != nil {
		return err
	}
	defer cli.Close()

	status, err := cli.AuthStatus(ctx)
	if err != nil {
		return fmt.Errorf("etcd auth status: %w", err)
	}
	if !status.Enabled {
		if err := syncEtcdUsers(ctx, cli, secret, false); err != nil {
			return err
		}
		if _, err := cli.AuthEnable(ctx); err != nil {
			return fmt.Errorf("etcd auth enable: %w", err)
		}
	}
	// Also right after turning it on: until then anyone could add users.
	if err := syncEtcdUsers(ctx, cli, secret, true); err != nil {
		return err
	}
	done, err := isSetUp(ctx, cli, secret)
	if err != nil || done {
		return err
	}
	return dropWhatWasThereBefore(ctx, cli, secret)
}

// setUpMark is what etcdSetUpKey holds. Who does not know the password of root
// cannot make it, so it cannot be from before authentication was on.
func setUpMark(secret *corev1.Secret) string {
	mac := hmac.New(sha256.New, secret.Data[etcdPasswordKey(etcdRoot)])
	mac.Write([]byte(etcdSetUpKey))
	return hex.EncodeToString(mac.Sum(nil))
}

func isSetUp(ctx context.Context, cli *clientv3.Client, secret *corev1.Secret) (bool, error) {
	resp, err := cli.Get(ctx, etcdSetUpKey)
	if err != nil {
		return false, err
	}
	return len(resp.Kvs) == 1 && hmac.Equal(resp.Kvs[0].Value, []byte(setUpMark(secret))), nil
}

// dropWhatWasThereBefore empties etcd. Before authentication was on, anyone
// could write. Nodes and control plane register again when their lease is gone.
func dropWhatWasThereBefore(ctx context.Context, cli *clientv3.Client, secret *corev1.Secret) error {
	leases, err := cli.Leases(ctx)
	if err != nil {
		return fmt.Errorf("etcd leases: %w", err)
	}
	for _, l := range leases.Leases {
		if _, err := cli.Revoke(ctx, l.ID); err != nil && !errors.Is(err, rpctypes.ErrLeaseNotFound) {
			return fmt.Errorf("etcd revoke: %w", err)
		}
	}
	if _, err := cli.Delete(ctx, "\x00", clientv3.WithFromKey()); err != nil {
		return fmt.Errorf("etcd delete: %w", err)
	}
	if _, err := cli.Put(ctx, etcdSetUpKey, setUpMark(secret)); err != nil {
		return fmt.Errorf("etcd put: %w", err)
	}
	return nil
}

// syncEtcdUsers changes only what is not right: each change makes every client
// log in again. `checkPasswords` needs authentication to be on; without it, the
// passwords of users that are there already are set again.
func syncEtcdUsers(ctx context.Context, cli *clientv3.Client, secret *corev1.Secret, checkPasswords bool) error {
	roles, err := cli.RoleList(ctx)
	if err != nil {
		return fmt.Errorf("etcd roles: %w", err)
	}
	for _, role := range roles.Roles {
		if _, ours := etcdUsers[role]; !ours && role != etcdRoot {
			if _, err := cli.RoleDelete(ctx, role); err != nil {
				return fmt.Errorf("etcd role %s: %w", role, err)
			}
		}
	}
	for _, role := range append([]string{etcdRoot}, sortedUsers()...) {
		if err := syncEtcdRole(ctx, cli, role, slices.Contains(roles.Roles, role)); err != nil {
			return fmt.Errorf("etcd role %s: %w", role, err)
		}
	}

	users, err := cli.UserList(ctx)
	if err != nil {
		return fmt.Errorf("etcd users: %w", err)
	}
	for _, user := range users.Users {
		if _, ours := etcdUsers[user]; !ours && user != etcdRoot {
			if _, err := cli.UserDelete(ctx, user); err != nil {
				return fmt.Errorf("etcd user %s: %w", user, err)
			}
		}
	}
	for _, user := range append([]string{etcdRoot}, sortedUsers()...) {
		password := string(secret.Data[etcdPasswordKey(user)])
		if err := syncEtcdUser(ctx, cli, user, password, slices.Contains(users.Users, user), checkPasswords); err != nil {
			return fmt.Errorf("etcd user %s: %w", user, err)
		}
	}
	return nil
}

func syncEtcdRole(ctx context.Context, cli *clientv3.Client, role string, exists bool) error {
	if !exists {
		if _, err := cli.RoleAdd(ctx, role); err != nil {
			return err
		}
	}
	if role == etcdRoot {
		return nil
	}
	type permission struct {
		key, end string
		kind     clientv3.PermissionType
	}
	want := map[permission]bool{}
	for _, g := range etcdUsers[role] {
		kind := clientv3.PermissionType(clientv3.PermRead)
		if g.write {
			kind = clientv3.PermissionType(clientv3.PermReadWrite)
		}
		want[permission{g.prefix, clientv3.GetPrefixRangeEnd(g.prefix), kind}] = true
	}
	has, err := cli.RoleGet(ctx, role)
	if err != nil {
		return err
	}
	for _, p := range has.Perm {
		got := permission{string(p.Key), string(p.RangeEnd), clientv3.PermissionType(p.PermType)}
		if want[got] {
			delete(want, got)
			continue
		}
		if _, err := cli.RoleRevokePermission(ctx, role, got.key, got.end); err != nil {
			return err
		}
	}
	for p := range want {
		if _, err := cli.RoleGrantPermission(ctx, role, p.key, p.end, p.kind); err != nil {
			return err
		}
	}
	return nil
}

func syncEtcdUser(ctx context.Context, cli *clientv3.Client, user, password string, exists, checkPassword bool) error {
	switch {
	case !exists:
		if _, err := cli.UserAdd(ctx, user, password); err != nil {
			return err
		}
	case checkPassword && user == etcdRoot: // this client has logged in with it
	default:
		if checkPassword {
			_, err := cli.Authenticate(ctx, user, password)
			if err == nil {
				break
			}
			if !errors.Is(err, rpctypes.ErrAuthFailed) {
				return err
			}
		}
		if _, err := cli.UserChangePassword(ctx, user, password); err != nil {
			return err
		}
	}
	has, err := cli.UserGet(ctx, user)
	if err != nil {
		return err
	}
	for _, role := range has.Roles {
		if role != user {
			if _, err := cli.UserRevokeRole(ctx, user, role); err != nil {
				return err
			}
		}
	}
	if !slices.Contains(has.Roles, user) {
		if _, err := cli.UserGrantRole(ctx, user, user); err != nil {
			return err
		}
	}
	return nil
}
