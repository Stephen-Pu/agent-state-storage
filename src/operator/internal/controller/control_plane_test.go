package controller

import (
	"context"
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// controlPlane returns the StatefulSet, or nil when there is none.
func controlPlane(t *testing.T, cli client.Client, c *kvcachev1alpha1.KVCacheCluster) *appsv1.StatefulSet {
	t.Helper()
	var sts appsv1.StatefulSet
	err := cli.Get(context.Background(),
		client.ObjectKey{Namespace: c.Namespace, Name: childName(c.Name, "cp")}, &sts)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return &sts
}

func expectControlPlane(t *testing.T, cli client.Client, c *kvcachev1alpha1.KVCacheCluster,
	status metav1.ConditionStatus, reason, inMessage string) {
	t.Helper()
	var got kvcachev1alpha1.KVCacheCluster
	if err := cli.Get(context.Background(), client.ObjectKeyFromObject(c), &got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, "ControlPlaneReady")
	if cond == nil {
		t.Fatal("no ControlPlaneReady condition")
	}
	if cond.Status != status || cond.Reason != reason || !strings.Contains(cond.Message, inMessage) {
		t.Errorf("ControlPlaneReady = %s/%s %q, want %s/%s and %q",
			cond.Status, cond.Reason, cond.Message, status, reason, inMessage)
	}
}

// The node image has no control plane, so there is no default to fall back to.
func TestControlPlaneNeedsAnImage(t *testing.T) {
	for name, spec := range map[string]*kvcachev1alpha1.ControlPlaneSpec{
		"no section": nil, "only replicas": {Replicas: 1},
	} {
		t.Run(name, func(t *testing.T) {
			c := sampleCluster()
			c.Spec.ControlPlane = spec
			r, cli := newReconciler(t, c)
			reconcileOnce(t, r, c)
			if controlPlane(t, cli, c) != nil {
				t.Error("made a control plane without an image")
			}
			expectControlPlane(t, cli, c, metav1.ConditionFalse, "ImageNotSpecified", "spec.controlPlane.image")
			if !nodesExist(t, cli) {
				t.Error("the nodes wait for the control plane")
			}

			change(t, cli, c, func(s *kvcachev1alpha1.KVCacheClusterSpec) {
				s.ControlPlane = &kvcachev1alpha1.ControlPlaneSpec{Image: "cp:1", Replicas: 1}
			})
			reconcileOnce(t, r, c)
			sts := controlPlane(t, cli, c)
			if sts == nil || sts.Spec.Template.Spec.Containers[0].Image != "cp:1" {
				t.Fatalf("control plane after the image was set: %+v", sts)
			}
			expectControlPlane(t, cli, c, metav1.ConditionFalse, "BelowReplicaTarget", "")

			sts.Status.ReadyReplicas = 1
			if err := cli.Status().Update(context.Background(), sts); err != nil {
				t.Fatal(err)
			}
			reconcileOnce(t, r, c)
			expectControlPlane(t, cli, c, metav1.ConditionTrue, "AllReplicasReady", "")
		})
	}
}

// A control plane that exists keeps its image, and still gets every other
// change, for example the one that takes the CA key away.
func TestControlPlaneKeepsItsImageWhenItIsRemovedFromTheSpec(t *testing.T) {
	c := sampleCluster()
	c.Spec.ControlPlane = &kvcachev1alpha1.ControlPlaneSpec{Image: "cp:1", Replicas: 1}
	r, cli := newReconciler(t, c)
	reconcileOnce(t, r, c)
	sts := controlPlane(t, cli, c)
	for _, v := range sts.Spec.Template.Spec.Volumes {
		if v.Name == mtlsVolume {
			v.Secret.Items = nil
		}
	}
	if err := cli.Update(context.Background(), sts); err != nil {
		t.Fatal(err)
	}
	sts.Status.ReadyReplicas = 1
	if err := cli.Status().Update(context.Background(), sts); err != nil {
		t.Fatal(err)
	}

	change(t, cli, c, func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.ControlPlane = &kvcachev1alpha1.ControlPlaneSpec{Replicas: 1}
	})
	reconcileOnce(t, r, c)
	sts = controlPlane(t, cli, c)
	if sts == nil || sts.Spec.Template.Spec.Containers[0].Image != "cp:1" {
		t.Fatalf("control plane after the image was removed: %+v", sts)
	}
	if len(mountedMtlsKeys(sts)) != 3 {
		t.Error("the control plane still mounts the CA key")
	}
	expectControlPlane(t, cli, c, metav1.ConditionTrue, "AllReplicasReady", "spec.controlPlane.image")
}

// The control plane serves HTTP on 7100 and gRPC on 7101.
func TestControlPlanePorts(t *testing.T) {
	c := sampleCluster()
	r, cli := newReconciler(t, c)
	reconcileOnce(t, r, c)
	var svc corev1.Service
	if err := cli.Get(context.Background(),
		client.ObjectKey{Namespace: c.Namespace, Name: childName(c.Name, "cp")}, &svc); err != nil {
		t.Fatal(err)
	}
	got := map[string]int32{}
	for _, p := range svc.Spec.Ports {
		got[p.Name] = p.TargetPort.IntVal
	}
	if len(got) != 2 || got["grpc"] != 7101 || got["http"] != 7100 {
		t.Errorf("service ports %v", got)
	}
	ctr := controlPlane(t, cli, c).Spec.Template.Spec.Containers[0]
	args := strings.Join(ctr.Args, " ")
	if !strings.Contains(args, "--listen=:7100") || !strings.Contains(args, "--grpc-listen=:7101") {
		t.Errorf("args %s", args)
	}
	probe := ctr.ReadinessProbe.HTTPGet
	if probe == nil || probe.Path != "/readyz" || probe.Port.String() != "http" {
		t.Errorf("readiness probe %+v", ctr.ReadinessProbe)
	}
}

// A cluster made with the name of a deleted one can meet its control plane. It
// must not take over the image, count its pods or change it.
func TestControlPlaneOfAnotherOwnerIsLeftAlone(t *testing.T) {
	deleted := sampleCluster()
	deleted.UID = "uid-a"
	deleted.Spec.ControlPlane = &kvcachev1alpha1.ControlPlaneSpec{Image: "cp:a", Replicas: 1}
	for name, tc := range map[string]struct {
		image  string
		orphan bool
		after  string // the condition once the old one is gone
	}{
		"deleted cluster, no image": {"", false, "ImageNotSpecified"},
		"deleted cluster, image":    {"cp:b", false, "BelowReplicaTarget"},
		"no owner, no image":        {"", true, "ImageNotSpecified"},
		"no owner, image":           {"cp:b", true, "BelowReplicaTarget"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			c := sampleCluster()
			c.UID = "uid-b"
			c.Spec.ControlPlane = &kvcachev1alpha1.ControlPlaneSpec{Image: tc.image, Replicas: 1}
			r, cli := newReconciler(t, c)
			withSecrets(t, r, c)
			old := DesiredControlPlaneStatefulSet(deleted, "cp:a", false)
			if !tc.orphan {
				if err := controllerutil.SetControllerReference(deleted, old, r.Scheme); err != nil {
					t.Fatal(err)
				}
			}
			old.Status.ReadyReplicas = 1
			if err := cli.Create(ctx, old); err != nil {
				t.Fatal(err)
			}
			before := controlPlane(t, cli, c)

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)})
			if err != nil {
				t.Fatal(err)
			}
			if after := controlPlane(t, cli, c); !reflect.DeepEqual(before, after) {
				t.Errorf("changed the other control plane: %+v", after)
			}
			var svc corev1.Service
			if err := cli.Get(ctx, client.ObjectKeyFromObject(old), &svc); !apierrors.IsNotFound(err) {
				t.Errorf("made a Service for the other control plane (err %v)", err)
			}
			expectControlPlane(t, cli, c, metav1.ConditionFalse, "NotOwned", old.Name)
			if !nodesExist(t, cli) {
				t.Error("the nodes wait for the control plane")
			}
			// Nothing tells the operator when an object without an owner goes away.
			if res.RequeueAfter > heldRequeueInterval {
				t.Errorf("looks again after %s", res.RequeueAfter)
			}

			if err := cli.Delete(ctx, before); err != nil {
				t.Fatal(err)
			}
			reconcileOnce(t, r, c)
			expectControlPlane(t, cli, c, metav1.ConditionFalse, tc.after, "")
			sts := controlPlane(t, cli, c)
			if (sts != nil) != (tc.image != "") {
				t.Fatalf("control plane after the old one was deleted: %+v", sts)
			}
			if sts != nil && (sts.Spec.Template.Spec.Containers[0].Image != "cp:b" || !metav1.IsControlledBy(sts, c)) {
				t.Errorf("not the control plane of this cluster: %+v", sts)
			}
		})
	}
}
