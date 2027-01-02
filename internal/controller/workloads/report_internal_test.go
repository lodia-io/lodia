// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package workloads

import (
	"maps"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/objectwrite"
	"go.lodia.io/lodia/internal/versions"
)

func deploymentOf(component, image string, replicas int32, status appsv1.DeploymentStatus) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Generation: 3},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{{Name: "konnectivity-server", Image: "registry.k8s.io/kas-network-proxy/proxy-server:v0.37.0"}},
				Containers:     []corev1.Container{{Name: "sidecar", Image: "registry.example/sidecar:v9.9.9"}, {Name: component, Image: image}},
			}},
		},
		Status: status,
	}
}

func TestTheVersionIsTheTagOfTheComponentsOwnImage(t *testing.T) {
	t.Parallel()
	images, ok := versions.For("v1.38.1")
	if !ok {
		t.Fatal("1.38 is not supported")
	}
	for component, image := range map[string]string{apiServer: images.APIServer, controllerManager: images.ControllerManager, scheduler: images.Scheduler} {
		if got := imageVersion(deploymentOf(component, image, 1, appsv1.DeploymentStatus{}), component); got != "v1.38.1" {
			t.Errorf("the version of %q is %q, want v1.38.1", image, got)
		}
	}
}

func TestTheVersionIsOfTheContainerNamedForTheComponent(t *testing.T) {
	t.Parallel()
	d := deploymentOf(apiServer, "registry.k8s.io/kube-apiserver:v1.38.1", 1, appsv1.DeploymentStatus{})
	if got := imageVersion(d, apiServer); got != "v1.38.1" {
		t.Errorf("the version is %q beside a sidecar at v9.9.9 and an init container at v0.37.0, want v1.38.1", got)
	}
	if got := imageVersion(d, scheduler); got != "" {
		t.Errorf("the version of a container the Deployment does not have is %q", got)
	}
}

var reported = time.Date(2026, 11, 26, 11, 5, 0, 0, time.UTC)

func progressed(s appsv1.DeploymentStatus, terminating int32, ago time.Duration) appsv1.DeploymentStatus {
	created := metav1.NewTime(reported.Add(-24 * time.Hour))
	s.TerminatingReplicas = &terminating
	s.Conditions = []appsv1.DeploymentCondition{
		{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionTrue, LastUpdateTime: created, LastTransitionTime: created},
		{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionTrue, LastUpdateTime: metav1.NewTime(reported.Add(-ago)), LastTransitionTime: created},
	}
	return s
}

func TestAComponentReportsTheVersionOnlyOnceEveryReplicaRunsIt(t *testing.T) {
	t.Parallel()
	const template = "registry.k8s.io/kube-controller-manager:v1.38.2"
	previous := lodiav1alpha1.ComponentStatus{
		RolloutCount: lodiav1alpha1.RolloutCount{DesiredReplicas: new(int32(9)), ReadyReplicas: new(int32(9))},
		Version:      "v1.38.1",
	}
	for _, c := range []struct {
		name     string
		replicas int32
		status   appsv1.DeploymentStatus
		previous lodiav1alpha1.ComponentStatus
		want     lodiav1alpha1.ComponentStatus
	}{
		{
			"every replica updated and available", 2,
			progressed(appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}, 0, time.Second), previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(2))), Version: "v1.38.2"},
		},
		{
			"one of two replicas updated", 2,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 1, ReadyReplicas: 2, AvailableReplicas: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(1))), Version: previous.Version},
		},
		{
			"every replica updated and one not available", 2,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 1, AvailableReplicas: 1}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 1, new(int32(1))), Version: previous.Version},
		},
		{
			"a surge that keeps the old replicas available", 2,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 4, UpdatedReplicas: 2, ReadyReplicas: 4, AvailableReplicas: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(0))), Version: previous.Version},
		},
		{
			"an old replica beside the new ones, which are all available", 1,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 1, ReadyReplicas: 2, AvailableReplicas: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(1, 1, new(int32(1))), Version: previous.Version},
		},
		{
			"an old pod that began to terminate a minute ago", 1,
			progressed(appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}, 1, time.Minute), previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(1, 1, new(int32(1))), Version: previous.Version},
		},
		{
			"a generation the Deployment controller has not observed", 2,
			appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, nil), Version: previous.Version},
		},
		{
			"0 of 0 replicas", 0,
			appsv1.DeploymentStatus{ObservedGeneration: 3}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(0, 0, new(int32(0))), Version: "v1.38.2"},
		},
		{
			"0 of 0 replicas, the generation not observed", 0,
			appsv1.DeploymentStatus{ObservedGeneration: 2}, previous,
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(0, 0, nil), Version: previous.Version},
		},
		{
			"no previous report", 1,
			appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}, lodiav1alpha1.ComponentStatus{},
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(1, 1, new(int32(1))), Version: "v1.38.2"},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := rolledOut(deploymentOf(controllerManager, template, c.replicas, c.status), controllerManager, c.previous, reported)
			if !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("the report is %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestAComponentWhoseDeploymentIsGoneKeepsItsReportWithNoReplicas(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name     string
		previous lodiav1alpha1.ComponentStatus
		want     lodiav1alpha1.ComponentStatus
	}{
		{"a version", lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(2))), Version: "v1.38.1"},
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(0, 0, nil), Version: "v1.38.1"}},
		{"a restart", lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(2))), RestartTime: &metav1.Time{Time: reported}},
			lodiav1alpha1.ComponentStatus{RolloutCount: counts(0, 0, nil), RestartTime: &metav1.Time{Time: reported}}},
		{"counts alone", lodiav1alpha1.ComponentStatus{RolloutCount: counts(2, 2, new(int32(2)))}, lodiav1alpha1.ComponentStatus{}},
		{"none", lodiav1alpha1.ComponentStatus{}, lodiav1alpha1.ComponentStatus{}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := rolledOut(nil, apiServer, c.previous, reported)
			if !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("the report is %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestAReportedRestartStaysWithoutAPodAndIsNeverTakenBack(t *testing.T) {
	t.Parallel()
	first, second := reported.Add(-2*time.Hour), reported.Add(-time.Hour)
	for _, c := range []struct {
		name                  string
		previous, stamp, want time.Time
		pods                  int32
	}{
		{"every pod restarted", first, second, second, 1},
		{"no pod", first, second, first, 0},
		{"a template of an earlier time", second, first, second, 1},
		{"a template without a time", first, time.Time{}, first, 1},
		{"neither a time nor a report", time.Time{}, time.Time{}, time.Time{}, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			previous := lodiav1alpha1.ComponentStatus{}
			if !c.previous.IsZero() {
				previous.RestartTime = &metav1.Time{Time: c.previous}
			}
			d := deploymentOf(controllerManager, "registry.k8s.io/kube-controller-manager:v1.38.1", c.pods,
				appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: c.pods, UpdatedReplicas: c.pods, ReadyReplicas: c.pods, AvailableReplicas: c.pods})
			if !c.stamp.IsZero() {
				d.Spec.Template.Annotations = map[string]string{lodiav1alpha1.RestartTimeAnnotation: c.stamp.Format(time.RFC3339)}
			}
			if got := rolledOut(d, controllerManager, previous, reported).RestartTime; (got == nil) != c.want.IsZero() || got != nil && !got.Time.Equal(c.want) {
				t.Errorf("restartTime is %v, want %s", got, c.want)
			}
		})
	}
}

func TestARestartThatWaitsForAPodPastItsTimeToEndSaysSo(t *testing.T) {
	t.Parallel()
	before, asked := reported.Add(-2*time.Hour), reported.Add(-time.Hour)
	whole := appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	for _, c := range []struct {
		name        string
		component   string
		terminating int32
		ago         time.Duration
		restarted   time.Time
		want        string
	}{
		{"a pod of the API server that began to terminate three minutes ago", apiServer, 1, 3 * time.Minute, before,
			"a rotation that restarts kube-apiserver waits for every pod of it, and pods of an older template still terminate (1): if their node is lost, see https://docs.lodia.io/operate/troubleshooting/#a-node-of-the-management-cluster-is-lost"},
		{"one of the controller manager", controllerManager, 1, 3 * time.Minute, before,
			"a rotation that restarts kube-controller-manager waits for every pod of it, and pods of an older template still terminate (1): if their node is lost, see https://docs.lodia.io/operate/troubleshooting/#a-node-of-the-management-cluster-is-lost"},
		{"one of the scheduler", scheduler, 1, 3 * time.Minute, before, ""},
		{"a pod that began a minute ago", apiServer, 1, time.Minute, before, ""},
		{"a pod that a drain evicts while no restart waits", apiServer, 1, 3 * time.Minute, asked, ""},
		{"no pod that terminates", apiServer, 0, 3 * time.Minute, before, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := deploymentOf(c.component, "registry.k8s.io/"+c.component+":v1.38.1", 1, progressed(whole, c.terminating, c.ago))
			d.Spec.Template.Annotations = map[string]string{lodiav1alpha1.RestartTimeAnnotation: asked.Format(time.RFC3339)}
			status := &lodiav1alpha1.ComponentsStatus{}
			slot(status, c.component).RestartTime = &metav1.Time{Time: c.restarted}
			var got []string
			for _, note := range lingering(map[string]*appsv1.Deployment{c.component: d}, status, reported) {
				got = append(got, note.Message)
			}
			if strings.Join(got, "; ") != c.want {
				t.Errorf("the notes are %q, want %q", got, c.want)
			}
		})
	}
}

func TestTheOthersRestartForAMemberOnceTheAPIServerHasAtTheVersionTheyFollow(t *testing.T) {
	t.Parallel()
	const at, earlier, version = "2026-11-26T11:00:00Z", "2026-11-26T10:00:00Z", "v1.38.1"
	record := lodiav1alpha1.MemberRestoreStatus{Member: "dev-etcd-0", DetectionTime: metav1.Date(2026, 11, 26, 11, 0, 0, 0, time.UTC)}
	whole := appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}
	with := func(change func(*appsv1.DeploymentStatus)) appsv1.DeploymentStatus {
		s := whole
		change(&s)
		return s
	}
	waits := map[string]string{apiServer: at, controllerManager: earlier}
	follow := map[string]string{apiServer: at, controllerManager: at, scheduler: at}
	for _, c := range []struct {
		name, runs, version string
		status              appsv1.DeploymentStatus
		want                map[string]string
	}{
		{"every replica restarted", at, version, whole, follow},
		{"an old pod that began to terminate a minute ago", at, version, progressed(whole, 1, time.Minute), waits},
		{"an old pod that began to terminate two minutes ago", at, version, progressed(whole, 1, 2*time.Minute), follow},
		{"one replica not updated", at, version, with(func(s *appsv1.DeploymentStatus) { s.UpdatedReplicas = 1 }), waits},
		{"an old replica beside the new ones, which are all available", at, version, with(func(s *appsv1.DeploymentStatus) {
			s.Replicas, s.ReadyReplicas, s.AvailableReplicas = 3, 3, 3
		}), waits},
		{"the generation not observed", at, version, with(func(s *appsv1.DeploymentStatus) { s.ObservedGeneration = 2 }), waits},
		{"restarted for an earlier one", earlier, version, whole, waits},
		{"never restarted", "", version, whole, waits},
		{"at a version that is not on record yet", at, "v1.38.2", whole, waits},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := deploymentOf(apiServer, "registry.k8s.io/kube-apiserver:"+c.version, 2, c.status)
			d.Spec.Template.Annotations = map[string]string{lodiav1alpha1.MemberRestoreDetectionTimeAnnotation: c.runs}
			manager := deploymentOf(controllerManager, "registry.k8s.io/kube-controller-manager:"+version, 1, whole)
			manager.Spec.Template.Annotations = map[string]string{lodiav1alpha1.MemberRestoreDetectionTimeAnnotation: earlier}
			cp := &lodiav1alpha1.ControlPlane{Status: lodiav1alpha1.ControlPlaneStatus{MemberRestore: record,
				Components: &lodiav1alpha1.ComponentsStatus{APIServer: lodiav1alpha1.ComponentStatus{Version: version}}}}
			if got := restarts(cp, map[string]*appsv1.Deployment{apiServer: d, controllerManager: manager}, reported); !maps.Equal(got, c.want) {
				t.Errorf("the components restart for %v, want %v", got, c.want)
			}
		})
	}
}

func TestAMembersRestoreIsCompleteOnceNoPodOfAnOlderTemplateIsLeft(t *testing.T) {
	t.Parallel()
	const at = "2026-11-26T11:00:00Z"
	now := time.Date(2026, 11, 26, 11, 5, 0, 0, time.UTC)
	record := lodiav1alpha1.MemberRestoreStatus{Member: "dev-etcd-0", DetectionTime: metav1.Date(2026, 11, 26, 11, 0, 0, 0, time.UTC)}
	complete := record
	complete.CompletionTime = &metav1.Time{Time: now}
	for _, c := range []struct {
		name     string
		record   lodiav1alpha1.MemberRestoreStatus
		change   func(map[string]*appsv1.Deployment)
		complete bool
	}{
		{"every component whole", record, func(map[string]*appsv1.Deployment) {}, true},
		{"a controller manager at 0 replicas", record, func(d map[string]*appsv1.Deployment) {
			d[controllerManager].Spec.Replicas = new(int32(0))
			d[controllerManager].Status = appsv1.DeploymentStatus{ObservedGeneration: 3}
		}, true},
		{"an old pod still terminates", record, func(d map[string]*appsv1.Deployment) {
			d[scheduler].Status.TerminatingReplicas = new(int32(1))
		}, false},
		{"one of an earlier restore", record, func(d map[string]*appsv1.Deployment) {
			d[scheduler].Spec.Template.Annotations[lodiav1alpha1.MemberRestoreDetectionTimeAnnotation] = "2026-11-26T10:00:00Z"
		}, false},
		{"one without a Deployment", record, func(d map[string]*appsv1.Deployment) { delete(d, scheduler) }, false},
		{"complete before", complete, func(map[string]*appsv1.Deployment) {}, false},
		{"no record", lodiav1alpha1.MemberRestoreStatus{}, func(map[string]*appsv1.Deployment) {}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			deployments := map[string]*appsv1.Deployment{}
			for _, component := range components {
				d := deploymentOf(component, "registry.k8s.io/"+component+":v1.38.1", 1,
					appsv1.DeploymentStatus{ObservedGeneration: 3, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1})
				d.Spec.Template.Annotations = map[string]string{lodiav1alpha1.MemberRestoreDetectionTimeAnnotation: at}
				deployments[component] = d
			}
			c.change(deployments)
			got := restarted(c.record, deployments, now)
			if (got != nil) != c.complete || got != nil && !equality.Semantic.DeepEqual(*got, complete) {
				t.Errorf("the restore is %+v, want it complete: %t", got, c.complete)
			}
		})
	}
}

func TestTheEndOfAMembersRestoreIsLaidOverTheRecordThatItIsOfAlone(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 11, 26, 11, 0, 0, 0, time.UTC)
	first := lodiav1alpha1.MemberRestoreStatus{Member: "dev-etcd-0", DetectionTime: metav1.Time{Time: at}}
	complete, second := first, first
	complete.CompletionTime, second.DetectionTime = &metav1.Time{Time: at.Add(5 * time.Minute)}, metav1.Time{Time: at.Add(4 * time.Minute)}
	for _, c := range []struct {
		name         string
		newest, want lodiav1alpha1.MemberRestoreStatus
	}{
		{"the record that the pass went by", first, complete},
		{"the next one, which another leader wrote during the pass", second, second},
	} {
		t.Run(c.name, func(t *testing.T) {
			next := &lodiav1alpha1.ControlPlane{Status: lodiav1alpha1.ControlPlaneStatus{MemberRestore: c.newest}}
			deployed := &Deployed{known: true, restarted: &complete, apiServer: finding{conditionType: lodiav1alpha1.ConditionAPIServerReady}}
			deployed.Lay(next, (objectwrite.Writer{Memory: &objectwrite.Memory{}}).Pass(next, false))
			if got := next.Status.MemberRestore; !equality.Semantic.DeepEqual(got, c.want) {
				t.Errorf("status.memberRestore is %+v, want %+v", got, c.want)
			}
		})
	}
}

func counts(total, ready int32, updated *int32) lodiav1alpha1.RolloutCount {
	return lodiav1alpha1.RolloutCount{DesiredReplicas: new(total), ReadyReplicas: new(ready), UpdatedReplicas: updated}
}
