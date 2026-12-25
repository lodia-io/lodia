// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e && (restore || upgrade)

package e2e

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

const (
	s3Bucket  = "lodia-e2e"
	s3Region  = "us-east-1"
	versitygw = "mirror.gcr.io/versity/versitygw:v1.10.0@sha256:89cad13cc981986ee284cbafea4613f9533ce6fd5f37a2c96c4c4fb8adb3a316"
	awsCLI    = "mirror.gcr.io/amazon/aws-cli:2.39.3@sha256:d557b3524475d70dd3104cf44d96568ee3188897b73a6ece2b37aa50e1af362f"
)

type s3Store struct {
	namespace, secret string
	versioned         bool
}

var plainStore = s3Store{namespace: "lodia-e2e-s3", secret: "e2e-s3"}

func (s s3Store) endpoint() string {
	return "http://versitygw." + s.namespace + ".svc:7070"
}

func (s s3Store) start(ctx context.Context, t *testing.T, k8s client.Client) {
	t.Helper()
	access, secret := random(t, 10), random(t, 20)
	labels := map[string]string{"app.kubernetes.io/name": "versitygw"}
	keys := map[string]string{"accessKeyID": access, "secretAccessKey": secret}
	args := []string{"--port", ":7070", "posix"}
	if s.versioned {
		args = append(args, "--versioning-dir", "/versions")
	}
	namespacesGone(ctx, t, k8s, s.namespace)
	create(ctx, t, k8s, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: s.namespace}})
	create(ctx, t, k8s, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: "root"}, StringData: keys})
	create(ctx, t, k8s, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: "versitygw"},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:           "versitygw",
						Image:          versitygw,
						Args:           append(args, "/data"),
						Env:            []corev1.EnvVar{rootKey("ROOT_ACCESS_KEY", "accessKeyID"), rootKey("ROOT_SECRET_KEY", "secretAccessKey")},
						Ports:          []corev1.ContainerPort{{Name: "s3", ContainerPort: 7070}},
						ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromString("s3")}}},
						VolumeMounts:   []corev1.VolumeMount{{Name: "data", MountPath: "/data"}, {Name: "versions", MountPath: "/versions"}},
					}},
					Volumes: []corev1.Volume{
						{Name: "data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
						{Name: "versions", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
					},
				},
			},
		},
	})
	create(ctx, t, k8s, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: "versitygw"},
		Spec:       corev1.ServiceSpec{Selector: labels, Ports: []corev1.ServicePort{{Name: "s3", Port: 7070, TargetPort: intstr.FromString("s3")}}},
	})
	until(ctx, t, 3*time.Minute, "versitygw of "+s.namespace+" is Available", func(ctx context.Context) error {
		deployment := &appsv1.Deployment{}
		if err := k8s.Get(ctx, client.ObjectKey{Namespace: s.namespace, Name: "versitygw"}, deployment); err != nil {
			return err
		}
		for _, c := range deployment.Status.Conditions {
			if c.Type == appsv1.DeploymentAvailable && c.Status == corev1.ConditionTrue {
				return nil
			}
		}
		return fmt.Errorf("conditions %+v", deployment.Status.Conditions)
	})
	s.aws(ctx, t, k8s, "bucket", "s3api", "create-bucket", "--bucket", s3Bucket)
	if s.versioned {
		s.aws(ctx, t, k8s, "versioning", "s3api", "put-bucket-versioning", "--bucket", s3Bucket, "--versioning-configuration", "Status=Enabled")
	}
	keys["region"], keys["s3ForcePathStyle"] = s3Region, "true"
	create(ctx, t, k8s, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: operatorNamespace, Name: s.secret}, StringData: keys})
}

func (s s3Store) stop(ctx context.Context, t *testing.T, k8s client.Client) {
	t.Helper()
	if err := client.IgnoreNotFound(k8s.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: operatorNamespace, Name: s.secret}})); err != nil {
		t.Error(err)
	}
	namespacesGone(ctx, t, k8s, s.namespace)
}

func closeStoreTenant(ctx context.Context, t *testing.T, k8s client.Client, key client.ObjectKey, class string) {
	t.Helper()
	if k8s == nil {
		return
	}
	namespacesGone(ctx, t, k8s, key.Namespace)
	if err := client.IgnoreNotFound(k8s.Delete(ctx, &lodiav1alpha1.DatastoreClass{ObjectMeta: metav1.ObjectMeta{Name: class}})); err != nil {
		t.Error(err)
	}
	plainStore.stop(ctx, t, k8s)
}

func namespacesGone(ctx context.Context, t *testing.T, k8s client.Client, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := client.IgnoreNotFound(k8s.Delete(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}})); err != nil {
			t.Error(err)
		}
	}
	until(ctx, t, 5*time.Minute, "namespaces "+strings.Join(names, ", ")+" are gone", func(ctx context.Context) error {
		for _, name := range names {
			if err := gone(k8s.Get(ctx, client.ObjectKey{Name: name}, &corev1.Namespace{})); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
		return nil
	})
}

func rootKey(name, key string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "root"}, Key: key}}}
}

func (s s3Store) aws(ctx context.Context, t *testing.T, k8s client.Client, name string, args ...string) {
	t.Helper()
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: name},
		Spec: batchv1.JobSpec{
			BackoffLimit: new(int32(3)),
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{{
					Name:  "aws",
					Image: awsCLI,
					Args:  append([]string{"--endpoint-url", s.endpoint()}, args...),
					Env: []corev1.EnvVar{
						rootKey("AWS_ACCESS_KEY_ID", "accessKeyID"), rootKey("AWS_SECRET_ACCESS_KEY", "secretAccessKey"),
						{Name: "AWS_DEFAULT_REGION", Value: s3Region},
					},
				}},
			}},
		},
	}
	create(ctx, t, k8s, job)
	until(ctx, t, 3*time.Minute, "the Job "+name+" completed", func(ctx context.Context) error {
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(job), job); err != nil {
			return err
		}
		for _, c := range job.Status.Conditions {
			if c.Type == batchv1.JobComplete && c.Status == corev1.ConditionTrue {
				return nil
			}
		}
		return fmt.Errorf("conditions %+v", job.Status.Conditions)
	})
}

func (s s3Store) awsOutput(ctx context.Context, t *testing.T, k8s client.Client, logs kubernetes.Interface, name string, args ...string) []byte {
	t.Helper()
	s.aws(ctx, t, k8s, name, args...)
	pods := &corev1.PodList{}
	if err := k8s.List(ctx, pods, client.InNamespace(s.namespace), client.MatchingLabels{batchv1.JobNameLabel: name}); err != nil {
		t.Fatal(err)
	}
	for _, pod := range pods.Items {
		if pod.Status.Phase == corev1.PodSucceeded {
			raw, err := logs.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{}).DoRaw(ctx)
			if err != nil {
				t.Fatal(err)
			}
			return raw
		}
	}
	t.Fatalf("no pod of Job %s succeeded: %d pods", name, len(pods.Items))
	return nil
}

func random(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}
