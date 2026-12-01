// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/objectstore"
)

type oneSecret struct {
	client.Reader
	data map[string][]byte
}

func (r oneSecret) Get(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	obj.(*corev1.Secret).Data = r.data
	return nil
}

func TestTheRecordedFieldsAndTheStoreClientReadS3sKeysAlike(t *testing.T) {
	for _, c := range []struct {
		name string
		data map[string][]byte
	}{
		{"keys", map[string][]byte{"accessKeyID": []byte("k"), "secretAccessKey": []byte("s"), "region": []byte("eu-central-1")}},
		{"keys with an endpoint", map[string][]byte{"accessKeyID": []byte("k"), "secretAccessKey": []byte("s"), "region": []byte("eu-central-1"), "endpoint": []byte("https://s3.example.test")}},
		{"keys without a region", map[string][]byte{"accessKeyID": []byte("k"), "secretAccessKey": []byte("s"), "endpoint": []byte("https://s3.example.test")}},
		{"an empty region", map[string][]byte{"accessKeyID": []byte("k"), "secretAccessKey": []byte("s"), "region": []byte("")}},
		{"a JSON file", map[string][]byte{"credentials.json": []byte(`{"accessKeyID":"k","secretAccessKey":"s","region":"eu-central-1","endpoint":"https://s3.example.test"}`)}},
		{"a JSON file without an endpoint", map[string][]byte{"credentials.json": []byte(`{"accessKeyID":"k","secretAccessKey":"s","region":"us-east-1"}`)}},
		{"a JSON file without a region", map[string][]byte{"credentials.json": []byte(`{"accessKeyID":"k","secretAccessKey":"s"}`)}},
		{"the first of two JSON files over keys", map[string][]byte{
			"region": []byte("us-west-2"), "endpoint": []byte("https://elsewhere.example.test"),
			"b.json": []byte(`{"region":"ap-south-1"}`), "a.json": []byte(`{"region":"eu-west-1","endpoint":"https://a.example.test"}`),
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			recorded, err := storeSecretFields(t.Context(), oneSecret{data: c.data}, "ns", "S3", "cp-etcd-backup")
			if err != nil {
				t.Fatal(err)
			}
			parsed, err := objectstore.ParseS3(c.data)
			if err != nil {
				t.Fatal(err)
			}
			if recorded == nil {
				recorded = &lodiav1alpha1.StoreSecretFields{}
			}
			if !ptr.Equal(recorded.Region, parsed.Region) || !ptr.Equal(recorded.Endpoint, parsed.Endpoint) {
				t.Errorf("the recorded fields have region %v and endpoint %v, the store client region %v and endpoint %v",
					ptr.Deref(recorded.Region, "unset"), ptr.Deref(recorded.Endpoint, "unset"), ptr.Deref(parsed.Region, "unset"), ptr.Deref(parsed.Endpoint, "unset"))
			}
		})
	}
}
