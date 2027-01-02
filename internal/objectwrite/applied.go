// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package objectwrite

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// applied is what an apply left of an object.
// While that stands, an apply of the same content would change nothing.
type applied struct {
	content string
	uid     types.UID
	// generation tells of every change of a spec, also of a field that nobody had set.
	generation int64
	// entry is the manager's own in managedFields, which loses a field once another has changed its value.
	// Its time tells of other values under the same fields, where a kind has no generation.
	entry string
}

func appliedAs(manager, content string, stored client.Object) applied {
	var entry strings.Builder
	for _, e := range stored.GetManagedFields() {
		if e.Manager == manager && e.Operation == metav1.ManagedFieldsOperationApply {
			entry.WriteString(digest(e.FieldsV1) + " " + strconv.FormatInt(ptr.Deref(e.Time, metav1.Time{}).Unix(), 10) + "\n")
		}
	}
	return applied{content: content, uid: stored.GetUID(), generation: stored.GetGeneration(), entry: entry.String()}
}

// KeepDigests leaves of managedFields only what Lodia's managers have applied, with a digest in the place of the fields.
// The digest is a JSON string, since a merge patch marshals a cached object whole.
func KeepDigests(obj metav1.Object) {
	var kept []metav1.ManagedFieldsEntry
	for _, e := range obj.GetManagedFields() {
		if strings.HasPrefix(e.Manager, "lodia/") && e.Operation == metav1.ManagedFieldsOperationApply {
			e.FieldsV1 = metav1.NewFieldsV1(strconv.Quote(digest(e.FieldsV1)))
			kept = append(kept, e)
		}
	}
	obj.SetManagedFields(kept)
}

// digest also takes what KeepDigests has left, and is empty for an entry without fields.
// A typed object has the API server's bytes, whose keys sort a port as a number, and an unstructured one Go's, which sort it as text
// (sigs.k8s.io/structured-merge-diff/v6@v6.4.2 fieldpath/serialize.go#L79-L165).
func digest(fields *metav1.FieldsV1) string {
	var set any
	if err := json.Unmarshal(fields.GetRawBytes(), &set); err != nil {
		return ""
	}
	if done, ok := set.(string); ok {
		return done
	}
	canonical, err := sum(set)
	if err != nil {
		return ""
	}
	return canonical
}

func contentOf(sent *unstructured.Unstructured) (string, error) {
	// Every write of the members' controller moves the version that an apply of the StatefulSet is locked on, and only its first apply names no UID.
	version, uid := sent.GetResourceVersion(), sent.GetUID()
	defer func() {
		sent.SetResourceVersion(version)
		sent.SetUID(uid)
	}()
	sent.SetResourceVersion("")
	sent.SetUID("")
	return sum(sent.Object)
}

// sum is of v as canonical JSON: encoding/json sorts the keys of a map.
func sum(v any) (string, error) {
	canonical, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(canonical)
	return hex.EncodeToString(digest[:]), nil
}
