// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"encoding/json"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/structured-merge-diff/v6/typed"
)

func AnswerTo(apply []byte) ([]byte, error) {
	obj := &unstructured.Unstructured{}
	if err := json.Unmarshal(apply, &obj.Object); err != nil {
		return nil, err
	}
	applied, err := typed.DeducedParseableType.FromUnstructured(obj.Object)
	if err != nil {
		return nil, err
	}
	set, err := applied.ToFieldSet()
	if err != nil {
		return nil, err
	}
	fields, err := set.ToJSON()
	if err != nil {
		return nil, err
	}
	obj.SetUID("7a3c")
	obj.SetResourceVersion("42")
	obj.SetManagedFields([]metav1.ManagedFieldsEntry{{Manager: FieldManager, Operation: metav1.ManagedFieldsOperationApply, FieldsV1: metav1.NewFieldsV1(string(fields))}})
	return obj.MarshalJSON()
}
