// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"bytes"
	"encoding/json"
	"slices"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"
	"sigs.k8s.io/structured-merge-diff/v6/value"

	"go.lodia.io/lodia/internal/jsonscan"
)

const (
	// maxFieldsRaw is past what an apply of any object of the render leaves in managedFields.
	maxFieldsRaw = 32 << 10
	// maxListRaw is past any list of the render.
	// It bounds the search for Lodia's elements among those that others add: a longer list counts as changed.
	maxListRaw = 32 << 10
)

// stands says whether an apply of rendered would change nothing of the object in answer, of which Lodia has applied fields.
// managedFields leaves out what names an object
// (https://github.com/kubernetes/apimachinery/blob/v0.37.4/pkg/util/managedfields/internal/stripmeta.go#L38-L51).
func stands(rendered map[string]any, answer []byte, fields *fieldpath.Set) bool {
	fields.Insert(fieldpath.MakePathOrDie("apiVersion"))
	fields.Insert(fieldpath.MakePathOrDie("kind"))
	fields.Insert(fieldpath.MakePathOrDie("metadata", "name"))
	if _, ok, _ := unstructured.NestedFieldNoCopy(rendered, "metadata", "namespace"); ok {
		fields.Insert(fieldpath.MakePathOrDie("metadata", "namespace"))
	}
	return same(rendered, answer, fields)
}

// same says whether answer has every value of rendered, and fields name what rendered has and nothing else.
// One more is a field of a former render, and one fewer a field that somebody else has changed.
// What answer has beside rendered is a default or another's.
// Within a value that the API takes whole, such as a node selector, managedFields names no field: fields is nil there, and answer has to have nothing else.
func same(rendered any, answer []byte, fields *fieldpath.Set) bool {
	switch rendered := rendered.(type) {
	case map[string]any:
		found, more := make(map[string][]byte, len(rendered)), false
		if err := jsonscan.Walk("", answer, func(key, value []byte) error {
			if _, ok := rendered[string(key)]; ok {
				found[string(key)] = value
			} else {
				more = true
			}
			return nil
		}); err != nil {
			return false
		}
		for name, value := range rendered {
			answer, ok := found[name]
			below, named := within(fields, func(e fieldpath.PathElement) bool { return e.FieldName != nil && *e.FieldName == name })
			if !ok || !named || !same(value, answer, below) {
				return false
			}
		}
		if fields == nil {
			// It is nil for an empty map, too, and what others add to one stays: the render has none that the API takes whole.
			return !more || len(rendered) == 0
		}
		return count(fields) == len(rendered)
	case []any:
		if answer[0] != '[' || fields != nil && (len(answer) > maxListRaw || count(fields) != len(rendered)) {
			return false
		}
		i := 0
		for element := range jsonscan.Elements(answer) {
			below, named := within(fields, func(e fieldpath.PathElement) bool { return isOf(e, element) })
			if !named {
				continue
			}
			if i == len(rendered) || !same(rendered[i], element, below) {
				return false
			}
			i++
		}
		return i == len(rendered)
	case string:
		// JSON takes six bytes at most for one of a string.
		text, err := jsonscan.Text("", answer, 6*len(rendered))
		return err == nil && text == rendered
	}
	canonical, err := json.Marshal(rendered)
	return err == nil && bytes.Equal(canonical, answer)
}

// within returns the fields below the one that is meant, and says whether there is that one.
func within(fields *fieldpath.Set, meant func(fieldpath.PathElement) bool) (*fieldpath.Set, bool) {
	if fields == nil {
		return nil, true
	}
	var below *fieldpath.Set
	fields.Children.Iterate(func(e fieldpath.PathElement) {
		if below == nil && meant(e) {
			below, _ = fields.Children.Get(e)
		}
	})
	named := below != nil
	fields.Members.Iterate(func(e fieldpath.PathElement) { named = named || meant(e) })
	return below, named
}

func count(fields *fieldpath.Set) int {
	n := fields.Members.Size()
	fields.Children.Iterate(func(e fieldpath.PathElement) {
		if !fields.Members.Has(e) {
			n++
		}
	})
	return n
}

// isOf says whether e is how managedFields names element in its list, by its keys.
// A set, whose elements are named by their values, is not in the render.
func isOf(e fieldpath.PathElement, element []byte) bool {
	if e.Key == nil {
		return false
	}
	left := len(*e.Key)
	err := jsonscan.Walk("", element, func(name, raw []byte) error {
		i := slices.IndexFunc(*e.Key, func(key value.Field) bool { return key.Name == string(name) })
		if i < 0 {
			return nil
		}
		found, err := value.FromJSON(raw)
		if err == nil && value.Equals((*e.Key)[i].Value, found) {
			left--
		}
		return err
	})
	return err == nil && left == 0
}
