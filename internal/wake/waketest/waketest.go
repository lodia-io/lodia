// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package waketest checks a controller's watch of its ControlPlane field by field.
package waketest

import (
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

var (
	timeType        = reflect.TypeFor[metav1.Time]()
	quantityType    = reflect.TypeFor[resource.Quantity]()
	typeMetaType    = reflect.TypeFor[metav1.TypeMeta]()
	conditionStruct = reflect.TypeFor[metav1.Condition]()
	plainKey        = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	start           = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
)

// unchanged are the fields that an update never changes, or that change with every update.
var unchanged = []string{"metadata.name", "metadata.namespace", "metadata.resourceVersion", "metadata.managedFields"}

var conditionTypes = []string{
	lodiav1alpha1.ConditionCertificatesReady, lodiav1alpha1.ConditionAccessReady, lodiav1alpha1.ConditionCAValidityAcceptable,
	lodiav1alpha1.ConditionDatastoreReady, lodiav1alpha1.ConditionAPIServerReady, lodiav1alpha1.ConditionRoutesReady,
	lodiav1alpha1.ConditionLoadBalancerReady, lodiav1alpha1.ConditionAddonsApplied, lodiav1alpha1.ConditionAddonsAvailable,
	lodiav1alpha1.ConditionReachable, lodiav1alpha1.ConditionControllersLeading, lodiav1alpha1.ConditionControllerManagerHeld,
	lodiav1alpha1.ConditionBackupReady, lodiav1alpha1.ConditionRehearsed, lodiav1alpha1.ConditionProgressing, lodiav1alpha1.ConditionReady,
	"Example",
}

// Full is a ControlPlane with every field of the API set, and every condition type with all its parts and False.
// It holds every annotation and finalizer Lodia knows, and one it does not.
func Full() *lodiav1alpha1.ControlPlane {
	cp := &lodiav1alpha1.ControlPlane{}
	fill(reflect.ValueOf(cp).Elem())
	cp.TypeMeta = metav1.TypeMeta{APIVersion: lodiav1alpha1.GroupVersion.String(), Kind: "ControlPlane"}
	cp.Name, cp.Namespace, cp.ResourceVersion, cp.ManagedFields = "dev", "team-a", "1", nil
	cp.Annotations = map[string]string{
		lodiav1alpha1.MaintainRequestedAtAnnotation: "2026-12-01T00:00:00Z",
		lodiav1alpha1.DeletionConfirmedAnnotation:   "true",
		lodiav1alpha1.KeepSnapshotsAnnotation:       "true",
		"example.com/note":                          "a",
	}
	cp.Finalizers = []string{lodiav1alpha1.DatastoreFinalizer, "example.com/finalizer"}
	cp.Spec.RestoreFrom.Release = lodiav1alpha1.RestoreReleased
	cp.Status.Conditions = nil
	for _, t := range conditionTypes {
		cp.Status.Conditions = append(cp.Status.Conditions, metav1.Condition{
			Type: t, Status: metav1.ConditionFalse, ObservedGeneration: 1, LastTransitionTime: metav1.NewTime(start), Reason: "Example", Message: "a",
		})
	}
	return cp
}

// Wakes fails t unless an update of Full that changes one field wakes p exactly where want names the field.
// A field is named by its path, or by a path that the field's begins with, followed by "." or "[".
// A path joins JSON names with ".", and puts in brackets a map key outside [A-Za-z0-9_-] and a condition's type.
// An element of a list is in brackets too: its name, its value in a list of strings, else its index.
func Wakes(t *testing.T, p predicate.Predicate, want ...string) {
	t.Helper()
	wakes(t, p, true, want)
}

// WakesButFor fails t unless such an update wakes p exactly where fields does not name the field.
func WakesButFor(t *testing.T, p predicate.Predicate, fields ...string) {
	t.Helper()
	wakes(t, p, false, fields)
}

// wakes wants p to wake for the fields named, or for all but those.
func wakes(t *testing.T, p predicate.Predicate, named bool, fields []string) {
	t.Helper()
	touched := Full()
	touched.ResourceVersion = "2"
	if p.Update(event.UpdateEvent{ObjectOld: Full(), ObjectNew: touched}) {
		t.Error("an update that changes no field wakes it")
	}
	found := map[string]bool{}
	for i := range len(leaves(Full())) {
		before, after := Full(), Full()
		from, leaf := leaves(before)[i], leaves(after)[i]
		if leaf.prepare != nil {
			from.prepare()
			leaf.prepare()
		}
		leaf.change()
		after.ResourceVersion = "2"
		wanted := !named
		for _, field := range fields {
			if leaf.path == field || strings.HasPrefix(leaf.path, field+".") || strings.HasPrefix(leaf.path, field+"[") {
				found[field], wanted = true, named
			}
		}
		if woke := p.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: after}); woke != wanted {
			t.Errorf("a change of %s wakes it: %t, want %t", leaf.path, woke, wanted)
		}
	}
	for _, field := range fields {
		if !found[field] {
			t.Errorf("%s is no field of the ControlPlane", field)
		}
	}
}

// leaf is one change of after; prepare, where it is set, is made to before and after first.
type leaf struct {
	path            string
	prepare, change func()
}

func leaves(cp *lodiav1alpha1.ControlPlane) []leaf {
	var out []leaf
	walk(reflect.ValueOf(cp).Elem(), "", &out)
	return out
}

func walk(v reflect.Value, path string, out *[]leaf) {
	if slices.Contains(unchanged, path) {
		return
	}
	switch v.Type() {
	case timeType, quantityType:
		*out = append(*out, leaf{path: path, change: func() { v.Set(changed(v)) }})
		return
	case conditionStruct:
		condition(v.Addr().Interface().(*metav1.Condition), path, out)
	}
	switch v.Kind() {
	case reflect.Pointer:
		walk(v.Elem(), path, out)
	case reflect.Struct:
		for i := range v.NumField() {
			f := v.Type().Field(i)
			name, inline := jsonName(f)
			switch {
			case !f.IsExported() || f.Type == typeMetaType || name == "-":
			case inline:
				walk(v.Field(i), path, out)
			case v.Type() == conditionStruct && slices.Contains([]string{"type", "status", "observedGeneration"}, name):
			default:
				walk(v.Field(i), join(path, name), out)
			}
		}
	case reflect.Slice:
		for i := range v.Len() {
			walk(v.Index(i), path+"["+element(v, i)+"]", out)
		}
	case reflect.Map:
		keys := v.MapKeys()
		slices.SortFunc(keys, func(a, b reflect.Value) int { return strings.Compare(a.String(), b.String()) })
		for _, k := range keys {
			key := k.String()
			if plainKey.MatchString(key) {
				key = "." + key
			} else {
				key = "[" + key + "]"
			}
			*out = append(*out, leaf{path: path + key, change: func() { v.SetMapIndex(k, changed(v.MapIndex(k))) }})
		}
	default:
		*out = append(*out, leaf{path: path, change: func() { v.Set(changed(v)) }})
	}
}

// condition changes a condition's status from each value to each other, named as status[False→True], and its observedGeneration at each status, as observedGeneration[True].
func condition(c *metav1.Condition, path string, out *[]leaf) {
	statuses := []metav1.ConditionStatus{metav1.ConditionTrue, metav1.ConditionFalse, metav1.ConditionUnknown}
	for _, from := range statuses {
		at := func() { c.Status = from }
		for _, to := range statuses {
			if to != from {
				*out = append(*out, leaf{path: path + ".status[" + string(from) + "→" + string(to) + "]", prepare: at, change: func() { c.Status = to }})
			}
		}
		*out = append(*out, leaf{path: path + ".observedGeneration[" + string(from) + "]", prepare: at, change: func() { c.ObservedGeneration++ }})
	}
}

func jsonName(f reflect.StructField) (string, bool) {
	name, options, _ := strings.Cut(f.Tag.Get("json"), ",")
	if name == "" && (f.Anonymous || slices.Contains(strings.Split(options, ","), "inline")) {
		return "", true
	}
	return name, false
}

func join(path, name string) string {
	if path == "" {
		return name
	}
	return path + "." + name
}

func element(list reflect.Value, i int) string {
	e := reflect.Indirect(list.Index(i))
	switch {
	case e.Type() == conditionStruct:
		return e.FieldByName("Type").String()
	case e.Kind() == reflect.String:
		return e.String()
	case e.Kind() == reflect.Struct:
		if name := e.FieldByName("Name"); name.IsValid() && name.Kind() == reflect.String {
			return name.String()
		}
	}
	return strconv.Itoa(i)
}

func changed(v reflect.Value) reflect.Value {
	switch v.Type() {
	case timeType:
		return reflect.ValueOf(metav1.NewTime(v.Interface().(metav1.Time).Add(time.Minute)))
	case quantityType:
		q := v.Interface().(resource.Quantity)
		q.Add(resource.MustParse("1"))
		return reflect.ValueOf(q)
	}
	out := reflect.New(v.Type()).Elem()
	switch v.Kind() {
	case reflect.String:
		out.SetString(v.String() + "-changed")
	case reflect.Bool:
		out.SetBool(!v.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		out.SetInt(v.Int() + 1)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		out.SetUint(v.Uint() + 1)
	default:
		panic("waketest: no change for " + v.Type().String())
	}
	return out
}

func fill(v reflect.Value) {
	switch v.Type() {
	case timeType:
		v.Set(reflect.ValueOf(metav1.NewTime(start)))
		return
	case quantityType:
		v.Set(reflect.ValueOf(resource.MustParse("1")))
		return
	}
	switch v.Kind() {
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fill(v.Elem())
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				fill(v.Field(i))
			}
		}
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		fill(v.Index(0))
	case reflect.Map:
		m := reflect.MakeMap(v.Type())
		value := reflect.New(v.Type().Elem()).Elem()
		fill(value)
		m.SetMapIndex(reflect.ValueOf("a").Convert(v.Type().Key()), value)
		v.Set(m)
	case reflect.String:
		v.SetString("a")
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(1)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(1)
	default:
		panic("waketest: no value for " + v.Type().String())
	}
}
