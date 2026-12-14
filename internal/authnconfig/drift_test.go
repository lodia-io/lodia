// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package authnconfig_test

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
)

func paths(t reflect.Type, prefix string, out map[string]string) {
	pointer := ""
	for t.Kind() == reflect.Pointer {
		t, pointer = t.Elem(), "*"
	}
	switch t.Kind() {
	case reflect.Struct:
		for f := range t.Fields() {
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			if name == "" || name == "-" {
				continue
			}
			paths(f.Type, prefix+pointer+"."+name, out)
		}
	case reflect.Slice:
		paths(t.Elem(), prefix+pointer+"[]", out)
	default:
		out[prefix] = pointer + t.Kind().String()
	}
}

func TestLodiasJWTAuthenticatorHasUpstreamsShape(t *testing.T) {
	ours, theirs := map[string]string{}, map[string]string{}
	paths(reflect.TypeFor[lodiav1alpha1.JWTAuthenticator](), "", ours)
	paths(reflect.TypeFor[apiserverv1.JWTAuthenticator](), "", theirs)
	var diff []string
	for p, kind := range theirs {
		if ours[p] != kind {
			diff = append(diff, "upstream has "+p+" of "+kind+", Lodia's "+ours[p])
		}
	}
	for p, kind := range ours {
		if _, ok := theirs[p]; !ok {
			diff = append(diff, "Lodia's alone has "+p+" of "+kind)
		}
	}
	slices.Sort(diff)
	for _, d := range diff {
		t.Error(d)
	}
	if len(theirs) != 22 {
		t.Errorf("upstream's JWTAuthenticator has %d paths, the design counted 22: %v", len(theirs), theirs)
	}
}
