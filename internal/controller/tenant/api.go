// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"context"
	"encoding/json"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"

	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/tenantclient"
)

// A pass sends its requests one after another, and has a minute for all of them
// (docs/decisions/one-client-for-a-tenant.md).
const (
	// readTimeout is that of a dial and a handshake, too, so that a tenant that drops packets does not hold one as long as a write may take.
	readTimeout = 10 * time.Second
	// writeTimeout is past the 30 seconds that one webhook may take, so that the API server's verdict on it comes first
	// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/apis/admissionregistration/validation/validation.go#L443-L445).
	// Those that change an object are called one after another, so several can take longer: such a write ends without a verdict.
	writeTimeout = 40 * time.Second
)

type tenantAPI struct {
	client *tenantclient.Client
	// seen is what this pass has read, by the id of each: nil is what the tenant lacks.
	seen map[entry]*object
	kept *record
	dry  bool
}

func (a tenantAPI) dryRun() tenantAPI {
	a.dry = true
	return a
}

func (a tenantAPI) dryRuns() []string {
	if a.dry {
		return []string{metav1.DryRunAll}
	}
	return nil
}

func (a tenantAPI) do(ctx context.Context, timeout time.Duration, request *rest.Request) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return a.client.Do(ctx, request)
}

func (a tenantAPI) read(ctx context.Context, e entry) ([]byte, error) {
	request, ok := addressed(a.client.Get(), e)
	if !ok {
		return nil, nil
	}
	body, err := a.do(ctx, readTimeout, request)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return body, err
}

// look asks only for what this pass has not seen.
func (a tenantAPI) look(ctx context.Context, e entry, rendered map[string]any) (*object, error) {
	if o, ok := a.seen[e.id()]; ok {
		return o, nil
	}
	return a.lookAgain(ctx, e, rendered)
}

func (a tenantAPI) lookAgain(ctx context.Context, e entry, rendered map[string]any) (*object, error) {
	var o *object
	body, err := a.read(ctx, e)
	if err == nil && body != nil {
		o, err = tenantclient.Decode(body, nil, objectOf(e.Kind, rendered))
	}
	if err != nil {
		return nil, failed(e, err)
	}
	a.seen[e.id()] = o
	return o, nil
}

func (a tenantAPI) send(ctx context.Context, e entry, body []byte) ([]byte, error) {
	return a.patch(ctx, types.ApplyPatchType, e, body, new(true))
}

func (a tenantAPI) merge(ctx context.Context, e entry, body []byte) error {
	_, err := a.patch(ctx, types.MergePatchType, e, body, nil)
	return err
}

func (a tenantAPI) patch(ctx context.Context, patchType types.PatchType, e entry, body []byte, force *bool) ([]byte, error) {
	request, ok := addressed(a.client.Patch(patchType), e)
	if !ok {
		return nil, errNotInTable
	}
	return a.change(ctx, e, request.
		VersionedParams(&metav1.PatchOptions{FieldManager: FieldManager, Force: force, DryRun: a.dryRuns()}, metav1.ParameterCodec).
		Body(body))
}

func (a tenantAPI) delete(ctx context.Context, e entry, o *object) error {
	request, ok := addressed(a.client.Delete(), e)
	if !ok {
		return nil
	}
	policy := metav1.DeletePropagationBackground
	body, err := json.Marshal(metav1.DeleteOptions{
		TypeMeta:          metav1.TypeMeta{Kind: "DeleteOptions", APIVersion: "v1"},
		Preconditions:     &metav1.Preconditions{UID: new(types.UID(o.uid)), ResourceVersion: &o.resourceVersion},
		PropagationPolicy: &policy,
		DryRun:            a.dryRuns(),
	})
	if err != nil {
		return err
	}
	_, err = a.change(ctx, e, request.SetHeader("Content-Type", "application/json").Body(body))
	return err
}

// change leaves out what a webhook said of a Secret, which may repeat it.
func (a tenantAPI) change(ctx context.Context, e entry, request *rest.Request) ([]byte, error) {
	body, err := a.do(ctx, writeTimeout, request)
	if e.Kind == "Secret" {
		err = apistatus.OfSecret(err)
	}
	return body, err
}
