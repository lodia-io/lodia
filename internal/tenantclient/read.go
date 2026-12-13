// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenantclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"go.lodia.io/lodia/internal/apistatus"
	"go.lodia.io/lodia/internal/jsonscan"
)

const MaxCauses = 64

var ErrNotJSON = errors.New("the response is not JSON")

func (c *Client) Do(ctx context.Context, request *rest.Request) ([]byte, error) {
	var cut bool
	// client-go would send the request up to ten times more on a 429 or a 5xx that
	// carries Retry-After. The caller's next pass is the retry.
	body, err := request.MaxRetries(0).DoRaw(context.WithValue(ctx, cutKey{}, &cut))
	if cut {
		return nil, ErrResponseTooLong
	}
	// The query that net/http's error holds can carry the continue token of a
	// later page, up to 36,883 bytes.
	if failed := new(url.Error); errors.As(err, &failed) {
		return nil, &url.Error{Op: failed.Op, URL: request.URL().Path, Err: failed.Err}
	}
	// A body that is no Status is the tenant's text. client-go puts it into its
	// error, and no log or message may carry it.
	if apierrors.IsUnexpectedServerError(err) {
		if failure, ok := FailureOf(body); ok {
			return nil, &apierrors.StatusError{ErrStatus: failure}
		}
		return nil, noStatus(err)
	}
	return body, err
}

const NoStatusMessage = "the answer is no Status Lodia can read"

// Refused follows the name of an object in a message, and says who in the
// tenant refused it.
func Refused(err error) string {
	name, denied := apistatus.Webhook(err)
	switch {
	case name == "":
		return "is refused by the tenant's API server"
	case denied:
		return "is refused by the tenant's admission webhook " + name
	}
	return "is refused by the tenant's API server: its admission webhook " + name + " cannot be called"
}

// noStatus is client-go's error without the tenant's text.
func noStatus(err error) error {
	var answered apierrors.APIStatus
	errors.As(err, &answered)
	status := answered.Status()
	return &apierrors.StatusError{ErrStatus: metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    status.Code,
		Reason:  status.Reason,
		Message: NoStatusMessage,
		Details: &metav1.StatusDetails{
			Causes:            []metav1.StatusCause{{Type: metav1.CauseTypeUnexpectedServerResponse}},
			RetryAfterSeconds: status.Details.RetryAfterSeconds,
		},
	}}
}

type StatusBody struct {
	Status, Message string
	Reason          metav1.StatusReason
	Code            int32
	Details         struct {
		Causes Array[metav1.CauseType]
	}
}

func StatusFrom(data []byte) (s StatusBody, err error) {
	err = jsonscan.Walk("the Status", data, func(key, value []byte) (err error) {
		switch string(key) {
		case "status":
			s.Status, err = jsonscan.Word("status", value, MaxWordRaw)
		case "message":
			s.Message, err = jsonscan.Head("message", value, MaxMessage)
		case "reason":
			var reason string
			reason, err = jsonscan.Text("reason", value, MaxReasonRaw)
			s.Reason = metav1.StatusReason(reason)
		case "code":
			var code *int32
			if code, err = jsonscan.Integer("code", value, MaxNumberRaw); code != nil {
				s.Code = *code
			}
		case "details":
			err = jsonscan.Walk("details", value, func(key, value []byte) (err error) {
				if string(key) == "causes" {
					s.Details.Causes, err = ArrayOf("details.causes", value, MaxCauses, CauseOf)
				}
				return err
			})
		}
		return err
	})
	return s, err
}

// CauseOf reads the type of a cause, whose key is reason (metav1.StatusCause).
func CauseOf(data []byte) (c metav1.CauseType, err error) {
	err = jsonscan.Walk("a cause", data, func(key, value []byte) (err error) {
		if string(key) == "reason" {
			var reason string
			reason, err = jsonscan.Text("details.causes.reason", value, MaxReasonRaw)
			c = metav1.CauseType(reason)
		}
		return err
	})
	return c, err
}

func FailureOf(body []byte) (metav1.Status, bool) {
	if !json.Valid(body) {
		return metav1.Status{}, false
	}
	s, err := StatusFrom(body)
	if err != nil || s.Status != metav1.StatusFailure {
		return metav1.Status{}, false
	}
	failure := metav1.Status{Status: s.Status, Message: s.Message, Reason: s.Reason, Code: s.Code}
	for _, cause := range s.Details.Causes.Items {
		if failure.Details == nil {
			failure.Details = &metav1.StatusDetails{}
		}
		failure.Details.Causes = append(failure.Details.Causes, metav1.StatusCause{Type: cause})
	}
	return failure, true
}

// Decode returns what project read before it failed along with the error.
func Decode[T any](body []byte, err error, project func([]byte) (*T, error)) (*T, error) {
	if err != nil {
		return nil, err
	}
	if !json.Valid(body) {
		return nil, ErrNotJSON
	}
	out, err := project(body)
	if err != nil {
		return out, fmt.Errorf("read the response: %w", err)
	}
	return out, nil
}
