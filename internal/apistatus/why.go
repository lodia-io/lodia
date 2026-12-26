// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package apistatus

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"unicode"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

const (
	// maxQuote is in characters.
	maxQuote = 512
	// maxAnswers is how many answers Refusals quotes.
	maxAnswers = 3
)

var (
	// x509 names the time of its check, and net the port that asked, which differ at each try.
	// A URL may hold a password before its host, and a signature in its query, where JSON escapes the &.
	passing = regexp.MustCompile(`(current time )\d\S* |((?:tcp|udp)[46]? )\S+->|(\w+://)(?:[^\s"/?#]*@)?([^\s"?#]*)(?:[?#](?:\\+u[[:xdigit:]]{4}|[^\s"\\])*)?`)

	// What a policy or a webhook said follows.
	denied = regexp.MustCompile(`denied (?:the )?request|failed calling webhook "[^"]*"`)
)

// Why is the cause of err for a message that names the object: an answer in the server's words alone.
// Without an answer it is the steps that err names, then in a few words what stopped them.
func Why(err error) string {
	step, cause := split(err)
	if _, answered := cause.(apierrors.APIStatus); answered {
		step = ""
	}
	return Line(step + short(cause))
}

// Failure is Why with the steps before an answer, too, for a message that names no object.
func Failure(err error) string {
	step, cause := split(err)
	return Line(step + short(cause))
}

// Line is the text of others on one line of at most maxQuote, without the times, the ports and the parts of a URL that passing finds.
// Whatever else an answer changes from try to try stays in it.
func Line(text string) string {
	text = strings.Map(func(r rune) rune {
		if unicode.In(r, unicode.Cc, unicode.Cf, unicode.Zl, unicode.Zp) {
			return ' '
		}
		return r
	}, passing.ReplaceAllString(text, "$1$2$3$4"))
	line := []rune(strings.Join(strings.Fields(text), " "))
	if len(line) > maxQuote {
		line = append(line[:maxQuote-1], '…')
	}
	return string(line)
}

// OfSecret is the error of a write of a Secret without the words of a policy or a webhook, which may repeat what it was sent.
func OfSecret(err error) error {
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		return err
	}
	s := status.Status()
	said := denied.FindStringIndex(s.Message)
	if said == nil {
		return err
	}
	s.Message = s.Message[:said[1]]
	return &apierrors.StatusError{ErrStatus: s}
}

// Refusal is an object that was refused, and why.
type Refusal struct{ Object, Why string }

// Refusals makes one message, which begins with lead, of the objects refused alike, and counts those past maxAnswers messages.
func Refusals(lead string, all []Refusal) []string {
	var whys, out []string
	objects := map[string][]string{}
	for _, r := range all {
		if objects[r.Why] == nil {
			whys = append(whys, r.Why)
		}
		objects[r.Why] = append(objects[r.Why], r.Object)
	}
	more := 0
	for i, why := range whys {
		if i < maxAnswers {
			out = append(out, lead+strings.Join(objects[why], ", ")+": "+why)
		} else {
			more += len(objects[why])
		}
	}
	if more > 0 {
		out = append(out, "and "+strconv.Itoa(more)+" more")
	}
	return out
}

// split parts the steps that Lodia's errors name from the answer, or from the error of the library that got none.
func split(err error) (string, error) {
	cause := err
	for {
		switch each := cause.(type) { //nolint:errorlint // the loop looks at one error of the chain after the other
		case apierrors.APIStatus, net.Error, *tls.CertificateVerificationError:
		case interface{ Unwrap() []error }:
			if alone := each.Unwrap(); len(alone) == 1 {
				cause = alone[0]
				continue
			}
		default:
			if next := errors.Unwrap(cause); next != nil {
				cause = next
				continue
			}
		}
		if step, last := strings.CutSuffix(err.Error(), cause.Error()); last {
			return step, cause
		}
		return "", errors.New(err.Error())
	}
}

func short(cause error) string {
	switch cause := cause.(type) { //nolint:errorlint // split has walked the chain down to cause
	case apierrors.APIStatus:
		s := cause.Status()
		if Line(s.Message) == "" {
			return "HTTP status " + strconv.Itoa(int(s.Code))
		}
		return s.Message
	case interface{ Unwrap() []error }:
		var all []string
		for _, err := range cause.Unwrap() {
			all = append(all, Failure(err))
		}
		return strings.Join(all, "; ")
	}
	var (
		lookup     *net.DNSError
		unverified *tls.CertificateVerificationError
		noTLS      tls.RecordHeaderError
		timeout    net.Error
		errno      syscall.Errno
		request    *url.Error
	)
	switch {
	case errors.As(cause, &lookup) && lookup.IsNotFound:
		return "no such host"
	case errors.As(cause, &lookup) && lookup.IsTimeout:
		return "the lookup of its name timed out"
	case errors.As(cause, &unverified):
		return "its certificate does not verify: " + strings.TrimPrefix(unverified.Err.Error(), "x509: ")
	case errors.As(cause, &noTLS), errors.Is(cause, http.ErrSchemeMismatch):
		return "it does not speak TLS"
	case errors.Is(cause, context.DeadlineExceeded), errors.As(cause, &timeout) && timeout.Timeout():
		return "timed out"
	case errors.Is(cause, io.EOF), errors.Is(cause, io.ErrUnexpectedEOF), errors.Is(cause, syscall.ECONNRESET), errors.Is(cause, syscall.EPIPE):
		return "the connection was closed"
	case errors.As(cause, &errno):
		return errno.Error()
	case errors.As(cause, &request):
		return request.Err.Error()
	}
	return cause.Error()
}
