// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.lodia.io/lodia/internal/tenantclient"
)

const (
	servicesPath   = "/api/v1/services"
	volumesPath    = "/api/v1/persistentvolumes"
	claimsPath     = "/api/v1/persistentvolumeclaims"
	validatingPath = "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations"
	mutatingPath   = "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations"
	apiServicePath = "/apis/apiregistration.k8s.io/v1/apiservices"
	cronJobsPath   = "/apis/batch/v1/cronjobs"

	emptyList = `{"metadata":{},"items":[]}`

	maxMessage = 32768
)

func servingPaths(t *testing.T, answers map[string][]byte) *tenant {
	t.Helper()
	return serving(t, answers, func() {})
}

func serving(t *testing.T, answers map[string][]byte, beforeAnswering func()) *tenant {
	t.Helper()
	return restoreTenantOf(t, answersFrom(answers, beforeAnswering))
}

func answersFrom(answers map[string][]byte, beforeAnswering func()) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, ok := answers[req.URL.Path]
		if !ok {
			body = []byte(emptyList)
		}
		beforeAnswering()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, _ = w.Write(body)
	})
}

func nameOf(prefix string, i, length int) string {
	return padded(fmt.Sprintf("%s%03d", prefix, i), length)
}

func TestATallyCountsEveryObjectAndKeepsTheThreeThatSortFirst(t *testing.T) {
	for _, c := range []struct {
		name  string
		names []string
		want  string
	}{
		{"none", nil, "0 things"},
		{"one", []string{"b"}, "1 things (b)"},
		{"three, unsorted", []string{"c", "a", "b"}, "3 things (a, b, c)"},
		{"four, ascending", []string{"a", "b", "c", "d"}, "4 things (a, b, c…)"},
		{"four, descending", []string{"d", "c", "b", "a"}, "4 things (a, b, c…)"},
		{"many, descending", []string{"j", "i", "h", "g", "f", "e", "d", "c", "b", "a"}, "10 things (a, b, c…)"},
		{"the same name twice", []string{"a", "a", "a", "a"}, "4 things (a, a, a…)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var got tally
			for _, name := range c.names {
				got.add(name)
			}
			if message := counted("things", got); message != c.want {
				t.Errorf("counted %q, want %q", message, c.want)
			}
		})
	}
}

func TestATallyJoinsTheNamespaceAndTheNameAndKeepsNoPartOverMaxName(t *testing.T) {
	long := strings.Repeat("a", tenantclient.MaxName+1)
	exact := strings.Repeat("b", tenantclient.MaxName)
	for _, c := range []struct {
		name  string
		parts [][]string
		want  string
	}{
		{"a namespace and a name", [][]string{{"ns", "svc"}}, "1 things (ns/svc)"},
		{"parts of exactly tenantclient.MaxName", [][]string{{exact, exact}}, "1 things (" + exact + "/" + exact + ")"},
		{"a name one byte over", [][]string{{"ns", long}}, "1 things"},
		{"a namespace one byte over", [][]string{{long, "svc"}}, "1 things"},
		{"a name over, among names", [][]string{{"ns", "b"}, {"ns", long}, {"ns", "a"}}, "3 things (ns/a, ns/b…)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var got tally
			for _, parts := range c.parts {
				got.add(parts...)
			}
			if message := counted("things", got); message != c.want {
				t.Errorf("counted %q, want %q", message, c.want)
			}
		})
	}
}

func TestTwoTalliesMergeIntoTheCountAndTheThreeThatSortFirstOfBoth(t *testing.T) {
	var validating, mutating tally
	for _, name := range []string{"x", "y", "z", "w"} {
		validating.add(name)
	}
	for _, name := range []string{"b", "a"} {
		mutating.add(name)
	}
	mutating.more = true
	var got tally
	got.merge(validating)
	got.merge(mutating)
	if message, want := counted("things", got), "6 or more things (a, b, w…)"; message != want {
		t.Errorf("counted %q, want %q", message, want)
	}
}

func emptyWebhooks(configurations, nameLen int) []byte {
	var b strings.Builder
	b.WriteString(`{"metadata":{},"items":[`)
	hooks := strings.TrimSuffix(strings.Repeat(`{},`, maxWebhooks), ",")
	for i := range configurations {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"metadata":{"name":"` + nameOf("c", i, nameLen) + `"},"webhooks":[` + hooks + `]}`)
	}
	b.WriteString(`]}`)
	return []byte(b.String())
}

func TestAPageOf128000EmptyWebhooksIsACountAndThreeNamesInEachKindOfConfiguration(t *testing.T) {
	const configurations = listLimit
	for _, c := range []struct {
		name    string
		nameLen int
		kept    string
	}{
		{"configurations named with tenantclient.MaxName bytes", tenantclient.MaxName, "(" + nameOf("c", 0, tenantclient.MaxName) + "/, " + nameOf("c", 0, tenantclient.MaxName) + "/, " + nameOf("c", 0, tenantclient.MaxName) + "/…)"},
		{"configurations named past tenantclient.MaxName", tenantclient.MaxName + 1, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			page := emptyWebhooks(configurations, c.nameLen)
			for kind, answers := range map[string]map[string][]byte{
				"validating": {validatingPath: page},
				"mutating":   {mutatingPath: page},
				"both":       {validatingPath: page, mutatingPath: page},
			} {
				t.Run(kind, func(t *testing.T) {
					tenant := servingPaths(t, answers)
					message := (&Reconciler{Timeout: time.Minute}).actedOn(t.Context(), tenant)
					webhooks := configurations * maxWebhooks * len(answers)
					want := strconv.Itoa(webhooks) + " webhooks that call a URL or fail closed"
					if c.kept != "" {
						want += " " + c.kept
					}
					want = "0 LoadBalancer Services; 0 PersistentVolumes with reclaimPolicy Delete; 0 pending PersistentVolumeClaims; " + want + "; 0 APIServices served by a Service; 0 CronJobs not suspended"
					if message != want {
						t.Errorf("the message says %q, want %q", message, want)
					}
					if len(message) >= maxMessage {
						t.Errorf("the message has %d bytes, want under %d", len(message), maxMessage)
					}
				})
			}
		})
	}
}

func objectsOf(order func(int) int, object func(i int) string) []byte {
	items := make([]string, listLimit)
	for i := range items {
		items[i] = object(order(i))
	}
	return []byte(`{"metadata":{},"items":[` + strings.Join(items, ",") + `]}`)
}

func TestTheMessageOfAHeldRestoreStaysUnderTheSchemasBoundWhateverTheTenantAnswers(t *testing.T) {
	descending := func(i int) int { return listLimit - 1 - i }
	for _, c := range []struct {
		name    string
		nameLen int
		quoted  bool
	}{
		{"names of tenantclient.MaxName bytes", tenantclient.MaxName, true},
		{"names of one byte more", tenantclient.MaxName + 1, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			namespace := func(i int) string { return nameOf("n", i, c.nameLen) }
			name := func(i int) string { return nameOf("s", i, c.nameLen) }
			tenant := servingPaths(t, map[string][]byte{
				servicesPath: objectsOf(descending, func(i int) string {
					return `{"metadata":{"namespace":"` + namespace(i) + `","name":"` + name(i) + `"},"spec":{"type":"LoadBalancer"}}`
				}),
				volumesPath: objectsOf(descending, func(i int) string {
					return `{"metadata":{"name":"` + name(i) + `"},"spec":{"persistentVolumeReclaimPolicy":"Delete"}}`
				}),
				claimsPath: objectsOf(descending, func(i int) string {
					return `{"metadata":{"namespace":"` + namespace(i) + `","name":"` + name(i) + `"},"status":{"phase":"Pending"}}`
				}),
				validatingPath: objectsOf(descending, func(i int) string {
					return `{"metadata":{"name":"` + name(i) + `"},"webhooks":[{"name":"` + name(i) + `"}]}`
				}),
				mutatingPath: objectsOf(descending, func(i int) string {
					return `{"metadata":{"name":"` + name(i) + `"},"webhooks":[{"name":"` + name(i) + `"}]}`
				}),
				apiServicePath: objectsOf(descending, func(i int) string {
					return `{"metadata":{"name":"` + name(i) + `"},"spec":{"service":{}}}`
				}),
				cronJobsPath: objectsOf(descending, func(i int) string {
					return `{"metadata":{"namespace":"` + namespace(i) + `","name":"` + name(i) + `"},"spec":{}}`
				}),
			})
			message := (&Reconciler{Timeout: time.Minute}).actedOn(t.Context(), tenant)

			pair := func(i int) string { return namespace(i) + "/" + name(i) }
			quote := func(name func(int) string, first ...int) string {
				if !c.quoted {
					return ""
				}
				return " (" + name(first[0]) + ", " + name(first[1]) + ", " + name(first[2]) + "…)"
			}
			want := strings.Join([]string{
				strconv.Itoa(listLimit) + " LoadBalancer Services" + quote(pair, 0, 1, 2),
				strconv.Itoa(listLimit) + " PersistentVolumes with reclaimPolicy Delete" + quote(name, 0, 1, 2),
				strconv.Itoa(listLimit) + " pending PersistentVolumeClaims" + quote(pair, 0, 1, 2),
				strconv.Itoa(2*listLimit) + " webhooks that call a URL or fail closed" + quote(func(i int) string { return name(i) + "/" + name(i) }, 0, 0, 1),
				strconv.Itoa(listLimit) + " APIServices served by a Service" + quote(name, 0, 1, 2),
				strconv.Itoa(listLimit) + " CronJobs not suspended" + quote(pair, 0, 1, 2),
			}, "; ")
			if message != want {
				t.Errorf("the message says %q, want %q", message, want)
			}
			if len(message) >= maxMessage {
				t.Errorf("the message has %d bytes, want under %d", len(message), maxMessage)
			}
		})
	}
}
