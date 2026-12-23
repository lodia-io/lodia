// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tenant

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go.lodia.io/lodia/internal/jsonscan"
	"go.lodia.io/lodia/internal/tenantclient"
)

const (
	// A UID has 36 bytes.
	maxUIDRaw = 64

	// maxManagers is how many field managers a message names of one object.
	maxManagers = 10

	// A render has fewer than 50 objects.
	maxEntries = 256

	// maxEntries entries of five names of 253 bytes have 324,000, and the string in the ConfigMap escapes them to at most twice that.
	maxInventoryRaw = 1 << 20
)

var (
	errNotInTable = errors.New("the kind is not one that Lodia writes")
	errTooMany    = errors.New("the inventory lists more objects than Lodia applies")
)

type object struct {
	uid, resourceVersion string
	generation           int32
	applied              bool
	// entries is a digest of the managedFields entries of Lodia's own applies, the time of each included.
	entries  [sha256.Size]byte
	managers managers
	// The rest is a workload's.
	observedGeneration                         int32
	replicas                                   *int32
	updated, available, desiredNumberScheduled int32
}

func objectOf(kind string) func([]byte) (*object, error) {
	updated, available := "updatedReplicas", "availableReplicas"
	if kind == "DaemonSet" {
		updated, available = "updatedNumberScheduled", "numberAvailable"
	}
	return func(data []byte) (*object, error) {
		o := new(object)
		number := func(field string, value []byte, into *int32) error {
			n, err := jsonscan.Integer(field, value, tenantclient.MaxNumberRaw)
			if n != nil {
				*into = *n
			}
			return err
		}
		err := jsonscan.Walk("the object", data, func(key, value []byte) error {
			switch string(key) {
			case "metadata":
				return jsonscan.Walk("metadata", value, func(key, value []byte) (err error) {
					switch string(key) {
					case "uid":
						o.uid, err = jsonscan.Text("metadata.uid", value, maxUIDRaw)
					case "resourceVersion":
						o.resourceVersion, err = jsonscan.Text("metadata.resourceVersion", value, tenantclient.MaxVersionRaw)
					case "generation":
						err = number("metadata.generation", value, &o.generation)
					case "managedFields":
						err = o.scan(value)
					}
					return err
				})
			case "spec":
				return jsonscan.Walk("spec", value, func(key, value []byte) (err error) {
					if string(key) == "replicas" {
						o.replicas, err = jsonscan.Integer("spec.replicas", value, tenantclient.MaxNumberRaw)
					}
					return err
				})
			case "status":
				return jsonscan.Walk("status", value, func(key, value []byte) error {
					switch string(key) {
					case "observedGeneration":
						return number("status.observedGeneration", value, &o.observedGeneration)
					case updated:
						return number("status."+updated, value, &o.updated)
					case available:
						return number("status."+available, value, &o.available)
					case "desiredNumberScheduled":
						return number("status.desiredNumberScheduled", value, &o.desiredNumberScheduled)
					}
					return nil
				})
			}
			return nil
		})
		return o, err
	}
}

// scan reads every managedFields entry: Lodia's apply may be the last.
func (o *object) scan(value []byte) error {
	switch {
	case jsonscan.Null(value):
		return nil
	case value[0] != '[':
		return jsonscan.NotA("metadata.managedFields", "an array")
	}
	entries := sha256.New()
	for value := range jsonscan.Elements(value) {
		var manager, operation string
		err := jsonscan.Walk("a managedFields entry", value, func(key, value []byte) (err error) {
			switch string(key) {
			case "manager":
				manager, err = jsonscan.Text("metadata.managedFields.manager", value, tenantclient.MaxNameRaw)
			case "operation":
				operation, err = jsonscan.Word("metadata.managedFields.operation", value, tenantclient.MaxWordRaw)
			}
			return err
		})
		if err != nil {
			return err
		}
		if manager == "" {
			continue
		}
		if manager == FieldManager && operation == string(metav1.ManagedFieldsOperationApply) {
			o.applied = true
			entries.Write(value)
		}
		o.managers.add(manager)
	}
	entries.Sum(o.entries[:0])
	return nil
}

// managers keeps the maxManagers names that sort first, once each, and counts the entries of the others.
type managers struct {
	names  []string
	counts []int
	total  int
}

func (m *managers) add(name string) {
	m.total++
	name = tenantclient.Cut(name, tenantclient.MaxName)
	at, found := slices.BinarySearch(m.names, name)
	switch {
	case found:
		m.counts[at]++
		return
	case at == maxManagers:
		return
	case len(m.names) == maxManagers:
		m.names, m.counts = m.names[:maxManagers-1], m.counts[:maxManagers-1]
	}
	m.names, m.counts = slices.Insert(m.names, at, name), slices.Insert(m.counts, at, 1)
}

func (m managers) more() int {
	kept := 0
	for _, n := range m.counts {
		kept += n
	}
	return m.total - kept
}

type inventory struct{ entries []entry }

func inventoryFrom(data []byte) (*inventory, error) {
	var text string
	err := jsonscan.Walk("the inventory", data, func(key, value []byte) error {
		if string(key) != "data" {
			return nil
		}
		return jsonscan.Walk("data", value, func(key, value []byte) (err error) {
			if string(key) == inventoryKey {
				text, err = jsonscan.Text("data."+inventoryKey, value, maxInventoryRaw)
			}
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	if !json.Valid([]byte(text)) {
		return nil, tenantclient.ErrNotJSON
	}
	entries, err := tenantclient.ArrayOf("the inventory", []byte(text), maxEntries, entryFrom)
	if err != nil {
		return nil, err
	}
	if entries.Over {
		return nil, errTooMany
	}
	return &inventory{entries.Items}, nil
}

func entryFrom(data []byte) (e entry, err error) {
	err = jsonscan.Walk("an entry", data, func(key, value []byte) (err error) {
		var into *string
		switch string(key) {
		case "group":
			into = &e.Group
		case "version":
			into = &e.Version
		case "kind":
			into = &e.Kind
		case "namespace":
			into = &e.Namespace
		case "name":
			into = &e.Name
		default:
			return nil
		}
		*into, err = jsonscan.Text("an entry's "+string(key), value, tenantclient.MaxNameRaw)
		if err == nil && len(*into) > tenantclient.MaxName {
			err = &jsonscan.TooLong{Field: "an entry's " + string(key), Most: tenantclient.MaxName}
		}
		return err
	})
	return e, err
}
