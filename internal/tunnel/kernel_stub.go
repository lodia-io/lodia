// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package tunnel

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"syscall"
)

// unsupportedKernel lets the module build on a developer's machine.
type unsupportedKernel struct{}

func NewKernel() Kernel {
	return unsupportedKernel{}
}

func (unsupportedKernel) Addresses() ([]HostAddress, error) { return nil, errUnsupported() }
func (unsupportedKernel) Routes() ([]HostRoute, error)      { return nil, errUnsupported() }
func (unsupportedKernel) AddAddress(HostAddress) error      { return errUnsupported() }
func (unsupportedKernel) DeleteAddress(HostAddress) error   { return errUnsupported() }
func (unsupportedKernel) Subscribe(context.Context) (<-chan struct{}, error) {
	return nil, errUnsupported()
}

func announceSegment(_, _ string, _ syscall.RawConn) error { return nil }

func drained(*net.TCPConn) bool { return true }

func errUnsupported() error {
	return fmt.Errorf("the kernel's addresses are not supported on %s", runtime.GOOS)
}
