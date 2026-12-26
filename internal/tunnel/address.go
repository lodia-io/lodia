// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package tunnel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"syscall"
	"time"
)

const (
	loopback = "lo"
	// addressLabel is how a later Address finds a predecessor's on lo. An IPv6 address has no label.
	addressLabel = "lo:lodia"
)

type HostAddress struct {
	Interface string
	Prefix    netip.Prefix
	Label     string
}

// HostRoute is one next hop of a route in the node's main table.
type HostRoute struct {
	Interface string
	Prefix    netip.Prefix
	Gateway   bool
}

type Kernel interface {
	Addresses() ([]HostAddress, error)
	Routes() ([]HostRoute, error)
	AddAddress(HostAddress) error
	DeleteAddress(HostAddress) error
	// Subscribe sends on address changes until ctx is done or the subscription fails, then closes the channel.
	Subscribe(ctx context.Context) (<-chan struct{}, error)
}

type Address struct {
	IP     netip.Addr
	Kernel Kernel
	Period time.Duration
	Log    *slog.Logger
}

func NewAddress(ip netip.Addr, kernel Kernel, log *slog.Logger) *Address {
	return &Address{IP: ip, Kernel: kernel, Period: time.Minute, Log: log}
}

func (a *Address) Check() error {
	addresses, err := a.Kernel.Addresses()
	if err != nil {
		return err
	}
	for _, have := range addresses {
		if have.Interface == loopback && have.Prefix.Addr() == a.IP {
			return nil
		}
	}
	return fmt.Errorf("%s is not on %s", a.IP, loopback)
}

// Run leaves the address on lo when ctx is done: the next pod of a rollout holds the same.
func (a *Address) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	events := a.subscribe(ctx)
	if err := a.start(ctx); err != nil {
		return err
	}
	a.Log.InfoContext(ctx, "holding the address", "address", a.IP.String(), "interface", loopback)
	tick := time.NewTicker(a.Period)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
		case <-tick.C:
		case _, open := <-events:
			if !open {
				events = nil
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		if events == nil {
			events = a.subscribe(ctx)
		}
		if err := a.add(); err != nil {
			a.Log.ErrorContext(ctx, "could not put the address back on lo, trying again", "address", a.IP.String(), "error", err)
		}
	}
}

func (a *Address) subscribe(ctx context.Context) <-chan struct{} {
	events, err := a.Kernel.Subscribe(ctx)
	if err != nil {
		a.Log.WarnContext(ctx, "not subscribed to address changes, retrying", "error", err)
		return nil
	}
	return events
}

func (a *Address) start(ctx context.Context) error {
	addresses, err := a.Kernel.Addresses()
	if err != nil {
		return err
	}
	routes, err := a.Kernel.Routes()
	if err != nil {
		return err
	}
	if err := refuseOnLink(a.IP, addresses, routes); err != nil {
		return err
	}
	for _, have := range addresses {
		if have.Interface != loopback || have.Label != addressLabel || have.Prefix.Addr() == a.IP {
			continue
		}
		if err := a.Kernel.DeleteAddress(have); err != nil && !errors.Is(err, syscall.EADDRNOTAVAIL) {
			return fmt.Errorf("release %s: %w", have.Prefix, err)
		}
		a.Log.InfoContext(ctx, "released a predecessor's address", "address", have.Prefix.String())
	}
	return a.add()
}

// refuseOnLink refuses an address that a neighbour could own, since a node answers ARP for what it holds on lo.
// A default route without a gateway does not count, since it contains every address.
func refuseOnLink(ip netip.Addr, addresses []HostAddress, routes []HostRoute) error {
	for _, have := range addresses {
		if have.Interface != loopback && have.Prefix.Contains(ip) {
			return owned(ip, "network", have.Prefix, have.Interface)
		}
	}
	for _, r := range routes {
		if r.Interface != loopback && !r.Gateway && r.Prefix.Bits() > 0 && r.Prefix.Contains(ip) {
			return owned(ip, "route", r.Prefix, r.Interface)
		}
	}
	return nil
}

func owned(ip netip.Addr, by string, prefix netip.Prefix, inter string) error {
	return fmt.Errorf("the advertise address %s is in the %s %s of interface %s, where a neighbour could own it: the cluster needs another apiServer.advertiseAddress, which is set when its ControlPlane is created", ip, by, prefix, inter)
}

func (a *Address) add() error {
	want := HostAddress{Interface: loopback, Prefix: netip.PrefixFrom(a.IP, a.IP.BitLen())}
	if a.IP.Is4() {
		want.Label = addressLabel
	}
	if err := a.Kernel.AddAddress(want); err != nil && !errors.Is(err, syscall.EEXIST) {
		return fmt.Errorf("add %s to %s: %w", want.Prefix, loopback, err)
	}
	return nil
}
