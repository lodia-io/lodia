// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package tunnel

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"time"

	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"
)

const dumpAttempts = 5

type netlinkKernel struct{}

func NewKernel() Kernel {
	return netlinkKernel{}
}

func (netlinkKernel) Addresses() ([]HostAddress, error) {
	return hostAddresses(netlink.AddrList, netlink.LinkList)
}

func (netlinkKernel) Routes() ([]HostRoute, error) {
	return hostRoutes(netlink.RouteList, netlink.LinkList)
}

func (netlinkKernel) AddAddress(a HostAddress) error {
	link, err := netlink.LinkByName(a.Interface)
	if err != nil {
		return err
	}
	return netlink.AddrAdd(link, &netlink.Addr{IPNet: toIPNet(a.Prefix), Label: a.Label})
}

func (netlinkKernel) DeleteAddress(a HostAddress) error {
	link, err := netlink.LinkByName(a.Interface)
	if err != nil {
		return err
	}
	return netlink.AddrDel(link, &netlink.Addr{IPNet: toIPNet(a.Prefix), Label: a.Label})
}

func (netlinkKernel) Subscribe(ctx context.Context) (<-chan struct{}, error) {
	subscription, cancel := context.WithCancel(ctx)
	updates := make(chan netlink.AddrUpdate, 16)
	if err := netlink.AddrSubscribe(updates, subscription.Done()); err != nil {
		cancel()
		return nil, err
	}
	events := make(chan struct{}, 1)
	go func() {
		defer close(events)
		defer cancel()
		for range updates {
			select {
			case events <- struct{}{}:
			default:
			}
		}
	}()
	return events, nil
}

// dump lists again where a change interrupted the kernel, as one often does on a busy node: the result is incomplete then.
func dump[T any](list func() ([]T, error)) ([]T, error) {
	var out []T
	var err error
	for range dumpAttempts {
		if out, err = list(); !errors.Is(err, netlink.ErrDumpInterrupted) {
			return out, err
		}
	}
	return nil, err
}

// hostAddresses and hostRoutes take netlink's listings as arguments, so that a test can answer what only root could set up.
func hostAddresses(listAddresses func(netlink.Link, int) ([]netlink.Addr, error), listLinks func() ([]netlink.Link, error)) ([]HostAddress, error) {
	addresses, err := dump(func() ([]netlink.Addr, error) { return listAddresses(nil, netlink.FAMILY_ALL) })
	if err != nil {
		return nil, err
	}
	names, err := linkNames(listLinks)
	if err != nil {
		return nil, err
	}
	out := make([]HostAddress, 0, len(addresses))
	for _, a := range addresses {
		if prefix, ok := toPrefix(a.IPNet); ok {
			out = append(out, HostAddress{Interface: names[a.LinkIndex], Prefix: prefix, Label: a.Label})
		}
	}
	return out, nil
}

func hostRoutes(listRoutes func(netlink.Link, int) ([]netlink.Route, error), listLinks func() ([]netlink.Link, error)) ([]HostRoute, error) {
	routes, err := dump(func() ([]netlink.Route, error) { return listRoutes(nil, netlink.FAMILY_ALL) })
	if err != nil {
		return nil, err
	}
	names, err := linkNames(listLinks)
	if err != nil {
		return nil, err
	}
	var out []HostRoute
	for _, r := range routes {
		prefix, ok := toPrefix(r.Dst)
		if !ok || r.Type != unix.RTN_UNICAST {
			continue
		}
		if r.LinkIndex != 0 {
			out = append(out, HostRoute{Interface: names[r.LinkIndex], Prefix: prefix, Gateway: r.Gw != nil || r.Via != nil})
		}
		for _, hop := range r.MultiPath {
			out = append(out, HostRoute{Interface: names[hop.LinkIndex], Prefix: prefix, Gateway: hop.Gw != nil || hop.Via != nil})
		}
	}
	return out, nil
}

func linkNames(listLinks func() ([]netlink.Link, error)) (map[int]string, error) {
	links, err := dump(listLinks)
	if err != nil {
		return nil, err
	}
	names := make(map[int]string, len(links))
	for _, l := range links {
		names[l.Attrs().Index] = l.Attrs().Name
	}
	return names, nil
}

// endUnread has the kernel end c once its peer has taken nothing for that long while something waits for it, also behind a closed window
// (https://github.com/torvalds/linux/blob/v6.17/net/ipv4/tcp_timer.c#L400-L417).
// Else a Gateway keeps the connection of a client that has left with requests on the way, which serve no longer reads, and nobody ends it.
func endUnread(c *net.TCPConn, after time.Duration) error {
	raw, err := c.SyscallConn()
	if err != nil {
		return err
	}
	var optErr error
	err = raw.Control(func(fd uintptr) {
		optErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT, int(after.Milliseconds()))
	})
	return errors.Join(err, optErr)
}

// drained says that the kernel holds nothing of c that the peer has not taken.
// A reset empties the queues and may leave bytes in the count of those not sent, so the state is asked, too
// (https://github.com/torvalds/linux/blob/v6.17/net/ipv4/tcp_input.c#L4415-L4426).
func drained(c *net.TCPConn) bool {
	raw, err := c.SyscallConn()
	if err != nil {
		return true
	}
	var info *unix.TCPInfo
	var infoErr error
	if err := raw.Control(func(fd uintptr) { info, infoErr = unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO) }); err != nil || infoErr != nil {
		return true
	}
	return info.State == unix.BPF_TCP_CLOSE || info.Unacked == 0 && info.Notsent_bytes == 0
}

func toPrefix(n *net.IPNet) (netip.Prefix, bool) {
	if n == nil {
		return netip.Prefix{}, false
	}
	addr, ok := netip.AddrFromSlice(n.IP)
	if !ok {
		return netip.Prefix{}, false
	}
	ones, _ := n.Mask.Size()
	return netip.PrefixFrom(addr.Unmap(), ones), true
}

func toIPNet(p netip.Prefix) *net.IPNet {
	return &net.IPNet{IP: p.Addr().AsSlice(), Mask: net.CIDRMask(p.Bits(), p.Addr().BitLen())}
}
