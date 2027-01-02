// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Command lodia-etcd is the first process of an etcd container.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"go.lodia.io/lodia/internal/etcd/helper"
	"go.lodia.io/lodia/internal/etcdpage"
	"go.lodia.io/lodia/internal/selfcopy"
)

const usage = `usage: lodia-etcd install <directory>
       lodia-etcd start --control-plane=<UID> --pod=<UID> --word=<file> --own=<directory> --page=<address> --members=<client URL>,<client URL>,<client URL> -- <etcd> <flags>
       lodia-etcd revision <file>`

// terminationLog is the kubelet's default terminationMessagePath.
var terminationLog = "/dev/termination-log"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	log := slog.New(slog.NewJSONHandler(stderr, nil))
	switch {
	case len(args) == 2 && args[0] == "install":
		if err := selfcopy.To(filepath.Join(args[1], "lodia-etcd")); err != nil {
			log.Error("stopped", "error", err)
			return helper.ExitFault
		}
		return 0
	case len(args) > 0 && args[0] == "start":
		page, code := start(args[1:], stderr, log)
		message, err := helper.Message(page)
		if err == nil {
			err = os.WriteFile(terminationLog, message, 0o600) //nolint:gosec // G703: only a test changes the path
		}
		if err != nil {
			log.Error("no termination message", "error", err)
		}
		return code
	case len(args) == 2 && args[0] == "revision":
		if err := helper.Revision(stdout, args[1]); err != nil {
			_, _ = fmt.Fprintln(stderr, "Error:", err)
			return helper.ExitFault
		}
		return 0
	default:
		_, _ = fmt.Fprintln(stderr, usage)
		return helper.ExitUsage
	}
}

func start(args []string, stderr io.Writer, log *slog.Logger) (etcdpage.Page, int) {
	told, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	var cfg helper.Config
	flags := flag.NewFlagSet("start", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.StringVar(&cfg.ControlPlane, "control-plane", "", "The UID of the ControlPlane whose etcd this is. Required.")
	flags.StringVar(&cfg.Pod, "pod", "", "The UID of this pod. Required.")
	flags.StringVar(&cfg.Word, "word", "", "The file of the operator's word, which need not exist. Required.")
	flags.StringVar(&cfg.Own, "own", "", "A directory that lives as long as the pod. Required.")
	flags.StringVar(&cfg.Page, "page", "", "The address of the page and the probes. Required.")
	flags.StringVar(&cfg.Members, "members", "", "The client URL of each pod that the StatefulSet can have, this one among them, with commas between them. Required.")
	err := flags.Parse(args)
	if err == nil && (cfg.ControlPlane == "" || cfg.Pod == "" || cfg.Word == "" || cfg.Own == "" || cfg.Page == "" || cfg.Members == "") {
		err = errors.New("--control-plane, --pod, --word, --own, --page and --members are required")
	}
	cfg.Etcd = flags.Args()
	var h *helper.Helper
	if err == nil {
		h, err = helper.New(cfg, log)
	}
	if err != nil {
		log.ErrorContext(told, "the command line is not understood", "error", err)
		return etcdpage.Page{
			Pod: cfg.Pod, Understands: etcdpage.Understands,
			Ended: &etcdpage.Ended{Who: etcdpage.EndedHelper, Reason: err.Error()},
		}, helper.ExitUsage
	}
	return h.Run(told)
}
