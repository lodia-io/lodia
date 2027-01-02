// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Command lodia-etcd-agent saves the etcd beside it to an object store, and downloads a save.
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
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"

	"go.lodia.io/lodia/internal/etcd/agent"
	"go.lodia.io/lodia/internal/etcdpage"
)

const usage = `usage: lodia-etcd-agent run --member=<URL> --trusted-ca-file=<file> --cert-file=<file> --key-file=<file> --page=<address> --pod=<UID> <store> --schedule=<cron> [--period=<seconds>] --keep=<number>
       lodia-etcd-agent fetch <store> --directory=<directory> --object=<name> [--sha256=<digest>]
       lodia-etcd-agent fetch <store> --directory=<directory> --cluster=<ID> --least-revision=<revision>
<store> is --store-provider=<provider> [--store-endpoint=<URL>] --store-bucket=<bucket> [--store-prefix=<prefix>] --namespace=<UID> --control-plane=<UID> --credentials=<directory>`

var digest = regexp.MustCompile(`^[0-9a-f]{64}$`)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	told, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	command := ""
	if len(args) > 0 {
		command = args[0]
	}
	switch command {
	case "run":
		log := slog.New(slog.NewJSONHandler(stderr, nil))
		cfg, err := runFlags(args[1:], stderr)
		var a *agent.Agent
		if err == nil {
			a, err = agent.New(cfg, log)
		}
		if err != nil {
			log.ErrorContext(told, "the command line is not understood", "error", err)
			return agent.ExitUsage
		}
		return a.Run(told)
	case "fetch":
		fetch, err := fetchFlags(args[1:], stderr)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, "the command line is not understood:", err)
			return agent.ExitUsage
		}
		words, code := fetch.Run(told)
		_, _ = fmt.Fprintln(stderr, words)
		return code
	default:
		_, _ = fmt.Fprintln(stderr, usage)
		return agent.ExitUsage
	}
}

func runFlags(args []string, stderr io.Writer) (agent.Config, error) {
	var cfg agent.Config
	var period int64
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	flags.StringVar(&cfg.Member, "member", "", "The https URL at which the agent's own member serves its clients.")
	flags.StringVar(&cfg.Files.CA, "trusted-ca-file", "", "The certificate of etcd's CA.")
	flags.StringVar(&cfg.Files.Cert, "cert-file", "", "The member's server certificate, with which the agent signs in to the member and serves its page.")
	flags.StringVar(&cfg.Files.Key, "key-file", "", "The key of that certificate.")
	flags.StringVar(&cfg.Page, "page", "", "The address of the page.")
	flags.StringVar(&cfg.Pod, "pod", "", "The UID of this pod.")
	flags.StringVar(&cfg.Schedule, "schedule", "", "When a scheduled save is due, a cron in UTC.")
	flags.Int64Var(&period, "period", 0, "How many seconds after the newest save another is due. Without it none is.")
	flags.IntVar(&cfg.Keep, "keep", 0, "How many scheduled saves are kept.")
	storeFlags(flags, &cfg.Store)
	given, err := parse(flags, args, stderr)
	if err == nil {
		err = required(given, "member", "trusted-ca-file", "cert-file", "key-file", "page", "pod", "schedule", "keep")
	}
	if _, ok := given["period"]; err == nil && ok && period < 1 {
		err = fmt.Errorf("--period: %d is not a number of seconds from 1 on", period)
	}
	cfg.Period = time.Duration(period) * time.Second
	return cfg, err
}

func fetchFlags(args []string, stderr io.Writer) (agent.Fetch, error) {
	var fetch agent.Fetch
	var cluster string
	flags := flag.NewFlagSet("fetch", flag.ContinueOnError)
	flags.StringVar(&fetch.Directory, "directory", "", "Where the file "+agent.Fetched+" goes.")
	flags.StringVar(&fetch.Object, "object", "", "The save to download, by its name under the ControlPlane's prefix.")
	flags.StringVar(&fetch.SHA256, "sha256", "", "The SHA-256 that the object named by --object has to have, as the agent's page gives it.")
	flags.StringVar(&cluster, "cluster", "", "The ID of the cluster whose newest save to download.")
	flags.Int64Var(&fetch.Least, "least-revision", 0, "The least revision of that save, and 0 for any.")
	storeFlags(flags, &fetch.Store)
	given, err := parse(flags, args, stderr)
	if err == nil {
		err = required(given, "directory")
	}
	if err != nil {
		return fetch, err
	}
	_, byName := given["object"]
	_, ofCluster := given["cluster"]
	_, hasSHA256 := given["sha256"]
	_, hasLeast := given["least-revision"]
	switch {
	case byName == ofCluster:
		return fetch, errors.New("one of --object and --cluster is required, and not both")
	case byName && hasLeast:
		return fetch, errors.New("--least-revision goes with --cluster")
	case ofCluster && hasSHA256:
		return fetch, errors.New("--sha256 goes with --object")
	case hasSHA256 && !digest.MatchString(fetch.SHA256):
		return fetch, errors.New("--sha256 is not 64 lower-case hex digits")
	case byName:
		return fetch, required(given, "object")
	}
	if err := required(given, "least-revision"); err != nil {
		return fetch, err
	}
	if fetch.Least < 0 {
		return fetch, fmt.Errorf("--least-revision: %d is negative", fetch.Least)
	}
	if fetch.Cluster, err = etcdpage.ParseID(cluster); err != nil {
		return fetch, fmt.Errorf("--cluster: %w", err)
	}
	return fetch, nil
}

func storeFlags(flags *flag.FlagSet, store *agent.Store) {
	flags.StringVar(&store.Class.Provider, "store-provider", "", "The store's kind, as the DatastoreClass names it.")
	flags.StringVar(&store.Class.Endpoint, "store-endpoint", "", "The store's URL. Without it, the provider's own.")
	flags.StringVar(&store.Class.Bucket, "store-bucket", "", "The bucket.")
	flags.StringVar(&store.Class.Prefix, "store-prefix", "", "The DatastoreClass' prefix in the bucket.")
	flags.StringVar(&store.Namespace, "namespace", "", "The UID of the ControlPlane's namespace.")
	flags.StringVar(&store.ControlPlane, "control-plane", "", "The UID of the ControlPlane.")
	flags.StringVar(&store.Credentials, "credentials", "", "The directory of the volume with the store's credentials, whose Secret need not exist.")
}

func parse(flags *flag.FlagSet, args []string, stderr io.Writer) (map[string]string, error) {
	flags.SetOutput(stderr)
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	if flags.NArg() > 0 {
		return nil, fmt.Errorf("%q is no flag", flags.Arg(0))
	}
	given := map[string]string{}
	flags.Visit(func(f *flag.Flag) { given[f.Name] = f.Value.String() })
	return given, required(given, "store-provider", "store-bucket", "namespace", "control-plane", "credentials")
}

func required(given map[string]string, names ...string) error {
	missing := slices.DeleteFunc(names, func(name string) bool { return given[name] != "" })
	if len(missing) > 0 {
		return errors.New("required: --" + strings.Join(missing, ", --"))
	}
	return nil
}
