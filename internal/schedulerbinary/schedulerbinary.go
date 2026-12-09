// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package schedulerbinary names the kube-scheduler binaries test/schedulerbinary
// builds from the modules of test/schedulerconfig, one for each minor Lodia
// runs, and checks one against its module.
package schedulerbinary

import (
	"debug/buildinfo"
	"path/filepath"
	"runtime/debug"
	"strings"

	"golang.org/x/mod/modfile"
)

// Env names the directory that holds the binaries.
const Env = "LODIA_KUBE_SCHEDULER_DIR"

// Path is the binary of minor in dir.
func Path(dir, minor string) string {
	return filepath.Join(dir, "kube-scheduler-"+minor)
}

// Mismatch says which modules the build info of binary names at another
// version than the go.mod mod gives them, a replacement's where it replaces
// one, or not at all; it is empty when there is none.
func Mismatch(binary string, mod []byte) (string, error) {
	info, err := buildinfo.ReadFile(binary)
	if err != nil {
		return "", err
	}
	file, err := modfile.Parse("go.mod", mod, nil)
	if err != nil {
		return "", err
	}
	given := map[string]string{}
	for _, r := range file.Require {
		given[r.Mod.Path] = r.Mod.Path + " " + r.Mod.Version
	}
	for _, r := range file.Replace {
		given[r.Old.Path] = r.New.Path + " " + r.New.Version
	}
	var out []string
	for _, m := range append([]*debug.Module{&info.Main}, info.Deps...) {
		built := m.Path + " " + m.Version
		if m.Replace != nil {
			built = m.Replace.Path + " " + m.Replace.Version
		}
		if want, ok := given[m.Path]; !ok {
			out = append(out, m.Path+" at "+built+", which go.mod does not name")
		} else if built != want {
			out = append(out, m.Path+" at "+built+", where go.mod gives "+want)
		}
	}
	return strings.Join(out, "; "), nil
}
