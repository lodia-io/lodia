// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package selfcopy puts the running binary into a volume, from which the containers of other images run it.
package selfcopy

import (
	"errors"
	"io"
	"os"
)

func To(path string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	in, err := os.Open(self)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755) //nolint:gosec // G302: the copy is a program that the other containers run
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	return errors.Join(err, out.Close())
}
