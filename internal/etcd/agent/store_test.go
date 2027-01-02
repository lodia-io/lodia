// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.lodia.io/lodia/internal/objectstore"
	"go.lodia.io/lodia/internal/objectstore/storetest"
	"go.lodia.io/lodia/internal/testetcd"
)

func TestTheCredentialsAreOneStateOfTheSecret(t *testing.T) {
	const keys = 50
	volume := t.TempDir()
	state := func(i int) map[string]string {
		files := map[string]string{}
		for key := range keys {
			files[strconv.Itoa(key)] = strconv.Itoa(i)
		}
		return files
	}
	mount(t, volume, state(0))
	for i := range 100 {
		changed := make(chan struct{})
		go func() {
			defer close(changed)
			mount(t, volume, state(i+1))
		}()
		for reading := true; reading; {
			select {
			case <-changed:
				reading = false
			default:
			}
			files, err := generation(volume)
			if err != nil {
				t.Fatalf("while the Secret changed once: %v", err)
			}
			seen := map[string]bool{}
			for _, value := range files {
				seen[string(value)] = true
			}
			if len(files) != keys || len(seen) != 1 {
				t.Fatalf("%d files of the states %v are read, want the %d of one", len(files), seen, keys)
			}
		}
	}
}

func TestCredentialsThatAreNotThereAreNamedSo(t *testing.T) {
	empty, unmounted := t.TempDir(), t.TempDir()
	mount(t, empty, nil)
	for name, volume := range map[string]string{"no volume": filepath.Join(unmounted, "none"), "nothing in it": unmounted, "a Secret without keys": empty} {
		if _, err := generation(volume); err == nil || err.Error() != "the Secret with the store's credentials is not in the pod" {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestAFailureOfTheStoreIsOneLineWithoutTheCredentials(t *testing.T) {
	for name, secret := range map[string]string{"a secret of one line": secretKey, "a secret of two lines": "a-secret\naccess-key"} {
		t.Run(name, func(t *testing.T) {
			cfg := configFor(t, storetest.New(t, "saves"), "", &testetcd.TLS{})
			files := s3Files()
			files["secretAccessKey"] = secret
			mount(t, cfg.Store.Credentials, files)
			b, err := cfg.Store.open()
			if err != nil {
				t.Fatal(err)
			}
			got := b.says(errors.New("the key " + accessKey + " does not\n\tsign with " + secret)).Error()
			if want := "the key … does not sign with …"; got != want {
				t.Errorf("the words are %q, want %q", got, want)
			}
		})
	}
}

func TestEtcdsOwnWordsStayAndGRPCsDoNot(t *testing.T) {
	for _, c := range []struct {
		err  error
		want string
	}{
		{status.Error(codes.Unavailable, "etcdserver: no leader"), "etcdserver: no leader"},
		{status.Error(codes.Unavailable, `error reading from server: read tcp 127.0.0.1:51234->127.0.0.1:2379: EOF`), "Unavailable"},
		{errors.New("no certificate"), "no certificate"},
	} {
		if got := etcdSays(c.err); got != c.want {
			t.Errorf("%v is %q, want %q", c.err, got, c.want)
		}
	}
}

func TestAPrefixIsPutTogetherAsItStands(t *testing.T) {
	for prefix, want := range map[string]string{"": "n/controlplanes/c", "a/b": "a/b/n/controlplanes/c", "a/": "a//n/controlplanes/c"} {
		got := Store{Class: objectstore.Location{Prefix: prefix}, Namespace: "n", ControlPlane: "c"}.own().Prefix
		if got != want {
			t.Errorf("under the class' prefix %q the ControlPlane has %q, want %q", prefix, got, want)
		}
	}
}

func TestASaveNamesItsSizeAndUnpacksInOneFrame(t *testing.T) {
	data := random(3 << 20)
	p, err := pack(io.NopCloser(bytes.NewReader(data)), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if _, err := out.ReadFrom(p); err != nil {
		t.Fatal(err)
	}
	if int64(out.Len()) != p.sent {
		t.Errorf("%d bytes are counted, and %d came", p.sent, out.Len())
	}
	var header zstd.Header
	if err := header.Decode(out.Bytes()); err != nil || header.FrameContentSize != uint64(len(data)) {
		t.Errorf("the header names %d bytes, %v, want %d", header.FrameContentSize, err, len(data))
	}
}

func TestEachFlagOfTheAgentIsRefusedWhereItMeansNothing(t *testing.T) {
	plain := Config{Member: "https://127.0.0.1:2379", Page: ":2382", Schedule: hourly}
	if _, err := New(plain, nil); err != nil {
		t.Fatalf("the plain flags are refused: %v", err)
	}
	for _, c := range []struct {
		flag   string
		change func(cfg *Config)
	}{
		{"--member", func(cfg *Config) { cfg.Member = "http://127.0.0.1:2379" }},
		{"--member", func(cfg *Config) { cfg.Member = "https://127.0.0.1" }},
		{"--member", func(cfg *Config) { cfg.Member = "https://a:2379,https://b:2379" }},
		{"--page", func(cfg *Config) { cfg.Page = "127.0.0.1" }},
		{"--schedule", func(cfg *Config) { cfg.Schedule = "daily" }},
		{"--keep", func(cfg *Config) { cfg.Keep = -1 }},
	} {
		cfg := plain
		c.change(&cfg)
		if _, err := New(cfg, nil); err == nil || !strings.HasPrefix(err.Error(), c.flag+" ") && !strings.HasPrefix(err.Error(), c.flag+":") {
			t.Errorf("%+v is refused with %v, want words of %s", cfg, err, c.flag)
		}
	}
}
