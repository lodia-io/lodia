// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package signer_test

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	externaljwtv1 "k8s.io/externaljwt/apis/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/sakeys"
	"go.lodia.io/lodia/internal/sakeys/sakeystest"
	"go.lodia.io/lodia/internal/signer"
	"go.lodia.io/lodia/internal/volumewatch"
)

var firstKey, secondKey, thirdKey, fourthKey = sakeystest.RSAKey(sakeys.Bits), sakeystest.RSAKey(sakeys.Bits), sakeystest.RSAKey(sakeys.Bits), sakeystest.RSAKey(sakeys.Bits)

func writeFiles(t *testing.T, dir string, files map[string][]byte) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			t.Fatal(err)
		}
	}
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func writeSecretVolume(t *testing.T, dir string, files map[string][]byte) {
	t.Helper()
	version := fmt.Sprintf("..%d", time.Now().UnixNano())
	if err := os.Mkdir(filepath.Join(dir, version), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, version, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	old, _ := os.Readlink(filepath.Join(dir, "..data"))
	if err := os.Symlink(version, filepath.Join(dir, "..data_tmp")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, "..data_tmp"), filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if _, ok := files[e.Name()]; !ok && !strings.HasPrefix(e.Name(), "..") {
			if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name := range files {
		link := filepath.Join(dir, name)
		if _, err := os.Lstat(link); err == nil {
			continue
		}
		if err := os.Symlink(filepath.Join("..data", name), link); err != nil {
			t.Fatal(err)
		}
	}
	if old != "" {
		if err := os.RemoveAll(filepath.Join(dir, old)); err != nil {
			t.Fatal(err)
		}
	}
}

func newSigner(t *testing.T, dir string) *signer.Signer {
	t.Helper()
	return signer.New(dir, time.Minute, slog.New(slog.NewTextHandler(t.Output(), nil)))
}

func loaded(t *testing.T, files map[string][]byte) (*signer.Signer, string) {
	t.Helper()
	dir := t.TempDir()
	writeFiles(t, dir, files)
	s := newSigner(t, dir)
	s.Reload()
	if !s.Ready() {
		t.Fatal("no key set loaded")
	}
	return s, dir
}

func fetch(t *testing.T, s *signer.Signer) *externaljwtv1.FetchKeysResponse {
	t.Helper()
	resp, err := s.FetchKeys(context.Background(), &externaljwtv1.FetchKeysRequest{})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func kids(resp *externaljwtv1.FetchKeysResponse) []string {
	var out []string
	for _, k := range resp.GetKeys() {
		out = append(out, k.GetKeyId())
	}
	return out
}

type header struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	Typ string `json:"typ"`
}

func sign(t *testing.T, s *signer.Signer, claims string) (header, *externaljwtv1.SignJWTResponse) {
	t.Helper()
	resp, err := s.Sign(context.Background(), &externaljwtv1.SignJWTRequest{Claims: claims})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(resp.GetHeader())
	if err != nil {
		t.Fatalf("header is not unpadded base64url: %v", err)
	}
	var h header
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&h); err != nil {
		t.Fatalf("header %s: %v", raw, err)
	}
	return h, resp
}

func sorted(ids ...string) []string {
	slices.Sort(ids)
	return ids
}

func TestSignHeaderAndSignature(t *testing.T) {
	claims := base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"https://kubernetes.default.svc","sub":"system:serviceaccount:default:x","x":"é<>&","n":1}`))
	s, _ := loaded(t, map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, firstKey)})
	h, resp := sign(t, s, claims)
	if h != (header{Alg: "RS256", Kid: sakeystest.KID(t, firstKey), Typ: "JWT"}) {
		t.Fatalf("header = %+v", h)
	}
	raw, _ := base64.RawURLEncoding.DecodeString(resp.GetHeader())
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil || len(fields) != 3 {
		t.Fatalf("header %s has fields other than alg, kid and typ", raw)
	}
	sig, err := base64.RawURLEncoding.Strict().DecodeString(resp.GetSignature())
	if err != nil {
		t.Fatalf("signature is not unpadded base64url: %v", err)
	}
	sum := sha256.Sum256([]byte(resp.GetHeader() + "." + claims))
	if err := rsa.VerifyPKCS1v15(&firstKey.PublicKey, crypto.SHA256, sum[:], sig); err != nil {
		t.Fatal(err)
	}
}

func TestSignRejectsClaimsNotUnpaddedBase64URL(t *testing.T) {
	s, _ := loaded(t, map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, firstKey)})
	for _, claims := range []string{"eyJhIjoxfQ==", "QR", "eyJhIjoxfQ+/"} {
		_, err := s.Sign(context.Background(), &externaljwtv1.SignJWTRequest{Claims: claims})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("claims %q: got %v, want InvalidArgument", claims, err)
		}
	}
}

func TestFetchKeysIsStableUntilTheSetChanges(t *testing.T) {
	files := map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, firstKey), "verify-b.pub": sakeystest.PublicPEM(t, secondKey)}
	s, dir := loaded(t, files)
	first := fetch(t, s)
	if first.GetRefreshHintSeconds() <= 0 || len(first.GetKeys()) == 0 {
		t.Fatalf("refresh hint %d, %d keys", first.GetRefreshHintSeconds(), len(first.GetKeys()))
	}
	if !slices.Equal(kids(first), sorted(sakeystest.KID(t, firstKey), sakeystest.KID(t, secondKey))) {
		t.Fatalf("keys = %v", kids(first))
	}

	time.Sleep(10 * time.Millisecond)
	writeFiles(t, dir, files)
	s.Reload()
	if again := fetch(t, s); !proto.Equal(first, again) {
		t.Fatalf("unchanged set, changed response:\n%v\n%v", first, again)
	}

	writeFiles(t, dir, map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, secondKey), "verify-a.pub": sakeystest.PublicPEM(t, firstKey)})
	s.Reload()
	if swapped := fetch(t, s); !proto.Equal(first, swapped) {
		t.Fatalf("same published keys under another signing key, changed response:\n%v\n%v", first, swapped)
	}

	time.Sleep(10 * time.Millisecond)
	files["verify-c.pub"] = sakeystest.PublicPEM(t, thirdKey)
	writeFiles(t, dir, files)
	s.Reload()
	changed := fetch(t, s)
	if !changed.GetDataTimestamp().AsTime().After(first.GetDataTimestamp().AsTime()) {
		t.Fatalf("timestamp %v did not move past %v", changed.GetDataTimestamp().AsTime(), first.GetDataTimestamp().AsTime())
	}
	if !slices.Equal(kids(changed), sorted(sakeystest.KID(t, firstKey), sakeystest.KID(t, secondKey), sakeystest.KID(t, thirdKey))) {
		t.Fatalf("keys = %v", kids(changed))
	}
}

func TestBadUpdateKeepsTheLastGoodSet(t *testing.T) {
	s, dir := loaded(t, map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, firstKey), "verify-k2.pub": sakeystest.PublicPEM(t, secondKey)})
	before := fetch(t, s)
	writeFiles(t, dir, map[string][]byte{"verify-k2.pub": sakeystest.PublicPEM(t, secondKey)})
	if s.Reload() {
		t.Error("Reload says that an update without a signing key is in use")
	}
	if !s.Ready() {
		t.Fatal("not ready after an update without a signing key")
	}
	if after := fetch(t, s); !proto.Equal(before, after) {
		t.Fatalf("an update without a signing key replaced the set:\n%v\n%v", before, after)
	}
	if h, _ := sign(t, s, "e30"); h.Kid != sakeystest.KID(t, firstKey) {
		t.Fatalf("signs with %s after an update without a signing key", h.Kid)
	}
}

func TestNotReadyBeforeASetLoads(t *testing.T) {
	var log bytes.Buffer
	s := signer.New(t.TempDir(), time.Minute, slog.New(slog.NewTextHandler(&log, nil)))
	if s.Reload() {
		t.Error("Reload says that a directory without a key set is in use")
	}
	if !strings.Contains(log.String(), "key set not loaded") || strings.Contains(log.String(), "serving") {
		t.Errorf("the log is %q, want it to say that no key set was loaded, and nothing of one that is served", &log)
	}
	if s.Ready() {
		t.Fatal("ready without a key set")
	}
	if _, err := s.FetchKeys(context.Background(), &externaljwtv1.FetchKeysRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("FetchKeys: %v, want Unavailable", err)
	}
	if _, err := s.Sign(context.Background(), &externaljwtv1.SignJWTRequest{Claims: "e30"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("Sign: %v, want Unavailable", err)
	}
}

func TestASignerBeginsWithNoKeysFromBeforeTheRestartThatItsPodIsFor(t *testing.T) {
	const asked = "2026-12-30T09:00:00Z"
	t.Setenv(volumewatch.TimesEnv, "client-ca-file=2028-01-01T00:00:00Z,keys-dir="+asked)
	var log bytes.Buffer
	dir := t.TempDir()
	s := signer.New(dir, time.Minute, slog.New(slog.NewTextHandler(&log, nil)))
	older := map[string][]byte{
		lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, secondKey), "verify-k1.pub": sakeystest.PublicPEM(t, firstKey), volumewatch.TimeFile: []byte("2026-12-30T08:59:59Z"),
	}
	writeSecretVolume(t, dir, older)
	for range 2 {
		if s.Reload() || s.Ready() {
			t.Fatal("a signer begins with an old key that the restart of its pod is to end")
		}
	}
	if want := "the kubelet has yet to bring the --keys-dir of " + asked + ", and the one here is of 2026-12-30T08:59:59Z"; strings.Count(log.String(), want) != 1 || strings.Contains(log.String(), "level=ERROR") {
		t.Errorf("after two looks the log is %q, want %q in it once, and no error", &log, want)
	}
	writeSecretVolume(t, dir, map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, secondKey), volumewatch.TimeFile: []byte(asked)})
	if !s.Reload() || !slices.Equal(kids(fetch(t, s)), []string{sakeystest.KID(t, secondKey)}) {
		t.Fatalf("with the keys that its pod asks for a signer has %v", kids(fetch(t, s)))
	}
	writeSecretVolume(t, dir, older)
	if !s.Reload() || len(kids(fetch(t, s))) != 2 {
		t.Errorf("a signer that runs has %v after an older copy was put back, want both keys of it", kids(fetch(t, s)))
	}
}

func TestDirectoryContract(t *testing.T) {
	k1, k2 := firstKey, secondKey
	cases := []struct {
		name    string
		files   map[string][]byte
		signing crypto.Signer
		keys    []string
	}{
		{"before", map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, k1)}, k1, sorted(sakeystest.KID(t, k1))},
		{"stage 1: K2 published", map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, k1), "verify-k2.pub": sakeystest.PublicPEM(t, k2)}, k1, sorted(sakeystest.KID(t, k1), sakeystest.KID(t, k2))},
		{"stage 2: K2 signs", map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, k2), "verify-k1.pub": sakeystest.PublicPEM(t, k1)}, k2, sorted(sakeystest.KID(t, k1), sakeystest.KID(t, k2))},
		{"stage 3: K1 dropped", map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, k2)}, k2, sorted(sakeystest.KID(t, k2))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, _ := loaded(t, c.files)
			if got := kids(fetch(t, s)); !slices.Equal(got, c.keys) {
				t.Fatalf("keys = %v, want %v", got, c.keys)
			}
			for _, k := range fetch(t, s).GetKeys() {
				if k.GetExcludeFromOidcDiscovery() {
					t.Fatalf("key %s excluded from OIDC discovery", k.GetKeyId())
				}
			}
			if h, _ := sign(t, s, "e30"); h.Kid != sakeystest.KID(t, c.signing) {
				t.Fatalf("signs with %s", h.Kid)
			}
		})
	}
}

func TestAnUpdateBetweenTwoFilesMixesNoVersionsOfTheSecret(t *testing.T) {
	dir := t.TempDir()
	writeSecretVolume(t, dir, map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, firstKey), "verify-k2.pub": sakeystest.PublicPEM(t, secondKey)})
	first := filepath.Join(dir, "..data", lodiav1alpha1.SigningKeyKey)
	if err := os.Remove(first); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(first, 0o600); err != nil {
		t.Fatal(err)
	}
	s := newSigner(t, dir)
	reloaded := make(chan struct{})
	go func() {
		defer close(reloaded)
		s.Reload()
	}()
	var pipe *os.File
	waitFor(t, 5*time.Second, func() bool {
		var err error
		pipe, err = os.OpenFile(first, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		return err == nil
	})
	writeSecretVolume(t, dir, map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, fourthKey), "verify-k2.pub": sakeystest.PublicPEM(t, thirdKey)})
	if _, err := pipe.Write(sakeystest.PrivatePEM(t, firstKey)); err != nil {
		t.Fatal(err)
	}
	if err := pipe.Close(); err != nil {
		t.Fatal(err)
	}
	<-reloaded
	if s.Ready() {
		t.Errorf("the Secret was updated between the reads of two files, and a set of both versions was loaded: %v", kids(fetch(t, s)))
	}
	s.Reload()
	if got, want := kids(fetch(t, s)), sorted(sakeystest.KID(t, fourthKey), sakeystest.KID(t, thirdKey)); !slices.Equal(got, want) {
		t.Errorf("after the update the keys are %v, want its own, %v", got, want)
	}
}

func watch(t *testing.T, s *signer.Signer) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Watch(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func TestWatchPicksUpASecretUpdate(t *testing.T) {
	dir := t.TempDir()
	writeSecretVolume(t, dir, map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, firstKey)})
	s := newSigner(t, dir)
	watch(t, s)

	waitFor(t, 5*time.Second, func() bool { return s.Ready() })
	writeSecretVolume(t, dir, map[string][]byte{lodiav1alpha1.SigningKeyKey: sakeystest.PrivatePEM(t, secondKey), "verify-k1.pub": sakeystest.PublicPEM(t, firstKey)})
	waitFor(t, 5*time.Second, func() bool {
		h, _ := sign(t, s, "e30")
		return h.Kid == sakeystest.KID(t, secondKey)
	})
}

func TestWhereNoWatcherCanBeMadeItIsReadyAndTakesANewKeySet(t *testing.T) {
	dir := t.TempDir()
	for version, key := range map[string]crypto.Signer{"..first": firstKey, "..second": secondKey} {
		if err := os.Mkdir(filepath.Join(dir, version), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, version, lodiav1alpha1.SigningKeyKey), sakeystest.PrivatePEM(t, key), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	link := func(version string) {
		t.Helper()
		if err := os.Symlink(version, filepath.Join(dir, "..data_tmp")); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(filepath.Join(dir, "..data_tmp"), filepath.Join(dir, "..data")); err != nil {
			t.Fatal(err)
		}
	}
	link("..first")
	const unreadable = 0o300
	if err := os.Chmod(dir, unreadable); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	w, err := fsnotify.NewWatcher()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if err := w.Add(dir); err == nil {
		t.Fatal("the directory can be watched, as root can: run the test as another user")
	}
	s := newSigner(t, dir)
	watch(t, s)

	waitFor(t, 5*time.Second, s.Ready)
	link("..second")
	waitFor(t, 30*time.Second, func() bool {
		h, _ := sign(t, s, "e30")
		return h.Kid == sakeystest.KID(t, secondKey)
	})
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("not true after %s", timeout)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestListenReplacesAStaleSocketWithMode0600(t *testing.T) {
	dir, err := os.MkdirTemp("", "signer")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "s.sock")
	if err := os.WriteFile(path, []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}
	lis, err := signer.Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Type() != os.ModeSocket || info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v, want a socket with 0600", info.Mode())
	}
}

func TestMetadata(t *testing.T) {
	s := newSigner(t, t.TempDir())
	resp, err := s.Metadata(context.Background(), &externaljwtv1.MetadataRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetMaxTokenExpirationSeconds() != 365*24*3600 {
		t.Fatalf("max_token_expiration_seconds = %d", resp.GetMaxTokenExpirationSeconds())
	}
}
