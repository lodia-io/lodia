// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package signer is kube-apiserver's external signer of ServiceAccount tokens
// (docs/decisions/tokens-signed-by-a-sidecar.md).
package signer

import (
	"context"
	"encoding/base64"
	"errors"
	"log/slog"
	"net"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	externaljwtv1 "k8s.io/externaljwt/apis/v1"

	"go.lodia.io/lodia/internal/volumewatch"
)

// maxTokenExpiration is a year, since kube-apiserver cuts its extension of a pod's default token to this, and a client that never reloads its token lives on the extension
// (https://github.com/kubernetes/kubernetes/blob/v1.37.3/pkg/controlplane/apiserver/options/options.go#L341-L342).
const maxTokenExpiration = 8760 * time.Hour

type Signer struct {
	externaljwtv1.UnimplementedExternalJWTSignerServer

	dir         string
	refreshHint time.Duration
	log         *slog.Logger
	current     atomic.Pointer[keySet]
	// waits is what the log says last of a wait for the kubelet.
	waits string
}

// New returns a Signer whose keys kube-apiserver fetches again each refreshHint.
func New(dir string, refreshHint time.Duration, log *slog.Logger) *Signer {
	return &Signer{dir: dir, refreshHint: refreshHint, log: log}
}

// Ready stays true when a later key set does not load.
// Every replica reads the same Secret, so to fail here would take every API server out at once.
func (s *Signer) Ready() bool {
	return s.current.Load() != nil
}

// Reload says whether the key set of the directory is the one in use.
func (s *Signer) Reload() bool {
	// It begins with no keys from before the restart that the pod is for: a watch that kube-apiserver lets in by an old one runs on once it is gone.
	if err := volumewatch.Brought("keys-dir", s.dir); err != nil && !s.Ready() {
		if s.waits != err.Error() {
			s.waits = err.Error()
			s.log.Info("waiting", "for", "the kubelet", "error", err)
		}
		return false
	}
	next, err := loadKeySet(s.dir)
	if err != nil {
		failed := "key set not loaded, serving the last one"
		if !s.Ready() {
			failed = "key set not loaded, and there is none to serve yet"
		}
		s.log.Error(failed, "dir", s.dir, "error", err)
		return false
	}
	prev := s.current.Load()
	next.loadedAt = time.Now()
	if prev != nil && slices.Equal(prev.kids(), next.kids()) {
		if prev.signingKID == next.signingKID {
			return true
		}
		next.loadedAt = prev.loadedAt
	}
	s.current.Store(next)
	s.log.Info("key set loaded", "signing", next.signingKID, "keys", next.kids())
	return true
}

func (s *Signer) Watch(ctx context.Context) {
	volumewatch.Run(ctx, s.dir, volumewatch.Retry, s.log, func(context.Context) bool { return s.Reload() })
}

func Listen(path string) (net.Listener, error) {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = lis.Close()
		return nil, err
	}
	return lis, nil
}

func (s *Signer) Serve(ctx context.Context, lis net.Listener) error {
	srv := grpc.NewServer()
	externaljwtv1.RegisterExternalJWTSignerServer(srv, s)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		srv.GracefulStop()
	}()
	if err := srv.Serve(lis); err != nil {
		return err
	}
	<-stopped
	return nil
}

func (s *Signer) Sign(_ context.Context, req *externaljwtv1.SignJWTRequest) (*externaljwtv1.SignJWTResponse, error) {
	set := s.current.Load()
	if set == nil {
		return nil, status.Error(codes.Unavailable, "no key set loaded")
	}
	// Strict takes only the canonical encoding, which go-jose writes again, so that the signed claims are the received ones byte for byte.
	payload, err := base64.RawURLEncoding.Strict().DecodeString(req.GetClaims())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "claims are not unpadded base64url: %v", err)
	}
	jws, err := set.signer.Sign(payload)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "sign: %v", err)
	}
	detached, err := jws.DetachedCompactSerialize()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "serialize: %v", err)
	}
	header, signature, _ := strings.Cut(detached, "..")
	return &externaljwtv1.SignJWTResponse{Header: header, Signature: signature}, nil
}

func (s *Signer) FetchKeys(context.Context, *externaljwtv1.FetchKeysRequest) (*externaljwtv1.FetchKeysResponse, error) {
	set := s.current.Load()
	if set == nil {
		return nil, status.Error(codes.Unavailable, "no key set loaded")
	}
	return &externaljwtv1.FetchKeysResponse{
		Keys:               set.keys,
		DataTimestamp:      timestamppb.New(set.loadedAt),
		RefreshHintSeconds: int64(s.refreshHint.Seconds()),
	}, nil
}

func (s *Signer) Metadata(context.Context, *externaljwtv1.MetadataRequest) (*externaljwtv1.MetadataResponse, error) {
	return &externaljwtv1.MetadataResponse{MaxTokenExpirationSeconds: int64(maxTokenExpiration.Seconds())}, nil
}
