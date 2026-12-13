// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

// Package certs makes certificates and kubeconfigs.
package certs

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"slices"
	"strings"
	"time"

	"k8s.io/client-go/util/cert"
	"k8s.io/client-go/util/keyutil"
)

// Backdate, kubeadm's, lets a verifier whose clock runs behind accept a new
// certificate.
const Backdate = 5 * time.Minute

// KubeletClientLifetime is how long the controller manager signs a kubelet's
// certificate for, unless controllerManager.extraArgs shortens it. The schema
// repeats it as the upper bound of cluster-signing-duration, since the API
// module cannot import it.
const KubeletClientLifetime = 30 * 24 * time.Hour

// TunnelClientLifetime outlasts 30 days without a renewal, which comes at two
// thirds (docs/decisions/apiserver-proxy.md).
const TunnelClientLifetime = 90 * 24 * time.Hour

// KubeconfigRequestLifetime is the schema's maximum of a KubeconfigRequest's
// spec.expirationSeconds.
const KubeconfigRequestLifetime = 24 * time.Hour

type Certificate struct {
	Cert *x509.Certificate
	Key  *ecdsa.PrivateKey
}

type Profile struct {
	CommonName    string
	Organizations []string
	DNSNames      []string
	IPAddresses   []net.IP
	Usages        []x509.ExtKeyUsage
	// CA makes an intermediate, which signs no further CA.
	CA bool
}

func NewCA(commonName string, now time.Time, lifetime time.Duration) (*Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	tmpl, err := template(Profile{CommonName: commonName, CA: true}, now, lifetime)
	if err != nil {
		return nil, err
	}
	cert, err := create(tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	return &Certificate{Cert: cert, Key: key}, nil
}

func (c *Certificate) Issue(p Profile, now time.Time, lifetime time.Duration) (*Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	cert, err := c.Sign(p, &key.PublicKey, now, lifetime)
	if err != nil {
		return nil, err
	}
	return &Certificate{Cert: cert, Key: key}, nil
}

func (c *Certificate) Sign(p Profile, public crypto.PublicKey, now time.Time, lifetime time.Duration) (*x509.Certificate, error) {
	if !now.Before(c.Cert.NotAfter) {
		return nil, fmt.Errorf("the CA %s expired at %s", c.Cert.Subject.CommonName, c.Cert.NotAfter.UTC().Format(time.RFC3339))
	}
	tmpl, err := template(p, now, lifetime)
	if err != nil {
		return nil, err
	}
	if tmpl.NotAfter.After(c.Cert.NotAfter) {
		tmpl.NotAfter = c.Cert.NotAfter
	}
	tmpl.MaxPathLenZero = p.CA
	return create(tmpl, c.Cert, public, c.Key)
}

// Certify gives the intermediate of another CA a certificate of this one, for
// the same key. What it has signed names its issuer by subject and key
// identifier, so it verifies against the new certificate, too.
func (c *Certificate) Certify(old *x509.Certificate, notAfter time.Time) (*x509.Certificate, error) {
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, err
	}
	if c.Cert.NotAfter.Before(notAfter) {
		notAfter = c.Cert.NotAfter
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		RawSubject:            old.RawSubject,
		SubjectKeyId:          old.SubjectKeyId,
		NotBefore:             old.NotBefore,
		NotAfter:              notAfter,
		KeyUsage:              old.KeyUsage,
		ExtKeyUsage:           old.ExtKeyUsage,
		BasicConstraintsValid: old.BasicConstraintsValid,
		IsCA:                  old.IsCA,
		MaxPathLen:            old.MaxPathLen,
		MaxPathLenZero:        old.MaxPathLenZero,
	}
	return create(tmpl, c.Cert, old.PublicKey, c.Key)
}

func template(p Profile, now time.Time, lifetime time.Duration) (*x509.Certificate, error) {
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: p.CommonName, Organization: p.Organizations},
		DNSNames:              p.DNSNames,
		IPAddresses:           p.IPAddresses,
		NotBefore:             now.Add(-Backdate),
		NotAfter:              now.Add(lifetime),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           p.Usages,
		BasicConstraintsValid: true,
		IsCA:                  p.CA,
	}
	if p.CA {
		tmpl.KeyUsage |= x509.KeyUsageCertSign | x509.KeyUsageCRLSign
	}
	return tmpl, nil
}

func create(tmpl, parent *x509.Certificate, public crypto.PublicKey, signer *ecdsa.PrivateKey) (*x509.Certificate, error) {
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, public, signer)
	if err != nil {
		return nil, err
	}
	return x509.ParseCertificate(der)
}

func Matches(c *x509.Certificate, p Profile) bool {
	return c.Subject.CommonName == p.CommonName &&
		slices.Equal(c.Subject.Organization, p.Organizations) &&
		sameSet(c.DNSNames, p.DNSNames) &&
		sameSet(ipStrings(c.IPAddresses), ipStrings(p.IPAddresses)) &&
		slices.Equal(c.ExtKeyUsage, p.Usages) &&
		c.IsCA == p.CA
}

func sameSet(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

func ipStrings(ips []net.IP) []string {
	out := make([]string, len(ips))
	for i, ip := range ips {
		out[i] = ip.String()
	}
	return out
}

func RenewalTime(c *x509.Certificate) time.Time {
	issued := c.NotBefore.Add(Backdate)
	if issued.After(c.NotAfter) {
		issued = c.NotBefore
	}
	return issued.Add(c.NotAfter.Sub(issued) * 2 / 3)
}

func Verify(c, ca *x509.Certificate, now time.Time) error {
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	_, err := c.Verify(x509.VerifyOptions{Roots: roots, CurrentTime: now, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}})
	return err
}

func CertPEM(c *x509.Certificate) ([]byte, error) {
	return cert.EncodeCertificates(c)
}

// Bundle's bytes do not depend on the order given.
func Bundle(certs ...*x509.Certificate) ([]byte, error) {
	set := slices.Clone(certs)
	slices.SortFunc(set, func(a, b *x509.Certificate) int { return bytes.Compare(a.Raw, b.Raw) })
	return cert.EncodeCertificates(slices.CompactFunc(set, (*x509.Certificate).Equal)...)
}

func KeyPEM(key crypto.PrivateKey) ([]byte, error) {
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: keyutil.PrivateKeyBlockType, Bytes: der}), nil
}

func ParseCerts(data []byte) ([]*x509.Certificate, error) {
	return cert.ParseCertsPEM(data)
}

func ParseKey(data []byte) (crypto.PrivateKey, error) {
	return keyutil.ParsePrivateKeyPEM(data)
}

func Parse(certPEM, keyPEM []byte) (*Certificate, error) {
	parsed, err := ParseCerts(certPEM)
	if err != nil {
		return nil, err
	}
	if len(parsed) != 1 {
		return nil, fmt.Errorf("%d certificates, want one", len(parsed))
	}
	key, err := ParseKey(keyPEM)
	if err != nil {
		return nil, err
	}
	ec, ok := key.(*ecdsa.PrivateKey)
	if !ok || ec.Curve != elliptic.P256() || !ec.PublicKey.Equal(parsed[0].PublicKey) {
		return nil, errors.New("the key is not the certificate's P-256 key")
	}
	return &Certificate{Cert: parsed[0], Key: ec}, nil
}

func (p *Profile) SAN(host string) {
	if ip := net.ParseIP(host); ip != nil {
		if !slices.ContainsFunc(p.IPAddresses, ip.Equal) {
			p.IPAddresses = append(p.IPAddresses, ip)
		}
		return
	}
	host = strings.ToLower(host)
	if host != "" && !slices.Contains(p.DNSNames, host) {
		p.DNSNames = append(p.DNSNames, host)
	}
}
