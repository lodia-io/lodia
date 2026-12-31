// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package pki

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiserverv1 "k8s.io/apiserver/pkg/apis/apiserver/v1"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/encryptionkeys"
)

const (
	encryptionKeyBytes  = 32
	encryptionKeyPrefix = "key-"
	lostEncryptionKey   = "https://docs.lodia.io/runbooks/encryption-key/"

	// rotationAfterKey stands beside the file and the shared rotation keys.
	rotationAfterKey = "rotation-after"

	// backupUIDLabel says on a restore's encryption configuration whose keys it holds.
	backupUIDLabel = "lodia.io/backup-uid"
)

// encryptionRecord is all that <cp>-encryption-config says: the file, whose first provider writes, and what was asked of its keys
// (docs/decisions/no-encryption-key-ever-leaves.md).
type encryptionRecord struct {
	record
	// file is as it is stored, and nil where the Secret is lost or cannot be read.
	file      []byte
	providers []apiserverv1.ProviderConfiguration
	// after is the newest key name of the file at the time when an object was recorded, or that came with a Backup.
	after string
}

func readEncryption(s *corev1.Secret) encryptionRecord {
	file := data(s, lodiav1alpha1.EncryptionConfigKey)
	providers, ok := encryptionkeys.Read(file)
	if !ok {
		return encryptionRecord{}
	}
	return encryptionRecord{record: readAsked(s), file: file, providers: providers, after: string(data(s, rotationAfterKey))}
}

func (rec encryptionRecord) content() map[string][]byte {
	content := rec.asked()
	content[lodiav1alpha1.EncryptionConfigKey] = rec.file
	if rec.after != "" {
		content[rotationAfterKey] = []byte(rec.after)
	}
	return content
}

// with renders the file, whose bytes otherwise stay as they are stored: every API server shows their hash.
func (rec encryptionRecord) with(providers ...apiserverv1.ProviderConfiguration) (encryptionRecord, error) {
	file, err := encryptionkeys.Write(providers)
	rec.file, rec.providers = file, providers
	return rec, err
}

// newest is the last name among the keys, whose nanoseconds have nineteen digits each.
func (rec encryptionRecord) newest() string {
	newest := ""
	for _, p := range rec.providers {
		if provider, name := encryptionkeys.Name(p); provider != encryptionkeys.Identity {
			newest = max(newest, name)
		}
	}
	return newest
}

// target is where the provider that has to write stands in the file, and -1 where the file lacks it.
func (rec encryptionRecord) target(want lodiav1alpha1.EncryptionProvider) int {
	at, newest := -1, rec.after
	for i, p := range rec.providers {
		if provider, name := encryptionkeys.Name(p); provider == want && (want == encryptionkeys.Identity || name > newest) {
			at, newest = i, name
		}
	}
	return at
}

// encryptionFacts are what the pass has found beside the record.
type encryptionFacts struct {
	// open and lowest are the queue's.
	open   bool
	lowest *int64
	// loaded says that every API server reads with the stored file.
	loaded bool
	// lacks says that a value needs a key that the file lacks, so that it takes no step: the newest copy is to take its place.
	lacks bool
	// uncopied says that CertificatesReady has been False for longer than the daily copy waits for it (docs/operate/ca-keys.md).
	uncopied bool
}

// step adds what has to write to the end of the file, and later puts it first. It takes nothing out.
func (rec encryptionRecord) step(want lodiav1alpha1.EncryptionProvider, w *wish, f encryptionFacts, now time.Time) (encryptionRecord, error) {
	at := rec.target(want)
	if w != nil && !f.open && !f.lacks && at <= 0 {
		rec.record, rec.after = record{uids: w.uids}, rec.newest()
		at = rec.target(want)
	}
	switch {
	case f.lacks || at > 0 && f.uncopied && (f.lowest == nil || *f.lowest > 0):
		// Nobody copies the file meanwhile, so the grace begins anew after that. One of 0 waits for no copy.
		rec.grace, rec.since = nil, time.Time{}
	case at < 0:
		added, err := newProvider(want, now, rec.newest())
		if err != nil {
			return encryptionRecord{}, err
		}
		return rec.begun(f.lowest, now).with(append(slices.Clone(rec.providers), added)...)
	case at > 0 && rec.grace == nil:
		return rec.begun(f.lowest, now), nil
	case at > 0 && f.loaded && !now.Before(rec.writes(f.lowest)):
		rec.grace = shorter(rec.grace, f.lowest)
		first := rec.providers[at]
		return rec.with(append([]apiserverv1.ProviderConfiguration{first}, slices.Delete(slices.Clone(rec.providers), at, at+1)...)...)
	}
	return rec, nil
}

func (rec encryptionRecord) begun(grace *int64, now time.Time) encryptionRecord {
	if grace == nil {
		grace = new(absentGrace)
	}
	rec.grace, rec.since = grace, now.UTC().Truncate(time.Second)
	return rec
}

// writes is when what was added may write, by the grace that counts now.
// A lowered one is stored with the next step, since each write has every API server load the file again.
func (rec encryptionRecord) writes(lowest *int64) time.Time {
	rec.grace = shorter(rec.grace, lowest)
	return rec.graceEnd()
}

// firstEncryption is the file of a cluster that has run no API server yet, so its own provider writes at once.
// Behind it is what came with a Backup.
func firstEncryption(want lodiav1alpha1.EncryptionProvider, now time.Time, backup []apiserverv1.ProviderConfiguration) (encryptionRecord, error) {
	rec := encryptionRecord{providers: backup}
	rec.after = rec.newest()
	own, err := newProvider(want, now, rec.after)
	if err != nil {
		return encryptionRecord{}, err
	}
	if want == encryptionkeys.Identity {
		backup = slices.DeleteFunc(slices.Clone(backup), func(p apiserverv1.ProviderConfiguration) bool { return p.Identity != nil })
	}
	return rec.with(append([]apiserverv1.ProviderConfiguration{own}, backup...)...)
}

// newProvider names its key later than after, also where this operator's clock is behind.
// So no two keys of a tenant share a name: the API server reads a value with every key of its provider and name.
// AES-CBC tells a wrong key by its padding alone, which passes about once in 256 reads
// (kubernetes@v1.37.0 staging/src/k8s.io/apiserver/pkg/storage/value/transformer.go#L102-L169, encrypt/aes/aes.go#L224-L254).
func newProvider(provider lodiav1alpha1.EncryptionProvider, now time.Time, after string) (apiserverv1.ProviderConfiguration, error) {
	if provider == encryptionkeys.Identity {
		return apiserverv1.ProviderConfiguration{Identity: &apiserverv1.IdentityConfiguration{}}, nil
	}
	secret := make([]byte, encryptionKeyBytes)
	if _, err := rand.Read(secret); err != nil {
		return apiserverv1.ProviderConfiguration{}, err
	}
	last, _ := strconv.ParseInt(strings.TrimPrefix(after, encryptionKeyPrefix), 10, 64)
	name := encryptionKeyPrefix + strconv.FormatInt(max(now.UnixNano(), last+1), 10)
	keys := []apiserverv1.Key{{Name: name, Secret: base64.StdEncoding.EncodeToString(secret)}}
	switch provider {
	case encryptionkeys.Secretbox:
		return apiserverv1.ProviderConfiguration{Secretbox: &apiserverv1.SecretboxConfiguration{Keys: keys}}, nil
	case encryptionkeys.AESCBC:
		return apiserverv1.ProviderConfiguration{AESCBC: &apiserverv1.AESConfiguration{Keys: keys}}, nil
	}
	return apiserverv1.ProviderConfiguration{}, fmt.Errorf("encryption provider %q is not supported", provider)
}

func (t *tenant) encryptionProvider() lodiav1alpha1.EncryptionProvider {
	if api := t.cp.Spec.APIServer; api != nil && api.Encryption != nil && api.Encryption.Provider != "" {
		return api.Encryption.Provider
	}
	return encryptionkeys.Secretbox
}

// encryptionKey takes the file of the encryption keys a step on.
// It replaces none that it cannot read, and makes none again that was lost: what its keys encrypted would be lost, too
// (docs/decisions/lost-keys-are-put-back.md).
func (r *Part) encryptionKey(ctx context.Context, t *tenant) error {
	name, want := t.secret(lodiav1alpha1.EncryptionConfigSecret), t.encryptionProvider()
	stored := t.existing[name]
	rec := readEncryption(stored)
	var labels map[string]string
	var err error
	if key := t.cp.Status.Encryption.MissingKey; rec.file != nil && key != "" && !encryptionkeys.Has(rec.providers, key) {
		t.lackedKey = key
	}
	switch {
	case rec.file != nil:
		facts := encryptionFacts{
			open: t.encryptionQueue.open, lowest: t.encryptionQueue.lowest, loaded: t.cp.Status.Encryption.Loaded == stored.ResourceVersion,
			lacks: t.lackedKey != "", uncopied: t.uncopied(),
		}
		if rec, err = rec.step(want, t.encryptionQueue.wish, facts, t.now); err == nil && rec.grace != nil && rec.target(want) > 0 {
			t.wakeAt(rec.writes(facts.lowest))
		}
	case stored != nil || !t.seen.NoEtcdYet:
		t.unreadable = append(t.unreadable, name)
		return nil
	default:
		rec, err = firstEncryption(want, t.now, t.backupProviders)
		if t.backupUID != "" {
			labels = map[string]string{backupUIDLabel: string(t.backupUID)}
		}
	}
	if err != nil {
		return err
	}
	r.applySecret(ctx, t, name, corev1.SecretTypeOpaque, rec.content(), labels, nil, false)
	return nil
}

func (t *tenant) uncopied() bool {
	own := meta.FindStatusCondition(t.cp.Status.Conditions, lodiav1alpha1.ConditionCertificatesReady)
	return own != nil && own.Status == metav1.ConditionFalse && t.now.Sub(own.LastTransitionTime.Time) > time.Minute
}

// encryptionStatus is what the reconciler of the encryption keys has said of the Secret as it is stored now.
func (t *tenant) encryptionStatus() (loaded, rewritten bool, waitsFor string) {
	version, said := t.existing[t.secret(lodiav1alpha1.EncryptionConfigSecret)].ResourceVersion, t.cp.Status.Encryption
	if said.WaitsFor != "" {
		waitsFor = "; that waits for " + said.WaitsFor
	}
	return said.Loaded == version, said.Rewritten == version, waitsFor
}

func (t *tenant) encryptionStands() standing {
	name := t.secret(lodiav1alpha1.EncryptionConfigSecret)
	left := readEncryption(t.existing[name])
	at := left.target(t.encryptionProvider())
	if at > 0 && left.grace != nil {
		left.grace = shorter(left.grace, t.encryptionQueue.lowest)
	}
	s := standing{left: left.record, waits: func() rotationStatus { return t.encryptionWaits(left, at) }}
	switch {
	case slices.Contains(t.unreadable, name):
		s.irreplaceable = "Secret " + name + " is lost or cannot be read: put its newest copy back"
	case t.lackedKey != "":
		s.irreplaceable = t.keyLacked()
	}
	s.stalled = func(*lodiav1alpha1.CredentialRotation) (string, string) {
		switch {
		case s.irreplaceable != "":
			return lodiav1alpha1.ReasonWaitingForCertificates, s.irreplaceable
		case t.encryptionQueue.open || at > 0:
			return lodiav1alpha1.ReasonRotationInProgress, t.encryptionTurn(left.record, at)
		case left.file != nil && t.writeErr == nil:
			return "", ""
		}
		return lodiav1alpha1.ReasonWaitingForCertificates, t.certificatesSay()
	}
	return s
}

// encryptionTurn names no object that is over, since one of those does not ask for a change of the provider.
func (t *tenant) encryptionTurn(rec record, at int) string {
	if !t.encryptionQueue.open {
		rec.uids = nil
	}
	message := t.encryptionQueue.turn(rec, "the encryption key")
	if loaded, _, waitsFor := t.encryptionStatus(); at == 0 && loaded && waitsFor != "" {
		message += waitsFor + "; to delete the CredentialRotation under way is safe, and starts this one"
	}
	return message
}

func (t *tenant) keyLacked() string {
	return "Secret " + t.secret(lodiav1alpha1.EncryptionConfigSecret) + " lacks the encryption key " + t.lackedKey + ", which a Secret in etcd needs: put the newest copy that has it back, see " + lostEncryptionKey
}

func (t *tenant) encryptionWaits(left encryptionRecord, at int) rotationStatus {
	name, next := t.secret(lodiav1alpha1.EncryptionConfigSecret), "the new key"
	if t.encryptionProvider() == encryptionkeys.Identity {
		next = "identity"
	}
	status := rotationStatus{ready: metav1.Condition{Status: metav1.ConditionFalse, Reason: lodiav1alpha1.ReasonCompleting}}
	if !left.since.IsZero() {
		status.graceEnd = &metav1.Time{Time: left.graceEnd()}
	}
	_, rewritten, waitsFor := t.encryptionStatus()
	switch {
	case t.lackedKey != "":
		status.ready.Reason, status.ready.Message = lodiav1alpha1.ReasonWaitingForCertificates, t.keyLacked()
	case at < 0 || at > 0 && left.grace == nil:
		status.ready.Reason, status.ready.Message = lodiav1alpha1.ReasonWaitingForCertificates, t.certificatesSay()
	case at > 0 && t.now.Before(left.graceEnd()):
		status.ready.Reason = lodiav1alpha1.ReasonPrepared
		status.ready.Message = "copy Secret " + name + " now; " + next + " writes from " + rfc3339(left.graceEnd()) + " on, and a lower gracePeriodSeconds has it write sooner"
	case at > 0:
		status.ready.Message = "copy Secret " + name + " now; " + next + " writes once every API server has loaded it" + waitsFor
	case !rewritten:
		status.ready.Message = next + " writes, and every Secret that an old one wrote is written again" + waitsFor
	default:
		status.completion = &metav1.Time{Time: t.now.UTC()}
		status.ready.Status, status.ready.Reason = metav1.ConditionTrue, lodiav1alpha1.ReasonCompleted
		status.ready.Message = "every Secret in etcd is written by " + next + "; Secret " + name + " keeps the old ones, for reading, and they open older snapshots until those expire and older Backups until somebody deletes them"
	}
	return status
}

// encryptionNote tells of a change of the provider, too, which no object asks for.
func (t *tenant) encryptionNote() string {
	name := t.secret(lodiav1alpha1.EncryptionConfigSecret)
	left := readEncryption(t.existing[name])
	_, rewritten, waitsFor := t.encryptionStatus()
	_, first := encryptionkeys.Name(left.providers[0])
	switch at := left.target(t.encryptionProvider()); {
	case at > 0 && left.grace == nil:
		// The next run begins it.
	case at > 0:
		until := "every API server has loaded the file"
		if writes := left.writes(t.encryptionQueue.lowest); t.now.Before(writes) {
			until, waitsFor = rfc3339(writes), ""
		}
		_, next := encryptionkeys.Name(left.providers[at])
		return "; Secrets are written into etcd with " + first + " until " + until + ", and then with " + next + ": copy Secret " + name + " now" + waitsFor
	case len(left.providers) > 1 && !rewritten:
		return "; Secrets are written into etcd with " + first + ", and those that another key wrote are written again" + waitsFor
	}
	return ""
}
