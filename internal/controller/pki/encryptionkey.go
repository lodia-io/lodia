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
	// open, own and lowest are the queue's.
	open        bool
	own, lowest *int64
	// loaded says that every API server reads with the stored file.
	loaded bool
	// lacks says that a value needs a key that the file lacks, so that nothing is added or put first: the newest copy is to take its place.
	lacks bool
	// uncopied says that CertificatesReady has been False for longer than the daily copy waits for it (docs/operate/ca-keys.md).
	uncopied bool
}

// step adds what has to write to the end of the file, and later puts it first. It takes nothing out.
func (rec encryptionRecord) step(want lodiav1alpha1.EncryptionProvider, w *wish, f encryptionFacts, now time.Time) (encryptionRecord, error) {
	if f.lacks {
		// Nobody copies the file meanwhile, so a grace begins anew after that, also one of 0.
		rec.since = time.Time{}
		return rec, nil
	}
	at := rec.target(want)
	if w != nil && !f.open && at <= 0 {
		rec.record, rec.after = record{uids: w.uids}, rec.newest()
		at, f.own, f.lowest = rec.target(want), w.grace, w.grace
	}
	grace := rec.counts(f.lowest)
	switch {
	case at >= 0 && f.uncopied && (grace == nil || *grace > 0):
		// Nobody copies the file meanwhile, so the grace begins anew after that. One of 0 waits for no copy.
		rec.since = time.Time{}
	case at < 0:
		added, err := newProvider(want, now, rec.newest())
		if err != nil {
			return encryptionRecord{}, err
		}
		// What an object that waits asks for is not stored, since it counts only while that is there.
		return rec.begun(f.own, now).with(append(slices.Clone(rec.providers), added)...)
	case at > 0 && rec.since.IsZero():
		return rec.begun(rec.grace, now), nil
	case at > 0 && f.loaded && !now.Before(rec.writes(f.lowest)):
		rec.grace = grace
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

// counts is the grace that counts now.
// Less than a day is an object's word for its own key: once that writes, only an object that is there asks for less.
// An identity in front has no name that says whether it was there before, so then the word does not count either.
func (rec encryptionRecord) counts(lowest *int64) *int64 {
	grace := rec.grace
	provider, first := encryptionkeys.Name(rec.providers[0])
	if written := provider == encryptionkeys.Identity || first > rec.after; written && grace != nil && *grace < absentGrace {
		grace = new(absentGrace)
	}
	return shorter(grace, lowest)
}

// writes is when what was added may write, by the grace that counts now.
// A lowered one is stored with the next step, since each write has every API server load the file again.
func (rec encryptionRecord) writes(lowest *int64) time.Time {
	rec.grace = rec.counts(lowest)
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
	rec, q := readEncryption(stored), t.queues[lodiav1alpha1.RotationCredentialEncryptionKey]
	var labels map[string]string
	var err error
	key := t.cp.Status.Encryption.MissingKey
	lacks := rec.file != nil && key != "" && !encryptionkeys.Has(rec.providers, key)
	if lacks {
		t.lost[lodiav1alpha1.RotationCredentialEncryptionKey] = "Secret " + name + " lacks the encryption key " + key + ", which a Secret in etcd needs: put the newest copy that has it back, see " + lostEncryptionKey
	}
	switch {
	case rec.file != nil:
		facts := encryptionFacts{
			open: q.open != "", own: q.own, lowest: q.lowest, loaded: t.cp.Status.Encryption.Loaded == stored.ResourceVersion,
			lacks: lacks, uncopied: t.uncopied(),
		}
		if rec, err = rec.step(want, q.wish, facts, t.now); err == nil && !rec.since.IsZero() && rec.target(want) > 0 {
			t.wakeAt(rec.writes(facts.lowest))
		}
	case stored != nil || !t.seen.NoEtcdYet:
		t.lost[lodiav1alpha1.RotationCredentialEncryptionKey] = "Secret " + name + " is lost or cannot be read: put its newest copy back, since Lodia makes no other in its place, see " + lostEncryptionKey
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
	r.apply(ctx, t, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}, Type: corev1.SecretTypeOpaque, Data: rec.content()})
	return nil
}

// copyWaits is at most what the daily copy waits for CertificatesReady: else a grace could end while no copy was made.
const copyWaits = time.Minute

func (t *tenant) uncopied() bool {
	own := meta.FindStatusCondition(t.cp.Status.Conditions, lodiav1alpha1.ConditionCertificatesReady)
	return own != nil && own.Status == metav1.ConditionFalse && t.now.Sub(own.LastTransitionTime.Time) > copyWaits
}

// encryptionStatus is what the reconciler of the encryption keys has said of the Secret as it is stored now.
func (t *tenant) encryptionStatus() (rewritten bool, waitsFor string) {
	version, said := t.existing[t.secret(lodiav1alpha1.EncryptionConfigSecret)].ResourceVersion, t.cp.Status.Encryption
	if said.WaitsFor != "" {
		waitsFor = "; that waits for " + said.WaitsFor
	}
	return said.Rewritten == version, waitsFor
}

// encryptionRecord has the grace that counts now, which a lowered one does before it is stored (writes), and target.
func (t *tenant) encryptionRecord() (left encryptionRecord, at int) {
	left = readEncryption(t.existing[t.secret(lodiav1alpha1.EncryptionConfigSecret)])
	if at = left.target(t.encryptionProvider()); at > 0 {
		left.grace = left.counts(t.queues[lodiav1alpha1.RotationCredentialEncryptionKey].lowest)
	}
	return left, at
}

func (t *tenant) encryptionStands() (record, bool) {
	left, at := t.encryptionRecord()
	return left.record, at > 0
}

func (r *Part) encryptionWaits(t *tenant) (reason, message string) {
	left, at := t.encryptionRecord()
	name, next := t.secret(lodiav1alpha1.EncryptionConfigSecret), "the new key"
	if t.encryptionProvider() == encryptionkeys.Identity {
		next = "identity"
	}
	rewritten, waitsFor := t.encryptionStatus()
	switch {
	case at < 0 || at > 0 && left.since.IsZero():
		return lodiav1alpha1.ReasonWaitingForCertificates, t.certificatesSay()
	case at > 0 && t.now.Before(left.graceEnd()):
		return lodiav1alpha1.ReasonPrepared, "copy Secret " + name + " now; " + next + " writes from " + rfc3339(left.graceEnd()) + " on, and a lower gracePeriodSeconds has it write sooner"
	case at > 0:
		return lodiav1alpha1.ReasonCompleting, "copy Secret " + name + " now; " + next + " writes once every API server has loaded it" + waitsFor
	case !rewritten:
		return lodiav1alpha1.ReasonCompleting, next + " writes, and every Secret that an old one wrote is written again" + waitsFor
	}
	return lodiav1alpha1.ReasonCompleted, "every Secret in etcd is written by " + next + "; Secret " + name + " keeps the old ones, for reading, and they open older snapshots until those expire and older Backups until somebody deletes them"
}

// encryptionNote tells of a change of the provider, too, which no object asks for.
func (t *tenant) encryptionNote() string {
	name := t.secret(lodiav1alpha1.EncryptionConfigSecret)
	left, at := t.encryptionRecord()
	rewritten, waitsFor := t.encryptionStatus()
	_, first := encryptionkeys.Name(left.providers[0])
	switch {
	case at > 0 && left.since.IsZero():
		// The next run begins it.
	case at > 0:
		until := "every API server has loaded the file"
		if t.now.Before(left.graceEnd()) {
			until, waitsFor = rfc3339(left.graceEnd()), ""
		}
		_, next := encryptionkeys.Name(left.providers[at])
		return "; Secrets are written into etcd with " + first + " until " + until + ", and then with " + next + ": copy Secret " + name + " now" + waitsFor
	case len(left.providers) > 1 && !rewritten:
		return "; Secrets are written into etcd with " + first + ", and those that another key wrote are written again" + waitsFor
	}
	return ""
}
