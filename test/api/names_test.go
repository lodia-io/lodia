// Copyright 2026 The Lodia Authors.
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lodiav1alpha1 "go.lodia.io/lodia/api/v1alpha1"
	"go.lodia.io/lodia/internal/contract"
)

func TestDerivedNamesFitTheLongestControlPlaneName(t *testing.T) {
	needsEnvtest(t)
	longestRevisionHash := strconv.FormatUint(math.MaxUint32, 10)
	for length, fits := range map[int]bool{32: true, 33: false} {
		controlPlane := "1" + strings.Repeat("a", length-1)
		etcd := metav1.ObjectMeta{Name: contract.EtcdName(controlPlane)}
		errs := slices.Concat(
			validation.IsValidLabelValue(druidv1alpha1.GetStatefulSetName(etcd)+"-"+longestRevisionHash),
			validation.IsValidLabelValue(druidv1alpha1.GetCompactionJobName(etcd)),
			validation.IsValidLabelValue(druidv1alpha1.GetDeltaSnapshotLeaseName(etcd)),
			validation.IsValidLabelValue(druidv1alpha1.GetFullSnapshotLeaseName(etcd)),
			validation.IsValidLabelValue(strings.ReplaceAll(druidv1alpha1.GetRoleName(etcd), ":", "-")),
			validation.IsValidLabelValue(strings.ReplaceAll(druidv1alpha1.GetRoleBindingName(etcd), ":", "-")),
		)
		for _, name := range []string{
			lodiav1alpha1.APIServerServiceName(controlPlane), lodiav1alpha1.KonnectivityServiceName(controlPlane),
			druidv1alpha1.GetClientServiceName(etcd), druidv1alpha1.GetPeerServiceName(etcd),
		} {
			service := &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, Name: name},
				Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 443}}},
			}
			if err := k8s.Create(t.Context(), service, client.DryRunAll); err != nil {
				errs = append(errs, err.Error())
			}
		}
		if (len(errs) == 0) != fits {
			t.Errorf("a ControlPlane name of %d characters: fits %t, want %t: %v", length, len(errs) == 0, fits, errs)
		}
	}
}

func TestTheLongestBackupNameLeavesRoomForItsEncryptionSecret(t *testing.T) {
	for length, fits := range map[int]bool{235: true, 236: false} {
		name := lodiav1alpha1.BackupEncryptionConfigSecretName(strings.Repeat("b", length))
		if errs := validation.IsDNS1123Subdomain(name); (len(errs) == 0) != fits {
			t.Errorf("the encryption Secret of a Backup name of %d characters: fits %t, want %t: %v", length, len(errs) == 0, fits, errs)
		}
	}
}

func TestAPreUpgradeBackupNameIsABackupName(t *testing.T) {
	manifest, err := os.ReadFile(filepath.Join("..", "..", "api", "crds", "lodia.io_controlplanes.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	digits := int(*at(t, crdSchema(t, manifest), "status.target.version").MaxLength) - len("v1..")
	minor := "1." + strings.Repeat("9", digits/2)
	uid := types.UID(strings.Repeat("f", 8) + "-ffff-ffff-ffff-" + strings.Repeat("f", 12))
	started := metav1.NewTime(time.Date(2026, 12, 25, 12, 30, 0, 0, time.FixedZone("", 2*60*60)))
	name := lodiav1alpha1.PreUpgradeBackupName(strings.Repeat("a", 32), minor, uid, started)
	if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 || len(name) > 235 {
		t.Errorf("%s, %d characters, is no Backup name: %v", name, len(name), errs)
	}
	if want := strings.Repeat("a", 32) + "-pre-upgrade-v" + minor + "-" + string(uid) + "-20261225103000"; name != want {
		t.Errorf("the name is %s, want %s", name, want)
	}
	if got := lodiav1alpha1.PreUpgradeBackupName("dev", "1.37", "u", started); got != "dev-pre-upgrade-v1.37-u-20261225103000" {
		t.Errorf("the name of the example is %s", got)
	}
}
