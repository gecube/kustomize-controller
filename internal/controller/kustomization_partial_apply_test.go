/*
Copyright 2026 The Flux authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"fmt"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/fluxcd/pkg/apis/meta"
	"github.com/fluxcd/pkg/runtime/conditions"
	"github.com/fluxcd/pkg/testserver"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
)

// A revision adds a Namespace, which is applied in the first stage, and a
// ConfigMap that the API server rejects in a later stage. The Namespace must
// be in the inventory, so that the next revision, which removes it, prunes it.
func TestKustomizationReconciler_PartialApplyInventory(t *testing.T) {
	g := NewWithT(t)
	id := "partial-" + randStringRunes(5)
	createdNamespace := id + "-created"
	g.Expect(createNamespace(id)).To(Succeed())

	// Reject the ConfigMap "blocked" in the test namespace.
	failurePolicy := admissionregistrationv1.Fail
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		Name: id,
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: &failurePolicy,
			MatchConstraints: &admissionregistrationv1.MatchResources{
				ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
					Operations: []admissionregistrationv1.OperationType{
						admissionregistrationv1.Create, admissionregistrationv1.Update,
					},
					APIGroups:   []string{""},
					APIVersions: []string{"v1"},
					Resources:   []string{"configmaps"},
				}},
			},
			Validations: []admissionregistrationv1.Validation{{
				Expression: "object.metadata.name != 'blocked'",
			}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		Name: id,
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        id,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
			MatchResources: &admissionregistrationv1.MatchResources{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{corev1.LabelMetadataName: id},
				},
			},
		},
	}
	g.Expect(k8sClient.Create(ctx, policy)).To(Succeed())
	g.Expect(k8sClient.Create(ctx, binding)).To(Succeed())
	t.Cleanup(func() {
		_ = k8sClient.Delete(ctx, binding)
		_ = k8sClient.Delete(ctx, policy)
	})
	g.Eventually(func() error {
		cm := &corev1.ConfigMap{Name: "blocked", Namespace: id}
		return k8sClient.Create(ctx, cm, client.DryRunAll)
	}, timeout, 100*time.Millisecond).Should(HaveOccurred())

	files := func(namespace bool, names ...string) []testserver.File {
		body := ""
		if namespace {
			body += fmt.Sprintf("---\napiVersion: v1\nkind: Namespace\nmetadata:\n  name: %s\n", createdNamespace)
		}
		for _, n := range names {
			body += fmt.Sprintf("---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: %s\n  namespace: %s\ndata:\n  key: %s\n", n, id, n)
		}
		return []testserver.File{{Name: "resources.yaml", Body: body}}
	}
	repoKey := types.NamespacedName{Name: "repo", Namespace: id}
	setRevision := func(revision string, f []testserver.File) {
		artifact, err := testServer.ArtifactFromFiles(f)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(applyGitRepository(repoKey, artifact, revision)).To(Succeed())
	}
	ksKey := types.NamespacedName{Name: "app", Namespace: id}
	getKustomization := func() *kustomizev1.Kustomization {
		obj := &kustomizev1.Kustomization{}
		g.Expect(k8sClient.Get(ctx, ksKey, obj)).To(Succeed())
		return obj
	}
	inInventory := func(obj *kustomizev1.Kustomization, id string) bool {
		if obj.Status.Inventory == nil {
			return false
		}
		for _, e := range obj.Status.Inventory.Entries {
			if e.ID == id {
				return true
			}
		}
		return false
	}
	namespaceID := fmt.Sprintf("_%s__Namespace", createdNamespace)

	setRevision("r1", files(false, "anchor"))
	g.Expect(k8sClient.Create(ctx, &kustomizev1.Kustomization{
		Name: ksKey.Name, Namespace: ksKey.Namespace,
		Spec: kustomizev1.KustomizationSpec{
			Interval: metav1.Duration{Duration: reconciliationInterval},
			Path:     "./",
			SourceRef: kustomizev1.CrossNamespaceSourceReference{
				Name:      repoKey.Name,
				Namespace: repoKey.Namespace,
				Kind:      sourcev1.GitRepositoryKind,
			},
			Prune: true,
		},
	})).To(Succeed())
	g.Eventually(func() bool {
		obj := getKustomization()
		return obj.Status.LastAppliedRevision == "r1" && conditions.IsReady(obj)
	}, timeout, 100*time.Millisecond).Should(BeTrue())

	// r2: the Namespace is created, the ConfigMap "blocked" is rejected.
	setRevision("r2", files(true, "anchor", "blocked"))
	g.Eventually(func() bool {
		obj := getKustomization()
		return obj.Status.LastAttemptedRevision == "r2" &&
			conditions.IsFalse(obj, meta.ReadyCondition) &&
			conditions.GetReason(obj, meta.ReadyCondition) == meta.ReconciliationFailedReason
	}, timeout, 100*time.Millisecond).Should(BeTrue())
	g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: createdNamespace}, &corev1.Namespace{})).To(Succeed())
	g.Expect(inInventory(getKustomization(), namespaceID)).To(BeTrue(),
		"the Namespace created before the failed stage is not in the inventory")

	// r3 removes the Namespace and the rejected ConfigMap.
	setRevision("r3", files(false, "anchor"))
	g.Eventually(func() bool {
		obj := getKustomization()
		return obj.Status.LastAppliedRevision == "r3" && conditions.IsReady(obj)
	}, timeout, 100*time.Millisecond).Should(BeTrue())
	g.Eventually(func() bool {
		ns := &corev1.Namespace{}
		err := k8sClient.Get(ctx, types.NamespacedName{Name: createdNamespace}, ns)
		return apierrors.IsNotFound(err) || ns.DeletionTimestamp != nil
	}, timeout, 100*time.Millisecond).Should(BeTrue(), "the Namespace was not pruned")
	g.Expect(inInventory(getKustomization(), namespaceID)).To(BeFalse())
}
