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
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/fluxcd/pkg/runtime/conditions"
	"github.com/fluxcd/pkg/testserver"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
)

// The scenarios below start a reconcile right after the previous reconcile
// of the same Kustomization patched status.inventory: the event that
// triggers it arrives while the previous one runs. They run several times
// because the window is the delay of the informer cache.
const inventoryCacheRuns = 10

func inventoryCacheManifests(names ...string) []testserver.File {
	var b strings.Builder
	for _, n := range names {
		fmt.Fprintf(&b, "---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: %s\ndata:\n  key: %s\n", n, n)
	}
	return []testserver.File{{Name: "configmaps.yaml", Body: b.String()}}
}

// inventoryCacheSetup creates a Kustomization that has applied revision r0
// with ConfigMap "a".
func inventoryCacheSetup(g *WithT) (string, types.NamespacedName, types.NamespacedName) {
	id := "inv-cache-" + randStringRunes(5)
	g.Expect(createNamespace(id)).To(Succeed())

	repoKey := types.NamespacedName{Name: "repo", Namespace: id}
	artifact, err := testServer.ArtifactFromFiles(inventoryCacheManifests("a"))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(applyGitRepository(repoKey, artifact, "r0")).To(Succeed())

	ksKey := types.NamespacedName{Name: "app", Namespace: id}
	ks := &kustomizev1.Kustomization{
		Name: ksKey.Name, Namespace: ksKey.Namespace,
		Spec: kustomizev1.KustomizationSpec{
			Interval: metav1.Duration{Duration: reconciliationInterval},
			Path:     "./",
			SourceRef: kustomizev1.CrossNamespaceSourceReference{
				Name:      repoKey.Name,
				Namespace: repoKey.Namespace,
				Kind:      sourcev1.GitRepositoryKind,
			},
			TargetNamespace: id,
			Prune:           true,
		},
	}
	g.Expect(k8sClient.Create(ctx, ks)).To(Succeed())
	g.Eventually(func() bool {
		var obj kustomizev1.Kustomization
		_ = k8sClient.Get(ctx, ksKey, &obj)
		return obj.Status.LastAppliedRevision == "r0" && conditions.IsReady(&obj)
	}, timeout, 50*time.Millisecond).Should(BeTrue())
	return id, repoKey, ksKey
}

func inventoryCacheSetRevision(g *WithT, repoKey types.NamespacedName, revision string, names ...string) {
	artifact, err := testServer.ArtifactFromFiles(inventoryCacheManifests(names...))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(applyGitRepository(repoKey, artifact, revision)).To(Succeed())
}

func inventoryCacheWaitAttempted(g *WithT, ksKey types.NamespacedName, revision string) {
	g.Eventually(func() string {
		var obj kustomizev1.Kustomization
		_ = k8sClient.Get(ctx, ksKey, &obj)
		return obj.Status.LastAttemptedRevision
	}, timeout, time.Millisecond).Should(Equal(revision))
}

func configMapExists(g *WithT, namespace, name string) bool {
	var cm corev1.ConfigMap
	err := k8sClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &cm)
	if apierrors.IsNotFound(err) {
		return false
	}
	g.Expect(err).NotTo(HaveOccurred())
	return cm.DeletionTimestamp == nil
}

// Revision r1 adds ConfigMap x. Revision r2, which arrives while r1 is
// being reconciled, replaces x with y. x must be pruned.
func TestKustomizationReconciler_InventoryAfterQuickRevisions(t *testing.T) {
	for i := range inventoryCacheRuns {
		g := NewWithT(t)
		id, repoKey, ksKey := inventoryCacheSetup(g)

		inventoryCacheSetRevision(g, repoKey, "r1", "a", "x")
		inventoryCacheWaitAttempted(g, ksKey, "r1")
		inventoryCacheSetRevision(g, repoKey, "r2", "a", "y")

		g.Eventually(func() bool {
			var obj kustomizev1.Kustomization
			_ = k8sClient.Get(ctx, ksKey, &obj)
			return obj.Status.LastAppliedRevision == "r2" && conditions.IsReady(&obj)
		}, timeout, 50*time.Millisecond).Should(BeTrue())

		g.Eventually(func() bool {
			return configMapExists(g, id, "x")
		}, 5*time.Second, 100*time.Millisecond).Should(BeFalse(),
			"run %d: ConfigMap x was removed from the source but not pruned", i)
	}
}

// The Kustomization is deleted while it reconciles revision r1, which adds
// ConfigMap x. The finalizer must delete x.
func TestKustomizationReconciler_InventoryAfterDeleteDuringReconcile(t *testing.T) {
	for i := range inventoryCacheRuns {
		g := NewWithT(t)
		id, repoKey, ksKey := inventoryCacheSetup(g)

		inventoryCacheSetRevision(g, repoKey, "r1", "a", "x")
		inventoryCacheWaitAttempted(g, ksKey, "r1")
		g.Expect(k8sClient.Delete(ctx, &kustomizev1.Kustomization{
			Name: ksKey.Name, Namespace: ksKey.Namespace,
		})).To(Succeed())

		g.Eventually(func() bool {
			err := k8sClient.Get(ctx, ksKey, &kustomizev1.Kustomization{})
			return apierrors.IsNotFound(err)
		}, timeout, 50*time.Millisecond).Should(BeTrue())

		g.Eventually(func() bool {
			return configMapExists(g, id, "x")
		}, 5*time.Second, 100*time.Millisecond).Should(BeFalse(),
			"run %d: ConfigMap x was not deleted with its Kustomization", i)
	}
}
