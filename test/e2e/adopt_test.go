//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
	"github.com/kubeovn/kube-ovn-operator/pkg/raft"
)

// The source and the desired configuration can differ after preview. Keep
// independent evidence from the live cluster instead of using the importer
// under test to reconstruct the expected result.
type adoptionSource struct {
	namespace, release, storage string
	replicas                    int32
	history                     map[string]string
	workloads                   map[client.ObjectKey]adoptionWorkload
	controllerTemplate          *corev1.PodTemplateSpec
	sharedServices              map[string]centralE2EServiceSnapshot
	voters                      map[string]adoptionVoter
}

type adoptionWorkload struct {
	uid        types.UID
	generation int64
	selector   *metav1.LabelSelector
	daemon     bool
}

type adoptionVoter struct {
	nbCID, nbSID, sbCID, sbSID string
	storagePath                string
}

type adoptionPlan struct {
	InstallationUID               types.UID
	ReleaseName, ReleaseNamespace string
	SourceVersion, TargetVersion  string
	SourceHash, ConfigHash        string
	HelmRevision                  int64
	Bindings                      []struct {
		Member, Node, StoragePath string
		NBCID                     string `json:"northboundCID"`
		NBSID                     string `json:"northboundSID"`
		SBCID                     string `json:"southboundCID"`
		SBSID                     string `json:"southboundSID"`
	}
}

var _ = ginkgo.Describe("Existing Helm adoption", ginkgo.Label("adopt"), ginkgo.Ordered, ginkgo.Serial, func() {
	registerAdoption(false)
})

var _ = ginkgo.Describe("Helm adoption with a revised target", ginkgo.Label("adopt-edit"), ginkgo.Ordered, ginkgo.Serial, func() {
	registerAdoption(true)
})

func registerAdoption(edit bool) {
	var source *adoptionSource
	var request *operatorv1.KubeOVNInstallation
	var original, target adoptionPlan
	var verifyCNP func(context.Context)
	var slots []centralE2ESlot
	var historyRevision int64
	var originalPlanHash string
	var targetWorker int32
	var cnpMode string

	ginkgo.BeforeAll(func(ctx ginkgo.SpecContext) {
		request = requestedInstallation()
		source = readAdoptionSource(ctx, request)
		cnpMode = strings.TrimSpace(os.Getenv("E2E_CNP_MODE"))
		// The optional test policy and both traffic probes live for the whole transfer.
		verifyCNP = checkAdoptionCNP(ctx, cnpMode)
	})
	ginkgo.It("imports Helm settings and holds the source untouched while paused", func(ctx ginkgo.SpecContext) {
		gomega.Expect(f.Client.Create(ctx, request)).To(gomega.Succeed())
		current := waitForAdoptionPreview(ctx, request.UID, request.Generation)
		original = readAdoptionPlan(ctx, current, source)
		originalPlanHash = adoptionPublicPlanHash(ctx)
		frameworkAssertNoOperatorStateConfigMapsCluster(ctx)
		target = original
		gomega.Expect(current.Spec.Config.Controller).NotTo(gomega.BeNil())
		gomega.Expect(current.Spec.Config.Controller.WorkerNum).NotTo(gomega.BeNil())
		targetWorker = *current.Spec.Config.Controller.WorkerNum
		gomega.Expect(current.Status.Adoption.ConfigImport.ConfigHash).To(gomega.HaveValue(gomega.Equal(original.ConfigHash)))
		gomega.Expect(current.Spec.Config.Namespace).To(gomega.HaveValue(gomega.Equal(source.namespace)))
		gomega.Expect(current.Spec.Config.Central).NotTo(gomega.BeNil())
		gomega.Expect(current.Spec.Config.Central.Replicas).To(gomega.HaveValue(gomega.Equal(source.replicas)))
		source.verify(ctx, nil)
		ginkgo.By("restarting the Operator while takeover remains paused")
		restartOperator(ctx)
		after := waitForAdoptionPreview(ctx, request.UID, current.Generation)
		gomega.Expect(after.UID).To(gomega.Equal(current.UID))
		gomega.Expect(adoptionPublicPlanHash(ctx)).To(gomega.Equal(originalPlanHash), "the committed preview hash must survive an Operator restart")
		gomega.Expect(readAdoptionPlan(ctx, after, source)).To(gomega.Equal(original))
		frameworkAssertNoOperatorStateConfigMapsCluster(ctx)
		source.verify(ctx, nil)
	})
	if edit {
		ginkgo.It("recomputes the target preview without replacing Helm import evidence", func(ctx ginkgo.SpecContext) {
			current := installation(ctx)
			gomega.Expect(current.Spec.Config.Controller).NotTo(gomega.BeNil())
			gomega.Expect(current.Spec.Config.Controller.WorkerNum).NotTo(gomega.BeNil())
			targetWorker = *current.Spec.Config.Controller.WorkerNum + 1
			// Delay the new client so the next step can observe a real Central
			// reduction before the Controller's rolling update completes.
			patched := patchInstallation(ctx, fmt.Sprintf(`{"spec":{"config":{"controller":{"workerNum":%d,"readinessProbe":{"initialDelaySeconds":60}}}}}`, targetWorker))
			gomega.Expect(patched.Generation).To(gomega.BeNumerically(">", current.Generation))
			updated := waitForAdoptionPreview(ctx, request.UID, patched.Generation)
			target = readAdoptionPlan(ctx, updated, source)
			updatedPlanHash := adoptionPublicPlanHash(ctx)
			gomega.Expect(updatedPlanHash).NotTo(gomega.BeEmpty())
			gomega.Expect(updatedPlanHash).NotTo(gomega.Equal(originalPlanHash), "a revised target must refresh the public preview hash")
			gomega.Expect(updated.Status.Adoption.ConfigImport.ConfigHash).To(gomega.HaveValue(gomega.Equal(original.ConfigHash)))
			gomega.Expect(target.SourceHash).To(gomega.Equal(original.SourceHash))
			gomega.Expect(target.ConfigHash).NotTo(gomega.Equal(original.ConfigHash))
			gomega.Expect(target.Bindings).To(gomega.Equal(original.Bindings))
			frameworkAssertNoOperatorStateConfigMapsCluster(ctx)
			source.verify(ctx, nil)
		})
	}
	ginkgo.It("converts one voter at a time and resumes a paused transfer", func(ctx ginkgo.SpecContext) {
		patchInstallation(ctx, `{"spec":{"upgrade":{"paused":false}}}`)
		source.observeMigration(ctx, request.UID, cnpMode != "", edit)
	})
	ginkgo.It("commits ownership in place and preserves Helm history and both databases", func(ctx ginkgo.SpecContext) {
		// Adoption is committed before the matching request is cleared.
		// The old generation can already be Available between those writes.
		disabled := operatorv1.AdoptionModeDisabled
		var final *operatorv1.KubeOVNInstallation
		gomega.Eventually(func(g gomega.Gomega) {
			final = &operatorv1.KubeOVNInstallation{}
			g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: request.Name}, final)).To(gomega.Succeed())
			g.Expect(final.UID).To(gomega.Equal(request.UID))
			g.Expect(final.Spec.Adoption).To(gomega.Equal(&operatorv1.AdoptionSpec{Mode: &disabled}))
			ready, issue := frameworkInstallationReady(final)
			g.Expect(ready).To(gomega.BeTrue(), "waiting for the reset request: %s", issue)
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
		gomega.Expect(final.Status.Adoption.Phase).To(gomega.HaveValue(gomega.Equal(operatorv1.AdoptionPhaseAdopted)))
		gomega.Expect(final.Spec.Config.Controller.WorkerNum).To(gomega.HaveValue(gomega.Equal(targetWorker)))
		gomega.Expect(final.Status.CurrentVersion).To(gomega.HaveValue(gomega.Equal(target.TargetVersion)))
		gomega.Expect(final.Status.Adoption.LastCheckpoint).To(gomega.HaveValue(gomega.Equal(operatorv1.AdoptionCheckpointCommitted)))
		gomega.Expect(final.Status.Adoption.ConfigImport.ConfigHash).To(gomega.HaveValue(gomega.Equal(original.ConfigHash)))
		gomega.Expect(final.Status.AppliedRevision).NotTo(gomega.BeNil())
		historyRevision = *final.Status.AppliedRevision
		var committedPlan adoptionPlan
		gomega.Eventually(func(g gomega.Gomega) {
			view, fetchErr := frameworkFetchAdoptionStatus(ctx)
			g.Expect(fetchErr).NotTo(gomega.HaveOccurred())
			g.Expect(view.Plan).To(gomega.BeNil(), "the committed preview must not remain duplicated at status.reconciliation.adoption.plan")
			g.Expect(view.LastPlan).NotTo(gomega.BeNil(), "the committed preview must be retained at status.reconciliation.lastAdoption.plan")
			var decodeErr error
			committedPlan, decodeErr = adoptionDecodePlan(view.LastPlan)
			g.Expect(decodeErr).NotTo(gomega.HaveOccurred())
			g.Expect(committedPlan.InstallationUID).To(gomega.Equal(request.UID))
			g.Expect(committedPlan.ReleaseName).To(gomega.Equal(source.release))
			g.Expect(committedPlan.ReleaseNamespace).To(gomega.Equal(source.storage))
			g.Expect(committedPlan.TargetVersion).To(gomega.Equal(target.TargetVersion))
			g.Expect(committedPlan.ConfigHash).To(gomega.Equal(target.ConfigHash))
			g.Expect(committedPlan.Bindings).To(gomega.HaveLen(int(source.replicas)))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
		frameworkAssertNoOperatorStateConfigMapsCluster(ctx)
		source.verify(ctx, final)
		slots = centralE2ELoadSlots(ctx, source.namespace, int(source.replicas))
		db, err := raft.New(f.Config, f.Client)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		observations := centralE2EObserveReadyDatabases(ctx, db, slots)
		centralE2EValidateState(ctx, final, slots, observations, 1)
		centralE2EExpectMemberEndpoints(ctx, source.namespace, slots)
		for i, slot := range slots {
			node := slot.Pod.Spec.NodeName
			gomega.Expect(node).To(gomega.Equal(target.Bindings[i].Node))
			o := observations[i]
			gomega.Expect(adoptionVoter{o.NB.CID, o.NB.SID, o.SB.CID, o.SB.SID, o.StoragePath}).To(gomega.Equal(source.voters[node]), "unexpected database identity on %s", node)
		}
		verifyCNP(ctx)
	})
	ginkgo.It("keeps the committed topology after restart without importing Helm again", func(ctx ginkgo.SpecContext) {
		restartOperator(ctx)
		current := waitReady(ctx)
		gomega.Expect(current.UID).To(gomega.Equal(request.UID))
		gomega.Expect(current.Status.AppliedRevision).To(gomega.HaveValue(gomega.Equal(historyRevision)))
		gomega.Expect(current.Status.Adoption.Phase).To(gomega.HaveValue(gomega.Equal(operatorv1.AdoptionPhaseAdopted)))
		gomega.Expect(current.Spec.Config.Controller.WorkerNum).To(gomega.HaveValue(gomega.Equal(targetWorker)))
		var committedPlan adoptionPlan
		gomega.Eventually(func(g gomega.Gomega) {
			view, fetchErr := frameworkFetchAdoptionStatus(ctx)
			g.Expect(fetchErr).NotTo(gomega.HaveOccurred())
			g.Expect(view.Plan).To(gomega.BeNil())
			g.Expect(view.LastPlan).NotTo(gomega.BeNil(), "the committed preview must survive an Operator restart")
			var decodeErr error
			committedPlan, decodeErr = adoptionDecodePlan(view.LastPlan)
			g.Expect(decodeErr).NotTo(gomega.HaveOccurred())
			g.Expect(committedPlan.InstallationUID).To(gomega.Equal(request.UID))
			g.Expect(committedPlan.TargetVersion).To(gomega.Equal(target.TargetVersion))
			g.Expect(committedPlan.ConfigHash).To(gomega.Equal(target.ConfigHash))
		}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
		frameworkAssertNoOperatorStateConfigMapsCluster(ctx)
		source.verify(ctx, current)
		after := centralE2ELoadSlots(ctx, source.namespace, len(slots))
		for i, slot := range slots {
			gomega.Expect(after[i].Deployment.UID).To(gomega.Equal(slot.Deployment.UID))
			gomega.Expect(after[i].Member.UID).To(gomega.Equal(slot.Member.UID))
			gomega.Expect(after[i].Pod.UID).To(gomega.Equal(slot.Pod.UID))
			gomega.Expect(after[i].Service.UID).To(gomega.Equal(slot.Service.UID))
		}
	})
}

func readAdoptionSource(ctx context.Context, request *operatorv1.KubeOVNInstallation) *adoptionSource {
	ginkgo.GinkgoHelper()
	gomega.Expect(request.Name).To(gomega.Equal(operatorv1.InstallationName))
	gomega.Expect(request.Spec.Config).To(gomega.BeNil())
	gomega.Expect(request.Spec.Upgrade).NotTo(gomega.BeNil())
	gomega.Expect(request.Spec.Upgrade.Paused).To(gomega.HaveValue(gomega.BeTrue()))
	a := request.Spec.Adoption
	gomega.Expect(a).NotTo(gomega.BeNil())
	gomega.Expect(a.Mode).To(gomega.HaveValue(gomega.Equal(operatorv1.AdoptionModeAdopt)))
	gomega.Expect(a.ReleaseName).To(gomega.HaveValue(gomega.Not(gomega.BeEmpty())))
	gomega.Expect(a.ReleaseNamespace).To(gomega.HaveValue(gomega.Not(gomega.BeEmpty())))
	err := f.Client.Get(ctx, client.ObjectKey{Name: request.Name}, &operatorv1.KubeOVNInstallation{})
	gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "adopt requires no Installation, got %v", err)
	s := &adoptionSource{release: *a.ReleaseName, storage: *a.ReleaseNamespace, workloads: map[client.ObjectKey]adoptionWorkload{}, voters: map[string]adoptionVoter{}}
	s.history = s.readHistory(ctx)
	gomega.Expect(s.history).NotTo(gomega.BeEmpty(), "expected Helm history for %s/%s", s.storage, s.release)
	deployments := &appsv1.DeploymentList{}
	gomega.Expect(f.Client.List(ctx, deployments)).To(gomega.Succeed())
	for i := range deployments.Items {
		d := &deployments.Items[i]
		if !s.fromRelease(d) {
			continue
		}
		if d.Name == "ovn-central" {
			gomega.Expect(s.namespace).To(gomega.BeEmpty(), "ambiguous shared Deployment")
			s.namespace = d.Namespace
			gomega.Expect(d.Spec.Replicas).To(gomega.HaveValue(gomega.BeElementOf(int32(1), int32(3))))
			s.replicas = *d.Spec.Replicas
			gomega.Expect(d.Status.ReadyReplicas).To(gomega.Equal(s.replicas))
			pods, err := activeDeploymentPods(ctx, d)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(pods).To(gomega.HaveLen(int(s.replicas)))
			db, err := raft.New(f.Config, f.Client)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			for j := range pods {
				pod := &pods[j]
				obs, err := db.Observe(ctx, pod, "")
				gomega.Expect(err).NotTo(gomega.HaveOccurred())
				gomega.Expect(obs.Ready).To(gomega.BeTrue())
				gomega.Expect(obs.StoragePath).NotTo(gomega.BeEmpty())
				s.voters[pod.Spec.NodeName] = adoptionVoter{obs.NB.CID, obs.NB.SID, obs.SB.CID, obs.SB.SID, obs.StoragePath}
			}
			gomega.Expect(s.voters).To(gomega.HaveLen(int(s.replicas)))
		}
		if d.Name == "kube-ovn-controller" {
			s.controllerTemplate = d.Spec.Template.DeepCopy()
		}
		if d.Name == "ovn-central" || d.Name == "kube-ovn-controller" || d.Name == "kube-ovn-monitor" {
			s.workloads[client.ObjectKeyFromObject(d)] = adoptionWorkload{d.UID, d.Generation, d.Spec.Selector, false}
		}
	}
	gomega.Expect(s.namespace).NotTo(gomega.BeEmpty(), "expected a Helm-owned shared ovn-central Deployment")
	gomega.Expect(s.workloads).To(gomega.HaveKey(client.ObjectKey{Namespace: s.namespace, Name: "kube-ovn-controller"}))
	sets := &appsv1.DaemonSetList{}
	gomega.Expect(f.Client.List(ctx, sets, client.InNamespace(s.namespace))).To(gomega.Succeed())
	for i := range sets.Items {
		ds := &sets.Items[i]
		if s.fromRelease(ds) && (ds.Name == "ovs-ovn" || ds.Name == "kube-ovn-cni" || ds.Name == "kube-ovn-pinger") {
			s.workloads[client.ObjectKeyFromObject(ds)] = adoptionWorkload{ds.UID, ds.Generation, ds.Spec.Selector, true}
		}
	}
	s.sharedServices = centralE2ELoadServices(ctx, s.namespace, centralE2ESharedServices)
	return s
}

func (s *adoptionSource) fromRelease(obj client.Object) bool {
	annotations := obj.GetAnnotations()
	return annotations["meta.helm.sh/release-name"] == s.release && annotations["meta.helm.sh/release-namespace"] == s.storage
}

func (s *adoptionSource) readHistory(ctx context.Context) map[string]string {
	ginkgo.GinkgoHelper()
	out := map[string]string{}
	for _, kind := range []string{"SecretList", "ConfigMapList"} {
		list := &metav1.PartialObjectMetadataList{}
		list.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind(kind))
		gomega.Expect(f.Client.List(ctx, list, client.InNamespace(s.storage), client.MatchingLabels{"owner": "helm", "name": s.release})).To(gomega.Succeed())
		for _, item := range list.Items {
			out[kind+"/"+item.Name] = string(item.UID) + "/" + item.ResourceVersion
		}
	}
	return out
}

func (s *adoptionSource) verify(ctx context.Context, owner *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	gomega.Expect(s.readHistory(ctx)).To(gomega.Equal(s.history), "Helm history changed")
	for key, old := range s.workloads {
		var obj client.Object
		var selector *metav1.LabelSelector
		if old.daemon {
			ds := &appsv1.DaemonSet{}
			gomega.Expect(f.Client.Get(ctx, key, ds)).To(gomega.Succeed())
			obj, selector = ds, ds.Spec.Selector
		} else {
			d := &appsv1.Deployment{}
			err := f.Client.Get(ctx, key, d)
			if key.Name == "ovn-central" && owner != nil {
				gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "shared Deployment should be retired, got %v", err)
				continue
			}
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			obj, selector = d, d.Spec.Selector
		}
		gomega.Expect(obj.GetUID()).To(gomega.Equal(old.uid), "%s was recreated", key)
		gomega.Expect(selector).To(gomega.Equal(old.selector))
		if owner == nil {
			gomega.Expect(s.fromRelease(obj)).To(gomega.BeTrue())
			gomega.Expect(obj.GetGeneration()).To(gomega.Equal(old.generation))
			gomega.Expect(metav1.GetControllerOf(obj)).To(gomega.BeNil())
		} else {
			gomega.Expect(metav1.IsControlledBy(obj, owner)).To(gomega.BeTrue(), "%s has not transferred ownership", key)
			for _, anno := range []string{"meta.helm.sh/release-name", "meta.helm.sh/release-namespace"} {
				gomega.Expect(obj.GetAnnotations()).NotTo(gomega.HaveKey(anno))
			}
		}
	}
	services := centralE2ELoadServices(ctx, s.namespace, centralE2ESharedServices)
	for name, old := range s.sharedServices {
		live := services[name]
		gomega.Expect(live.UID).To(gomega.Equal(old.UID))
		gomega.Expect(live.ClusterIPs).To(gomega.Equal(old.ClusterIPs))
	}
	if owner == nil {
		members := &operatorv1.OVNCentralMemberList{}
		gomega.Expect(f.Client.List(ctx, members)).To(gomega.Succeed())
		gomega.Expect(members.Items).To(gomega.BeEmpty())
		for i := range int(s.replicas) {
			_, err := centralE2EFetchDeployment(ctx, s.namespace, centralE2EDeploymentName(i))
			gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "unexpected dedicated Central before takeover: %v", err)
		}
	}
}

func waitForAdoptionPreview(ctx context.Context, uid types.UID, generation int64) *operatorv1.KubeOVNInstallation {
	ginkgo.GinkgoHelper()
	var current *operatorv1.KubeOVNInstallation
	gomega.Eventually(func(g gomega.Gomega) {
		current = &operatorv1.KubeOVNInstallation{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
		g.Expect(current.UID).To(gomega.Equal(uid))
		g.Expect(current.Generation).To(gomega.BeNumerically(">=", generation))
		g.Expect(current.Status.ObservedGeneration).To(gomega.HaveValue(gomega.Equal(current.Generation)))
		a := current.Status.Adoption
		g.Expect(a).NotTo(gomega.BeNil())
		if frameworkStringPointer(a.Reason) == "UnsupportedReleaseProfile" {
			gomega.StopTrying("UnsupportedReleaseProfile: " + frameworkStringPointer(a.Message)).Now()
		}
		g.Expect(a.Phase).To(gomega.HaveValue(gomega.Equal(operatorv1.AdoptionPhasePaused)), "adoption status: %+v", a)
		g.Expect(a.Reason).To(gomega.HaveValue(gomega.Equal("UpgradePaused")))
		g.Expect(a.ConfigImport).NotTo(gomega.BeNil())
		g.Expect(a.ConfigImport.Phase).To(gomega.Equal(operatorv1.AdoptionConfigImportPhaseSucceeded))
		g.Expect(current.Spec.Config).NotTo(gomega.BeNil())
		view, fetchErr := frameworkFetchAdoptionStatus(ctx)
		g.Expect(fetchErr).NotTo(gomega.HaveOccurred())
		g.Expect(view.PlanHash).NotTo(gomega.BeEmpty(), "a supported preview must publish status.adoption.planHash")
		g.Expect(view.Plan).NotTo(gomega.BeNil(), "a supported preview must store its sanitized plan at status.reconciliation.adoption.plan")
	}).WithContext(ctx).WithTimeout(timeout).WithPolling(poll).Should(gomega.Succeed())
	return current
}

func readAdoptionPlan(ctx context.Context, current *operatorv1.KubeOVNInstallation, source *adoptionSource) adoptionPlan {
	ginkgo.GinkgoHelper()
	a := current.Status.Adoption
	view, err := frameworkFetchAdoptionStatus(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(view.PlanHash).NotTo(gomega.BeEmpty(), "a supported preview must publish status.adoption.planHash")
	gomega.Expect(view.Plan).NotTo(gomega.BeNil(), "a supported preview must store its sanitized plan at status.reconciliation.adoption.plan")
	plan, err := adoptionDecodePlan(view.Plan)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(plan.InstallationUID).To(gomega.Equal(current.UID))
	gomega.Expect(plan.ReleaseName).To(gomega.Equal(source.release))
	gomega.Expect(plan.ReleaseNamespace).To(gomega.Equal(source.storage))
	gomega.Expect(plan.SourceVersion).NotTo(gomega.BeEmpty())
	gomega.Expect(plan.TargetVersion).NotTo(gomega.BeEmpty())
	gomega.Expect(plan.SourceHash).NotTo(gomega.BeEmpty())
	gomega.Expect(plan.ConfigHash).NotTo(gomega.BeEmpty())
	gomega.Expect(a.ConfigImport.SourceHash).To(gomega.HaveValue(gomega.Equal(plan.SourceHash)))
	gomega.Expect(a.ConfigImport.HelmRevision).To(gomega.HaveValue(gomega.Equal(plan.HelmRevision)))
	gomega.Expect(plan.Bindings).To(gomega.HaveLen(int(source.replicas)))
	for i, b := range plan.Bindings {
		gomega.Expect(b.Member).To(gomega.Equal(centralE2ESlotName(i)))
		voter, ok := source.voters[b.Node]
		gomega.Expect(ok).To(gomega.BeTrue(), "unknown source Node %s", b.Node)
		gomega.Expect(adoptionVoter{b.NBCID, b.NBSID, b.SBCID, b.SBSID, path.Clean(b.StoragePath)}).To(gomega.Equal(voter))
	}
	return plan
}

func adoptionDecodePlan(raw map[string]any) (adoptionPlan, error) {
	encoded, err := json.Marshal(raw)
	if err != nil {
		return adoptionPlan{}, err
	}
	var plan adoptionPlan
	if err := json.Unmarshal(encoded, &plan); err != nil {
		return adoptionPlan{}, err
	}
	return plan, nil
}

func adoptionPublicPlanHash(ctx context.Context) string {
	ginkgo.GinkgoHelper()
	view, err := frameworkFetchAdoptionStatus(ctx)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	return view.PlanHash
}

func (s *adoptionSource) observeMigration(ctx context.Context, uid types.UID, checkPolicy, requireOverlap bool) {
	ginkgo.GinkgoHelper()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	previous := s.replicas
	controllerKey := client.ObjectKey{Namespace: s.namespace, Name: "kube-ovn-controller"}
	original := s.workloads[controllerKey]
	var pauseRequested, restarted, concurrent bool
	var lastPhase operatorv1.AdoptionPhase
	for {
		current := installation(ctx)
		gomega.Expect(current.UID).To(gomega.Equal(uid))
		a := current.Status.Adoption
		gomega.Expect(a).NotTo(gomega.BeNil())
		gomega.Expect(a.Phase).NotTo(gomega.BeNil())
		lastPhase = *a.Phase
		switch lastPhase {
		case operatorv1.AdoptionPhaseFailed, operatorv1.AdoptionPhaseImportFailed, operatorv1.AdoptionPhaseRecoveryRequired:
			ginkgo.Fail(fmt.Sprintf("unexpected adoption phase %s, reason %s: %s", lastPhase, frameworkStringPointer(a.Reason), frameworkStringPointer(a.Message)))
		}
		// All replica counts in an observation must come from a single API snapshot.
		var list appsv1.DeploymentList
		gomega.Expect(f.Client.List(ctx, &list, client.InNamespace(s.namespace))).To(gomega.Succeed())
		var shared, dedicated int32
		var controller *appsv1.Deployment
		for i := range list.Items {
			d := &list.Items[i]
			switch d.Name {
			case "ovn-central":
				gomega.Expect(d.UID).To(gomega.Equal(s.workloads[client.ObjectKeyFromObject(d)].uid))
				shared = *d.Spec.Replicas
			case "ovn-central1", "ovn-central2", "ovn-central3":
				gomega.Expect(*d.Spec.Replicas).To(gomega.BeElementOf(int32(0), int32(1)))
				dedicated += *d.Spec.Replicas
			case "kube-ovn-controller":
				controller = d
			}
		}
		gomega.Expect(controller).NotTo(gomega.BeNil())
		gomega.Expect(controller.UID).To(gomega.Equal(original.uid))
		gomega.Expect(shared).To(gomega.BeNumerically("<=", previous), "migration must not re-expand the shared Deployment")
		gomega.Expect(shared+dedicated).To(gomega.BeElementOf(s.replicas, s.replicas-1), "only one Central slot may be vacated")
		// Transferring Helm annotations can increment Deployment generation
		// without starting a rollout. Only a Pod template change starts one.
		if !apiequality.Semantic.DeepEqual(&controller.Spec.Template, s.controllerTemplate) {
			gomega.Expect(controller.Generation).To(gomega.BeNumerically(">", original.generation))
			if checkPolicy {
				crd := &apiextensionsv1.CustomResourceDefinition{}
				gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Name: cnpCRDName}, crd)).To(gomega.Succeed())
				cnpExpectTargetVersions(crd)
				_, err := listClusterNetworkPolicies(ctx, f.Client, cnpVersionBeta1)
				gomega.Expect(err).NotTo(gomega.HaveOccurred(), "the v1beta1 ClusterNetworkPolicy API must accept LIST when Controller rollout begins")
				checkPolicy = false
			}
			status := controller.Status
			// Old Pods can still count as Available. Only a completed rollout means
			// that all target clients have reached the new template.
			complete := status.ObservedGeneration >= controller.Generation && status.UpdatedReplicas == *controller.Spec.Replicas && status.Replicas == status.UpdatedReplicas && status.AvailableReplicas == status.UpdatedReplicas
			if shared < previous && !complete {
				concurrent = true
			}
		}
		previous = shared
		if lastPhase == operatorv1.AdoptionPhaseAdopted {
			break
		}
		if shared < s.replicas && !restarted && !pauseRequested {
			ginkgo.By("requesting a pause after the shared Deployment scales down")
			patchInstallation(ctx, `{"spec":{"upgrade":{"paused":true}}}`)
			pauseRequested = true
		} else if pauseRequested && lastPhase == operatorv1.AdoptionPhasePaused {
			ginkgo.By("restarting the Operator at the recorded checkpoint")
			restartOperator(ctx)
			paused := installation(ctx)
			gomega.Expect(paused.UID).To(gomega.Equal(uid))
			gomega.Expect(paused.Status.Adoption.Phase).To(gomega.HaveValue(gomega.Equal(operatorv1.AdoptionPhasePaused)))
			gomega.Expect(paused.Status.Adoption.CompletedMembers).To(gomega.ContainElements(a.CompletedMembers))
			patchInstallation(ctx, `{"spec":{"upgrade":{"paused":false}}}`)
			restarted = true
			pauseRequested = false
		}
		select {
		case <-ctx.Done():
			ginkgo.Fail(fmt.Sprintf("adoption timed out, phase=%s shared=%d dedicated=%d", lastPhase, shared, dedicated))
		case <-tick.C:
		}
	}
	gomega.Expect(restarted).To(gomega.BeTrue(), "no persisted transfer checkpoint observed")
	if requireOverlap {
		gomega.Expect(concurrent).To(gomega.BeTrue(), "did not observe Central scale-down during client rollout")
	}
	gomega.Expect(checkPolicy).To(gomega.BeFalse(), "did not observe the target API during Controller rollout")
}
