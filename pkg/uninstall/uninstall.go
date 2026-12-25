// Package uninstall performs the ordered, restartable cleanup authorized by an
// Installation deletion. It only removes UID- and ownership-verified disposable
// inventory; retained objects, tenant resources and host data are untouched.
package uninstall

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	stageController = iota
	stageDependents
	stageCentral
	stageCNI
	stageOVS
	stageOther
	stageServices
	stagePermissionsBindings
	stagePermissions
	stageMembers
	stageCount
)

type cleanupStage struct {
	index         int
	entries       []model.Entry
	waitWorkloads bool
	checkCentral  bool
}

// Reconcile advances authorized uninstall cleanup by one or more verified
// dependency stages. It returns Done only after every disposable inventory
// object and its Pods are absent and Central database processes are verified
// idle. The caller removes the Installation finalizer after Done.
func Reconcile(ctx context.Context, p *model.Pass) (model.Result, error) {
	if err := validatePass(p); err != nil {
		return blocked("UninstallInvalidContext", err), err
	}
	if p.Installation == nil || p.Installation.GetDeletionTimestamp() == nil {
		return model.Result{Done: true}, nil
	}
	if p.State.Cleanup == nil {
		entries := cleanupEntries(p.State.Inventory)
		if len(entries) > 0 {
			// Persist the verified target set before any delete. Inventory loses
			// entries as soon as parent workloads disappear, while dependent Pods
			// and Central host processes may still be running.
			nextStage := stageCount
			for _, entry := range entries {
				if index := stageFor(entry); index < nextStage {
					nextStage = index
				}
			}
			p.State.Cleanup = &model.CleanupPlan{Entries: entries, NextStage: nextStage}
			if err := p.Writer.Save(ctx); err != nil {
				p.State.Cleanup = nil
				blockedErr := fmt.Errorf("persist verified cleanup plan: %w", err)
				reportBlocked(p, cleanupStage{}, blockedErr)
				return model.Result{Reason: "CleanupBlocked", Message: blockedErr.Error()}, blockedErr
			}
		}
	}
	var stages []cleanupStage
	if p.State.Cleanup != nil {
		if err := recordWorkloadOwners(ctx, p); err != nil {
			reportBlocked(p, cleanupStage{}, err)
			return model.Result{Reason: "CleanupBlocked", Message: err.Error()}, err
		}
		stages = buildStages(p.State.Cleanup.Entries)
	}
	if len(stages) == 0 {
		complete(p, "all verified disposable resources are absent")
		return model.Result{Done: true}, nil
	}
	changed := false
	for _, stage := range stages {
		if stage.index < p.State.Cleanup.NextStage {
			continue
		}
		stageChanged, err := deleteStage(ctx, p, stage)
		if err != nil {
			reportBlocked(p, stage, err)
			return model.Result{Reason: "CleanupBlocked", Message: err.Error()}, err
		}
		changed = changed || stageChanged
		result, wait, err := verifyStage(ctx, p, stage)
		if err != nil {
			reportBlocked(p, stage, err)
			return model.Result{Reason: "CleanupBlocked", Message: err.Error()}, err
		}
		if wait {
			result.Changed = changed
			return result, nil
		}
		if err := advanceStage(ctx, p, stage.index+1); err != nil {
			reportBlocked(p, stage, err)
			return model.Result{Reason: "CleanupBlocked", Message: err.Error()}, err
		}
	}
	complete(p, "all verified disposable resources are absent")
	return model.Result{Done: true, Changed: changed}, nil
}

func validatePass(p *model.Pass) error {
	if p == nil {
		return errors.New("reconciliation pass is nil")
	}
	if p.Writer == nil {
		return errors.New("journal writer is nil")
	}
	if p.Client == nil {
		return errors.New("kubernetes client is nil")
	}
	if p.State == nil {
		return errors.New("journal state is nil")
	}
	return nil
}

func cleanupEntries(inventory map[string]model.Entry) []model.Entry {
	entries := make([]model.Entry, 0, len(inventory))
	for _, entry := range inventory {
		if preserved(entry) {
			continue
		}
		// Cleanup needs identity evidence only. Do not duplicate rendered
		// managed fields into the already size-bounded journal.
		entries = append(entries, model.Entry{
			APIVersion: entry.APIVersion,
			Kind:       entry.Kind,
			Namespace:  entry.Namespace,
			Name:       entry.Name,
			UID:        entry.UID,
		})
	}
	sort.Slice(entries, func(i, j int) bool {
		return entryKey(entries[i]) < entryKey(entries[j])
	})
	return entries
}

func recordWorkloadOwners(ctx context.Context, p *model.Pass) error {
	plan := p.State.Cleanup
	deployments := map[string]map[types.UID]bool{}
	cronJobs := map[string]map[types.UID]bool{}
	namespaces := map[string]bool{}
	for _, entry := range plan.Entries {
		if entry.UID == "" || entry.Namespace == "" || stageFor(entry) < plan.NextStage {
			continue
		}
		switch entry.Kind {
		case "Deployment":
			if deployments[entry.Namespace] == nil {
				deployments[entry.Namespace] = map[types.UID]bool{}
			}
			deployments[entry.Namespace][entry.UID] = true
			namespaces[entry.Namespace] = true
		case "CronJob":
			if cronJobs[entry.Namespace] == nil {
				cronJobs[entry.Namespace] = map[types.UID]bool{}
			}
			cronJobs[entry.Namespace][entry.UID] = true
			namespaces[entry.Namespace] = true
		}
	}
	if len(namespaces) == 0 {
		return nil
	}
	orderedNamespaces := make([]string, 0, len(namespaces))
	for namespace := range namespaces {
		orderedNamespaces = append(orderedNamespaces, namespace)
	}
	sort.Strings(orderedNamespaces)
	seen := make(map[model.WorkloadOwner]bool, len(plan.WorkloadOwners))
	for _, owner := range plan.WorkloadOwners {
		seen[owner] = true
	}
	additions := []model.WorkloadOwner{}
	for _, namespace := range orderedNamespaces {
		if len(deployments[namespace]) > 0 {
			replicas := &appsv1.ReplicaSetList{}
			if err := p.Client.List(ctx, replicas, client.InNamespace(namespace)); err != nil {
				return fmt.Errorf("list ReplicaSets in %s: %w", namespace, err)
			}
			for i := range replicas.Items {
				obj := &replicas.Items[i]
				owner := metav1.GetControllerOf(obj)
				if owner == nil || owner.Kind != "Deployment" || !deployments[namespace][owner.UID] || obj.UID == "" {
					continue
				}
				candidate := model.WorkloadOwner{Namespace: namespace, ParentUID: owner.UID, UID: obj.UID}
				if !seen[candidate] {
					seen[candidate] = true
					additions = append(additions, candidate)
				}
			}
		}
		if len(cronJobs[namespace]) > 0 {
			jobs := &batchv1.JobList{}
			if err := p.Client.List(ctx, jobs, client.InNamespace(namespace)); err != nil {
				return fmt.Errorf("list Jobs in %s: %w", namespace, err)
			}
			for i := range jobs.Items {
				obj := &jobs.Items[i]
				owner := metav1.GetControllerOf(obj)
				if owner == nil || owner.Kind != "CronJob" || !cronJobs[namespace][owner.UID] || obj.UID == "" {
					continue
				}
				candidate := model.WorkloadOwner{Namespace: namespace, ParentUID: owner.UID, UID: obj.UID}
				if !seen[candidate] {
					seen[candidate] = true
					additions = append(additions, candidate)
				}
			}
		}
	}
	if len(additions) == 0 {
		return nil
	}
	sort.Slice(additions, func(i, j int) bool {
		if additions[i].Namespace != additions[j].Namespace {
			return additions[i].Namespace < additions[j].Namespace
		}
		if additions[i].ParentUID != additions[j].ParentUID {
			return additions[i].ParentUID < additions[j].ParentUID
		}
		return additions[i].UID < additions[j].UID
	})
	originalLen := len(plan.WorkloadOwners)
	plan.WorkloadOwners = append(plan.WorkloadOwners, additions...)
	if err := p.Writer.Save(ctx); err != nil {
		plan.WorkloadOwners = plan.WorkloadOwners[:originalLen]
		return fmt.Errorf("persist verified workload owners: %w", err)
	}
	return nil
}

func advanceStage(ctx context.Context, p *model.Pass, nextStage int) error {
	current := p.State.Cleanup.NextStage
	if nextStage <= current {
		return nil
	}
	p.State.Cleanup.NextStage = nextStage
	if err := p.Writer.Save(ctx); err != nil {
		p.State.Cleanup.NextStage = current
		return fmt.Errorf("persist cleanup progress at stage %d: %w", nextStage, err)
	}
	return nil
}

func buildStages(entries []model.Entry) []cleanupStage {
	stages := make([]cleanupStage, 0, stageCount)
	for i := range stageCount {
		stages = append(stages, cleanupStage{
			index:         i,
			waitWorkloads: i <= stageOVS,
			checkCentral:  i == stageCentral,
		})
	}
	for _, entry := range entries {
		if preserved(entry) {
			continue
		}
		index := stageFor(entry)
		stages[index].entries = append(stages[index].entries, entry)
	}
	cleaned := stages[:0]
	for _, stage := range stages {
		if len(stage.entries) == 0 {
			continue
		}
		sort.Slice(stage.entries, func(i, j int) bool {
			return entryKey(stage.entries[i]) < entryKey(stage.entries[j])
		})
		cleaned = append(cleaned, stage)
	}
	return cleaned
}

func preserved(entry model.Entry) bool {
	if entry.Retain {
		return true
	}
	switch entry.Kind {
	case "CustomResourceDefinition", "Namespace", "PriorityClass":
		return true
	}
	group := groupOf(entry.APIVersion)
	switch {
	case group == "kubeovn.io" && entry.Kind != "OVNCentralMember":
		return true
	case group == "k8s.cni.cncf.io" && entry.Kind == "NetworkAttachmentDefinition":
		return true
	default:
		return false
	}
}

func groupOf(apiVersion string) string {
	gv, err := schema.ParseGroupVersion(apiVersion)
	if err != nil {
		return ""
	}
	return gv.Group
}

func stageFor(entry model.Entry) int {
	switch entry.Kind {
	case "Deployment", "StatefulSet", "DaemonSet", "ReplicaSet", "Job", "CronJob":
		if entry.Kind == "Deployment" && entry.Name == "kube-ovn-controller" {
			return stageController
		}
		if isCentralWorkload(entry) {
			return stageCentral
		}
		if entry.Kind == "DaemonSet" && isCNIWorkload(entry.Name) {
			return stageCNI
		}
		if entry.Kind == "DaemonSet" && isOVSWorkload(entry.Name) {
			return stageOVS
		}
		return stageDependents
	case "Service":
		return stageServices
	case "RoleBinding", "ClusterRoleBinding":
		return stagePermissionsBindings
	case "Role", "ClusterRole", "ServiceAccount":
		return stagePermissions
	case "OVNCentralMember":
		return stageMembers
	default:
		return stageOther
	}
}

func isCentralWorkload(entry model.Entry) bool {
	if entry.Kind != "Deployment" && entry.Kind != "StatefulSet" {
		return false
	}
	if entry.Name == "ovn-central" {
		return true
	}
	suffix, found := strings.CutPrefix(entry.Name, "ovn-central")
	if !found || suffix == "" {
		return false
	}
	for _, char := range suffix {
		if char < '0' || char > '9' {
			return false
		}
	}
	return true
}

func isCNIWorkload(name string) bool {
	return name == "kube-ovn-cni" || strings.HasPrefix(name, "kube-ovn-cni-")
}

func isOVSWorkload(name string) bool {
	return name == "ovs-ovn" || strings.HasPrefix(name, "ovs-ovn-")
}

func entryKey(entry model.Entry) string {
	return model.Key(entry.Kind, entry.Namespace, entry.Name)
}

func display(entry model.Entry) string {
	if entry.Namespace == "" {
		return entry.Kind + "/" + entry.Name
	}
	return entry.Kind + "/" + entry.Namespace + "/" + entry.Name
}

func deleteStage(ctx context.Context, p *model.Pass, stage cleanupStage) (bool, error) {
	changed := false
	for _, entry := range stage.entries {
		wrote, err := deleteEntry(ctx, p, entry)
		if err != nil {
			return changed, fmt.Errorf("delete %s: %w", display(entry), err)
		}
		changed = changed || wrote
		if p.State.Pending != nil {
			// The delete was accepted and the writer recorded an unresolved
			// effect. Verify and wait before dispatching another mutation.
			break
		}
	}
	return changed, nil
}

func deleteEntry(ctx context.Context, p *model.Pass, entry model.Entry) (bool, error) {
	if entry.UID == "" {
		return false, errors.New("resource has no recorded UID")
	}
	live, err := liveObject(ctx, p.Client, entry)
	if apierrors.IsNotFound(err) {
		_, deleteErr := p.Writer.Delete(ctx, entry)
		return false, deleteErr
	}
	if err != nil {
		return false, err
	}
	if live.GetUID() != entry.UID {
		return false, fmt.Errorf("UID changed from %q to %q; verify ownership", entry.UID, live.GetUID())
	}
	if isHelmRecord(live) {
		return false, nil
	}
	if !controlledBy(live, p.UID) {
		return false, fmt.Errorf("not controlled by KubeOVNInstallation %s", p.UID)
	}
	if live.GetDeletionTimestamp() != nil {
		return false, nil
	}
	changed, err := p.Writer.Delete(ctx, entry)
	if err == nil {
		return changed, nil
	}
	// A successful API delete can still return from journal resolution while
	// the object is terminating. Treat that state as accepted progress rather
	// than a cleanup failure.
	after, getErr := liveObject(ctx, p.Client, entry)
	if apierrors.IsNotFound(getErr) {
		return false, nil
	}
	if getErr == nil && after.GetUID() == entry.UID && after.GetDeletionTimestamp() != nil {
		return changed, nil
	}
	return changed, err
}

func liveObject(ctx context.Context, c client.Client, entry model.Entry) (*unstructured.Unstructured, error) {
	if entry.Kind == "" || entry.APIVersion == "" || entry.Name == "" {
		return nil, errors.New("incomplete resource identity")
	}
	gvk := schema.FromAPIVersionAndKind(entry.APIVersion, entry.Kind)
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	if err := c.Get(ctx, client.ObjectKey{Namespace: entry.Namespace, Name: entry.Name}, obj); err != nil {
		return nil, err
	}
	return obj, nil
}

func isHelmRecord(obj client.Object) bool {
	if obj.GetObjectKind().GroupVersionKind().Kind != "Secret" {
		return false
	}
	labels := obj.GetLabels()
	if labels["owner"] == "helm" || (labels["name"] == "kube-ovn" && labels["status"] == "deployed") {
		return true
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return false
	}
	secretType, _, _ := unstructured.NestedString(u.Object, "type")
	return secretType == "helm.sh/release.v1" // #nosec G101 -- Helm Secret type.
}

func controlledBy(obj client.Object, uid types.UID) bool {
	ref := metav1.GetControllerOf(obj)
	if ref == nil {
		return false
	}
	return ref.APIVersion == model.APIVersion && ref.Kind == "KubeOVNInstallation" && ref.Name == model.Name && ref.UID == uid
}

func verifyStage(ctx context.Context, p *model.Pass, stage cleanupStage) (model.Result, bool, error) {
	remaining := []string{}
	for _, entry := range stage.entries {
		live, err := liveObject(ctx, p.Client, entry)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return model.Result{}, false, err
		}
		if live.GetUID() != entry.UID {
			return model.Result{}, false, fmt.Errorf("%s UID changed from %q to %q; verify ownership",
				display(entry), entry.UID, live.GetUID())
		}
		if isHelmRecord(live) {
			continue
		}
		if !controlledBy(live, p.UID) {
			return model.Result{}, false, fmt.Errorf("%s is not controlled by KubeOVNInstallation %s", display(entry), p.UID)
		}
		remaining = append(remaining, display(entry))
	}
	if len(remaining) > 0 {
		return waitResult(p, "DeletingResources", "waiting for verified resource removal", remaining), true, nil
	}
	if stage.waitWorkloads {
		pods, err := ownedWorkloadPods(ctx, p.Client, stage.entries, p.State.Cleanup.WorkloadOwners)
		if err != nil {
			return model.Result{}, false, err
		}
		if len(pods) > 0 {
			return waitResult(p, "WaitingForPodExit", "waiting for Operator-owned Pods to exit", pods), true, nil
		}
	}
	if stage.checkCentral {
		hosts, err := centralExitBlockers(ctx, p)
		if err != nil {
			return model.Result{}, false, err
		}
		if len(hosts) > 0 {
			return waitResult(p, "WaitingForCentralExit", "waiting for Central database processes to exit", hosts), true, nil
		}
	}
	return model.Result{}, false, nil
}

func waitResult(p *model.Pass, reason, message string, current []string) model.Result {
	blockers := remainingResources(p.State.Inventory)
	blockers = append(blockers, current...)
	setStatus(p, "Deleting", reason, message, blockers)
	return model.Result{Done: false, Reason: reason, Message: message}
}

func remainingResources(inventory map[string]model.Entry) []string {
	blockers := make([]string, 0, len(inventory))
	for _, entry := range inventory {
		if preserved(entry) {
			continue
		}
		blockers = append(blockers, display(entry))
	}
	return sortedUnique(blockers)
}

func centralExitBlockers(ctx context.Context, p *model.Pass) ([]string, error) {
	bindings := p.Bindings
	if len(bindings) == 0 {
		bindings = p.State.Bindings
	}
	if len(bindings) == 0 {
		return nil, errors.New("cannot verify Central process exit without recorded bindings")
	}
	if p.DB == nil {
		return nil, errors.New("cannot verify Central process exit without a database observer")
	}
	blockers := make([]string, 0, len(bindings))
	for _, binding := range bindings {
		host, err := p.DB.Inspect(ctx, p.Namespace, binding)
		if err != nil {
			return nil, fmt.Errorf("inspect Central process on node %s: %w", binding.Node, err)
		}
		if binding.StorageID != "" && strings.TrimSpace(host.StorageID) != strings.TrimSpace(binding.StorageID) {
			return nil, fmt.Errorf("unexpected Central storage on node %s reports %q, expected %q",
				binding.Node, host.StorageID, binding.StorageID)
		}
		if !host.Idle {
			blockers = append(blockers, "Host/"+binding.Node)
		}
	}
	return sortedUnique(blockers), nil
}

func ownedWorkloadPods(ctx context.Context, c client.Client, entries []model.Entry, owners []model.WorkloadOwner) ([]string, error) {
	workloads := map[types.UID]bool{}
	parents := map[types.UID]bool{}
	namespaces := map[string]bool{}
	for _, entry := range entries {
		if entry.UID == "" || entry.Namespace == "" {
			continue
		}
		switch entry.Kind {
		case "Deployment", "CronJob":
			workloads[entry.UID] = true
			parents[entry.UID] = true
			namespaces[entry.Namespace] = true
		case "StatefulSet", "DaemonSet", "ReplicaSet", "Job":
			workloads[entry.UID] = true
			namespaces[entry.Namespace] = true
		}
	}
	for _, owner := range owners {
		if parents[owner.ParentUID] && owner.UID != "" && owner.Namespace != "" {
			workloads[owner.UID] = true
			namespaces[owner.Namespace] = true
		}
	}
	orderedNamespaces := make([]string, 0, len(namespaces))
	for namespace := range namespaces {
		orderedNamespaces = append(orderedNamespaces, namespace)
	}
	sort.Strings(orderedNamespaces)
	return listOwnedPods(ctx, c, workloads, orderedNamespaces)
}

// Deployment Pods have a ReplicaSet between the Pod and Deployment. DaemonSet
// and StatefulSet Pods retain the workload UID directly. Only recorded owner
// UIDs are matched so tenant Pods and foreign namesakes never block cleanup.
func listOwnedPods(ctx context.Context, c client.Client, workloads map[types.UID]bool, namespaces []string) ([]string, error) {
	blockers := []string{}
	for _, namespace := range namespaces {
		pods := &corev1.PodList{}
		if err := c.List(ctx, pods, client.InNamespace(namespace)); err != nil {
			return nil, fmt.Errorf("list Pods in %s: %w", namespace, err)
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			owner := metav1.GetControllerOf(pod)
			if owner != nil && workloads[owner.UID] {
				blockers = append(blockers, "Pod/"+pod.Namespace+"/"+pod.Name)
			}
		}
	}
	return sortedUnique(blockers), nil
}

func setStatus(p *model.Pass, phase, reason, message string, blockers []string) {
	if p.Status == nil {
		p.Status = map[string]any{}
	}
	values := sortedUnique(blockers)
	items := make([]any, len(values))
	for i, value := range values {
		items[i] = value
	}
	p.Status["uninstall"] = map[string]any{
		"phase":             phase,
		"reason":            reason,
		"message":           message,
		"blockingResources": items,
	}
}

func complete(p *model.Pass, message string) {
	setStatus(p, "Completed", "CleanupComplete", message, nil)
}

func reportBlocked(p *model.Pass, _ cleanupStage, err error) {
	blockers := remainingResources(p.State.Inventory)
	setStatus(p, "Blocked", "CleanupBlocked", err.Error(), blockers)
}

func blocked(reason string, err error) model.Result {
	return model.Result{Reason: reason, Message: err.Error()}
}

func sortedUnique(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	sort.Strings(values)
	out := values[:0]
	for _, value := range values {
		if len(out) == 0 || out[len(out)-1] != value {
			out = append(out, value)
		}
	}
	return out
}
