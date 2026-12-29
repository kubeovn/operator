package health

import (
	"context"
	"fmt"
	"maps"
	"sort"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/release"
)

const (
	imagePullReason       = "ErrImagePull"
	imagePullBackOff      = "ImagePullBackOff"
	imageNeverPullReason  = "ErrImageNeverPull"
	crashLoopBackOff      = "CrashLoopBackOff"
	defaultDeploymentSize = int64(1)
)

type workloadTarget struct {
	kind       string
	namespace  string
	name       string
	deployment *appsv1.Deployment
	daemonSet  *appsv1.DaemonSet
}

type workloadInventory struct {
	deployments    map[string]*appsv1.Deployment
	daemonSets     map[string]*appsv1.DaemonSet
	rsByDeployment map[types.UID][]*appsv1.ReplicaSet
	podsByRS       map[types.UID][]*corev1.Pod
	podsByDS       map[types.UID][]*corev1.Pod
}

type workloadResult struct {
	kind              string
	name              string
	desired           int64
	updated           int64
	ready             int64
	version           string
	manualNodes       []string
	manualPending     bool
	missing           bool
	identityMismatch  bool
	requiredNoNodes   bool
	complete          bool
	crashLoop         bool
	hung              bool
	lastProgressTime  string
	progressKey       string
	progressSignature string
	progressDeadline  string
	detail            string
	livePods          []*corev1.Pod
	targetReadyNodes  map[string]bool
}

type workloadsEvaluation struct {
	items            []*workloadResult
	imageFailures    []podFailure
	crashFailures    []podFailure
	controllerDone   bool
	controllerTarget bool
	centralTargets   bool
}

type podFailure struct {
	workloadKind string
	workloadName string
	pod          *corev1.Pod
	container    string
	image        string
	reason       string
	detail       string
	order        int
}

func collectWorkloadTargets(workloads []client.Object, defaultNamespace string) []workloadTarget {
	seen := map[string]bool{}
	var targets []workloadTarget
	for _, object := range workloads {
		switch typed := object.(type) {
		case *appsv1.Deployment:
			if typed == nil || typed.Name == "" {
				continue
			}
			namespace := typed.Namespace
			if namespace == "" {
				namespace = defaultNamespace
			}
			key := "Deployment/" + namespace + "/" + typed.Name
			if seen[key] {
				continue
			}
			seen[key] = true
			targets = append(targets, workloadTarget{kind: "Deployment", namespace: namespace, name: typed.Name, deployment: typed})
		case *appsv1.DaemonSet:
			if typed == nil || typed.Name == "" {
				continue
			}
			namespace := typed.Namespace
			if namespace == "" {
				namespace = defaultNamespace
			}
			key := "DaemonSet/" + namespace + "/" + typed.Name
			if seen[key] {
				continue
			}
			seen[key] = true
			targets = append(targets, workloadTarget{kind: "DaemonSet", namespace: namespace, name: typed.Name, daemonSet: typed})
		}
	}
	sort.Slice(targets, func(i, j int) bool {
		if targets[i].kind != targets[j].kind {
			return targets[i].kind < targets[j].kind
		}
		if targets[i].namespace != targets[j].namespace {
			return targets[i].namespace < targets[j].namespace
		}
		return targets[i].name < targets[j].name
	})
	return targets
}

func loadWorkloadInventory(ctx context.Context, p *model.Pass) (workloadInventory, error) {
	inventory := workloadInventory{
		deployments: map[string]*appsv1.Deployment{},
		daemonSets:  map[string]*appsv1.DaemonSet{},
		podsByDS:    map[types.UID][]*corev1.Pod{},
	}
	options := []client.ListOption{}
	if p.Namespace != "" {
		options = append(options, client.InNamespace(p.Namespace))
	}
	deployments := &appsv1.DeploymentList{}
	if err := p.Client.List(ctx, deployments, options...); err != nil {
		return inventory, fmt.Errorf("list Deployments: %w", err)
	}
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		inventory.deployments[deployment.Namespace+"/"+deployment.Name] = deployment
	}
	daemonSets := &appsv1.DaemonSetList{}
	if err := p.Client.List(ctx, daemonSets, options...); err != nil {
		return inventory, fmt.Errorf("list DaemonSets: %w", err)
	}
	for i := range daemonSets.Items {
		daemonSet := &daemonSets.Items[i]
		inventory.daemonSets[daemonSet.Namespace+"/"+daemonSet.Name] = daemonSet
	}
	replicaSets := &appsv1.ReplicaSetList{}
	if err := p.Client.List(ctx, replicaSets, options...); err != nil {
		return inventory, fmt.Errorf("list ReplicaSets: %w", err)
	}
	pods := &corev1.PodList{}
	if err := p.Client.List(ctx, pods, options...); err != nil {
		return inventory, fmt.Errorf("list Pods: %w", err)
	}
	inventory.rsByDeployment, inventory.podsByRS = podOwnerIndex(replicaSets.Items, pods.Items)
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := controllerReference(pod.OwnerReferences)
		if owner != nil && owner.Kind == "DaemonSet" && owner.UID != "" {
			inventory.podsByDS[owner.UID] = append(inventory.podsByDS[owner.UID], pod)
		}
	}
	return inventory, nil
}

func evaluateWorkloads(ctx context.Context, p *model.Pass, workloads []client.Object) (*workloadsEvaluation, error) {
	p.RolloutPending = false
	p.OVSNodes = nil
	targets := collectWorkloadTargets(workloads, p.Namespace)
	evaluation := &workloadsEvaluation{}
	if len(targets) == 0 {
		return evaluation, nil
	}
	inventory, err := loadWorkloadInventory(ctx, p)
	if err != nil {
		return nil, err
	}
	for _, target := range targets {
		key := target.namespace + "/" + target.name
		var item *workloadResult
		var live, desired client.Object
		switch target.kind {
		case "Deployment":
			deployment := inventory.deployments[key]
			item, err = evaluateDeployment(target, deployment, &inventory)
			live, desired = deployment, target.deployment
			if isCentralDeploymentName(target.name) {
				evaluation.centralTargets = true
			}
		case "DaemonSet":
			daemon := inventory.daemonSets[key]
			item, err = evaluateDaemonSet(target, daemon, &inventory)
			live, desired = daemon, target.daemonSet
		}
		if err != nil {
			return nil, fmt.Errorf("evaluate %s %s: %w", target.kind, key, err)
		}
		if !item.missing && (live.GetUID() == "" || !matchesUID(p, target.kind, live) || (desired.GetUID() != "" && desired.GetUID() != live.GetUID())) {
			item = &workloadResult{
				kind: target.kind, name: target.name, identityMismatch: true,
				detail: fmt.Sprintf("%s %s UID differs from the managed workload", target.kind, key),
			}
		}
		// Only the generation accepted from the Operator can hold up a handoff.
		// A later manual edit has its own generation and stays observable.
		inventoryKey := model.Key(target.kind, target.namespace, target.name)
		if entry := p.State.Inventory[inventoryKey]; entry.RolloutGeneration > 0 {
			if !item.complete && !item.missing && !item.identityMismatch && live.GetGeneration() == entry.RolloutGeneration {
				p.RolloutPending = true
			} else if p.Managed {
				entry.RolloutGeneration = 0
				p.State.Inventory[inventoryKey] = entry
			}
		}
		if target.kind == "Deployment" && target.name == "kube-ovn-controller" {
			evaluation.controllerTarget = true
			evaluation.controllerDone = item.complete
		}
		if item.complete && target.kind == "DaemonSet" && (target.name == "ovs-ovn" || target.name == "ovs-ovn-dpdk") {
			if p.OVSNodes == nil {
				p.OVSNodes = make(map[string]bool)
			}
			maps.Copy(p.OVSNodes, item.targetReadyNodes)
		}
		evaluation.items = append(evaluation.items, item)
		for _, pod := range item.livePods {
			inspectPodFailures(item, pod, &evaluation.imageFailures, &evaluation.crashFailures)
		}
	}
	sortPodFailures(evaluation.imageFailures)
	sortPodFailures(evaluation.crashFailures)
	return evaluation, nil
}

func evaluateDeployment(target workloadTarget, live *appsv1.Deployment, inventory *workloadInventory) (*workloadResult, error) {
	desiredTarget := dereferenceReplicas(target.deployment.Spec.Replicas)
	result := &workloadResult{
		kind:    "Deployment",
		name:    target.name,
		desired: desiredTarget,
	}
	if live == nil || live.DeletionTimestamp != nil {
		result.missing = true
		result.detail = fmt.Sprintf("Deployment %s/%s is not present", target.namespace, target.name)
		return result, nil
	}

	result.desired = dereferenceReplicas(live.Spec.Replicas)
	result.updated = int64(live.Status.UpdatedReplicas)
	result.ready = int64(live.Status.ReadyReplicas)
	result.version = observedVersion(target.name, live.Labels, live.Spec.Template.Labels, live.Spec.Template)
	result.livePods = deploymentPods(live, inventory.rsByDeployment, inventory.podsByRS)

	observedGeneration := live.Generation > 0 && live.Status.ObservedGeneration == live.Generation
	matcher, err := newTemplateMatcher(&target.deployment.Spec.Template)
	if err != nil {
		return nil, err
	}
	templateOK, err := matcher.matches(live.Spec.Template.Labels, live.Spec.Template.Annotations, &live.Spec.Template.Spec)
	if err != nil {
		return nil, err
	}
	strategyOK := DeploymentStrategyMatches(target.deployment, live)
	desiredOK := result.desired == desiredTarget
	countsOK := deploymentCountsConverged(live, desiredTarget)
	podsOK, err := deploymentTargetPodsReady(live, matcher, inventory, desiredTarget)
	if err != nil {
		return nil, err
	}

	result.complete = observedGeneration && templateOK && strategyOK && desiredOK && countsOK && podsOK
	// A later Central slot can still be intentionally running its previous
	// template. Only a submitted revision has an active rollout clock.
	if !result.complete && (!isCentralDeploymentName(target.name) || templateOK && desiredOK && strategyOK) {
		result.progressKey = rolloutProgressKey("Deployment", target.name)
		result.progressSignature, err = deploymentProgressSignature(target.deployment, live)
		if err != nil {
			return nil, err
		}
	}
	if !result.complete && observedGeneration && templateOK && desiredOK && strategyOK {
		result.progressDeadline = deploymentProgressDeadline(live)
	}
	if !result.complete {
		result.detail = deploymentIncompleteDetail(target.namespace, target.name, result, observedGeneration, templateOK, strategyOK, desiredOK, countsOK, podsOK)
	}
	return result, nil
}

func deploymentCountsConverged(live *appsv1.Deployment, desired int64) bool {
	if live == nil {
		return false
	}
	if desired == 0 {
		return live.Status.Replicas == 0 && live.Status.UpdatedReplicas == 0 && live.Status.ReadyReplicas == 0 && live.Status.AvailableReplicas == 0
	}
	return int64(live.Status.Replicas) == desired &&
		int64(live.Status.UpdatedReplicas) == desired &&
		int64(live.Status.ReadyReplicas) == desired &&
		int64(live.Status.AvailableReplicas) >= desired
}

func deploymentTargetPodsReady(live *appsv1.Deployment, matcher templateMatcher, inventory *workloadInventory, desired int64) (bool, error) {
	var ready int64
	for _, rs := range inventory.rsByDeployment[live.UID] {
		if rs.DeletionTimestamp != nil {
			continue
		}
		match, err := matcher.matches(rs.Spec.Template.Labels, rs.Spec.Template.Annotations, &rs.Spec.Template.Spec)
		if err != nil {
			return false, err
		}
		for _, pod := range inventory.podsByRS[rs.UID] {
			if !match || !podReady(pod) {
				continue
			}
			current, err := matcher.matches(pod.Labels, pod.Annotations, &pod.Spec)
			if err != nil {
				return false, err
			}
			if current {
				ready++
			}
		}
	}
	return ready == desired, nil
}

func deploymentProgressSignature(target, live *appsv1.Deployment) (string, error) {
	return hashValue(map[string]any{
		"uid":            string(live.UID),
		"liveTemplate":   live.Spec.Template,
		"desired":        dereferenceReplicas(live.Spec.Replicas),
		"targetDesired":  dereferenceReplicas(target.Spec.Replicas),
		"updated":        live.Status.UpdatedReplicas,
		"ready":          live.Status.ReadyReplicas,
		"targetTemplate": target.Spec.Template,
		"targetStrategy": target.Spec.Strategy,
	})
}

func deploymentIncompleteDetail(
	namespace, name string,
	result *workloadResult,
	observedGeneration, templateOK, strategyOK, desiredOK, countsOK, podsOK bool,
) string {
	reasons := make([]string, 0, 6)
	if !observedGeneration {
		reasons = append(reasons, "Deployment controller has not observed the current generation")
	}
	if !templateOK {
		reasons = append(reasons, "live Pod template does not match the target")
	}
	if !strategyOK {
		reasons = append(reasons, "live rollout strategy does not match the target")
	}
	if !desiredOK {
		reasons = append(reasons, "live replica target does not match the target")
	}
	if !countsOK {
		reasons = append(reasons, fmt.Sprintf("status desired=%d updated=%d ready=%d is not converged", result.desired, result.updated, result.ready))
	}
	if !podsOK {
		reasons = append(reasons, "target revision Pods are not all Ready")
	}
	if len(reasons) == 0 {
		reasons = append(reasons, "rollout is incomplete")
	}
	return fmt.Sprintf("Deployment %s/%s: %s", namespace, name, strings.Join(reasons, "; "))
}

func deploymentProgressDeadline(live *appsv1.Deployment) string {
	if live == nil {
		return ""
	}
	for _, condition := range live.Status.Conditions {
		if condition.Type != appsv1.DeploymentProgressing || condition.Status != corev1.ConditionFalse || condition.Reason != "ProgressDeadlineExceeded" {
			continue
		}
		detail := redactError(condition.Message)
		if detail == "" {
			detail = "the Deployment controller reported no detail"
		}
		return fmt.Sprintf(
			"Deployment %s/%s generation %d reported ProgressDeadlineExceeded: %s; continue after the Deployment controller reports Progressing=True and the target revision Pods are Ready",
			live.Namespace, live.Name, live.Generation, detail,
		)
	}
	return ""
}

func evaluateDaemonSet(target workloadTarget, live *appsv1.DaemonSet, inventory *workloadInventory) (*workloadResult, error) {
	result := &workloadResult{kind: "DaemonSet", name: target.name}
	if live == nil || live.DeletionTimestamp != nil {
		result.missing = true
		result.detail = fmt.Sprintf("DaemonSet %s/%s is not present", target.namespace, target.name)
		return result, nil
	}
	result.desired = int64(live.Status.DesiredNumberScheduled)
	result.updated = int64(live.Status.UpdatedNumberScheduled)
	result.ready = int64(live.Status.NumberReady)
	result.version = observedVersion(target.name, live.Labels, live.Spec.Template.Labels, live.Spec.Template)
	result.livePods = inventory.podsByDS[live.UID]

	observedGeneration := live.Generation > 0 && live.Status.ObservedGeneration == live.Generation
	matcher, err := newTemplateMatcher(&target.daemonSet.Spec.Template)
	if err != nil {
		return nil, err
	}
	templateOK, err := matcher.matches(live.Spec.Template.Labels, live.Spec.Template.Annotations, &live.Spec.Template.Spec)
	if err != nil {
		return nil, err
	}
	strategyOK := daemonSetStrategyMatches(target.daemonSet, live)
	manual := live.Spec.UpdateStrategy.Type == appsv1.OnDeleteDaemonSetStrategyType && templateOK && strategyOK
	oldNodes := map[string]bool{}
	result.targetReadyNodes = map[string]bool{}
	for _, pod := range result.livePods {
		if pod.DeletionTimestamp != nil || pod.Spec.NodeName == "" {
			continue
		}
		spec := daemonSetPodSpec(pod, &target.daemonSet.Spec.Template.Spec)
		current, err := matcher.matches(pod.Labels, pod.Annotations, spec)
		if err != nil {
			return nil, err
		}
		if !current && manual {
			oldNodes[pod.Spec.NodeName] = true
		}
		if current && podReady(pod) {
			result.targetReadyNodes[pod.Spec.NodeName] = true
		}
	}
	for node := range oldNodes {
		result.manualNodes = append(result.manualNodes, node)
	}
	sort.Strings(result.manualNodes)
	result.manualPending = len(result.manualNodes) > 0
	required := requiredDaemonSet(target.name)
	if required && result.desired == 0 {
		result.requiredNoNodes = true
		result.detail = fmt.Sprintf("required DaemonSet %s/%s reports desired=0 updated=%d ready=%d", target.namespace, target.name, result.updated, result.ready)
		return result, nil
	}

	countsOK := DaemonSetCountsConverged(live)
	podsOK := int64(len(result.targetReadyNodes)) == result.desired
	result.complete = observedGeneration && templateOK && strategyOK && countsOK && podsOK && !result.manualPending
	if !result.complete && result.detail == "" {
		result.detail = daemonSetIncompleteDetail(target.namespace, target.name, result, observedGeneration, templateOK, strategyOK, countsOK, podsOK)
	}
	return result, nil
}

// The DaemonSet controller replaces required node affinity with a single
// metadata.name constraint. Undo only that rewrite for the Pod comparison.
// The DaemonSet template and updated count still have to match the target.
func daemonSetPodSpec(pod *corev1.Pod, target *corev1.PodSpec) *corev1.PodSpec {
	spec := &pod.Spec
	if target.Affinity == nil || target.Affinity.NodeAffinity == nil ||
		target.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil ||
		spec.Affinity == nil || spec.Affinity.NodeAffinity == nil {
		return spec
	}
	required := spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	if required == nil || len(required.NodeSelectorTerms) != 1 {
		return spec
	}
	term := required.NodeSelectorTerms[0]
	if len(term.MatchExpressions) != 0 || len(term.MatchFields) != 1 {
		return spec
	}
	field := term.MatchFields[0]
	if field.Key != metav1.ObjectNameField || field.Operator != corev1.NodeSelectorOpIn ||
		len(field.Values) != 1 || field.Values[0] != spec.NodeName {
		return spec
	}
	normalized := *spec
	affinity := *spec.Affinity
	node := *affinity.NodeAffinity
	node.RequiredDuringSchedulingIgnoredDuringExecution = target.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	affinity.NodeAffinity = &node
	normalized.Affinity = &affinity
	return &normalized
}

func daemonSetIncompleteDetail(namespace, name string, result *workloadResult, observedGeneration, templateOK, strategyOK, countsOK, podsOK bool) string {
	reasons := make([]string, 0, 6)
	if !observedGeneration {
		reasons = append(reasons, "DaemonSet controller has not observed the current generation")
	}
	if !templateOK {
		reasons = append(reasons, "live Pod template does not match the target")
	}
	if !strategyOK {
		reasons = append(reasons, "live update strategy does not match the target")
	}
	if !countsOK {
		reasons = append(reasons, fmt.Sprintf("status desired=%d updated=%d ready=%d is not converged", result.desired, result.updated, result.ready))
	}
	if !podsOK {
		reasons = append(reasons, "target revision Pods are not Ready on the desired Nodes")
	}
	if len(reasons) == 0 {
		reasons = append(reasons, "rollout is incomplete")
	}
	return fmt.Sprintf("DaemonSet %s/%s: %s", namespace, name, strings.Join(reasons, "; "))
}

// DaemonSetCountsConverged applies the same zero-node policy during normal
// rollouts and Helm handover. Optional workloads can have no matching Nodes.
func DaemonSetCountsConverged(ds *appsv1.DaemonSet) bool {
	desired := ds.Status.DesiredNumberScheduled
	return (desired > 0 || !requiredDaemonSet(ds.Name)) &&
		ds.Status.UpdatedNumberScheduled == desired && ds.Status.NumberReady == desired
}

func requiredDaemonSet(name string) bool {
	switch name {
	case "ovs-ovn", "ovs-ovn-dpdk", "kube-ovn-cni":
		return true
	default:
		return false
	}
}

func isCentralDeploymentName(name string) bool {
	switch name {
	case "ovn-central", model.CentralName(0), model.CentralName(1), model.CentralName(2):
		return true
	default:
		return false
	}
}

func inspectPodFailures(item *workloadResult, pod *corev1.Pod, imageFailures, crashFailures *[]podFailure) {
	if pod == nil || pod.DeletionTimestamp != nil {
		return
	}
	order := 0
	inspect := func(statuses []corev1.ContainerStatus, initContainer bool) {
		for _, status := range statuses {
			order++
			if status.State.Waiting == nil {
				continue
			}
			reason := status.State.Waiting.Reason
			switch reason {
			case imagePullReason, imagePullBackOff, imageNeverPullReason:
				*imageFailures = append(*imageFailures, podFailure{
					workloadKind: item.kind,
					workloadName: item.name,
					pod:          pod,
					container:    status.Name,
					image:        containerImage(pod, status, initContainer),
					reason:       reason,
					detail:       redactError(status.State.Waiting.Message),
					order:        order,
				})
			case crashLoopBackOff:
				item.crashLoop, item.hung = true, true
				*crashFailures = append(*crashFailures, podFailure{
					workloadKind: item.kind,
					workloadName: item.name,
					pod:          pod,
					container:    status.Name,
					image:        containerImage(pod, status, initContainer),
					reason:       reason,
					detail:       redactError(status.State.Waiting.Message),
					order:        order,
				})
			}
		}
	}
	inspect(pod.Status.InitContainerStatuses, true)
	inspect(pod.Status.ContainerStatuses, false)
}

func containerImage(pod *corev1.Pod, status corev1.ContainerStatus, initContainer bool) string {
	specs := pod.Spec.Containers
	if initContainer {
		specs = pod.Spec.InitContainers
	}
	for _, container := range specs {
		if container.Name == status.Name && container.Image != "" {
			return container.Image
		}
	}
	if status.Image != "" {
		return status.Image
	}
	return "<unknown>"
}

func sortPodFailures(failures []podFailure) {
	sort.SliceStable(failures, func(i, j int) bool {
		left, right := failures[i], failures[j]
		if left.workloadKind != right.workloadKind {
			return left.workloadKind < right.workloadKind
		}
		if left.workloadName != right.workloadName {
			return left.workloadName < right.workloadName
		}
		leftPod, rightPod := podDisplayName(left.pod), podDisplayName(right.pod)
		if leftPod != rightPod {
			return leftPod < rightPod
		}
		return left.order < right.order
	})
}

func podDisplayName(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	return pod.Namespace + "/" + pod.Name
}

func podFailureMessage(failure podFailure) string {
	node := "<unscheduled>"
	if failure.pod != nil && failure.pod.Spec.NodeName != "" {
		node = failure.pod.Spec.NodeName
	}
	message := fmt.Sprintf(
		"%s %s Pod %s on Node %s container %s image %s reported %s",
		failure.workloadKind, failure.workloadName, podDisplayName(failure.pod), node,
		failure.container, redactError(failure.image), failure.reason,
	)
	if failure.detail != "" {
		message += ": " + failure.detail
	} else {
		message += "; inspect Pod events for details"
	}
	return message
}

func observedVersion(workloadName string, workloadLabels, templateLabels map[string]string, template corev1.PodTemplateSpec) string {
	if version := strings.TrimSpace(templateLabels["app.kubernetes.io/version"]); version != "" {
		return version
	}
	if version := strings.TrimSpace(workloadLabels["app.kubernetes.io/version"]); version != "" {
		return version
	}
	if container := primaryPodContainer(&template.Spec, workloadName); container != nil {
		return versionFromImage(workloadName, container.Image)
	}
	return ""
}

func versionFromImage(workloadName, image string) string {
	image = strings.TrimSpace(image)
	if image == "" {
		return ""
	}
	if at := strings.IndexByte(image, '@'); at >= 0 {
		image = image[:at]
	}
	slash := strings.LastIndexByte(image, '/')
	colon := strings.LastIndexByte(image, ':')
	if colon <= slash || colon == len(image)-1 {
		return ""
	}
	tag := image[colon+1:]
	if workloadName == "ovs-ovn-dpdk" {
		return strings.TrimSuffix(tag, release.DPDKTagSuffix)
	}
	return tag
}

// Convert the target once per workload, even for a DaemonSet with many Pods.
// Admission can add labels, containers, volumes and tolerations.
type templateMatcher struct {
	labels, annotations map[string]string
	spec                map[string]any
}

// PodTemplateMatches checks the managed fields using the same list semantics
// as rollout health checks. A merge can append a new variable to an existing
// container even when the rendered template places it earlier in the list.
func PodTemplateMatches(target, live *corev1.PodTemplateSpec) (bool, error) {
	matcher, err := newTemplateMatcher(target)
	if err != nil {
		return false, err
	}
	return matcher.matches(live.Labels, live.Annotations, &live.Spec)
}

func newTemplateMatcher(template *corev1.PodTemplateSpec) (templateMatcher, error) {
	spec, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&template.Spec)
	if err != nil {
		return templateMatcher{}, fmt.Errorf("decode target Pod spec: %w", err)
	}
	return templateMatcher{labels: template.Labels, annotations: template.Annotations, spec: spec}, nil
}

func (m templateMatcher) matches(labels, annotations map[string]string, spec *corev1.PodSpec) (bool, error) {
	if len(m.labels) > 0 && !selectorMatchesPod(m.labels, labels) || len(m.annotations) > 0 && !selectorMatchesPod(m.annotations, annotations) {
		return false, nil
	}
	actual, err := runtime.DefaultUnstructuredConverter.ToUnstructured(spec)
	if err != nil {
		return false, fmt.Errorf("decode observed Pod spec: %w", err)
	}
	return subsetValue(m.spec, actual), nil
}

// DeploymentStrategyMatches compares rollout strategies using Kubernetes defaults.
func DeploymentStrategyMatches(target, live *appsv1.Deployment) bool {
	if target == nil || live == nil {
		return false
	}
	targetStrategy := target.Spec.Strategy
	if targetStrategy.Type == "" {
		targetStrategy.Type = appsv1.RollingUpdateDeploymentStrategyType
	}
	liveType := live.Spec.Strategy.Type
	if liveType == "" {
		liveType = appsv1.RollingUpdateDeploymentStrategyType
	}
	if targetStrategy.Type != liveType {
		return false
	}
	if targetStrategy.Type == appsv1.RecreateDeploymentStrategyType {
		return live.Spec.Strategy.RollingUpdate == nil
	}
	if targetStrategy.Type != appsv1.RollingUpdateDeploymentStrategyType {
		return false
	}
	defaultLimit := intstr.FromString("25%")
	targetUnavailable, targetSurge := defaultLimit, defaultLimit
	if targetStrategy.RollingUpdate != nil {
		if targetStrategy.RollingUpdate.MaxUnavailable != nil {
			targetUnavailable = *targetStrategy.RollingUpdate.MaxUnavailable
		}
		if targetStrategy.RollingUpdate.MaxSurge != nil {
			targetSurge = *targetStrategy.RollingUpdate.MaxSurge
		}
	}
	liveUnavailable, liveSurge := defaultLimit, defaultLimit
	if live.Spec.Strategy.RollingUpdate != nil {
		if live.Spec.Strategy.RollingUpdate.MaxUnavailable != nil {
			liveUnavailable = *live.Spec.Strategy.RollingUpdate.MaxUnavailable
		}
		if live.Spec.Strategy.RollingUpdate.MaxSurge != nil {
			liveSurge = *live.Spec.Strategy.RollingUpdate.MaxSurge
		}
	}
	return intOrStringEqual(targetUnavailable, liveUnavailable) && intOrStringEqual(targetSurge, liveSurge)
}

func daemonSetStrategyMatches(target, live *appsv1.DaemonSet) bool {
	if target == nil || live == nil {
		return false
	}
	targetStrategy := target.Spec.UpdateStrategy
	if targetStrategy.Type == "" {
		targetStrategy.Type = appsv1.RollingUpdateDaemonSetStrategyType
	}
	liveType := live.Spec.UpdateStrategy.Type
	if liveType == "" {
		liveType = appsv1.RollingUpdateDaemonSetStrategyType
	}
	if targetStrategy.Type != liveType {
		return false
	}
	if targetStrategy.Type == appsv1.OnDeleteDaemonSetStrategyType {
		return live.Spec.UpdateStrategy.RollingUpdate == nil
	}
	if targetStrategy.Type != appsv1.RollingUpdateDaemonSetStrategyType {
		return false
	}
	defaultUnavailable := intstr.FromInt32(1)
	defaultSurge := intstr.FromInt32(0)
	targetUnavailable, targetSurge := defaultUnavailable, defaultSurge
	if targetStrategy.RollingUpdate != nil {
		if targetStrategy.RollingUpdate.MaxUnavailable != nil {
			targetUnavailable = *targetStrategy.RollingUpdate.MaxUnavailable
		}
		if targetStrategy.RollingUpdate.MaxSurge != nil {
			targetSurge = *targetStrategy.RollingUpdate.MaxSurge
		}
	}
	liveUnavailable, liveSurge := defaultUnavailable, defaultSurge
	if live.Spec.UpdateStrategy.RollingUpdate != nil {
		if live.Spec.UpdateStrategy.RollingUpdate.MaxUnavailable != nil {
			liveUnavailable = *live.Spec.UpdateStrategy.RollingUpdate.MaxUnavailable
		}
		if live.Spec.UpdateStrategy.RollingUpdate.MaxSurge != nil {
			liveSurge = *live.Spec.UpdateStrategy.RollingUpdate.MaxSurge
		}
	}
	return intOrStringEqual(targetUnavailable, liveUnavailable) && intOrStringEqual(targetSurge, liveSurge)
}

func intOrStringEqual(left, right intstr.IntOrString) bool {
	if left.Type == intstr.Int && right.Type == intstr.Int {
		return left.IntVal == right.IntVal
	}
	if left.Type == intstr.String && right.Type == intstr.String {
		leftValue := strings.TrimSpace(left.StrVal)
		rightValue := strings.TrimSpace(right.StrVal)
		if leftValue == rightValue {
			return true
		}
		if strings.HasSuffix(leftValue, "%") && strings.HasSuffix(rightValue, "%") {
			leftNumber, leftErr := strconv.ParseFloat(strings.TrimSuffix(leftValue, "%"), 64)
			rightNumber, rightErr := strconv.ParseFloat(strings.TrimSuffix(rightValue, "%"), 64)
			return leftErr == nil && rightErr == nil && leftNumber == rightNumber
		}
	}
	return false
}

func dereferenceReplicas(value *int32) int64 {
	if value == nil {
		return defaultDeploymentSize
	}
	return int64(*value)
}

func componentStatus(item *workloadResult) map[string]any {
	status := map[string]any{
		"name":    item.name,
		"kind":    item.kind,
		"desired": item.desired,
		"updated": item.updated,
		"ready":   item.ready,
	}
	if item.version != "" {
		status["version"] = item.version
	}
	if len(item.manualNodes) > 0 {
		status["manualUpdateNodes"] = anyStrings(item.manualNodes)
	}
	if item.lastProgressTime != "" && item.kind == "Deployment" && !item.complete {
		status["lastProgressTime"] = item.lastProgressTime
	}
	if item.hung {
		status["hung"] = true
	}
	return status
}
