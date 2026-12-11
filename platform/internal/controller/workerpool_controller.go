/*
Copyright 2026.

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
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/manager"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

const (
	defaultWorkloadNamespace  = "mboxworker-system"
	workerServiceAccount      = "mbox-worker"
	workerPoolLabel           = "platform.mbox.local/worker-pool"
	workerStateAnnotation     = "platform.mbox.local/worker-state"
	workerIdleSinceAnnotation = "platform.mbox.local/idle-since"
	workerSpecHashAnnotation  = "platform.mbox.local/spec-generation"
	workerStateActive         = "Active"
	workerStateIdle           = "Idle"
	workerStateDraining       = "Draining"
	workerStateNotReady       = "NotReady"
	managerContainerName      = "manager"
	nginxContainerName        = "nginx"
	defaultWorkerRequeue      = 5 * time.Second
)

// WorkerPoolReconciler reconciles WorkerPool resources and their Worker Pods.
type WorkerPoolReconciler struct {
	client.Client
	Scheme                *runtime.Scheme
	WorkloadNamespace     string
	Now                   func() time.Time
	RequeueAfter          time.Duration
	Registry              registry.WorkerPoolStore
	ManagerFactory        ManagerClientFactory
	TrustedNetworkPolicy  bool
	ControlPlaneNamespace string
}

// +kubebuilder:rbac:groups=platform.mbox.local,resources=workerpools,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=platform.mbox.local,resources=workerpools/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=platform.mbox.local,resources=workerpools/finalizers,verbs=update
// +kubebuilder:rbac:groups=platform.mbox.local,resources=agentruntimes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete

// Reconcile converges Worker Pods, lifecycle annotations, and aggregate status.
//
//nolint:gocyclo // Worker lifecycle branches are kept together to make state accounting auditable.
func (r *WorkerPoolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	pool := &platformv1alpha1.WorkerPool{}
	if err := r.Get(ctx, req.NamespacedName, pool); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !pool.DeletionTimestamp.IsZero() {
		workerCapacityIssues.DeleteLabelValues(pool.Name, "ManagerCapacityUnavailable")
		workerCapacityIssues.DeleteLabelValues(pool.Name, "ManagerCapacityMismatch")
		store := r.Registry
		if store == nil {
			store = registry.NoopStore{}
		}
		if err := store.RemoveWorkerPool(ctx, pool.Name); err != nil {
			return ctrl.Result{}, fmt.Errorf("remove WorkerPool from Registry: %w", err)
		}
		return ctrl.Result{}, nil
	}
	namespace := r.workloadNamespace()
	if err := r.ensureWorkloadNamespace(ctx, namespace); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.ensureWorkerServiceAccount(ctx, namespace); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.ensureTrustedWorkerNetworkPolicy(ctx, namespace); err != nil {
		return ctrl.Result{}, err
	}

	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(namespace), client.MatchingLabels{workerPoolLabel: pool.Name}); err != nil {
		return ctrl.Result{}, fmt.Errorf("list Worker Pods: %w", err)
	}
	runtimes := &platformv1alpha1.AgentRuntimeList{}
	if err := r.List(ctx, runtimes); err != nil {
		return ctrl.Result{}, fmt.Errorf("list AgentRuntimes: %w", err)
	}
	assigned := assignedRuntimeCounts(runtimes.Items, pool.Name)
	demand := runningRuntimeDemand(runtimes.Items, pool.Name)

	now := r.now()
	state := workerPoolState{}
	for i := range pods.Items {
		pod := &pods.Items[i]
		state.activeRuntimes += int32(assigned[pod.UID])
		for containerIndex := range pod.Spec.Containers {
			limits := pod.Spec.Containers[containerIndex].Resources.Limits
			state.cpuLimitMilli += limits.Cpu().MilliValue()
			state.memoryLimitBytes += limits.Memory().Value()
		}
		active := assigned[pod.UID] > 0
		outdated := !workerPodMatchesPool(pod, pool)
		if outdated && !pod.DeletionTimestamp.IsZero() {
			state.draining++
			continue
		}
		if outdated {
			if active {
				if err := r.patchWorkerState(ctx, pod, workerStateDraining, nil); err != nil {
					return ctrl.Result{}, err
				}
				state.draining++
				continue
			}
			if err := r.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, fmt.Errorf("delete outdated Worker Pod %q: %w", pod.Name, err)
			}
			state.changed = true
			continue
		}
		if !pod.DeletionTimestamp.IsZero() {
			state.draining++
			continue
		}
		if !podReady(pod) {
			if err := r.patchWorkerState(ctx, pod, workerStateNotReady, nil); err != nil {
				return ctrl.Result{}, err
			}
			state.notReady++
			state.current++
			continue
		}
		state.ready++
		state.current++
		if r.ManagerFactory != nil {
			managerClient, err := r.ManagerFactory.ClientFor(workerEndpoint(pod.Status.PodIP, 8080))
			if err != nil {
				state.managerUnavailable++
			} else if capacity, capacityErr := managerClient.Capacity(ctx); capacityErr != nil {
				state.managerUnavailable++
			} else {
				state.availableRuntimeSlots += int32(capacity.AvailableRuntimeSlots)
				if managerCapacityMismatch(capacity, assigned[pod.UID], pool.Spec.Capacity.MaxRuntimesPerPod) {
					state.managerMismatch++
				}
			}
		}
		if active {
			if err := r.patchWorkerState(ctx, pod, workerStateActive, nil); err != nil {
				return ctrl.Result{}, err
			}
			state.active++
			continue
		}
		idleSince := workerIdleSince(pod)
		if idleSince.IsZero() {
			idleSince = now
		}
		if err := r.patchWorkerState(ctx, pod, workerStateIdle, &idleSince); err != nil {
			return ctrl.Result{}, err
		}
		state.idle++
		state.idlePods = append(state.idlePods, idleWorker{pod: pod.DeepCopy(), since: idleSince})
	}

	desired := desiredWorkerPods(pool, state.active, demand)
	for state.current < desired {
		pod, err := r.workerPod(pool)
		if err != nil {
			return ctrl.Result{}, err
		}
		if err := r.Create(ctx, pod); err != nil {
			return ctrl.Result{}, fmt.Errorf("create Worker Pod: %w", err)
		}
		logf.FromContext(ctx).Info("Created Worker Pod", "namespace", namespace, "name", pod.Name, "workerPool", pool.Name)
		state.current++
		state.notReady++
		state.changed = true
	}

	slices.SortFunc(state.idlePods, func(left, right idleWorker) int {
		if left.since.Equal(right.since) {
			return cmp.Compare(left.pod.Name, right.pod.Name)
		}
		if left.since.Before(right.since) {
			return -1
		}
		return 1
	})
	ttl := time.Duration(pool.Spec.ScaleDownPolicy.IdleTTLSeconds) * time.Second
	for _, candidate := range state.idlePods {
		if state.current <= desired || state.idle <= pool.Spec.ScaleDownPolicy.MinIdlePods {
			break
		}
		if ttl > 0 && now.Sub(candidate.since) < ttl {
			continue
		}
		if err := r.Delete(ctx, candidate.pod); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("delete idle Worker Pod %q: %w", candidate.pod.Name, err)
		}
		logf.FromContext(ctx).Info("Deleted idle Worker Pod", "namespace", namespace, "name", candidate.pod.Name, "workerPool", pool.Name)
		state.current--
		state.ready--
		state.idle--
		state.changed = true
	}

	if err := r.updateWorkerPoolStatus(ctx, pool.Name, state); err != nil {
		return ctrl.Result{}, err
	}
	workerCapacityIssues.WithLabelValues(pool.Name, "ManagerCapacityUnavailable").Set(float64(state.managerUnavailable))
	workerCapacityIssues.WithLabelValues(pool.Name, "ManagerCapacityMismatch").Set(float64(state.managerMismatch))
	if err := r.syncWorkerPoolRegistry(ctx, pool.Name, namespace, assigned); err != nil {
		return ctrl.Result{}, err
	}
	if state.changed || state.notReady > 0 || state.draining > 0 || state.current != desired {
		return ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
	}
	if ttl > 0 && state.current > desired {
		return ctrl.Result{RequeueAfter: r.requeueDuration()}, nil
	}
	return ctrl.Result{}, nil
}

func (r *WorkerPoolReconciler) syncWorkerPoolRegistry(ctx context.Context, poolName, namespace string, assigned map[types.UID]int) error {
	store := r.Registry
	if store == nil {
		store = registry.NoopStore{}
	}
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(namespace), client.MatchingLabels{workerPoolLabel: poolName}); err != nil {
		return fmt.Errorf("list Worker Pods for Registry: %w", err)
	}
	record := registry.WorkerPoolRecord{WorkerPoolID: poolName}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.UID == "" || !pod.DeletionTimestamp.IsZero() {
			continue
		}
		state := pod.Annotations[workerStateAnnotation]
		if state == "" {
			state = workerStateNotReady
		}
		record.Pods = append(record.Pods, registry.WorkerPodRecord{
			Name: pod.Name, UID: string(pod.UID), State: state, AssignedRuntimes: assigned[pod.UID],
		})
	}
	if err := store.UpsertWorkerPool(ctx, record); err != nil {
		return fmt.Errorf("publish WorkerPool to Registry: %w", err)
	}
	return nil
}

type workerPoolState struct {
	ready                 int32
	active                int32
	idle                  int32
	draining              int32
	notReady              int32
	current               int32
	managerUnavailable    int32
	managerMismatch       int32
	activeRuntimes        int32
	availableRuntimeSlots int32
	cpuLimitMilli         int64
	memoryLimitBytes      int64
	changed               bool
	idlePods              []idleWorker
}

func managerCapacityMismatch(capacity manager.CapacityStatus, assigned int, poolLimit int32) bool {
	return capacity.ManagerState == manager.ManagerReady && !capacity.Draining && !capacity.ShuttingDown &&
		capacity.AvailableRuntimeSlots <= 0 && int32(assigned) < poolLimit
}

type idleWorker struct {
	pod   *corev1.Pod
	since time.Time
}

func assignedRuntimeCounts(runtimes []platformv1alpha1.AgentRuntime, poolName string) map[types.UID]int {
	counts := map[types.UID]int{}
	for i := range runtimes {
		runtimeObject := &runtimes[i]
		if (runtimeObject.Status.WorkerPoolRef == poolName || runtimeObject.Annotations[orphanBindingAnnotation] != "" && runtimeObject.Spec.WorkerPoolRef == poolName) && runtimeWorkerUID(runtimeObject) != "" &&
			runtimeOccupiesWorker(runtimeObject) {
			counts[runtimeWorkerUID(runtimeObject)]++
		}
	}
	return counts
}

func desiredWorkerPods(pool *platformv1alpha1.WorkerPool, active, demand int32) int32 {
	desired := active + pool.Spec.ScaleDownPolicy.MinIdlePods
	effectiveCapacity := int32(workerRuntimeLimit(
		pool.Spec.Capacity.MaxRuntimesPerPod,
		pool.Spec.ScaleUpPolicy.ThresholdPercent,
		100,
	))
	capacityRequired := (demand + effectiveCapacity - 1) / effectiveCapacity
	capacityRequired += pool.Spec.ScaleDownPolicy.MinIdlePods
	if desired < capacityRequired {
		desired = capacityRequired
	}
	if desired < pool.Spec.MinReplicas {
		desired = pool.Spec.MinReplicas
	}
	if desired > pool.Spec.MaxReplicas {
		desired = pool.Spec.MaxReplicas
	}
	return desired
}

func runningRuntimeDemand(runtimes []platformv1alpha1.AgentRuntime, poolName string) int32 {
	var demand int32
	for i := range runtimes {
		if runtimes[i].Spec.WorkerPoolRef == poolName &&
			(runtimes[i].DeletionTimestamp.IsZero() && runtimes[i].Spec.DesiredState == platformv1alpha1.RuntimeStateRunning ||
				(!runtimes[i].DeletionTimestamp.IsZero() || runtimes[i].Annotations[orphanBindingAnnotation] != "") && runtimeWorkerUID(&runtimes[i]) != "" && runtimeOccupiesWorker(&runtimes[i])) {
			demand++
		}
	}
	return demand
}

func (r *WorkerPoolReconciler) ensureWorkerServiceAccount(ctx context.Context, namespace string) error {
	serviceAccount := &corev1.ServiceAccount{}
	key := types.NamespacedName{Namespace: namespace, Name: workerServiceAccount}
	if err := r.Get(ctx, key, serviceAccount); err == nil {
		return nil
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get Worker ServiceAccount: %w", err)
	}
	serviceAccount = &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: workerServiceAccount, Namespace: namespace}}
	if err := r.Create(ctx, serviceAccount); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create Worker ServiceAccount: %w", err)
	}
	return nil
}

func (r *WorkerPoolReconciler) ensureWorkloadNamespace(ctx context.Context, name string) error {
	namespace := &corev1.Namespace{}
	if err := r.Get(ctx, types.NamespacedName{Name: name}, namespace); err == nil {
		return nil
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get workload Namespace: %w", err)
	}
	namespace = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:   name,
		Labels: map[string]string{"app.kubernetes.io/managed-by": "mboxplatform"},
	}}
	if err := r.Create(ctx, namespace); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create workload Namespace: %w", err)
	}
	return nil
}

func (r *WorkerPoolReconciler) workerPod(pool *platformv1alpha1.WorkerPool) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	if pool.Spec.PodTemplate != nil {
		template := pool.Spec.PodTemplate.DeepCopy()
		pod.ObjectMeta = template.ObjectMeta
		pod.Spec = template.Spec
	}
	pod.Name = ""
	pod.GenerateName = pool.Name + "-"
	pod.Namespace = r.workloadNamespace()
	pod.ResourceVersion = ""
	pod.UID = ""
	pod.Labels = copyStringMap(pod.Labels)
	pod.Labels[workerPoolLabel] = pool.Name
	pod.Labels["app.kubernetes.io/name"] = "mbox-worker"
	pod.Labels["app.kubernetes.io/managed-by"] = "mboxplatform"
	pod.Annotations = copyStringMap(pod.Annotations)
	pod.Annotations[workerStateAnnotation] = workerStateNotReady
	pod.Annotations[workerSpecHashAnnotation] = strconv.FormatInt(pool.Generation, 10)
	pod.Spec.RestartPolicy = corev1.RestartPolicyAlways
	pod.Spec.ServiceAccountName = workerServiceAccount
	pod.Spec.AutomountServiceAccountToken = boolPointer(false)
	if pod.Spec.SecurityContext == nil {
		pod.Spec.SecurityContext = &corev1.PodSecurityContext{}
	}
	pod.Spec.SecurityContext.RunAsNonRoot = boolPointer(true)
	pod.Spec.SecurityContext.SeccompProfile = &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}
	pod.Spec.Containers = ensureWorkerContainer(
		pod.Spec.Containers,
		managerContainer(pool.Spec.ManagerImage, pool.Spec.Capacity.MaxRuntimesPerPod),
	)
	pod.Spec.Containers = ensureWorkerContainer(pod.Spec.Containers, nginxContainer(pool.Spec.NginxImage))
	if err := controllerutil.SetControllerReference(pool, pod, r.Scheme); err != nil {
		return nil, fmt.Errorf("set Worker Pod owner: %w", err)
	}
	return pod, nil
}

func managerContainer(image string, maxRuntimesPerPod int32) corev1.Container {
	runtimeLimit := strconv.FormatInt(int64(maxRuntimesPerPod), 10)
	return corev1.Container{
		Name: managerContainerName, Image: image,
		Env: []corev1.EnvVar{
			{Name: "MBOX_MANAGER_MAX_ACTIVE_RUNTIMES", Value: runtimeLimit},
			{Name: "MBOX_MANAGER_MAX_ACTIVE_RUNTIMES_PER_AGENT", Value: runtimeLimit},
		},
		Ports: []corev1.ContainerPort{{Name: "manager", ContainerPort: 8080}},
		ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
			Path: "/internal/healthz", Port: intstr.FromInt32(8080),
		}}, InitialDelaySeconds: 2, PeriodSeconds: 5},
		LivenessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
			Path: "/internal/healthz", Port: intstr.FromInt32(8080),
		}}, InitialDelaySeconds: 5, PeriodSeconds: 10},
		SecurityContext: restrictedContainerSecurityContext(),
	}
}

func nginxContainer(image string) corev1.Container {
	return corev1.Container{
		Name: nginxContainerName, Image: image,
		Ports: []corev1.ContainerPort{{Name: "data", ContainerPort: 8090}},
		ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{
			Port: intstr.FromInt32(8090),
		}}, InitialDelaySeconds: 2, PeriodSeconds: 5},
		LivenessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{
			Port: intstr.FromInt32(8090),
		}}, InitialDelaySeconds: 5, PeriodSeconds: 10},
		SecurityContext: restrictedContainerSecurityContext(),
	}
}

func restrictedContainerSecurityContext() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: boolPointer(false),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}
}

func ensureWorkerContainer(containers []corev1.Container, desired corev1.Container) []corev1.Container {
	for i := range containers {
		if containers[i].Name == desired.Name {
			containers[i].Image = desired.Image
			containers[i].Env = mergeContainerEnvironment(containers[i].Env, desired.Env)
			if len(containers[i].Ports) == 0 {
				containers[i].Ports = desired.Ports
			}
			if containers[i].ReadinessProbe == nil {
				containers[i].ReadinessProbe = desired.ReadinessProbe
			}
			if containers[i].LivenessProbe == nil {
				containers[i].LivenessProbe = desired.LivenessProbe
			}
			if containers[i].SecurityContext == nil {
				containers[i].SecurityContext = desired.SecurityContext
			}
			return containers
		}
	}
	return append(containers, desired)
}

func mergeContainerEnvironment(current, required []corev1.EnvVar) []corev1.EnvVar {
	result := append([]corev1.EnvVar(nil), current...)
	for i := range required {
		found := false
		for j := range result {
			if result[j].Name == required[i].Name {
				result[j] = required[i]
				found = true
				break
			}
		}
		if !found {
			result = append(result, required[i])
		}
	}
	return result
}

func workerPodMatchesPool(pod *corev1.Pod, pool *platformv1alpha1.WorkerPool) bool {
	return containerImage(pod.Spec.Containers, managerContainerName) == pool.Spec.ManagerImage &&
		containerImage(pod.Spec.Containers, nginxContainerName) == pool.Spec.NginxImage &&
		pod.Annotations[workerSpecHashAnnotation] == strconv.FormatInt(pool.Generation, 10)
}

func containerImage(containers []corev1.Container, name string) string {
	for i := range containers {
		if containers[i].Name == name {
			return containers[i].Image
		}
	}
	return ""
}

func podReady(pod *corev1.Pod) bool {
	if pod.Status.PodIP == "" {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func workerIdleSince(pod *corev1.Pod) time.Time {
	value := pod.Annotations[workerIdleSinceAnnotation]
	if value == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}
	}
	return parsed
}

func (r *WorkerPoolReconciler) patchWorkerState(ctx context.Context, pod *corev1.Pod, state string, idleSince *time.Time) error {
	currentState := pod.Annotations[workerStateAnnotation]
	currentIdle := pod.Annotations[workerIdleSinceAnnotation]
	desiredIdle := ""
	if idleSince != nil {
		desiredIdle = idleSince.UTC().Format(time.RFC3339)
	}
	if currentState == state && currentIdle == desiredIdle {
		return nil
	}
	base := pod.DeepCopy()
	pod.Annotations = copyStringMap(pod.Annotations)
	pod.Annotations[workerStateAnnotation] = state
	if desiredIdle == "" {
		delete(pod.Annotations, workerIdleSinceAnnotation)
	} else {
		pod.Annotations[workerIdleSinceAnnotation] = desiredIdle
	}
	if err := r.Patch(ctx, pod, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("patch Worker Pod %q state: %w", pod.Name, err)
	}
	return nil
}

func (r *WorkerPoolReconciler) updateWorkerPoolStatus(ctx context.Context, name string, state workerPoolState) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &platformv1alpha1.WorkerPool{}
		if err := r.Get(ctx, types.NamespacedName{Name: name}, latest); err != nil {
			return err
		}
		latest.Status.ReadyPods = state.ready
		latest.Status.ActivePods = state.active
		latest.Status.IdlePods = state.idle
		latest.Status.DrainingPods = state.draining
		latest.Status.NotReadyPods = state.notReady
		latest.Status.ConfiguredRuntimeLimit = state.ready * latest.Spec.Capacity.MaxRuntimesPerPod
		latest.Status.ActiveRuntimes = state.activeRuntimes
		latest.Status.AvailableRuntimeSlots = state.availableRuntimeSlots
		if r.ManagerFactory == nil {
			latest.Status.AvailableRuntimeSlots = max(
				latest.Status.ConfiguredRuntimeLimit-state.activeRuntimes, 0,
			)
		}
		latest.Status.CPULimitMilli = state.cpuLimitMilli
		latest.Status.MemoryLimitBytes = state.memoryLimitBytes
		latest.Status.ObservedGeneration = latest.Generation
		available := state.ready >= latest.Spec.MinReplicas
		status := metav1.ConditionFalse
		reason := "MinimumWorkersUnavailable"
		if available {
			status = metav1.ConditionTrue
			reason = "WorkersAvailable"
		}
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type: "Available", Status: status, ObservedGeneration: latest.Generation, Reason: reason,
			Message: fmt.Sprintf("Ready=%d Active=%d Idle=%d Draining=%d NotReady=%d",
				state.ready, state.active, state.idle, state.draining, state.notReady),
		})
		capacityStatus := metav1.ConditionTrue
		capacityReason := "ManagerCapacityConsistent"
		capacityMessage := "All ready Worker Managers report capacity consistent with Runtime reservations"
		if state.managerUnavailable > 0 {
			capacityStatus = metav1.ConditionFalse
			capacityReason = "ManagerCapacityUnavailable"
			capacityMessage = fmt.Sprintf("Capacity checks failed for %d ready Worker Managers", state.managerUnavailable)
		} else if state.managerMismatch > 0 {
			capacityStatus = metav1.ConditionFalse
			capacityReason = "ManagerCapacityMismatch"
			capacityMessage = fmt.Sprintf("%d ready Worker Managers report no slots while CR reservations remain below the pool limit", state.managerMismatch)
		}
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type: "CapacityHealthy", Status: capacityStatus, ObservedGeneration: latest.Generation,
			Reason: capacityReason, Message: capacityMessage,
		})
		return r.Status().Update(ctx, latest)
	})
}

func copyStringMap(source map[string]string) map[string]string {
	result := make(map[string]string, len(source)+3)
	maps.Copy(result, source)
	return result
}

func boolPointer(value bool) *bool { return &value }

func (r *WorkerPoolReconciler) workloadNamespace() string {
	if r.WorkloadNamespace != "" {
		return r.WorkloadNamespace
	}
	return defaultWorkloadNamespace
}

func (r *WorkerPoolReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *WorkerPoolReconciler) requeueDuration() time.Duration {
	if r.RequeueAfter > 0 {
		return r.RequeueAfter
	}
	return defaultWorkerRequeue
}

// SetupWithManager sets up the controller with the Manager.
func (r *WorkerPoolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&platformv1alpha1.WorkerPool{}).
		Owns(&corev1.Pod{}).
		Watches(&platformv1alpha1.AgentRuntime{}, handler.EnqueueRequestsFromMapFunc(
			func(_ context.Context, object client.Object) []reconcile.Request {
				runtimeObject, ok := object.(*platformv1alpha1.AgentRuntime)
				if !ok || runtimeObject.Spec.WorkerPoolRef == "" {
					return nil
				}
				return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: runtimeObject.Spec.WorkerPoolRef}}}
			},
		)).
		Named("workerpool").
		Complete(r)
}
