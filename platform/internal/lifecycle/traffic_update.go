package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"time"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/registry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const trafficUpdateAnnotation = "platform.mbox.local/traffic-update"

// TrafficUpdate is durable on the Agent, so a controller restart resumes the same stage.
// RoutingConfirmed is the publish success boundary; cleanup may continue afterwards.
type TrafficUpdate struct {
	Revisions        []revisionTrafficTarget `json:"revisions"`
	Phase            string                  `json:"phase"`
	FailedStage      string                  `json:"failed_stage,omitempty"`
	Error            string                  `json:"error,omitempty"`
	RoutingConfirmed bool                    `json:"routing_confirmed"`
	StartedAt        time.Time               `json:"started_at"`
	Actor            string                  `json:"actor,omitempty"`
}

func readTrafficUpdate(agent *platformv1alpha1.Agent) (*TrafficUpdate, error) {
	data := agent.Annotations[trafficUpdateAnnotation]
	if data == "" {
		return nil, nil
	}
	var operation TrafficUpdate
	if err := json.Unmarshal([]byte(data), &operation); err != nil {
		return nil, err
	}
	return &operation, nil
}

func trafficUpdateBlocksAgent(agent *platformv1alpha1.Agent) bool {
	op, err := readTrafficUpdate(agent)
	return err != nil || (op != nil && op.Phase != "Complete" && op.Phase != "Failed" &&
		(!op.RoutingConfirmed || op.Phase == "ApplyingRuntimeIntents"))
}

func (h *Handler) acceptTrafficUpdate(w http.ResponseWriter, request *http.Request, agent *platformv1alpha1.Agent, input updateRevisionTrafficRequest, actor string) {
	current, err := readTrafficUpdate(agent)
	if err != nil {
		writeError(w, 409, "invalid_traffic_update_state")
		return
	}
	same := current != nil && current.Phase != "Failed" && reflect.DeepEqual(current.Revisions, input.Revisions)
	if same && current.RoutingConfirmed {
		valid, err := h.trafficTargetsCurrent(request.Context(), agent, current)
		if err != nil {
			h.writeLifecycleError(w, err)
			return
		}
		same = valid
	}
	if same {
		writeJSON(w, http.StatusAccepted, map[string]any{"agent_id": agent.Name, "accepted": true, "traffic_update": current})
		return
	}

	if trafficUpdateBlocksAgent(agent) {
		writeError(w, 409, "traffic_update_in_progress")
		return
	}
	op := &TrafficUpdate{Revisions: input.Revisions, Phase: "Prewarming", StartedAt: time.Now().UTC(), Actor: actor}
	base := agent.DeepCopy()
	if agent.Annotations == nil {
		agent.Annotations = map[string]string{}
	}
	data, _ := json.Marshal(op)
	agent.Annotations[trafficUpdateAnnotation] = string(data)
	if err := h.Client.Patch(request.Context(), agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		h.writeLifecycleError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"agent_id": agent.Name, "accepted": true, "traffic_update": op})
}

func (h *Handler) trafficTargetsCurrent(ctx context.Context, agent *platformv1alpha1.Agent, op *TrafficUpdate) (bool, error) {
	if agent.Spec.ServingState != platformv1alpha1.ServingStateOnline || agent.Spec.RuntimeState != platformv1alpha1.RuntimeStateRunning || agent.Annotations[agentLifecycleOperationID] != "" {
		return false, nil
	}
	revisions := &platformv1alpha1.AgentRevisionList{}
	if err := h.agentDeletionReader().List(ctx, revisions); err != nil {
		return false, err
	}
	byVersion := map[string]string{}
	for _, revision := range revisions.Items {
		if revision.Spec.AgentRef == agent.Name {
			byVersion[canonicalVersion(revision.Spec.Version)] = revision.Name
		}
	}
	current := map[string]platformv1alpha1.AgentRevisionTarget{}
	for _, target := range agent.Spec.Revisions {
		current[target.RevisionRef] = target
	}
	for _, requested := range op.Revisions {
		target, found := current[byVersion[canonicalVersion(requested.Version)]]
		if !found || target.TrafficWeight != requested.TrafficWeight || target.Replicas != requested.RuntimeReplicas {
			return false, nil
		}
	}
	store, ok := h.Store.(registry.AgentRoutingStore)
	if !ok {
		return false, fmt.Errorf("agent routing store unavailable")
	}
	desired, err := registry.BuildAgentRouting(ctx, h.agentDeletionReader(), agent, false)
	if err != nil {
		return false, err
	}
	observed, err := store.GetAgentRouting(ctx, agent.Name)
	return err == nil && observed.AgentID == desired.AgentID && observed.ServingState == desired.ServingState && slices.Equal(observed.Revisions, desired.Revisions), err
}

// TrafficUpdateProcessor runs only on the elected leader. Each stage is idempotent.
type TrafficUpdateProcessor struct {
	Handler  *Handler
	Interval time.Duration
}

func (p *TrafficUpdateProcessor) NeedLeaderElection() bool { return true }
func (p *TrafficUpdateProcessor) Start(ctx context.Context) error {
	interval := p.Interval
	if interval <= 0 {
		interval = 2 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := p.Process(ctx); err != nil {
			logf.FromContext(ctx).Error(err, "Could not advance traffic updates")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
func (p *TrafficUpdateProcessor) Process(ctx context.Context) error {
	var agents platformv1alpha1.AgentList
	reader := p.Handler.agentDeletionReader()
	if err := reader.List(ctx, &agents); err != nil {
		return err
	}
	var failures []error
	for i := range agents.Items {
		agent := &agents.Items[i]
		op, err := readTrafficUpdate(agent)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		if op == nil || op.Phase == "Complete" || op.Phase == "Failed" {
			continue
		}
		// Offline and full deletion take ownership after routing has been confirmed.
		if !agent.DeletionTimestamp.IsZero() || agent.Annotations[agentLifecycleOperationID] != "" {
			continue
		}
		stage := op.Phase
		err = p.advance(ctx, agent, op)
		if err != nil {
			op.FailedStage, op.Error = stage, err.Error()
			// Cleanup retries indefinitely and never revokes a confirmed publication.
			// After weights may have been written, a transport/persistence error
			// is an unknown outcome, not proof that routing failed. Keep confirming.
			if !op.RoutingConfirmed && (stage == "Prewarming" || stage == "WaitingReady") && time.Since(op.StartedAt) > 5*time.Minute {
				op.Phase = "Failed"
			}
		} else {
			op.FailedStage, op.Error = "", ""
		}
		if err == nil && op.Phase == "WaitingReady" && time.Since(op.StartedAt) > 5*time.Minute {
			op.FailedStage, op.Error, op.Phase = "WaitingReady", "target Runtime readiness timed out", "Failed"
		}
		if saveErr := p.save(ctx, agent, op); saveErr != nil {
			failures = append(failures, saveErr)
		}
	}
	return errors.Join(failures...)
}

func (p *TrafficUpdateProcessor) save(ctx context.Context, agent *platformv1alpha1.Agent, op *TrafficUpdate) error {
	latest := &platformv1alpha1.Agent{}
	if err := p.Handler.agentDeletionReader().Get(ctx, client.ObjectKeyFromObject(agent), latest); err != nil {
		return err
	}
	current, err := readTrafficUpdate(latest)
	if err != nil {
		return err
	}
	if latest.UID != agent.UID || current == nil || !current.StartedAt.Equal(op.StartedAt) {
		return fmt.Errorf("traffic update changed concurrently")
	}
	base := latest.DeepCopy()
	data, _ := json.Marshal(op)
	latest.Annotations[trafficUpdateAnnotation] = string(data)
	return p.Handler.Client.Patch(ctx, latest, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

func (p *TrafficUpdateProcessor) advance(ctx context.Context, agent *platformv1alpha1.Agent, op *TrafficUpdate) error {
	h := p.Handler
	reader := h.agentDeletionReader()
	targets := map[string]revisionTrafficTarget{}
	revisions := map[string]*platformv1alpha1.AgentRevision{}
	var list platformv1alpha1.AgentRevisionList
	if err := reader.List(ctx, &list); err != nil {
		return err
	}
	for i := range list.Items {
		revision := &list.Items[i]
		if revision.Spec.AgentRef != agent.Name {
			continue
		}
		revisions[revision.Name] = revision
		for _, requested := range op.Revisions {
			if canonicalVersion(requested.Version) == canonicalVersion(revision.Spec.Version) {
				targets[revision.Name] = requested
			}
		}
	}
	for _, target := range agent.Spec.Revisions {
		if revisions[target.RevisionRef] == nil {
			return fmt.Errorf("Revision %s not found", target.RevisionRef)
		}
	}
	switch op.Phase {
	case "Prewarming":
		// Do not lower old replica targets or modify existing route weights here.
		base := agent.DeepCopy()
		for i := range agent.Spec.Revisions {
			target := &agent.Spec.Revisions[i]
			requested := targets[target.RevisionRef]
			if requested.TrafficWeight <= 0 {
				continue
			}
			revision := revisions[target.RevisionRef]
			if revision.Spec.ZeroTrafficAction == platformv1alpha1.AgentRevisionZeroTrafficActionDelete {
				return fmt.Errorf("revision_delete_already_requested")
			}
			target.Replicas = max(target.Replicas, requested.RuntimeReplicas)
		}
		if err := h.Client.Patch(ctx, agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		for revisionID, requested := range targets {
			revision := revisions[revisionID]
			if requested.TrafficWeight > 0 && revision.Spec.ZeroTrafficAction == platformv1alpha1.AgentRevisionZeroTrafficActionStop {
				base := revision.DeepCopy()
				revision.Spec.ZeroTrafficAction = platformv1alpha1.AgentRevisionZeroTrafficActionKeep
				if err := h.Client.Patch(ctx, revision, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
					return err
				}
			}
		}
		op.Phase = "WaitingReady"
	case "WaitingReady":
		active := map[string]revisionTrafficTarget{}
		for id, target := range targets {
			if target.TrafficWeight > 0 {
				active[id] = target
			}
		}
		ready, err := h.revisionTargetsReadyForActivation(ctx, agent.Name, active)
		if err != nil {
			return err
		}
		if ready {
			op.Phase = "SwitchingRouting"
		}
	case "SwitchingRouting":
		active := map[string]revisionTrafficTarget{}
		for id, target := range targets {
			if target.TrafficWeight > 0 {
				active[id] = target
			}
		}
		ready, err := h.revisionTargetsReadyForActivation(ctx, agent.Name, active)
		if err != nil {
			return err
		}
		if !ready {
			op.Phase = "WaitingReady"
			return nil
		}
		base := agent.DeepCopy()
		total := int32(0)
		for i := range agent.Spec.Revisions {
			target := &agent.Spec.Revisions[i]
			target.TrafficWeight = targets[target.RevisionRef].TrafficWeight
			total += target.TrafficWeight
		}
		if total == 100 {
			agent.Spec.ServingState = platformv1alpha1.ServingStateOnline
		}
		if err := h.Client.Patch(ctx, agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		op.Phase = "ConfirmingRouting"
	case "ConfirmingRouting":
		store, ok := h.Store.(registry.AgentRoutingStore)
		if !ok {
			return fmt.Errorf("agent routing store unavailable")
		}
		if err := registry.PublishAndConfirmAgentRouting(ctx, reader, store, agent); err != nil {
			return err
		}
		// The accepted operation already durably contains all cleanup targets.
		// Save route success in a separate pass before touching cleanup resources.
		op.RoutingConfirmed = true
		op.Phase = "ApplyingRuntimeIntents"
	case "ApplyingRuntimeIntents":
		// Do not allow another update to overwrite this durable cleanup handoff.
		// Failures here never revoke the already confirmed publication.
		if err := h.persistRevisionTrafficActions(ctx, agent, revisions, targets); err != nil {
			return err
		}
		base := agent.DeepCopy()
		for i := range agent.Spec.Revisions {
			agent.Spec.Revisions[i].Replicas = targets[agent.Spec.Revisions[i].RevisionRef].RuntimeReplicas
		}
		releasePublishVersion(agent)
		if err := h.Client.Patch(ctx, agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		if agent.Spec.ServingState == platformv1alpha1.ServingStateOnline && agent.Status.LifecycleStatus != platformv1alpha1.AgentLifecycleOnline {
			base := agent.DeepCopy()
			agent.Status.LifecycleStatus = platformv1alpha1.AgentLifecycleOnline
			if err := h.Client.Status().Patch(ctx, agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
				return err
			}
		}
		op.Phase = "CleaningRuntimes"
	case "CleaningRuntimes":
		var runtimes platformv1alpha1.AgentRuntimeList
		if err := reader.List(ctx, &runtimes); err != nil {
			return err
		}
		for _, runtime := range runtimes.Items {
			if runtime.Spec.AgentRef != agent.Name {
				continue
			}
			target, exists := targets[runtime.Spec.RevisionRef]
			if !exists {
				target.ZeroTrafficAction = "delete"
			}
			if target.TrafficWeight > 0 || target.ZeroTrafficAction == "keep" {
				continue
			}
			if target.ZeroTrafficAction == "delete" || runtime.Status.Phase != platformv1alpha1.AgentRuntimePhaseStopped {
				if runtime.Status.LastError != "" {
					return fmt.Errorf("Runtime %s: %s", runtime.Name, runtime.Status.LastError)
				}
				return nil
			}
		}
		op.Phase = "Complete"
	default:
		return fmt.Errorf("unknown traffic update phase %s", op.Phase)
	}
	return nil
}
