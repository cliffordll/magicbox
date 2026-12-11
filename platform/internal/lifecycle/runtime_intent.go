package lifecycle

import (
	"context"
	"fmt"
	platform "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Persist intent before touching desiredState; retries repair a partial write.
func (h *Handler) persistRuntimeStateIntent(ctx context.Context, runtime *platform.AgentRuntime, state platform.RuntimeState) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		revision := &platform.AgentRevision{}
		if err := h.agentDeletionReader().Get(ctx, client.ObjectKey{Name: runtime.Spec.RevisionRef}, revision); err != nil {
			return err
		}
		conflict := func(message string) error {
			return apierrors.NewConflict(platform.GroupVersion.WithResource("agentruntimes").GroupResource(), runtime.Name, fmt.Errorf("%s", message))
		}
		if revision.Spec.AgentRef != runtime.Spec.AgentRef {
			return conflict("runtime_revision_agent_mismatch")
		}
		if !runtime.DeletionTimestamp.IsZero() || revision.Spec.ZeroTrafficAction == platform.AgentRevisionZeroTrafficActionDelete {
			return conflict("runtime_delete_already_requested")
		}
		base := revision.DeepCopy()
		actions := make([]platform.AgentRevisionRuntimeTarget, 0, len(revision.Spec.RuntimeActions)+1)
		for _, action := range revision.Spec.RuntimeActions {
			if action.RuntimeRef != runtime.Name {
				actions = append(actions, action)
				continue
			}
			if action.Action == platform.AgentRevisionRuntimeActionDelete {
				return conflict("runtime_delete_already_requested")
			}
		}
		if state == platform.RuntimeStateStopped {
			actions = append(actions, platform.AgentRevisionRuntimeTarget{RuntimeRef: runtime.Name, Action: platform.AgentRevisionRuntimeActionStop})
		} else if state == platform.RuntimeStateRunning && revision.Spec.ZeroTrafficAction == platform.AgentRevisionZeroTrafficActionStop {
			return conflict("revision_stopped_use_traffic_update")
		}
		revision.Spec.RuntimeActions = actions
		return h.Client.Patch(ctx, revision, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	})
}
