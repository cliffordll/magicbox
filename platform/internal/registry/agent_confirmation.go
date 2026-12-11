package registry

import (
	"context"
	"fmt"
	"slices"

	platform "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// PublishAndConfirmAgentRouting succeeds only after the routing store returns
// the same Agent, serving state and revision weights that were published.
func PublishAndConfirmAgentRouting(ctx context.Context, reader client.Reader, store AgentRoutingStore, agent *platform.Agent) error {
	if store == nil {
		return fmt.Errorf("agent routing store unavailable")
	}
	desired, err := BuildAgentRouting(ctx, reader, agent, false)
	if err != nil {
		return err
	}
	if err := store.UpsertAgent(ctx, desired); err != nil {
		return fmt.Errorf("publish Agent routing: %w", err)
	}
	observed, err := store.GetAgentRouting(ctx, agent.Name)
	if err != nil {
		return fmt.Errorf("confirm Agent routing: %w", err)
	}
	if observed.AgentID != desired.AgentID || observed.ServingState != desired.ServingState || !slices.Equal(observed.Revisions, desired.Revisions) {
		return fmt.Errorf("agent_routing_unconfirmed")
	}
	return nil
}
