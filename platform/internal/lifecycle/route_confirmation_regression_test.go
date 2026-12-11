package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	platform "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/registry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type rejectRevisionIntentClient struct{ client.Client }

func (c *rejectRevisionIntentClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*platform.AgentRevision); ok {
		return fmt.Errorf("injected revision intent persistence failure")
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestConfirmedTrafficDoesNotFailWhenCleanupIntentCannotBeWritten(t *testing.T) {
	ctx := context.Background()
	h, agent, read := trafficFixture(t)
	operation := &TrafficUpdate{
		Revisions: []revisionTrafficTarget{
			{Version: "V1", ZeroTrafficAction: "delete"},
			{Version: "V2", TrafficWeight: 100, RuntimeReplicas: 1, ZeroTrafficAction: "keep"},
		},
		Phase: "ConfirmingRouting", StartedAt: time.Now().Add(-10 * time.Minute),
	}
	agent.Spec.Revisions[0].TrafficWeight = 0
	agent.Spec.Revisions[1].TrafficWeight = 100
	agent.Spec.Revisions[1].Replicas = 1
	payload, _ := json.Marshal(operation)
	agent.Annotations = map[string]string{trafficUpdateAnnotation: string(payload)}
	if err := h.Client.Update(ctx, agent); err != nil {
		t.Fatal(err)
	}
	h.Client = &rejectRevisionIntentClient{Client: h.Client}
	processor := &TrafficUpdateProcessor{Handler: h}
	for i := 0; i < 3; i++ {
		if err := processor.Process(ctx); err != nil {
			t.Fatal(err)
		}
		observed, err := readTrafficUpdate(read())
		if err != nil || !observed.RoutingConfirmed || observed.Phase != "ApplyingRuntimeIntents" {
			t.Fatalf("confirmed publication was revoked: %+v, err=%v", observed, err)
		}
	}
}

func TestRoutingConfirmationRequiresSuccessfulReadback(t *testing.T) {
	h, agent, _ := trafficFixture(t)
	store := h.Store.(*fakeLifecycleStore)
	store.routingErr = fmt.Errorf("Registry readback unavailable")
	if err := registry.PublishAndConfirmAgentRouting(context.Background(), h.Client, store, agent); err == nil {
		t.Fatal("routing confirmation succeeded without readback")
	}
}
