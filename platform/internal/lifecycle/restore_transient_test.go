package lifecycle

import (
	"context"
	"fmt"
	"strings"
	"testing"

	platform "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type transientRestoreClient struct {
	client.Client
	failure string
	failed  bool
}

func (c *transientRestoreClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	_, agent := obj.(*platform.Agent)
	_, revision := obj.(*platform.AgentRevision)
	if !c.failed && ((c.failure == "get-agent" && agent) || (c.failure == "get-revision" && revision)) {
		c.failed = true
		return apierrors.NewTimeoutError("temporary API read timeout", 1)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *transientRestoreClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	options := &client.ListOptions{}
	options.ApplyOptions(opts)
	inventory := options.LabelSelector == nil || options.LabelSelector.Empty()
	if _, ok := list.(*platform.AgentRuntimeList); ok && inventory && c.failure == "list-runtimes" && !c.failed {
		c.failed = true
		return apierrors.NewServiceUnavailable("temporary inventory outage")
	}
	return c.Client.List(ctx, list, opts...)
}

func (c *transientRestoreClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	_, agent := obj.(*platform.Agent)
	_, runtime := obj.(*platform.AgentRuntime)
	if !c.failed && ((c.failure == "patch-agent" && agent) || (c.failure == "start-runtime" && runtime)) {
		c.failed = true
		return fmt.Errorf("temporary API connection reset")
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestRestoreTransientFailuresRetainStageAndResume(t *testing.T) {
	for _, tc := range []struct{ phase, failure string }{
		{"Pending", "get-agent"},
		{"Pending", "patch-agent"},
		{"WaitingReady", "list-runtimes"},
		{"WaitingReady", "get-revision"},
		{"WaitingReady", "start-runtime"},
		{"WaitingReady", "patch-agent"},
	} {
		t.Run(tc.phase+"/"+tc.failure, func(t *testing.T) {
			ctx := context.Background()
			c, processor, operation := newAgentOperationProcessorTest(t, platform.AgentRuntimeActionStop, "force")
			operation.OperationType, operation.Phase = "Restore", tc.phase
			if err := (&Handler{Client: c}).saveAgentLifecycleOperation(ctx, operation, false); err != nil {
				t.Fatal(err)
			}
			agent := &platform.Agent{}
			if err := c.Get(ctx, client.ObjectKey{Name: operation.AgentID}, agent); err != nil {
				t.Fatal(err)
			}
			agent.Spec.ServingState = platform.ServingStateOffline
			agent.Spec.Revisions[0].TrafficWeight = 0
			agent.Annotations[agentLifecycleOperationType] = "Restore"
			if err := c.Update(ctx, agent); err != nil {
				t.Fatal(err)
			}
			agent.Status.LifecycleStatus = platform.AgentLifecycleOffline
			agent.Status.OfflineSnapshot = &platform.AgentOfflineSnapshot{
				RuntimeState: platform.RuntimeStateRunning,
				Revisions:    []platform.AgentOfflineRevisionSnapshot{{RevisionRef: "rev-lifecycle", Replicas: 1, TrafficWeight: 100}},
			}
			if err := c.Status().Update(ctx, agent); err != nil {
				t.Fatal(err)
			}
			if tc.failure == "start-runtime" {
				runtime := &platform.AgentRuntime{}
				if err := c.Get(ctx, client.ObjectKey{Name: "rt-lifecycle"}, runtime); err != nil {
					t.Fatal(err)
				}
				runtime.Spec.DesiredState = platform.RuntimeStateStopped
				if err := c.Update(ctx, runtime); err != nil {
					t.Fatal(err)
				}
			}
			fault := &transientRestoreClient{Client: c, failure: tc.failure}
			processor.Client, processor.APIReader = fault, fault
			processAgentOperation(t, processor, 1)
			observed := loadAgentLifecycleOperationForTest(t, c, operation.ID)
			if !fault.failed || observed.Phase != tc.phase || observed.FinishedAt != nil || len(observed.FailedResources) > 0 ||
				len(observed.PendingResources) == 0 || !strings.Contains(observed.Message, "retry pending") {
				t.Fatalf("transient error ended restore or lost diagnostics: %+v, injected=%v", observed, fault.failed)
			}
			if err := c.Get(ctx, client.ObjectKey{Name: agent.Name}, agent); err != nil {
				t.Fatal(err)
			}
			if agent.Status.LifecycleStatus == platform.AgentLifecycleFailed || agent.Annotations[agentLifecycleOperationID] != operation.ID {
				t.Fatal("transient error released ownership or failed the Agent")
			}
			// A freshly constructed processor continues the same saved operation.
			restarted := &AgentLifecycleProcessor{Client: c, APIReader: c, Routing: processor.Routing, Now: processor.Now}
			processAgentOperation(t, restarted, 1)
			resumed := loadAgentLifecycleOperationForTest(t, c, operation.ID)
			if resumed.Phase == tc.phase {
				// Starting a stopped Runtime first persists its desired state;
				// readiness is recomputed from the fresh inventory next pass.
				processAgentOperation(t, restarted, 1)
				resumed = loadAgentLifecycleOperationForTest(t, c, operation.ID)
			}
			if resumed.Phase == tc.phase || operationTerminal(resumed.Phase) || len(resumed.PendingResources) != 0 {
				t.Fatalf("restore did not resume after transient recovery: %+v", resumed)
			}
		})
	}
}

func TestRestoreMissingAgentIsSuperseded(t *testing.T) {
	c, processor, operation := newAgentOperationProcessorTest(t, platform.AgentRuntimeActionKeep, "force")
	operation.OperationType = "Restore"
	if err := (&Handler{Client: c}).saveAgentLifecycleOperation(context.Background(), operation, false); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(context.Background(), &platform.Agent{ObjectMeta: metav1.ObjectMeta{Name: operation.AgentID}}); err != nil {
		t.Fatal(err)
	}
	processAgentOperation(t, processor, 1)
	if observed := loadAgentLifecycleOperationForTest(t, c, operation.ID); observed.Phase != "Superseded" {
		t.Fatalf("missing Agent restore was not superseded: %+v", observed)
	}
}

func TestRestoreMissingSnapshotStillFails(t *testing.T) {
	ctx := context.Background()
	c, processor, operation := newAgentOperationProcessorTest(t, platform.AgentRuntimeActionKeep, "force")
	operation.OperationType = "Restore"
	if err := (&Handler{Client: c}).saveAgentLifecycleOperation(ctx, operation, false); err != nil {
		t.Fatal(err)
	}
	agent := &platform.Agent{}
	if err := c.Get(ctx, client.ObjectKey{Name: operation.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	agent.Spec.ServingState = platform.ServingStateOffline
	agent.Annotations[agentLifecycleOperationType] = "Restore"
	if err := c.Update(ctx, agent); err != nil {
		t.Fatal(err)
	}
	agent.Status.LifecycleStatus = platform.AgentLifecycleOffline
	agent.Status.OfflineSnapshot = nil
	if err := c.Status().Update(ctx, agent); err != nil {
		t.Fatal(err)
	}
	processAgentOperation(t, processor, 1)
	if observed := loadAgentLifecycleOperationForTest(t, c, operation.ID); observed.Phase != "Failed" || !strings.Contains(observed.Message, "no offline restore snapshot") {
		t.Fatalf("invalid restore was retried instead of failed: %+v", observed)
	}
}
