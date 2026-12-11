package controller

import (
	"context"
	platform "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"testing"
)

func TestRuntimeIntentPreservesStopAcrossControllerRestart(t *testing.T) {
	for _, globalStop := range []bool{false, true} {
		t.Run(map[bool]string{false: "single-runtime", true: "agent-stopped"}[globalStop], func(t *testing.T) {
			ctx := context.Background()
			scheme := runtime.NewScheme()
			platform.AddToScheme(scheme)
			agent := &platform.Agent{ObjectMeta: metav1.ObjectMeta{Name: "ag-intent"}, Spec: platform.AgentSpec{RuntimeState: platform.RuntimeStateRunning, Revisions: []platform.AgentRevisionTarget{{RevisionRef: "rev-intent", Replicas: 1, TrafficWeight: 100}}}}
			revision := &platform.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-intent"}, Spec: platform.AgentRevisionSpec{AgentRef: agent.Name}}
			rt := &platform.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "rt-intent"}, Spec: platform.AgentRuntimeSpec{AgentRef: agent.Name, RevisionRef: revision.Name, DesiredState: platform.RuntimeStateStopped}}
			if globalStop {
				agent.Spec.RuntimeState = platform.RuntimeStateStopped
				agent.Spec.Revisions[0].TrafficWeight = 0
			} else {
				revision.Spec.RuntimeActions = []platform.AgentRevisionRuntimeTarget{{RuntimeRef: rt.Name, Action: platform.AgentRevisionRuntimeActionStop}}
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(rt).Build()
			for i := 0; i < 3; i++ {
				r := &AgentReconciler{Client: c}
				_, err := r.reconcileRevisionRuntimeActions(ctx, agent, []platform.AgentRuntime{*rt}, map[string]*platform.AgentRevision{revision.Name: revision})
				if err != nil {
					t.Fatal(err)
				}
				c.Get(ctx, client.ObjectKeyFromObject(rt), rt)
				if rt.Spec.DesiredState != platform.RuntimeStateStopped {
					t.Fatal("stopped Runtime automatically restarted")
				}
			}
			if !globalStop {
				revision.Spec.RuntimeActions = nil
				r := &AgentReconciler{Client: c}
				r.reconcileRevisionRuntimeActions(ctx, agent, []platform.AgentRuntime{*rt}, map[string]*platform.AgentRevision{revision.Name: revision})
				c.Get(ctx, client.ObjectKeyFromObject(rt), rt)
				if rt.Spec.DesiredState != platform.RuntimeStateRunning {
					t.Fatal("explicitly enabled Runtime did not start")
				}
			}
		})
	}
}
