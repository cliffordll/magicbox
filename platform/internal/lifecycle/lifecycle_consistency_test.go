package lifecycle

import (
	"context"
	"encoding/json"
	platform "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"net/http"
	"net/http/httptest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRuntimeStopIntentSurvivesAndStartClearsIt(t *testing.T) {
	ctx := context.Background()
	h, c, _ := newLifecycleTestHandler(t)
	revision := &platform.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-admin"}, Spec: platform.AgentRevisionSpec{AgentRef: "ag-admin"}}
	if err := c.Create(ctx, revision); err != nil {
		t.Fatal(err)
	}
	runtime := &platform.AgentRuntime{}
	c.Get(ctx, client.ObjectKey{Name: "rt-admin"}, runtime)
	if _, err := h.patchRuntime(ctx, runtime, platform.RuntimeStateStopped, "op-stop", "test"); err != nil {
		t.Fatal(err)
	}
	c.Get(ctx, client.ObjectKeyFromObject(revision), revision)
	if len(revision.Spec.RuntimeActions) != 1 || revision.Spec.RuntimeActions[0].Action != platform.AgentRevisionRuntimeActionStop {
		t.Fatal(revision.Spec)
	}
	// Retry with a new Handler after restart, preserving the durable Stop.
	h = &Handler{Client: c}
	if _, err := h.patchRuntime(ctx, runtime, platform.RuntimeStateStopped, "op-stop-retry", "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := h.patchRuntime(ctx, runtime, platform.RuntimeStateRunning, "op-start", "test"); err != nil {
		t.Fatal(err)
	}
	c.Get(ctx, client.ObjectKeyFromObject(revision), revision)
	if len(revision.Spec.RuntimeActions) != 0 {
		t.Fatal("start did not clear Stop")
	}
	revision.Spec.RuntimeActions = []platform.AgentRevisionRuntimeTarget{{RuntimeRef: runtime.Name, Action: platform.AgentRevisionRuntimeActionDelete}}
	c.Update(ctx, revision)
	if _, err := h.patchRuntime(ctx, runtime, platform.RuntimeStateRunning, "op-invalid", "test"); err == nil {
		t.Fatal("start accepted after Delete")
	}
}

func TestRestoreExcludesZeroTrafficStoppedRevision(t *testing.T) {
	ctx := context.Background()
	c, p, _ := newAgentOperationProcessorTest(t, platform.AgentRuntimeActionStop, "force")
	revision := &platform.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-retired"}, Spec: platform.AgentRevisionSpec{AgentRef: "ag-lifecycle", ZeroTrafficAction: platform.AgentRevisionZeroTrafficActionStop}}
	if err := c.Create(ctx, revision); err != nil {
		t.Fatal(err)
	}
	stopped := platform.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "rt-retired"}, Spec: platform.AgentRuntimeSpec{AgentRef: "ag-lifecycle", RevisionRef: revision.Name, DesiredState: platform.RuntimeStateStopped}}
	active := platform.AgentRuntime{}
	c.Get(ctx, client.ObjectKey{Name: "rt-lifecycle"}, &active)
	snapshot := &platform.AgentOfflineSnapshot{Revisions: []platform.AgentOfflineRevisionSnapshot{{RevisionRef: revision.Name, Replicas: 2}, {RevisionRef: "rev-lifecycle", Replicas: 1, TrafficWeight: 100}}}
	runnable, expected, err := p.restoreRuntimePlan(ctx, snapshot, []platform.AgentRuntime{stopped, active})
	if err != nil || expected != 1 || len(runnable) != 1 || runnable[0].Name != active.Name {
		t.Fatalf("runnable=%v expected=%d err=%v", runnable, expected, err)
	}
}

func TestTrafficRechecksReadyAfterRestartBeforeSwitching(t *testing.T) {
	ctx := context.Background()
	h, a, read := trafficFixture(t)
	submitTraffic(t, h, a)
	p := &TrafficUpdateProcessor{Handler: h}
	p.Process(ctx)
	rt := &platform.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "rt-lose-ready"}, Spec: platform.AgentRuntimeSpec{AgentRef: a.Name, RevisionRef: "traffic-new", DesiredState: platform.RuntimeStateRunning}, Status: platform.AgentRuntimeStatus{Phase: platform.AgentRuntimePhaseRunning, AcceptingRequests: true}}
	h.Client.Create(ctx, rt)
	p.Process(ctx)
	op, _ := readTrafficUpdate(read())
	if op.Phase != "SwitchingRouting" {
		t.Fatal(op)
	}
	started := op.StartedAt
	rt.Spec.DesiredState = platform.RuntimeStateStopped
	h.Client.Update(ctx, rt)
	if err := (&TrafficUpdateProcessor{Handler: h}).Process(ctx); err != nil {
		t.Fatal(err)
	}
	op, _ = readTrafficUpdate(read())
	if op.Phase != "WaitingReady" || !op.StartedAt.Equal(started) || read().Spec.Revisions[0].TrafficWeight != 100 {
		t.Fatalf("unsafe cutover: %+v", op)
	}
}

func TestHistoricalTrafficSuccessDoesNotCompleteReactivation(t *testing.T) {
	h, a, read := trafficFixture(t)
	desired := []revisionTrafficTarget{{Version: "V1", TrafficWeight: 0, ZeroTrafficAction: "delete"}, {Version: "V2", TrafficWeight: 100, RuntimeReplicas: 1, ZeroTrafficAction: "keep"}}
	old := &TrafficUpdate{Revisions: desired, Phase: "Complete", RoutingConfirmed: true, StartedAt: time.Now().Add(-time.Hour)}
	payload, _ := json.Marshal(old)
	a.Annotations = map[string]string{trafficUpdateAnnotation: string(payload)}
	a.Spec.ServingState = platform.ServingStateInactive
	for i := range a.Spec.Revisions {
		a.Spec.Revisions[i].TrafficWeight = 0
	}
	h.Client.Update(context.Background(), a)
	if w := submitTraffic(t, h, a); w.Code != 202 {
		t.Fatal(w.Body)
	}
	op, _ := readTrafficUpdate(read())
	if op.RoutingConfirmed || op.Phase != "Prewarming" {
		t.Fatal("reused historical completion")
	}
}

type admissionBarrierClient struct {
	client.Client
	arrivals int32
	gate     chan struct{}
}

func (c *admissionBarrierClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := obj.(*platform.Agent); ok && obj.GetAnnotations()[runtimeDeletionAdmission] != "" {
		if atomic.AddInt32(&c.arrivals, 1) == 2 {
			close(c.gate)
		}
		select {
		case <-c.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}
func TestConcurrentRuntimeDeletionUsesOneAdmission(t *testing.T) {
	h, c, _ := newLifecycleTestHandler(t)
	h.Client = &admissionBarrierClient{Client: c, gate: make(chan struct{})}
	h.APIReader = c
	responses := make([]*httptest.ResponseRecorder, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			req := httptest.NewRequest(http.MethodPost, "/v1/agents/ag-admin/runtimes/deletions", strings.NewReader(`{"confirm_agent_id":"ag-admin","confirm_runtime_count":1,"mode":"rebuild","idempotency_key":"concurrent"}`)).WithContext(ctx)
			req.Header.Set("Authorization", "Bearer test-token")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			responses[index] = w
		}(i)
	}
	wg.Wait()
	ids := map[string]bool{}
	for _, w := range responses {
		if w.Code != 202 {
			t.Fatalf("admission=%d %s", w.Code, w.Body)
		}
		var op RuntimeDeletionOperation
		json.Unmarshal(w.Body.Bytes(), &op)
		ids[op.ID] = true
	}
	var cms corev1.ConfigMapList
	c.List(context.Background(), &cms, client.MatchingLabels{deletionOperationLabel: "true"})
	if len(ids) != 1 || len(cms.Items) != 1 {
		t.Fatalf("ids=%v tasks=%d", ids, len(cms.Items))
	}
	// Lost materialization is repaired by a newly started processor.
	c.Delete(context.Background(), &cms.Items[0])
	if err := (&RuntimeDeletionProcessor{Client: c}).Process(context.Background()); err != nil {
		t.Fatal(err)
	}
	c.List(context.Background(), &cms, client.MatchingLabels{deletionOperationLabel: "true"})
	if len(cms.Items) != 1 {
		t.Fatal("admission lost on restart")
	}
}

func TestAgentReplicaCountsExcludeDeletingAndStoppedAvailability(t *testing.T) {
	ctx := context.Background()
	h, a, _ := trafficFixture(t)
	a.Spec.Revisions[1].Replicas = 2
	h.Client.Update(ctx, a)
	for _, name := range []string{"rt-running", "rt-stopped-one", "rt-stopped-two", "rt-deleting"} {
		rt := &platform.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: platform.AgentRuntimeSpec{AgentRef: a.Name, RevisionRef: "traffic-new", DesiredState: platform.RuntimeStateStopped}, Status: platform.AgentRuntimeStatus{Phase: platform.AgentRuntimePhaseRunning, AcceptingRequests: true}}
		if name == "rt-running" {
			rt.Spec.RevisionRef = "traffic-old"
			rt.Spec.DesiredState = platform.RuntimeStateRunning
		}
		if name == "rt-deleting" {
			now := metav1.Now()
			rt.DeletionTimestamp = &now
			rt.Finalizers = []string{"test"}
			rt.Spec.DesiredState = platform.RuntimeStateRunning
		}
		if err := h.Client.Create(ctx, rt); err != nil {
			t.Fatal(err)
		}
		if name == "rt-deleting" {
			if err := h.Client.Delete(ctx, rt); err != nil {
				t.Fatal(err)
			}
		}
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/agents/"+a.Name, nil)
	req.Header.Set("Authorization", "Bearer test-token")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	var status agentStatusResponse
	if err := json.Unmarshal(w.Body.Bytes(), &status); err != nil {
		t.Fatal(err)
	}
	if status.DesiredReplicas != 3 || status.ActualReplicas != 3 || status.AvailableReplicas != 1 {
		t.Fatalf("counts: %+v", status)
	}
	for _, revision := range status.Revisions {
		if revision.Version == "V2" && (revision.DesiredReplicas != 2 || revision.ActualReplicas != 2 || revision.AvailableReplicas != 0) {
			t.Fatal(revision)
		}
	}
}
