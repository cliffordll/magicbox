package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	platform "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func trafficFixture(t *testing.T) (*Handler, *platform.Agent, func() *platform.Agent) {
	t.Helper()
	h, c, _ := newLifecycleTestHandler(t)
	a := &platform.Agent{ObjectMeta: metav1.ObjectMeta{Name: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, Spec: platform.AgentSpec{
		ServingState: platform.ServingStateOnline, RuntimeState: platform.RuntimeStateRunning,
		WorkerPoolRef: "wp-test", Revisions: []platform.AgentRevisionTarget{
			{RevisionRef: "traffic-old", TrafficWeight: 100, Replicas: 1}, {RevisionRef: "traffic-new"},
		},
	}}
	for i, id := range []string{"traffic-old", "traffic-new"} {
		r := &platform.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: id}, Spec: platform.AgentRevisionSpec{
			AgentRef: a.Name, Version: fmt.Sprintf("V%d", i+1), LifecycleState: platform.RevisionLifecyclePublished,
		}}
		if err := c.Create(context.Background(), r); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Create(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	return h, a, func() *platform.Agent {
		result := &platform.Agent{}
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(a), result); err != nil {
			t.Fatal(err)
		}
		return result
	}
}
func submitTraffic(t *testing.T, h *Handler, a *platform.Agent) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPut, "/v1/agents/"+a.Name+"/revisions/traffic", strings.NewReader(`{"revisions":[{"version":"V1","traffic_weight":0,"runtime_replicas":0,"zero_traffic_action":"delete"},{"version":"V2","traffic_weight":100,"runtime_replicas":1}]}`))
	req.Header.Set("Authorization", "Bearer test-token")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}
func TestTrafficUpdateDurableStagesAndRoutingFailure(t *testing.T) {
	ctx := context.Background()
	h, a, read := trafficFixture(t)
	if w := submitTraffic(t, h, a); w.Code != 202 {
		t.Fatalf("accept: %d %s", w.Code, w.Body)
	}
	p := &TrafficUpdateProcessor{Handler: h}
	if err := p.Process(ctx); err != nil {
		t.Fatal(err)
	}
	observed := read()
	if observed.Spec.Revisions[0].TrafficWeight != 100 || observed.Spec.Revisions[0].Replicas != 1 || observed.Spec.Revisions[1].Replicas != 1 {
		t.Fatalf("prewarm changed old route/capacity: %+v", observed.Spec.Revisions)
	}
	op, _ := readTrafficUpdate(observed)
	started := op.StartedAt
	if w := submitTraffic(t, h, a); w.Code != 202 {
		t.Fatal(w.Body)
	}
	op, _ = readTrafficUpdate(read())
	if !op.StartedAt.Equal(started) {
		t.Fatal("duplicate restarted operation")
	}
	// Restart the processor while waiting for Ready: the durable phase must survive.
	p = &TrafficUpdateProcessor{Handler: h}
	if err := p.Process(ctx); err != nil {
		t.Fatal(err)
	}
	op, _ = readTrafficUpdate(read())
	if op.Phase != "WaitingReady" {
		t.Fatal(op)
	}
	rt := &platform.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "traffic-ready"}, Spec: platform.AgentRuntimeSpec{
		AgentRef: a.Name, RevisionRef: "traffic-new", AllocationMode: platform.RuntimeAllocationPool, DesiredState: platform.RuntimeStateRunning,
	}, Status: platform.AgentRuntimeStatus{Phase: platform.AgentRuntimePhaseRunning, AcceptingRequests: true}}
	if err := h.Client.Create(ctx, rt); err != nil {
		t.Fatal(err)
	}
	store := h.Store.(*fakeLifecycleStore)
	store.routingErr = fmt.Errorf("Redis unavailable")
	for i := 0; i < 3; i++ {
		if err := p.Process(ctx); err != nil {
			t.Fatal(err)
		}
	}
	op, _ = readTrafficUpdate(read())
	if op.Phase != "ConfirmingRouting" || op.FailedStage != "ConfirmingRouting" || op.RoutingConfirmed || op.Error == "" {
		t.Fatalf("missing stage error: %+v", op)
	}
	old := &platform.AgentRevision{}
	h.Client.Get(ctx, client.ObjectKey{Name: "traffic-old"}, old)
	if old.Spec.ZeroTrafficAction == platform.AgentRevisionZeroTrafficActionDelete || read().Spec.Revisions[0].Replicas != 1 {
		t.Fatal("deleted old capacity before registry confirmation")
	}
	store.routingErr = nil
	if err := (&TrafficUpdateProcessor{Handler: h}).Process(ctx); err != nil {
		t.Fatal(err)
	}
	op, _ = readTrafficUpdate(read())
	if !op.RoutingConfirmed || op.Phase != "ApplyingRuntimeIntents" {
		t.Fatalf("cutover not confirmed: %+v", op)
	}
	if err := p.Process(ctx); err != nil {
		t.Fatal(err)
	}
	if read().Spec.Revisions[0].Replicas != 0 {
		t.Fatal("cleanup target not persisted")
	}
	if err := p.Process(ctx); err != nil {
		t.Fatal(err)
	}
	op, _ = readTrafficUpdate(read())
	if op.Phase != "Complete" {
		t.Fatal(op)
	}
}
func TestTrafficUpdateReadinessTimeoutReportsFailureAndCanRetry(t *testing.T) {
	h, a, read := trafficFixture(t)
	submitTraffic(t, h, a)
	p := &TrafficUpdateProcessor{Handler: h}
	p.Process(context.Background())
	current := read()
	op, _ := readTrafficUpdate(current)
	op.StartedAt = time.Now().Add(-6 * time.Minute)
	data, _ := json.Marshal(op)
	current.Annotations[trafficUpdateAnnotation] = string(data)
	if err := h.Client.Update(context.Background(), current); err != nil {
		t.Fatal(err)
	}
	if err := p.Process(context.Background()); err != nil {
		t.Fatal(err)
	}
	op, _ = readTrafficUpdate(read())
	if op.Phase != "Failed" || op.FailedStage != "WaitingReady" {
		t.Fatalf("not failed at readiness: %+v", op)
	}
	if read().Spec.Revisions[0].TrafficWeight != 100 {
		t.Fatal("old route lost")
	}
	if w := submitTraffic(t, h, a); w.Code != 202 {
		t.Fatal(w.Body)
	}
	op, _ = readTrafficUpdate(read())
	if op.Phase != "Prewarming" {
		t.Fatal("retry not accepted")
	}
}
