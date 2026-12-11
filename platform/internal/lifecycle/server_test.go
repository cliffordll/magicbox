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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

type fakeLifecycleStore struct {
	beforeRoutingWrite func()
	routing            registry.AgentRecord
	routingErr         error
	offlineErr         error
	offlineAgent       string
	releasedRoute      string
	releasedActor      string
	claimedRuntimes    map[string]bool
}

func (f *fakeLifecycleStore) UpsertAgent(_ context.Context, record registry.AgentRecord) error {
	if f.beforeRoutingWrite != nil {
		f.beforeRoutingWrite()
	}
	if f.routingErr != nil {
		return f.routingErr
	}
	f.routing = record
	return nil
}

func (f *fakeLifecycleStore) GetAgentRouting(_ context.Context, _ string) (registry.AgentRecord, error) {
	return f.routing, nil
}

func (f *fakeLifecycleStore) ConfirmAgentDeletionOffline(_ context.Context, agentID, _ string) error {
	if f.offlineErr != nil {
		return f.offlineErr
	}
	f.offlineAgent = agentID
	return nil
}
func (f *fakeLifecycleStore) GetRoute(
	context.Context, string,
) (registry.RouteBinding, error) {
	return registry.RouteBinding{}, nil
}
func (f *fakeLifecycleStore) GetRuntimeRoute(
	_ context.Context, runtimeID string,
) (registry.RouteBinding, bool, error) {
	claimed := f.claimedRuntimes != nil && f.claimedRuntimes[runtimeID]
	return registry.RouteBinding{RuntimeID: runtimeID}, claimed, nil
}

func (f *fakeLifecycleStore) PendingDormantRoutes(context.Context, int64) ([]registry.RouteBinding, error) {
	return nil, nil
}
func (f *fakeLifecycleStore) PendingWakeRoutes(context.Context, int64) ([]registry.RouteBinding, error) {
	return nil, nil
}
func (f *fakeLifecycleStore) PendingReleasedRoutes(context.Context, int64) ([]registry.RouteBinding, error) {
	return nil, nil
}
func (f *fakeLifecycleStore) MarkIdleRoutes(context.Context, time.Time, time.Duration, int64) (int, error) {
	return 0, nil
}
func (f *fakeLifecycleStore) RequestRouteDormant(
	_ context.Context, routeID, _ string, _ time.Time,
) (registry.RouteBinding, error) {
	return registry.RouteBinding{RouteID: routeID, RuntimeID: "rt-admin", State: registry.RouteStateDormant}, nil
}
func (f *fakeLifecycleStore) RequestRouteWake(
	_ context.Context, routeID, _ string, _ time.Time,
) (registry.RouteBinding, error) {
	return registry.RouteBinding{RouteID: routeID, RuntimeID: "rt-admin", State: registry.RouteStateDormant}, nil
}
func (f *fakeLifecycleStore) AcknowledgeRouteDormant(context.Context, string, string) error {
	return nil
}
func (f *fakeLifecycleStore) ActivateRoute(
	context.Context, string, string, time.Time,
) (registry.RouteBinding, error) {
	return registry.RouteBinding{}, nil
}
func (f *fakeLifecycleStore) ReleaseRoute(
	_ context.Context, routeID, actor string, _ time.Time,
) (registry.RouteBinding, error) {
	f.releasedRoute, f.releasedActor = routeID, actor
	return registry.RouteBinding{RouteID: routeID, RuntimeID: "rt-admin", State: registry.RouteStateReleased}, nil
}
func (f *fakeLifecycleStore) ReleaseAgentRoutes(
	context.Context, string, string, time.Time,
) (int, error) {
	return 0, nil
}
func (f *fakeLifecycleStore) ReleaseRuntimeRoute(
	context.Context, string, string, time.Time,
) (registry.RouteBinding, bool, error) {
	return registry.RouteBinding{}, false, nil
}
func (f *fakeLifecycleStore) AcknowledgeRouteRelease(context.Context, string, string) error {
	return nil
}

func TestLifecycleHandlerRequiresBearerToken(t *testing.T) {
	handler, _, _ := newLifecycleTestHandler(t)
	request := httptest.NewRequest(http.MethodPost, "/internal/routes/route-a/wake", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", response.Code)
	}
}

func TestAgentOfflinePreviewReturnsResourceInventory(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "ag-admin"}, agent); err != nil {
		t.Fatal(err)
	}
	base := agent.DeepCopy()
	agent.Spec.DisplayName = "Admin Agent"
	agent.Spec.AgentSlug = "admin-agent"
	agent.Spec.WorkerPoolRef = "wp-agent-runtime"
	agent.Spec.RuntimeAllocationMode = platformv1alpha1.AgentRuntimeAllocationShared
	agent.Spec.Revisions = []platformv1alpha1.AgentRevisionTarget{{
		RevisionRef: "rev-admin", TrafficWeight: 100, Replicas: 1,
	}}
	if err := kubeClient.Patch(context.Background(), agent, client.MergeFrom(base)); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Create(context.Background(), &platformv1alpha1.AgentRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "rev-admin"},
		Spec: platformv1alpha1.AgentRevisionSpec{
			AgentRef: "ag-admin", Version: "V1", Image: "runtime:v1",
			RuntimeSpecRef: "agent-runtime-v1", LifecycleState: platformv1alpha1.RevisionLifecyclePublished,
		},
	}); err != nil {
		t.Fatal(err)
	}
	runtimeObject := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "rt-admin"}, runtimeObject); err != nil {
		t.Fatal(err)
	}
	runtimeObject.Status.Phase = platformv1alpha1.AgentRuntimePhaseRunning
	runtimeObject.Status.AcceptingRequests = true
	runtimeObject.Status.ActiveRequests = 3
	runtimeObject.Status.WorkerPodName = "worker-0"
	if err := kubeClient.Status().Update(context.Background(), runtimeObject); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/agents/ag-admin/offline/preview", nil)
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var preview agentOfflinePreview
	if err := json.Unmarshal(response.Body.Bytes(), &preview); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || preview.RuntimeCount != 1 ||
		preview.ActiveRequestCount == nil || *preview.ActiveRequestCount != 3 ||
		preview.AgentName != "Admin Agent" || preview.AgentSlug != "admin-agent" ||
		preview.WorkerPoolID != "wp-agent-runtime" || len(preview.Runtimes) != 1 ||
		preview.Runtimes[0].RuntimeID != "rt-admin" || preview.InventoryFingerprint == "" {
		t.Fatalf("preview = %d %s", response.Code, response.Body.String())
	}
}

func TestAgentOfflineRequiresExplicitModeAndRuntimeAction(t *testing.T) {
	handler, _, _ := newLifecycleTestHandler(t)
	request := httptest.NewRequest(http.MethodPost, "/v1/agents/ag-admin/offline",
		strings.NewReader("{}"))
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest ||
		!strings.Contains(response.Body.String(), "invalid_offline_request") {
		t.Fatalf("offline without choices = %d %s", response.Code, response.Body.String())
	}
}

func TestAgentOfflineOperationIsPersistentAndIdempotent(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	previewRequest := httptest.NewRequest(http.MethodPost, "/v1/agents/ag-admin/offline/preview", nil)
	previewRequest.Header.Set("Authorization", "Bearer test-token")
	previewResponse := httptest.NewRecorder()
	handler.ServeHTTP(previewResponse, previewRequest)
	var preview agentOfflinePreview
	if err := json.Unmarshal(previewResponse.Body.Bytes(), &preview); err != nil || preview.InventoryFingerprint == "" {
		t.Fatalf("preview = %d %s", previewResponse.Code, previewResponse.Body.String())
	}
	perform := func(key string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "/v1/agents/ag-admin/offline",
			strings.NewReader(fmt.Sprintf(`{"mode":"force","runtime_action":"stop","reason":%q,"inventory_fingerprint":%q}`, key, preview.InventoryFingerprint)))
		request.Header.Set("Authorization", "Bearer test-token")
		request.Header.Set("X-Mbox-Actor", "agent-runtime")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	first := perform("offline-1")
	runtime := &platformv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "rt-admin"}}
	if err := kubeClient.Delete(context.Background(), runtime); err != nil {
		t.Fatal(err)
	}
	second := perform("offline-1")
	newRequest := perform("offline-2")
	var replayedOperation AgentLifecycleOperation
	if newRequest.Code != http.StatusAccepted {
		t.Fatalf("active operation replay = %d %s", newRequest.Code, newRequest.Body.String())
	}
	if err := json.Unmarshal(newRequest.Body.Bytes(), &replayedOperation); err != nil {
		t.Fatal(err)
	}
	if first.Code != http.StatusAccepted || second.Code != http.StatusAccepted {
		t.Fatalf("offline responses = %d/%d: %s / %s",
			first.Code, second.Code, first.Body.String(), second.Body.String())
	}
	var firstOperation, secondOperation AgentLifecycleOperation
	if err := json.Unmarshal(first.Body.Bytes(), &firstOperation); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(second.Body.Bytes(), &secondOperation); err != nil {
		t.Fatal(err)
	}
	if firstOperation.ID == "" || firstOperation.ID != secondOperation.ID ||
		firstOperation.ID != replayedOperation.ID ||
		firstOperation.RuntimeAction != platformv1alpha1.AgentRuntimeActionStop {
		t.Fatalf("operations = %#v / %#v", firstOperation, secondOperation)
	}
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "ag-admin"}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Annotations[agentLifecycleOperationID] != firstOperation.ID {
		t.Fatalf("Agent operation lock = %#v", agent.Annotations)
	}
	configMap := &corev1.ConfigMap{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{
		Namespace: defaultOperationNS, Name: agentLifecycleConfigMapName(firstOperation.ID),
	}, configMap); err != nil {
		t.Fatal(err)
	}
}

func TestFailedAgentLifecycleOperationRetriesWithSameIdempotencyKey(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	perform := func(retry bool) *httptest.ResponseRecorder {
		var expected string
		if retry {
			expected = `,"expected_retry_generation":0`
		}
		request := httptest.NewRequest(http.MethodPost, "/v1/agents/ag-admin/offline",
			strings.NewReader(fmt.Sprintf(`{"retry_failed":%t,"mode":"force","runtime_action":"keep"%s}`, retry, expected)))
		request.Header.Set("Authorization", "Bearer test-token")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	first := perform(false)
	var operation AgentLifecycleOperation
	if err := json.Unmarshal(first.Body.Bytes(), &operation); err != nil {
		t.Fatal(err)
	}
	configMap := &corev1.ConfigMap{}
	key := types.NamespacedName{Namespace: defaultOperationNS, Name: agentLifecycleConfigMapName(operation.ID)}
	if err := kubeClient.Get(context.Background(), key, configMap); err != nil {
		t.Fatal(err)
	}
	operation.Phase = "Failed"
	operation.FailedResources = map[string]string{"runtime/test": "failed"}
	payload, err := json.Marshal(&operation)
	if err != nil {
		t.Fatal(err)
	}
	configMap.Data[agentLifecycleOperationKey] = string(payload)
	if err := kubeClient.Update(context.Background(), configMap); err != nil {
		t.Fatal(err)
	}
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "ag-admin"}, agent); err != nil {
		t.Fatal(err)
	}
	delete(agent.Annotations, agentLifecycleOperationID)
	delete(agent.Annotations, agentLifecycleOperationType)
	if err := kubeClient.Update(context.Background(), agent); err != nil {
		t.Fatal(err)
	}
	replay := perform(false)
	var observed AgentLifecycleOperation
	if err := json.Unmarshal(replay.Body.Bytes(), &observed); err != nil || replay.Code != http.StatusAccepted || observed.ID != operation.ID || observed.Phase != "Failed" || observed.FailedResources["runtime/test"] != "failed" {
		t.Fatalf("replay lost original failure: %s", replay.Body)
	}
	retried := perform(true)
	var retriedOperation AgentLifecycleOperation
	if err := json.Unmarshal(retried.Body.Bytes(), &retriedOperation); err != nil {
		t.Fatal(err)
	}
	if retried.Code != http.StatusAccepted || retriedOperation.ID != operation.ID ||
		retriedOperation.Phase != "Pending" || retriedOperation.RetryGeneration != 1 || len(retriedOperation.FailedResources) != 0 {
		t.Fatalf("retried operation = %d %#v", retried.Code, retriedOperation)
	}
	if err := kubeClient.Get(context.Background(), key, configMap); err != nil {
		t.Fatal(err)
	}
	retriedOperation.Phase = "Failed"
	retriedOperation.Message = "retry failed"
	payload, err = json.Marshal(&retriedOperation)
	if err != nil {
		t.Fatal(err)
	}
	configMap.Data[agentLifecycleOperationKey] = string(payload)
	if err := kubeClient.Update(context.Background(), configMap); err != nil {
		t.Fatal(err)
	}
	replay = perform(true)
	if err := json.Unmarshal(replay.Body.Bytes(), &observed); err != nil || replay.Code != http.StatusAccepted ||
		observed.Phase != "Failed" || observed.RetryGeneration != 1 || observed.Message != "retry failed" {
		t.Fatalf("lost retry response reopened failed operation = %d %s", replay.Code, replay.Body.String())
	}
}

func TestLifecycleHandlerPatchesRuntimeAndReturnsOperationID(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	if err := kubeClient.Create(context.Background(), &platformv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-admin"}, Spec: platformv1alpha1.AgentRevisionSpec{AgentRef: "ag-admin"}}); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/internal/runtimes/rt-admin/stop", nil)
	request.Header.Set("Authorization", "Bearer test-token")
	request.Header.Set("X-Mbox-Actor", "admin@example")
	request.Header.Set("Idempotency-Key", "runtime-stop-1")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusAccepted || !strings.Contains(response.Body.String(), "operation_id") {
		t.Fatalf("response = %d %s", response.Code, response.Body.String())
	}
	updated := &platformv1alpha1.AgentRuntime{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "rt-admin"}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Spec.DesiredState != platformv1alpha1.RuntimeStateStopped ||
		updated.Annotations[operationActorAnnotation] != "admin@example" ||
		updated.Annotations[operationIDAnnotation] == "" ||
		updated.Annotations[operationPreviousStateAnnotation] != "Running" ||
		updated.Annotations[operationTargetStateAnnotation] != "Stopped" ||
		updated.Annotations[operationResultAnnotation] != "Accepted" {
		t.Fatalf("updated Runtime = %#v", updated)
	}
}

func TestLifecycleHandlerRuntimeOperationIsIdempotent(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	if err := kubeClient.Create(context.Background(), &platformv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-admin"}, Spec: platformv1alpha1.AgentRevisionSpec{AgentRef: "ag-admin"}}); err != nil {
		t.Fatal(err)
	}
	requestOperation := func(action string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "/internal/runtimes/rt-admin/"+action, nil)
		request.Header.Set("Authorization", "Bearer test-token")
		request.Header.Set("Idempotency-Key", "runtime-operation-1")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	first := requestOperation("stop")
	second := requestOperation("stop")
	if first.Code != http.StatusAccepted || second.Code != http.StatusAccepted {
		t.Fatalf("responses = %d/%d", first.Code, second.Code)
	}
	var firstBody, secondBody map[string]string
	if err := json.Unmarshal(first.Body.Bytes(), &firstBody); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(second.Body.Bytes(), &secondBody); err != nil {
		t.Fatal(err)
	}
	if firstBody["operation_id"] == "" || secondBody["operation_id"] == "" || secondBody["result"] != "NoChange" {
		t.Fatalf("operation IDs = %q/%q", firstBody["operation_id"], secondBody["operation_id"])
	}
	conflict := requestOperation("start")
	if conflict.Code != http.StatusAccepted {
		t.Fatalf("conflict = %d %s", conflict.Code, conflict.Body.String())
	}
}

func TestLifecycleHandlerChangesAgentServingState(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	request := httptest.NewRequest(http.MethodPost, "/internal/agents/ag-admin/online", nil)
	request.Header.Set("Authorization", "Bearer test-token")
	request.Header.Set("X-Mbox-Actor", "agent-admin")
	request.Header.Set("Idempotency-Key", "agent-online-1")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("response = %d %s", response.Code, response.Body.String())
	}
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "ag-admin"}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Spec.ServingState != platformv1alpha1.ServingStateOnline ||
		agent.Annotations[operationActorAnnotation] != "agent-admin" ||
		agent.Annotations[operationTargetStateAnnotation] != "Online" {
		t.Fatalf("updated Agent = %#v", agent)
	}
}

func TestLifecycleHandlerPublishesExternalAgentIdempotently(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	agentID := "4f8c21a75e934fefa691bf0634c112ab"
	publish := func(body string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost,
			"/v1/agents/"+agentID+"/publish", strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer test-token")
		request.Header.Set("X-Mbox-Actor", "publisher@example")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}

	first := publish(`{"agent_name":"客服智能体","agent_slug":"customer-service","worker_pool_id":"wp-agent-runtime","parameters":{"app_model_config_id":"model-config-1"},"config_ref":{"name":"agent-runtime-runtime"},"secret_refs":[{"name":"agent-runtime-runtime-secret"}]}`)
	if first.Code != http.StatusCreated ||
		!strings.Contains(first.Body.String(), `"version":"V1"`) ||
		strings.Contains(first.Body.String(), `"revision_id"`) {
		t.Fatalf("first publish = %d %s", first.Code, first.Body.String())
	}
	second := publish(`{"agent_name":"客服智能体","agent_slug":"customer-service","worker_pool_id":"wp-agent-runtime","version":"v1","parameters":{"app_model_config_id":"model-config-1"},"config_ref":{"name":"agent-runtime-runtime"},"secret_refs":[{"name":"agent-runtime-runtime-secret"}]}`)
	if second.Code != http.StatusOK {
		t.Fatalf("idempotent publish = %d %s", second.Code, second.Body.String())
	}
	leakedID := publish(`{"agent_name":"客服智能体","agent_slug":"customer-service","worker_pool_id":"wp-agent-runtime","revision_id":"rev-external","version":"V2"}`)
	if leakedID.Code != http.StatusBadRequest || !strings.Contains(leakedID.Body.String(), "invalid_request") {
		t.Fatalf("external revision_id = %d %s", leakedID.Code, leakedID.Body.String())
	}

	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: agentID}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Spec.ServingState != platformv1alpha1.ServingStateInactive ||
		agent.Spec.RuntimeState != platformv1alpha1.RuntimeStateRunning ||
		agent.Spec.RuntimeAllocationMode != platformv1alpha1.AgentRuntimeAllocationShared ||
		agent.Spec.DisplayName != "客服智能体" || agent.Spec.AgentSlug != "customer-service" ||
		agent.Spec.WorkerPoolRef != "wp-agent-runtime" || len(agent.Spec.Revisions) != 1 ||
		agent.Spec.Revisions[0].RevisionRef != internalRevisionID(agentID, "V1") ||
		agent.Spec.Revisions[0].TrafficWeight != 0 || agent.Spec.Revisions[0].Replicas != 0 {
		t.Fatalf("published Agent = %#v", agent.Spec)
	}
	revision := &platformv1alpha1.AgentRevision{}
	if err := kubeClient.Get(context.Background(),
		types.NamespacedName{Name: internalRevisionID(agentID, "V1")}, revision); err != nil {
		t.Fatal(err)
	}
	if revision.Spec.AgentRef != agentID || revision.Spec.RuntimeSpecRef != "agent-runtime-v1" ||
		revision.Spec.LifecycleState != platformv1alpha1.RevisionLifecyclePublished ||
		revision.Annotations[operationActorAnnotation] != "publisher@example" {
		t.Fatalf("published AgentRevision = %#v", revision)
	}
	if revision.Spec.Parameters["app_model_config_id"] != "model-config-1" ||
		revision.Spec.ConfigRef == nil || revision.Spec.ConfigRef.Name != "agent-runtime-runtime" ||
		len(revision.Spec.SecretRefs) != 1 || revision.Spec.SecretRefs[0].Name != "agent-runtime-runtime-secret" {
		t.Fatalf("published AgentRevision Runtime configuration = %#v", revision.Spec)
	}
	statusRequest := httptest.NewRequest(http.MethodGet, "/v1/agents/"+agentID, nil)
	statusRequest.Header.Set("Authorization", "Bearer test-token")
	statusResponse := httptest.NewRecorder()
	handler.ServeHTTP(statusResponse, statusRequest)
	if statusResponse.Code != http.StatusOK ||
		!strings.Contains(statusResponse.Body.String(), `"agent_slug":"customer-service"`) ||
		!strings.Contains(statusResponse.Body.String(), `"app_model_config_id":"model-config-1"`) ||
		!strings.Contains(statusResponse.Body.String(), `"secret_refs":[{"name":"agent-runtime-runtime-secret"}]`) ||
		strings.Contains(statusResponse.Body.String(), `"revision_id"`) {
		t.Fatalf("Agent status = %d %s", statusResponse.Code, statusResponse.Body.String())
	}
	slugRequest := httptest.NewRequest(http.MethodGet, "/v1/agents/slugs/customer-service", nil)
	slugRequest.Header.Set("Authorization", "Bearer test-token")
	slugResponse := httptest.NewRecorder()
	handler.ServeHTTP(slugResponse, slugRequest)
	if slugResponse.Code != http.StatusOK || !strings.Contains(slugResponse.Body.String(), `"agent_id":"`+agentID+`"`) {
		t.Fatalf("Agent slug query = %d %s", slugResponse.Code, slugResponse.Body.String())
	}
	duplicateRequest := httptest.NewRequest(http.MethodPost,
		"/v1/agents/5f8c21a75e934fefa691bf0634c112ab/publish",
		strings.NewReader(`{"agent_slug":"customer-service","worker_pool_id":"wp-agent-runtime"}`))
	duplicateRequest.Header.Set("Authorization", "Bearer test-token")
	duplicateResponse := httptest.NewRecorder()
	handler.ServeHTTP(duplicateResponse, duplicateRequest)
	if duplicateResponse.Code != http.StatusConflict || !strings.Contains(duplicateResponse.Body.String(), "agent_slug_conflict") {
		t.Fatalf("duplicate Agent slug publish = %d %s", duplicateResponse.Code, duplicateResponse.Body.String())
	}
	if len(revision.Spec.BusinessEndpoints) != 1 ||
		revision.Spec.BusinessEndpoints[0].RuntimePath != "/api/apps/chat-messages" ||
		revision.Spec.BusinessEndpoints[0].PlatformPath != "/agents/customer-service/api/apps/chat-messages" {
		t.Fatalf("published AgentRevision business endpoints = %#v", revision.Spec.BusinessEndpoints)
	}
	var publishedRuntimes platformv1alpha1.AgentRuntimeList
	if err := kubeClient.List(context.Background(), &publishedRuntimes); err != nil {
		t.Fatal(err)
	}
	publishedCount := 0
	for i := range publishedRuntimes.Items {
		if publishedRuntimes.Items[i].Spec.AgentRef == agentID {
			publishedCount++
			if publishedRuntimes.Items[i].Spec.AllocationMode != platformv1alpha1.RuntimeAllocationPool ||
				publishedRuntimes.Items[i].Spec.DesiredState != platformv1alpha1.RuntimeStateRunning {
				t.Fatalf("published Runtime = %#v", publishedRuntimes.Items[i].Spec)
			}
		}
	}
	if publishedCount != 0 {
		t.Fatalf("published Runtime count = %d", publishedCount)
	}
	offlineRequest := httptest.NewRequest(http.MethodPost,
		"/internal/agents/"+agentID+"/offline", nil)
	offlineRequest.Header.Set("Authorization", "Bearer test-token")
	offlineRequest.Header.Set("Idempotency-Key", "offline-published-agent")
	offlineResponse := httptest.NewRecorder()
	handler.ServeHTTP(offlineResponse, offlineRequest)
	if offlineResponse.Code != http.StatusAccepted {
		t.Fatalf("offline = %d %s", offlineResponse.Code, offlineResponse.Body.String())
	}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: agentID}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Spec.ServingState != platformv1alpha1.ServingStateOffline {
		t.Fatalf("offline Agent = %#v", agent.Spec)
	}

	conflict := publish(`{"agent_slug":"customer-service","worker_pool_id":"wp-agent-runtime","image":"other"}`)
	if conflict.Code != http.StatusConflict ||
		!strings.Contains(conflict.Body.String(), "version_conflict") {
		t.Fatalf("conflicting publish = %d %s", conflict.Code, conflict.Body.String())
	}
}

func TestLifecycleHandlerPublishesSharedAgent(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	agentID := "abcdefabcdefabcdefabcdefabcdefab"
	request := httptest.NewRequest(http.MethodPost, "/v1/agents/"+agentID+"/publish",
		strings.NewReader(`{"agent_name":"共享智能体","agent_slug":"shared-agent","worker_pool_id":"wp-agent-runtime","runtime_allocation_mode":"shared"}`))
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusCreated ||
		!strings.Contains(response.Body.String(), `"runtime_allocation_mode":"shared"`) {
		t.Fatalf("publish shared = %d %s", response.Code, response.Body.String())
	}
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: agentID}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Spec.RuntimeAllocationMode != platformv1alpha1.AgentRuntimeAllocationShared {
		t.Fatalf("allocation mode = %q", agent.Spec.RuntimeAllocationMode)
	}
}

func TestLifecycleHandlerRejectsInvalidRuntimeAllocationMode(t *testing.T) {
	handler, _, _ := newLifecycleTestHandler(t)
	agentID := "abcdefabcdefabcdefabcdefabcdefab"
	request := httptest.NewRequest(http.MethodPost, "/v1/agents/"+agentID+"/publish",
		strings.NewReader(`{"worker_pool_id":"wp-agent-runtime","runtime_allocation_mode":"other"}`))
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest ||
		!strings.Contains(response.Body.String(), "invalid_publish_request") {
		t.Fatalf("invalid mode = %d %s", response.Code, response.Body.String())
	}
}

func TestLifecycleHandlerStagesSharedRevisionWithoutRuntimeReplicas(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	agentID := "1234567890abcdef1234567890abcdef"
	request := httptest.NewRequest(http.MethodPost, "/v1/agents/"+agentID+"/publish",
		strings.NewReader(`{"agent_slug":"shared-replicas","worker_pool_id":"wp-agent-runtime","runtime_allocation_mode":"shared"}`))
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusCreated ||
		!strings.Contains(response.Body.String(), `"runtime_replicas":0`) {
		t.Fatalf("publish shared replicas = %d %s", response.Code, response.Body.String())
	}
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: agentID}, agent); err != nil {
		t.Fatal(err)
	}
	if len(agent.Spec.Revisions) != 1 || agent.Spec.Revisions[0].Replicas != 0 ||
		agent.Spec.Revisions[0].TrafficWeight != 0 ||
		agent.Spec.ServingState != platformv1alpha1.ServingStateInactive {
		t.Fatalf("published shared Agent = %#v", agent.Spec)
	}
}

func TestLifecycleHandlerReservesVersionUntilCutover(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	agentID := "fedcba0987654321fedcba0987654321"
	publish := func(version string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "/v1/agents/"+agentID+"/publish",
			strings.NewReader(`{"agent_slug":"reserved-agent","worker_pool_id":"wp-agent-runtime","version":"`+version+`"}`))
		request.Header.Set("Authorization", "Bearer test-token")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	if response := publish("V1"); response.Code != http.StatusCreated {
		t.Fatalf("initial publish = %d %s", response.Code, response.Body.String())
	}
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: agentID}, agent); err != nil {
		t.Fatal(err)
	}
	if canonicalVersion(agent.Annotations[pendingPublishVersion]) != canonicalVersion("V1") {
		t.Fatalf("pending publish reservation = %q", agent.Annotations[pendingPublishVersion])
	}
	if response := publish("V2"); response.Code != http.StatusConflict ||
		!strings.Contains(response.Body.String(), "different_publish_in_progress") {
		t.Fatalf("next version was not fenced: %d %s", response.Code, response.Body.String())
	}
	if response := publish("V1"); response.Code != http.StatusOK {
		t.Fatalf("same-version retry = %d %s", response.Code, response.Body.String())
	}
}

func TestLifecycleHandlerPreparesOfflineAgentOnlyAfterOldRuntimeRemoval(t *testing.T) {
	ctx := context.Background()
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	agentID := "abcdef1234567890abcdef1234567891"
	oldID := "rev-" + agentID + "-v2"
	old := &platformv1alpha1.AgentRevision{
		ObjectMeta: metav1.ObjectMeta{Name: oldID},
		Spec:       platformv1alpha1.AgentRevisionSpec{AgentRef: agentID, Version: "V2", LifecycleState: platformv1alpha1.RevisionLifecyclePublished},
	}
	if err := kubeClient.Create(ctx, old); err != nil {
		t.Fatal(err)
	}
	agent := &platformv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: agentID},
		Spec: platformv1alpha1.AgentSpec{
			AgentSlug: "offline-upgrade", ServingState: platformv1alpha1.ServingStateOffline,
			RuntimeState: platformv1alpha1.RuntimeStateStopped, RuntimeAllocationMode: platformv1alpha1.AgentRuntimeAllocationShared,
			WorkerPoolRef: "wp-agent-runtime", Revisions: []platformv1alpha1.AgentRevisionTarget{{RevisionRef: oldID}},
		},
	}
	if err := kubeClient.Create(ctx, agent); err != nil {
		t.Fatal(err)
	}
	agent.Status.LifecycleStatus = platformv1alpha1.AgentLifecycleOffline
	if err := kubeClient.Status().Update(ctx, agent); err != nil {
		t.Fatal(err)
	}
	runtime := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-old-upgrade"},
		Spec:       platformv1alpha1.AgentRuntimeSpec{AgentRef: agentID, RevisionRef: oldID},
	}
	if err := kubeClient.Create(ctx, runtime); err != nil {
		t.Fatal(err)
	}
	publish := func() *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "/v1/agents/"+agentID+"/publish",
			strings.NewReader(`{"agent_slug":"offline-upgrade","worker_pool_id":"wp-agent-runtime","version":"V3","prepare_offline":true}`))
		request.Header.Set("Authorization", "Bearer test-token")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}
	blocked := publish()
	if blocked.Code != http.StatusConflict || !strings.Contains(blocked.Body.String(), "agent_runtimes_not_stopped") {
		t.Fatalf("publish while old Runtime exists = %d %s", blocked.Code, blocked.Body.String())
	}
	if err := kubeClient.Delete(ctx, runtime); err != nil {
		t.Fatal(err)
	}
	if res := publish(); res.Code != http.StatusServiceUnavailable {
		t.Fatalf("published before Redis offline: %d", res.Code)
	}
	handler.Store.(*fakeLifecycleStore).routing = registry.AgentRecord{AgentID: agentID, ServingState: "Offline"}
	conflict := httptest.NewRequest(http.MethodPost, "/v1/agents/"+agentID+"/publish",
		strings.NewReader(`{"agent_slug":"offline-upgrade","worker_pool_id":"wp-agent-runtime","version":"V4","prepare_offline":true,"runtime_allocation_mode":"exclusive"}`))
	conflict.Header.Set("Authorization", "Bearer test-token")
	rejected := httptest.NewRecorder()
	handler.ServeHTTP(rejected, conflict)
	if rejected.Code != http.StatusConflict || !strings.Contains(rejected.Body.String(), "runtime_allocation_mode_conflict") {
		t.Fatalf("incompatible mode: %d %s", rejected.Code, rejected.Body.String())
	}
	if err := kubeClient.Get(ctx, client.ObjectKey{Name: internalRevisionID(agentID, "V4")}, &platformv1alpha1.AgentRevision{}); !apierrors.IsNotFound(err) {
		t.Fatalf("rejected publish wrote V4: %v", err)
	}
	// A leaked V4 reservation would block this valid V3.
	started := publish()
	if started.Code != http.StatusCreated || !strings.Contains(started.Body.String(), `"serving_state":"Inactive"`) {
		t.Fatalf("publish after old Runtime removal = %d %s", started.Code, started.Body.String())
	}
	if err := kubeClient.Get(ctx, types.NamespacedName{Name: agentID}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Status.LifecycleStatus != platformv1alpha1.AgentLifecycleInactive ||
		agent.Spec.RuntimeState != platformv1alpha1.RuntimeStateRunning || len(agent.Spec.Revisions) != 2 {
		t.Fatalf("prepared Agent = %#v", agent)
	}
	for _, target := range agent.Spec.Revisions {
		if target.Replicas != 0 || target.TrafficWeight != 0 {
			t.Fatalf("preparing agent provisioned or routed a revision: %#v", target)
		}
	}
	// A later ordinary publish to an already Offline Agent should prepare it
	// for prewarming without requiring the prepare_offline flag.
	// Simulate completion of the prior publish before a separate offline operation.
	releasePublishVersion(agent)
	agent.Spec.ServingState = platformv1alpha1.ServingStateOffline
	agent.Spec.RuntimeState = platformv1alpha1.RuntimeStateStopped
	if err := kubeClient.Update(ctx, agent); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Get(ctx, types.NamespacedName{Name: agentID}, agent); err != nil {
		t.Fatal(err)
	}
	agent.Status.LifecycleStatus = platformv1alpha1.AgentLifecycleOffline
	if err := kubeClient.Status().Update(ctx, agent); err != nil {
		t.Fatal(err)
	}
	ordinaryPublish := httptest.NewRequest(http.MethodPost, "/v1/agents/"+agentID+"/publish",
		strings.NewReader(`{"agent_slug":"offline-upgrade","worker_pool_id":"wp-agent-runtime","version":"V4"}`))
	ordinaryPublish.Header.Set("Authorization", "Bearer test-token")
	ordinaryResponse := httptest.NewRecorder()
	handler.ServeHTTP(ordinaryResponse, ordinaryPublish)
	if ordinaryResponse.Code != http.StatusCreated || !strings.Contains(ordinaryResponse.Body.String(), `"serving_state":"Inactive"`) {
		t.Fatalf("ordinary publish to Offline Agent = %d %s", ordinaryResponse.Code, ordinaryResponse.Body.String())
	}
	if err := kubeClient.Get(ctx, types.NamespacedName{Name: agentID}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Spec.ServingState != platformv1alpha1.ServingStateInactive ||
		agent.Spec.RuntimeState != platformv1alpha1.RuntimeStateRunning ||
		agent.Status.LifecycleStatus != platformv1alpha1.AgentLifecycleInactive {
		t.Fatalf("ordinary publish did not prepare Offline Agent: %#v", agent)
	}
}

func TestLifecycleHandlerPublishesExclusiveAgentWithoutPoolRuntime(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	agentID := "abcdef1234567890abcdef1234567890"
	request := httptest.NewRequest(http.MethodPost, "/v1/agents/"+agentID+"/publish",
		strings.NewReader(`{"agent_slug":"exclusive-agent","worker_pool_id":"wp-agent-runtime","runtime_allocation_mode":"exclusive"}`))
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusCreated ||
		!strings.Contains(response.Body.String(), `"runtime_replicas":0`) {
		t.Fatalf("publish exclusive = %d %s", response.Code, response.Body.String())
	}
	var runtimes platformv1alpha1.AgentRuntimeList
	if err := kubeClient.List(context.Background(), &runtimes); err != nil {
		t.Fatal(err)
	}
	for i := range runtimes.Items {
		if runtimes.Items[i].Spec.AgentRef == agentID {
			t.Fatalf("exclusive publish created Runtime %#v", runtimes.Items[i])
		}
	}
}

func TestLifecycleHandlerRejectsExclusiveRuntimeReplicas(t *testing.T) {
	handler, _, _ := newLifecycleTestHandler(t)
	agentID := "fedcba0987654321fedcba0987654321"
	request := httptest.NewRequest(http.MethodPost, "/v1/agents/"+agentID+"/publish",
		strings.NewReader(`{"worker_pool_id":"wp-agent-runtime","runtime_allocation_mode":"exclusive","runtime_replicas":2}`))
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("exclusive replicas = %d %s", response.Code, response.Body.String())
	}
}

func TestLifecycleHandlerRejectsInvalidPublish(t *testing.T) {
	handler, _, _ := newLifecycleTestHandler(t)
	request := httptest.NewRequest(http.MethodPost,
		"/v1/agents/not-an-app-id/publish", strings.NewReader(`{"worker_pool_id":"wp-agent-runtime"}`))
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest ||
		!strings.Contains(response.Body.String(), "invalid_publish_request") {
		t.Fatalf("invalid publish = %d %s", response.Code, response.Body.String())
	}
}

func TestLifecycleHandlerUpdatesRevisionTraffic(t *testing.T) {
	h, a, read := trafficFixture(t)
	response := submitTraffic(t, h, a)
	if response.Code != http.StatusAccepted {
		t.Fatalf("response = %d %s", response.Code, response.Body)
	}
	observed := read()
	if observed.Spec.Revisions[0].TrafficWeight != 100 || observed.Spec.Revisions[1].Replicas != 0 {
		t.Fatal(observed.Spec)
	}
	op, err := readTrafficUpdate(observed)
	if err != nil || op.Phase != "Prewarming" {
		t.Fatalf("operation = %+v %v", op, err)
	}
}

func TestLifecycleHandlerPersistsDeleteDecisionAndRejectsRevisionReactivation(t *testing.T) {
	h, a, _ := trafficFixture(t)
	revision := &platformv1alpha1.AgentRevision{}
	if err := h.Client.Get(context.Background(), types.NamespacedName{Name: "traffic-old"}, revision); err != nil {
		t.Fatal(err)
	}
	revision.Spec.ZeroTrafficAction = platformv1alpha1.AgentRevisionZeroTrafficActionDelete
	if err := h.Client.Update(context.Background(), revision); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPut, "/v1/agents/"+a.Name+"/revisions/traffic", strings.NewReader(`{"revisions":[{"version":"V1","traffic_weight":100,"runtime_replicas":1}]}`))
	req.Header.Set("Authorization", "Bearer test-token")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 409 || !strings.Contains(w.Body.String(), "revision_delete_already_requested") {
		t.Fatalf("reactivation: %d %s", w.Code, w.Body)
	}
}

func TestLifecycleHandlerPrewarmsInactiveAgentBeforeActivation(t *testing.T) {
	h, a, read := trafficFixture(t)
	a.Spec.ServingState = platformv1alpha1.ServingStateInactive
	a.Spec.Revisions[0].TrafficWeight = 0
	if err := h.Client.Update(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	w := submitTraffic(t, h, a)
	if w.Code != 202 {
		t.Fatal(w.Body)
	}
	p := &TrafficUpdateProcessor{Handler: h}
	if err := p.Process(context.Background()); err != nil {
		t.Fatal(err)
	}
	observed := read()
	if observed.Spec.ServingState != platformv1alpha1.ServingStateInactive || observed.Spec.Revisions[1].TrafficWeight != 0 || observed.Spec.Revisions[1].Replicas != 1 {
		t.Fatalf("prewarming opened entry: %+v", observed.Spec)
	}
	if err := p.Process(context.Background()); err != nil {
		t.Fatal(err)
	}
	op, _ := readTrafficUpdate(read())
	if op.Phase != "WaitingReady" {
		t.Fatal(op)
	}
}

func TestLifecycleHandlerRejectsTrafficForOfflineAgent(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	agentID := "abcdef1234567890abcdef1234567890"
	revisionID := "rev-" + agentID + "-v1"
	if err := kubeClient.Create(context.Background(), &platformv1alpha1.AgentRevision{
		ObjectMeta: metav1.ObjectMeta{Name: revisionID},
		Spec: platformv1alpha1.AgentRevisionSpec{AgentRef: agentID, Version: "V1", Image: "agent-runtime",
			RuntimeSpecRef: "agent-runtime-v1", LifecycleState: platformv1alpha1.RevisionLifecyclePublished},
	}); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Create(context.Background(), &platformv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: agentID},
		Spec: platformv1alpha1.AgentSpec{ServingState: platformv1alpha1.ServingStateOffline,
			RuntimeState: platformv1alpha1.RuntimeStateStopped, WorkerPoolRef: "wp-agent-runtime",
			Revisions: []platformv1alpha1.AgentRevisionTarget{{RevisionRef: revisionID}}},
	}); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPut, "/v1/agents/"+agentID+"/revisions/traffic",
		strings.NewReader(`{"revisions":[{"version":"V1","traffic_weight":100,"runtime_replicas":1}]}`))
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "agent_lifecycle_conflict") {
		t.Fatalf("offline traffic = %d %s", response.Code, response.Body.String())
	}
}

func TestLifecycleHandlerRequiresAgentOfflineOperationToDisableAllTraffic(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	agentID := "abcdef1234567890abcdef1234567890"
	revisionID := "rev-" + agentID + "-v1"
	revision := &platformv1alpha1.AgentRevision{
		ObjectMeta: metav1.ObjectMeta{Name: revisionID},
		Spec: platformv1alpha1.AgentRevisionSpec{
			AgentRef: agentID, Version: "v1", Image: "agent-runtime",
			RuntimeSpecRef: "agent-runtime-v1",
			LifecycleState: platformv1alpha1.RevisionLifecyclePublished,
		},
	}
	if err := kubeClient.Create(context.Background(), revision); err != nil {
		t.Fatal(err)
	}
	agent := &platformv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: agentID},
		Spec: platformv1alpha1.AgentSpec{
			ServingState:          platformv1alpha1.ServingStateOnline,
			RuntimeState:          platformv1alpha1.RuntimeStateRunning,
			RuntimeAllocationMode: platformv1alpha1.AgentRuntimeAllocationShared,
			WorkerPoolRef:         "wp-agent-runtime",
			Revisions: []platformv1alpha1.AgentRevisionTarget{{
				RevisionRef: revisionID, Replicas: 2, TrafficWeight: 100,
			}},
		},
	}
	if err := kubeClient.Create(context.Background(), agent); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPut, "/v1/agents/"+agentID+"/revisions/traffic",
		strings.NewReader(`{"revisions":[{"version":"V1","traffic_weight":0,"runtime_replicas":0}]}`))
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "use_agent_offline_operation") {
		t.Fatalf("response = %d %s", response.Code, response.Body.String())
	}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: agentID}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Spec.ServingState != platformv1alpha1.ServingStateOnline ||
		agent.Spec.Revisions[0].TrafficWeight != 100 || agent.Spec.Revisions[0].Replicas != 2 {
		t.Fatalf("Agent changed outside offline operation = %#v", agent.Spec)
	}
}

func TestLifecycleHandlerRejectsInvalidRevisionTrafficTotal(t *testing.T) {
	handler, _, _ := newLifecycleTestHandler(t)
	request := httptest.NewRequest(http.MethodPut, "/v1/agents/ag-admin/revisions/traffic",
		strings.NewReader(`{"revisions":[{"version":"V1","traffic_weight":90}]}`))
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest ||
		!strings.Contains(response.Body.String(), "traffic_weight_total_must_be_0_or_100") {
		t.Fatalf("response = %d %s", response.Code, response.Body.String())
	}
}

func TestLifecycleHandlerPublishesExistingDraftRevision(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	agentID := "1234567890abcdef1234567890abcdef"
	revision := &platformv1alpha1.AgentRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "rev-" + agentID},
		Spec: platformv1alpha1.AgentRevisionSpec{
			AgentRef: agentID, Version: "v1", Image: "agent-runtime",
			RuntimeSpecRef: "agent-runtime-v1",
			LifecycleState: platformv1alpha1.RevisionLifecycleDraft,
		},
	}
	if err := kubeClient.Create(context.Background(), revision); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/agents/"+agentID+"/publish",
		strings.NewReader(`{"agent_slug":"draft-agent","worker_pool_id":"wp-agent-runtime"}`))
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("publish Draft = %d %s", response.Code, response.Body.String())
	}
	if err := kubeClient.Get(context.Background(),
		types.NamespacedName{Name: revision.Name}, revision); err != nil {
		t.Fatal(err)
	}
	if revision.Spec.LifecycleState != platformv1alpha1.RevisionLifecyclePublished {
		t.Fatalf("Draft revision state = %q", revision.Spec.LifecycleState)
	}
}

func TestLifecycleHandlerStartsAgentRuntimesAsExplicitBatch(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	request := httptest.NewRequest(http.MethodPost, "/internal/agents/ag-admin/runtimes/start", nil)
	request.Header.Set("Authorization", "Bearer test-token")
	request.Header.Set("X-Mbox-Actor", "agent-admin")
	request.Header.Set("Idempotency-Key", "agent-start-1")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusNotFound {
		t.Fatalf("removed batch start still accepted: %d %s", response.Code, response.Body.String())
	}
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Name: "ag-admin"}, agent); err != nil {
		t.Fatal(err)
	}
	if agent.Spec.RuntimeState != platformv1alpha1.RuntimeStateStopped {
		t.Fatalf("removed API changed Agent: %#v", agent)
	}
}

func TestLifecycleHandlerReleasesRouteWithAuditActor(t *testing.T) {
	handler, _, store := newLifecycleTestHandler(t)
	request := httptest.NewRequest(http.MethodDelete, "/internal/routes/route-release", nil)
	request.Header.Set("Authorization", "Bearer test-token")
	request.Header.Set("X-Mbox-Actor", "release-admin")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("response = %d %s", response.Code, response.Body.String())
	}
	if store.releasedRoute != "route-release" || store.releasedActor != "release-admin" {
		t.Fatalf("release audit = %q/%q", store.releasedRoute, store.releasedActor)
	}
}

func TestRuntimeDeletionPreviewAndCreateAreExplicitAndRestartSafe(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	preview := httptest.NewRequest(http.MethodPost,
		"/v1/agents/ag-admin/runtimes/deletions/preview", nil)
	preview.Header.Set("Authorization", "Bearer test-token")
	previewResponse := httptest.NewRecorder()
	handler.ServeHTTP(previewResponse, preview)
	if previewResponse.Code != http.StatusOK ||
		!strings.Contains(previewResponse.Body.String(), `"runtime_count":1`) {
		t.Fatalf("preview = %d %s", previewResponse.Code, previewResponse.Body.String())
	}

	body := `{"confirm_agent_id":"ag-admin","confirm_runtime_count":1,` +
		`"mode":"rebuild","idempotency_key":"delete-ag-admin-1"}`
	request := httptest.NewRequest(http.MethodPost,
		"/v1/agents/ag-admin/runtimes/deletions", strings.NewReader(body))
	request.Header.Set("Authorization", "Bearer test-token")
	request.Header.Set("X-Mbox-Actor", "batch-admin")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusAccepted ||
		!strings.Contains(response.Body.String(), `"phase":"Pending"`) {
		t.Fatalf("create = %d %s", response.Code, response.Body.String())
	}
	var created RuntimeDeletionOperation
	if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	getRequest := httptest.NewRequest(http.MethodGet,
		"/v1/agents/ag-admin/runtimes/deletions", nil)
	getRequest.Header.Set("Authorization", "Bearer test-token")
	getResponse := httptest.NewRecorder()
	handler.ServeHTTP(getResponse, getRequest)
	if getResponse.Code != http.StatusOK {
		t.Fatalf("get = %d %s", getResponse.Code, getResponse.Body.String())
	}
	retryRequest := httptest.NewRequest(http.MethodPost,
		"/v1/agents/ag-admin/runtimes/deletions:retry", nil)
	retryRequest.Header.Set("Authorization", "Bearer test-token")
	retryResponse := httptest.NewRecorder()
	handler.ServeHTTP(retryResponse, retryRequest)
	if retryResponse.Code != http.StatusAccepted {
		t.Fatalf("retry = %d %s", retryResponse.Code, retryResponse.Body.String())
	}
	wrongAgentRequest := httptest.NewRequest(http.MethodGet,
		"/v1/agents/ag-other/runtimes/deletions", nil)
	wrongAgentRequest.Header.Set("Authorization", "Bearer test-token")
	wrongAgentResponse := httptest.NewRecorder()
	handler.ServeHTTP(wrongAgentResponse, wrongAgentRequest)
	if wrongAgentResponse.Code != http.StatusNotFound {
		t.Fatalf("wrong agent get = %d %s",
			wrongAgentResponse.Code, wrongAgentResponse.Body.String())
	}
	wrongAgentRetryRequest := httptest.NewRequest(http.MethodPost,
		"/v1/agents/ag-other/runtimes/deletions:retry", nil)
	wrongAgentRetryRequest.Header.Set("Authorization", "Bearer test-token")
	wrongAgentRetryResponse := httptest.NewRecorder()
	handler.ServeHTTP(wrongAgentRetryResponse, wrongAgentRetryRequest)
	if wrongAgentRetryResponse.Code != http.StatusNotFound {
		t.Fatalf("wrong agent retry = %d %s",
			wrongAgentRetryResponse.Code, wrongAgentRetryResponse.Body.String())
	}
	var operations corev1.ConfigMapList
	if err := kubeClient.List(context.Background(), &operations,
		client.InNamespace(defaultOperationNS)); err != nil {
		t.Fatal(err)
	}
	if len(operations.Items) != 1 ||
		operations.Items[0].Labels[deletionOperationLabel] != "true" {
		t.Fatalf("operation ConfigMaps = %#v", operations.Items)
	}
}

func TestPublishWaitsForPreviousAgentDeletionToFinish(t *testing.T) {
	h, kube, store := newLifecycleTestHandler(t)
	ctx := context.Background()
	const id = "ag-recreate"
	old := &platformv1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: id, UID: "old-uid"}}
	if err := kube.Create(ctx, old); err != nil {
		t.Fatal(err)
	}
	op := &AgentDeletionOperation{ID: "op-recreate", AgentID: id, AgentUID: old.UID, Phase: "DeletingAgent", StartedAt: time.Now()}
	if err := h.saveAgentDeletionOperation(ctx, op, true); err != nil {
		t.Fatal(err)
	}
	process := func() {
		t.Helper()
		p := &AgentDeletionProcessor{Client: kube, APIReader: kube, Store: store}
		if err := p.Process(ctx); err != nil {
			t.Fatal(err)
		}
	}
	request := func(method, path, body string, want int) {
		t.Helper()
		// Simulate a fresh controller replica using only shared persisted state.
		replica := &Handler{Client: kube, APIReader: kube, Store: store, Token: h.Token}
		req := httptest.NewRequest(method, "/v1/agents/"+id+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+h.Token)
		res := httptest.NewRecorder()
		replica.ServeHTTP(res, req)
		if res.Code != want {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, res.Code, want, res.Body.String())
		}
	}
	process()
	if err := kube.Get(ctx, client.ObjectKey{Name: id}, old); !apierrors.IsNotFound(err) {
		t.Fatalf("old Agent still present: %v", err)
	}
	const body = `{"version":"V5","agent_slug":"recreate","worker_pool_id":"wp-agent-runtime"}`
	request(http.MethodGet, "/deletions", "", http.StatusOK)
	request(http.MethodPost, "/publish", body, http.StatusConflict)
	if err := kube.Get(ctx, client.ObjectKey{Name: internalRevisionID(id, "V5")}, &platformv1alpha1.AgentRevision{}); !apierrors.IsNotFound(err) {
		t.Fatalf("rejected publish created a revision: %v", err)
	}
	process()
	request(http.MethodGet, "/deletions", "", http.StatusNoContent)
	request(http.MethodPost, "/publish", body, http.StatusCreated)
	process()
	request(http.MethodGet, "/deletions", "", http.StatusNotFound)
}

func TestDeleteAdmissionWaitsForReservedPublish(t *testing.T) {
	for _, tc := range []struct {
		name, failedVersion, routedVersion string
		want                               int
	}{
		{"publishing", "", "", http.StatusConflict},
		{"old failure", "V2", "", http.StatusConflict},
		{"old route", "", "V2", http.StatusConflict},
		{"failed target", "V3", "", http.StatusAccepted},
		{"recovered cutover", "", "V3", http.StatusAccepted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, kube, store := newLifecycleTestHandler(t)
			ctx := context.Background()
			key := types.NamespacedName{Name: "ag-admin"}
			agent := &platformv1alpha1.Agent{}
			if err := kube.Get(ctx, key, agent); err != nil {
				t.Fatal(err)
			}
			agent.Annotations = map[string]string{pendingPublishVersion: "v3"}
			agent.Spec.ServingState = platformv1alpha1.ServingStateOnline
			agent.Spec.Revisions = []platformv1alpha1.AgentRevisionTarget{{RevisionRef: "rev-target", TrafficWeight: 100}}
			if err := kube.Update(ctx, agent); err != nil {
				t.Fatal(err)
			}
			if tc.routedVersion != "" {
				store.routing = registry.AgentRecord{AgentID: key.Name, ServingState: "Online", Revisions: []registry.RevisionRoute{{RevisionID: "rev-target", Version: tc.routedVersion, TrafficWeight: 100}}}
			}
			body := `{"confirm_agent_id":"ag-admin","release_routes":true,"failed_publish_version":"` + tc.failedVersion + `"}`
			req := httptest.NewRequest(http.MethodDelete, "/v1/agents/ag-admin", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer test-token")
			res := httptest.NewRecorder()
			h.ServeHTTP(res, req)
			if res.Code != tc.want {
				t.Fatalf("delete = %d %s", res.Code, res.Body.String())
			}
			if tc.want == http.StatusConflict {
				if err := kube.Get(ctx, key, agent); err != nil {
					t.Fatal(err)
				}
				if agent.Annotations[pendingPublishVersion] != "v3" || agent.Annotations[agentLifecycleOperationID] != "" || !strings.Contains(res.Body.String(), "agent_publish_in_progress") {
					t.Fatalf("publish interrupted: %v, %s", agent.Annotations, res.Body.String())
				}
			}
		})
	}
}

func TestAgentDeletionOperationRemovesRuntimeRevisionAndAgent(t *testing.T) {
	handler, kubeClient, _ := newLifecycleTestHandler(t)
	ctx := context.Background()
	agent := &platformv1alpha1.Agent{}
	if err := kubeClient.Get(ctx, types.NamespacedName{Name: "ag-admin"}, agent); err != nil {
		t.Fatal(err)
	}
	agent.Spec.DisplayName = "Admin Agent"
	agent.Spec.ServingState = platformv1alpha1.ServingStateOffline
	agent.Spec.RuntimeState = platformv1alpha1.RuntimeStateRunning
	agent.Spec.Revisions = []platformv1alpha1.AgentRevisionTarget{{RevisionRef: "rev-admin", Replicas: 0, TrafficWeight: 0}}
	if err := kubeClient.Update(ctx, agent); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Create(ctx, &platformv1alpha1.AgentRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "rev-admin"},
		Spec:       platformv1alpha1.AgentRevisionSpec{AgentRef: "ag-admin", Version: "v1", Image: "runtime:v1", RuntimeSpecRef: "agent-runtime-v1", LifecycleState: platformv1alpha1.RevisionLifecyclePublished},
	}); err != nil {
		t.Fatal(err)
	}

	request := httptest.NewRequest(http.MethodDelete, "/v1/agents/ag-admin", strings.NewReader(
		`{"confirm_agent_id":"ag-admin","release_routes":true}`))
	request.Header.Set("Authorization", "Bearer test-token")
	request.Header.Set("X-Mbox-Actor", "agent-runtime-approval")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusAccepted {
		t.Fatalf("delete Agent = %d %s", response.Code, response.Body.String())
	}
	var created AgentDeletionOperation
	if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}

	duplicate := httptest.NewRequest(http.MethodDelete, "/v1/agents/ag-admin", strings.NewReader(
		`{"confirm_agent_id":"ag-admin","release_routes":true}`))
	duplicate.Header.Set("Authorization", "Bearer test-token")
	duplicateResponse := httptest.NewRecorder()
	handler.ServeHTTP(duplicateResponse, duplicate)
	var duplicateOperation AgentDeletionOperation
	if duplicateResponse.Code != http.StatusAccepted {
		t.Fatalf("duplicate = %d %s", duplicateResponse.Code, duplicateResponse.Body.String())
	}
	if err := json.Unmarshal(duplicateResponse.Body.Bytes(), &duplicateOperation); err != nil {
		t.Fatal(err)
	}
	if duplicateOperation.ID != created.ID {
		t.Fatal("different idempotency key created a concurrent deletion")
	}
	processor := &AgentDeletionProcessor{Client: kubeClient, Store: handler.Store.(*fakeLifecycleStore), Now: func() time.Time { return time.Unix(20, 0) }}
	for range 5 {
		if err := processor.Process(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for name, object := range map[string]client.Object{
		"Agent": &platformv1alpha1.Agent{}, "AgentRevision": &platformv1alpha1.AgentRevision{}, "AgentRuntime": &platformv1alpha1.AgentRuntime{},
	} {
		resourceName := map[string]string{"Agent": "ag-admin", "AgentRevision": "rev-admin", "AgentRuntime": "rt-admin"}[name]
		if err := kubeClient.Get(ctx, types.NamespacedName{Name: resourceName}, object); !apierrors.IsNotFound(err) {
			t.Fatalf("%s still exists: %v", name, err)
		}
	}
	var indexed corev1.ConfigMapList
	if err := kubeClient.List(ctx, &indexed, client.MatchingLabels{agentDeletionAgentLabel: "ag-admin"}); err != nil || len(indexed.Items) != 0 {
		t.Fatalf("completed deletion still indexed by agent: count=%d err=%v", len(indexed.Items), err)
	}
	if err := processor.Process(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := handler.loadAgentDeletionOperation(ctx, created.ID); !apierrors.IsNotFound(err) {
		t.Fatalf("completed record not collected: %v", err)
	}
	statusRequest := httptest.NewRequest(http.MethodGet, "/v1/agents/ag-admin/deletions", nil)
	statusRequest.Header.Set("Authorization", "Bearer test-token")
	statusResponse := httptest.NewRecorder()
	handler.ServeHTTP(statusResponse, statusRequest)
	if statusResponse.Code != http.StatusNoContent {
		t.Fatalf("absent Agent: %d", statusResponse.Code)
	}

	repeat := httptest.NewRequest(http.MethodDelete, "/v1/agents/ag-admin", strings.NewReader(`{"confirm_agent_id":"ag-admin"}`))
	repeat.Header.Set("Authorization", "Bearer test-token")
	repeatResponse := httptest.NewRecorder()
	handler.ServeHTTP(repeatResponse, repeat)
	if repeatResponse.Code != http.StatusNoContent {
		t.Fatalf("idempotent missing Agent delete = %d", repeatResponse.Code)
	}
}
func newLifecycleTestHandler(
	t *testing.T,
) (*Handler, client.Client, *fakeLifecycleStore) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := platformv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	runtimeObject := &platformv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-admin"},
		Spec: platformv1alpha1.AgentRuntimeSpec{
			AgentRef: "ag-admin", RevisionRef: "rev-admin",
			DesiredState: platformv1alpha1.RuntimeStateRunning,
		},
	}
	agent := &platformv1alpha1.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: "ag-admin", UID: "agent-current-uid"},
		Spec: platformv1alpha1.AgentSpec{
			RuntimeState: platformv1alpha1.RuntimeStateStopped,
		},
	}
	workerPool := &platformv1alpha1.WorkerPool{ObjectMeta: metav1.ObjectMeta{Name: "wp-agent-runtime"}}
	builder := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&platformv1alpha1.Agent{}, &platformv1alpha1.AgentRuntime{}).
		WithObjects(runtimeObject, agent, workerPool)
	kubeClient := builder.Build()
	store := &fakeLifecycleStore{}
	return &Handler{Client: kubeClient, Store: store, Token: "test-token"}, kubeClient, store
}

var _ registry.RouteLifecycleStore = (*fakeLifecycleStore)(nil)

func TestCurrentAgentLifecycleOperationNeedsOnlyAgentID(t *testing.T) {
	h, c, _ := newLifecycleTestHandler(t)
	ctx := context.Background()
	older := &AgentLifecycleOperation{ID: "op-older", AgentID: "ag-admin", Phase: "Complete", StartedAt: time.Now().Add(-time.Hour)}
	current := &AgentLifecycleOperation{ID: "op-current", AgentID: "ag-admin", Phase: "Pending", StartedAt: time.Now()}
	for _, operation := range []*AgentLifecycleOperation{older, current} {
		if err := h.saveAgentLifecycleOperation(ctx, operation, true); err != nil {
			t.Fatal(err)
		}
	}
	agent := &platformv1alpha1.Agent{}
	if err := c.Get(ctx, types.NamespacedName{Name: "ag-admin"}, agent); err != nil {
		t.Fatal(err)
	}
	// Admission wins over the retained history, including a newer retry generation.
	admission := *current
	admission.RetryGeneration = 2
	data, _ := json.Marshal(admission)
	agent.Annotations = map[string]string{agentLifecycleAdmission: string(data), agentLifecycleOperationID: current.ID}
	if err := c.Update(ctx, agent); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/v1/agents/ag-admin/operations", nil)
	request.Header.Set("Authorization", "Bearer test-token")
	response := httptest.NewRecorder()
	h.ServeHTTP(response, request)
	var result AgentLifecycleOperation
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &result) != nil || result.ID != current.ID || result.RetryGeneration != 2 {
		t.Fatalf("current lifecycle query = %d %s", response.Code, response.Body.String())
	}
	legacy := httptest.NewRequest(http.MethodGet, "/v1/agents/ag-admin/operations/"+current.ID, nil)
	legacy.Header.Set("Authorization", "Bearer test-token")
	removed := httptest.NewRecorder()
	h.ServeHTTP(removed, legacy)
	if removed.Code < 400 {
		t.Fatalf("removed operation-ID query still accepted: %d %s", removed.Code, removed.Body.String())
	}
}

func TestRuntimeDeletionFailureRequiresExplicitRetry(t *testing.T) {
	h, c, _ := newLifecycleTestHandler(t)
	ctx := context.Background()
	obj := &platformv1alpha1.AgentRuntime{}
	key := types.NamespacedName{Name: "rt-admin"}
	if err := c.Get(ctx, key, obj); err != nil {
		t.Fatal(err)
	}
	obj.Finalizers = []string{"test/cleanup"}
	obj.Annotations = map[string]string{"platform.mbox.local/cleanup-round": "op-retry/0", "platform.mbox.local/cleanup-last-error": "home permission denied"}
	if err := c.Update(ctx, obj); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, obj); err != nil {
		t.Fatal(err)
	}
	op := &RuntimeDeletionOperation{ID: "op-retry", AgentID: "ag-admin", Phase: "Running", Targets: []string{"rt-admin"}, Total: 1, StartedAt: time.Now()}
	if err := h.saveDeletionOperation(ctx, op, true); err != nil {
		t.Fatal(err)
	}
	p := &RuntimeDeletionProcessor{Client: c}
	if err := p.Process(ctx); err != nil {
		t.Fatal(err)
	}
	failed, err := h.loadDeletionOperation(ctx, op.ID)
	if err != nil {
		t.Fatal(err)
	}
	if failed.Phase != "PartialFailed" || failed.FailedTargets["rt-admin"] != "home permission denied" {
		t.Fatalf("lost failure: %#v", failed)
	}
	// Poll/restart cannot silently reopen the failed round.
	if err := (&RuntimeDeletionProcessor{Client: c}).Process(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, key, obj); err != nil {
		t.Fatal(err)
	}
	if obj.Annotations["platform.mbox.local/cleanup-last-error"] == "" {
		t.Fatal("automatically retried")
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/agents/ag-admin/runtimes/deletions:retry", nil)
	req.Header.Set("Authorization", "Bearer test-token")
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	if res.Code != http.StatusAccepted {
		t.Fatalf("retry: %d %s", res.Code, res.Body.String())
	}
	if err := p.Process(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, key, obj); err != nil {
		t.Fatal(err)
	}
	if obj.Annotations["platform.mbox.local/cleanup-last-error"] != "" || obj.Annotations["platform.mbox.local/cleanup-round"] != "op-retry/1" {
		t.Fatal("manual retry did not reopen cleanup")
	}
	// Only confirmed cleanup removes the retained record.
	obj.Finalizers = nil
	if err := c.Update(ctx, obj); err != nil {
		t.Fatal(err)
	}
	if err := p.Process(ctx); err != nil {
		t.Fatal(err)
	}
	done, err := h.loadDeletionOperation(ctx, op.ID)
	if err != nil || done.Phase != "Complete" {
		t.Fatalf("completion: %#v %v", done, err)
	}
}

type unavailableTaskWriter struct{ client.Client }

func (c unavailableTaskWriter) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if cm, ok := obj.(*corev1.ConfigMap); ok && cm.Labels[agentDeletionOperationLabel] == "true" {
		return fmt.Errorf("interrupted before task creation")
	}
	return c.Client.Create(ctx, obj, opts...)
}

func TestRegisteredDeleteCompletesWithoutSecondRequest(t *testing.T) {
	h, kube, store := newLifecycleTestHandler(t)
	h.Client = unavailableTaskWriter{kube}
	request := httptest.NewRequest(http.MethodDelete, "/v1/agents/ag-admin", strings.NewReader(`{"confirm_agent_id":"ag-admin","release_routes":true}`))
	request.Header.Set("Authorization", "Bearer test-token")
	res := httptest.NewRecorder()
	h.ServeHTTP(res, request)
	var receipt AgentDeletionOperation
	if err := json.Unmarshal(res.Body.Bytes(), &receipt); err != nil || res.Code != http.StatusAccepted || receipt.ID == "" {
		t.Fatalf("receipt: %d %s", res.Code, res.Body.String())
	}
	restarted := &Handler{Client: kube, APIReader: kube, Store: store, Token: h.Token}
	if _, err := restarted.loadAgentDeletionOperation(context.Background(), receipt.ID); !apierrors.IsNotFound(err) {
		t.Fatalf("expected missing task: %v", err)
	}
	query := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/v1/agents/ag-admin/deletions", nil)
		req.Header.Set("Authorization", "Bearer test-token")
		rec := httptest.NewRecorder()
		restarted.ServeHTTP(rec, req)
		return rec
	}
	if got := query(); got.Code != http.StatusOK || !strings.Contains(got.Body.String(), receipt.ID) || !strings.Contains(got.Body.String(), `"phase":"Pending"`) {
		t.Fatal(got.Body.String())
	}
	p := &AgentDeletionProcessor{Client: kube, APIReader: kube, Store: store}
	for range 8 {
		if err := p.Process(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if got := query(); got.Code != http.StatusNoContent || store.offlineAgent != "ag-admin" {
		t.Fatalf("completion %d %s", got.Code, got.Body.String())
	}
	if err := kube.Get(context.Background(), client.ObjectKey{Name: "rt-admin"}, &platformv1alpha1.AgentRuntime{}); !apierrors.IsNotFound(err) {
		t.Fatalf("runtime cleanup: %v", err)
	}
}

func TestAgentDeletionRecoversInterruptedAdmission(t *testing.T) {
	h, c, _ := newLifecycleTestHandler(t)
	ctx := context.Background()
	agent := &platformv1alpha1.Agent{}
	if err := c.Get(ctx, types.NamespacedName{Name: "ag-admin"}, agent); err != nil {
		t.Fatal(err)
	}
	original := &AgentDeletionOperation{ID: "op-original", AgentID: "ag-admin", Actor: "original-user", IdempotencyKey: "original-key", ReleaseRoutes: true, Phase: "Pending", StartedAt: time.Now()}
	payload, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	agent.Annotations = map[string]string{agentLifecycleOperationID: original.ID, agentLifecycleOperationType: "delete", "platform.mbox.local/delete-admission": string(payload)}
	if err := c.Update(ctx, agent); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash after the atomic admission write, before task creation.
	for range 2 {
		req := httptest.NewRequest(http.MethodDelete, "/v1/agents/ag-admin", strings.NewReader(`{"confirm_agent_id":"ag-admin","release_routes":true}`))
		req.Header.Set("Authorization", "Bearer test-token")
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		if res.Code != http.StatusAccepted {
			t.Fatalf("recovery: %d %s", res.Code, res.Body.String())
		}
		var recovered AgentDeletionOperation
		if err := json.Unmarshal(res.Body.Bytes(), &recovered); err != nil {
			t.Fatal(err)
		}
		if recovered.ID != original.ID || recovered.Actor != original.Actor || recovered.IdempotencyKey != original.IdempotencyKey {
			t.Fatalf("replaced original admission: %#v", recovered)
		}
	}
	var tasks corev1.ConfigMapList
	if err := c.List(ctx, &tasks, client.MatchingLabels{agentDeletionOperationLabel: "true"}); err != nil {
		t.Fatal(err)
	}
	if len(tasks.Items) != 1 {
		t.Fatalf("tasks=%d", len(tasks.Items))
	}
}

func TestCleanupOwnershipDoesNotEraseAnotherOperationsFailure(t *testing.T) {
	_, c, _ := newLifecycleTestHandler(t)
	ctx := context.Background()
	key := types.NamespacedName{Name: "rt-admin"}
	obj := &platformv1alpha1.AgentRuntime{}
	load := func() {
		t.Helper()
		if err := c.Get(ctx, key, obj); err != nil {
			t.Fatal(err)
		}
	}
	load()
	if err := claimRuntimeCleanup(ctx, c, obj, "op-first/0", false); err != nil {
		t.Fatal(err)
	}
	// A competing request observes the active round and consumes its retry intent.
	load()
	if err := claimRuntimeCleanup(ctx, c, obj, "op-second/1", true); err != nil {
		t.Fatal(err)
	}
	load()
	obj.Annotations["platform.mbox.local/cleanup-last-error"] = "file cleanup failed"
	if err := c.Update(ctx, obj); err != nil {
		t.Fatal(err)
	}
	// Ordinary polling must not turn that earlier request into a new cleanup round.
	load()
	if err := claimRuntimeCleanup(ctx, c, obj, "op-second/1", true); err != nil {
		t.Fatal(err)
	}
	load()
	if obj.Annotations["platform.mbox.local/cleanup-last-error"] == "" || obj.Annotations["platform.mbox.local/cleanup-round"] != "op-first/0" {
		t.Fatal("competing operation erased failure")
	}
	// A new explicit retry can take ownership once, without restarting the process.
	if err := claimRuntimeCleanup(ctx, c, obj, "op-second/2", true); err != nil {
		t.Fatal(err)
	}
	load()
	if obj.Annotations["platform.mbox.local/cleanup-last-error"] != "" || obj.Annotations["platform.mbox.local/cleanup-round"] != "op-second/2" {
		t.Fatal("explicit retry did not claim failed cleanup")
	}
	if err := claimRuntimeCleanup(ctx, c, obj, "op-first/0", false); err != nil {
		t.Fatal(err)
	}
	load()
	if obj.Annotations["platform.mbox.local/cleanup-round"] != "op-second/2" {
		t.Fatal("old owner reclaimed cleanup")
	}
}

func TestRuntimeDeletionDoesNotLimitBatchSize(t *testing.T) {
	h, c, _ := newLifecycleTestHandler(t)
	ctx := context.Background()
	var targets []string
	for _, id := range []string{"rt-batch-a", "rt-batch-b", "rt-batch-c", "rt-batch-d", "rt-batch-e", "rt-batch-f", "rt-batch-g"} {
		obj := &platformv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: id}, Spec: platformv1alpha1.AgentRuntimeSpec{AgentRef: "ag-admin"}}
		if err := c.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
		targets = append(targets, id)
	}
	op := &RuntimeDeletionOperation{ID: "op-unlimited", AgentID: "ag-admin", Targets: targets, Total: len(targets), Phase: "Pending", StartedAt: time.Now()}
	if err := h.saveDeletionOperation(ctx, op, true); err != nil {
		t.Fatal(err)
	}
	p := &RuntimeDeletionProcessor{Client: c, Concurrency: 1}
	if err := p.Process(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range targets {
		if !apierrors.IsNotFound(c.Get(ctx, types.NamespacedName{Name: id}, &platformv1alpha1.AgentRuntime{})) {
			t.Fatalf("batch limited: %s", id)
		}
	}
}

func TestAgentDeletionDoesNotReusePreviousAgentCompletion(t *testing.T) {
	for _, previous := range []struct {
		name string
		uid  types.UID
		key  string
	}{
		{name: "same-key", uid: "replaced-uid", key: "delete-key"},
		{name: "fallback-by-agent-id", uid: "replaced-uid", key: "old-key"},
		{name: "legacy-completion", key: "delete-key"},
	} {
		t.Run(previous.name, func(t *testing.T) {
			h, c, _ := newLifecycleTestHandler(t)
			ctx := context.Background()
			old := &AgentDeletionOperation{
				ID: "op-old", AgentID: "ag-admin", AgentUID: previous.uid,
				IdempotencyKey: previous.key, Phase: "Complete", StartedAt: time.Unix(10, 0),
			}
			if err := h.saveAgentDeletionOperation(ctx, old, true); err != nil {
				t.Fatal(err)
			}
			request := func(method, path, payload string) (*httptest.ResponseRecorder, AgentDeletionOperation) {
				t.Helper()
				req := httptest.NewRequest(method, path, strings.NewReader(payload))
				req.Header.Set("Authorization", "Bearer test-token")
				res := httptest.NewRecorder()
				h.ServeHTTP(res, req)
				var operation AgentDeletionOperation
				if err := json.Unmarshal(res.Body.Bytes(), &operation); err != nil {
					t.Fatalf("decode response %d %s: %v", res.Code, res.Body.String(), err)
				}
				return res, operation
			}
			remove := func(key string) AgentDeletionOperation {
				t.Helper()
				res, operation := request(http.MethodDelete, "/v1/agents/ag-admin", fmt.Sprintf(
					`{"confirm_agent_id":"ag-admin","release_routes":true,"reason":%q}`, key))
				if res.Code != http.StatusAccepted || operation.AgentUID != "" {
					t.Fatalf("delete response = %d %s", res.Code, res.Body.String())
				}
				return operation
			}
			currentPath := "/v1/agents/ag-admin/deletions"
			res, _ := request(http.MethodGet, currentPath, "")
			if res.Code != http.StatusNotFound {
				t.Fatalf("recreated Agent inherited the old deletion: %d %s", res.Code, res.Body.String())
			}
			res, _ = request(http.MethodPost, currentPath+":retry", "")
			if res.Code != http.StatusNotFound {
				t.Fatalf("retried a deletion for the previous UID: %d %s", res.Code, res.Body.String())
			}
			current := remove("delete-key")
			if current.ID == old.ID || current.Phase != "Pending" {
				t.Fatalf("new Agent reused historical deletion: %#v", current)
			}
			stored, err := h.loadAgentDeletionOperation(ctx, current.ID)
			if err != nil || stored.AgentUID != "agent-current-uid" {
				t.Fatalf("stored operation = %#v, err = %v", stored, err)
			}
			res, observed := request(http.MethodGet, currentPath, "")
			if res.Code != http.StatusOK || observed.ID != current.ID || observed.Phase != "Pending" {
				t.Fatalf("current deletion response = %d %s", res.Code, res.Body.String())
			}
			stored.Phase = "PartialFailed"
			if err := h.saveAgentDeletionOperation(ctx, stored, false); err != nil {
				t.Fatal(err)
			}
			res, retried := request(http.MethodPost, currentPath+":retry?expected_retry_generation=0", "")
			if res.Code != http.StatusAccepted || retried.ID != current.ID || retried.RetryGeneration != 1 || retried.Phase != "Pending" {
				t.Fatalf("retry by Agent ID response = %d %s", res.Code, res.Body.String())
			}
			for _, key := range []string{"delete-key", "new-key"} {
				if replay := remove(key); replay.ID != current.ID {
					t.Fatalf("same Agent received a duplicate delete operation: %#v", replay)
				}
			}
			for _, method := range []string{http.MethodGet, http.MethodPost} {
				path := "/v1/agents/ag-admin/deletions/" + old.ID
				if method == http.MethodPost {
					path += ":retry"
				}
				res, _ = request(method, path, "")
				if res.Code < 400 {
					t.Fatalf("removed operation-ID endpoint still accepted: %d %s", res.Code, res.Body.String())
				}
			}
			if err := c.Get(ctx, types.NamespacedName{Name: "rt-admin"}, &platformv1alpha1.AgentRuntime{}); err != nil {
				t.Fatalf("Agent Runtime should still exist until its current delete is processed: %v", err)
			}
			agent := &platformv1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: "ag-admin"}}
			if err := c.Delete(ctx, agent); err != nil {
				t.Fatal(err)
			}
			if latest := remove("delete-key"); latest.ID != current.ID {
				t.Fatalf("delete after Agent disappeared returned an older operation: %#v", latest)
			}
		})
	}
}

func TestAgentDeletionProcessorDoesNotTouchReplacementAgent(t *testing.T) {
	h, c, store := newLifecycleTestHandler(t)
	ctx := context.Background()
	operation := &AgentDeletionOperation{
		ID: "op-obsolete", AgentID: "ag-admin", AgentUID: "replaced-uid", Phase: "DeletingRuntimes",
	}
	if err := h.saveAgentDeletionOperation(ctx, operation, true); err != nil {
		t.Fatal(err)
	}
	processor := &AgentDeletionProcessor{Client: c, APIReader: c, Store: store}
	if err := processor.Process(ctx); err != nil {
		t.Fatal(err)
	}
	stored, err := h.loadAgentDeletionOperation(ctx, operation.ID)
	if err != nil || stored.Phase != "PartialFailed" || stored.FailedResources["agent"] == "" {
		t.Fatalf("stale deletion result = %#v, err = %v", stored, err)
	}
	if store.offlineAgent != "" {
		t.Fatalf("stale deletion took the replacement Agent offline: %s", store.offlineAgent)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: "rt-admin"}, &platformv1alpha1.AgentRuntime{}); err != nil {
		t.Fatalf("stale deletion removed the replacement Runtime: %v", err)
	}
}

func TestAgentDeletionRetryGenerationRejectsReplayAfterFailure(t *testing.T) {
	h, c, _ := newLifecycleTestHandler(t)
	ctx := context.Background()
	op := &AgentDeletionOperation{ID: "op-replay", AgentID: "ag-admin", Phase: "PartialFailed"}
	agent := &platformv1alpha1.Agent{}
	if err := c.Get(ctx, types.NamespacedName{Name: op.AgentID}, agent); err != nil {
		t.Fatal(err)
	}
	agent.Annotations = map[string]string{agentLifecycleOperationID: op.ID, agentLifecycleOperationType: "delete"}
	if err := c.Update(ctx, agent); err != nil {
		t.Fatal(err)
	}
	if err := h.saveAgentDeletionOperation(ctx, op, true); err != nil {
		t.Fatal(err)
	}
	retry := func(generation string) AgentDeletionOperation {
		t.Helper()
		response := httptest.NewRecorder()
		h.serveCurrentAgentDeletion(response, httptest.NewRequest(http.MethodPost, "/?expected_retry_generation="+generation, nil), op.AgentID, true)
		var result AgentDeletionOperation
		if response.Code != http.StatusAccepted || json.Unmarshal(response.Body.Bytes(), &result) != nil {
			t.Fatalf("retry failed: %d %s", response.Code, response.Body.String())
		}
		return result
	}
	first := retry("0")
	if first.RetryGeneration != 1 || first.Phase != "Pending" {
		t.Fatalf("first retry not accepted: %+v", first)
	}
	stored, err := h.loadAgentDeletionOperation(context.Background(), first.ID)
	if err != nil {
		t.Fatal(err)
	}
	stored.Phase = "PartialFailed"
	if err := h.saveAgentDeletionOperation(context.Background(), stored, false); err != nil {
		t.Fatal(err)
	}
	if replay := retry("0"); replay.RetryGeneration != 1 || replay.Phase != "PartialFailed" {
		t.Fatalf("a replay started another cleanup: %+v", replay)
	}
	if second := retry("1"); second.RetryGeneration != 2 || second.Phase != "Pending" {
		t.Fatalf("new explicit retry not accepted: %+v", second)
	}
}

func TestAgentDeletionBarrierAndIndependentTargets(t *testing.T) {
	for _, scenario := range []string{"registry-failure", "worker-missing", "worker-replaced", "worker-no-ip"} {
		t.Run(scenario, func(t *testing.T) {
			h, c, store := newLifecycleTestHandler(t)
			ctx := context.Background()
			if scenario == "registry-failure" {
				store.offlineErr = fmt.Errorf("Redis unavailable")
			}
			target := RuntimeCleanupTarget{AgentID: "ag-admin", RuntimeID: "rt-missing", WorkerPodName: "original", WorkerPodUID: "original-uid", WorkerNamespace: "workers"}
			if scenario == "worker-replaced" || scenario == "worker-no-ip" {
				uid := types.UID("original-uid")
				if scenario == "worker-replaced" {
					uid = "replacement-uid"
				}
				if err := c.Create(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "original", Namespace: "workers", UID: uid}}); err != nil {
					t.Fatal(err)
				}
			}
			op := &AgentDeletionOperation{ID: "delete-independent", AgentID: "ag-admin", AgentUID: "agent-current-uid", Phase: "DeletingRuntimes", RuntimeTargets: []RuntimeCleanupTarget{target}}
			if err := h.saveAgentDeletionOperation(ctx, op, true); err != nil {
				t.Fatal(err)
			}
			p := &AgentDeletionProcessor{Client: c, APIReader: c, Store: store}
			if err := p.Process(ctx); err != nil {
				t.Fatal(err)
			}
			var list corev1.ConfigMapList
			if err := c.List(ctx, &list, client.MatchingLabels{agentDeletionOperationLabel: "true"}); err != nil {
				t.Fatal(err)
			}
			result, err := decodeAgentDeletionOperation(&list.Items[0])
			if err != nil {
				t.Fatal(err)
			}
			obj := &platformv1alpha1.AgentRuntime{}
			runtimeErr := c.Get(ctx, types.NamespacedName{Name: "rt-admin"}, obj)
			if scenario == "registry-failure" {
				if runtimeErr != nil || !obj.DeletionTimestamp.IsZero() || result.FailedResources["registry"] == "" {
					t.Fatalf("cleanup before offline confirmation: %+v err=%v", result, runtimeErr)
				}
			} else {
				if runtimeErr == nil && obj.DeletionTimestamp.IsZero() {
					t.Fatal("missing target blocked reachable Runtime")
				}
				if scenario == "worker-no-ip" {
					if result.Phase != "DeletingRuntimes" || result.PendingResources[target.RuntimeID] == "" {
						t.Fatalf("temporary uncertainty incorrectly failed: %+v", result)
					}
				} else if result.Phase != "PartialFailed" || result.FailedResources["runtime/"+target.RuntimeID] == "" {
					t.Fatalf("identity loss not reported: %+v", result)
				}
			}
			if err := c.Get(ctx, types.NamespacedName{Name: "ag-admin"}, &platformv1alpha1.Agent{}); err != nil {
				t.Fatal("Agent evidence removed", err)
			}
		})
	}
}
