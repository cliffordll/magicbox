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

// Package lifecycle exposes the authenticated Platform-owned manual lifecycle surface.
package lifecycle

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/registry"
)

const (
	operationActorAnnotation          = "platform.mbox.local/operation-actor"
	operationIDAnnotation             = "platform.mbox.local/operation-id"
	operationPreviousStateAnnotation  = "platform.mbox.local/operation-previous-state"
	operationTargetStateAnnotation    = "platform.mbox.local/operation-target-state"
	operationResultAnnotation         = "platform.mbox.local/operation-result"
	operationRequestedAtAnnotation    = "platform.mbox.local/operation-requested-at"
	operationCompletedAtAnnotation    = "platform.mbox.local/operation-completed-at"
	operationIdempotencyKeyAnnotation = "platform.mbox.local/operation-idempotency-key"
)

type stateOperation struct {
	ID            string
	PreviousState string
	TargetState   string
	Result        string
}

// Handler performs authenticated manual lifecycle requests.
type Handler struct {
	WorkloadNamespace  string
	Client             client.Client
	APIReader          client.Reader
	Store              registry.RouteLifecycleStore
	Token              string
	SourceInstance     string
	OperationNamespace string
	Now                func() time.Time
}

// ServeHTTP authenticates and routes one lifecycle request.
func (h *Handler) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	if h.Client == nil || h.Store == nil || h.Token == "" {
		writeError(response, http.StatusServiceUnavailable, "lifecycle_api_unavailable")
		return
	}
	if !h.authorized(request) {
		response.Header().Set("WWW-Authenticate", "Bearer")
		writeError(response, http.StatusUnauthorized, "unauthorized")
		return
	}
	operationID, err := newOperationID()
	if err != nil {
		writeError(response, http.StatusInternalServerError, "operation_id_failed")
		return
	}
	actor := requestActor(request)

	// The /v1/ prefix is used for the new agent lifecycle API surface.
	// /v1/agents 开头的接口
	if strings.HasPrefix(request.URL.Path, "/v1/") {
		path := strings.Trim(strings.TrimPrefix(request.URL.Path, "/v1/"), "/")
		parts := strings.Split(path, "/")
		// /v1/agents/slugs/{agentSlug}
		if len(parts) == 3 && parts[0] == "agents" && parts[1] == "slugs" {
			h.serveAgentBySlug(response, request, parts[2])
			return
		}
		// /v1/agents/{agentID}
		if len(parts) == 2 && parts[0] == "agents" && request.Method == http.MethodGet {
			h.serveAgentStatus(response, request, parts[1])
			return
		}
		// /v1/agents/{agentID}/publish
		if len(parts) == 3 && parts[0] == "agents" && parts[2] == "publish" {
			h.publishAgent(response, request, parts[1], actor)
			return
		}
		// /v1/agents/{agentID}/revisions/{revisionID}/traffic
		if len(parts) == 4 && parts[0] == "agents" && parts[2] == "revisions" && parts[3] == "traffic" {
			h.updateRevisionTraffic(response, request, parts[1], actor)
			return
		}
		// /v1/agents/{agentID}/lifecycle
		if h.serveAgentLifecycleAPI(response, request, operationID, actor) {
			return
		}
		// /v1/runtimes/{runtimeID}/lifecycle
		if h.serveAgentDeletionAPI(response, request, operationID, actor) {
			return
		}
		// /v1/runtimes/{runtimeID}/deletion
		h.serveRuntimeDeletionAPI(response, request, operationID, actor)
		return
	}

	// The /internal/ prefix is used for the legacy lifecycle API surface.
	// /internal 开头的接口
	path := strings.Trim(strings.TrimPrefix(request.URL.Path, "/internal/"), "/")
	if path == "statistics" && request.Method == http.MethodGet {
		h.serveStatistics(response, request)
		return
	}
	parts := strings.Split(path, "/")
	if len(parts) < 2 {
		writeError(response, http.StatusNotFound, "not_found")
		return
	}
	switch parts[0] {
	case "routes":
		h.serveRoute(response, request, parts[1:], operationID, actor)
	case "runtimes":
		h.serveRuntime(response, request, parts[1:], operationID, actor)
	case "agents":
		h.serveAgent(response, request, parts[1:], operationID, actor)
	default:
		writeError(response, http.StatusNotFound, "not_found")
	}
}

func (h *Handler) serveStatistics(response http.ResponseWriter, request *http.Request) {
	query := request.URL.Query()
	routeID := query.Get("route_id")
	runtimeID := query.Get("runtime_id")
	workerPoolID := query.Get("worker_pool_id")
	selected := 0
	for _, value := range []string{routeID, runtimeID, workerPoolID} {
		if value != "" {
			selected++
		}
	}
	if selected != 1 {
		writeError(response, http.StatusBadRequest, "one_statistics_target_required")
		return
	}
	envelope := map[string]any{
		"schema_version":  "v1",
		"collected_at":    h.now().UTC().Format(time.RFC3339Nano),
		"source_instance": h.sourceInstance(),
		"run_id":          query.Get("run_id"),
	}
	switch {
	case routeID != "":
		record, err := h.Store.GetRoute(request.Context(), routeID)
		if err != nil {
			h.writeLifecycleError(response, err)
			return
		}
		envelope["kind"] = "RouteLifecycle"
		envelope["resource_version"] = fmt.Sprintf("%d", record.BindingEpoch)
		envelope["record"] = record
	case runtimeID != "":
		record := &platformv1alpha1.AgentRuntime{}
		if err := h.Client.Get(request.Context(), types.NamespacedName{Name: runtimeID}, record); err != nil {
			h.writeLifecycleError(response, err)
			return
		}
		envelope["kind"] = "AgentRuntime"
		envelope["resource_version"] = record.ResourceVersion
		envelope["record"] = record
	case workerPoolID != "":
		record := &platformv1alpha1.WorkerPool{}
		if err := h.Client.Get(request.Context(), types.NamespacedName{Name: workerPoolID}, record); err != nil {
			h.writeLifecycleError(response, err)
			return
		}
		envelope["kind"] = "WorkerPoolCapacity"
		envelope["resource_version"] = record.ResourceVersion
		envelope["record"] = record.Status
	}
	writeJSON(response, http.StatusOK, envelope)
}

func (h *Handler) serveRoute(
	response http.ResponseWriter,
	request *http.Request,
	parts []string,
	operationID, actor string,
) {
	if len(parts) == 0 || parts[0] == "" {
		writeError(response, http.StatusNotFound, "not_found")
		return
	}
	routeID := parts[0]
	var (
		targetState string
		err         error
	)
	switch {
	case request.Method == http.MethodPost && len(parts) == 2 && parts[1] == "dormant":
		_, err = h.Store.RequestRouteDormant(request.Context(), routeID, "", h.now())
		targetState = string(registry.RouteStateDormant)
	case request.Method == http.MethodPost && len(parts) == 2 && parts[1] == "wake":
		_, err = h.Store.RequestRouteWake(request.Context(), routeID, "", h.now())
		targetState = string(registry.RouteStateActive)
	case request.Method == http.MethodDelete && len(parts) == 1:
		_, err = h.Store.ReleaseRoute(request.Context(), routeID, actor, h.now())
		targetState = string(registry.RouteStateReleased)
	default:
		writeError(response, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	if err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	logf.FromContext(request.Context()).Info("Accepted manual Route lifecycle operation",
		"operationID", operationID, "route", routeID, "targetState", targetState, "actor", actor)
	writeAccepted(response, operationID, routeID, targetState)
}

func (h *Handler) serveRuntime(
	response http.ResponseWriter,
	request *http.Request,
	parts []string,
	operationID, actor string,
) {
	if len(parts) == 0 || parts[0] == "" {
		writeError(response, http.StatusNotFound, "not_found")
		return
	}
	runtimeID := parts[0]
	object := &platformv1alpha1.AgentRuntime{}
	if err := h.Client.Get(request.Context(), types.NamespacedName{Name: runtimeID}, object); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	var (
		operation stateOperation
		err       error
	)
	switch {
	case request.Method == http.MethodPost && len(parts) == 2 && parts[1] == "start":
		operation, err = h.patchRuntime(request.Context(), object,
			platformv1alpha1.RuntimeStateRunning, operationID, actor)
		if err != nil {
			h.writeLifecycleError(response, err)
			return
		}
	case request.Method == http.MethodPost && len(parts) == 2 && parts[1] == "stop":
		operation, err = h.patchRuntime(request.Context(), object,
			platformv1alpha1.RuntimeStateStopped, operationID, actor)
		if err != nil {
			h.writeLifecycleError(response, err)
			return
		}
	case request.Method == http.MethodDelete && len(parts) == 1:
		operation = stateOperation{
			ID: operationID, PreviousState: string(object.Spec.DesiredState),
			TargetState: "Deleted", Result: "Accepted",
		}
		revision := &platformv1alpha1.AgentRevision{}
		if err := h.Client.Get(request.Context(), types.NamespacedName{Name: object.Spec.RevisionRef}, revision); err != nil {
			h.writeLifecycleError(response, err)
			return
		}
		if revision.Spec.AgentRef != object.Spec.AgentRef {
			writeError(response, http.StatusConflict, "runtime_revision_agent_mismatch")
			return
		}
		if err := h.annotateRuntime(request.Context(), object, operationID, actor); err != nil {
			h.writeLifecycleError(response, err)
			return
		}
		baseRevision := revision.DeepCopy()
		found := false
		for index := range revision.Spec.RuntimeActions {
			if revision.Spec.RuntimeActions[index].RuntimeRef == runtimeID {
				revision.Spec.RuntimeActions[index].Action = platformv1alpha1.AgentRevisionRuntimeActionDelete
				found = true
				break
			}
		}
		if !found {
			revision.Spec.RuntimeActions = append(revision.Spec.RuntimeActions,
				platformv1alpha1.AgentRevisionRuntimeTarget{RuntimeRef: runtimeID, Action: platformv1alpha1.AgentRevisionRuntimeActionDelete})
		}
		if err := h.Client.Patch(request.Context(), revision,
			client.MergeFromWithOptions(baseRevision, client.MergeFromWithOptimisticLock{})); err != nil {
			h.writeLifecycleError(response, err)
			return
		}
	default:
		writeError(response, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	logf.FromContext(request.Context()).Info("Accepted manual AgentRuntime lifecycle operation",
		"operationID", operation.ID, "runtime", runtimeID,
		"previousState", operation.PreviousState, "targetState", operation.TargetState,
		"result", operation.Result, "actor", actor)
	writeStateAccepted(response, runtimeID, operation)
}

func (h *Handler) serveAgent(
	response http.ResponseWriter,
	request *http.Request,
	parts []string,
	operationID, actor string,
) {
	if len(parts) == 2 && parts[0] != "" && request.Method == http.MethodPost &&
		(parts[1] == "online" || parts[1] == "offline") {
		agentID := parts[0]
		object := &platformv1alpha1.Agent{}
		if err := h.Client.Get(request.Context(), types.NamespacedName{Name: agentID}, object); err != nil {
			h.writeLifecycleError(response, err)
			return
		}
		target := platformv1alpha1.ServingStateOffline
		if parts[1] == "online" {
			target = platformv1alpha1.ServingStateOnline
		}
		operation, err := h.patchAgentServingState(
			request.Context(), object, target, operationID, actor,
		)
		if err != nil {
			h.writeLifecycleError(response, err)
			return
		}
		logf.FromContext(request.Context()).Info("Accepted manual Agent serving operation",
			"operationID", operation.ID, "agent", agentID,
			"previousState", operation.PreviousState, "targetState", operation.TargetState,
			"result", operation.Result, "actor", actor)
		writeStateAccepted(response, agentID, operation)
		return
	}
	writeError(response, http.StatusNotFound, "not_found")
}

func (h *Handler) patchAgentServingState(
	ctx context.Context,
	object *platformv1alpha1.Agent,
	state platformv1alpha1.ServingState,
	operationID, actor string,
) (stateOperation, error) {
	latest := &platformv1alpha1.Agent{}
	if err := h.Client.Get(ctx, types.NamespacedName{Name: object.Name}, latest); err != nil {
		return stateOperation{}, err
	}
	base := latest.DeepCopy()
	operation := stateOperation{
		ID: operationID, PreviousState: string(latest.Spec.ServingState),
		TargetState: string(state), Result: "Accepted",
	}
	if latest.Spec.ServingState == state {
		operation.Result = "NoChange"
	}
	latest.Spec.ServingState = state
	setStateOperationAnnotations(latest, operation, actor, h.now())
	if err := h.Client.Patch(ctx, latest,
		client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return stateOperation{}, err
	}
	return operation, nil
}
func (h *Handler) patchRuntime(
	ctx context.Context,
	object *platformv1alpha1.AgentRuntime,
	state platformv1alpha1.RuntimeState,
	operationID, actor string,
) (stateOperation, error) {
	latest := &platformv1alpha1.AgentRuntime{}
	if err := h.Client.Get(ctx, types.NamespacedName{Name: object.Name}, latest); err != nil {
		return stateOperation{}, err
	}
	if err := h.persistRuntimeStateIntent(ctx, latest, state); err != nil {
		return stateOperation{}, err
	}
	base := latest.DeepCopy()
	operation := stateOperation{
		ID: operationID, PreviousState: string(latest.Spec.DesiredState),
		TargetState: string(state), Result: "Accepted",
	}
	if latest.Spec.DesiredState == state {
		operation.Result = "NoChange"
	}
	latest.Spec.DesiredState = state
	setStateOperationAnnotations(latest, operation, actor, h.now())
	if err := h.Client.Patch(ctx, latest,
		client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return stateOperation{}, err
	}
	return operation, nil
}

func (h *Handler) annotateRuntime(
	ctx context.Context,
	object *platformv1alpha1.AgentRuntime,
	operationID, actor string,
) error {
	latest := &platformv1alpha1.AgentRuntime{}
	if err := h.Client.Get(ctx, types.NamespacedName{Name: object.Name}, latest); err != nil {
		return err
	}
	base := latest.DeepCopy()
	setOperationAnnotations(latest, operationID, actor)
	if err := h.Client.Patch(ctx, latest, client.MergeFrom(base)); err != nil {
		return err
	}
	*object = *latest
	return nil
}

func setOperationAnnotations(object *platformv1alpha1.AgentRuntime, operationID, actor string) {
	if object.Annotations == nil {
		object.Annotations = map[string]string{}
	}
	object.Annotations[operationIDAnnotation] = operationID
	object.Annotations[operationActorAnnotation] = actor
}

func setStateOperationAnnotations(
	object client.Object,
	operation stateOperation,
	actor string,
	requestedAt time.Time,
) {
	annotations := object.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[operationIDAnnotation] = operation.ID
	annotations[operationActorAnnotation] = actor
	annotations[operationPreviousStateAnnotation] = operation.PreviousState
	annotations[operationTargetStateAnnotation] = operation.TargetState
	annotations[operationResultAnnotation] = operation.Result
	annotations[operationRequestedAtAnnotation] = requestedAt.UTC().Format(time.RFC3339Nano)
	delete(annotations, operationCompletedAtAnnotation)
	delete(annotations, operationIdempotencyKeyAnnotation)
	object.SetAnnotations(annotations)
}

func (h *Handler) authorized(request *http.Request) bool {
	provided := strings.TrimPrefix(request.Header.Get("Authorization"), "Bearer ")
	if provided == request.Header.Get("Authorization") || provided == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(provided), []byte(h.Token)) == 1
}

func (h *Handler) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

func (h *Handler) sourceInstance() string {
	if h.SourceInstance != "" {
		return h.SourceInstance
	}
	return "mboxplatform"
}

func (h *Handler) writeLifecycleError(response http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, registry.ErrRouteReleased):
		writeError(response, http.StatusGone, "route_released")
	case errors.Is(err, registry.ErrRouteDormant):
		writeError(response, http.StatusConflict, "route_dormant")
	case errors.Is(err, registry.ErrRouteIdentityConflict):
		writeError(response, http.StatusConflict, "route_identity_conflict")
	case errors.Is(err, registry.ErrRouteProvisioning):
		writeError(response, http.StatusConflict, "route_provisioning")
	case apierrors.IsConflict(err):
		writeError(response, http.StatusConflict, "concurrent_operation")
	case apierrors.IsNotFound(err):
		writeError(response, http.StatusNotFound, "runtime_not_found")
	default:
		writeError(response, http.StatusInternalServerError, "operation_failed")
	}
}

func requestActor(request *http.Request) string {
	actor := strings.TrimSpace(request.Header.Get("X-Mbox-Actor"))
	if actor == "" {
		return "authenticated-admin"
	}
	if len(actor) > 128 {
		actor = actor[:128]
	}
	return strings.Map(func(value rune) rune {
		if value < 0x20 || value == 0x7f {
			return -1
		}
		return value
	}, actor)
}

func newOperationID() (string, error) {
	entropy := make([]byte, 12)
	if _, err := rand.Read(entropy); err != nil {
		return "", fmt.Errorf("read operation ID entropy: %w", err)
	}
	return "op-" + hex.EncodeToString(entropy), nil
}

func writeAccepted(response http.ResponseWriter, operationID, targetID, targetState string) {
	writeJSON(response, http.StatusAccepted, map[string]string{
		"operation_id": operationID,
		"target_id":    targetID,
		"target_state": targetState,
		"phase":        "Accepted",
	})
}

func writeStateAccepted(response http.ResponseWriter, targetID string, operation stateOperation) {
	writeJSON(response, http.StatusAccepted, map[string]string{
		"operation_id":   operation.ID,
		"target_id":      targetID,
		"previous_state": operation.PreviousState,
		"target_state":   operation.TargetState,
		"result":         operation.Result,
		"phase":          "Accepted",
	})
}

func writeError(response http.ResponseWriter, status int, code string) {
	writeJSON(response, status, map[string]string{"error": code})
}

func writeJSON(response http.ResponseWriter, status int, payload any) {
	response.Header().Set("Content-Type", "application/json")
	response.WriteHeader(status)
	_ = json.NewEncoder(response).Encode(payload)
}

// Server runs the lifecycle handler as a controller-runtime Runnable.
type Server struct {
	Address string
	Handler *Handler
}

// NeedLeaderElection allows every replica to serve idempotent authenticated requests.
func (s *Server) NeedLeaderElection() bool { return false }

// Start serves until manager shutdown.
func (s *Server) Start(ctx context.Context) error {
	if s.Address == "" || s.Address == "0" || s.Handler == nil {
		return nil
	}
	server := &http.Server{
		Addr:              s.Address,
		Handler:           s.Handler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownContext)
	}()
	logf.FromContext(ctx).Info("Starting authenticated lifecycle API", "address", s.Address)
	err := server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
