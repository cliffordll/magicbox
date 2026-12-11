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

// Package dispatcher implements the public streaming data plane.
package dispatcher

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/cliffordll/magicbox/platform/internal/identity"
	"github.com/cliffordll/magicbox/platform/internal/registry"
	"github.com/cliffordll/magicbox/platform/internal/workernginx"
)

// RouteHeader carries the opaque sticky route identity through Gateway and Dispatcher.
const RouteHeader = "X-Mbox-Route-ID"

// RequestIDHeader carries the caller's idempotency identity without Dispatcher replay.
const RequestIDHeader = "X-Mbox-Request-ID"

// RuntimeIDHeader identifies the Runtime selected for the current request.
const RuntimeIDHeader = "X-Mbox-Runtime-ID"

// BindingEpochHeader fences writes from superseded Runtime bindings.
const BindingEpochHeader = "X-Mbox-Binding-Epoch"

// AgentSlugHeader selects the public Agent for root-path Agent UI requests.
const AgentSlugHeader = "X-Agent-Slug"

// PublicBaseHeader tells Worker Nginx which stable Agent prefix to emit in UI assets.
const PublicBaseHeader = "X-Mbox-Public-Base"

// PublicPortHeader carries the trusted external port across proxies that rewrite
// the standard X-Forwarded-Port header to their internal listener port.
const PublicPortHeader = "X-Mbox-Public-Port"

const routeEntropyBytes = 16

// Options configures the streaming Handler.
type Options struct {
	Routes          registry.RouteAllocator
	HTTPClient      *http.Client
	RoutePolicy     registry.RoutePolicy
	RenewalInterval time.Duration
	Random          io.Reader
	Now             func() time.Time
	NewRuntimeID    func() (string, error)
	NewRequestID    func() (string, error)
	// Deprecated: provisioning responses return immediately so clients can retry with the Route ID.
	ProvisionTimeout time.Duration
	// Deprecated: Dispatcher no longer polls Runtime readiness inside a business request.
	ProvisionPollInterval time.Duration
}

// Handler resolves sticky routes and transparently streams requests to Worker Nginx.
type Handler struct {
	routes          registry.RouteAllocator
	httpClient      *http.Client
	routePolicy     registry.RoutePolicy
	renewalInterval time.Duration
	random          io.Reader
	now             func() time.Time
	newRuntimeID    func() (string, error)
	newRequestID    func() (string, error)
}

// NewHandler validates options and creates a Dispatcher handler.
func NewHandler(options Options) (*Handler, error) {
	if options.Routes == nil {
		return nil, fmt.Errorf("route store is required")
	}
	if options.HTTPClient == nil {
		return nil, fmt.Errorf("HTTP client is required")
	}
	if options.RoutePolicy.IdleTimeout <= 0 || options.RoutePolicy.MaxLifetime <= 0 || options.RoutePolicy.IdleTimeout > options.RoutePolicy.MaxLifetime {
		return nil, fmt.Errorf("route idle timeout and maximum lifetime must be positive and idle timeout must not exceed maximum lifetime")
	}
	if options.RenewalInterval <= 0 || options.RenewalInterval >= options.RoutePolicy.IdleTimeout {
		return nil, fmt.Errorf("renewal interval must be positive and shorter than route idle timeout")
	}
	if options.Random == nil {
		options.Random = rand.Reader
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	if options.NewRuntimeID == nil {
		options.NewRuntimeID = identity.NewRuntimeID
	}
	if options.NewRequestID == nil {
		options.NewRequestID = func() (string, error) { return newRouteID(rand.Reader) }
	}
	httpClient := *options.HTTPClient
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Handler{
		routes:          options.Routes,
		httpClient:      &httpClient,
		routePolicy:     options.RoutePolicy,
		renewalInterval: options.RenewalInterval,
		random:          options.Random,
		now:             options.Now,
		newRuntimeID:    options.NewRuntimeID,
		newRequestID:    options.NewRequestID,
	}, nil
}

// ServeHTTP serves dynamic Agent business paths and explicitly addressed Runtime paths.
func (h *Handler) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	if redirectPath, ok := stableUIRedirectPath(request.URL.Path); ok {
		if request.URL.RawQuery != "" {
			redirectPath += "?" + request.URL.RawQuery
		}
		http.Redirect(response, request, redirectPath, http.StatusPermanentRedirect)
		return
	}
	targetRequest, pathSelected := parseBusinessPath(request.URL.Path)
	headerSlug := strings.TrimSpace(request.Header.Get(AgentSlugHeader))
	if headerSlug != "" {
		if err := identity.ValidateAgentSlug(headerSlug); err != nil {
			writeError(response, http.StatusBadRequest, "agent_selector_invalid")
			return
		}
	}
	ok := pathSelected
	if !ok && headerSlug != "" && isRootAgentRequestPath(request.URL.Path) {
		targetRequest = businessRequest{agentID: headerSlug, runtimePath: request.URL.Path}
		ok = true
	}
	if !ok {
		if isRootAgentRequestPath(request.URL.Path) {
			writeError(response, http.StatusBadRequest, "agent_selector_required")
			return
		}
		writeError(response, http.StatusNotFound, "not_found")
		return
	}
	publicAgentIdentifier := targetRequest.agentID
	agentID, err := h.routes.ResolveAgentIdentifier(request.Context(), targetRequest.agentID)
	if err != nil {
		if errors.Is(err, registry.ErrAgentNotFound) {
			writeError(response, http.StatusNotFound, "agent_not_found")
		} else {
			writeError(response, http.StatusServiceUnavailable, "agent_lookup_failed")
		}
		return
	}
	if pathSelected && headerSlug != "" {
		headerAgentID, headerErr := h.routes.ResolveAgentIdentifier(request.Context(), headerSlug)
		if headerErr != nil {
			if errors.Is(headerErr, registry.ErrAgentNotFound) {
				writeError(response, http.StatusNotFound, "agent_not_found")
			} else {
				writeError(response, http.StatusServiceUnavailable, "agent_lookup_failed")
			}
			return
		}
		if headerAgentID != agentID {
			writeError(response, http.StatusBadRequest, "agent_selector_conflict")
			return
		}
		publicAgentIdentifier = headerSlug
	}
	targetRequest.agentID = agentID
	if err := identity.Validate(identity.Agent, targetRequest.agentID); err != nil {
		writeError(response, http.StatusBadRequest, "invalid_agent_id")
		return
	}
	if targetRequest.runtimeID != "" {
		if err := identity.Validate(identity.AgentRuntime, targetRequest.runtimeID); err != nil {
			writeError(response, http.StatusBadRequest, "invalid_runtime_id")
			return
		}
		if request.Header.Get(RouteHeader) != "" {
			writeError(response, http.StatusBadRequest, "direct_runtime_route_conflict")
			return
		}
	}
	if err := workernginx.ValidateRuntimePath(targetRequest.runtimePath); err != nil {
		writeError(response, http.StatusBadRequest, "invalid_business_path")
		return
	}
	requestID := request.Header.Get(RequestIDHeader)
	if requestID == "" {
		var err error
		requestID, err = h.newRequestID()
		if err != nil {
			writeError(response, http.StatusInternalServerError, "request_id_unavailable")
			return
		}
	}
	response.Header().Set(RequestIDHeader, requestID)

	var binding *registry.RouteBinding
	endpoint, runtimeID := "", targetRequest.runtimeID
	if targetRequest.runtimeID == "" {
		sharedRuntime, sharedErr := h.routes.ResolveAgentRuntime(request.Context(), targetRequest.agentID)
		if sharedErr == nil {
			endpoint, runtimeID = sharedRuntime.Endpoint, sharedRuntime.RuntimeID
		} else if errors.Is(sharedErr, registry.ErrRouteRequired) {
			resolved, err := h.resolveBinding(
				request.Context(), request.Header.Get(RouteHeader), targetRequest.agentID,
			)
			if err != nil {
				if resolved.RuntimeID != "" {
					response.Header().Set(RuntimeIDHeader, resolved.RuntimeID)
				}
				if resolved.RouteID != "" {
					response.Header().Set(RouteHeader, resolved.RouteID)
				}
				if resolved.BindingEpoch > 0 {
					response.Header().Set(
						BindingEpochHeader, strconv.FormatInt(resolved.BindingEpoch, 10),
					)
				}
				h.writeRouteError(response, err)
				return
			}
			binding = &resolved
			endpoint, runtimeID = resolved.Endpoint, resolved.RuntimeID
		} else {
			h.writeRuntimeError(response, sharedErr)
			return
		}
	} else {
		resolved, err := h.routes.ResolveRuntime(
			request.Context(), targetRequest.agentID, targetRequest.runtimeID,
		)
		if err != nil {
			h.writeRuntimeError(response, err)
			return
		}
		endpoint = resolved.Endpoint
	}
	response.Header().Set(RuntimeIDHeader, runtimeID)
	if _, err := h.routes.BeginRuntimeRequest(request.Context(), runtimeID); err != nil {
		h.writeRuntimeError(response, err)
		return
	}
	defer func() {
		if _, err := h.routes.EndRuntimeRequest(context.Background(), runtimeID); err != nil {
			slog.Error("Could not release Runtime request", "runtime", runtimeID, "error", err)
		}
	}()
	target, err := workernginx.RuntimeAPIURL(
		endpoint, targetRequest.agentID, runtimeID, targetRequest.runtimePath,
	)
	if err != nil {
		writeError(response, http.StatusBadGateway, "invalid_runtime_endpoint")
		return
	}
	target.RawQuery = request.URL.RawQuery

	upstreamContext, cancelUpstream := context.WithCancel(request.Context())
	defer cancelUpstream()
	outbound := request.Clone(upstreamContext)
	outbound.URL = target
	outbound.RequestURI = ""
	outbound.Host = target.Host
	outbound.GetBody = nil
	outbound.Header = cloneHeaders(request.Header)
	if publicPort := strings.TrimSpace(outbound.Header.Get(PublicPortHeader)); publicPort != "" {
		outbound.Header.Set("X-Forwarded-Port", publicPort)
	}
	outbound.Header.Del(PublicPortHeader)
	outbound.Header.Del(RuntimeIDHeader)
	outbound.Header.Set(AgentSlugHeader, publicAgentIdentifier)
	outbound.Header.Del(PublicBaseHeader)
	publicBase := "/agents/" + url.PathEscape(publicAgentIdentifier)
	if targetRequest.runtimeID != "" {
		publicBase += "/runtimes/" + url.PathEscape(targetRequest.runtimeID)
	}
	outbound.Header.Set(PublicBaseHeader, publicBase)
	if binding != nil {
		outbound.Header.Set(RouteHeader, binding.RouteID)
		outbound.Header.Set(
			BindingEpochHeader, strconv.FormatInt(binding.BindingEpoch, 10),
		)
	} else {
		outbound.Header.Del(RouteHeader)
		outbound.Header.Del(BindingEpochHeader)
	}
	outbound.Header.Set(RequestIDHeader, requestID)
	removeHopByHopHeaders(outbound.Header)

	upstream, err := h.httpClient.Do(outbound)
	if err != nil {
		writeError(response, http.StatusBadGateway, "upstream_unavailable")
		return
	}
	defer func() { _ = upstream.Body.Close() }()

	if binding != nil {
		if err := h.routes.RenewRoute(
			request.Context(), binding.RouteID, binding.AgentID, binding.RevisionID,
			h.now(), h.routePolicy,
		); err != nil {
			h.writeRouteError(response, err)
			return
		}
		stopRenewal := h.startRenewal(upstreamContext, cancelUpstream, *binding)
		defer stopRenewal()
	}

	copyHeaders(response.Header(), upstream.Header)
	removeHopByHopHeaders(response.Header())
	if binding != nil {
		response.Header().Set(RouteHeader, binding.RouteID)
		response.Header().Set(
			BindingEpochHeader, strconv.FormatInt(binding.BindingEpoch, 10),
		)
	} else {
		response.Header().Del(RouteHeader)
		response.Header().Del(BindingEpochHeader)
	}
	response.Header().Set(RequestIDHeader, requestID)
	response.Header().Set(RuntimeIDHeader, runtimeID)
	response.WriteHeader(upstream.StatusCode)
	streamBody(response, upstream.Body)
}

func (h *Handler) resolveBinding(ctx context.Context, routeID, agentID string) (registry.RouteBinding, error) {
	now := h.now()
	if routeID != "" {
		if err := validateRouteID(routeID); err != nil {
			return registry.RouteBinding{}, err
		}
		binding, err := h.routes.ResolveRoute(ctx, routeID, agentID, now, h.routePolicy)
		return binding, err
	}
	generated, err := newRouteID(h.random)
	if err != nil {
		return registry.RouteBinding{}, fmt.Errorf("generate route ID: %w", err)
	}
	binding, err := h.routes.BindRoute(ctx, generated, agentID, now, h.routePolicy)
	if !errors.Is(err, registry.ErrRuntimeUnavailable) {
		return binding, err
	}
	runtimeID, err := h.newRuntimeID()
	if err != nil {
		return registry.RouteBinding{}, fmt.Errorf("generate Runtime ID: %w", err)
	}
	request, err := h.routes.RequestRouteRuntime(ctx, generated, agentID, runtimeID, now, h.routePolicy)
	if err != nil {
		return registry.RouteBinding{}, err
	}
	slog.Info("Requested route AgentRuntime", "route", request.RouteID, "agent", request.AgentID, "revision", request.RevisionID, "runtime", request.RuntimeID)
	return registry.RouteBinding{
		RouteID: request.RouteID, AgentID: request.AgentID,
		RevisionID: request.RevisionID, Version: request.Version,
		RuntimeID: request.RuntimeID,
	}, registry.ErrRouteProvisioning
}

func (h *Handler) startRenewal(ctx context.Context, cancel context.CancelFunc, binding registry.RouteBinding) func() {
	stop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(h.renewalInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case <-ticker.C:
				if err := h.routes.RenewRoute(ctx, binding.RouteID, binding.AgentID, binding.RevisionID, h.now(), h.routePolicy); err != nil {
					cancel()
					return
				}
			}
		}
	}()
	return func() { close(stop) }
}

type businessRequest struct {
	agentID, runtimeID, runtimePath string
}

func stableUIRedirectPath(path string) (string, bool) {
	const prefix = "/agents/"
	if !strings.HasPrefix(path, prefix) {
		return "", false
	}
	identifier := strings.TrimPrefix(path, prefix)
	if identifier == "" || strings.Contains(identifier, "/") {
		return "", false
	}
	return prefix + identifier + "/", true
}

func parseBusinessPath(path string) (businessRequest, bool) {
	const prefix = "/agents/"
	if !strings.HasPrefix(path, prefix) {
		return businessRequest{}, false
	}
	remainder := strings.TrimPrefix(path, prefix)
	agentID, suffix, found := strings.Cut(remainder, "/")
	if !found || agentID == "" {
		return businessRequest{}, false
	}
	if suffix == "" {
		return businessRequest{agentID: agentID, runtimePath: "/"}, true
	}
	if suffix == "runtimes" || strings.HasPrefix(suffix, "runtimes/") {
		parts := strings.SplitN(suffix, "/", 3)
		if len(parts) < 2 || parts[1] == "" {
			return businessRequest{}, false
		}
		runtimePath := "/"
		if len(parts) == 3 && parts[2] != "" {
			runtimePath += parts[2]
		}
		return businessRequest{
			agentID: agentID, runtimeID: parts[1], runtimePath: runtimePath,
		}, true
	}
	return businessRequest{agentID: agentID, runtimePath: "/" + suffix}, true
}

func isLegacyRuntimePath(path string) bool {
	for _, prefix := range []string{"/api", "/apps", "/v1", "/chat", "/message", "/document", "/wechaty", "/dingtalk"} {
		if path == prefix || strings.HasPrefix(path, prefix+"/") {
			return true
		}
	}
	return false
}

func isRootAgentRequestPath(path string) bool {
	if path == "/basal/session" {
		return true
	}
	return isLegacyRuntimePath(path)
}

func newRouteID(source io.Reader) (string, error) {
	entropy := make([]byte, routeEntropyBytes)
	if _, err := io.ReadFull(source, entropy); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(entropy), nil
}

func validateRouteID(routeID string) error {
	decoded, err := base64.RawURLEncoding.DecodeString(routeID)
	if err != nil || len(decoded) != routeEntropyBytes {
		return fmt.Errorf("route ID must contain 128 bits encoded with Base64URL")
	}
	return nil
}

func streamBody(response http.ResponseWriter, body io.Reader) {
	buffer := make([]byte, 32*1024)
	flusher, canFlush := response.(http.Flusher)
	for {
		read, readErr := body.Read(buffer)
		if read > 0 {
			if _, writeErr := response.Write(buffer[:read]); writeErr != nil {
				return
			}
			if canFlush {
				flusher.Flush()
			}
		}
		if readErr != nil {
			return
		}
	}
}

func cloneHeaders(source http.Header) http.Header {
	result := make(http.Header, len(source))
	copyHeaders(result, source)
	return result
}

func copyHeaders(destination, source http.Header) {
	for name, values := range source {
		destination[name] = append([]string(nil), values...)
	}
}

func removeHopByHopHeaders(headers http.Header) {
	for _, value := range headers.Values("Connection") {
		for token := range strings.SplitSeq(value, ",") {
			headers.Del(strings.TrimSpace(token))
		}
	}
	for _, name := range []string{"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"} {
		headers.Del(name)
	}
}

func (h *Handler) writeRouteError(response http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, registry.ErrRouteReleased):
		writeError(response, http.StatusGone, "route_released")
	case errors.Is(err, registry.ErrRouteDormant):
		response.Header().Set("Retry-After", "2")
		writeError(response, http.StatusServiceUnavailable, "route_dormant")
	case errors.Is(err, registry.ErrRouteIdentityConflict):
		writeError(response, http.StatusConflict, "route_identity_conflict")
	case errors.Is(err, registry.ErrAgentOffline):
		writeError(response, http.StatusServiceUnavailable, "agent_offline")
	case errors.Is(err, registry.ErrAgentUnavailable):
		writeError(response, http.StatusServiceUnavailable, "agent_unavailable")
	case errors.Is(err, registry.ErrRuntimeUnavailable):
		response.Header().Set("Retry-After", "2")
		writeError(response, http.StatusServiceUnavailable, "runtime_unavailable")
	case errors.Is(err, registry.ErrRouteProvisioning):
		response.Header().Set("Retry-After", "2")
		writeError(response, http.StatusServiceUnavailable, "runtime_provisioning")
	case strings.Contains(err.Error(), "route ID must contain"):
		writeError(response, http.StatusBadRequest, "invalid_route_id")
	default:
		writeError(response, http.StatusInternalServerError, "internal_error")
	}
}

func (h *Handler) writeRuntimeError(response http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, registry.ErrIdentityConflict):
		writeError(response, http.StatusConflict, "runtime_identity_conflict")
	case errors.Is(err, registry.ErrAgentOffline):
		writeError(response, http.StatusServiceUnavailable, "agent_offline")
	case errors.Is(err, registry.ErrAgentUnavailable):
		writeError(response, http.StatusServiceUnavailable, "agent_unavailable")
	case errors.Is(err, registry.ErrRuntimeUnavailable):
		writeError(response, http.StatusServiceUnavailable, "runtime_unavailable")
	case errors.Is(err, registry.ErrRuntimeDraining):
		response.Header().Set("Retry-After", "1")
		writeError(response, http.StatusServiceUnavailable, "runtime_draining")
	default:
		writeError(response, http.StatusInternalServerError, "internal_error")
	}
}

func writeError(response http.ResponseWriter, status int, code string) {
	response.Header().Set("Content-Type", "application/json")
	response.WriteHeader(status)
	_ = json.NewEncoder(response).Encode(map[string]string{"error": code})
}
