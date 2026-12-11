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

package dispatcher

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cliffordll/magicbox/platform/internal/registry"
)

const (
	testAgentID    = "ag-chat"
	testRevisionID = "rev-chat-v1"
	testRuntimeID  = "rt-abcdefghijklmnopqrstuvwx12"
	testStreamPath = "/agents/ag-chat/api/stream"
)

func TestHandlerCreatesRouteAndStreamsTransparently(t *testing.T) {
	var receivedPath, receivedAuthorization, receivedCookie, receivedRoute, receivedRequestID, receivedRuntimeID, receivedEpoch, receivedBody string
	upstream := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		receivedPath = request.URL.RequestURI()
		receivedAuthorization = request.Header.Get("Authorization")
		receivedCookie = request.Header.Get("Cookie")
		receivedRoute = request.Header.Get(RouteHeader)
		receivedRequestID = request.Header.Get(RequestIDHeader)
		receivedRuntimeID = request.Header.Get(RuntimeIDHeader)
		receivedEpoch = request.Header.Get(BindingEpochHeader)
		body, _ := io.ReadAll(request.Body)
		receivedBody = string(body)
		response.Header().Set("Content-Type", "text/event-stream")
		response.Header().Set(RuntimeIDHeader, "rt-spoofed-by-upstream")
		response.WriteHeader(http.StatusAccepted)
		_, _ = response.Write([]byte("data: one\n\n"))
		response.(http.Flusher).Flush()
		_, _ = response.Write([]byte("data: two\n\n"))
	}))
	defer upstream.Close()

	store := &fakeRouteStore{endpoint: upstream.URL, agentAliases: map[string]string{"customer-service": testAgentID}}
	handler := newTestHandler(t, store)
	request := httptest.NewRequest(http.MethodPost, "/agents/customer-service/api/apps/chat-messages?mode=fast", strings.NewReader("opaque body"))
	request.Header.Set("Authorization", "Bearer user-token")
	request.Header.Set("Cookie", "session=secret")
	request.Header.Set(RequestIDHeader, "request-original")
	request.Header.Set(RuntimeIDHeader, "rt-spoofed-by-client")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	result := response.Result()
	defer func() {
		if err := result.Body.Close(); err != nil {
			t.Errorf("close response body: %v", err)
		}
	}()
	body, _ := io.ReadAll(result.Body)
	if result.StatusCode != http.StatusAccepted || string(body) != "data: one\n\ndata: two\n\n" {
		t.Fatalf("response = %d %q", result.StatusCode, body)
	}
	if result.Header.Get(RouteHeader) == "" || result.Header.Get(RouteHeader) != receivedRoute {
		t.Fatalf("route headers = response %q, upstream %q", result.Header.Get(RouteHeader), receivedRoute)
	}
	if receivedRequestID != "request-original" || result.Header.Get(RequestIDHeader) != receivedRequestID ||
		receivedEpoch != "1" || result.Header.Get(BindingEpochHeader) != receivedEpoch {
		t.Fatalf("failover headers = request %q/%q response %q/%q", receivedRequestID, receivedEpoch,
			result.Header.Get(RequestIDHeader), result.Header.Get(BindingEpochHeader))
	}
	if receivedRuntimeID != "" || result.Header.Get(RuntimeIDHeader) != testRuntimeID {
		t.Fatalf("Runtime headers = upstream %q response %q", receivedRuntimeID, result.Header.Get(RuntimeIDHeader))
	}
	decoded, err := base64.RawURLEncoding.DecodeString(receivedRoute)
	if err != nil || len(decoded) != routeEntropyBytes {
		t.Fatalf("generated route ID %q is not 128-bit Base64URL", receivedRoute)
	}
	if receivedPath != "/agents/ag-chat/runtimes/rt-abcdefghijklmnopqrstuvwx12/api/apps/chat-messages?mode=fast" {
		t.Fatalf("upstream path = %q", receivedPath)
	}
	if receivedAuthorization != "Bearer user-token" || receivedCookie != "session=secret" || receivedBody != "opaque body" {
		t.Fatalf("request was not transparent: auth=%q cookie=%q body=%q", receivedAuthorization, receivedCookie, receivedBody)
	}
	if store.bindCalls != 1 || store.resolveCalls != 0 || store.renewCalls == 0 {
		t.Fatalf("route calls = bind %d resolve %d renew %d", store.bindCalls, store.resolveCalls, store.renewCalls)
	}
}

func TestHandlerSharesPoolRuntimeWithoutCreatingRoute(t *testing.T) {
	var receivedPath, receivedRoute string
	upstream := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		receivedPath = request.URL.RequestURI()
		receivedRoute = request.Header.Get(RouteHeader)
		response.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()

	store := &fakeRouteStore{endpoint: upstream.URL, shared: true}
	handler := newTestHandler(t, store)
	request := httptest.NewRequest(http.MethodPost, "/agents/ag-chat/api/apps/chat-messages", nil)
	request.Header.Set(RouteHeader, "stale-exclusive-route")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent {
		t.Fatalf("response = %d %s", response.Code, response.Body.String())
	}
	if receivedPath != "/agents/ag-chat/runtimes/"+testRuntimeID+"/api/apps/chat-messages" {
		t.Fatalf("upstream path = %q", receivedPath)
	}
	if receivedRoute != "" || response.Header().Get(RouteHeader) != "" {
		t.Fatalf("shared request retained Route header: upstream=%q response=%q", receivedRoute, response.Header().Get(RouteHeader))
	}
	if response.Header().Get(RuntimeIDHeader) != testRuntimeID {
		t.Fatalf("Runtime header = %q", response.Header().Get(RuntimeIDHeader))
	}
	if store.bindCalls != 0 || store.resolveCalls != 0 || store.renewCalls != 0 || store.requestCalls != 0 {
		t.Fatalf("shared request used Route lifecycle: %#v", store)
	}
}

func TestHandlerAddressesExistingRuntimeWithoutRouteAllocation(t *testing.T) {
	var receivedPath, receivedPublicBase string
	upstream := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		receivedPath = request.URL.RequestURI()
		receivedPublicBase = request.Header.Get(PublicBaseHeader)
		response.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	store := &fakeRouteStore{endpoint: upstream.URL}
	handler := newTestHandler(t, store)
	request := httptest.NewRequest(
		http.MethodGet,
		"/agents/ag-chat/runtimes/"+testRuntimeID+"/document/example?download=1",
		nil,
	)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent {
		t.Fatalf("response = %d %s", response.Code, response.Body.String())
	}
	if receivedPath != "/agents/ag-chat/runtimes/"+testRuntimeID+"/document/example?download=1" {
		t.Fatalf("upstream path = %q", receivedPath)
	}
	if receivedPublicBase != "/agents/ag-chat/runtimes/"+testRuntimeID {
		t.Fatalf("public base = %q", receivedPublicBase)
	}
	if response.Header().Get(RouteHeader) != "" || store.directCalls != 1 ||
		store.bindCalls != 0 || store.resolveCalls != 0 || store.renewCalls != 0 {
		t.Fatalf(
			"direct calls = %d, route calls = bind %d resolve %d renew %d",
			store.directCalls, store.bindCalls, store.resolveCalls, store.renewCalls,
		)
	}
	if response.Header().Get(RuntimeIDHeader) != testRuntimeID {
		t.Fatalf("Runtime header = %q", response.Header().Get(RuntimeIDHeader))
	}
}

func TestHandlerServesExistingRuntimeUIRoot(t *testing.T) {
	var receivedPath string
	upstream := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		receivedPath = request.URL.Path
		response.Header().Set("Content-Type", "text/html")
		_, _ = response.Write([]byte("runtime ui"))
	}))
	defer upstream.Close()
	store := &fakeRouteStore{endpoint: upstream.URL}
	handler := newTestHandler(t, store)
	request := httptest.NewRequest(
		http.MethodGet, "/agents/ag-chat/runtimes/"+testRuntimeID+"/", nil,
	)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK || receivedPath != "/agents/ag-chat/runtimes/"+testRuntimeID+"/" {
		t.Fatalf("response = %d, upstream path = %q", response.Code, receivedPath)
	}
	if store.directCalls != 1 || store.bindCalls != 0 {
		t.Fatalf("direct calls = %d, bind calls = %d", store.directCalls, store.bindCalls)
	}
}

func TestHandlerServesStableSharedUIStatelessly(t *testing.T) {
	var receivedPaths, receivedBases []string
	upstream := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		receivedPaths = append(receivedPaths, request.URL.Path)
		receivedBases = append(receivedBases, request.Header.Get(PublicBaseHeader))
		response.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	store := &fakeRouteStore{
		endpoint: upstream.URL, shared: true,
		agentAliases: map[string]string{"customer-service": testAgentID},
	}
	handler := newTestHandler(t, store)

	rootRequest := httptest.NewRequest(http.MethodGet, "/agents/customer-service/", nil)
	rootRequest.Header.Set(PublicBaseHeader, "/agents/attacker/runtimes/attacker")
	rootResponse := httptest.NewRecorder()
	handler.ServeHTTP(rootResponse, rootRequest)
	if rootResponse.Code != http.StatusNoContent || len(rootResponse.Result().Cookies()) != 0 {
		t.Fatalf("stable UI response = %d, cookies = %#v", rootResponse.Code, rootResponse.Result().Cookies())
	}

	wantPaths := []string{"/agents/ag-chat/runtimes/" + testRuntimeID + "/"}
	wantBases := []string{"/agents/customer-service"}
	for _, resource := range []string{
		"/assets/app.js",
		"/pdfjs/web/viewer.html",
		"/pdfjs/build/pdf.worker.mjs",
		"/pdfjs/web/wasm/openjpeg.wasm",
	} {
		assetRequest := httptest.NewRequest(http.MethodGet, "/agents/customer-service"+resource, nil)
		assetResponse := httptest.NewRecorder()
		handler.ServeHTTP(assetResponse, assetRequest)
		if assetResponse.Code != http.StatusNoContent || len(assetResponse.Result().Cookies()) != 0 {
			t.Fatalf("stable asset %s response = %d, cookies = %#v", resource, assetResponse.Code, assetResponse.Result().Cookies())
		}
		wantPaths = append(wantPaths, "/agents/ag-chat/runtimes/"+testRuntimeID+resource)
		wantBases = append(wantBases, "/agents/customer-service")
	}
	if strings.Join(receivedPaths, "|") != strings.Join(wantPaths, "|") ||
		strings.Join(receivedBases, "|") != strings.Join(wantBases, "|") {
		t.Fatalf("paths = %#v, public bases = %#v", receivedPaths, receivedBases)
	}
	if store.sharedCalls != len(wantPaths) {
		t.Fatalf("shared calls = %d", store.sharedCalls)
	}
}

func TestHandlerRestoresTrustedPublicPort(t *testing.T) {
	var receivedForwardedPort, receivedPublicPort string
	upstream := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		receivedForwardedPort = request.Header.Get("X-Forwarded-Port")
		receivedPublicPort = request.Header.Get(PublicPortHeader)
		response.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	store := &fakeRouteStore{
		endpoint: upstream.URL, shared: true,
		agentAliases: map[string]string{"customer-service": testAgentID},
	}
	handler := newTestHandler(t, store)

	request := httptest.NewRequest(http.MethodPost, "/basal/session", nil)
	request.Header.Set(AgentSlugHeader, "customer-service")
	request.Header.Set("X-Forwarded-Port", "9080")
	request.Header.Set(PublicPortHeader, "39080")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent {
		t.Fatalf("response = %d", response.Code)
	}
	if receivedForwardedPort != "39080" {
		t.Fatalf("forwarded port = %q", receivedForwardedPort)
	}
	if receivedPublicPort != "" {
		t.Fatalf("trusted public port leaked upstream = %q", receivedPublicPort)
	}
}

func TestHandlerRedirectsStableUIToTrailingSlash(t *testing.T) {
	handler := newTestHandler(t, &fakeRouteStore{})
	request := httptest.NewRequest(http.MethodGet, "/agents/customer-service?theme=dark", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusPermanentRedirect || response.Header().Get("Location") != "/agents/customer-service/?theme=dark" {
		t.Fatalf("redirect = %d %q", response.Code, response.Header().Get("Location"))
	}
}

func TestHandlerDoesNotUseRefererAsAgentSelector(t *testing.T) {
	handler := newTestHandler(t, &fakeRouteStore{})
	request := httptest.NewRequest(http.MethodPost, "/api/apps/chat-messages", nil)
	request.Header.Set("Referer", "http://gateway/agents/customer-service/#/chat")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "agent_selector_required") {
		t.Fatalf("response = %d %q", response.Code, response.Body.String())
	}
}

func TestHandlerMapsRootAPIFromAgentSlugHeader(t *testing.T) {
	var receivedPath, receivedSlug string
	upstream := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		receivedPath = request.URL.Path
		receivedSlug = request.Header.Get(AgentSlugHeader)
		response.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	store := &fakeRouteStore{
		endpoint: upstream.URL, shared: true,
		agentAliases: map[string]string{"customer-service": testAgentID},
	}
	handler := newTestHandler(t, store)
	request := httptest.NewRequest(http.MethodPost, "/api/apps/chat", nil)
	request.Header.Set(AgentSlugHeader, "customer-service")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	want := "/agents/ag-chat/runtimes/" + testRuntimeID + "/api/apps/chat"
	if response.Code != http.StatusNoContent || receivedPath != want || receivedSlug != "customer-service" {
		t.Fatalf("response = %d, path = %q, slug = %q", response.Code, receivedPath, receivedSlug)
	}
}

func TestHandlerRequiresAgentSelectorForRootAPI(t *testing.T) {
	handler := newTestHandler(t, &fakeRouteStore{})
	request := httptest.NewRequest(http.MethodPost, "/basal/session", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "agent_selector_required") {
		t.Fatalf("response = %d %q", response.Code, response.Body.String())
	}
}

func TestHandlerRejectsInvalidAgentSlugHeader(t *testing.T) {
	handler := newTestHandler(t, &fakeRouteStore{})
	request := httptest.NewRequest(http.MethodPost, "/api/apps/chat", nil)
	request.Header.Set(AgentSlugHeader, "../other")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "agent_selector_invalid") {
		t.Fatalf("response = %d %q", response.Code, response.Body.String())
	}
}

func TestHandlerRejectsConflictingPathAndHeaderSelectors(t *testing.T) {
	handler := newTestHandler(t, &fakeRouteStore{agentAliases: map[string]string{
		"customer-service": testAgentID,
		"another-agent":    "ag-other",
	}})
	request := httptest.NewRequest(http.MethodGet, "/agents/customer-service/v1/models", nil)
	request.Header.Set(AgentSlugHeader, "another-agent")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "agent_selector_conflict") {
		t.Fatalf("response = %d %q", response.Code, response.Body.String())
	}
}

func TestHandlerResolvesExistingRoute(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	store := &fakeRouteStore{endpoint: upstream.URL}
	handler := newTestHandler(t, store)
	routeID := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{7}, routeEntropyBytes))
	request := httptest.NewRequest(http.MethodPost, testStreamPath, nil)
	request.Header.Set(RouteHeader, routeID)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent || response.Header().Get(RouteHeader) != routeID {
		t.Fatalf("response = %d route %q", response.Code, response.Header().Get(RouteHeader))
	}
	if store.resolveCalls != 1 || store.bindCalls != 0 {
		t.Fatalf("route calls = bind %d resolve %d", store.bindCalls, store.resolveCalls)
	}
}

func TestHandlerProvisionsRuntimeThenRequiresStableRouteRetry(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	store := &fakeRouteStore{endpoint: upstream.URL, provisionOnBind: true, readyAfterResolve: 2}
	handler := newTestHandler(t, store)
	request := httptest.NewRequest(http.MethodPost, testStreamPath, nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusServiceUnavailable ||
		!strings.Contains(response.Body.String(), "runtime_provisioning") {
		t.Fatalf("response = %d %q", response.Code, response.Body.String())
	}
	routeID := response.Header().Get(RouteHeader)
	if routeID == "" || response.Header().Get("Retry-After") != "2" {
		t.Fatal("response did not contain the provisioned route ID")
	}
	if response.Header().Get(RuntimeIDHeader) != testRuntimeID {
		t.Fatalf("provisioning Runtime header = %q", response.Header().Get(RuntimeIDHeader))
	}
	if store.requestCalls != 1 || store.resolveCalls != 0 {
		t.Fatalf("provisioning calls = request %d resolve %d", store.requestCalls, store.resolveCalls)
	}

	retry := httptest.NewRequest(http.MethodPost, testStreamPath, nil)
	retry.Header.Set(RouteHeader, routeID)
	retryResponse := httptest.NewRecorder()
	handler.ServeHTTP(retryResponse, retry)
	if retryResponse.Code != http.StatusServiceUnavailable ||
		!strings.Contains(retryResponse.Body.String(), "runtime_provisioning") ||
		retryResponse.Header().Get(RouteHeader) != routeID {
		t.Fatalf("retry response = %d route %q", retryResponse.Code, retryResponse.Header().Get(RouteHeader))
	}
	if store.requestCalls != 1 || store.resolveCalls != 1 {
		t.Fatalf("retry calls = request %d resolve %d", store.requestCalls, store.resolveCalls)
	}

	readyRetry := httptest.NewRequest(http.MethodPost, testStreamPath, nil)
	readyRetry.Header.Set(RouteHeader, routeID)
	readyResponse := httptest.NewRecorder()
	handler.ServeHTTP(readyResponse, readyRetry)
	if readyResponse.Code != http.StatusNoContent ||
		readyResponse.Header().Get(RouteHeader) != routeID {
		t.Fatalf("ready response = %d route %q", readyResponse.Code, readyResponse.Header().Get(RouteHeader))
	}
	if store.requestCalls != 1 || store.resolveCalls != 2 {
		t.Fatalf("ready calls = request %d resolve %d", store.requestCalls, store.resolveCalls)
	}
}

func TestHandlerReturnsRetryableProvisioningResponse(t *testing.T) {
	store := &fakeRouteStore{provisionOnBind: true}
	handler := newTestHandler(t, store)
	request := httptest.NewRequest(http.MethodPost, testStreamPath, nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusServiceUnavailable || !strings.Contains(response.Body.String(), "runtime_provisioning") {
		t.Fatalf("response = %d %q", response.Code, response.Body.String())
	}
	if response.Header().Get(RouteHeader) == "" || response.Header().Get("Retry-After") != "2" {
		t.Fatalf("retry headers = route %q retry-after %q", response.Header().Get(RouteHeader), response.Header().Get("Retry-After"))
	}
	if store.requestCalls != 1 {
		t.Fatalf("Runtime requests = %d, want 1", store.requestCalls)
	}
}

func TestHandlerMapsPublicErrors(t *testing.T) {
	routeID := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{1}, routeEntropyBytes))
	tests := []struct {
		name       string
		method     string
		path       string
		routeID    string
		storeError error
		status     int
		code       string
	}{
		{name: "not found", method: http.MethodPost, path: "/internal/healthz", status: http.StatusNotFound, code: "not_found"},
		{name: "agent", method: http.MethodPost, path: "/agents/bad/api/stream", status: http.StatusBadRequest, code: "invalid_agent_id"},
		{name: "internal", method: http.MethodPost, path: "/agents/ag-chat/internal/healthz", status: http.StatusBadRequest, code: "invalid_business_path"},
		{name: "route format", method: http.MethodPost, path: testStreamPath, routeID: "short", status: http.StatusBadRequest, code: "invalid_route_id"},
		{name: "released", method: http.MethodPost, path: testStreamPath, routeID: routeID, storeError: registry.ErrRouteReleased, status: http.StatusGone, code: "route_released"},
		{name: "dormant", method: http.MethodPost, path: testStreamPath, routeID: routeID, storeError: registry.ErrRouteDormant, status: http.StatusServiceUnavailable, code: "route_dormant"},
		{name: "identity", method: http.MethodPost, path: testStreamPath, routeID: routeID, storeError: registry.ErrRouteIdentityConflict, status: http.StatusConflict, code: "route_identity_conflict"},
		{name: "agent offline", method: http.MethodPost, path: testStreamPath, storeError: registry.ErrAgentOffline, status: http.StatusServiceUnavailable, code: "agent_offline"},
		{name: "agent unavailable", method: http.MethodPost, path: testStreamPath, storeError: registry.ErrAgentUnavailable, status: http.StatusServiceUnavailable, code: "agent_unavailable"},
		{name: "runtime provisioning", method: http.MethodPost, path: testStreamPath, storeError: registry.ErrRuntimeUnavailable, status: http.StatusServiceUnavailable, code: "runtime_provisioning"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := &fakeRouteStore{operationError: test.storeError}
			handler := newTestHandler(t, store)
			request := httptest.NewRequest(test.method, test.path, nil)
			request.Header.Set(RouteHeader, test.routeID)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != test.status || !strings.Contains(response.Body.String(), test.code) {
				t.Fatalf("response = %d %q, want %d %q", response.Code, response.Body.String(), test.status, test.code)
			}
			if test.storeError == registry.ErrRouteDormant && (response.Header().Get(RouteHeader) != routeID || response.Header().Get("Retry-After") != "2") {
				t.Fatalf("Dormant headers = route %q retry-after %q", response.Header().Get(RouteHeader), response.Header().Get("Retry-After"))
			}
		})
	}
}

func TestHandlerPropagatesClientCancellation(t *testing.T) {
	upstreamStarted := make(chan struct{})
	upstreamCanceled := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		close(upstreamStarted)
		<-request.Context().Done()
		close(upstreamCanceled)
	}))
	defer upstream.Close()
	store := &fakeRouteStore{endpoint: upstream.URL}
	handler := newTestHandler(t, store)
	ctx, cancel := context.WithCancel(context.Background())
	request := httptest.NewRequest(http.MethodPost, testStreamPath, nil).WithContext(ctx)
	finished := make(chan struct{})
	go func() {
		handler.ServeHTTP(httptest.NewRecorder(), request)
		close(finished)
	}()
	select {
	case <-upstreamStarted:
	case <-time.After(time.Second):
		t.Fatal("upstream request did not start")
	}
	cancel()
	select {
	case <-upstreamCanceled:
	case <-time.After(time.Second):
		t.Fatal("upstream request was not canceled")
	}
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("handler did not return after cancellation")
	}
}

func TestHandlerDoesNotReplayRedirectedPost(t *testing.T) {
	redirectedCalls := 0
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		redirectedCalls++
	}))
	defer redirectTarget.Close()
	upstreamCalls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		upstreamCalls++
		response.Header().Set("Location", redirectTarget.URL)
		response.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer upstream.Close()
	handler := newTestHandler(t, &fakeRouteStore{endpoint: upstream.URL})
	request := httptest.NewRequest(http.MethodPost, testStreamPath, strings.NewReader("do not replay"))
	request.Header.Set(RequestIDHeader, "request-no-replay")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusTemporaryRedirect || upstreamCalls != 1 || redirectedCalls != 0 {
		t.Fatalf("response=%d upstream=%d redirected=%d", response.Code, upstreamCalls, redirectedCalls)
	}
}

func newTestHandler(t *testing.T, store registry.RouteAllocator) *Handler {
	t.Helper()
	handler, err := NewHandler(Options{
		Routes:                store,
		HTTPClient:            http.DefaultClient,
		RoutePolicy:           registry.RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour},
		RenewalInterval:       30 * time.Second,
		Random:                bytes.NewReader(bytes.Repeat([]byte{3}, routeEntropyBytes)),
		Now:                   func() time.Time { return time.Unix(1_800_000_000, 0) },
		NewRuntimeID:          func() (string, error) { return testRuntimeID, nil },
		ProvisionTimeout:      100 * time.Millisecond,
		ProvisionPollInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

type fakeRouteStore struct {
	mu                sync.Mutex
	endpoint          string
	operationError    error
	bindCalls         int
	resolveCalls      int
	renewCalls        int
	requestCalls      int
	directCalls       int
	sharedCalls       int
	provisionOnBind   bool
	shared            bool
	readyAfterResolve int
	activeRequests    int64
	acceptingRequests bool
	agentAliases      map[string]string
}

func (s *fakeRouteStore) ResolveAgentIdentifier(_ context.Context, identifier string) (string, error) {
	if s.agentAliases == nil {
		return identifier, nil
	}
	agentID, found := s.agentAliases[identifier]
	if !found {
		return "", registry.ErrAgentNotFound
	}
	return agentID, nil
}

func (s *fakeRouteStore) BeginRuntimeRequest(_ context.Context, _ string) (registry.RuntimeActivity, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.acceptingRequests && s.activeRequests < 0 {
		return registry.RuntimeActivity{}, registry.ErrRuntimeDraining
	}
	s.activeRequests++
	return registry.RuntimeActivity{Accepting: true, ActiveRequests: s.activeRequests}, nil
}

func (s *fakeRouteStore) EndRuntimeRequest(_ context.Context, _ string) (registry.RuntimeActivity, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeRequests > 0 {
		s.activeRequests--
	}
	return registry.RuntimeActivity{Accepting: true, ActiveRequests: s.activeRequests}, nil
}

func (s *fakeRouteStore) ResolveAgentRuntime(
	_ context.Context, agentID string,
) (registry.RuntimeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sharedCalls++
	if !s.shared {
		return registry.RuntimeRecord{}, registry.ErrRouteRequired
	}
	if s.operationError != nil {
		return registry.RuntimeRecord{}, s.operationError
	}
	return registry.RuntimeRecord{
		AgentID: agentID, RevisionID: testRevisionID, RuntimeID: testRuntimeID,
		State: "Running", WorkerPodUID: "pod-1", Endpoint: s.endpoint,
		AllocationMode: "Pool",
	}, nil
}

func (s *fakeRouteStore) ResolveRuntime(
	_ context.Context, agentID, runtimeID string,
) (registry.RuntimeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.directCalls++
	if s.operationError != nil {
		return registry.RuntimeRecord{}, s.operationError
	}
	return registry.RuntimeRecord{
		AgentID: agentID, RevisionID: testRevisionID, RuntimeID: runtimeID,
		State: "Running", WorkerPodUID: "pod-1", Endpoint: s.endpoint,
	}, nil
}

func (s *fakeRouteStore) BindRoute(_ context.Context, routeID, agentID string, now time.Time, _ registry.RoutePolicy) (registry.RouteBinding, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bindCalls++
	if s.operationError != nil {
		return registry.RouteBinding{}, s.operationError
	}
	if s.provisionOnBind {
		return registry.RouteBinding{}, registry.ErrRuntimeUnavailable
	}
	return s.binding(routeID, agentID, now), nil
}

func (s *fakeRouteStore) ResolveRoute(_ context.Context, routeID, agentID string, now time.Time, _ registry.RoutePolicy) (registry.RouteBinding, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resolveCalls++
	if s.operationError != nil {
		binding := s.binding(routeID, agentID, now)
		switch {
		case errors.Is(s.operationError, registry.ErrRouteDormant):
			binding.State = registry.RouteStateDormant
		case errors.Is(s.operationError, registry.ErrRouteReleased):
			binding.State = registry.RouteStateReleased
		}
		return binding, s.operationError
	}
	if s.provisionOnBind && (s.readyAfterResolve == 0 || s.resolveCalls < s.readyAfterResolve) {
		return s.binding(routeID, agentID, now), registry.ErrRouteProvisioning
	}
	return s.binding(routeID, agentID, now), nil
}

func (s *fakeRouteStore) RequestRouteRuntime(_ context.Context, routeID, agentID, runtimeID string, now time.Time, policy registry.RoutePolicy) (registry.RouteRuntimeRequest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requestCalls++
	return registry.RouteRuntimeRequest{RouteID: routeID, AgentID: agentID, RevisionID: testRevisionID, Version: "1", RuntimeID: runtimeID, CreatedAt: now, ExpiresAt: now.Add(policy.IdleTimeout)}, nil
}

func (s *fakeRouteStore) RenewRoute(_ context.Context, _, _, _ string, _ time.Time, _ registry.RoutePolicy) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renewCalls++
	return nil
}

func (s *fakeRouteStore) binding(routeID, agentID string, now time.Time) registry.RouteBinding {
	return registry.RouteBinding{RouteID: routeID, AgentID: agentID, RevisionID: testRevisionID, Version: "1", RuntimeID: testRuntimeID,
		WorkerPodUID: "pod-1", Endpoint: s.endpoint, State: registry.RouteStateActive, BindingEpoch: 1,
		CreatedAt: now, LastSeenAt: now, ExpiresAt: now.Add(time.Minute), AbsoluteExpiresAt: now.Add(time.Hour)}
}

var _ registry.RouteAllocator = (*fakeRouteStore)(nil)

func TestNewHandlerValidatesConfiguration(t *testing.T) {
	_, err := NewHandler(Options{})
	if err == nil {
		t.Fatal("expected invalid configuration")
	}
	store := &fakeRouteStore{}
	_, err = NewHandler(Options{Routes: store, HTTPClient: http.DefaultClient, RoutePolicy: registry.RoutePolicy{IdleTimeout: time.Minute, MaxLifetime: time.Hour}, RenewalInterval: time.Minute})
	if err == nil {
		t.Fatal("expected invalid renewal interval")
	}
}

func TestNewRouteIDReportsEntropyFailure(t *testing.T) {
	_, err := newRouteID(errorReader{})
	if err == nil {
		t.Fatal("expected entropy error")
	}
}

type errorReader struct{}

func (errorReader) Read([]byte) (int, error) { return 0, errors.New("entropy unavailable") }
