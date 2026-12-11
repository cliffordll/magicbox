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

// Package manager implements the stable MagicBox Manager M0 control-plane contract.
package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/cliffordll/magicbox/platform/internal/identity"
)

const maxResponseBytes = 16 << 20

var runtimeSpecPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// RuntimeClient is the Manager API surface used by the Platform controller.
// Upstream resolution is intentionally absent because it belongs to Worker Nginx.
type RuntimeClient interface {
	Health(context.Context) error
	Capacity(context.Context) (CapacityStatus, error)
	CreateRuntime(context.Context, string, CreateRuntimeRequest) (RuntimeStatus, error)
	GetRuntime(context.Context, string, string) (RuntimeStatus, error)
	StartRuntime(context.Context, string, string) (RuntimeStatus, error)
	StopRuntime(context.Context, string, string) (RuntimeStatus, error)
	ResetRuntime(context.Context, string, string) (RuntimeStatus, error)
	DeleteRuntime(context.Context, string, string) error
	RuntimeLogs(context.Context, string, string, LogsOptions) (RuntimeLogs, error)
}

// RuntimeInventoryClient exposes the Manager inventory used for orphan reconciliation.
type RuntimeInventoryClient interface {
	ListRuntimes(context.Context) ([]RuntimeStatus, error)
}

func (c *Client) ListRuntimes(ctx context.Context) ([]RuntimeStatus, error) {
	var response struct {
		Items []RuntimeStatus `json:"items"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/internal/runtimes", nil, &response); err != nil {
		return nil, err
	}
	for _, item := range response.Items {
		if err := validateRuntimeIdentity(item.AgentID, item.RuntimeID); err != nil {
			return nil, err
		}
	}
	return response.Items, nil
}

// Client calls one MagicBox Manager instance.
type Client struct {
	baseURL    *url.URL
	httpClient *http.Client
}

// NewClient creates a Manager client. Transport timeouts are owned by httpClient.
func NewClient(rawBaseURL string, httpClient *http.Client) (*Client, error) {
	baseURL, err := url.Parse(rawBaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse Manager base URL: %w", err)
	}
	if (baseURL.Scheme != "http" && baseURL.Scheme != "https") || baseURL.Host == "" {
		return nil, fmt.Errorf("manager base URL must use http or https and include a host")
	}
	if baseURL.RawQuery != "" || baseURL.Fragment != "" {
		return nil, fmt.Errorf("manager base URL must not include query or fragment components")
	}
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	return &Client{baseURL: baseURL, httpClient: httpClient}, nil
}

// Health checks the stable Manager liveness endpoint.
func (c *Client) Health(ctx context.Context) error {
	var response struct {
		Status string `json:"status"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/internal/healthz", nil, &response); err != nil {
		return err
	}
	if response.Status != "ok" {
		return fmt.Errorf("manager health status is %q", response.Status)
	}
	return nil
}

// Capacity returns the Manager's current scheduling capacity.
func (c *Client) Capacity(ctx context.Context) (CapacityStatus, error) {
	var response CapacityStatus
	err := c.doJSON(ctx, http.MethodGet, "/internal/capacity", nil, &response)
	return response, err
}

// CreateRuntime starts or idempotently returns a Runtime using Platform-owned IDs.
func (c *Client) CreateRuntime(ctx context.Context, agentID string, request CreateRuntimeRequest) (RuntimeStatus, error) {
	if err := validateRuntimeIdentity(agentID, request.RuntimeID); err != nil {
		return RuntimeStatus{}, err
	}
	if !runtimeSpecPattern.MatchString(request.RuntimeSpec) {
		return RuntimeStatus{}, fmt.Errorf("runtime_spec must match the MagicBox Manager identifier format")
	}
	if len(request.Parameters) > 64 {
		return RuntimeStatus{}, fmt.Errorf("parameters must contain at most 64 entries")
	}
	var response RuntimeStatus
	if err := c.doJSON(ctx, http.MethodPost, runtimeCollectionPath(agentID), request, &response); err != nil {
		return RuntimeStatus{}, err
	}
	if err := validateRuntimeResponse(response, agentID, request.RuntimeID); err != nil {
		return RuntimeStatus{}, err
	}
	if response.RuntimeSpec != request.RuntimeSpec {
		return RuntimeStatus{}, fmt.Errorf("manager returned runtime_spec %q for requested runtime_spec %q", response.RuntimeSpec, request.RuntimeSpec)
	}
	return response, nil
}

// GetRuntime returns the Manager's local fact for a Runtime.
func (c *Client) GetRuntime(ctx context.Context, agentID, runtimeID string) (RuntimeStatus, error) {
	if err := validateRuntimeIdentity(agentID, runtimeID); err != nil {
		return RuntimeStatus{}, err
	}
	var response RuntimeStatus
	if err := c.doJSON(ctx, http.MethodGet, runtimePath(agentID, runtimeID), nil, &response); err != nil {
		return RuntimeStatus{}, err
	}
	return response, validateRuntimeResponse(response, agentID, runtimeID)
}

// StartRuntime starts the retained Manager record for the same Platform Runtime identity.
func (c *Client) StartRuntime(ctx context.Context, agentID, runtimeID string) (RuntimeStatus, error) {
	if err := validateRuntimeIdentity(agentID, runtimeID); err != nil {
		return RuntimeStatus{}, err
	}
	var response RuntimeStatus
	if err := c.doJSON(ctx, http.MethodPost, runtimePath(agentID, runtimeID)+"/start", nil, &response); err != nil {
		return RuntimeStatus{}, err
	}
	return response, validateRuntimeResponse(response, agentID, runtimeID)
}

// StopRuntime stops the local Runtime process without changing Platform identity.
func (c *Client) StopRuntime(ctx context.Context, agentID, runtimeID string) (RuntimeStatus, error) {
	if err := validateRuntimeIdentity(agentID, runtimeID); err != nil {
		return RuntimeStatus{}, err
	}
	var response RuntimeStatus
	if err := c.doJSON(ctx, http.MethodPost, runtimePath(agentID, runtimeID)+"/stop", nil, &response); err != nil {
		return RuntimeStatus{}, err
	}
	return response, validateRuntimeResponse(response, agentID, runtimeID)
}

// ResetRuntime clears reusable Runtime-local state without deleting its identity.
func (c *Client) ResetRuntime(ctx context.Context, agentID, runtimeID string) (RuntimeStatus, error) {
	if err := validateRuntimeIdentity(agentID, runtimeID); err != nil {
		return RuntimeStatus{}, err
	}
	var response RuntimeStatus
	if err := c.doJSON(ctx, http.MethodPost, runtimePath(agentID, runtimeID)+"/reset", nil, &response); err != nil {
		return RuntimeStatus{}, err
	}
	return response, validateRuntimeResponse(response, agentID, runtimeID)
}

// DeleteRuntime removes a retained Runtime record after explicit Platform deletion.
func (c *Client) DeleteRuntime(ctx context.Context, agentID, runtimeID string) error {
	if err := validateRuntimeIdentity(agentID, runtimeID); err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodDelete, runtimePath(agentID, runtimeID), nil, nil)
}

// RuntimeLogs returns bounded Runtime stdout and stderr from Manager.
func (c *Client) RuntimeLogs(ctx context.Context, agentID, runtimeID string, options LogsOptions) (RuntimeLogs, error) {
	if err := validateRuntimeIdentity(agentID, runtimeID); err != nil {
		return RuntimeLogs{}, err
	}
	if err := options.validate(); err != nil {
		return RuntimeLogs{}, err
	}
	query := url.Values{}
	query.Set("tail", fmt.Sprintf("%d", options.Tail))
	query.Set("stream", string(options.Stream))
	var response RuntimeLogs
	if err := c.doJSON(ctx, http.MethodGet, runtimePath(agentID, runtimeID)+"/logs?"+query.Encode(), nil, &response); err != nil {
		return RuntimeLogs{}, err
	}
	if response.AgentID != agentID || response.RuntimeID != runtimeID {
		return RuntimeLogs{}, fmt.Errorf("manager logs identity %q/%q does not match requested identity %q/%q", response.AgentID, response.RuntimeID, agentID, runtimeID)
	}
	return response, nil
}

func (c *Client) doJSON(ctx context.Context, method, endpoint string, input, output any) error {
	var body io.Reader
	if input != nil {
		encoded, err := json.Marshal(input)
		if err != nil {
			return fmt.Errorf("encode Manager request: %w", err)
		}
		body = bytes.NewReader(encoded)
	}
	target := *c.baseURL
	queryIndex := strings.IndexByte(endpoint, '?')
	if queryIndex >= 0 {
		target.RawQuery = endpoint[queryIndex+1:]
		endpoint = endpoint[:queryIndex]
	}
	target.Path = strings.TrimRight(c.baseURL.Path, "/") + endpoint
	request, err := http.NewRequestWithContext(ctx, method, target.String(), body)
	if err != nil {
		return fmt.Errorf("create Manager request: %w", err)
	}
	request.Header.Set("Accept", "application/json")
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := c.httpClient.Do(request)
	if err != nil {
		return fmt.Errorf("call Manager: %w", err)
	}
	defer func() {
		_ = response.Body.Close()
	}()
	payload, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("read Manager response: %w", err)
	}
	if len(payload) > maxResponseBytes {
		return fmt.Errorf("manager response exceeds %d bytes", maxResponseBytes)
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return newAPIError(response.StatusCode, payload)
	}
	if output == nil || len(payload) == 0 {
		return nil
	}
	if err := json.Unmarshal(payload, output); err != nil {
		return fmt.Errorf("decode Manager response: %w", err)
	}
	return nil
}

func validateRuntimeIdentity(agentID, runtimeID string) error {
	if err := identity.Validate(identity.Agent, agentID); err != nil {
		return err
	}
	return identity.Validate(identity.AgentRuntime, runtimeID)
}

func validateRuntimeResponse(response RuntimeStatus, agentID, runtimeID string) error {
	if response.AgentID != agentID || response.RuntimeID != runtimeID {
		return fmt.Errorf("manager runtime identity %q/%q does not match requested identity %q/%q", response.AgentID, response.RuntimeID, agentID, runtimeID)
	}
	return nil
}

func runtimeCollectionPath(agentID string) string {
	return "/internal/agents/" + agentID + "/runtimes"
}

func runtimePath(agentID, runtimeID string) string {
	return runtimeCollectionPath(agentID) + "/" + runtimeID
}

// APIError is a non-2xx response from MagicBox Manager.
type APIError struct {
	StatusCode int
	Detail     string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("manager returned HTTP %d: %s", e.StatusCode, e.Detail)
}

// IsStatus reports whether err is a Manager response with the given HTTP status.
func IsStatus(err error, statusCode int) bool {
	var apiError *APIError
	return errors.As(err, &apiError) && apiError.StatusCode == statusCode
}

func newAPIError(statusCode int, payload []byte) error {
	detail := strings.TrimSpace(string(payload))
	var response struct {
		Detail json.RawMessage `json:"detail"`
	}
	if json.Unmarshal(payload, &response) == nil && len(response.Detail) > 0 {
		var message string
		if json.Unmarshal(response.Detail, &message) == nil {
			detail = message
		} else {
			detail = string(response.Detail)
		}
	}
	if detail == "" {
		detail = http.StatusText(statusCode)
	}
	return &APIError{StatusCode: statusCode, Detail: detail}
}

// ManagerPhase is the Manager's scheduling state.
type ManagerPhase string

const (
	ManagerReady        ManagerPhase = "ready"
	ManagerDraining     ManagerPhase = "draining"
	ManagerShuttingDown ManagerPhase = "shutting_down"
)

// RuntimePhase is the Manager's observed process state.
type RuntimePhase string

const (
	RuntimeStarting    RuntimePhase = "starting"
	RuntimeRestarting  RuntimePhase = "restarting"
	RuntimeRunning     RuntimePhase = "running"
	RuntimePaused      RuntimePhase = "paused"
	RuntimeStopping    RuntimePhase = "stopping"
	RuntimeStopped     RuntimePhase = "stopped"
	RuntimeFailed      RuntimePhase = "failed"
	RuntimeInterrupted RuntimePhase = "interrupted"
)

// CreateRuntimeRequest is the existing MagicBox Manager start payload.
type CreateRuntimeRequest struct {
	RuntimeID   string            `json:"runtime_id"`
	RuntimeSpec string            `json:"runtime_spec"`
	Generation  int64             `json:"generation,omitempty"`
	Parameters  map[string]string `json:"parameters,omitempty"`
}

// CapacityStatus mirrors MagicBox Manager CapacityStatus.
type CapacityStatus struct {
	ManagerState          ManagerPhase `json:"manager_state"`
	ActiveRuntimes        int          `json:"active_runtimes"`
	ActiveRuntimeLimit    int          `json:"active_runtime_limit"`
	AvailableRuntimeSlots int          `json:"available_runtime_slots"`
	StartsInProgress      int          `json:"starts_in_progress"`
	StartsPending         int          `json:"starts_pending"`
	ConcurrentStartLimit  int          `json:"concurrent_start_limit"`
	PerAgentRuntimeLimit  int          `json:"per_agent_runtime_limit"`
	Draining              bool         `json:"draining"`
	ShuttingDown          bool         `json:"shutting_down"`
}

// ComponentStatus is one process component reported by Manager.
type ComponentStatus struct {
	PID          *int         `json:"pid"`
	Port         *int         `json:"port"`
	State        RuntimePhase `json:"state"`
	RestartCount int          `json:"restart_count"`
}

// RuntimeStatus mirrors the stable Manager RuntimeStatus payload.
type RuntimeStatus struct {
	CleanupInProgress bool                       `json:"cleanup_in_progress"`
	RuntimeID         string                     `json:"runtime_id"`
	Generation        int64                      `json:"generation"`
	AgentID           string                     `json:"agent_id"`
	RuntimeSpec       string                     `json:"runtime_spec"`
	Version           string                     `json:"version"`
	State             RuntimePhase               `json:"state"`
	Components        map[string]ComponentStatus `json:"components"`
	CurrentStreams    int                        `json:"current_streams"`
	StartedAt         *time.Time                 `json:"started_at"`
	LastError         *string                    `json:"last_error"`
	Capabilities      map[string]bool            `json:"capabilities"`
}

// LogStream selects Runtime log streams.
type LogStream string

const (
	LogsAll    LogStream = "all"
	LogsStdout LogStream = "stdout"
	LogsStderr LogStream = "stderr"
)

// LogsOptions bounds a Runtime logs query.
type LogsOptions struct {
	Tail   int
	Stream LogStream
}

func (o LogsOptions) validate() error {
	if o.Tail < 1 || o.Tail > 10_000 {
		return fmt.Errorf("log tail must be between 1 and 10000")
	}
	if o.Stream != LogsAll && o.Stream != LogsStdout && o.Stream != LogsStderr {
		return fmt.Errorf("log stream must be all, stdout, or stderr")
	}
	return nil
}

// RuntimeLogs mirrors MagicBox Manager RuntimeLogsResponse.
type RuntimeLogs struct {
	AgentID   string       `json:"agent_id"`
	RuntimeID string       `json:"runtime_id"`
	State     RuntimePhase `json:"state"`
	Stdout    string       `json:"stdout"`
	Stderr    string       `json:"stderr"`
}
