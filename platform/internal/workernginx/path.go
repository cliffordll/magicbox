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

// Package workernginx defines the Platform-to-Worker Nginx data-plane path contract.
package workernginx

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/cliffordll/magicbox/platform/internal/identity"
)

// RuntimeAPIPath returns an externally routable Runtime business path.
func RuntimeAPIPath(agentID, runtimeID, runtimePath string) (string, error) {
	if err := identity.Validate(identity.Agent, agentID); err != nil {
		return "", err
	}
	if err := identity.Validate(identity.AgentRuntime, runtimeID); err != nil {
		return "", err
	}
	if err := ValidateRuntimePath(runtimePath); err != nil {
		return "", err
	}
	return "/agents/" + agentID + "/runtimes/" + runtimeID + runtimePath, nil
}

// RuntimeAPIURL resolves a Runtime API path below one Worker Nginx endpoint.
func RuntimeAPIURL(rawBaseURL, agentID, runtimeID, runtimePath string) (*url.URL, error) {
	baseURL, err := url.Parse(rawBaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse Worker Nginx base URL: %w", err)
	}
	if (baseURL.Scheme != "http" && baseURL.Scheme != "https") || baseURL.Host == "" {
		return nil, fmt.Errorf("worker Nginx base URL must use http or https and include a host")
	}
	if baseURL.RawQuery != "" || baseURL.Fragment != "" {
		return nil, fmt.Errorf("worker Nginx base URL must not include query or fragment components")
	}
	apiPath, err := RuntimeAPIPath(agentID, runtimeID, runtimePath)
	if err != nil {
		return nil, err
	}
	resolved := *baseURL
	runtimeAPIBase, err := RuntimeAPIPath(agentID, runtimeID, "/api")
	if err != nil {
		return nil, err
	}
	if strings.TrimRight(baseURL.Path, "/") == runtimeAPIBase {
		// Registry endpoints already identify one Runtime's /api root.
		// Dispatcher may safely resolve a child such as /api/stream without
		// duplicating the Agent/Runtime path.
		resolved.Path = apiPath
	} else {
		resolved.Path = strings.TrimRight(baseURL.Path, "/") + apiPath
	}
	return &resolved, nil
}

// ValidateRuntimePath rejects management paths, traversal, query, and fragment injection.
func ValidateRuntimePath(runtimePath string) error {
	if runtimePath == "" || runtimePath[0] != '/' {
		return fmt.Errorf("runtime business path must start with / and contain a resource")
	}
	if runtimePath != "/" && strings.Trim(runtimePath, "/") == "" {
		return fmt.Errorf("runtime business path must contain a resource")
	}
	if strings.ContainsAny(runtimePath, "\\?#") {
		return fmt.Errorf("runtime path must not contain backslashes, query, or fragment components")
	}
	decoded, err := url.PathUnescape(runtimePath)
	if err != nil {
		return fmt.Errorf("decode Runtime path: %w", err)
	}
	for segment := range strings.SplitSeq(decoded, "/") {
		if segment == "." || segment == ".." {
			return fmt.Errorf("runtime path must not contain traversal segments")
		}
	}
	if decoded == "/internal" || strings.HasPrefix(decoded, "/internal/") {
		return fmt.Errorf("runtime internal paths are not externally routable")
	}
	return nil
}
