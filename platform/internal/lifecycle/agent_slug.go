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
	"net/http"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/identity"
)

func (h *Handler) serveAgentBySlug(response http.ResponseWriter, request *http.Request, slug string) {
	if request.Method != http.MethodGet {
		response.Header().Set("Allow", http.MethodGet)
		writeError(response, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	if err := identity.ValidateAgentSlug(slug); err != nil {
		writeError(response, http.StatusBadRequest, "invalid_agent_slug")
		return
	}
	var agents platformv1alpha1.AgentList
	if err := h.Client.List(request.Context(), &agents); err != nil {
		h.writeLifecycleError(response, err)
		return
	}
	for i := range agents.Items {
		agent := &agents.Items[i]
		if agent.Spec.AgentSlug != slug {
			continue
		}
		name := agent.Spec.DisplayName
		if name == "" {
			name = agent.Name
		}
		writeJSON(response, http.StatusOK, map[string]string{
			"agent_id": agent.Name, "agent_slug": slug, "agent_name": name,
		})
		return
	}
	writeError(response, http.StatusNotFound, "agent_slug_not_found")
}
