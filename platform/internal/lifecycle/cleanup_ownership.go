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
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/client"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
)

// claimRuntimeCleanup serializes cleanup rounds on the Runtime itself. A second
// operation observes the original result; only explicit retry may take over a
// confirmed failure. The optimistic patch makes concurrent retries one round.
func claimRuntimeCleanup(ctx context.Context, c client.Client, obj *platformv1alpha1.AgentRuntime, round string, explicitRetry bool) error {
	const key = "platform.mbox.local/cleanup-round"
	prior := obj.Annotations[key]
	if prior == round {
		return nil
	}
	owner := strings.SplitN(round, "/", 2)[0]
	seen := map[string]string{}
	if raw := obj.Annotations["platform.mbox.local/cleanup-requests"]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &seen); err != nil {
			return err
		}
	}
	if seen == nil {
		seen = map[string]string{}
	}
	if seen[owner] == round {
		return nil
	}
	sameOwner := prior != "" && strings.SplitN(prior, "/", 2)[0] == owner
	failed := obj.Annotations["platform.mbox.local/cleanup-last-error"] != ""
	pending := obj.Annotations["platform.mbox.local/cleanup-result-pending"] != ""
	canClaim := prior == "" || (failed && !pending && (sameOwner || explicitRetry))
	base := obj.DeepCopy()
	if obj.Annotations == nil {
		obj.Annotations = map[string]string{}
	}
	seen[owner] = round
	encoded, err := json.Marshal(seen)
	if err != nil {
		return err
	}
	obj.Annotations["platform.mbox.local/cleanup-requests"] = string(encoded)
	if canClaim {
		obj.Annotations[key] = round
	}
	if canClaim && failed && !pending && (sameOwner || explicitRetry) {
		delete(obj.Annotations, "platform.mbox.local/cleanup-last-error")
		delete(obj.Annotations, "platform.mbox.local/cleanup-started-at")
		delete(obj.Annotations, "platform.mbox.local/cleanup-step")
	}
	return c.Patch(ctx, obj, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}
