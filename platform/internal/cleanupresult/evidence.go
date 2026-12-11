package cleanupresult

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	OfflineOwnerLabel   = "platform.mbox.local/offline-cleanup-owner"
	ConfirmedAnnotation = "platform.mbox.local/cleanup-confirmed"
	RuntimeFinalizer    = "platform.mbox.local/agentruntime-cleanup"
)

// Evidence lives in operation ConfigMaps, not on the Runtime being removed.
// Separate data keys preserve it when processors update operation.json.
type Target struct {
	AgentID      string `json:"agent_id"`
	RuntimeID    string `json:"runtime_id"`
	WorkerPodUID string `json:"worker_pod_uid"`
}

func key(t Target) string {
	raw, _ := json.Marshal(t)
	sum := sha256.Sum256(raw)
	return "cleaned-" + hex.EncodeToString(sum[:])
}
func tasks(ctx context.Context, reader client.Reader, agentID string) ([]corev1.ConfigMap, error) {
	var result []corev1.ConfigMap
	for _, labels := range []client.MatchingLabels{
		{"platform.mbox.local/agent-deletion-operation": "true", "platform.mbox.local/agent-deletion-agent": agentID},
		{"platform.mbox.local/runtime-deletion-operation": "true", "platform.mbox.local/deletion-agent": agentID},
		{"platform.mbox.local/agent-lifecycle-operation": "true", "platform.mbox.local/agent-lifecycle-agent": agentID},
	} {
		var list corev1.ConfigMapList
		if err := reader.List(ctx, &list, labels); err != nil {
			return nil, err
		}
		result = append(result, list.Items...)
	}
	return result, nil
}
func Record(ctx context.Context, c client.Client, reader client.Reader, target Target, offlineOwner ...string) error {
	list, err := tasks(ctx, reader, target.AgentID)
	if err != nil {
		return err
	}
	for i := range list {
		cm := &list[i]
		var operation struct {
			ID      string   `json:"operation_id"`
			Targets []Target `json:"runtime_targets"`
			Phase   string   `json:"phase"`
		}
		if err := json.Unmarshal([]byte(cm.Data["operation.json"]), &operation); err != nil {
			return err
		}
		owned := len(offlineOwner) > 0 && offlineOwner[0] != "" && operation.ID == offlineOwner[0]
		if !owned && (operation.Phase == "Complete" || operation.Phase == "Superseded") {
			continue
		}
		matched := false
		for _, t := range operation.Targets {
			if t == target {
				matched = true
				break
			}
		}
		if !matched || cm.Data[key(target)] == "confirmed" {
			continue
		}
		base := cm.DeepCopy()
		cm.Data[key(target)] = "confirmed"
		if err := c.Patch(ctx, cm, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
	}
	return nil
}
func Confirmed(ctx context.Context, reader client.Reader, operationID string, target Target) (bool, error) {
	list, err := tasks(ctx, reader, target.AgentID)
	if err != nil {
		return false, err
	}
	for _, cm := range list {
		if cm.Data[key(target)] == "confirmed" {
			var operation struct {
				ID string `json:"operation_id"`
			}
			if err := json.Unmarshal([]byte(cm.Data["operation.json"]), &operation); err != nil {
				return false, err
			}
			if operation.ID == operationID {
				return true, nil
			}
		}
	}
	return false, nil
}
