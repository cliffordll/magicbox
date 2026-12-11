package lifecycle

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	platform "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestRuntimeStateDoesNotDependOnCallerKey(t *testing.T) {
	h, c, _ := newLifecycleTestHandler(t)
	revision := &platform.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: "rev-admin"}, Spec: platform.AgentRevisionSpec{AgentRef: "ag-admin"}}
	if err := c.Create(context.Background(), revision); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"stop", "start"} {
		req := httptest.NewRequest(http.MethodPost, "/internal/runtimes/rt-admin/"+action, nil)
		req.Header.Set("Authorization", "Bearer test-token")
		req.Header.Set("Idempotency-Key", "same-untrusted-value")
		response := httptest.NewRecorder()
		h.ServeHTTP(response, req)
		if response.Code != http.StatusAccepted {
			t.Fatalf("%s = %d %s", action, response.Code, response.Body.String())
		}
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(revision), revision); err != nil {
		t.Fatal(err)
	}
	if len(revision.Spec.RuntimeActions) != 0 {
		t.Fatal("start did not clear the persisted Stop")
	}
}

func TestOfflineWithoutCallerKeyReusesAgentAdmission(t *testing.T) {
	h, _, _ := newLifecycleTestHandler(t)
	var first string
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/agents/ag-admin/offline", strings.NewReader(`{"mode":"force","runtime_action":"keep"}`))
		req.Header.Set("Authorization", "Bearer test-token")
		response := httptest.NewRecorder()
		h.ServeHTTP(response, req)
		if response.Code != http.StatusAccepted {
			t.Fatalf("admission = %d %s", response.Code, response.Body.String())
		}
		if i == 0 {
			first = response.Body.String()
		} else if first != response.Body.String() {
			t.Fatal("duplicate request created a different admission")
		}
	}
}
