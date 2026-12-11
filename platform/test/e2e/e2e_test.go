//go:build e2e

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

package e2e

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/cliffordll/magicbox/platform/test/utils"
)

// namespace where the project is deployed in
const namespace = "mboxplatform-system"

// serviceAccountName created for the project
const serviceAccountName = "mboxplatform-controller-manager"

// metricsServiceName is the name of the metrics service of the project
const metricsServiceName = "mboxplatform-controller-manager-metrics-service"

// metricsRoleBindingName is the name of the RBAC that will be created to allow get the metrics data
const metricsRoleBindingName = "mboxplatform-metrics-binding"

var _ = Describe("Manager", Ordered, func() {
	var controllerPodName string

	// Before running the tests, set up the environment by creating the namespace,
	// enforce the restricted security policy to the namespace, installing CRDs,
	// and deploying the controller.
	BeforeAll(func() {
		By("creating manager namespace")
		cmd := exec.Command("kubectl", "create", "ns", namespace)
		_, err := utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to create namespace")

		By("labeling the namespace to enforce the restricted security policy")
		cmd = exec.Command("kubectl", "label", "--overwrite", "ns", namespace,
			"pod-security.kubernetes.io/enforce=restricted")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to label namespace with restricted policy")

		By("installing CRDs")
		cmd = exec.Command("make", "install")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to install CRDs")

		By("deploying the controller-manager")
		cmd = exec.Command("make", "deploy", fmt.Sprintf("IMG=%s", managerImage))
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to deploy the controller-manager")

		By("deploying Dispatcher e2e dependencies")
		cmd = exec.Command("kubectl", "apply", "-f", "test/e2e/testdata/dispatcher_dependencies.yaml")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to deploy Dispatcher dependencies")

		for _, deployment := range []string{"dispatcher-redis", "dispatcher-worker"} {
			cmd = exec.Command("kubectl", "rollout", "status", "deployment/"+deployment,
				"--namespace", namespace, "--timeout=180s")
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Dispatcher dependency %s did not become ready", deployment)
		}

		By("enabling Redis-backed route Runtime provisioning")
		redisArgumentPatch := `[{"op":"add","path":"/spec/template/spec/containers/0/args/-",` +
			`"value":"--redis-address=redis.mboxplatform-system.svc.cluster.local:6379"}]`
		cmd = exec.Command("kubectl", "patch", "deployment/mboxplatform-controller-manager",
			"--namespace", namespace, "--type=json", "--patch", redisArgumentPatch)
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to enable Redis route provisioning")
		cmd = exec.Command("kubectl", "rollout", "status", "deployment/mboxplatform-controller-manager",
			"--namespace", namespace, "--timeout=180s")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Controller with Redis route provisioning did not become ready")
		cmd = exec.Command("kubectl", "get", "pods", "-l", "control-plane=controller-manager",
			"--namespace", namespace, "--sort-by=.metadata.creationTimestamp",
			"-o", "jsonpath={.items[-1:].metadata.name}")
		controllerPodName, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to get the Redis-enabled controller Pod")
		controllerPodName = strings.TrimSpace(controllerPodName)
		Expect(controllerPodName).NotTo(BeEmpty(), "Redis-enabled controller Pod name should not be empty")
		Eventually(func(g Gomega) {
			cmd := exec.Command("kubectl", "logs", controllerPodName, "--namespace", namespace)
			output, commandErr := utils.Run(cmd)
			g.Expect(commandErr).NotTo(HaveOccurred())
			g.Expect(output).To(ContainSubstring("Connected to Redis Registry"))
			g.Expect(output).To(ContainSubstring("Successfully acquired lease"))
		}, 2*time.Minute, time.Second).Should(Succeed(), "Controller did not acquire the leader lease")

		By("deploying mboxdisp")
		cmd = exec.Command("make", "deploy-dispatcher", fmt.Sprintf("DISPATCHER_IMG=%s", dispatcherImage))
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to deploy mboxdisp")
		cmd = exec.Command("kubectl", "rollout", "status", "deployment/mboxplatform-dispatcher",
			"--namespace", namespace, "--timeout=180s")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "mboxdisp did not become ready")

		By("seeding Redis routing facts")
		Expect(seedDispatcherRegistry()).To(Succeed())
	})

	// After all tests have been executed, clean up by undeploying the controller, uninstalling CRDs,
	// and deleting the namespace.
	AfterAll(func() {
		By("undeploying mboxdisp")
		cmd := exec.Command("make", "undeploy-dispatcher")
		_, _ = utils.Run(cmd)

		By("removing Dispatcher e2e dependencies")
		cmd = exec.Command("kubectl", "delete", "--ignore-not-found=true", "-f",
			"test/e2e/testdata/dispatcher_dependencies.yaml")
		_, _ = utils.Run(cmd)

		By("cleaning up the curl pod for metrics")
		cmd = exec.Command("kubectl", "delete", "pod", "curl-metrics", "-n", namespace)
		_, _ = utils.Run(cmd)
		cmd = exec.Command("kubectl", "delete", "clusterrolebinding", metricsRoleBindingName,
			"--ignore-not-found=true")
		_, _ = utils.Run(cmd)

		By("undeploying the controller-manager")
		cmd = exec.Command("make", "undeploy")
		_, _ = utils.Run(cmd)

		By("uninstalling CRDs")
		cmd = exec.Command("make", "uninstall")
		_, _ = utils.Run(cmd)

		By("removing manager namespace")
		cmd = exec.Command("kubectl", "delete", "ns", namespace)
		_, _ = utils.Run(cmd)
		cmd = exec.Command("kubectl", "delete", "ns", "mboxworker-system", "--ignore-not-found=true")
		_, _ = utils.Run(cmd)
	})

	// After each test, check for failures and collect logs, events,
	// and pod descriptions for debugging.
	AfterEach(func() {
		specReport := CurrentSpecReport()
		if specReport.Failed() {
			By("Fetching controller manager pod logs")
			cmd := exec.Command("kubectl", "logs", controllerPodName, "-n", namespace)
			controllerLogs, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Controller logs:\n %s", controllerLogs)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Controller logs: %s", err)
			}

			By("Fetching Kubernetes events")
			cmd = exec.Command("kubectl", "get", "events", "-n", namespace, "--sort-by=.lastTimestamp")
			eventsOutput, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Kubernetes events:\n%s", eventsOutput)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Kubernetes events: %s", err)
			}

			By("Fetching curl-metrics logs")
			cmd = exec.Command("kubectl", "logs", "curl-metrics", "-n", namespace)
			metricsOutput, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Metrics logs:\n %s", metricsOutput)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get curl-metrics logs: %s", err)
			}

			By("Fetching controller manager pod description")
			cmd = exec.Command("kubectl", "describe", "pod", controllerPodName, "-n", namespace)
			podDescription, err := utils.Run(cmd)
			if err == nil {
				fmt.Println("Pod description:\n", podDescription)
			} else {
				fmt.Println("Failed to describe controller pod")
			}
		}
	})

	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(time.Second)

	Context("Manager", func() {
		It("should run successfully", func() {
			By("validating that the controller-manager pod is running as expected")
			verifyControllerUp := func(g Gomega) {
				By("getting the name of the controller-manager pod")
				cmd := exec.Command("kubectl", "get",
					"pods", "-l", "control-plane=controller-manager",
					"-o", "go-template={{ range .items }}"+
						"{{ if not .metadata.deletionTimestamp }}"+
						"{{ .metadata.name }}"+
						"{{ \"\\n\" }}{{ end }}{{ end }}",
					"-n", namespace,
				)

				podOutput, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve controller-manager pod information")
				podNames := utils.GetNonEmptyLines(podOutput)
				g.Expect(podNames).To(HaveLen(1), "expected 1 controller pod running")
				controllerPodName = podNames[0]
				g.Expect(controllerPodName).To(ContainSubstring("controller-manager"))

				By("validating the pod's status")
				cmd = exec.Command("kubectl", "get",
					"pods", controllerPodName, "-o", "jsonpath={.status.phase}",
					"-n", namespace,
				)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("Running"), "Incorrect controller-manager pod status")
			}
			Eventually(verifyControllerUp).Should(Succeed())
		})

		It("should ensure the metrics endpoint is serving metrics", func() {
			By("creating a ClusterRoleBinding for the service account to allow access to metrics")
			cmd := exec.Command("kubectl", "delete", "clusterrolebinding", metricsRoleBindingName,
				"--ignore-not-found=true")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to clear the previous metrics ClusterRoleBinding")
			cmd = exec.Command("kubectl", "create", "clusterrolebinding", metricsRoleBindingName,
				"--clusterrole=mboxplatform-metrics-reader",
				fmt.Sprintf("--serviceaccount=%s:%s", namespace, serviceAccountName),
			)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to create ClusterRoleBinding")

			By("validating that the metrics service is available")
			cmd = exec.Command("kubectl", "get", "service", metricsServiceName, "-n", namespace)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Metrics service should exist")

			By("getting the service account token")
			token, err := serviceAccountToken()
			Expect(err).NotTo(HaveOccurred())
			Expect(token).NotTo(BeEmpty())

			By("ensuring the controller pod is ready")
			verifyControllerPodReady := func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pod", controllerPodName, "-n", namespace,
					"-o", "jsonpath={.status.conditions[?(@.type=='Ready')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("True"), "Controller pod not ready")
			}
			Eventually(verifyControllerPodReady, 3*time.Minute, time.Second).Should(Succeed())

			By("verifying that the controller manager is serving the metrics server")
			verifyMetricsServerStarted := func(g Gomega) {
				cmd := exec.Command("kubectl", "logs", controllerPodName, "-n", namespace)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("Serving metrics server"),
					"Metrics server not yet started")
			}
			Eventually(verifyMetricsServerStarted, 3*time.Minute, time.Second).Should(Succeed())

			// +kubebuilder:scaffold:e2e-metrics-webhooks-readiness

			By("creating the curl-metrics pod to access the metrics endpoint")
			const metricsProbeCommand = "for i in $(seq 1 30); do curl -v -k " +
				"-H 'Authorization: Bearer %s' https://%s.%s.svc.cluster.local:8443/metrics " +
				"&& exit 0 || sleep 2; done; exit 1"
			metricsProbe := fmt.Sprintf(metricsProbeCommand, token, metricsServiceName, namespace)
			cmd = exec.Command("kubectl", "run", "curl-metrics", "--restart=Never",
				"--namespace", namespace,
				"--image=curlimages/curl:latest",
				"--overrides",
				fmt.Sprintf(`{
					"spec": {
						"containers": [{
							"name": "curl",
							"image": "curlimages/curl:latest",
							"command": ["/bin/sh", "-c"],
							"args": [%q],
							"securityContext": {
								"readOnlyRootFilesystem": true,
								"allowPrivilegeEscalation": false,
								"capabilities": {
									"drop": ["ALL"]
								},
								"runAsNonRoot": true,
								"runAsUser": 1000,
								"seccompProfile": {
									"type": "RuntimeDefault"
								}
							}
						}],
						"serviceAccountName": "%s"
					}
				}`, metricsProbe, serviceAccountName))
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to create curl-metrics pod")

			By("waiting for the curl-metrics pod to complete.")
			verifyCurlUp := func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pods", "curl-metrics",
					"-o", "jsonpath={.status.phase}",
					"-n", namespace)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("Succeeded"), "curl pod in wrong status")
			}
			Eventually(verifyCurlUp, 5*time.Minute).Should(Succeed())

			By("getting the metrics by checking curl-metrics logs")
			verifyMetricsAvailable := func(g Gomega) {
				metricsOutput, err := getMetricsOutput()
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve logs from curl pod")
				g.Expect(metricsOutput).NotTo(BeEmpty())
				g.Expect(metricsOutput).To(ContainSubstring("< HTTP/1.1 200 OK"))
			}
			Eventually(verifyMetricsAvailable, 2*time.Minute).Should(Succeed())
		})

		It("should stream through mboxdisp and keep the route sticky", func() {
			const script = `
import urllib.request
url = "http://mboxplatform-dispatcher.mboxplatform-system.svc.cluster.local/agents/ag-e2e/api/stream"
def call(route=None):
    headers = {"Authorization": "Bearer e2e", "Content-Type": "application/json"}
    if route:
        headers["X-Mbox-Route-ID"] = route
    request = urllib.request.Request(url, data=b'{"message":"hello"}', headers=headers, method="POST")
    with urllib.request.urlopen(request, timeout=10) as response:
        return response.status, response.headers.get("X-Mbox-Route-ID"), response.read().decode()
status1, route1, body1 = call()
status2, route2, body2 = call(route1)
print(f"status1={status1} status2={status2}")
print(f"route1={route1} route2={route2}")
print(body1)
print(body2)
`
			cmd := exec.Command("kubectl", "exec", "deployment/dispatcher-worker", "--namespace", namespace,
				"--", "python3", "-c", script)
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to call mboxdisp")
			Expect(output).To(ContainSubstring("status1=200 status2=200"))
			Expect(output).To(ContainSubstring("data: dispatcher-e2e"))
			lines := strings.Split(output, "\n")
			var route1, route2 string
			for _, line := range lines {
				if _, found := strings.CutPrefix(line, "route1="); found {
					parts := strings.Fields(line)
					if len(parts) == 2 {
						route1 = strings.TrimPrefix(parts[0], "route1=")
						route2 = strings.TrimPrefix(parts[1], "route2=")
					}
				}
			}
			Expect(route1).NotTo(BeEmpty())
			Expect(route2).To(Equal(route1), "Existing route should remain sticky")
		})

		It("should keep routes exclusive and add a Worker Pod for the sixth Runtime", func() {
			By("deploying a WorkerPool with five Runtime slots per Pod")
			cmd := exec.Command("kubectl", "apply", "-f", "test/e2e/testdata/route_runtime_dependencies.yaml")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to deploy route Runtime dependencies")
			cmd = exec.Command("kubectl", "apply", "-f", "test/e2e/testdata/route_runtime_workload.yaml")
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to publish the elastic Agent workload")
			By("bringing the elastic Agent online after its Revision exists")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "patch", "agent", "ag-elastic-e2e", "--type=merge",
					"--patch-file", "test/e2e/testdata/route_runtime_agent_patch.yaml")
				_, patchErr := utils.Run(cmd)
				g.Expect(patchErr).NotTo(HaveOccurred())
				cmd = exec.Command("kubectl", "get", "agent", "ag-elastic-e2e",
					"-o", "jsonpath={.spec.servingState}:{.spec.revisions[0].revisionRef}")
				output, getErr := utils.Run(cmd)
				g.Expect(getErr).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("Online:rev-elastic-e2e"))
			}, 2*time.Minute, time.Second).Should(Succeed())

			By("waiting for the warm Pool Runtime")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "agentruntime",
					"-l", "platform.mbox.local/agent=ag-elastic-e2e",
					"-o", "jsonpath={range .items[*]}{.spec.allocationMode}:{.status.phase},{end}")
				output, commandErr := utils.Run(cmd)
				g.Expect(commandErr).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("Pool:Running"))
			}, 3*time.Minute).Should(Succeed())

			By("waiting for the Agent routing intent to reach Redis")
			Eventually(func(g Gomega) {
				output, registryErr := elasticAgentRouting()
				g.Expect(registryErr).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("serving_state\nOnline"))
				g.Expect(output).To(ContainSubstring("runtime_state\nRunning"))
				g.Expect(output).To(ContainSubstring("rev-elastic-e2e"))
				g.Expect(output).To(ContainSubstring("Published"))
			}, 2*time.Minute, time.Second).Should(Succeed())

			firstFive, err := callElasticRoutes(5, "")
			Expect(err).NotTo(HaveOccurred())
			Expect(firstFive).To(HaveLen(5))
			Expect(uniqueRuntimeCount(firstFive)).To(Equal(5),
				"Each of the first five route IDs must own a different Runtime")

			By("confirming five Runtime processes still fit on one Worker Pod")
			Eventually(workerPodCount).Should(Equal(1))

			sixth, err := callElasticRoutes(1, "")
			Expect(err).NotTo(HaveOccurred())
			Expect(sixth).To(HaveLen(1))
			allBindings := append(firstFive, sixth...)
			Expect(uniqueRuntimeCount(allBindings)).To(Equal(6),
				"The sixth route ID must not reuse an already claimed Runtime")

			By("confirming the sixth Runtime caused a second Worker Pod")
			Eventually(workerPodCount, 3*time.Minute).Should(Equal(2))

			repeated, err := callElasticRoutes(1, firstFive[0].RouteID)
			Expect(err).NotTo(HaveOccurred())
			Expect(repeated).To(HaveLen(1))
			Expect(repeated[0].RouteID).To(Equal(firstFive[0].RouteID))
			Expect(repeated[0].RuntimeID).To(Equal(firstFive[0].RuntimeID),
				"One route ID must continue resolving to exactly one AgentRuntime")
		})

		// +kubebuilder:scaffold:e2e-webhooks-checks

		// TODO: Customize the e2e test suite with scenarios specific to your project.
		// Consider applying sample/CR(s) and check their status and/or verifying
		// the reconciliation by using the metrics, i.e.:
		// metricsOutput, err := getMetricsOutput()
		// Expect(err).NotTo(HaveOccurred(), "Failed to retrieve logs from curl pod")
		// Expect(metricsOutput).To(ContainSubstring(
		//    fmt.Sprintf(`controller_runtime_reconcile_total{controller="%s",result="success"} 1`,
		//    strings.ToLower(<Kind>),
		// ))
	})
})

type elasticRouteResult struct {
	RouteID   string `json:"route_id"`
	RuntimeID string `json:"runtime_id"`
}

func callElasticRoutes(count int, existingRoute string) ([]elasticRouteResult, error) {
	script := fmt.Sprintf(`
import json, time, urllib.error, urllib.request
url = "http://mboxplatform-dispatcher.mboxplatform-system.svc.cluster.local/agents/ag-elastic-e2e/api/stream"
results = []
route = %q
last_error = ""
for index in range(%d):
    for attempt in range(120):
        headers = {"Content-Type": "application/json"}
        if route:
            headers["X-Mbox-Route-ID"] = route
        request = urllib.request.Request(url, data=b'{"message":"elastic"}', headers=headers, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=45) as response:
                body = response.read().decode().strip()
                runtime_id = body.split("/runtimes/", 1)[1].split("/", 1)[0]
                results.append({"route_id": response.headers["X-Mbox-Route-ID"], "runtime_id": runtime_id})
                break
        except urllib.error.HTTPError as error:
            if error.code != 503:
                raise
            route = error.headers.get("X-Mbox-Route-ID") or route
            last_error = error.read().decode()
            time.sleep(0.5)
    else:
        raise RuntimeError(f"route was not ready after 60 seconds: route={route} error={last_error}")
    route = ""
print(json.dumps(results))
`, existingRoute, count)
	cmd := exec.Command("kubectl", "exec", "deployment/dispatcher-worker", "--namespace", namespace,
		"--", "python3", "-c", script)
	output, err := utils.Run(cmd)
	if err != nil {
		return nil, err
	}
	var results []elasticRouteResult
	if err := json.Unmarshal([]byte(strings.TrimSpace(output)), &results); err != nil {
		return nil, fmt.Errorf("decode elastic route results %q: %w", output, err)
	}
	return results, nil
}

func uniqueRuntimeCount(results []elasticRouteResult) int {
	unique := make(map[string]struct{}, len(results))
	for _, result := range results {
		unique[result.RuntimeID] = struct{}{}
	}
	return len(unique)
}

func workerPodCount() int {
	cmd := exec.Command("kubectl", "get", "pods", "--namespace", "mboxworker-system",
		"-l", "platform.mbox.local/worker-pool=wp-elastic-e2e",
		"--field-selector=status.phase=Running", "-o", "name")
	output, err := utils.Run(cmd)
	if err != nil {
		return -1
	}
	return len(utils.GetNonEmptyLines(output))
}

func elasticAgentRouting() (string, error) {
	const routingKey = "mbox:agent:YWctZWxhc3RpYy1lMmU:routing"
	cmd := exec.Command("kubectl", "exec", "deployment/dispatcher-redis", "--namespace", namespace,
		"--", "redis-cli", "HGETALL", routingKey)
	return utils.Run(cmd)
}

func seedDispatcherRegistry() error {
	encode := func(value string) string {
		return base64.RawURLEncoding.EncodeToString([]byte(value))
	}
	const (
		agentID         = "ag-e2e"
		revisionID      = "rev-e2e"
		runtimeID       = "rt-aaaaaaaaaaaaaaaaaaaaaaaaaa"
		revisionIDField = "revision_id"
	)
	revisions, err := json.Marshal([]map[string]any{{
		revisionIDField: revisionID, "version": "1", "lifecycle": "Published",
		"replicas": 1, "traffic_weight": 100,
	}})
	if err != nil {
		return err
	}
	revision, err := json.Marshal(map[string]any{
		revisionIDField: revisionID, "version": "1", "lifecycle": "Published",
		"replicas": 1, "traffic_weight": 100,
	})
	if err != nil {
		return err
	}
	endpoint, err := json.Marshal(map[string]string{
		"worker_pod_uid": "dispatcher-worker-e2e",
		"url":            "http://dispatcher-worker.mboxplatform-system.svc.cluster.local:8080",
	})
	if err != nil {
		return err
	}
	agentKey := "mbox:agent:" + encode(agentID) + ":routing"
	revisionKey := "mbox:agent:" + encode(agentID) + ":revision:" + encode(revisionID) + ":runtimes"
	runtimePrefix := "mbox:runtime:" + encode(runtimeID) + ":"
	commands := [][]string{
		{"HSET", agentKey, "agent_id", agentID, "serving_state", "Online", "runtime_state", "Running",
			"revisions", string(revisions), "revision:" + encode(revisionID), string(revision)},
		{"SADD", revisionKey, runtimeID},
		{"HSET", runtimePrefix + "identity", "agent_id", agentID, "revision_id", revisionID,
			"revision_key", revisionKey},
		{"SET", runtimePrefix + "state", "Running"},
		{"SET", runtimePrefix + "endpoint", string(endpoint)},
	}
	for _, command := range commands {
		arguments := []string{"exec", "deployment/dispatcher-redis", "--namespace", namespace, "--", "redis-cli"}
		arguments = append(arguments, command...)
		if _, err := utils.Run(exec.Command("kubectl", arguments...)); err != nil {
			return err
		}
	}
	return nil
}

// serviceAccountToken returns a token for the specified service account in the given namespace.
// It uses the Kubernetes TokenRequest API to generate a token by directly sending a request
// and parsing the resulting token from the API response.
func serviceAccountToken() (string, error) {
	const tokenRequestRawString = `{
		"apiVersion": "authentication.k8s.io/v1",
		"kind": "TokenRequest"
	}`

	By("creating temporary file to store the token request")
	secretName := fmt.Sprintf("%s-token-request", serviceAccountName)
	tokenRequestFile := filepath.Join("/tmp", secretName)
	err := os.WriteFile(tokenRequestFile, []byte(tokenRequestRawString), os.FileMode(0o644))
	if err != nil {
		return "", err
	}

	var out string
	verifyTokenCreation := func(g Gomega) {
		By("executing kubectl command to create the token")
		cmd := exec.Command("kubectl", "create", "--raw", fmt.Sprintf(
			"/api/v1/namespaces/%s/serviceaccounts/%s/token",
			namespace,
			serviceAccountName,
		), "-f", tokenRequestFile)

		output, err := cmd.CombinedOutput()
		g.Expect(err).NotTo(HaveOccurred())

		By("parsing the JSON output to extract the token")
		var token tokenRequest
		err = json.Unmarshal(output, &token)
		g.Expect(err).NotTo(HaveOccurred())

		out = token.Status.Token
	}
	Eventually(verifyTokenCreation).Should(Succeed())

	return out, err
}

// getMetricsOutput retrieves and returns the logs from the curl pod used to access the metrics endpoint.
func getMetricsOutput() (string, error) {
	By("getting the curl-metrics logs")
	cmd := exec.Command("kubectl", "logs", "curl-metrics", "-n", namespace)
	return utils.Run(cmd)
}

// tokenRequest is a simplified representation of the Kubernetes TokenRequest API response,
// containing only the token field that we need to extract.
type tokenRequest struct {
	Status struct {
		Token string `json:"token"`
	} `json:"status"`
}
