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

package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	platformv1alpha1 "github.com/cliffordll/magicbox/platform/api/v1alpha1"
	"github.com/cliffordll/magicbox/platform/internal/controller"
	"github.com/cliffordll/magicbox/platform/internal/lifecycle"
	"github.com/cliffordll/magicbox/platform/internal/manager"
	"github.com/cliffordll/magicbox/platform/internal/registry"
	webhookv1alpha1 "github.com/cliffordll/magicbox/platform/internal/webhook/v1alpha1"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(platformv1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

func connectRedisRegistry(options registry.Options) (*registry.RedisStore, error) {
	store, err := registry.Open(options)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// Other controller replicas may be serving this Registry. The Agent,
	// Runtime and WorkerPool reconcilers populate it from Kubernetes.
	if err := store.Ping(ctx); err != nil {
		if closeErr := store.Close(); closeErr != nil {
			setupLog.Error(closeErr, "Failed to close Redis Registry after a failed ping")
		}
		return nil, fmt.Errorf("ping Redis Registry: %w", err)
	}
	return store, nil
}

// nolint:gocyclo
func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var singleWorkerManagerEndpoint string
	var singleWorkerDataEndpoint string
	var workloadNamespace string
	var redisAddress, redisKeyPrefix string
	var redisDB int
	var routeProvisionInterval time.Duration
	var routeProvisionBatchSize int64
	var routeIdleTimeout time.Duration
	var lifecycleAdminAddr string
	var exclusiveRuntimeManagement bool
	var runtimeDeletionConcurrency int
	var runtimeCleanupTimeout time.Duration
	var trustedWorkerNetworkPolicy bool
	var controlPlaneNamespace string
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	flag.StringVar(&singleWorkerManagerEndpoint, "single-worker-manager-endpoint", "",
		"Bootstrap Manager base URL used before WorkerPool scheduling is enabled.")
	flag.StringVar(&singleWorkerDataEndpoint, "single-worker-data-endpoint", "",
		"Bootstrap Worker Nginx base URL published in AgentRuntime status.")
	flag.StringVar(&workloadNamespace, "workload-namespace", "mboxworker-system",
		"Namespace used for Worker Pods and Runtime configuration.")
	flag.StringVar(&redisAddress, "redis-address", "",
		"Redis address for Runtime Registry and persistent Route bindings; empty disables Redis.")
	flag.IntVar(&redisDB, "redis-db", 0, "Redis logical database for the Runtime Registry.")
	flag.StringVar(&redisKeyPrefix, "redis-key-prefix", "mbox:", "Prefix reserved for MagicBox Registry keys.")
	flag.DurationVar(&routeProvisionInterval, "route-provision-interval", time.Second,
		"Interval used to converge persistent route-owned Runtime lifecycle work.")
	flag.Int64Var(&routeProvisionBatchSize, "route-provision-batch-size", 100,
		"Maximum pending route-owned Runtime requests processed per pass.")
	flag.DurationVar(&routeIdleTimeout, "route-idle-timeout", 30*time.Minute,
		"Idle time before an Active Route becomes Dormant while retaining its Runtime identity.")
	flag.StringVar(&lifecycleAdminAddr, "lifecycle-admin-bind-address", "0",
		"Address for the authenticated manual lifecycle API; 0 disables the server.")
	flag.BoolVar(&exclusiveRuntimeManagement, "exclusive-runtime-management", false,
		"Allow orphan cleanup only after production enforces Controller-only Runtime creation; keep false for direct-start test environments.")
	flag.IntVar(&runtimeDeletionConcurrency, "runtime-deletion-concurrency", 0,
		"Deprecated compatibility flag; Runtime deletion no longer has a per-operation batch limit.")
	flag.DurationVar(&runtimeCleanupTimeout, "runtime-cleanup-timeout", 2*time.Minute,
		"Maximum cleanup-round duration; an unconfirmed result retains the finalizer and is observed without another delete.")
	flag.BoolVar(&trustedWorkerNetworkPolicy, "trusted-worker-network-policy", false,
		"Restrict dynamic Worker ingress and egress for trusted test environments.")
	flag.StringVar(&controlPlaneNamespace, "control-plane-namespace", "mboxplatform-system",
		"Namespace containing the Controller and Dispatcher allowed by the trusted Worker NetworkPolicy.")
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	enableWebhooks := os.Getenv("ENABLE_WEBHOOKS") != "false"
	var webhookServer webhook.Server
	if enableWebhooks {
		webhookServerOptions := webhook.Options{TLSOpts: tlsOpts}
		if len(webhookCertPath) > 0 {
			setupLog.Info("Initializing webhook certificate watcher using provided certificates",
				"webhook-cert-path", webhookCertPath, "webhook-cert-name", webhookCertName, "webhook-cert-key", webhookCertKey)
			webhookServerOptions.CertDir = webhookCertPath
			webhookServerOptions.CertName = webhookCertName
			webhookServerOptions.KeyName = webhookCertKey
		}
		webhookServer = webhook.NewServer(webhookServerOptions)
	}

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.24.1/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.24.1/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// TODO(user): If you enable certManager, uncomment the following lines:
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml to generate and use certificates
	// managed by cert-manager for the metrics server.
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml for TLS certification.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "06063042.mbox.local",
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}
	var deletionBarrier registry.AgentDeletionBarrierStore
	var registryStore registry.Store = registry.NoopStore{}
	var routeProvisionStore registry.RouteProvisionStore
	var routeLifecycleStore registry.RouteLifecycleStore
	if redisAddress != "" {
		redisRegistry, openErr := connectRedisRegistry(registry.Options{
			Address: redisAddress, Password: os.Getenv("MBOX_REDIS_PASSWORD"), DB: redisDB,
			KeyPrefix: redisKeyPrefix, DialTimeout: 5 * time.Second,
		})
		if openErr != nil {
			setupLog.Error(openErr, "Failed to connect to Redis Registry", "address", redisAddress)
			os.Exit(1)
		}
		defer func() {
			if closeErr := redisRegistry.Close(); closeErr != nil {
				setupLog.Error(closeErr, "Failed to close Redis Registry")
			}
		}()
		registryStore = redisRegistry
		deletionBarrier = redisRegistry
		routeProvisionStore = redisRegistry
		routeLifecycleStore = redisRegistry
		setupLog.Info("Connected to Redis Registry", "address", redisAddress)
	}

	// cmd 启动 Manager → 注册 Reconciler → Manager 监听资源变化 → 自动调用 Reconcile。
	// 把 AgentReconciler 注册到 Manager，并让它开始监听 Agent 资源。
	if err := (&controller.AgentReconciler{
		Client:     mgr.GetClient(),
		APIReader:  mgr.GetAPIReader(),
		Scheme:     mgr.GetScheme(),
		Registry:   registryStore,
		RouteStore: routeLifecycleStore,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "agent")
		os.Exit(1)
	}

	// 把 AgentRevisionReconciler 注册到 Manager，并让它开始监听 AgentRevision 资源。
	if err := (&controller.AgentRevisionReconciler{
		Client:            mgr.GetClient(),
		Scheme:            mgr.GetScheme(),
		WorkloadNamespace: workloadNamespace,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "agentrevision")
		os.Exit(1)
	}
	runtimeHTTPClient := &http.Client{Timeout: 10 * time.Second}
	var runtimeManager manager.RuntimeClient
	var runtimeManagerFactory controller.ManagerClientFactory
	if singleWorkerManagerEndpoint != "" {
		runtimeManager, err = manager.NewClient(singleWorkerManagerEndpoint, runtimeHTTPClient)
		if err != nil {
			setupLog.Error(err, "Failed to configure single Worker Manager client")
			os.Exit(1)
		}
		setupLog.Info("Configured single Worker bootstrap",
			"managerEndpoint", singleWorkerManagerEndpoint, "dataEndpoint", singleWorkerDataEndpoint)
	} else {
		runtimeManagerFactory = &controller.HTTPManagerClientFactory{HTTPClient: runtimeHTTPClient}
	}

	// 把 AgentRuntimeReconciler 注册到 Manager，并让它开始监听 AgentRuntime 资源。
	if err := (&controller.AgentRuntimeReconciler{
		Client:            mgr.GetClient(),
		APIReader:         mgr.GetAPIReader(),
		Scheme:            mgr.GetScheme(),
		Manager:           runtimeManager,
		ManagerFactory:    runtimeManagerFactory,
		ManagerEndpoint:   singleWorkerManagerEndpoint,
		DataEndpoint:      singleWorkerDataEndpoint,
		WorkloadNamespace: workloadNamespace,
		Registry:          registryStore,
		RouteLifecycle:    routeLifecycleStore,
		CleanupTimeout:    runtimeCleanupTimeout,
		Recorder:          mgr.GetEventRecorderFor("agentruntime-controller"),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "agentruntime")
		os.Exit(1)
	}
	if runtimeManagerFactory != nil {
		if err := mgr.Add(&controller.OrphanRuntimeScanner{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), ManagerFactory: runtimeManagerFactory, WorkloadNamespace: workloadNamespace, ExclusiveRuntimeManagement: exclusiveRuntimeManagement}); err != nil {
			setupLog.Error(err, "Failed to add orphan Runtime scanner")
			os.Exit(1)
		}
	}

	// 把 WorkerPoolReconciler 注册到 Manager，并让它开始监听 WorkerPool 资源。
	if err := (&controller.WorkerPoolReconciler{
		Client:                mgr.GetClient(),
		Scheme:                mgr.GetScheme(),
		WorkloadNamespace:     workloadNamespace,
		Registry:              registryStore,
		ManagerFactory:        runtimeManagerFactory,
		TrustedNetworkPolicy:  trustedWorkerNetworkPolicy,
		ControlPlaneNamespace: controlPlaneNamespace,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "workerpool")
		os.Exit(1)
	}
	if routeProvisionStore != nil {
		provisioner := &controller.RouteRuntimeProvisioner{
			Client: mgr.GetClient(), Store: routeProvisionStore, LifecycleStore: routeLifecycleStore,
			Interval: routeProvisionInterval, BatchSize: routeProvisionBatchSize,
			IdleTimeout: routeIdleTimeout,
			Recorder:    mgr.GetEventRecorderFor("route-runtime-provisioner"),
		}
		if err := mgr.Add(provisioner); err != nil {
			setupLog.Error(err, "Failed to add route Runtime provisioner")
			os.Exit(1)
		}
	}
	if lifecycleAdminAddr != "0" && lifecycleAdminAddr != "" {
		if routeLifecycleStore == nil {
			setupLog.Error(nil, "Lifecycle API requires Redis Registry")
			os.Exit(1)
		}
		adminToken := os.Getenv("MBOX_LIFECYCLE_ADMIN_TOKEN")
		if adminToken == "" {
			setupLog.Error(nil, "Lifecycle API requires MBOX_LIFECYCLE_ADMIN_TOKEN")
			os.Exit(1)
		}
		if err := mgr.Add(&lifecycle.Server{
			Address: lifecycleAdminAddr,
			Handler: &lifecycle.Handler{
				Client:             mgr.GetClient(),
				APIReader:          mgr.GetAPIReader(),
				Store:              routeLifecycleStore,
				Token:              adminToken,
				SourceInstance:     os.Getenv("HOSTNAME"),
				OperationNamespace: controlPlaneNamespace,
				WorkloadNamespace:  workloadNamespace,
			},
		}); err != nil {
			setupLog.Error(err, "Failed to add lifecycle API")
			os.Exit(1)
		}
		if err := mgr.Add(&lifecycle.TrafficUpdateProcessor{Handler: &lifecycle.Handler{
			Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Store: routeLifecycleStore,
		}}); err != nil {
			setupLog.Error(err, "Failed to add traffic update processor")
			os.Exit(1)
		}
		if err := mgr.Add(&lifecycle.RuntimeDeletionProcessor{
			Store:  routeLifecycleStore,
			Client: mgr.GetClient(), Namespace: controlPlaneNamespace,
			APIReader: mgr.GetAPIReader(), ManagerFactory: runtimeManagerFactory, WorkloadNamespace: workloadNamespace,
			Concurrency: runtimeDeletionConcurrency,
		}); err != nil {
			setupLog.Error(err, "Failed to add Runtime deletion processor")
			os.Exit(1)
		}
		if err := mgr.Add(&lifecycle.AgentDeletionProcessor{
			Store:  deletionBarrier,
			Client: mgr.GetClient(), Namespace: controlPlaneNamespace,
			APIReader: mgr.GetAPIReader(), ManagerFactory: runtimeManagerFactory, WorkloadNamespace: workloadNamespace,
		}); err != nil {
			setupLog.Error(err, "Failed to add Agent deletion processor")
			os.Exit(1)
		}
		routing, _ := registryStore.(registry.AgentRoutingStore)
		if err := mgr.Add(&lifecycle.AgentLifecycleProcessor{
			Routing: routing,
			Client:  mgr.GetClient(), Namespace: controlPlaneNamespace,
			APIReader: mgr.GetAPIReader(), ManagerFactory: runtimeManagerFactory, WorkloadNamespace: workloadNamespace,
		}); err != nil {
			setupLog.Error(err, "Failed to add Agent lifecycle processor")
			os.Exit(1)
		}
	}
	if enableWebhooks {
		if err := webhookv1alpha1.SetupAgentWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "Agent")
			os.Exit(1)
		}
	}
	if enableWebhooks {
		if err := webhookv1alpha1.SetupAgentRevisionWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "AgentRevision")
			os.Exit(1)
		}
	}
	if enableWebhooks {
		if err := webhookv1alpha1.SetupAgentRuntimeWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "AgentRuntime")
			os.Exit(1)
		}
	}
	if enableWebhooks {
		if err := webhookv1alpha1.SetupWorkerPoolWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "WorkerPool")
			os.Exit(1)
		}
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
