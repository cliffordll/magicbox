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

package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	controllermetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	runtimeCleanupDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "mbox_runtime_cleanup_duration_seconds",
		Help:    "Time from AgentRuntime deletion request to finalizer release by outcome.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 12),
	}, []string{"outcome"})
	runtimeCleanupRetries = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "mbox_runtime_cleanup_retries_total",
		Help: "Total number of retried AgentRuntime cleanup operations by reason.",
	}, []string{"reason"})
	runtimeCleanupOrphaned = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "mbox_runtime_cleanup_orphaned_total",
		Help: "Total number of AgentRuntime finalizers released after the cleanup deadline by reason.",
	}, []string{"reason"})
	runtimeSchedulingFailures = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "mbox_runtime_scheduling_failures_total",
		Help: "Total number of AgentRuntime scheduling passes without a placement by reason.",
	}, []string{"reason"})
	workerCapacityIssues = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "mbox_worker_capacity_issues",
		Help: "Number of ready Worker Managers with capacity reporting issues in a WorkerPool.",
	}, []string{"worker_pool", "reason"})
)

func init() {
	controllermetrics.Registry.MustRegister(
		runtimeCleanupDuration,
		runtimeCleanupRetries,
		runtimeCleanupOrphaned,
		runtimeSchedulingFailures,
		workerCapacityIssues,
	)
}
