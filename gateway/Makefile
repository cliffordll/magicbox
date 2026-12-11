HELM ?= helm
KUBECTL ?= kubectl
RELEASE ?= mboxgw
NAMESPACE ?= mboxgateway-system
CHART_DIR := deploy/mboxgw
DEV_VALUES := $(CHART_DIR)/values-dev.yaml
HA_TEST_VALUES := $(CHART_DIR)/values-ha-test.yaml
POST_RENDERER := scripts/helm-post-renderer.sh

.PHONY: post-renderer deps lint template validate install-dev upgrade uninstall sync-routes list-routes deploy-mock delete-mock test-dev test-ha test-capacity test-capacity-steady test-route-runtime

post-renderer:
	chmod +x $(POST_RENDERER)

deps: post-renderer
	$(HELM) repo add mbox-apisix https://apache.github.io/apisix-helm-chart
	$(HELM) dependency build $(CHART_DIR)

lint: deps validate
	$(HELM) lint $(CHART_DIR)
	$(HELM) lint $(CHART_DIR) --values $(DEV_VALUES)
	$(HELM) lint $(CHART_DIR) --values $(DEV_VALUES) --values $(HA_TEST_VALUES)
	$(HELM) lint $(CHART_DIR) --values $(CHART_DIR)/values-monitoring.yaml
	$(HELM) lint $(CHART_DIR) --values $(CHART_DIR)/values-production.example.yaml
	$(HELM) lint $(CHART_DIR) --values $(CHART_DIR)/values-managed.example.yaml

template: deps
	$(HELM) template $(RELEASE) $(CHART_DIR) \
		--namespace $(NAMESPACE) \
		--values $(DEV_VALUES) \
		--post-renderer $(POST_RENDERER) > $(CHART_DIR)/rendered.yaml
	$(HELM) template $(RELEASE) $(CHART_DIR) \
		--namespace $(NAMESPACE) \
		--values $(CHART_DIR)/values-production.example.yaml \
		--post-renderer $(POST_RENDERER) | python3 scripts/validate-production.py

validate:
	python3 -m json.tool config/routes/agent-business.json > /dev/null
	python3 -m json.tool config/plugin-metadata/opentelemetry.json > /dev/null
	python3 -m json.tool config/traffic-policy.json > /dev/null
	python3 -m json.tool config/traffic-policy-dev.json > /dev/null
	python3 -m json.tool tests/traffic-policy-strict.json > /dev/null
	python3 -m json.tool tests/traffic-policy-capacity.json > /dev/null
	bash -n scripts/sync-routes.sh
	bash -n scripts/list-routes.sh
	bash -n scripts/deploy-mock.sh
	bash -n scripts/test-dev.sh
	bash -n scripts/test-ha.sh
	bash -n scripts/test-capacity.sh
	bash -n scripts/helm-post-renderer.sh
	python3 -c "import ast,pathlib; [ast.parse(pathlib.Path(p).read_text()) for p in ('scripts/render-route.py','scripts/validate-production.py','scripts/helm-post-render.py','tests/mock-dispatcher/server.py','tests/e2e_gateway.py','tests/e2e_traffic.py','tests/e2e_observability.py','tests/e2e_ha_probe.py','tests/e2e_ha_long_stream.py','tests/e2e_capacity.py','tests/e2e_route_runtime.py','tests/test_e2e_capacity.py','tests/test_helm_post_render.py','tests/validate_logs.py')]"
	python3 -m unittest discover -s tests -p "test_*.py"

install-dev: deps
	$(HELM) upgrade --install $(RELEASE) $(CHART_DIR) \
		--namespace $(NAMESPACE) \
		--create-namespace \
		--values $(DEV_VALUES) \
		--post-renderer $(POST_RENDERER) \
		--wait

upgrade: deps
	$(HELM) upgrade --install $(RELEASE) $(CHART_DIR) \
		--namespace $(NAMESPACE) \
		--create-namespace \
		--post-renderer $(POST_RENDERER) \
		--wait

uninstall:
	$(HELM) uninstall $(RELEASE) --namespace $(NAMESPACE)

sync-routes:
	bash scripts/sync-routes.sh

list-routes:
	bash scripts/list-routes.sh

deploy-mock:
	bash scripts/deploy-mock.sh

delete-mock:
	$(KUBECTL) delete -f tests/k8s/mock-dispatcher.yaml --ignore-not-found
	$(KUBECTL) -n mboxgateway-test delete configmap mock-dispatcher-source --ignore-not-found

test-dev:
	bash scripts/test-dev.sh

test-ha:
	bash scripts/test-ha.sh

test-capacity:
	bash scripts/test-capacity.sh

test-route-runtime:
	python3 tests/e2e_route_runtime.py

test-capacity-steady:
	CAPACITY_REQUEST_DURATION_SECONDS=60 \
	CAPACITY_REQUEST_RATE=80 \
	CAPACITY_REQUEST_CONCURRENCY=30 \
	CAPACITY_SSE_CONCURRENCY=50 \
	CAPACITY_SSE_CHUNKS=100 \
	CAPACITY_SSE_DELAY_MS=300 \
	bash scripts/test-capacity.sh
