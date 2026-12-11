const $ = (id) => document.getElementById(id);
const verificationLabels = { pending: "执行中", passed: "通过", failed: "失败", unverifiable: "无法验证" };
const runLabels = { running: "执行中", stopping: "停止中", completed: "已完成", stopped: "已停止", failed: "失败" };

let currentRunId = null;
let currentRun = null;
let runTimer = null;
let clusterTimer = null;
let runRefreshInFlight = false;
let clusterRefreshInFlight = false;
let clusterRefreshPending = false;
let submitting = false;
let clusterWriteEnabled = false;
let lifecycleControlsAvailable = false;
let activePage = "overview";
let workerNamespace = "mbox-agent-runtime";
let runtimeUiBaseUrl = "";
let latestCluster = null;
let defaultAgentId = "";
let agentStartupIssue = "等待集群数据";
let businessPathSelectionKey = "";
let trafficDirty = false;
let suggestedPublishVersion = "V1";
let selectedVersionAgentId = "";
let versionTrafficEditing = false;
const topologyPageSize = 20;
let agentTopologyPage = 1;
let workerTopologyPage = 1;
const agentTopologyDetails = new Map();
const workerTopologyRuntimes = new Map();
const loadingAgentDetails = new Set();
const loadingWorkerRuntimes = new Set();
const selectedRuntimeIds = new Set();
const expandedRuntimeIds = new Set();
const runtimeStateNames = new Set([
  "running", "starting", "restarting", "pending", "draining", "stopping",
  "stopped", "deleting", "failed", "interrupted", "terminating", "unknown",
]);

function runtimeStateClass(phase) {
  const state = String(phase || "unknown").toLowerCase();
  return `tree-state runtime-state runtime-state-${runtimeStateNames.has(state) ? state : "unknown"}`;
}

function runtimeUiUrl(runtime) {
  if (!runtimeUiBaseUrl || !runtime.runtime_id) return null;
  const baseUrl = runtimeUiBaseUrl.replace(/\/+$/, "");
  const agent = (latestCluster?.agents || []).find((item) => item.agent_id === runtime.agent_id);
  const identifier = agent?.agent_slug || runtime.agent_slug;
  if (!identifier) return null;
  return `${baseUrl}/agents/${encodeURIComponent(identifier)}/runtimes/${encodeURIComponent(runtime.runtime_id)}/`;
}
function cell(value, className = "", title = "") {
  const element = document.createElement("td");
  element.textContent = value ?? "—";
  if (className) element.className = className;
  if (title) element.title = title;
  return element;
}

function shortId(value) {
  if (!value) return "—";
  return value.length > 22 ? `${value.slice(0, 10)}…${value.slice(-8)}` : value;
}

function agentLabel(agent) {
  if (!agent) return "未知 Agent";
  const name = String(agent.agent_name || "").trim();
  const identifier = agent.agent_slug || shortId(agent.agent_id);
  return name && name !== agent.agent_id ? `${identifier}（${name}）` : identifier;
}

function fullAgentLabel(agent) {
  if (!agent) return "未知 Agent";
  const name = String(agent.agent_name || "").trim();
  const identifier = agent.agent_slug || agent.agent_id;
  return name && name !== agent.agent_id
    ? `${identifier}（${name}）`
    : identifier;
}

function fullAgentLabelById(agentId) {
  if (!agentId) return "未知";
  const agent = (latestCluster?.agents || []).find((item) => item.agent_id === agentId);
  return fullAgentLabel(agent || { agent_id: agentId });
}
function agentIdentityText(agent, agentId = agent?.agent_id) {
  const resolvedAgentId = agentId || agent?.agent_id || "未知";
  const label = agentLabel(agent || { agent_id: resolvedAgentId });
  return `${label} ${resolvedAgentId}`;
}

function renderAgentIdentity(element, agent, agentId = agent?.agent_id) {
  const identity = agentIdentityText(agent, agentId);
  const resolvedAgentId = agentId || agent?.agent_id || "未知";
  const identityLabel = document.createElement("span");
  const identityId = document.createElement("span");
  element.classList.add("agent-identity");
  identityLabel.className = "agent-identity-label";
  identityLabel.textContent = agentLabel(agent || { agent_id: resolvedAgentId });
  identityId.className = "agent-identity-id";
  identityId.textContent = resolvedAgentId;
  element.replaceChildren(identityLabel, identityId);
  return fullName(element, identity, "Agent 信息");
}


function fullName(element, value, copyLabel = "完整名称") {
  element.dataset.fullName = value;
  element.dataset.copyLabel = copyLabel;
  element.setAttribute("aria-label", value);
  element.setAttribute("role", "button");
  element.tabIndex = 0;
  return element;
}

async function copyFullName(target) {
  const value = target.dataset.fullName;
  try {
    await navigator.clipboard.writeText(value);
  } catch {
    const input = document.createElement("textarea");
    input.value = value;
    input.style.position = "fixed";
    input.style.opacity = "0";
    document.body.append(input);
    input.select();
    document.execCommand("copy");
    input.remove();
  }
  document.querySelector(".copy-toast")?.remove();
  const toast = document.createElement("div");
  toast.className = "copy-toast";
  toast.textContent = `已复制${target.dataset.copyLabel || "完整名称"}`;
  document.body.append(toast);
  setTimeout(() => toast.remove(), 1400);
}

document.addEventListener("click", (event) => {
  const target = event.target.closest?.("[data-full-name]");
  if (!target) return;
  event.preventDefault();
  event.stopPropagation();
  copyFullName(target);
});

document.addEventListener("keydown", (event) => {
  const target = event.target.closest?.("[data-full-name]");
  if (!target || !["Enter", " "].includes(event.key)) return;
  event.preventDefault();
  event.stopPropagation();
  copyFullName(target);
});

document.addEventListener("pointerover", (event) => {
  const target = event.target.closest?.("[data-full-name]");
  if (!target || target.contains(event.relatedTarget)) return;
  document.querySelector(".name-tooltip")?.remove();
  const tooltip = document.createElement("div");
  tooltip.className = "name-tooltip";
  tooltip.textContent = target.dataset.fullName;
  tooltip.dataset.hint = "点击名称复制";
  document.body.append(tooltip);
  const rect = target.getBoundingClientRect();
  const tooltipRect = tooltip.getBoundingClientRect();
  tooltip.style.left = `${Math.max(8, Math.min(rect.left, window.innerWidth - tooltipRect.width - 8))}px`;
  tooltip.style.top = `${rect.bottom + tooltipRect.height + 8 > window.innerHeight ? rect.top - tooltipRect.height - 6 : rect.bottom + 6}px`;
});

document.addEventListener("pointerout", (event) => {
  const target = event.target.closest?.("[data-full-name]");
  if (target && !target.contains(event.relatedTarget)) {
    document.querySelector(".name-tooltip")?.remove();
  }
});

function formatBytes(value) {
  if (!value) return "—";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let size = Number(value);
  let unit = 0;
  while (size >= 1024 && unit < units.length - 1) {
    size /= 1024;
    unit += 1;
  }
  return `${size.toFixed(size >= 10 ? 0 : 1)} ${units[unit]}`;
}

function formatCpuCores(millicores) {
  if (!millicores) return "未设置";
  return `${Number((Number(millicores) / 1000).toFixed(3))} 核`;
}

function formatWorkerCpu(usageMillicores, limitMillicores) {
  const cores = (value) => value == null
    ? "—"
    : String(Number((Number(value) / 1000).toFixed(3)));
  return `${cores(usageMillicores)}/${cores(limitMillicores)}核`;
}

function formatWorkerMemory(usageBytes, limitBytes) {
  const compact = (value) => formatBytes(value).replace(" ", "");
  return `${compact(usageBytes)}/${compact(limitBytes)}`;
}


function shortTime(value) {
  return value ? new Date(value).toLocaleTimeString() : null;
}

function formatStartTime(value) {
  if (!value) return "—";
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return "—";
  const pad = (part) => String(part).padStart(2, "0");
  return `${date.getFullYear()}/${pad(date.getMonth() + 1)}/${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

function formatDuration(value) {
  if (value == null || !Number.isFinite(Number(value))) return "—";
  const milliseconds = Math.max(0, Number(value));
  if (milliseconds < 1000) return `${Math.round(milliseconds)}ms`;
  return `${Number((milliseconds / 1000).toFixed(1))}s`;
}

function formatStartupDuration(value) {
  return `耗时 ${formatDuration(value)}`;
}

function formatRuntimeStartup(runtime) {
  if (runtime.queue_duration_ms == null
      && runtime.dispatch_duration_ms == null
      && runtime.agent_startup_duration_ms == null) {
    return formatStartupDuration(runtime.startup_duration_ms);
  }
  return `排${formatDuration(runtime.queue_duration_ms)} / 调${formatDuration(runtime.dispatch_duration_ms)} / 启${formatDuration(runtime.agent_startup_duration_ms)}`;
}

function versionForRevisionId(revisionId, cluster = latestCluster) {
  return (cluster?.agent_revisions || []).find(
    (revision) => revision.revision_id === revisionId,
  )?.version || "—";
}

function displayVersion(value) {
  return value ? String(value).toUpperCase() : "—";
}

function agentStartupChain(cluster, agentId) {
  const agent = (cluster?.agents || []).find((item) => item.agent_id === agentId);
  if (!agent) return { error: `Agent ${agentId || "未选择"} 不存在` };
  if (agent.serving_state !== "Online") {
    return { agent, error: `Agent ${agentId} 未 Online，当前 servingState=${agent.serving_state || "Unknown"}` };
  }
  if (agent.runtime_state !== "Running") {
    return { agent, error: `Agent ${agentId} 未 Running，当前 runtimeState=${agent.runtime_state || "Unknown"}` };
  }
  if (!agent.worker_pool) return { agent, error: `Agent ${agentId} 缺少 WorkerPool` };
  if (!agent.revisions?.length) return { agent, error: `Agent ${agentId} 没有 Revision` };
  if (!agent.revisions.some((target) => target.traffic_weight > 0)) {
    return { agent, error: `Agent ${agentId} 没有 trafficWeight 大于 0 的 Revision` };
  }
  const revisions = [];
  const runtimeSpecs = [];
  for (const target of agent.revisions) {
    const revision = (cluster.agent_revisions || [])
      .find((item) => item.revision_id === target.revision_ref);
    if (!revision) return { agent, error: "Agent 关联的版本不存在" };
    if (!revision.runtime_spec_ref) {
      return { agent, error: `版本 ${revision.version || "—"} 缺少 runtimeSpecRef` };
    }
    const runtimeSpec = (cluster.runtime_specs || []).find(
      (item) => item.name === revision.runtime_spec_ref
        && item.worker_pools?.includes(agent.worker_pool),
    );
    if (!runtimeSpec) {
      return {
        agent,
        error: `WorkerPool ${agent.worker_pool} 的 Manager Runtime Specs 不包含 ${revision.runtime_spec_ref}`,
      };
    }
    revisions.push({ target, revision });
    runtimeSpecs.push(runtimeSpec);
  }
  return { agent, revisions, runtimeSpecs, error: null };
}

function businessPathForAgent(chain) {
  const endpoints = (chain.revisions || [])
    .filter(({ target }) => target.traffic_weight > 0)
    .flatMap(({ revision }) => revision.business_endpoints || []);
  const postEndpoint = endpoints.find((endpoint) => (
    !endpoint.methods?.length || endpoint.methods.includes("POST")
  ));
  if (postEndpoint?.runtime_path) return postEndpoint.runtime_path;

  const identity = [
    chain.agent?.worker_pool,
    ...(chain.revisions || []).map(({ revision }) => revision.runtime_spec_ref),
    ...(chain.runtimeSpecs || []).map((runtimeSpec) => runtimeSpec.name),
    ...(chain.runtimeSpecs || []).map((runtimeSpec) => runtimeSpec.command_summary),
  ].filter(Boolean).join(" ").toLowerCase();
  if (identity.includes("mock")) return "/api/stream";
  return null;
}

function updateAgentChainFields(forceBusinessPath = false) {
  const chain = agentStartupChain(latestCluster, $("agentId").value);
  const revisionText = (chain.revisions || [])
    .map(({ target, revision }) => `${revision.version || "—"} (${target.traffic_weight}% · ${target.replicas})`)
    .join(" · ");
  const runtimeSpecText = [...new Set((chain.revisions || [])
    .map(({ revision }) => revision.runtime_spec_ref))].join(" · ");
  const commandText = [...new Set((chain.runtimeSpecs || [])
    .map((runtimeSpec) => runtimeSpec.command_summary))].join(" · ");
  const values = {
    revisionRef: revisionText || chain.error || "—",
    runtimeSpecRef: runtimeSpecText || "—",
    agentWorkerPool: chain.agent?.worker_pool || "—",
    runtimeCommand: commandText || "—",
  };
  Object.entries(values).forEach(([id, value]) => {
    $(id).value = value;
    $(id).title = value;
  });
  const selectionKey = [
    chain.agent?.agent_id || $("agentId").value,
    ...(chain.revisions || []).map(({ revision }) => revision.revision_id),
    ...(chain.revisions || []).flatMap(({ revision }) => (
      revision.business_endpoints || []
    )).map((endpoint) => endpoint.runtime_path),
  ].join("|");
  if (forceBusinessPath || selectionKey !== businessPathSelectionKey) {
    const inferredPath = businessPathForAgent(chain);
    if (inferredPath) $("businessPath").value = inferredPath;
    businessPathSelectionKey = selectionKey;
  }
  agentStartupIssue = chain.error;
  if (!submitting) {
    $("startButton").disabled = Boolean(agentStartupIssue);
    $("startButton").textContent = chain.agent?.runtime_allocation_mode === "exclusive"
      ? "创建 Route 压测任务"
      : "创建共享压测任务";
  }
  return chain;
}

function updateAgentSelector(cluster) {
  const selector = $("agentId");
  const selected = selector.value || defaultAgentId;
  selector.replaceChildren();
  (cluster.agents || []).forEach((agent) => {
    const option = document.createElement("option");
    option.value = agent.agent_id;
    option.textContent = agentLabel(agent);
    selector.append(option);
  });
  const available = [...selector.options].map((option) => option.value);
  selector.value = available.includes(selected)
    ? selected
    : (available.includes(defaultAgentId) ? defaultAgentId : (available[0] || ""));
  updateAgentChainFields();
}

async function api(path, options = {}) {
  const response = await fetch(path, {
    headers: { "Content-Type": "application/json", ...(options.headers || {}) },
    ...options,
  });
  const text = await response.text();
  let body = {};
  try { body = text ? JSON.parse(text) : {}; }
  catch { throw new Error(`HTTP ${response.status} 返回了非 JSON 响应`); }
  if (!response.ok) {
    const detail = Array.isArray(body.detail)
      ? body.detail.map((item) => item.msg || String(item)).join("；")
      : body.detail;
    throw new Error(detail || `HTTP ${response.status}`);
  }
  return body;
}

function setHealth(ok, text) {
  const health = document.querySelector(".health");
  health.classList.toggle("ok", ok);
  health.classList.toggle("error", !ok);
  $("healthText").textContent = text;
}

function showPage(page, updateHash = true) {
  const selectedPage = [
    "overview", "gateway", "platform", "managers", "workerpools", "agents", "resources", "versions", "tasks", "detail",
  ].includes(page) ? page : "overview";
  activePage = selectedPage;
  document.querySelectorAll("[data-page]").forEach((section) => {
    section.hidden = section.dataset.page !== selectedPage;
  });
  document.querySelectorAll("[data-page-target]").forEach((tab) => {
    const active = tab.dataset.pageTarget === selectedPage;
    tab.classList.toggle("active", active);
    tab.setAttribute("aria-selected", String(active));
  });
  if (updateHash) history.replaceState(null, "", `#${selectedPage}`);
}

function routeTestSummary(route, run) {
  const planned = Number(run.config?.requests_per_route || 0);
  const latestBySequence = new Map();
  (route.requests || []).forEach((sample) => latestBySequence.set(sample.sequence, sample));
  const logicalSamples = [...latestBySequence.values()].sort((left, right) => left.sequence - right.sequence);
  const completed = Math.min(logicalSamples.length, planned || logicalSamples.length);
  const successful = logicalSamples.filter((sample) => sample.status_code >= 200 && sample.status_code < 400);
  const failed = logicalSamples.length - successful.length;
  const latencies = successful.map((sample) => sample.latency_ms).sort((left, right) => left - right);
  const p95Index = Math.max(0, Math.ceil(latencies.length * 0.95) - 1);
  const p95 = latencies.length ? latencies[p95Index] : null;
  const runActive = ["running", "stopping"].includes(run.state);
  let state = "waiting";
  let label = "等待";
  if (route.error) {
    state = "failed";
    label = "失败";
  } else if (planned > 0 && completed >= planned) {
    state = failed ? "failed" : "passed";
    label = failed ? "失败" : "通过";
  } else if (runActive && completed > 0) {
    state = "running";
    label = "压测中";
  } else if (!runActive) {
    state = "failed";
    label = "未完成";
  }
  return { planned, completed, successful: successful.length, failed, p95, state, label };
}

function routeTestResultCell(route, summary) {
  const td = document.createElement("td");
  const result = document.createElement("span");
  const details = document.createElement("details");
  const toggle = document.createElement("summary");
  const overview = document.createElement("p");
  const requests = document.createElement("div");
  td.className = "runtime-test-result";
  result.className = summary.state === "passed"
    ? "ok-text"
    : summary.state === "failed"
      ? "error-text"
      : "pending-text";
  result.textContent = route.error ? `${summary.label} · ${route.error}` : summary.label;
  toggle.textContent = "详情";
  overview.textContent = `成功/失败 ${summary.successful}/${summary.failed} · P95 ${summary.p95 == null ? "—" : `${summary.p95.toFixed(2)} ms`}`;
  requests.className = "runtime-request-details";
  (route.requests || []).forEach((sample) => {
    const item = document.createElement("div");
    const metadata = document.createElement("div");
    metadata.textContent = `#${sample.sequence} · HTTP ${sample.status_code} · ${sample.latency_ms.toFixed(2)} ms${sample.error_code ? ` · ${sample.error_code}` : ""}`;
    item.append(metadata);
    if (sample.response_preview) {
      const preview = document.createElement("pre");
      preview.className = "response-preview";
      preview.textContent = `${sample.response_preview}${sample.response_truncated ? "\n…响应预览已截断" : ""}`;
      item.append(preview);
    }
    requests.append(item);
  });
  if (!route.requests?.length) requests.textContent = "尚无请求记录";
  details.append(toggle, overview, requests);
  td.append(result, details);
  return td;
}

function renderRun(run) {
  currentRun = run;
  $("runStatus").textContent = `${runLabels[run.state] || run.state} · ${run.id.slice(0, 8)}`;
  $("totalRequests").textContent = run.total_requests;
  const statuses = Object.entries(run.status_counts || {}).map(([code, count]) => `${code}: ${count}`).join(" · ");
  $("requestDetail").textContent = `成功 ${run.successful_requests} / 失败 ${run.failed_requests}${statuses ? ` · ${statuses}` : ""}`;
  $("uniqueRoutes").textContent = run.unique_routes;
  $("observedRuntimes").textContent = run.observed_runtimes || (run.state === "completed" ? "无法验证" : "—");
  $("p95Latency").textContent = run.latency_p95_ms == null ? "—" : `${run.latency_p95_ms} ms`;
  $("p99Latency").textContent = run.latency_p99_ms == null ? "—" : `${run.latency_p99_ms} ms`;
  $("throughput").textContent = `${run.throughput_rps} req/s`;
  $("duration").textContent = `运行时间 ${(run.duration_ms / 1000).toFixed(2)} s`;
  $("verificationState").textContent = verificationLabels[run.verification_state] || run.verification_state;
  $("verificationState").className = `state-${run.verification_state}`;
  $("verificationDetail").textContent = run.error || (run.config.route_mode === "direct"
    ? "指定 Runtime 直接请求，不创建 Route"
    : `一对一冲突 ${run.one_to_one_violations}`);
  const active = ["running", "stopping"].includes(run.state);
  $("startButton").disabled = submitting;
  $("stopButton").disabled = !active;
  $("exportButton").disabled = active;

  const checks = $("checkGrid");
  checks.replaceChildren();
  run.checks.forEach((check) => {
    const item = document.createElement("article");
    item.className = `check-item ${check.state}`;
    const title = document.createElement("div");
    const name = document.createElement("strong");
    const badge = document.createElement("span");
    const detail = document.createElement("p");
    name.textContent = check.name;
    badge.textContent = verificationLabels[check.state] || check.state;
    badge.className = "check-badge";
    detail.textContent = check.detail;
    title.append(name, badge);
    item.append(title, detail);
    checks.append(item);
  });
  if (!run.checks.length) checks.append(cellMessage("等待验收结果"));

  const rows = $("routeRows");
  rows.replaceChildren();
  run.routes.forEach((route) => {
    const tr = document.createElement("tr");
    const last = route.requests.at(-1);
    const testSummary = routeTestSummary(route, run);
    const recoveryTimeline = (route.recovery_events || [])
      .map((event) => {
        const runtime = event.runtime_id ? ` · ${shortId(event.runtime_id)}` : "";
        return `${new Date(event.timestamp).toLocaleTimeString()} ${event.state}${runtime}`;
      })
      .join(" → ");
    const lifecycleTimings = [
      ["stop", route.stop_duration_ms],
      ["dormant", route.dormant_duration_ms],
      ["restart", route.restart_duration_ms],
      ["unavailable", route.unavailable_duration_ms],
      ["client wait", route.client_wait_duration_ms],
    ].filter(([, value]) => value != null).map(([name, value]) => `${name} ${value}ms`).join(" · ");
    const creationTimeline = [
      ["请求创建", route.route_create_requested_at],
      ["首次 503", route.first_503_at],
      ["Runtime 分配", route.runtime_assigned_at],
      ["Ready", route.runtime_ready_at],
    ].filter(([, value]) => value).map(([name, value]) => `${name} ${shortTime(value)}`).join(" · ");
    const lifecycleText = route.waiting_for_user_start
      ? "等待用户显式启动"
      : creationTimeline
        ? `${creationTimeline}${route.client_wait_duration_ms != null ? ` · 请求创建耗时 ${route.client_wait_duration_ms}ms` : ""}`
        : route.lifecycle_state
      ? `${route.lifecycle_state}${lifecycleTimings ? ` · ${lifecycleTimings}` : ""}`
      : route.recovery_state
        ? `${route.recovery_state}${recoveryTimeline ? ` · ${recoveryTimeline}` : ""}`
        : "未触发";
    tr.append(
      cell(route.index),
      cell(shortId(route.route_id), "mono", route.route_id),
      cell(shortId(route.runtime_id), "mono", route.runtime_id),
      cell(route.requests.length),
      cell(`${testSummary.completed}/${testSummary.planned || "—"}`),
      cell(route.ready_retries),
      cell(last ? last.status_code : "等待", last?.status_code >= 400 ? "error-text" : ""),
      cell(
        lifecycleText,
        route.lifecycle_state || route.recovery_state
          ? `recovery-state state-${String(route.lifecycle_state || route.recovery_state).toLowerCase()}`
          : "muted-text",
        (route.recovery_events || []).map((event) => event.detail).join("；"),
      ),
      routeTestResultCell(route, testSummary),
    );
    rows.append(tr);
  });
  if (!run.routes.length) rows.append(cellRow("等待任务", 9));
}

function cellMessage(message) {
  const empty = document.createElement("p");
  empty.className = "empty";
  empty.textContent = message;
  return empty;
}

function renderRunList(runs) {
  const rows = $("runRows");
  rows.replaceChildren();
  $("deleteAllRunsButton").disabled = !runs.some((run) => !["running", "stopping"].includes(run.state));
  if (!runs.length) {
    rows.append(cellRow("暂无任务，可从上方随时追加", 7));
    return;
  }
  if (!currentRunId || !runs.some((run) => run.id === currentRunId)) {
    currentRunId = (runs.find((run) => ["running", "stopping"].includes(run.state)) || runs[0]).id;
  }
  runs.forEach((run) => {
    const tr = document.createElement("tr");
    tr.className = `run-row${run.id === currentRunId ? " selected" : ""}`;
    tr.addEventListener("click", async () => {
      currentRunId = run.id;
      renderRunList(runs);
      showPage("detail");
      try { renderRun(await api(`/api/load/tests/${run.id}`)); }
      catch (error) { $("runStatus").textContent = `任务详情失败：${error.message}`; }
    });
    const action = document.createElement("td");
    if (["running", "stopping"].includes(run.state)) {
      const stop = document.createElement("button");
      stop.type = "button";
      stop.className = "secondary tiny";
      stop.textContent = run.state === "stopping" ? "停止中" : "停止";
      stop.disabled = run.state === "stopping";
      stop.addEventListener("click", (event) => {
        event.stopPropagation();
        stopRun(run.id);
      });
      action.append(stop);
    } else {
      const remove = document.createElement("button");
      remove.type = "button";
      remove.className = "danger tiny";
      remove.textContent = "删除";
      remove.addEventListener("click", (event) => {
        event.stopPropagation();
        deleteRun(run);
      });
      action.append(remove);
    }
    tr.append(
      cell(`${run.id.slice(0, 8)} · ${run.config.route_mode === "direct" ? "Runtime" : "Route"}`, "mono"),
      cell(run.config.agent_id, "mono"),
      cell(runLabels[run.state] || run.state, `run-state state-${run.state}`),
      cell(`${run.completed_routes}/${run.config.route_count} ${run.config.route_mode === "direct" ? "Runtime" : "Route"} · ${run.total_requests} 次`),
      cell(`${run.throughput_rps} req/s`),
      cell(new Date(run.created_at).toLocaleTimeString()),
      action,
    );
    rows.append(tr);
  });
}

async function refreshRuns() {
  if (runRefreshInFlight) return;
  runRefreshInFlight = true;
  try {
    const runs = await api("/api/load/tests/summaries");
    renderRunList(runs);
    if (currentRunId) renderRun(await api(`/api/load/tests/${currentRunId}`));
    setHealth(true, "服务正常");
  } catch (error) {
    $("runStatus").textContent = `任务刷新失败：${error.message}`;
    setHealth(false, "服务连接异常");
  } finally {
    runRefreshInFlight = false;
  }
}

async function refreshCluster() {
  if (clusterRefreshInFlight) {
    clusterRefreshPending = true;
    return;
  }
  clusterRefreshInFlight = true;
  const namespace = encodeURIComponent(workerNamespace);
  try {
    if (["overview", "gateway", "managers"].includes(activePage)) {
      return await refreshOverview(activePage, namespace);
    }
    if (["platform", "workerpools", "agents"].includes(activePage)) {
      return await refreshPlatformCluster(namespace);
    }
    const [cluster, config, bulkOperations] = await Promise.all([
      api(`/api/cluster?namespace=${namespace}`),
      api('/api/config'),
      api('/api/runtimes/deletions/operations'),
    ]);
    clusterWriteEnabled = Boolean(config.cluster_write_enabled);
    lifecycleControlsAvailable = Boolean(config.lifecycle_controls_available);
    runtimeUiBaseUrl = config.runtime_ui_base_url || "";
    cluster.bulk_operations = bulkOperations;
    renderCluster(cluster);
    return cluster;
  } catch (error) {
    renderClusterError(error.message);
    return null;
  } finally {
    clusterRefreshInFlight = false;
    if (clusterRefreshPending) {
      clusterRefreshPending = false;
      setTimeout(refreshCluster, 0);
    }
  }
}

function deploymentSummary(deployments) {
  return deployments.map((item) => (
    `${item.role} ${item.ready_replicas}/${item.desired_replicas} 就绪`
  )).join(" · ") || "未发现 Deployment";
}

function overviewCard(title, lines) {
  const card = document.createElement("article");
  card.className = "component-card";
  const heading = document.createElement("h3");
  heading.textContent = title;
  card.append(heading);
  for (const line of lines) {
    const detail = document.createElement("p");
    detail.textContent = line;
    card.append(detail);
  }
  return card;
}

async function refreshOverview(page, namespace) {
  async function update(path, render, statusIds) {
    try {
      const data = await api(path);
      if (activePage === page) render(data);
    } catch (error) {
      if (activePage === page) {
        for (const id of statusIds) $(id).textContent = error.message;
        if (page === "gateway") $("gatewayMetrics").replaceChildren();
        if (page === "managers") $("managerWorkers").replaceChildren();
      }
    }
  }

  const tasks = [];
  if (page === "overview" || page === "gateway") {
    tasks.push(update("/api/overview/gateway", (data) => {
      const status = data.deployment_error || deploymentSummary(data.deployments);
      $("overviewGateway").textContent = status;
      $("gatewayStatus").textContent = status;
      const routes = data.metrics?.routes || [];
      $("gatewayMetricsStatus").textContent = data.metrics_error
        || (routes.length ? "按路由统计，最近 5 分钟"
          : data.metrics ? "当前没有指标样本" : "未配置 Prometheus");
      $("gatewayMetrics").replaceChildren(...routes.map((route) => {
        const rate = route.requests_per_second;
        const errors = route.errors_per_second;
        const errorRate = rate > 0 ? `${((errors ?? 0) / rate * 100).toFixed(2)}%` : "—";
        return overviewCard(route.route, [
          `请求 / 秒 ${rate?.toFixed(2) ?? "—"}`,
          `5xx 错误率 ${errorRate}`,
          `P95 延迟 ${route.p95_latency_ms?.toFixed(1) ?? "—"} ms`,
        ]);
      }));
    }, ["overviewGateway", "gatewayStatus"]));
  }
  if (page === "overview" || page === "managers") {
    tasks.push(update(`/api/overview/managers?namespace=${namespace}`, (data) => {
      const workers = data.workers || [];
      const ready = workers.filter((worker) => worker.manager_state === "ready").length;
      const summary = workers.length ? `${ready}/${workers.length} 个 Manager 就绪` : "未发现 Worker";
      const status = [summary, data.stale ? "缓存数据" : "", data.error].filter(Boolean).join(" · ");
      $("overviewManagers").textContent = status;
      $("managerStatus").textContent = status;
      $("managerWorkers").replaceChildren(...workers.map((worker) => {
        const capacity = worker.manager_state
          ? `${worker.active_runtimes}/${worker.active_runtime_limit} 个活动 Runtime · ${worker.available_runtime_slots} 个可用槽位`
          : "容量接口不可用";
        const card = overviewCard(worker.name, [
          `${worker.worker_pool || "—"} · ${worker.manager_state || "状态未知"}`, capacity,
          worker.manager_inventory_available
            ? `本地 Runtime ${worker.manager_runtime_ids.join("、") || "无"}`
            : "本地 Runtime 清单不可用",
        ]);
        const url = data.admin_urls[worker.name];
        if (url) {
          const link = document.createElement("a");
          link.href = url;
          link.textContent = "打开 Manager 管理页";
          card.append(link);
        }
        return card;
      }));
    }, ["overviewManagers", "managerStatus"]));
  }
  if (page === "overview") {
    tasks.push(update(`/api/cluster/summary?namespace=${namespace}`, (data) => {
      const components = (data.components || []).filter((item) => item.role !== "Gateway");
      $("overviewPlatform").textContent = data.error
        || `${deploymentSummary(components)} · ${data.ready_runtime_count}/${data.runtime_count} 个 Runtime 就绪`;
    }, ["overviewPlatform"]));
  }
  await Promise.all(tasks);
}

function requestResourceConfirmation(titleText, messageText, resourceName, actionText, danger = false) {
  document.querySelector(".resource-dialog")?.remove();
  return new Promise((resolve) => {
    const dialog = document.createElement("dialog");
    const form = document.createElement("form");
    const title = document.createElement("h3");
    const message = document.createElement("p");
    const actions = document.createElement("div");
    const cancel = document.createElement("button");
    const confirm = document.createElement("button");
    let resolved = false;
    dialog.className = "resource-dialog";
    title.textContent = titleText;
    message.textContent = messageText;
    actions.className = "dialog-actions";
    cancel.type = "button";
    cancel.className = "secondary small";
    cancel.textContent = "取消";
    confirm.type = "submit";
    confirm.className = danger ? "danger small" : "small";
    confirm.textContent = actionText;
    actions.append(cancel, confirm);
    form.append(title, message, actions);
    dialog.append(form);
    document.body.append(dialog);
    const finish = (value) => {
      if (resolved) return;
      resolved = true;
      resolve(value);
      dialog.close();
    };
    cancel.addEventListener("click", () => finish(null));
    dialog.addEventListener("close", () => {
      if (!resolved) {
        resolved = true;
        resolve(null);
      }
      dialog.remove();
    });
    form.addEventListener("submit", (event) => {
      event.preventDefault();
      finish(resourceName);
    });
    dialog.showModal();
    confirm.focus();
  });
}
async function pollLifecycleOperation(operation, kind, targetId, targetState) {
  const maxAttempts = 30;
  for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
    await new Promise((resolve) => setTimeout(resolve, 1000));
    const cluster = await refreshCluster();
    if (!cluster) continue;
    const complete = kind === "runtime"
      ? targetState === "Deleted"
        ? !(cluster.runtimes || []).some((runtime) => runtime.runtime_id === targetId)
        : (cluster.runtimes || []).some((runtime) => (
          runtime.runtime_id === targetId
          && runtime.phase === targetState
        ))
      : (cluster.route_bindings || []).some((route) => (
        route.route_id === targetId && route.state === targetState
      ));
    if (complete) {
      $("managementStatus").textContent = `${operation.operation_id} · 完成 · ${targetState}`;
      if (kind === "runtime" && targetState === "Stopped") {
        for (let observation = 0; observation < 10; observation += 1) {
          await new Promise((resolve) => setTimeout(resolve, 1000));
          const observed = await refreshCluster();
          const runtime = observed?.runtimes?.find((item) => item.runtime_id === targetId);
          if (runtime?.phase === "Running") {
            $("managementStatus").textContent = `${operation.operation_id} · 失败：Runtime 被自动恢复为 Running`;
            return;
          }
          $("managementStatus").textContent = `${operation.operation_id} · 已停止 · 稳定观察 ${observation + 1}/10`;
        }
        $("managementStatus").textContent = `${operation.operation_id} · 已停止 · 观察期内未自动恢复`;
      }
      return;
    }
    $("managementStatus").textContent = `${operation.operation_id} · 等待 ${targetState} · ${attempt + 1}/${maxAttempts}`;
  }
  $("managementStatus").textContent = `${operation.operation_id} · 状态未知：等待 ${targetState} 超时，请手动刷新确认`;
}

function renderClusterError(message) {
  $("componentGrid").replaceChildren(cellMessage(`控制面状态不可用：${message}`));
  $("workerPoolConfigGrid").replaceChildren(cellMessage("Worker 配置不可用"));
  $("workerPodManagement").replaceChildren(cellMessage("Worker Pod 配置不可用"));
  $("runtimeManagement").replaceChildren(cellMessage("AgentRuntime 配置不可用"));
  $("managementStatus").textContent = "集群状态不可用，已禁止配置操作。";
  $("agentTree").replaceChildren(cellMessage("Agent 拓扑数据不可用"));
  $("poolTree").replaceChildren(cellMessage("WorkerPool 拓扑数据不可用"));
  $("platformResourceSummary").textContent = "资源汇总不可用";
  $("runtimeStates").textContent = "Runtime 任务状态不可用";
  agentStartupIssue = `集群状态不可用：${message}`;
  $("startButton").disabled = true;
  $("publishAgentButton").disabled = true;
  $("saveTrafficButton").disabled = true;
}

function updatePublishAgentControls(cluster) {
  const poolSelector = $("publishWorkerPool");
  const selectedPool = poolSelector.value;
  poolSelector.replaceChildren();
  (cluster.worker_pools || []).forEach((pool) => {
    const option = document.createElement("option");
    option.value = pool.name;
    option.textContent = pool.name;
    poolSelector.append(option);
  });
  const pools = [...poolSelector.options].map((option) => option.value);
  poolSelector.value = pools.includes(selectedPool)
    ? selectedPool
    : (pools.includes("wp-agent-runtime") ? "wp-agent-runtime" : (pools[0] || ""));

  const specSelector = $("publishRuntimeSpec");
  const selectedSpec = specSelector.value;
  specSelector.replaceChildren();
  (cluster.runtime_specs || [])
    .filter((spec) => !poolSelector.value || spec.worker_pools?.includes(poolSelector.value))
    .forEach((spec) => {
      const option = document.createElement("option");
      option.value = spec.name;
      option.textContent = spec.name;
      specSelector.append(option);
    });
  const specs = [...specSelector.options].map((option) => option.value);
  specSelector.value = specs.includes(selectedSpec)
    ? selectedSpec
    : (specs.includes("agent-runtime-v1") ? "agent-runtime-v1" : (specs[0] || ""));
  $("publishAgentButton").disabled = (
    !clusterWriteEnabled || !lifecycleControlsAvailable || !poolSelector.value || !specSelector.value
  );
  const existingAgent = (cluster.agents || []).find(
    (agent) => agent.agent_id === $("publishAgentId").value.trim(),
  );
  const modeSelector = $("publishRuntimeAllocationMode");
  if (existingAgent) {
    modeSelector.value = existingAgent.runtime_allocation_mode || "shared";
    modeSelector.disabled = true;
    modeSelector.title = "运行模式属于 Agent，发布后不能通过新 Revision 修改";
    if (!$("publishAgentName").value.trim()) {
      $("publishAgentName").value = existingAgent.agent_name || existingAgent.agent_id;
    }
    if (existingAgent.agent_slug) {
      $("publishAgentSlug").value = existingAgent.agent_slug;
      $("publishAgentSlug").disabled = true;
      $("publishAgentSlug").title = "Slug 发布后不可修改";
    } else {
      $("publishAgentSlug").disabled = false;
      $("publishAgentSlug").title = "为旧 Agent 补录 Slug";
    }
  } else {
    modeSelector.disabled = false;
    modeSelector.title = "";
    if ($("publishAgentSlug").disabled) $("publishAgentSlug").value = "";
    $("publishAgentSlug").disabled = false;
    $("publishAgentSlug").title = "";
  }
  updateSuggestedPublishVersion(cluster);
}

function updateSuggestedPublishVersion(cluster) {
  const agentId = $("publishAgentId").value.trim();
  const versions = (cluster.agent_revisions || [])
    .filter((revision) => revision.agent_id === agentId)
    .map((revision) => /^[vV](\d+)$/.exec(String(revision.version || "")))
    .filter(Boolean)
    .map((match) => Number(match[1]));
  const nextVersion = versions.length ? `V${Math.max(...versions) + 1}` : "V1";
  const versionInput = $("publishVersion");
  if (!versionInput.value.trim() || versionInput.value.trim() === suggestedPublishVersion) {
    versionInput.value = nextVersion;
  }
  suggestedPublishVersion = nextVersion;
  updatePublishRevisionId(cluster);
}

function updatePublishRevisionId(cluster = latestCluster) {
  const field = $("publishRevisionId");
  const agentId = $("publishAgentId").value.trim();
  const version = $("publishVersion").value.trim().toUpperCase();
  const revision = (cluster?.agent_revisions || []).find((item) => (
    item.agent_id === agentId && String(item.version || "").toUpperCase() === version
  ));
  field.value = revision?.revision_id || "";
  field.title = revision?.revision_id || "发布成功后由 MagicBox 自动生成";
}

function prepareVersionPublish(agentId = "") {
  const agent = (latestCluster?.agents || []).find((item) => item.agent_id === agentId);
  if (trafficDirty) {
    $("trafficStatus").textContent = "当前灰度配置尚未保存，请先保存或取消";
    return;
  }
  const form = $("publishAgentForm");
  form.reset();
  suggestedPublishVersion = "V1";
  if (agent) {
    $("publishAgentId").value = agent.agent_id;
    $("publishAgentName").value = agent.agent_name || agent.agent_id;
    $("publishAgentSlug").value = agent.agent_slug || "";
  }
  $("publishRevisionId").value = "";
  $("publishAgentStatus").textContent = "尚未发布";
  $("versionPublishDialogTitle").textContent = agent ? "添加版本" : "添加智能体";
  $("versionPublishDialogDescription").textContent = agent
    ? `为 ${fullAgentLabel(agent)} 发布新版本。`
    : "创建智能体并发布首个版本。";
  $("publishAgentButton").textContent = agent ? "发布新版本" : "添加智能体";
  $("versionPublishDialog").dataset.createAgent = String(!agent);
  if (latestCluster) updatePublishAgentControls(latestCluster);
  versionTrafficEditing = false;
  trafficDirty = false;
  if (latestCluster) renderVersionManagement(latestCluster);
  if (!$("versionPublishDialog").open) $("versionPublishDialog").showModal();
  $("publishVersion").focus();
}

function renderVersionManagement(cluster) {
  const agents = [...(cluster.agents || [])].sort((left, right) => (
    agentLabel(left).localeCompare(agentLabel(right), "zh-CN")
  ));
  const availableAgentIds = new Set(agents.map((agent) => agent.agent_id));
  if (!availableAgentIds.has(selectedVersionAgentId)) {
    selectedVersionAgentId = agents[0]?.agent_id || "";
    versionTrafficEditing = false;
    trafficDirty = false;
  }
  const keyword = $("versionAgentSearch").value.trim().toLowerCase();
  const visibleAgents = agents.filter((agent) => (
    !keyword || [agent.agent_id, agent.agent_name, agent.agent_slug]
      .filter(Boolean).join(" ").toLowerCase().includes(keyword)
  ));
  $("versionAgentCount").textContent = keyword
    ? `${visibleAgents.length}/${agents.length} 个`
    : `${agents.length} 个`;
  const agentList = $("versionAgentList");
  agentList.replaceChildren();
  visibleAgents.forEach((agent) => {
    const targets = agent.revisions || [];
    const activeTargets = targets.filter((target) => target.traffic_weight > 0);
    const trafficTotal = targets.reduce((sum, target) => sum + target.traffic_weight, 0);
    const button = document.createElement("button");
    const identity = document.createElement("strong");
    const meta = document.createElement("span");
    const state = document.createElement("span");
    button.type = "button";
    button.className = "version-agent-item";
    button.classList.toggle("active", agent.agent_id === selectedVersionAgentId);
    identity.textContent = agentLabel(agent);
    fullName(identity, agentIdentityText(agent), "Agent 信息");
    state.className = `version-agent-state ${agentLifecycleStatus(agent) === "Online" ? "ok-text" : ""}`;
    state.textContent = agentLifecycleStatus(agent);
    meta.textContent = targets.length
      ? `${targets.length} 个版本 · 上线 ${activeTargets.length} · 流量 ${trafficTotal}% · Runtime ${agent.runtime_count || 0}`
      : "暂无版本 · 可添加第一个版本";
    button.append(identity, state, meta);
    button.addEventListener("click", () => {
      if (trafficDirty && agent.agent_id !== selectedVersionAgentId) {
        $("trafficStatus").textContent = "当前灰度配置尚未保存，请先保存或取消";
        return;
      }
      selectedVersionAgentId = agent.agent_id;
      versionTrafficEditing = false;
      trafficDirty = false;
      renderVersionManagement(cluster);
    });
    agentList.append(button);
  });
  if (!visibleAgents.length) {
    agentList.append(cellMessage(agents.length ? "没有匹配的智能体" : "暂无智能体"));
  }

  const rows = $("versionRows");
  rows.replaceChildren();
  const agentId = selectedVersionAgentId;
  const selectedAgent = (cluster.agents || []).find((agent) => agent.agent_id === agentId);
  const revisions = (cluster.agent_revisions || []).filter((revision) => revision.agent_id === agentId);
  const activeVersions = (selectedAgent?.revisions || []).filter((target) => target.traffic_weight > 0);
  const trafficTotal = activeVersions.reduce((sum, target) => sum + target.traffic_weight, 0);
  $("versionManagementSummary").textContent = selectedAgent
    ? `${fullAgentLabel(selectedAgent)} · ${agentLifecycleStatus(selectedAgent)} · ${revisions.length} 个版本 · 上线 ${activeVersions.length} · 流量 ${trafficTotal}% · 副本 期望 ${selectedAgent.desired_replicas} / 实际 ${selectedAgent.actual_replicas} / 可用 ${selectedAgent.available_replicas}`
    : "暂无智能体";
  $("addAgentVersionButton").disabled = !selectedAgent;
  $("editVersionTrafficButton").disabled = (
    !selectedAgent?.revisions?.length
    || !clusterWriteEnabled
    || !lifecycleControlsAvailable
    || !["Online", "Inactive"].includes(agentLifecycleStatus(selectedAgent))
  );
  const trafficUpdate = selectedAgent?.traffic_update;
  const operationStatus = $("versionTrafficProgress");
  if (trafficUpdate) {
    const phases = { Prewarming: "预热 Runtime", WaitingReady: "等待 Runtime Ready",
      SwitchingRouting: "更新流量目标", ConfirmingRouting: "确认路由", CleaningRuntimes: "旧 Runtime 收尾",
      Complete: "完成", Failed: "失败" };
    operationStatus.textContent = `${trafficUpdate.routing_confirmed ? "新流量已生效 · " : ""}${phases[trafficUpdate.phase] || trafficUpdate.phase}${trafficUpdate.error ? " · " + (phases[trafficUpdate.failed_stage] || trafficUpdate.failed_stage) + ": " + trafficUpdate.error : ""}`;
  } else operationStatus.textContent = "";
  const targets = new Map();
  (cluster.agents || []).forEach((agent) => {
    (agent.revisions || []).forEach((target) => targets.set(target.revision_ref, target));
  });
  const runtimeCounts = new Map();
  (cluster.runtimes || []).forEach((runtime) => {
    if (!runtime.revision_id) return;
    runtimeCounts.set(runtime.revision_id, (runtimeCounts.get(runtime.revision_id) || 0) + 1);
  });
  revisions.forEach((revision) => {
    const target = targets.get(revision.revision_id);
    const agent = selectedAgent;
    const shared = (agent?.runtime_allocation_mode || "shared") === "shared";
    const row = document.createElement("tr");
    row.append(
      cell(displayVersion(revision.version)),
      cell(shared ? "共享" : "独占"),
      cell(shortId(revision.revision_id), "mono", revision.revision_id),
      cell(revision.runtime_spec_ref || "—", "mono"),
      cell(revision.image || "—"),
      cell(revision.lifecycle_state || "—"),
      cell(target ? `${target.traffic_weight}%` : "未挂载"),
      cell(`${revision.desired_replicas} / ${revision.actual_replicas} / ${revision.available_replicas}`),
    );
    rows.append(row);
  });
  if (!rows.children.length) rows.append(cellRow("该智能体暂无版本", 8));
  $("versionReadView").hidden = versionTrafficEditing;
  $("versionTrafficEditor").hidden = !versionTrafficEditing;
  if (versionTrafficEditing && !trafficDirty) renderTrafficRows(cluster);
}

function renderTrafficRows(cluster) {
  const agentId = selectedVersionAgentId;
  const agent = (cluster.agents || []).find((item) => item.agent_id === agentId);
  const rows = $("trafficRows");
  rows.replaceChildren();
  if (!agent) {
    rows.append(cellRow("请选择智能体", 8));
    $("saveTrafficButton").disabled = true;
    return;
  }
  const revisions = new Map((cluster.agent_revisions || [])
    .map((revision) => [revision.revision_id, revision]));
  const runtimeCounts = new Map();
  (cluster.runtimes || []).forEach((runtime) => {
    if (!runtime.revision_id) return;
    runtimeCounts.set(runtime.revision_id, (runtimeCounts.get(runtime.revision_id) || 0) + 1);
  });
  (agent.revisions || []).forEach((target) => {
    const revision = revisions.get(target.revision_ref) || {};
    const row = document.createElement("tr");
    const enabledCell = document.createElement("td");
    const enabled = document.createElement("input");
    enabled.type = "checkbox";
    enabled.checked = target.traffic_weight > 0;
    enabled.disabled = revision.zero_traffic_action === "delete";
    enabled.dataset.revisionEnabled = target.revision_ref;
    const weightCell = document.createElement("td");
    const input = document.createElement("input");
    input.type = "number";
    input.min = "0";
    input.max = "100";
    input.value = target.traffic_weight;
    input.className = "traffic-weight-input";
    input.dataset.revisionId = target.revision_ref;
    input.dataset.version = revision.version || "";
    input.dataset.runtimeReplicas = String(target.replicas || 0);
    const replicasCell = document.createElement("td");
    const replicas = document.createElement("input");
    replicas.type = "number";
    replicas.min = "0";
    replicas.max = "10000";
    replicas.value = String(target.replicas || 0);
    replicas.className = "traffic-weight-input";
    replicas.dataset.revisionReplicas = target.revision_ref;
    replicasCell.append(replicas);
    replicas.addEventListener("input", () => { trafficDirty = true; });
    const actionCell = document.createElement("td");
    const action = document.createElement("select");
    action.dataset.revisionAction = target.revision_ref;
    [["keep", "保持运行"], ["stop", "停止"], ["delete", "删除"]].forEach(([value, label]) => {
      const option = document.createElement("option");
      option.value = value;
      option.textContent = label;
      action.append(option);
    });
    action.value = revision.zero_traffic_action || "keep";
    action.disabled = enabled.checked || action.value === "delete";
    const updateTrafficState = () => {
      trafficDirty = true;
      input.disabled = !enabled.checked;
      action.disabled = enabled.checked || action.value === "delete";
      if (!enabled.checked) input.value = "0";
      const active = [...document.querySelectorAll("#trafficRows [data-revision-enabled]")]
        .filter((item) => item.checked);
      const total = [...document.querySelectorAll("#trafficRows [data-revision-id]")]
        .reduce((sum, item) => sum + Number(item.value || 0), 0);
      const selectedHaveWeight = active.every((checkbox) => Number(document.querySelector(
        `#trafficRows [data-revision-id="${checkbox.dataset.revisionEnabled}"]`,
      )?.value || 0) > 0);
      const valid = active.length > 0 && selectedHaveWeight && total === 100;
      $("trafficStatus").textContent = active.length
        ? `已上线 ${active.length} 个版本，当前流量合计 ${total}%`
        : "至少选择一个上线版本；完整下架请到 Agent 页面操作";
      $("saveTrafficButton").disabled = !valid || !clusterWriteEnabled || !lifecycleControlsAvailable;
    };
    const redistributeSelectedTraffic = () => {
      const selected = [...document.querySelectorAll("#trafficRows [data-revision-enabled]")]
        .filter((item) => item.checked);
      const baseWeight = selected.length ? Math.floor(100 / selected.length) : 0;
      const remainder = selected.length ? 100 % selected.length : 0;
      [...document.querySelectorAll("#trafficRows [data-revision-id]")].forEach((weightInput) => {
        const checkbox = document.querySelector(
          `#trafficRows [data-revision-enabled="${weightInput.dataset.revisionId}"]`,
        );
        if (!checkbox?.checked) weightInput.value = "0";
      });
      selected.forEach((checkbox, index) => {
        const weightInput = document.querySelector(
          `#trafficRows [data-revision-id="${checkbox.dataset.revisionEnabled}"]`,
        );
        if (weightInput) weightInput.value = String(baseWeight + (index < remainder ? 1 : 0));
      });
    };
    enabled.addEventListener("change", () => {
      redistributeSelectedTraffic();
      updateTrafficState();
    });
    input.disabled = !enabled.checked;
    input.addEventListener("input", () => {
      if (input.value !== "" && Number(input.value) === 0) {
        enabled.checked = false;
        redistributeSelectedTraffic();
      }
      updateTrafficState();
    });
    action.addEventListener("change", () => {
      trafficDirty = true;
      updateTrafficState();
    });
    enabledCell.append(enabled);
    weightCell.append(input);
    actionCell.append(action);
    row.append(
      enabledCell,
      cell(displayVersion(revision.version)),
      cell(shortId(target.revision_ref), "mono", target.revision_ref),
      cell(target?.traffic_weight > 0 ? "已上线" : "未上线"),
      cell(runtimeCounts.get(target.revision_ref) || 0),
      weightCell,
      replicasCell,
      actionCell,
    );
    rows.append(row);
  });
  if (!rows.children.length) rows.append(cellRow("该智能体没有版本", 8));
  const total = (agent.revisions || []).reduce((sum, target) => sum + target.traffic_weight, 0);
  $("trafficStatus").textContent = agent.serving_state === "Online"
    ? `Agent 已上线，当前流量合计 ${total}%`
    : "Agent 尚未上线；选择版本并配置 100% 流量后可上线";
  $("saveTrafficButton").disabled = (
    !agent.revisions?.length
    || total !== 100
    || !agent.revisions.some((target) => target.traffic_weight > 0)
    || !clusterWriteEnabled
    || !lifecycleControlsAvailable
  );
}

function renderNodes(cluster) {
  const grid = $("nodeGrid");
  grid.replaceChildren();
  (cluster.nodes || []).forEach((node) => {
    const item = document.createElement("article");
    item.className = `component-card ${node.ready ? "healthy" : "unhealthy"}`;
    const top = document.createElement("div");
    const role = document.createElement("strong");
    const badge = document.createElement("span");
    role.textContent = (node.roles || []).join(" / ") || "worker";
    badge.textContent = !node.ready ? "NotReady" : node.schedulable ? "Ready" : "不可调度";
    badge.className = "component-badge";
    top.append(role, badge);
    const name = document.createElement("b");
    name.textContent = node.name;
    name.title = node.name;
    const usage = document.createElement("small");
    const cpu = node.cpu_usage_millicores == null
      ? `CPU — / ${node.cpu_capacity_millicores}m`
      : `CPU ${node.cpu_usage_millicores}m / ${node.cpu_capacity_millicores}m`;
    const memory = node.memory_usage_bytes == null
      ? `内存 — / ${formatBytes(node.memory_capacity_bytes)}`
      : `内存 ${formatBytes(node.memory_usage_bytes)} / ${formatBytes(node.memory_capacity_bytes)}`;
    usage.textContent = `${node.internal_ip || "无 IP"} · ${cpu} · ${memory}`;
    const resources = document.createElement("small");
    resources.textContent = `Pod ${node.pod_count} · WorkerPod ${node.worker_pod_count} · Runtime ${node.runtime_count} · ${node.kubelet_version || "未知版本"}`;
    item.append(top, name, usage, resources);
    grid.append(item);
  });
  if (!cluster.nodes?.length) grid.append(cellMessage("没有读取到集群 Node"));
}
function renderCluster(cluster) {
  if (cluster.error) {
    renderClusterError(cluster.error);
    return;
  }
  (cluster.agent_revisions || []).forEach((revision) => {
    revision.version = revision.version ? String(revision.version).toUpperCase() : revision.version;
  });
  latestCluster = cluster;
  updatePublishAgentControls(cluster);
  renderVersionManagement(cluster);
  updateAgentSelector(cluster);
  const visibleRuntimeIds = new Set((cluster.runtimes || []).map((runtime) => runtime.runtime_id));
  [...selectedRuntimeIds].forEach((runtimeId) => {
    if (!visibleRuntimeIds.has(runtimeId)) selectedRuntimeIds.delete(runtimeId);
  });
  const componentGrid = $("componentGrid");
  componentGrid.replaceChildren();
  const contextItem = document.createElement("article");
  contextItem.className = `component-card cluster-context-card ${cluster.stale ? "unhealthy" : "healthy"}`;
  const contextTop = document.createElement("div");
  const contextRole = document.createElement("strong");
  const namespaceBadge = document.createElement("span");
  contextRole.textContent = "Context";
  namespaceBadge.textContent = cluster.namespace;
  namespaceBadge.className = "component-badge";
  contextTop.append(contextRole, namespaceBadge);
  const contextName = document.createElement("b");
  contextName.textContent = cluster.context || "未配置";
  contextName.title = contextName.textContent;
  const contextDetail = document.createElement("small");
  contextDetail.textContent = `${new Date(cluster.collected_at).toLocaleTimeString()}${cluster.stale ? ` · 采集暂时失败：${cluster.warning}` : ""}`;
  contextItem.append(contextTop, contextName, contextDetail);
  componentGrid.append(contextItem);
  (cluster.components || []).forEach((component) => {
    const healthy = component.desired_replicas > 0 && component.ready_replicas === component.desired_replicas;
    const item = document.createElement("article");
    item.className = `component-card ${healthy ? "healthy" : "unhealthy"}`;
    const top = document.createElement("div");
    const role = document.createElement("strong");
    const badge = document.createElement("span");
    role.textContent = component.role;
    badge.textContent = healthy ? "健康" : "副本异常";
    badge.className = "component-badge";
    top.append(role, badge);
    const replicas = document.createElement("b");
    replicas.textContent = `${component.ready_replicas}/${component.desired_replicas}`;
    const detail = document.createElement("small");
    detail.textContent = `${component.name} · 可用 ${component.available_replicas} · 已更新 ${component.updated_replicas}`;
    item.append(top, replicas, detail);
    componentGrid.append(item);
  });
  if (!cluster.components?.length) componentGrid.append(cellMessage("没有发现控制面 Deployment"));
  renderNodes(cluster);

  const states = Object.entries(cluster.runtime_states || {}).map(([state, count]) => `${state} ${count}`).join(" · ");
  const agentCount = cluster.agent_count ?? (cluster.agents || []).length;
  const workerCount = cluster.worker_pod_count ?? (cluster.workers || []).length;
  const runtimeCount = cluster.runtime_count ?? (cluster.runtimes || []).length;
  const readyRuntimeCount = cluster.ready_runtime_count
    ?? (cluster.runtimes || []).filter((runtime) => runtime.phase === "Running").length;
  $("platformResourceSummary").textContent = `Agent ${agentCount} · WorkerPod ${workerCount} · Runtime ${runtimeCount} · Ready ${readyRuntimeCount}`;
  $("runtimeStates").textContent = `Runtime 任务状态：${states || "无任务"}`;
  $("routeVisibility").textContent = cluster.route_visibility || "Route 状态范围未知";
  renderWorkerPoolConfigs(cluster);
  renderWorkerPodManagement(cluster);
  renderRuntimeManagement(cluster);
  if (activePage === "workerpools" || activePage === "agents") renderResourceTree(cluster);
  renderBulkOperations(cluster.bulk_operations || []);
  updateRuntimeSelectionControls();
}

function updateRuntimeSelectionControls() {
  document.querySelectorAll("[data-runtime-load-ids]").forEach((groupButton) => {
    const runtimeIds = JSON.parse(groupButton.dataset.runtimeLoadIds || "[]");
    const selectedCount = runtimeIds.filter((runtimeId) => selectedRuntimeIds.has(runtimeId)).length;
    groupButton.textContent = selectedCount ? `批量压测（${selectedCount}）` : "批量压测";
    groupButton.disabled = selectedCount === 0;
  });
  document.querySelectorAll("[data-runtime-select]").forEach((input) => {
    input.checked = selectedRuntimeIds.has(input.dataset.runtimeSelect);
    input.closest(".tree-runtime")?.classList.toggle("selected", input.checked);
  });
}

async function loadSelectedRuntimes(targetRuntimeIds = selectedRuntimeIds) {
  if (!latestCluster || !targetRuntimeIds.size) return;
  const selected = (latestCluster.runtimes || [])
    .filter((runtime) => targetRuntimeIds.has(runtime.runtime_id) && runtimeHasLoadTarget(runtime));
  if (selected.length !== targetRuntimeIds.size) {
    $("managementStatus").textContent = "只能压测 Running 且具有 Agent ID 的 Runtime";
    return;
  }
  const agentIds = [...new Set(selected.map((runtime) => runtime.agent_id))];
  if (agentIds.length !== 1) {
    $("managementStatus").textContent = "一次只能压测同一智能体的 Runtime，请分组选择";
    return;
  }
  openDirectRuntimeLoadDialog(agentIds[0], selected);
}

async function loadRuntimeGroup(runtimes) {
  const runtimeIds = new Set(
    runtimes
      .filter((runtime) => selectedRuntimeIds.has(runtime.runtime_id) && runtimeHasLoadTarget(runtime))
      .map((runtime) => runtime.runtime_id),
  );
  if (!runtimeIds.size) {
    $("managementStatus").textContent = "请先勾选要压测的 Runtime";
    return;
  }
  await loadSelectedRuntimes(runtimeIds);
}

function runtimeHasLoadTarget(runtime) {
  return Boolean(runtime.agent_id && runtime.phase === "Running" && runtimeAgentAllowsServiceOperations(runtime));
}

function textField(labelText, value, type = "text") {
  const label = document.createElement("label");
  const caption = document.createElement("span");
  const input = document.createElement("input");
  caption.className = "dialog-label-text";
  caption.textContent = labelText;
  input.type = type;
  input.value = value;
  input.required = type !== "password";
  if (type === "password") input.autocomplete = "off";
  label.append(caption, input);
  return { label, input };
}

function openDirectRuntimeLoadDialog(agentId, runtimes) {
  document.querySelector(".resource-dialog")?.remove();
  const dialog = document.createElement("dialog");
  const form = document.createElement("form");
  const title = document.createElement("h3");
  const description = document.createElement("p");
  const fields = document.createElement("div");
  const status = document.createElement("p");
  const actions = document.createElement("div");
  const cancel = document.createElement("button");
  const submit = document.createElement("button");
  const gateway = textField("Gateway 地址", $("gatewayUrl").value, "url");
  gateway.input.readOnly = true;
  const path = textField("业务路径", $("businessPath").value);
  const requests = numberField("每 Runtime 请求数", Number($("requestsPerRoute").value), 1, 100);
  const concurrency = numberField("并发数", Number($("concurrency").value), 1, 100);
  const timeout = numberField("请求超时（秒）", Number($("requestTimeout").value), 1, 600);
  const message = textField("测试消息", $("message").value);
  const apiKey = textField("API Key", "", "password");
  apiKey.input.required = true;

  dialog.className = "resource-dialog";
  title.textContent = "指定 Runtime 压测";
  description.textContent = `${agentId} · ${runtimes.length} 个 Runtime：${runtimes.map((item) => shortId(item.runtime_id)).join("、")}`;
  fields.className = "dialog-fields dialog-field-group-grid";
  fields.append(gateway.label, path.label, requests.label, concurrency.label, timeout.label, message.label, apiKey.label);
  status.className = "dialog-status";
  status.textContent = "API Key 仅用于本次批量压测并随业务请求透传，不检查有效性。";
  actions.className = "dialog-actions";
  cancel.type = "button";
  cancel.className = "secondary small";
  cancel.textContent = "取消";
  submit.type = "submit";
  submit.className = "primary small";
  submit.textContent = "创建 Runtime 压测任务";
  actions.append(cancel, submit);
  form.append(title, description, fields, status, actions);
  dialog.append(form);
  document.body.append(dialog);
  cancel.addEventListener("click", () => dialog.close());
  dialog.addEventListener("close", () => dialog.remove());
  dialog.showModal();

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    submit.disabled = true;
    try {
      const key = apiKey.input.value.trim();
      if (!key) throw new Error("请输入 API Key");
      const payload = {
        gateway_url: gateway.input.value,
        agent_id: agentId,
        business_path: path.input.value.trim(),
        route_mode: "direct",
        runtime_ids: runtimes.map((runtime) => runtime.runtime_id),
        route_count: runtimes.length,
        requests_per_route: Number(requests.input.value),
        concurrency: Number(concurrency.input.value),
        request_timeout_seconds: Number(timeout.input.value),
        worker_namespace: workerNamespace,
        message: message.input.value,
      };
      payload.api_key = key;
      const run = await api("/api/load/tests", { method: "POST", body: JSON.stringify(payload) });
      currentRunId = run.id;
      runtimes.forEach((runtime) => selectedRuntimeIds.delete(runtime.runtime_id));
      updateRuntimeSelectionControls();
      dialog.close();
      await refreshRuns();
      showPage("tasks");
      $("runStatus").textContent = `已创建指定 Runtime 压测任务 · ${runtimes.length} 个 Runtime`;
    } catch (error) {
      status.textContent = `创建失败：${error.message}`;
      submit.disabled = false;
    }
  });
}

function numberField(labelText, value, min, max) {
  const label = document.createElement("label");
  const caption = document.createElement("span");
  const input = document.createElement("input");
  caption.className = "dialog-label-text";
  caption.textContent = labelText;
  caption.title = labelText;
  label.append(caption, input);
  input.type = "number";
  input.min = String(min);
  input.max = String(max);
  input.value = String(value);
  input.required = true;
  return { label, input };
}

function workerPoolValue(labelText, value) {
  const item = document.createElement("span");
  const label = document.createElement("small");
  const number = document.createElement("b");
  item.className = "worker-pool-value";
  label.textContent = labelText;
  number.textContent = String(value);
  item.append(label, number);
  return item;
}

function openWorkerPoolDialog(pool) {
  document.querySelector(".resource-dialog")?.remove();
  const dialog = document.createElement("dialog");
  const form = document.createElement("form");
  const title = document.createElement("h3");
  const warning = document.createElement("p");
  const fieldsContainer = document.createElement("div");
  const status = document.createElement("p");
  const actions = document.createElement("div");
  const cancelButton = document.createElement("button");
  const recommendButton = document.createElement("button");
  const saveButton = document.createElement("button");
  const fields = [
    numberField("最小 Worker Pod", pool.min_replicas, 0, 10000),
    numberField("最大 Worker Pod", pool.max_replicas, 1, 10000),
    numberField("单 Pod Runtime 上限", pool.max_runtimes_per_pod, 1, 10000),
    numberField("单 Pod Stream 上限", pool.max_streams_per_pod, 1, 1000000),
    numberField("Manager CPU request (m)", pool.manager_cpu_request_millicores, 0, 1000000),
    numberField("Manager CPU limit (m)", pool.manager_cpu_limit_millicores, 0, 1000000),
    numberField("Manager 内存 request (Mi)", pool.manager_memory_request_mebibytes, 0, 1048576),
    numberField("Manager 内存 limit (Mi)", pool.manager_memory_limit_mebibytes, 0, 1048576),
    numberField("Runtime 启动并发数", pool.max_concurrent_starts, 1, 10000),
    numberField("nginx CPU request (m)", pool.nginx_cpu_request_millicores, 0, 1000000),
    numberField("nginx CPU limit (m)", pool.nginx_cpu_limit_millicores, 0, 1000000),
    numberField("nginx 内存 request (Mi)", pool.nginx_memory_request_mebibytes, 0, 1048576),
    numberField("nginx 内存 limit (Mi)", pool.nginx_memory_limit_mebibytes, 0, 1048576),
  ];
  const fieldGroups = [
    ["Pod 配置", fields.slice(0, 4)],
    ["Manager 配置", fields.slice(4, 9)],
    ["Nginx 配置", fields.slice(9, 13)],
  ];

  dialog.className = "resource-dialog";
  title.textContent = `修改 WorkerPool · ${pool.name}`;
  warning.textContent = "容量、启动并发、CPU 或内存修改会滚动替换 Worker Pod；1 核 CPU 建议启动并发设为 1。运行中 Pod 会先进入 Draining。";
  fieldsContainer.className = "dialog-fields";
  fieldGroups.forEach(([groupTitle, groupFields]) => {
    const group = document.createElement("fieldset");
    const legend = document.createElement("legend");
    const grid = document.createElement("div");
    group.className = "dialog-field-group";
    legend.textContent = groupTitle;
    grid.className = "dialog-field-group-grid";
    grid.append(...groupFields.map((field) => field.label));
    group.append(legend, grid);
    fieldsContainer.append(group);
  });
  status.className = "dialog-status";
  actions.className = "dialog-actions";
  cancelButton.type = "button";
  cancelButton.className = "secondary small";
  cancelButton.textContent = "取消";
  recommendButton.type = "button";
  recommendButton.className = "secondary small";
  recommendButton.textContent = `采用建议值 ${pool.recommended_max_runtimes_per_pod ?? "—"}`;
  recommendButton.disabled = !pool.recommended_max_runtimes_per_pod;
  recommendButton.addEventListener("click", () => {
    fields[2].input.value = String(pool.recommended_max_runtimes_per_pod);
    status.textContent = "已填入建议值；点击确认保存后生效。";
  });
  saveButton.type = "submit";
  saveButton.className = "small";
  saveButton.textContent = "确认保存";
  actions.append(recommendButton, cancelButton, saveButton);
  form.append(title, warning, fieldsContainer, status, actions);
  dialog.append(form);
  document.body.append(dialog);

  cancelButton.addEventListener("click", () => dialog.close());
  dialog.addEventListener("close", () => dialog.remove());
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const values = fields.map((field) => Number(field.input.value));
    if (values[0] > values[1]) {
      status.textContent = "最小 Worker Pod 不能大于最大 Worker Pod。";
      return;
    }
    if (values[5] && values[4] > values[5]) {
      status.textContent = "Manager CPU request 不能大于 CPU limit。";
      return;
    }
    if (values[7] && values[6] > values[7]) {
      status.textContent = "Manager 内存 request 不能大于内存 limit。";
      return;
    }
    if (values[10] && values[9] > values[10]) {
      status.textContent = "nginx CPU request 不能大于 CPU limit。";
      return;
    }
    if (values[12] && values[11] > values[12]) {
      status.textContent = "nginx 内存 request 不能大于内存 limit。";
      return;
    }
    saveButton.disabled = true;
    try {
      const result = await api(`/api/workers/pools/${encodeURIComponent(pool.name)}`, {
        method: "PATCH",
        body: JSON.stringify({
          name: pool.name,
          min_replicas: values[0],
          max_replicas: values[1],
          max_runtimes_per_pod: values[2],
          max_streams_per_pod: values[3],
          max_concurrent_starts: values[8],
          manager_cpu_request_millicores: values[4],
          manager_cpu_limit_millicores: values[5],
          manager_memory_request_mebibytes: values[6],
          manager_memory_limit_mebibytes: values[7],
          nginx_cpu_request_millicores: values[9],
          nginx_cpu_limit_millicores: values[10],
          nginx_memory_request_mebibytes: values[11],
          nginx_memory_limit_mebibytes: values[12],
          confirm_name: pool.name,
        }),
      });
      $("managementStatus").textContent = result.message;
      dialog.close();
      await refreshCluster();
    } catch (error) {
      status.textContent = `保存失败：${error.message}`;
      saveButton.disabled = false;
    }
  });
  dialog.showModal();
  fields[0].input.focus();
}

function renderWorkerPoolConfigs(cluster) {
  const grid = $("workerPoolConfigGrid");
  grid.replaceChildren();
  $("managementStatus").textContent = clusterWriteEnabled
    ? "写操作已启用；点击修改配置后，在弹窗中确认保存。"
    : "写操作未启用。启动 UI 时设置 MBOX_MONITOR_CLUSTER_WRITE_ENABLED=true。";
  const pools = cluster.worker_pools || [];
  pools.forEach((pool) => {
    const panel = document.createElement("div");
    const title = document.createElement("strong");
    const button = document.createElement("button");
    panel.className = "worker-pool-config";
    title.className = "mono";
    title.textContent = pool.name;
    fullName(title, pool.name);
    button.type = "button";
    button.className = "secondary small";
    button.textContent = "调整容量";
    button.disabled = !clusterWriteEnabled;
    button.addEventListener("click", () => openWorkerPoolDialog(pool));
    panel.append(
      title,
      workerPoolValue("最小 Worker Pod", pool.min_replicas),
      workerPoolValue("最大 Worker Pod", pool.max_replicas),
      workerPoolValue("单 Pod Runtime 上限", pool.max_runtimes_per_pod),
      workerPoolValue("单 Pod Stream 上限", pool.max_streams_per_pod),
      workerPoolValue("Manager CPU request", `${pool.manager_cpu_request_millicores}m`),
      workerPoolValue("Manager CPU limit", `${pool.manager_cpu_limit_millicores}m`),
      workerPoolValue("Manager 内存 request", `${pool.manager_memory_request_mebibytes}Mi`),
      workerPoolValue("Manager 内存 limit", `${pool.manager_memory_limit_mebibytes}Mi`),
      workerPoolValue("nginx CPU request", `${pool.nginx_cpu_request_millicores}m`),
      workerPoolValue("nginx CPU limit", `${pool.nginx_cpu_limit_millicores}m`),
      workerPoolValue("nginx 内存 request", `${pool.nginx_memory_request_mebibytes}Mi`),
      workerPoolValue("nginx 内存 limit", `${pool.nginx_memory_limit_mebibytes}Mi`),
      workerPoolValue("配置总上限", pool.configured_runtime_limit),
      workerPoolValue("实测稳定上限", pool.measured_stable_runtime_limit || "待实测"),
      workerPoolValue("当前可用槽位", pool.available_runtime_slots),
      workerPoolValue("建议单 Pod 上限", pool.recommended_max_runtimes_per_pod || "待实测"),
      button,
    );
    grid.append(panel);
  });
  if (!pools.length) grid.append(cellMessage("没有发现 WorkerPool"));
}

async function recreateWorkerPod(worker, namespace) {
  if (worker.runtime_count > 0) {
    $("managementStatus").textContent = `拒绝重建：${worker.name} 仍绑定 ${worker.runtime_count} 个 Runtime。`;
    return;
  }
  const confirmation = await requestResourceConfirmation(
    `重建 Worker Pod · ${worker.name}`,
    "仅允许重建没有绑定 Runtime 的空闲 Pod；Pod 将由 WorkerPool Controller 重新创建。",
    worker.name,
    "确认重建",
    true,
  );
  if (confirmation !== worker.name) {
    $("managementStatus").textContent = "已取消：确认名称不匹配。";
    return;
  }
  try {
    const result = await api(`/api/workers/pods/${encodeURIComponent(worker.name)}/recreate`, {
      method: "POST",
      body: JSON.stringify({
        name: worker.name,
        namespace,
        worker_pool: worker.worker_pool,
        confirm_name: confirmation,
      }),
    });
    $("managementStatus").textContent = result.message;
    await refreshCluster();
  } catch (error) {
    $("managementStatus").textContent = `重建失败：${error.message}`;
  }
}

async function deleteWorkerPodRuntimes(worker, runtimes) {
  if (!runtimes.length) return;
  const confirmation = await requestResourceConfirmation(
    `删除 Worker Pod 下全部 Runtime · ${worker.name}`,
    `将删除 ${runtimes.length} 个 Runtime；关联 Route 会被释放，恢复中的 Runtime 可能被 Platform 拒绝删除。不会删除 Worker Pod。`,
    worker.name,
    "确认批量删除",
    true,
  );
  if (confirmation !== worker.name) return;
  try {
    const result = await api(
      `/api/workers/pods/${encodeURIComponent(worker.name)}/runtimes/deletions`,
      {
        method: "POST",
        body: JSON.stringify({
          worker_pod: worker.name,
          confirm_worker_pod: confirmation,
          confirm_runtime_count: runtimes.length,
        }),
      },
    );
    const succeeded = result.operations?.length || 0;
    const failed = Object.keys(result.failures || {}).length;
    $("managementStatus").textContent = `${worker.name} Runtime 删除：成功 ${succeeded}，失败 ${failed}`;
    await refreshCluster();
  } catch (error) {
    $("managementStatus").textContent = `批量删除失败：${error.message}`;
  }
}

function detailItem(termText, valueText, title = "") {
  const wrapper = document.createElement("div");
  const term = document.createElement("dt");
  const value = document.createElement("dd");
  term.textContent = termText;
  value.textContent = valueText || "—";
  if (title) value.title = title;
  wrapper.append(term, value);
  return wrapper;
}

function resourceCard(kind, name, state) {
  const card = document.createElement("article");
  card.className = "resource-card";
  const heading = document.createElement("div");
  const title = document.createElement("strong");
  const badge = document.createElement("span");
  title.className = "mono";
  title.textContent = name;
  fullName(title, name);
  badge.className = "component-badge";
  badge.textContent = state || kind;
  heading.append(title, badge);
  card.append(heading);
  return card;
}

function renderWorkerPodManagement(cluster) {
  const grid = $("workerPodManagement");
  grid.replaceChildren();
  (cluster.workers || []).forEach((worker) => {
    const card = resourceCard("Worker Pod", worker.name, worker.worker_state || worker.phase);
    const details = document.createElement("dl");
    details.className = "resource-details";
    details.append(
      detailItem("WorkerPool", worker.worker_pool),
      detailItem("Pod UID", shortId(worker.uid), worker.uid),
      detailItem("节点名称", worker.node),
      detailItem("节点 IP", worker.node_ip),
      detailItem("Pod IP", worker.pod_ip),
      detailItem("Ready", worker.ready),
      detailItem("Runtime", `${worker.runtime_count} · ${worker.runtime_ids.join(", ") || "无"}`),
      detailItem("活跃 Agent 进程", worker.active_processes),
      detailItem("Agent 进程重启", worker.agent_process_restarts),
      detailItem("CPU 使用 / 上限", `${formatCpuCores(worker.cpu_usage_millicores)} / ${formatCpuCores(worker.cpu_limit_millicores)}`),
      detailItem("内存使用 / 上限", `${formatBytes(worker.memory_usage_bytes)} / ${formatBytes(worker.memory_limit_bytes)}`),
      detailItem("Runtime 使用 / 上限", `${worker.active_runtimes} / ${worker.active_runtime_limit}`),
      detailItem("Runtime 可用槽位", worker.available_runtime_slots),
      detailItem("启动中 / 等待中", `${worker.starts_in_progress} / ${worker.starts_pending}`),
      detailItem("Manager memory limit", formatBytes(worker.manager_memory_limit_bytes)),
      detailItem("启动时间", worker.started_at ? new Date(worker.started_at).toLocaleString() : "—"),
      detailItem("启动耗时", formatDuration(worker.startup_duration_ms)),
      detailItem("创建时间", worker.created_at ? new Date(worker.created_at).toLocaleString() : "—"),
    );
    card.append(details);
    const containers = document.createElement("div");
    containers.className = "container-config-list";
    (worker.containers || []).forEach((container) => {
      const item = document.createElement("p");
      const requests = Object.entries(container.requests || {}).map(([key, value]) => `${key}=${value}`).join(", ") || "未设置";
      const limits = Object.entries(container.limits || {}).map(([key, value]) => `${key}=${value}`).join(", ") || "未设置";
      item.textContent = `${container.name} · ${container.image || "无镜像"} · ${container.state || "unknown"} · Ready ${container.ready ? "是" : "否"} · 重启 ${container.restart_count} · requests ${requests} · limits ${limits}`;
      containers.append(item);
    });
    if (!worker.containers?.length) containers.append(cellMessage("没有容器配置"));
    card.append(containers);
    const actions = document.createElement("div");
    actions.className = "resource-actions";
    const recreateButton = document.createElement("button");
    recreateButton.type = "button";
    recreateButton.className = "secondary tiny";
    recreateButton.textContent = "空闲重建";
    recreateButton.disabled = !clusterWriteEnabled || worker.runtime_count > 0;
    recreateButton.title = worker.runtime_count > 0 ? "Pod 仍绑定 Runtime" : "删除后由 WorkerPool Controller 重建";
    recreateButton.addEventListener("click", () => recreateWorkerPod(worker, cluster.namespace));
    actions.append(recreateButton);
    card.append(actions);
    grid.append(card);
  });
  if (!cluster.workers?.length) grid.append(cellMessage("没有发现 Worker Pod"));
}

async function manageAgentRuntime(runtime, action) {
  const actionLabel = { start: "启动", stop: "停止", delete: "删除" }[action];
  const ownerWarning = action === "stop"
    ? "MagicBox 会先排空当前请求，再停止 Agent 进程并保留 Runtime 配置。此操作不修改 Agent 的副本目标；停止期间该实例不承接新流量。"
    : action === "delete"
      ? "警告：MagicBox 会先阻止新请求，再立即中断已有请求并删除 Runtime，不等待请求排空。此操作不修改 Agent 的副本目标；共享模式下 MagicBox 可能按目标副本数补建实例。手动删除会使关联 Route 变为 Released，旧 Route 后续返回 410。需要等待已有请求完成时，请使用优雅下架并选择删除 Runtime。"
      : "启动会继续使用原 runtime_id。";
  const confirmation = await requestResourceConfirmation(
    `${actionLabel} AgentRuntime · ${runtime.runtime_id}`,
    ownerWarning,
    runtime.runtime_id,
    `确认${actionLabel}`,
    action === "delete",
  );
  if (confirmation !== runtime.runtime_id) {
    $("managementStatus").textContent = "已取消：确认名称不匹配。";
    return;
  }
  try {
    const result = await api(`/api/runtimes/${encodeURIComponent(runtime.runtime_id)}/actions`, {
      method: "POST",
      body: JSON.stringify({ name: runtime.runtime_id, action, confirm_name: confirmation }),
    });
    $("managementStatus").textContent = `${result.operation_id} · actor ${result.actor} · ${result.phase} · 目标 ${result.target_state}`;
    pollLifecycleOperation(result, "runtime", runtime.runtime_id, result.target_state);
  } catch (error) {
    $("managementStatus").textContent = `${actionLabel}失败：${error.message}`;
  }
}

function renderRuntimeManagement(cluster) {
  const grid = $("runtimeManagement");
  grid.replaceChildren();
  (cluster.runtimes || []).forEach((runtime) => {
    const card = resourceCard("AgentRuntime", runtime.runtime_id, runtime.phase);
    const details = document.createElement("dl");
    details.className = "resource-details";
    details.append(
      detailItem("Agent / 版本", `${runtime.agent_id || "—"} / ${versionForRevisionId(runtime.revision_id, cluster)}`),
      detailItem("期望 / 实际", `${runtime.desired_state || "—"} / ${runtime.phase || "—"}`),
      detailItem("WorkerPool", runtime.worker_pool),
      detailItem("Worker Pod", runtime.worker_pod, runtime.worker_pod_uid),
      detailItem("最近启动时间", runtime.started_at ? new Date(runtime.started_at).toLocaleString() : "—"),
      detailItem("排队耗时", formatDuration(runtime.queue_duration_ms)),
      detailItem("MagicBox 调度耗时", formatDuration(runtime.dispatch_duration_ms)),
      detailItem("Agent 启动耗时", formatDuration(runtime.agent_startup_duration_ms)),
      detailItem("进程重启次数", runtime.restart_count),
      detailItem("调度策略", runtime.placement_policy),
      detailItem("Conditions", runtime.conditions?.join("；") || "无"),
      detailItem("错误", runtime.message || "无"),
      detailItem(
        "Route 恢复",
        runtime.recovery_route_id
          ? `${runtime.recovery_ready ? "RecoveryReady" : "Recovering"} · ${runtime.recovery_route_id} · epoch ${runtime.recovery_binding_epoch ?? "—"}`
          : "未参与",
        runtime.recovery_previous_runtime_id,
      ),
    );
    card.append(details);
    card.append(buildRuntimeActions(runtime));
    grid.append(card);
  });
  if (!cluster.runtimes?.length) grid.append(cellMessage("没有发现 AgentRuntime"));
}

function takeResourceActions(name) {
  const card = [...document.querySelectorAll('.resource-card')]
    .find((item) => item.querySelector('strong')?.textContent === name);
  return card?.querySelector('.resource-actions');
}

function treeSummary(kind, name, meta) {
  const summary = document.createElement("summary");
  const kindLabel = document.createElement("span");
  const resourceName = document.createElement("strong");
  const resourceMeta = document.createElement("span");
  kindLabel.className = "tree-kind";
  kindLabel.textContent = kind;
  resourceName.className = "tree-name mono";
  resourceName.textContent = name;
  fullName(resourceName, name);
  resourceMeta.className = "tree-meta";
  if (Array.isArray(meta)) {
    resourceMeta.classList.add("tree-meta-lines");
    meta.forEach((line) => {
      const item = document.createElement("span");
      item.className = "tree-meta-line";
      const groups = Array.isArray(line) ? line : [line];
      groups.forEach((group) => {
        const metric = document.createElement("span");
        metric.className = "tree-meta-group";
        metric.textContent = group;
        item.append(metric);
      });
      resourceMeta.append(item);
    });
  } else if (meta && typeof meta === "object") {
    resourceMeta.classList.add("tree-meta-groups");
    meta.groups.forEach((group, index) => {
      const item = document.createElement("span");
      item.className = `tree-meta-block tree-meta-block-${index + 1}`;
      item.textContent = group.items.join(" · ");
      resourceMeta.append(item);
    });
    resourceMeta.title = meta.groups
      .map((group) => group.items.join(" · "))
      .join("；");
  } else {
    resourceMeta.textContent = meta;
  }
  summary.append(kindLabel, resourceName, resourceMeta);
  return summary;
}

function renderBulkOperations(operations) {
  const grid = $("bulkOperationGrid");
  grid.replaceChildren();
  operations.forEach((operation) => {
    const card = resourceCard("批量删除", operation.operation_id, operation.phase);
    card.classList.add("bulk-operation-card");
    card.title = `模式 ${operation.mode} · 处理中 ${operation.deleting} · 等待 ${operation.pending} · 耗时 ${operation.delete_duration_ms == null ? "—" : `${operation.delete_duration_ms} ms`}`;
    card.querySelector("strong").textContent = operation.operation_id.length > 15
      ? `${operation.operation_id.slice(0, 10)}…${operation.operation_id.slice(-4)}`
      : operation.operation_id;
    const details = document.createElement("dl");
    details.className = "resource-details";
    details.append(
      detailItem("Agent", operation.agent_id),
      detailItem("进度", `${operation.succeeded} / ${operation.total}`),
      detailItem("失败", operation.failed),
    );
    const actions = document.createElement("div");
    actions.className = "resource-actions";
    const detailButton = document.createElement("button");
    detailButton.type = "button";
    detailButton.className = "secondary tiny";
    detailButton.textContent = "详情";
    detailButton.addEventListener("click", () => openBulkOperationDetails(operation));
    const exportButton = document.createElement("button");
    exportButton.type = "button";
    exportButton.className = "secondary tiny";
    exportButton.textContent = "导出 CSV";
    exportButton.addEventListener("click", () => {
      window.location.href = `/api/runtimes/deletions/operations/${encodeURIComponent(operation.operation_id)}/export.csv`;
    });
    actions.append(detailButton, exportButton);
    if (operation.failed > 0) {
      const retryButton = document.createElement("button");
      retryButton.type = "button";
      retryButton.className = "secondary tiny";
      retryButton.textContent = "重试失败项";
      retryButton.disabled = !clusterWriteEnabled || !lifecycleControlsAvailable;
      retryButton.addEventListener("click", async () => {
        try {
          const current = await api(`/api/agents/${encodeURIComponent(operation.agent_id)}/runtimes/deletions`);
          if (current.operation_id !== operation.operation_id) {
            throw new Error("该记录已不是当前批量删除任务，请刷新后操作当前任务");
          }
          await api(`/api/agents/${encodeURIComponent(operation.agent_id)}/runtimes/deletions:retry`, { method: "POST" });
          await refreshCluster();
        } catch (error) {
          $("managementStatus").textContent = `重试失败：${error.message}`;
        }
      });
      actions.append(retryButton);
    }
    card.append(details, actions);
    grid.append(card);
  });
  if (!operations.length) grid.append(cellMessage("暂无批量删除操作"));
}

function openBulkOperationDetails(operation) {
  document.querySelector(".resource-dialog")?.remove();
  const dialog = document.createElement("dialog");
  const form = document.createElement("form");
  const title = document.createElement("h3");
  const operationId = document.createElement("p");
  const details = document.createElement("dl");
  const actions = document.createElement("div");
  const close = document.createElement("button");
  dialog.className = "resource-dialog";
  title.textContent = "批量删除操作详情";
  operationId.className = "mono";
  operationId.textContent = operation.operation_id;
  details.className = "resource-details";
  details.append(
    detailItem("状态", operation.phase),
    detailItem("Agent", operation.agent_id),
    detailItem("模式", operation.mode),
    detailItem("总数", operation.total),
    detailItem("成功", operation.succeeded),
    detailItem("失败", operation.failed),
    detailItem("处理中", operation.deleting),
    detailItem("等待", operation.pending),
    detailItem("耗时", operation.delete_duration_ms == null ? "—" : `${operation.delete_duration_ms} ms`),
  );
  actions.className = "dialog-actions";
  close.type = "button";
  close.className = "secondary small";
  close.textContent = "关闭";
  close.addEventListener("click", () => dialog.close());
  actions.append(close);
  form.append(title, operationId, details, actions);
  dialog.append(form);
  document.body.append(dialog);
  dialog.addEventListener("close", () => dialog.remove());
  dialog.showModal();
}

async function openRuntimeDeletionDialog(agentId) {
  document.querySelector(".resource-dialog")?.remove();
  let preview;
  try {
    preview = await api(`/api/agents/${encodeURIComponent(agentId)}/runtimes/deletions/preview`, { method: "POST" });
  } catch (error) {
    $("managementStatus").textContent = `批量删除预览失败：${error.message}`;
    return;
  }
  const dialog = document.createElement("dialog");
  const form = document.createElement("form");
  const title = document.createElement("h3");
  const summary = document.createElement("p");
  const modeLabel = document.createElement("label");
  const mode = document.createElement("select");
  const releaseLabel = document.createElement("label");
  const releaseRoutes = document.createElement("input");
  const reason = document.createElement("input");
  const status = document.createElement("p");
  const actions = document.createElement("div");
  const cancel = document.createElement("button");
  const submit = document.createElement("button");
  dialog.className = "resource-dialog";
  form.className = "bulk-delete-form";
  title.textContent = `删除 Agent ${agentId} 的全部 Runtime`;
  const activeRoutes = preview.active_routes || [];
  summary.textContent = `Runtime ${preview.runtime_count} · Pool ${preview.pool_runtime_count} · Route ${preview.route_runtime_count} · 活跃 Route ${activeRoutes.length} · Worker ${Object.keys(preview.worker_counts || {}).length}`;
  mode.innerHTML = '<option value="rebuild">删除 Runtime（保持 Agent 可用）</option><option value="permanent">永久清空并停用 Agent</option>';
  modeLabel.append(document.createTextNode("删除模式"), mode);
  releaseRoutes.type = "checkbox";
  releaseRoutes.checked = false;
  releaseRoutes.disabled = activeRoutes.length === 0;
  releaseLabel.className = "check-option";
  releaseLabel.append(releaseRoutes, document.createTextNode(`确认释放 ${activeRoutes.length} 个活跃 Route；旧 Route 将返回 410`));
  reason.placeholder = "操作原因（可选）";
  status.className = "dialog-status";
  const updateDeletionWarning = () => {
    status.textContent = mode.value === "permanent"
      ? "危险：该操作会把 Agent 改为 Offline + Stopped；之后不能创建压测任务，必须重新启用 Agent。"
      : "删除现有 Runtime，但保持 Agent 可接收新请求；后续请求仍可动态创建 Runtime。";
  };
  updateDeletionWarning();
  mode.addEventListener("change", updateDeletionWarning);
  actions.className = "dialog-actions";
  cancel.type = "button";
  cancel.className = "secondary small";
  cancel.textContent = "取消";
  submit.type = "submit";
  submit.className = "danger small";
  submit.textContent = "确认批量删除";
  actions.append(cancel, submit);
  form.append(title, summary, modeLabel, releaseLabel, reason, status, actions);
  dialog.append(form);
  document.body.append(dialog);
  cancel.addEventListener("click", () => dialog.close());
  dialog.addEventListener("close", () => dialog.remove());
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    if (activeRoutes.length > 0 && !releaseRoutes.checked) {
      status.textContent = "存在活跃 Route，必须明确确认释放。";
      return;
    }
    submit.disabled = true;
    try {
      const operation = await api(`/api/agents/${encodeURIComponent(agentId)}/runtimes/deletions`, {
        method: "POST",
        body: JSON.stringify({
          agent_id: agentId,
          confirm_agent_id: agentId,
          confirm_runtime_count: preview.runtime_count,
          mode: mode.value,
          release_routes: releaseRoutes.checked,
          reason: reason.value,
          idempotency_key: crypto.randomUUID(),
        }),
      });
      status.textContent = `${operation.operation_id} · ${operation.phase} · 0/${operation.total}`;
      dialog.close();
      await refreshCluster();
    } catch (error) {
      status.textContent = `提交失败：${error.message}`;
      submit.disabled = false;
    }
  });
  dialog.showModal();
  submit.focus();
}

function agentDeletionStatus(operation) {
  const phase = operation.phase || "Unknown";
  const runtimes = operation.runtime_count ?? "—";
  const revisions = operation.revision_count ?? "—";
  return `${operation.operation_id || "等待操作 ID"} · ${phase} · Runtime ${runtimes} · Revision ${revisions}`;
}

function agentLifecycleOperationStatus(operation) {
  const active = operation.active_request_count == null ? "未知" : operation.active_request_count;
  const message = operation.message ? ` · ${operation.message}` : "";
  return `${operation.operation_id || "等待操作 ID"} · ${operation.phase || "Pending"} · Runtime ${operation.runtime_count ?? "—"} · Ready ${operation.ready_runtime_count ?? "—"} · 活跃请求 ${active}${message}`;
}

async function pollAgentLifecycleOperation(agentId, operationId, dialog, status, submit, onComplete = null) {
  for (let attempt = 0; attempt < 300; attempt += 1) {
    if (!dialog.isConnected) return;
    await new Promise((resolve) => setTimeout(resolve, 1000));
    try {
      const operation = await api(`/api/agents/${encodeURIComponent(agentId)}/operations`);
      status.textContent = agentLifecycleOperationStatus(operation);
      if (operation.phase === "Complete" || operation.phase === "Failed") {
        submit.disabled = operation.phase === "Complete";
        await refreshCluster();
        if (operation.phase === "Complete" && onComplete) await onComplete();
        return;
      }
    } catch (error) {
      status.textContent = `查询操作进度失败：${error.message}`;
    }
  }
  status.textContent = "操作仍在后台执行，请稍后刷新查看。";
}

async function deleteAgentAfterOffline(agent, dialog, status, retry, submit) {
  status.textContent = "下架完成，正在提交永久删除操作……";
  try {
    const operation = await api(`/api/agents/${encodeURIComponent(agent.agent_id)}`, {
      method: "DELETE",
      body: JSON.stringify({
        agent_id: agent.agent_id,
        confirm_agent_id: agent.agent_id,
        release_routes: true,
      }),
    });
    status.textContent = agentDeletionStatus(operation);
    retry.dataset.operationId = operation.operation_id;
    pollAgentDeletionOperation(agent.agent_id, operation.operation_id, dialog, status, retry, submit);
  } catch (error) {
    status.textContent = `下架已完成，但永久删除提交失败：${error.message}`;
    await refreshCluster();
  }
}

async function refreshPlatformCluster(namespace) {
  const agentQuery = new URLSearchParams({
    namespace: workerNamespace,
    page: String(agentTopologyPage),
    page_size: String(topologyPageSize),
  });
  const workerQuery = new URLSearchParams({
    namespace: workerNamespace,
    page: String(workerTopologyPage),
    page_size: String(topologyPageSize),
  });
  const agentKeyword = $("agentSearch").value.trim();
  const agentState = $("agentStateFilter").value;
  const workerKeyword = $("workerSearch").value.trim();
  const workerState = $("workerStateFilter").value;
  if (agentKeyword) agentQuery.set("keyword", agentKeyword);
  if (agentState) agentQuery.set("status", agentState);
  if (workerKeyword) workerQuery.set("keyword", workerKeyword);
  if (workerState) workerQuery.set("status", workerState);
  const includeAgents = activePage === "agents";
  const includeWorkers = activePage === "workerpools";
  const [summary, agents, workers, config, bulkOperations] = await Promise.all([
    api(`/api/cluster/summary?namespace=${namespace}`),
    includeAgents
      ? api(`/api/agents?${agentQuery}`)
      : Promise.resolve({ items: [], revisions: [], total: 0, page: 1, total_pages: 0 }),
    includeWorkers
      ? api(`/api/workers/pods?${workerQuery}`)
      : Promise.resolve({ items: [], total: 0, page: 1, total_pages: 0 }),
    api("/api/config"),
    activePage === "platform"
      ? api("/api/runtimes/deletions/operations")
      : Promise.resolve([]),
  ]);
  clusterWriteEnabled = Boolean(config.cluster_write_enabled);
  lifecycleControlsAvailable = Boolean(config.lifecycle_controls_available);
  runtimeUiBaseUrl = config.runtime_ui_base_url || "";
  if (includeAgents) {
    agentTopologyPage = Math.min(
      agentTopologyPage,
      Math.max(1, agents.total_pages || 1),
    );
  }
  if (includeWorkers) {
    workerTopologyPage = Math.min(
      workerTopologyPage,
      Math.max(1, workers.total_pages || 1),
    );
  }
  const visibleAgentIds = new Set(agents.items.map((agent) => agent.agent_id));
  const visibleWorkerNames = new Set(workers.items.map((worker) => worker.name));
  await Promise.all([
    ...[...agentTopologyDetails.keys()]
      .filter((agentId) => visibleAgentIds.has(agentId))
      .map(async (agentId) => {
        const detail = await api(
          `/api/agents/${encodeURIComponent(agentId)}/details?namespace=${namespace}`,
        );
        agentTopologyDetails.set(agentId, detail);
      }),
    ...[...workerTopologyRuntimes.keys()]
      .filter((workerName) => visibleWorkerNames.has(workerName))
      .map(async (workerName) => {
        const detail = await api(
          `/api/workers/pods/${encodeURIComponent(workerName)}/runtimes?namespace=${namespace}`,
        );
        workerTopologyRuntimes.set(workerName, detail);
      }),
  ]);
  const agentDetails = [...agentTopologyDetails.entries()]
    .filter(([agentId]) => visibleAgentIds.has(agentId))
    .map(([, detail]) => detail);
  const workerRuntimes = [...workerTopologyRuntimes.entries()]
    .filter(([workerName]) => visibleWorkerNames.has(workerName))
    .flatMap(([, detail]) => detail.items || []);
  const runtimeMap = new Map();
  agentDetails.flatMap((detail) => detail.runtimes || [])
    .concat(workerRuntimes)
    .forEach((runtime) => runtimeMap.set(runtime.runtime_id, runtime));
  const cluster = {
    ...summary,
    agents: agents.items,
    agent_revisions: agents.revisions,
    runtime_specs: [],
    runtimes: [...runtimeMap.values()],
    workers: workers.items,
    route_bindings: agentDetails.flatMap((detail) => detail.route_bindings || []),
    route_visibility: activePage === "platform"
      ? "平台监控仅显示资源汇总，不加载 Route 明细"
      : "当前页面按页展示资源，并在展开后按需加载 Runtime 明细",
    bulk_operations: bulkOperations,
    topology_pagination: {
      agents: { page: agents.page, total: agents.total, total_pages: agents.total_pages },
      workers: { page: workers.page, total: workers.total, total_pages: workers.total_pages },
    },
    loaded_agent_ids: [...agentTopologyDetails.keys()],
    loaded_worker_names: [...workerTopologyRuntimes.keys()],
  };
  renderCluster(cluster);
  return cluster;
}

async function openAgentOfflineDialog(agent, forceOnly = false) {
  document.querySelector(".resource-dialog")?.remove();
  let preview;
  try {
    preview = await api(`/api/agents/${encodeURIComponent(agent.agent_id)}/offline/preview`, { method: "POST" });
  } catch (error) {
    $("managementStatus").textContent = `下架资源预览失败：${error.message}`;
    return;
  }
  const dialog = document.createElement("dialog");
  const form = document.createElement("form");
  const title = document.createElement("h3");
  const previewPanel = document.createElement("div");
  const details = document.createElement("dl");
  const revisionDetails = document.createElement("dl");
  const runtimeDetails = document.createElement("dl");
  const modeLabel = document.createElement("label");
  const mode = document.createElement("select");
  const runtimeLabel = document.createElement("label");
  const runtimeAction = document.createElement("select");
  const agentLabel = document.createElement("label");
  const agentAction = document.createElement("select");
  const graceful = document.createElement("div");
  const timeout = document.createElement("input");
  const timeoutAction = document.createElement("select");
  const reason = document.createElement("input");
  const explanation = document.createElement("p");
  const status = document.createElement("p");
  const actions = document.createElement("div");
  const cancel = document.createElement("button");
  const retry = document.createElement("button");
  const submit = document.createElement("button");
  dialog.className = "resource-dialog";
  form.className = "bulk-delete-form";
  previewPanel.className = "offline-preview-panel";
  title.textContent = `${forceOnly ? "强制继续下架" : "下架智能体"} · ${agent.agent_id}`;
  details.className = "resource-details";
  details.append(
    detailItem("Agent", preview.agent_name || preview.agent_id, preview.agent_id),
    detailItem("Slug", preview.agent_slug || "—"),
    detailItem("WorkerPool", preview.worker_pool_id || "—"),
    detailItem("分配模式", preview.runtime_allocation_mode || "—"),
    detailItem("Runtime", preview.runtime_count),
    detailItem("Ready Runtime", preview.ready_runtime_count),
    detailItem("Revision", (preview.revisions || []).length),
    detailItem("活跃请求", preview.active_request_count == null ? "暂不支持统计" : preview.active_request_count),
  );
  revisionDetails.className = "resource-details offline-preview-list";
  (preview.revisions || []).forEach((revision) => {
    revisionDetails.append(detailItem(
      `Revision ${revision.version || "—"}`,
      `流量 ${revision.traffic_weight}% · 副本 ${revision.runtime_replicas} · Runtime ${revision.runtime_count}/${revision.ready_runtime_count} Ready`,
    ));
  });
  runtimeDetails.className = "resource-details offline-preview-list";
  (preview.runtimes || []).forEach((runtime) => {
    runtimeDetails.append(detailItem(
      shortId(runtime.runtime_id),
      `${runtime.version || "—"} · ${runtime.phase || "Unknown"} · ${runtime.worker_pool_id || "未关联"}/${runtime.worker_pod || "未分配"} · 请求 ${runtime.active_requests ?? "—"}`,
      runtime.runtime_id,
    ));
  });
  previewPanel.append(details, revisionDetails, runtimeDetails);
  mode.innerHTML = '<option value="">请选择下架方式</option><option value="graceful">优雅下架</option><option value="force">强制下架</option>';
  runtimeAction.innerHTML = '<option value="">请选择 Runtime 处理</option><option value="keep">保留运行</option><option value="stop">停止并保留</option><option value="delete">删除 Runtime</option>';
  agentAction.innerHTML = '<option value="">请选择下架后处理</option><option value="keep">保留智能体（可恢复）</option><option value="delete">永久删除智能体（不可恢复）</option>';
  modeLabel.append(document.createTextNode("下架方式（必选）"), mode);
  runtimeLabel.append(document.createTextNode("Runtime 处理（必选）"), runtimeAction);
  agentLabel.append(document.createTextNode("下架后处理（必选）"), agentAction);
  graceful.className = "dialog-fields";
  graceful.hidden = true;
  if (forceOnly) {
    mode.value = "force";
    modeLabel.hidden = true;
  }
  timeout.type = "number";
  timeout.min = "1";
  timeout.max = "86400";
  timeout.placeholder = "等待秒数";
  timeoutAction.innerHTML = '<option value="">超时后请选择</option><option value="fail">停止处理（入口保持关闭）</option><option value="force">转为强制下架</option>';
  graceful.append(timeout, timeoutAction);
  reason.placeholder = "操作原因（可选）";
  explanation.textContent = preview.warning || "下架会先关闭 Agent 路由，Agent 和 Revision 信息仍会保留。";
  status.className = "dialog-status";
  const updatePolicy = () => {
    graceful.hidden = mode.value !== "graceful";
    const deleteAgent = agentAction.value === "delete";
    if (deleteAgent && runtimeAction.dataset.forced !== "true") {
      runtimeAction.dataset.previousValue = runtimeAction.value;
      runtimeAction.dataset.forced = "true";
      runtimeAction.value = "delete";
    } else if (!deleteAgent && runtimeAction.dataset.forced === "true") {
      runtimeAction.value = runtimeAction.dataset.previousValue || "";
      delete runtimeAction.dataset.previousValue;
      delete runtimeAction.dataset.forced;
    }
    runtimeLabel.hidden = deleteAgent;
    const actionText = { keep: "Runtime 继续运行", stop: "Runtime 停止但保留资源标识", delete: "Runtime 删除，恢复时重建" }[runtimeAction.value] || "请选择 Runtime 处理方式";
    const agentText = deleteAgent
      ? "下架完成后将永久删除 Agent 和 Revision，不可恢复"
      : "保留 Agent 和 Revision，可稍后恢复";
    const timeoutText = mode.value === "graceful" && timeoutAction.value === "fail"
      ? "排空超时后入口保持关闭，不执行 Runtime 停止或删除；需强制继续或显式恢复。"
      : "";
    explanation.textContent = `${actionText}；${agentText}。${timeoutText}${preview.active_request_count == null ? "MagicBox 暂不支持统计正在执行的请求。" : `当前活跃请求 ${preview.active_request_count}。`}`;
  };
  mode.addEventListener("change", updatePolicy);
  runtimeAction.addEventListener("change", updatePolicy);
  agentAction.addEventListener("change", updatePolicy);
  timeoutAction.addEventListener("change", updatePolicy);
  actions.className = "dialog-actions";
  cancel.type = "button";
  cancel.className = "secondary small";
  cancel.textContent = "取消";
  retry.type = "button";
  retry.className = "danger small";
  retry.textContent = "重试删除失败项";
  retry.hidden = true;
  submit.type = "submit";
  submit.className = "danger small";
  submit.textContent = forceOnly ? "确认强制继续" : "确认下架";
  actions.append(cancel, retry, submit);
  form.append(title, previewPanel, modeLabel, agentLabel, runtimeLabel, graceful, reason, explanation, status, actions);
  dialog.append(form);
  document.body.append(dialog);
  cancel.addEventListener("click", () => dialog.close());
  dialog.addEventListener("close", () => dialog.remove());
  retry.addEventListener("click", async () => {
    retry.disabled = true;
    try {
      const operation = await api(
        `/api/agents/${encodeURIComponent(agent.agent_id)}/deletions:retry`,
        { method: "POST" },
      );
      status.textContent = agentDeletionStatus(operation);
      retry.hidden = true;
      retry.disabled = false;
      pollAgentDeletionOperation(agent.agent_id, operation.operation_id, dialog, status, retry, submit);
    } catch (error) {
      status.textContent = `重试删除失败：${error.message}`;
      retry.disabled = false;
    }
  });
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    if (!mode.value || !agentAction.value || (agentAction.value === "keep" && !runtimeAction.value)) {
      status.textContent = "必须选择下架方式、下架后处理以及需要保留智能体时的 Runtime 处理方式。";
      return;
    }
    if (mode.value === "graceful" && (!timeout.value || !timeoutAction.value)) {
      status.textContent = "优雅下架必须填写等待时间并选择超时处理。";
      return;
    }
    const deleteAfterOffline = agentAction.value === "delete";
    submit.disabled = true;
    mode.disabled = true;
    agentAction.disabled = true;
    runtimeAction.disabled = true;
    timeout.disabled = true;
    timeoutAction.disabled = true;
    const payload = {
      agent_id: agent.agent_id,
      mode: mode.value,
      runtime_action: runtimeAction.value,
      reason: reason.value,
      inventory_fingerprint: preview.inventory_fingerprint,
    };
    if (mode.value === "graceful") {
      payload.drain_timeout_seconds = Number(timeout.value);
      payload.timeout_action = timeoutAction.value;
    }
    try {
      const operation = await api(`/api/agents/${encodeURIComponent(agent.agent_id)}/offline`, {
        method: "POST", body: JSON.stringify(payload),
      });
      status.textContent = agentLifecycleOperationStatus(operation);
      pollAgentLifecycleOperation(
        agent.agent_id,
        operation.operation_id,
        dialog,
        status,
        submit,
        deleteAfterOffline
          ? () => deleteAgentAfterOffline(agent, dialog, status, retry, submit)
          : null,
      );
    } catch (error) {
      status.textContent = `下架失败：${error.message}`;
      submit.disabled = false;
      mode.disabled = false;
      agentAction.disabled = false;
      runtimeAction.disabled = false;
      timeout.disabled = false;
      timeoutAction.disabled = false;
    }
  });
  dialog.showModal();
  (forceOnly ? agentAction : mode).focus();
}

async function openAgentRestoreDialog(agent) {
  document.querySelector(".resource-dialog")?.remove();
  let resource;
  try {
    resource = await api(`/api/agents/${encodeURIComponent(agent.agent_id)}/lifecycle`);
  } catch (error) {
    $("managementStatus").textContent = `读取恢复资源失败：${error.message}`;
    return;
  }
  const dialog = document.createElement("dialog");
  const form = document.createElement("form");
  const title = document.createElement("h3");
  const details = document.createElement("dl");
  const reason = document.createElement("input");
  const note = document.createElement("p");
  const status = document.createElement("p");
  const actions = document.createElement("div");
  const cancel = document.createElement("button");
  const submit = document.createElement("button");
  dialog.className = "resource-dialog";
  form.className = "bulk-delete-form";
  title.textContent = `恢复智能体 · ${agent.agent_id}`;
  details.className = "resource-details";
  details.append(
    detailItem("当前状态", resource.lifecycle_status || "Unknown"),
    detailItem("恢复版本", resource.active_version || "按下架快照"),
    detailItem("当前 Runtime", resource.runtime_count ?? 0),
    detailItem("Ready Runtime", resource.ready_runtime_count ?? 0),
  );
  reason.placeholder = "操作原因（可选）";
  note.textContent = "MagicBox 将恢复下架前的版本、流量和副本；所有目标 Runtime Ready 后才重新开放路由。";
  status.className = "dialog-status";
  actions.className = "dialog-actions";
  cancel.type = "button";
  cancel.className = "secondary small";
  cancel.textContent = "取消";
  submit.type = "submit";
  submit.className = "primary small";
  submit.textContent = "确认恢复";
  actions.append(cancel, submit);
  form.append(title, details, reason, note, status, actions);
  dialog.append(form);
  document.body.append(dialog);
  cancel.addEventListener("click", () => dialog.close());
  dialog.addEventListener("close", () => dialog.remove());
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    submit.disabled = true;
    try {
      const operation = await api(`/api/agents/${encodeURIComponent(agent.agent_id)}/restore`, {
        method: "POST",
        body: JSON.stringify({ agent_id: agent.agent_id, reason: reason.value }),
      });
      status.textContent = agentLifecycleOperationStatus(operation);
      pollAgentLifecycleOperation(agent.agent_id, operation.operation_id, dialog, status, submit);
    } catch (error) {
      status.textContent = `恢复失败：${error.message}`;
      submit.disabled = false;
    }
  });
  dialog.showModal();
  submit.focus();
}

async function pollAgentDeletionOperation(agentId, operationId, dialog, status, retry, submit) {
  for (let attempt = 0; attempt < 120; attempt += 1) {
    if (!dialog.isConnected) return;
    await new Promise((resolve) => setTimeout(resolve, 1000));
    try {
      const operation = await api(
        `/api/agents/${encodeURIComponent(agentId)}/deletions`,
      );
      status.textContent = agentDeletionStatus(operation);
      if (operation.phase === "Complete" || operation.phase === "AgentAbsent") {
        status.textContent = `${agentDeletionStatus(operation)} · 删除完成`;
        submit.hidden = true;
        retry.hidden = true;
        await refreshCluster();
        return;
      }
      if (operation.phase === "PartialFailed") {
        status.textContent = `${agentDeletionStatus(operation)} · 存在失败资源，请重试`;
        retry.hidden = false;
        return;
      }
    } catch (error) {
      status.textContent = `查询删除进度失败：${error.message}`;
    }
  }
  status.textContent = "删除仍在后台执行，请稍后刷新查看。";
}

function openAgentDeletionDialog(agent, runtimes, cluster) {
  document.querySelector(".resource-dialog")?.remove();
  const dialog = document.createElement("dialog");
  const form = document.createElement("form");
  const title = document.createElement("h3");
  const identity = document.createElement("p");
  const details = document.createElement("dl");
  const warning = document.createElement("p");
  const status = document.createElement("p");
  const actions = document.createElement("div");
  const cancel = document.createElement("button");
  const retry = document.createElement("button");
  const submit = document.createElement("button");
  const runtimeIds = new Set(runtimes.map((runtime) => runtime.runtime_id));
  const routeCount = (cluster.route_bindings || []).filter(
    (route) => route.agent_id === agent.agent_id || runtimeIds.has(route.runtime_id),
  ).length;
  const revisionCount = (cluster.agent_revisions || []).filter(
    (revision) => revision.agent_id === agent.agent_id,
  ).length;

  dialog.className = "resource-dialog";
  form.className = "bulk-delete-form";
  title.textContent = "永久删除智能体";
  identity.className = "mono";
  identity.textContent = agentIdentityText(agent, agent.agent_id);
  details.className = "resource-details";
  details.append(
    detailItem("Runtime", runtimes.length),
    detailItem("活跃 Route", routeCount),
    detailItem("智能体版本", revisionCount),
  );
  warning.className = "agent-delete-warning";
  warning.textContent = "仅允许删除已下架的智能体。确认后将永久删除 Runtime、Revision 和 Agent，操作不能撤销。";
  status.className = "dialog-status";
  actions.className = "dialog-actions";
  cancel.type = "button";
  cancel.className = "secondary small";
  cancel.textContent = "取消";
  retry.type = "button";
  retry.className = "danger small";
  retry.textContent = "重试失败项";
  retry.hidden = true;
  submit.type = "submit";
  submit.className = "danger small";
  submit.textContent = "立即永久删除";
  actions.append(cancel, retry, submit);
  form.append(title, identity, details, warning, status, actions);
  dialog.append(form);
  document.body.append(dialog);

  cancel.addEventListener("click", () => dialog.close());
  dialog.addEventListener("close", () => dialog.remove());
  retry.addEventListener("click", async () => {
    retry.disabled = true;
    try {
      const operationId = retry.dataset.operationId;
      const operation = await api(
        `/api/agents/${encodeURIComponent(agent.agent_id)}/deletions:retry`,
        { method: "POST" },
      );
      status.textContent = agentDeletionStatus(operation);
      retry.hidden = true;
      retry.disabled = false;
      pollAgentDeletionOperation(agent.agent_id, operation.operation_id, dialog, status, retry, submit);
    } catch (error) {
      status.textContent = `重试失败：${error.message}`;
      retry.disabled = false;
    }
  });
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    submit.disabled = true;
    try {
      const operation = await api(`/api/agents/${encodeURIComponent(agent.agent_id)}`, {
        method: "DELETE",
        body: JSON.stringify({
          agent_id: agent.agent_id,
          confirm_agent_id: agent.agent_id,
          release_routes: true,
        }),
      });
      status.textContent = agentDeletionStatus(operation);
      retry.dataset.operationId = operation.operation_id;
      pollAgentDeletionOperation(agent.agent_id, operation.operation_id, dialog, status, retry, submit);
    } catch (error) {
      status.textContent = `删除失败：${error.message}`;
      submit.disabled = false;
    }
  });
  dialog.showModal();
  submit.focus();
}

async function manageAgentServing(agent, runtimes, cluster) {
  const action = agent.serving_state === "Online" ? "offline" : "online";
  const label = action === "online" ? "上线" : "下线";
  const runtimeIds = new Set(runtimes.map((runtime) => runtime.runtime_id));
  const routeCount = (cluster.route_bindings || []).filter(
    (route) => route.agent_id === agent.agent_id || runtimeIds.has(route.runtime_id),
  ).length;
  const message = action === "offline"
    ? "下线后不再接收新 Route；已有 " + routeCount + " 个可见 Route 和 " + runtimes.length + " 个 Runtime 不会自动停止或删除。"
    : "上线后允许新 Route 绑定；现有 " + runtimes.length + " 个 Runtime 的状态不会自动改变。";
  const confirmation = await requestResourceConfirmation(
    label + " Agent · " + agent.agent_id,
    message,
    agent.agent_id,
    "确认" + label,
    action === "offline",
  );
  if (confirmation !== agent.agent_id) return;
  try {
    const result = await api("/api/agents/" + encodeURIComponent(agent.agent_id) + "/serving/actions", {
      method: "POST",
      body: JSON.stringify({
        agent_id: agent.agent_id,
        action,
        confirm_agent_id: agent.agent_id,
      }),
    });
    $("managementStatus").textContent = result.operation_id + " · " + result.target_state + " · " + result.phase;
    await refreshCluster();
  } catch (error) {
    $("managementStatus").textContent = label + "失败：" + error.message;
  }
}
async function manageAgentRuntimes(agentId, runtimes, action) {
  const expectedPhase = action === "start" ? "Stopped" : "Running";
  const targets = runtimes.filter((runtime) => runtime.phase === expectedPhase).map((runtime) => runtime.runtime_id).sort();
  const label = action === "start" ? "批量启动" : "批量停止";
  if (!targets.length) {
    $("managementStatus").textContent = `${agentId} 没有可${label}的 Runtime。`;
    return;
  }
  const preview = targets.length <= 20 ? targets.join("、") : `${targets.slice(0, 20).join("、")} 等 ${targets.length} 个`;
  const confirmation = await requestResourceConfirmation(
    `${label} · ${agentId}`,
    `将影响 ${targets.length} 个 Runtime：${preview}。只处理当前实际状态为 ${expectedPhase} 的 Runtime。`,
    agentId,
    `确认${label}`,
    action === "stop",
  );
  if (confirmation !== agentId) {
    $("managementStatus").textContent = "已取消：Agent ID 不匹配。";
    return;
  }
  try {
    const result = await api(`/api/agents/${encodeURIComponent(agentId)}/runtimes/actions`, {
      method: "POST",
      body: JSON.stringify({
        agent_id: agentId,
        action,
        confirm_agent_id: confirmation,
        confirm_runtime_count: targets.length,
      }),
    });
    const operationIds = result.operations.map((operation) => operation.operation_id).join("、") || "无已接受操作";
    $("managementStatus").textContent = `${result.operation_id} · actor ${result.actor} · ${result.result} · ${operationIds}`;
    await refreshCluster();
  } catch (error) {
    $("managementStatus").textContent = `${label}失败：${error.message}`;
  }
}

function runtimeIsRecoveryProtected(runtimeId) {
  return (latestCluster?.runtimes || []).some(
    (runtime) => !runtime.recovery_ready
      && runtime.recovery_route_id
      && (
        runtime.runtime_id === runtimeId
        || runtime.recovery_previous_runtime_id === runtimeId
      ),
  );
}

function agentLifecycleStatus(agent) {
  return agent?.lifecycle_status || agent?.serving_state || "Unknown";
}

function runtimeAgentAllowsServiceOperations(runtime) {
  const agent = (latestCluster?.agents || []).find((item) => item.agent_id === runtime.agent_id);
  return !agent || agentLifecycleStatus(agent) === "Online";
}

function runtimeAgentAllowsManualActions(runtime) {
  const agent = (latestCluster?.agents || []).find((item) => item.agent_id === runtime.agent_id);
  return !agent || !["Offlining", "Restoring", "Deleting"].includes(agentLifecycleStatus(agent));
}

async function simulateRuntimeCrash(runtime) {
  const confirmed = await requestResourceConfirmation(
    `模拟 Runtime 进程崩溃 · ${runtime.runtime_id}`,
    "将强制终止 Agent Process；desiredState、Runtime ID 和 HOME 保持不变，由 Manager 按重启策略恢复。",
    runtime.runtime_id,
    "模拟崩溃",
    true,
  );
  if (!confirmed) return;
  try {
    const result = await api(
      `/api/runtimes/${encodeURIComponent(runtime.runtime_id)}/faults/process/crash`,
      {
        method: "POST",
        body: JSON.stringify({
          name: runtime.runtime_id,
          confirm_name: runtime.runtime_id,
        }),
      },
    );
    $("managementStatus").textContent = result.message;
    await refreshCluster();
    [1000, 3000, 6000].forEach((delay) => setTimeout(refreshCluster, delay));
  } catch (error) {
    $("managementStatus").textContent = `模拟崩溃失败：${error.message}`;
  }
}

function buildRuntimeActions(runtime) {
  const actions = document.createElement("div");
  actions.className = "resource-actions";
  if (!runtimeAgentAllowsManualActions(runtime)) return actions;
  const availableActions = [];
  if (runtime.phase === "Stopped" && runtimeAgentAllowsServiceOperations(runtime)) {
    availableActions.push(["start", "启动"]);
  }
  if (runtime.phase === "Running") availableActions.push(["stop", "停止"]);
  if (runtime.phase !== "Terminating") availableActions.push(["delete", "删除"]);
  const workers = latestCluster?.workers || [];
  const worker = workers.find((item) => item.name === runtime.worker_pod)
    || workers.find((item) => item.worker_pool === runtime.worker_pool);
  if (runtime.phase === "Running" && runtimeAgentAllowsServiceOperations(runtime)
    && worker?.fault_injection_enabled) {
    const crashButton = document.createElement("button");
    crashButton.type = "button";
    crashButton.className = "danger tiny";
    crashButton.textContent = "模拟崩溃";
    crashButton.disabled = !clusterWriteEnabled;
    crashButton.addEventListener("click", () => simulateRuntimeCrash(runtime));
    actions.append(crashButton);
  }
  availableActions.forEach(([action, label]) => {
    const button = document.createElement("button");
    button.type = "button";
    button.className = action === "delete" ? "danger tiny" : "secondary tiny";
    button.textContent = label;
    const recoveryProtected = runtimeIsRecoveryProtected(runtime.runtime_id)
      && ["stop", "delete"].includes(action);
    button.disabled = !clusterWriteEnabled || !lifecycleControlsAvailable
      || runtime.phase === "Terminating" || recoveryProtected;
    if (recoveryProtected) button.title = "Route 恢复期间禁止停止或删除相关 Runtime";
    button.addEventListener("click", () => manageAgentRuntime(runtime, action));
    actions.append(button);
  });
  return actions;
}

function buildOverflowActionMenu(buttons, label = "更多操作") {
  const container = document.createElement("div");
  const trigger = document.createElement("button");
  const menu = document.createElement("div");
  container.className = "action-overflow";
  trigger.type = "button";
  trigger.className = "secondary tiny action-overflow-trigger";
  trigger.textContent = "…";
  trigger.title = label;
  trigger.setAttribute("aria-label", label);
  trigger.setAttribute("aria-expanded", "false");
  menu.className = "action-overflow-menu";
  menu.hidden = true;
  buttons.forEach((button) => {
    button.classList.add("action-overflow-item");
    button.addEventListener("click", () => {
      menu.hidden = true;
      trigger.setAttribute("aria-expanded", "false");
    });
    menu.append(button);
  });
  trigger.addEventListener("click", (event) => {
    event.preventDefault();
    event.stopPropagation();
    const willOpen = menu.hidden;
    document.querySelectorAll(".action-overflow-menu:not([hidden])").forEach((other) => {
      other.hidden = true;
      other.previousElementSibling?.setAttribute("aria-expanded", "false");
    });
    menu.hidden = !willOpen;
    trigger.setAttribute("aria-expanded", String(willOpen));
    menu.classList.remove("open-up");
    if (willOpen) {
      const menuRect = menu.getBoundingClientRect();
      const triggerRect = trigger.getBoundingClientRect();
      if (menuRect.bottom > window.innerHeight - 8 && triggerRect.top > menuRect.height + 8) {
        menu.classList.add("open-up");
      }
    }
  });
  menu.addEventListener("click", (event) => event.stopPropagation());
  container.append(trigger, menu);
  return container;
}

document.addEventListener("click", () => {
  document.querySelectorAll(".action-overflow-menu:not([hidden])").forEach((menu) => {
    menu.hidden = true;
    menu.previousElementSibling?.setAttribute("aria-expanded", "false");
  });
});
async function loadAgentTopologyDetails(agentId) {
  if (agentTopologyDetails.has(agentId) || loadingAgentDetails.has(agentId)) return;
  loadingAgentDetails.add(agentId);
  try {
    const detail = await api(
      `/api/agents/${encodeURIComponent(agentId)}/details?namespace=${encodeURIComponent(workerNamespace)}`,
    );
    agentTopologyDetails.set(agentId, detail);
    await refreshPlatformCluster(encodeURIComponent(workerNamespace));
  } catch (error) {
    $("managementStatus").textContent = `Agent 明细加载失败：${error.message}`;
  } finally {
    loadingAgentDetails.delete(agentId);
  }
}

async function loadWorkerTopologyRuntimes(workerName) {
  if (workerTopologyRuntimes.has(workerName) || loadingWorkerRuntimes.has(workerName)) return;
  loadingWorkerRuntimes.add(workerName);
  try {
    const detail = await api(
      `/api/workers/pods/${encodeURIComponent(workerName)}/runtimes?namespace=${encodeURIComponent(workerNamespace)}`,
    );
    workerTopologyRuntimes.set(workerName, detail);
    await refreshPlatformCluster(encodeURIComponent(workerNamespace));
  } catch (error) {
    $("managementStatus").textContent = `WorkerPod Runtime 加载失败：${error.message}`;
  } finally {
    loadingWorkerRuntimes.delete(workerName);
  }
}

function renderAgentNodes(cluster, tree, openState) {
  const agents = new Map(
    (cluster.agents || []).map((agent) => [
      agent.agent_id,
      { agent, runtimes: [] },
    ]),
  );
  (cluster.runtimes || []).forEach((runtime) => {
    const agentId = runtime.agent_id || "未知 Agent";
    if (!agents.has(agentId)) agents.set(agentId, { agent: null, runtimes: [] });
    agents.get(agentId).runtimes.push(runtime);
  });
  [...agents.entries()].sort(([left], [right]) => left.localeCompare(right)).forEach(([agentId, entry]) => {
    const { agent, runtimes } = entry;
    const shared = (agent?.runtime_allocation_mode || "shared") === "shared";
    const revisionVersions = new Map((cluster.agent_revisions || [])
      .map((revision) => [revision.revision_id, revision.version || revision.revision_id]));
    const activeTraffic = (agent?.revisions || [])
      .filter((target) => target.traffic_weight > 0)
      .map((target) => `${revisionVersions.get(target.revision_ref) || target.revision_ref} ${target.traffic_weight}%`)
      .join(" / ") || "未上线";
    const node = document.createElement("details");
    const summary = treeSummary(
      "Agent",
      agent ? agentLabel(agent) : agentId,
      {
        groups: [
          {
            items: [
              `Serving ${agent?.serving_state || "Unknown"}`,
              `生命周期 ${agent?.lifecycle_status || (agent?.serving_state === "Online" ? "Online" : "Offline")}`,
              `Runtime ${agent?.runtime_state || "Unknown"}`,
              `模式 ${shared ? "无状态" : "有状态"}`,
              `WorkerPool ${agent?.worker_pool || "未关联"}`,
            ],
          },
          {
            items: [
              `Revision ${agent?.revisions?.length || 0}`,
              `Runtime 实例 ${runtimes.length || agent?.runtime_count || 0}`,
              `Running ${runtimes.length
                ? runtimes.filter((runtime) => runtime.phase === "Running").length
                : agent?.running_runtime_count || 0}`,
              `灰度 ${activeTraffic}`,
            ],
          },
        ],
      },
    );
    renderAgentIdentity(summary.querySelector(".tree-name"), agent, agentId);

    const servingBadge = document.createElement("span");
    const lifecycleStatus = agentLifecycleStatus(agent);
    servingBadge.className = lifecycleStatus === "Online"
      ? "tree-state ok-text"
      : ["Offline", "Failed"].includes(lifecycleStatus)
        ? "tree-state error-text"
        : "tree-state";
    const serviceOperationsAllowed = !agent || lifecycleStatus === "Online";
    const trafficConfigurationAllowed = !agent || serviceOperationsAllowed || lifecycleStatus === "Inactive";
    servingBadge.textContent = lifecycleStatus;
    const metaNode = summary.querySelector(".tree-meta");
    summary.insertBefore(servingBadge, metaNode);
    const actions = document.createElement("div");
    actions.className = "resource-actions";
    const menuItems = [];
    let trafficButton = null;
    if (trafficConfigurationAllowed && agent?.revisions?.length) {
      trafficButton = document.createElement("button");
      trafficButton.type = "button";
      trafficButton.className = "secondary tiny";
      trafficButton.textContent = "灰度配置";
      trafficButton.addEventListener("click", (event) => {
        event.preventDefault();
        event.stopPropagation();
        selectedVersionAgentId = agent.agent_id;
        trafficDirty = false;
        versionTrafficEditing = true;
        renderVersionManagement(cluster);
        showPage("versions");
      });
      menuItems.push(trafficButton);
    }
    const loadButton = document.createElement("button");
    loadButton.type = "button";
    loadButton.className = "secondary tiny";
    loadButton.textContent = "批量压测";
    loadButton.dataset.runtimeLoadIds = JSON.stringify(
      runtimes.filter((runtime) => runtimeHasLoadTarget(runtime)).map((runtime) => runtime.runtime_id),
    );
    loadButton.disabled = true;
    loadButton.addEventListener("click", (event) => {
      event.preventDefault();
      event.stopPropagation();
      loadRuntimeGroup(runtimes);
    });
    menuItems.push(loadButton);
    [["start", "批量启动"], ["stop", "批量停止"]].forEach(([action, label]) => {
      const actionButton = document.createElement("button");
      const expectedPhase = action === "start" ? "Stopped" : "Running";
      actionButton.type = "button";
      actionButton.className = "secondary tiny";
      actionButton.textContent = label;
      actionButton.disabled = !clusterWriteEnabled || !lifecycleControlsAvailable
        || agentId === "未知 Agent" || !runtimes.some((runtime) => runtime.phase === expectedPhase);
      actionButton.addEventListener("click", (event) => {
        event.preventDefault();
        event.stopPropagation();
        manageAgentRuntimes(agentId, runtimes, action);
      });
      menuItems.push(actionButton);
    });
    const runtimeDeleteButton = document.createElement("button");
    node.className = "tree-node tree-agent";
    node.dataset.treeKey = `agent:${agentId}`;
    node.open = openState.get(node.dataset.treeKey) ?? false;
    runtimeDeleteButton.type = "button";
    runtimeDeleteButton.className = "danger tiny";
    runtimeDeleteButton.textContent = "删除全部 Runtime";
    runtimeDeleteButton.disabled = !clusterWriteEnabled || !lifecycleControlsAvailable || agentId === "未知 Agent";
    runtimeDeleteButton.addEventListener("click", (event) => {
      event.preventDefault();
      event.stopPropagation();
      openRuntimeDeletionDialog(agentId);
    });
    runtimeDeleteButton.disabled = runtimeDeleteButton.disabled || runtimes.length === 0;
    menuItems.push(runtimeDeleteButton);
    if (!serviceOperationsAllowed) {
      menuItems.length = 0;
      if (trafficButton) menuItems.push(trafficButton);
    }
    if (agent && lifecycleStatus === "Offline") {
      const agentDeleteButton = document.createElement("button");
      agentDeleteButton.type = "button";
      agentDeleteButton.className = "danger tiny";
      agentDeleteButton.textContent = "永久删除智能体";
      agentDeleteButton.disabled = !clusterWriteEnabled || !lifecycleControlsAvailable;
      agentDeleteButton.addEventListener("click", (event) => {
        event.preventDefault();
        event.stopPropagation();
        openAgentDeletionDialog(agent, runtimes, cluster);
      });
      menuItems.push(agentDeleteButton);
    }
    if (agent && lifecycleStatus === "Failed") {
      const forceOfflineButton = document.createElement("button");
      forceOfflineButton.type = "button";
      forceOfflineButton.className = "danger tiny";
      forceOfflineButton.textContent = "强制继续下架";
      forceOfflineButton.disabled = !clusterWriteEnabled || !lifecycleControlsAvailable;
      forceOfflineButton.addEventListener("click", (event) => {
        event.preventDefault();
        event.stopPropagation();
        openAgentOfflineDialog(agent, true);
      });
      actions.append(forceOfflineButton);
      if (agent.restorable) {
        const failedRestoreButton = document.createElement("button");
        failedRestoreButton.type = "button";
        failedRestoreButton.className = "primary tiny";
        failedRestoreButton.textContent = "显式恢复";
        failedRestoreButton.disabled = !clusterWriteEnabled || !lifecycleControlsAvailable;
        failedRestoreButton.addEventListener("click", (event) => {
          event.preventDefault();
          event.stopPropagation();
          openAgentRestoreDialog(agent);
        });
        actions.append(failedRestoreButton);
      }
    } else if (agent && (
      lifecycleStatus === "Online" ||
      lifecycleStatus === "Inactive" ||
      (lifecycleStatus === "Offline" && agent.restorable) ||
      ["Offlining", "Restoring", "Deleting"].includes(lifecycleStatus)
    )) {
      const lifecycleButton = document.createElement("button");
      lifecycleButton.type = "button";
      const canOffline = lifecycleStatus === "Online" || lifecycleStatus === "Inactive";
      lifecycleButton.className = canOffline ? "danger tiny" : "primary tiny";
      lifecycleButton.textContent = canOffline ? "下架" : lifecycleStatus === "Offline" && agent.restorable ? "恢复" : "处理中";
      lifecycleButton.disabled = !clusterWriteEnabled || !lifecycleControlsAvailable ||
        (!canOffline && !(lifecycleStatus === "Offline" && agent.restorable));
      lifecycleButton.addEventListener("click", (event) => {
        event.preventDefault();
        event.stopPropagation();
        if (canOffline) openAgentOfflineDialog(agent);
        if (lifecycleStatus === "Offline" && agent.restorable) openAgentRestoreDialog(agent);
      });
      actions.append(lifecycleButton);
    }
    if (menuItems.length) actions.append(buildOverflowActionMenu(menuItems, `Agent ${agentId} 操作`));
    summary.append(actions);
    node.append(summary);
    const runtimeChildren = document.createElement("div");
    runtimeChildren.className = "tree-children";
    const populateRuntimeChildren = () => {
      if (runtimeChildren.childElementCount) return;
      runtimes
        .slice()
        .sort((left, right) => left.runtime_id.localeCompare(right.runtime_id))
        .forEach((runtime) => {
          const routes = (cluster.route_bindings || [])
            .filter((route) => route.runtime_id === runtime.runtime_id);
          runtimeChildren.append(runtimeLeaf(runtime, routes, true));
        });
      if (!runtimes.length) runtimeChildren.append(cellMessage("没有 Runtime"));
    };
    if (node.open) populateRuntimeChildren();
    node.addEventListener("toggle", () => {
      if (!node.open) return;
      if (cluster.topology_pagination && !(cluster.loaded_agent_ids || []).includes(agentId)) {
        loadAgentTopologyDetails(agentId);
        return;
      }
      populateRuntimeChildren();
    });
    node.append(runtimeChildren);
    tree.append(node);
  });
}

async function manageRoute(route, action, runtime) {
  const labels = { dormant: "休眠", wake: "恢复访问", release: "释放" };
  if (action === "wake" && (runtime?.desired_state !== "Running" || runtime?.phase !== "Running")) {
    $("managementStatus").textContent = `请先显式启动 Runtime ${route.runtime_id}`;
    return;
  }
  const confirmation = await requestResourceConfirmation(
    `${labels[action]} Route · ${route.route_id}`,
    action === "release"
      ? "释放后旧 Route 返回 410 route_released，不能恢复旧绑定。"
      : action === "dormant"
        ? "休眠保留 Route ID 与 Runtime ID 的双向绑定。"
        : "恢复访问继续使用原 Route ID 和原 Runtime ID；此操作不会启动 Runtime。",
    route.route_id,
    `确认${labels[action]}`,
    action === "release",
  );
  if (confirmation !== route.route_id) {
    $("managementStatus").textContent = "已取消：Route ID 不匹配。";
    return;
  }
  try {
    const result = await api(`/api/routes/${encodeURIComponent(route.route_id)}/actions`, {
      method: "POST",
      body: JSON.stringify({
        route_id: route.route_id,
        action,
        confirm_route_id: confirmation,
      }),
    });
    $("managementStatus").textContent = `${result.operation_id} · actor ${result.actor} · ${result.phase} · 目标 ${result.target_state}`;
    pollLifecycleOperation(result, "route", route.route_id, result.target_state);
  } catch (error) {
    $("managementStatus").textContent = `${labels[action]}失败：${error.message}`;
  }
}

function routeLeaf(route, runtime) {
  const item = document.createElement("div");
  const kind = document.createElement("span");
  const name = document.createElement("strong");
  const state = document.createElement("span");
  const meta = document.createElement("small");
  const actions = document.createElement("div");
  item.className = "tree-route";
  kind.className = "tree-kind";
  kind.textContent = "Route";
  name.className = "mono";
  name.textContent = shortId(route.route_id);
  name.title = route.route_id;
  state.className = `tree-state state-${String(route.state).toLowerCase()}`;
  state.textContent = route.state;
  const timings = [
    ["停止", route.stop_duration_ms],
    ["休眠", route.dormant_duration_ms],
    ["重启", route.restart_duration_ms],
    ["不可用", route.unavailable_duration_ms],
    ["客户端等待", route.client_wait_duration_ms],
  ].filter(([, value]) => value != null).map(([label, value]) => `${label} ${value}ms`);
  meta.textContent = `epoch ${route.binding_epoch} · 版本 ${versionForRevisionId(route.revision_id)}${timings.length ? ` · ${timings.join(" · ")}` : ""}`;
  actions.className = "resource-actions";
  const routeActions = runtime && !runtimeAgentAllowsServiceOperations(runtime)
    ? []
    : route.state === "Active"
    ? [["dormant", "休眠"], ["release", "释放"]]
    : route.state === "Dormant"
      ? [["wake", "恢复访问"], ["release", "释放"]]
      : [];
  routeActions.forEach(([action, label]) => {
    const button = document.createElement("button");
    button.type = "button";
    button.className = action === "release" ? "danger tiny" : "secondary tiny";
    button.textContent = label;
    button.disabled = !clusterWriteEnabled || !lifecycleControlsAvailable;
    if (action === "wake" && (runtime?.desired_state !== "Running" || runtime?.phase !== "Running")) {
      button.disabled = true;
      button.title = `请先显式启动 Runtime ${route.runtime_id}`;
    }
    button.addEventListener("click", () => manageRoute(route, action, runtime));
    actions.append(button);
  });
  if (route.state === "Released") {
    meta.textContent += " · 410 route_released · 不可恢复旧绑定";
  }
  item.append(kind, name, state, meta, actions);
  return item;
}

function runtimeLeaf(runtime, routes = [], showPlacement = false) {
  const branch = document.createElement("details");
  const item = document.createElement("summary");
  branch.className = "tree-runtime-branch";
  branch.classList.toggle("agent-runtime-branch", showPlacement);
  item.className = "tree-runtime";
  branch.open = expandedRuntimeIds.has(runtime.runtime_id);
  branch.addEventListener("toggle", () => {
    if (branch.open) expandedRuntimeIds.add(runtime.runtime_id);
    else expandedRuntimeIds.delete(runtime.runtime_id);
  });
  const kind = document.createElement("span");
  const name = document.createElement("strong");
  const phase = document.createElement("span");
  const meta = document.createElement("small");
  const selector = document.createElement("input");
  kind.className = "tree-kind";
  selector.type = "checkbox";
  selector.dataset.runtimeSelect = runtime.runtime_id;
  selector.checked = selectedRuntimeIds.has(runtime.runtime_id);
  selector.disabled = !runtimeAgentAllowsServiceOperations(runtime);
  if (selector.disabled) {
    selectedRuntimeIds.delete(runtime.runtime_id);
    selector.checked = false;
    selector.title = "Agent 已下架，不能执行 Runtime 操作";
  }
  selector.setAttribute("aria-label", `选择 Runtime ${runtime.runtime_id}`);
  selector.addEventListener("click", (event) => event.stopPropagation());
  selector.addEventListener("change", () => {
    if (selector.checked) selectedRuntimeIds.add(runtime.runtime_id);
    else selectedRuntimeIds.delete(runtime.runtime_id);
    updateRuntimeSelectionControls();
  });
  if (showPlacement) {
    kind.replaceChildren(selector, document.createTextNode("Runtime"));
    item.classList.toggle("selected", selector.checked);
  } else {
    kind.textContent = "Runtime";
  }
  name.className = "mono";
  name.textContent = runtime.runtime_id;
  fullName(name, runtime.runtime_id);
  phase.className = runtimeStateClass(runtime.phase);
  phase.textContent = runtime.phase || "Unknown";
  const started = document.createElement("span");
  started.className = "runtime-startup";
  started.textContent = formatStartTime(runtime.started_at || runtime.created_at);
  started.textContent += ` · ${formatRuntimeStartup(runtime)}`;
  started.title = runtime.started_at
    ? `最近启动时间 ${new Date(runtime.started_at).toLocaleString()} · 排队 ${formatDuration(runtime.queue_duration_ms)} · MagicBox 调度 ${formatDuration(runtime.dispatch_duration_ms)} · Agent 启动 ${formatDuration(runtime.agent_startup_duration_ms)} · 进程重启 ${runtime.restart_count}`
    : "最近启动时间不可用";
  const version = document.createElement("span");
  const nodeIp = document.createElement("span");
  const activeRequests = document.createElement("span");
  const revision = (latestCluster?.agent_revisions || []).find(
    (item) => item.revision_id === runtime.revision_id,
  );
  version.className = "runtime-version";
  version.textContent = revision?.version || "—";
  version.title = revision?.version ? `版本 ${revision.version}` : "未关联版本";
  nodeIp.className = "runtime-node-ip mono";
  nodeIp.textContent = runtime.node_ip || "—";
  nodeIp.title = runtime.node_ip ? `节点 IP：${runtime.node_ip}` : "节点 IP 不可用";
  activeRequests.className = "runtime-active-requests";
  activeRequests.textContent = `请求 ${runtime.active_requests || 0}`;
  activeRequests.title = runtime.accepting_requests
    ? "正在接收新请求"
    : "已停止接收新请求";
  meta.classList.add("runtime-placement");
  const context = document.createElement("span");
  const runtimeAgentRecord = (latestCluster?.agents || []).find(
    (agent) => agent.agent_id === runtime.agent_id,
  ) || {
    agent_id: runtime.agent_id,
    agent_name: runtime.agent_name,
    agent_slug: runtime.agent_slug,
  };
  const runtimeAgent = agentIdentityText(runtimeAgentRecord, runtime.agent_id);
  const runtimeAgentLabel = agentLabel(runtimeAgentRecord || { agent_id: runtime.agent_id });
  context.className = "runtime-agent-id";
  if (showPlacement) {
    context.textContent = `${runtime.worker_pool || "未关联"} · ${runtime.worker_pod || "未分配"}`;
    context.title = `WorkerPool：${runtime.worker_pool || "未关联"} · WorkerPod：${runtime.worker_pod || "未分配"}`;
    meta.append(started, version, nodeIp, activeRequests, context);
  } else {
    context.textContent = runtimeAgentLabel;
    fullName(context, runtimeAgent, "Agent 信息");
    meta.append(started, version, activeRequests, context);
  }
  item.append(kind, name, phase, meta);
  const actions = buildRuntimeActions(runtime);
  actions.addEventListener("click", (event) => event.stopPropagation());
  item.append(actions);
  branch.append(item);

  const detail = document.createElement("div");
  const fields = document.createElement("dl");
  detail.className = "runtime-details";
  fields.className = "runtime-detail-grid";
  const detailFields = [
    ["Agent", runtimeAgent],
    ["版本", revision?.version || "—"],
    ["期望状态", runtime.desired_state],
    ["接收新请求", runtime.accepting_requests ? "是" : "否"],
    ["当前请求", runtime.active_requests || 0],
    ["开始排空", runtime.drain_started_at ? new Date(runtime.drain_started_at).toLocaleString() : "—"],
    ["分配模式", runtime.allocation_mode],
    ["调度策略", runtime.placement_policy],
    ["WorkerPool", runtime.worker_pool],
    ["Worker Pod", runtime.worker_pod],
    ["节点名称", runtime.node_name],
    ["节点 IP", runtime.node_ip],
    ["Pod IP", runtime.pod_ip],
    ["创建时间", runtime.created_at ? new Date(runtime.created_at).toLocaleString() : "—"],
    ["进程重启次数", runtime.restart_count || 0],
    [`Route ID（${routes.length}）`, routes.map((route) => route.route_id).join("、") || "无"],
    ["恢复 Route", runtime.recovery_route_id],
    ["Conditions", runtime.conditions?.join("；") || "无"],
    ["错误信息", runtime.message || runtime.reason || "无"],
  ];
  detailFields.forEach(
    ([label, value]) => fields.append(detailItem(label, value, String(value || ""))),
  );
  detail.append(fields);

  const uiUrl = runtimeUiUrl(runtime);
  const address = document.createElement("div");
  const addressLabel = document.createElement("span");
  address.className = "runtime-ui-address";
  addressLabel.textContent = "Runtime UI";
  if (uiUrl) {
    const value = document.createElement("code");
    const open = document.createElement("a");
    value.textContent = uiUrl;
    fullName(value, uiUrl, "Runtime UI 地址");
    open.href = uiUrl;
    open.target = "_blank";
    open.rel = "noopener noreferrer";
    open.textContent = "打开";
    open.addEventListener("click", (event) => event.stopPropagation());
    address.append(addressLabel, value, open);
  } else {
    const unavailable = document.createElement("span");
    unavailable.textContent = "地址配置不可用";
    address.append(addressLabel, unavailable);
  }
  detail.append(address);
  branch.append(detail);
  return branch;
}

function renderResourceTree(cluster) {
  const agentTree = $("agentTree");
  const poolTree = $("poolTree");
  const openState = new Map(
    [...document.querySelectorAll("#agentTree details[data-tree-key], #poolTree details[data-tree-key]")]
      .map((node) => [node.dataset.treeKey, node.open]),
  );
  agentTree.replaceChildren();
  poolTree.replaceChildren();
  const serverAgentPage = cluster.topology_pagination?.agents;
  let visibleAgents;
  let agentPages;
  let agentTotal;
  if (serverAgentPage) {
    visibleAgents = cluster.agents || [];
    agentPages = Math.max(1, serverAgentPage.total_pages || 1);
    agentTotal = serverAgentPage.total;
    agentTopologyPage = Math.min(agentTopologyPage, agentPages);
  } else {
    const agentKeyword = $("agentSearch").value.trim().toLowerCase();
    const agentState = $("agentStateFilter").value.toLowerCase();
    const filteredAgents = (cluster.agents || []).filter((agent) => {
      const identity = [agent.agent_id, agent.agent_name, agent.agent_slug]
        .filter(Boolean).join(" ").toLowerCase();
      const state = agentLifecycleStatus(agent).toLowerCase();
      return (!agentKeyword || identity.includes(agentKeyword))
        && (!agentState || state === agentState);
    });
    agentPages = Math.max(1, Math.ceil(filteredAgents.length / topologyPageSize));
    agentTopologyPage = Math.min(agentTopologyPage, agentPages);
    const agentStart = (agentTopologyPage - 1) * topologyPageSize;
    visibleAgents = filteredAgents.slice(agentStart, agentStart + topologyPageSize);
    agentTotal = filteredAgents.length;
  }
  const visibleAgentIds = new Set(visibleAgents.map((agent) => agent.agent_id));
  const agentCluster = {
    ...cluster,
    agents: visibleAgents,
    agent_revisions: (cluster.agent_revisions || [])
      .filter((revision) => visibleAgentIds.has(revision.agent_id)),
    runtimes: (cluster.runtimes || [])
      .filter((runtime) => visibleAgentIds.has(runtime.agent_id)),
  };
  $("agentPageInfo").textContent = `第 ${agentTopologyPage}/${agentPages} 页 · 共 ${agentTotal} 个`;
  $("agentPrevPage").disabled = agentTopologyPage <= 1;
  $("agentNextPage").disabled = agentTopologyPage >= agentPages;
  renderAgentNodes(agentCluster, agentTree, openState);
  const serverWorkerPage = cluster.topology_pagination?.workers;
  let visibleWorkers;
  let workerPages;
  let workerTotal;
  if (serverWorkerPage) {
    visibleWorkers = cluster.workers || [];
    workerPages = Math.max(1, serverWorkerPage.total_pages || 1);
    workerTotal = serverWorkerPage.total;
    workerTopologyPage = Math.min(workerTopologyPage, workerPages);
  } else {
    const workerKeyword = $("workerSearch").value.trim().toLowerCase();
    const workerState = $("workerStateFilter").value.toLowerCase();
    const filteredWorkers = (cluster.workers || []).filter((worker) => {
      const identity = [worker.name, worker.node, worker.pod_ip]
        .filter(Boolean).join(" ").toLowerCase();
      const state = (worker.worker_state || worker.phase || worker.ready || "Unknown").toLowerCase();
      return (!workerKeyword || identity.includes(workerKeyword))
        && (!workerState || state === workerState);
    });
    workerPages = Math.max(1, Math.ceil(filteredWorkers.length / topologyPageSize));
    workerTopologyPage = Math.min(workerTopologyPage, workerPages);
    const workerStart = (workerTopologyPage - 1) * topologyPageSize;
    visibleWorkers = filteredWorkers.slice(workerStart, workerStart + topologyPageSize);
    workerTotal = filteredWorkers.length;
  }
  const visibleWorkerNames = new Set(visibleWorkers.map((worker) => worker.name));
  const visibleWorkerRuntimes = (cluster.runtimes || [])
    .filter((runtime) => visibleWorkerNames.has(runtime.worker_pod));
  $("workerPageInfo").textContent = `第 ${workerTopologyPage}/${workerPages} 页 · 共 ${workerTotal} 个`;
  $("workerPrevPage").disabled = workerTopologyPage <= 1;
  $("workerNextPage").disabled = workerTopologyPage >= workerPages;
  const pools = new Map((cluster.worker_pools || []).map((pool) => [pool.name, pool]));
  const poolNames = new Set(pools.keys());
  visibleWorkers.forEach((worker) => poolNames.add(worker.worker_pool || "未关联 WorkerPool"));
  visibleWorkerRuntimes.forEach((runtime) => poolNames.add(runtime.worker_pool || "未关联 WorkerPool"));

  [...poolNames].sort().forEach((poolName) => {
    const pool = pools.get(poolName);
    const runtimeCapacity = pool ? pool.ready_pods * pool.max_runtimes_per_pod : 0;
    const streamCapacity = pool ? pool.ready_pods * pool.max_streams_per_pod : 0;
    const configuredPodCpu = pool
      ? pool.manager_cpu_limit_millicores + pool.nginx_cpu_limit_millicores
      : 0;
    const poolMeta = pool
      ? {
          groups: [
            {
              items: [
                `Pod ${pool.ready_pods} ready (${pool.min_replicas}-${pool.max_replicas})`,
                `Runtime ${pool.runtime_count}/${runtimeCapacity}`,
                `Pending ${pool.pending_runtimes}`,
                `Active ${pool.active_runtimes}`,
              ],
            },
            {
              items: [
                `Slots ${pool.available_runtime_slots}`,
                `Stream ${streamCapacity}`,
                `单 Pod Runtime 上限 ${pool.max_runtimes_per_pod}`,
              ],
            },
            {
              items: [
                `Manager CPU ${formatCpuCores(pool.manager_cpu_limit_millicores)}`,
                `nginx CPU ${formatCpuCores(pool.nginx_cpu_limit_millicores)}`,
                `Pod CPU ${formatCpuCores(configuredPodCpu)}`,
                `Memory ${formatBytes(pool.memory_limit_bytes)}`,
              ],
            },
          ],
        }
      : "未发现 WorkerPool 资源 · 容量信息不可用";
    const poolNode = document.createElement("details");
    poolNode.className = "tree-node tree-pool";
    poolNode.dataset.treeKey = `pool:${poolName}`;
    poolNode.open = openState.get(poolNode.dataset.treeKey) ?? true;
    const poolSummary = treeSummary("WorkerPool", poolName, poolMeta);
    poolNode.append(poolSummary);
    const poolChildren = document.createElement("div");
    poolChildren.className = "tree-children";
    const workers = visibleWorkers.filter((worker) => (worker.worker_pool || "未关联 WorkerPool") === poolName);
    const poolRuntimes = visibleWorkerRuntimes.filter((runtime) => (runtime.worker_pool || "未关联 WorkerPool") === poolName);
    const assignedRuntimeIds = new Set();
    const poolActions = document.createElement("div");
    poolActions.className = "resource-actions tree-pool-actions";
    if (pool) {
      const editButton = document.createElement("button");
      editButton.type = "button";
      editButton.className = "secondary small tree-pool-edit";
      editButton.textContent = "调整容量";
      editButton.disabled = !clusterWriteEnabled;
      editButton.addEventListener("click", (event) => {
        event.preventDefault();
        event.stopPropagation();
        openWorkerPoolDialog(pool);
      });
      poolActions.append(editButton);
    }
    poolSummary.append(poolActions);

    workers.forEach((worker) => {
      const workerNode = document.createElement("details");
      workerNode.className = "tree-node tree-worker";
      workerNode.dataset.treeKey = `worker:${worker.name}`;
      workerNode.open = openState.get(workerNode.dataset.treeKey) ?? false;
      const workerSummary = treeSummary(
        "Worker Pod",
        worker.name,
        {
          groups: [
            {
              items: [
                `节点 ${worker.node || "—"}`,
                `节点IP ${worker.node_ip || "—"}`,
                `PodIP ${worker.pod_ip || "—"}`,
              ],
            },
            {
              items: [
                `Runtime ${worker.runtime_count}/${worker.active_runtime_limit}`,
                `重启${worker.agent_process_restarts}`,
              ],
            },
            {
              items: [`CPU ${formatWorkerCpu(worker.cpu_usage_millicores, worker.cpu_limit_millicores)}`],
            },
            {
              items: [`内存 ${formatWorkerMemory(worker.memory_usage_bytes, worker.memory_limit_bytes)}`],
            },
            {
              items: [formatStartTime(worker.started_at || worker.created_at)],
            },
          ],
        },
      );
      const workerState = worker.worker_state || worker.phase || "Unknown";
      const workerStateSummary = document.createElement("span");
      const workerStateBadge = document.createElement("span");
      const normalizedWorkerState = workerState.toLowerCase().replace(/[^a-z0-9]+/g, "-");
      workerStateSummary.className = "worker-state-summary";
      workerStateBadge.className = `tree-state worker-state-${normalizedWorkerState}`;
      workerStateBadge.textContent = workerState;
      workerStateBadge.title = `Worker 状态：${workerState} · Kubernetes Ready：${worker.ready} · Agent 进程：${worker.active_processes}`;
      workerStateSummary.append(workerStateBadge);
      workerSummary.title = `Worker 状态：${workerState} · Kubernetes Ready：${worker.ready} · Agent 进程：${worker.active_processes}`;
      workerSummary.insertBefore(workerStateSummary, workerSummary.querySelector(".tree-meta"));
      workerNode.append(workerSummary);
      const runtimeChildren = document.createElement("div");
      runtimeChildren.className = "tree-children";
      const runtimes = poolRuntimes.filter((runtime) => runtime.worker_pod === worker.name);
      const workerActions = takeResourceActions(worker.name) || document.createElement("div");
      workerActions.classList.add("resource-actions");
      workerActions.addEventListener("click", (event) => event.stopPropagation());
      const deleteRuntimesButton = document.createElement("button");
      deleteRuntimesButton.type = "button";
      deleteRuntimesButton.className = "danger tiny";
      deleteRuntimesButton.textContent = "全部删除";
      deleteRuntimesButton.disabled = !lifecycleControlsAvailable || !runtimes.length;
      deleteRuntimesButton.title = runtimes.length
        ? `删除该 Worker Pod 下 ${runtimes.length} 个 Runtime`
        : "该 Worker Pod 没有 Runtime";
      deleteRuntimesButton.addEventListener("click", (event) => {
        event.preventDefault();
        event.stopPropagation();
        deleteWorkerPodRuntimes(worker, runtimes);
      });
      workerActions.append(deleteRuntimesButton);
      workerSummary.append(workerActions);
      runtimes.forEach((runtime) => assignedRuntimeIds.add(runtime.runtime_id));
      const populateWorkerRuntimes = () => {
        if (runtimeChildren.childElementCount) return;
        runtimes.forEach((runtime) => {
          const routes = (cluster.route_bindings || [])
            .filter((route) => route.runtime_id === runtime.runtime_id);
          runtimeChildren.append(runtimeLeaf(runtime, routes));
        });
        if (!runtimes.length) runtimeChildren.append(cellMessage("没有 Runtime"));
      };
      if (workerNode.open) populateWorkerRuntimes();
      workerNode.addEventListener("toggle", () => {
        if (!workerNode.open) return;
        if (cluster.topology_pagination && !(cluster.loaded_worker_names || []).includes(worker.name)) {
          loadWorkerTopologyRuntimes(worker.name);
          return;
        }
        populateWorkerRuntimes();
      });
      workerNode.append(runtimeChildren);
      poolChildren.append(workerNode);
    });

    const appendRuntimeGroup = (name, runtimes) => {
      if (!runtimes.length) return;
      const groupNode = document.createElement("details");
      groupNode.className = "tree-node tree-worker unassigned";
      groupNode.dataset.treeKey = `group:${poolName}:${name}`;
      groupNode.open = openState.get(groupNode.dataset.treeKey) ?? true;
      groupNode.append(treeSummary("调度状态", name, `${runtimes.length} 个 Runtime`));
      const runtimeChildren = document.createElement("div");
      runtimeChildren.className = "tree-children";
      runtimes.forEach((runtime) => {
        const routes = (cluster.route_bindings || [])
          .filter((route) => route.runtime_id === runtime.runtime_id);
        runtimeChildren.append(runtimeLeaf(runtime, routes));
      });
      groupNode.append(runtimeChildren);
      poolChildren.append(groupNode);
    };
    const waiting = poolRuntimes.filter(
      (runtime) => !assignedRuntimeIds.has(runtime.runtime_id) && !runtime.worker_pod,
    );
    const missingPod = poolRuntimes.filter(
      (runtime) => !assignedRuntimeIds.has(runtime.runtime_id) && runtime.worker_pod,
    );
    appendRuntimeGroup("等待 Worker Pod 分配", waiting);
    appendRuntimeGroup("Worker Pod 已删除或不在当前 Namespace", missingPod);
    if (!workers.length && !waiting.length && !missingPod.length) {
      poolChildren.append(cellMessage(cluster.topology_pagination ? "当前页没有该 WorkerPool 的 Pod" : "没有 Worker Pod"));
    }
    poolNode.append(poolChildren);
    poolTree.append(poolNode);
  });
  if (!poolNames.size) poolTree.append(cellMessage("没有 WorkerPool、Worker Pod 或 Runtime"));
}

function cellRow(message, colspan) {
  const tr = document.createElement("tr");
  const td = cell(message, "empty");
  td.colSpan = colspan;
  tr.append(td);
  return tr;
}

$("loadForm").addEventListener("submit", async (event) => {
  event.preventDefault();
  const startupChain = updateAgentChainFields();
  if (startupChain.error) {
    $("runStatus").textContent = `启动失败：${startupChain.error}`;
    return;
  }
  const payload = {
    gateway_url: $("gatewayUrl").value,
    agent_id: $("agentId").value.trim(),
    agent_slug: startupChain.agent?.agent_slug || null,
    business_path: $("businessPath").value.trim(),
    route_mode: startupChain.agent?.runtime_allocation_mode === "exclusive" ? "create" : "shared",
    route_count: Number($("routeCount").value),
    requests_per_route: Number($("requestsPerRoute").value),
    concurrency: Number($("concurrency").value),
    request_timeout_seconds: Number($("requestTimeout").value),
    worker_namespace: workerNamespace,
    message: $("message").value,
  };
  const duration = $("durationSeconds").value.trim();
  const targetRps = $("targetRps").value.trim();
  if (duration || targetRps) {
    payload.duration_seconds = duration ? Number(duration) : null;
    payload.target_rps = targetRps ? Number(targetRps) : null;
  }
  submitting = true;
  $("startButton").disabled = true;
  $("startButton").textContent = "正在追加…";
  try {
    const run = await api("/api/load/tests", { method: "POST", body: JSON.stringify(payload) });
    currentRunId = run.id;
    renderRun(run);
    await refreshRuns();
  } catch (error) {
    $("runStatus").textContent = `启动失败：${error.message}`;
  } finally {
    submitting = false;
    $("startButton").disabled = Boolean(agentStartupIssue);
    $("startButton").textContent = startupChain.agent?.runtime_allocation_mode === "exclusive"
      ? "创建 Route 压测任务"
      : "创建共享压测任务";
  }
});

async function stopRun(runId) {
  try {
    await api(`/api/load/tests/${runId}/stop`, { method: "POST" });
    await refreshRuns();
  } catch (error) {
    $("runStatus").textContent = `停止失败：${error.message}`;
  }
}

async function deleteRun(run) {
  const confirmed = await requestResourceConfirmation(
    "删除压测任务",
    `只删除 MagicBox 综合管理台 中的任务 ${run.id.slice(0, 8)} 及统计记录，不删除 Agent、Runtime 或 Route。`,
    run.id,
    "删除",
    true,
  );
  if (!confirmed) return;
  try {
    const result = await api(`/api/load/tests/${encodeURIComponent(run.id)}`, {
      method: "DELETE",
    });
    if (currentRunId === run.id) {
      currentRunId = null;
      currentRun = null;
      $("exportButton").disabled = true;
    }
    $("runStatus").textContent = result.message;
    await refreshRuns();
  } catch (error) {
    $("runStatus").textContent = `删除失败：${error.message}`;
  }
}

async function deleteAllRuns() {
  const confirmed = await requestResourceConfirmation(
    "删除所有已结束任务",
    "删除 MagicBox 综合管理台 中所有已结束任务及统计记录；执行中和停止中的任务将保留，不删除 Agent、Runtime 或 Route。",
    "all-finished-runs",
    "删除所有",
    true,
  );
  if (!confirmed) return;
  try {
    const result = await api("/api/load/tests", { method: "DELETE" });
    currentRunId = null;
    currentRun = null;
    $("exportButton").disabled = true;
    $("runStatus").textContent = result.message;
    await refreshRuns();
  } catch (error) {
    $("runStatus").textContent = `删除失败：${error.message}`;
  }
}

$("stopButton").addEventListener("click", () => currentRunId && stopRun(currentRunId));
$("deleteAllRunsButton").addEventListener("click", deleteAllRuns);
$("addAgentButton").addEventListener("click", () => prepareVersionPublish());
$("addAgentVersionButton").addEventListener("click", () => prepareVersionPublish(selectedVersionAgentId));
$("cancelPublishVersionButton").addEventListener("click", () => $("versionPublishDialog").close());
$("versionAgentSearch").addEventListener("input", () => {
  if (latestCluster) renderVersionManagement(latestCluster);
});
$("editVersionTrafficButton").addEventListener("click", () => {
  versionTrafficEditing = true;
  trafficDirty = false;
  if (latestCluster) renderVersionManagement(latestCluster);
});
$("cancelTrafficButton").addEventListener("click", () => {
  versionTrafficEditing = false;
  trafficDirty = false;
  if (latestCluster) renderVersionManagement(latestCluster);
});
$("publishAgentForm").addEventListener("submit", async (event) => {
  event.preventDefault();
  const agentId = $("publishAgentId").value.trim();
  const agentName = $("publishAgentName").value.trim();
  const agentSlug = $("publishAgentSlug").value.trim();
  const workerPoolId = $("publishWorkerPool").value;
  const version = $("publishVersion").value.trim().toUpperCase();
  $("publishVersion").value = version;
  const image = $("publishImage").value.trim();
  const runtimeSpec = $("publishRuntimeSpec").value;
const runtimeAllocationMode = $("publishRuntimeAllocationMode").value;
  const parametersText = $("publishParameters").value.trim();
  const configRefName = $("publishConfigRef").value.trim();
  const secretRefNames = $("publishSecretRefs").value.split(",").map((value) => value.trim()).filter(Boolean);
  const status = $("publishAgentStatus");
  const button = $("publishAgentButton");
  if (!/^[a-z0-9]{32}$/.test(agentId)) {
    status.textContent = "智能体 ID 必须是 32 位小写字母或数字";
    return;
  }
  if (!/^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$/.test(agentSlug) || agentSlug.length < 3 || agentSlug.length > 63) {
    status.textContent = "智能体 Slug 必须为 3-63 位小写字母、数字或单个连字符，并以字母开头";
    return;
  }
  let parameters = {};
  if (parametersText) {
    try {
      parameters = JSON.parse(parametersText);
      if (!parameters || Array.isArray(parameters) || typeof parameters !== "object" || Object.values(parameters).some((value) => typeof value !== "string")) throw new Error("参数必须是字符串键值对象");
    } catch (error) {
      status.textContent = `参数 JSON 无效：${error.message}`;
      return;
    }
  }
  if (!agentName || !workerPoolId || !version || !image || !runtimeSpec) {
    status.textContent = "请填写完整的版本配置";
    return;
  }
  button.disabled = true;
  button.textContent = "发布中……";
  status.textContent = "正在登记新版本，不会自动切换流量";
  try {
    const result = await api(`/api/agents/${encodeURIComponent(agentId)}/publish`, {
      method: "POST",
      body: JSON.stringify({
        agent_id: agentId,
        agent_slug: agentSlug,
        agent_name: agentName,
        worker_pool_id: workerPoolId,
        version,
        image,
        runtime_spec: runtimeSpec,
        runtime_allocation_mode: runtimeAllocationMode,
        runtime_replicas: 0,
        parameters,
        config_ref: configRefName ? { name: configRefName } : null,
        secret_refs: secretRefNames.map((name) => ({ name })),
      }),
    });
    const allocation = result.runtime_allocation_mode === "exclusive" ? "有状态独占" : "无状态共享";
    status.textContent = result.traffic_weight > 0
      ? `${result.agent_slug || result.agent_id}（${result.agent_name || agentName}） · ${allocation} · 当前已上线 ${result.traffic_weight}%`
      : `${result.agent_slug || result.agent_id}（${result.agent_name || agentName}） · ${allocation} · 已发布未上线，可在版本管理中提交切流目标，由 MagicBox 自动预热并切流`;
    await refreshCluster();
    if (latestCluster) {
      selectedVersionAgentId = agentId;
      renderVersionManagement(latestCluster);
    }
    $("versionPublishDialog").close();
    setTimeout(refreshCluster, 1500);
  } catch (error) {
    status.textContent = `发布失败：${error.message}`;
  } finally {
    button.textContent = $("versionPublishDialog").dataset.createAgent === "true"
      ? "添加智能体"
      : "发布新版本";
    button.disabled = !clusterWriteEnabled || !lifecycleControlsAvailable || !workerPoolId || !runtimeSpec;
  }
});

$("publishAgentId").addEventListener("input", () => {
  if (latestCluster) updatePublishAgentControls(latestCluster);
});

$("publishVersion").addEventListener("input", () => {
  const input = $("publishVersion");
  input.value = input.value.toUpperCase();
  updatePublishRevisionId();
});

$("publishAgentSlug").addEventListener("blur", async () => {
  const slug = $("publishAgentSlug").value.trim();
  const agentId = $("publishAgentId").value.trim();
  if (!/^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$/.test(slug)) return;
  const response = await fetch(`/api/agents/slugs/${encodeURIComponent(slug)}`);
  if (response.status === 404) {
    $("publishAgentStatus").textContent = "Slug 可用";
    return;
  }
  if (!response.ok) {
    $("publishAgentStatus").textContent = "暂时无法检查 Slug，请稍后重试";
    return;
  }
  const owner = await response.json();
  $("publishAgentStatus").textContent = owner.agent_id === agentId
    ? "当前 Agent 已使用该 Slug"
    : `Slug 已被 ${owner.agent_name || owner.agent_id} 使用`;
});
$("publishWorkerPool").addEventListener("change", () => {
  if (latestCluster) updatePublishAgentControls(latestCluster);
});
$("saveTrafficButton").addEventListener("click", async () => {
  const agentId = selectedVersionAgentId;
  const revisions = [...document.querySelectorAll("#trafficRows [data-revision-id]")].map((input) => {
    const action = document.querySelector(
      "#trafficRows [data-revision-action=\"" + input.dataset.revisionId + "\"]",
    )?.value || "keep";
    const trafficWeight = Number(input.value);
    return {
      version: input.dataset.version,
      traffic_weight: trafficWeight,
      runtime_replicas: trafficWeight === 0 && action === "delete"
        ? 0
        : Number(document.querySelector(
          '[data-revision-replicas="' + input.dataset.revisionId + '"]',
        )?.value || 0),
      zero_traffic_action: action,
    };
  });
  const total = revisions.reduce((sum, target) => sum + target.traffic_weight, 0);
  const agent = (latestCluster?.agents || []).find((item) => item.agent_id === agentId);
  if ((agent?.runtime_allocation_mode || "shared") !== "shared") {
    revisions.forEach((target) => { target.runtime_replicas = 0; });
  } else {
    revisions.forEach((target) => {
      if (target.traffic_weight > 0) target.zero_traffic_action = "keep";
      if (target.traffic_weight === 0 && target.zero_traffic_action === "delete") {
        target.runtime_replicas = 0;
      }
    });
  }
  if ((agent?.runtime_allocation_mode || "shared") === "shared" && revisions.some(
    (target) => target.traffic_weight === 0 && ["keep", "stop"].includes(target.zero_traffic_action) && target.runtime_replicas < 1,
  )) {
    $("trafficStatus").textContent = "共享 Runtime 选择保持运行或停止并保留时，副本数必须至少为 1；清理资源请选择删除";
    return;
  }
  if (!agentId || total !== 100) {
    $("trafficStatus").textContent = "上线流量合计必须为 100%；下架请使用 Agent 下架操作";
    return;
  }
  $("saveTrafficButton").disabled = true;
  $("trafficStatus").textContent = "正在保存灰度配置……";
  try {
    const result = await api(`/api/agents/${encodeURIComponent(agentId)}/revisions/traffic`, {
      method: "PUT",
      body: JSON.stringify({ agent_id: agentId, revisions }),
    });
    trafficDirty = false;
    pollTrafficUpdate(agentId);
    $("trafficStatus").textContent = "切流请求已受理，MagicBox 正在后台处理";
    await refreshCluster();
    versionTrafficEditing = false;
    if (latestCluster) renderVersionManagement(latestCluster);
  } catch (error) {
    $("trafficStatus").textContent = `保存失败：${error.message}`;
    $("saveTrafficButton").disabled = false;
  }
});
const rerenderTopology = () => {
  if (latestCluster?.topology_pagination) {
    refreshCluster();
  } else if (latestCluster) {
    renderResourceTree(latestCluster);
  }
};
$("agentSearch").addEventListener("input", () => {
  agentTopologyPage = 1;
  rerenderTopology();
});
$("agentStateFilter").addEventListener("change", () => {
  agentTopologyPage = 1;
  rerenderTopology();
});
$("agentPrevPage").addEventListener("click", () => {
  agentTopologyPage = Math.max(1, agentTopologyPage - 1);
  rerenderTopology();
});
$("agentNextPage").addEventListener("click", () => {
  agentTopologyPage += 1;
  rerenderTopology();
});
$("workerSearch").addEventListener("input", () => {
  workerTopologyPage = 1;
  rerenderTopology();
});
$("workerStateFilter").addEventListener("change", () => {
  workerTopologyPage = 1;
  rerenderTopology();
});
$("workerPrevPage").addEventListener("click", () => {
  workerTopologyPage = Math.max(1, workerTopologyPage - 1);
  rerenderTopology();
});
$("workerNextPage").addEventListener("click", () => {
  workerTopologyPage += 1;
  rerenderTopology();
});
$("agentId").addEventListener("change", () => {
  updateAgentChainFields(true);
});
document.querySelectorAll("[data-page-target]").forEach((tab) => {
  tab.addEventListener("click", () => {
    showPage(tab.dataset.pageTarget);
    refreshCluster();
  });
});

$("exportButton").addEventListener("click", () => {
  if (!currentRun) return;
  const link = document.createElement("a");
  link.href = `/api/load/tests/${encodeURIComponent(currentRun.id)}/export.csv`;
  link.download = `mbox-acceptance-${currentRun.id.slice(0, 8)}.csv`;
  link.click();
});

async function runLoop() {
  await refreshRuns();
  runTimer = setTimeout(runLoop, 1000);
}

async function clusterLoop() {
  await refreshCluster();
  clusterTimer = setTimeout(clusterLoop, 5000);
}

async function boot() {
  showPage(window.location.hash.slice(1) || "overview", false);
  try {
    const [, config] = await Promise.all([api("/api/healthz"), api("/api/config")]);
    $("gatewayUrl").value = config.gateway_url;
    $("businessPath").value = config.business_path || "/api/stream";
    defaultAgentId = config.agent_id;
    workerNamespace = config.worker_namespace;
    clusterWriteEnabled = Boolean(config.cluster_write_enabled);
    lifecycleControlsAvailable = Boolean(config.lifecycle_controls_available);
    runtimeUiBaseUrl = config.runtime_ui_base_url || "";
    setHealth(true, "服务正常");
  } catch (error) {
    setHealth(false, error.message);
  }
  runLoop();
  clusterLoop();
}

window.addEventListener("beforeunload", () => {
  if (runTimer) clearTimeout(runTimer);
  if (clusterTimer) clearTimeout(clusterTimer);
});

boot();

async function pollTrafficUpdate(agentId) {
  const phases = { Prewarming: "预热 Runtime", WaitingReady: "等待 Runtime Ready",
    SwitchingRouting: "更新流量目标", ConfirmingRouting: "确认 Registry 路由",
    CleaningRuntimes: "旧 Runtime 收尾", Complete: "完成", Failed: "失败" };
  try {
    const status = await api(`/api/agents/${encodeURIComponent(agentId)}/lifecycle`);
    const op = status.traffic_update;
    if (!op) return;
    if (selectedVersionAgentId === agentId) {
      $("trafficStatus").textContent = `${op.routing_confirmed ? "新流量已生效 · " : ""}${phases[op.phase] || op.phase}${op.error ? " · " + (phases[op.failed_stage] || op.failed_stage) + ": " + op.error : ""}`;
    }
    if (!["Complete", "Failed"].includes(op.phase)) setTimeout(() => pollTrafficUpdate(agentId), 2000);
  } catch (error) {
    if (selectedVersionAgentId === agentId) $("trafficStatus").textContent = `切流进度查询失败：${error.message}`;
    setTimeout(() => pollTrafficUpdate(agentId), 5000);
  }
}
