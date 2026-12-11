from mboxmonitor.monitor import _agents, _agent_revisions


def test_replica_counts_keep_stopped_and_exclude_deleting():
    agents = {"items": [{"metadata": {"name": "agent"}, "spec": {"revisions": [
        {"revisionRef": "live", "replicas": 1}, {"revisionRef": "stopped", "replicas": 2},
    ]}}]}
    revisions = {"items": [
        {"metadata": {"name": name}, "spec": {"agentRef": "agent", "zeroTrafficAction": action}}
        for name, action in [("live", "Keep"), ("stopped", "Stop")]
    ]}
    def runtime(name, revision, desired, deleting=False):
        return {"metadata": {"name": name, **({"deletionTimestamp": "2026-12-10T00:00:00Z"} if deleting else {})},
                "spec": {"agentRef": "agent", "revisionRef": revision, "desiredState": desired},
                "status": {"phase": "Running", "acceptingRequests": True}}
    runtimes = {"items": [runtime("r1", "live", "Running"), runtime("r2", "stopped", "Stopped"),
                           runtime("r3", "stopped", "Stopped"), runtime("r4", "live", "Running", True)]}
    agent = _agents(agents, runtimes)[0]
    assert (agent.desired_replicas, agent.actual_replicas, agent.available_replicas) == (3, 3, 1)
    stopped = next(rev for rev in _agent_revisions(revisions, agents, runtimes) if rev.revision_id == "stopped")
    assert (stopped.desired_replicas, stopped.actual_replicas, stopped.available_replicas) == (2, 2, 0)
    assert stopped.zero_traffic_action == "stop"
