#!/usr/bin/env python3
"""Apply the APISIX pod termination grace period missing from chart 2.16.0."""

from __future__ import annotations

import re
import sys
import os
from pathlib import Path


ANNOTATION = "gateway.mbox.local/termination-grace-period-seconds"


def patch_document(document: str) -> tuple[str, bool]:
    if "kind: Deployment" not in document or ANNOTATION not in document:
        return document, False
    match = re.search(rf"{re.escape(ANNOTATION)}:\s*[\"']?(\d+)[\"']?", document)
    if not match:
        raise AssertionError(f"{ANNOTATION} must be an integer")
    seconds = int(match.group(1))
    if seconds < 272:
        raise AssertionError(
            "termination grace must cover the 30s preStop and 240s worker drain"
        )
    if "terminationGracePeriodSeconds:" in document:
        return document, True
    template = document.find("\n  template:\n")
    pod_spec = document.find("\n    spec:\n", template)
    if template < 0 or pod_spec < 0:
        raise AssertionError("could not locate APISIX Deployment pod spec")
    insert_at = pod_spec + len("\n    spec:\n")
    document = (
        document[:insert_at]
        + f"      terminationGracePeriodSeconds: {seconds}\n"
        + document[insert_at:]
    )
    return document, True


manifest = sys.stdin.read()
documents = re.split(r"(?m)^---\s*$", manifest)
patched = 0
for index, document in enumerate(documents):
    documents[index], matched = patch_document(document)
    patched += int(matched)
assert patched == 1, f"expected one annotated APISIX Deployment, found {patched}"
result = "---".join(documents)
security_file = os.environ.get('MBOX_ETCD_SECURITY_CONFIG')
if security_file:
    import yaml
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'security/internal'))
    from etcd_security import apply
    result = apply(result, yaml.safe_load(Path(security_file).read_text(encoding='utf-8')))
if os.environ.get('MBOX_GATEWAY_PINNED_IMAGE'):
    import yaml
    docs = list(yaml.safe_load_all(result))
    for doc in docs:
        if doc and doc['kind'] == 'Deployment':
            for container in doc['spec']['template']['spec']['containers']:
                if container['name'] == 'apisix':
                    container['image'] = os.environ['MBOX_GATEWAY_PINNED_IMAGE']
    result = yaml.safe_dump_all(docs, sort_keys=False)
sys.stdout.write(result)
