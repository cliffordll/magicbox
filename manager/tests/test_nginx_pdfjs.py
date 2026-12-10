import os
import shutil
import socket
import subprocess
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

import pytest

TEMPLATE = Path(__file__).resolve().parents[1] / "nginx" / "nginx.conf.template"
ASSETS = {
    "web/viewer.html": "text/html",
    "web/viewer.mjs": "application/javascript",
    "build/pdf.worker.mjs": "application/javascript",
    "web/wasm/openjpeg.wasm": "application/wasm",
}


def test_runtime_pdfjs_serves_static_files(tmp_path: Path) -> None:
    nginx = shutil.which("nginx")
    if not nginx:
        pytest.skip("Nginx is required for the Worker HTTP test")

    built_ui = os.environ.get("MBOX_TEST_AGENT_UI_DIST")
    for resource in ASSETS:
        path = tmp_path / "ui" / "pdfjs" / resource
        path.parent.mkdir(parents=True, exist_ok=True)
        if built_ui:
            shutil.copyfile(Path(built_ui) / "pdfjs" / resource, path)
        else:
            path.write_bytes(resource.encode())

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]

    for directory in ("logs", "nginx/logs", "nginx/temp"):
        (tmp_path / directory).mkdir(parents=True)
    config = TEMPLATE.read_text(encoding="utf-8")
    settings = {
        "WORKSPACE": ".",
        "UI_ROOT": "ui",
        "NGINX_LISTEN": f"127.0.0.1:{port}",
        "DNS_RESOLVER": "127.0.0.1",
        "UPSTREAM": "http://127.0.0.1:1",
        "IDAM_UPSTREAM": "http://127.0.0.1:1",
        "CLIENT_MAX_BODY_SIZE": "16m",
    }
    for name, value in settings.items():
        config = config.replace("${MBOX_MANAGER_" + name + "}", value)
    (tmp_path / "nginx.conf").write_text(config, encoding="utf-8")
    command = [nginx, "-p", tmp_path.as_posix() + "/", "-c", "nginx.conf"]
    subprocess.run([*command, "-t"], cwd=tmp_path, check=True, timeout=10)
    origin = f"http://127.0.0.1:{port}"

    with subprocess.Popen([*command, "-g", "daemon off;"], cwd=tmp_path) as process:
        try:
            for _ in range(40):
                try:
                    with urlopen(f"{origin}/healthz", timeout=1):
                        break
                except URLError:
                    if process.poll() is not None:
                        raise
                    time.sleep(0.05)
            else:
                pytest.fail("Worker Nginx did not become ready")

            prefix = "/agents/test-agent/runtimes/test-runtime/pdfjs"
            for resource, mime in ASSETS.items():
                query = (
                    "?file=blob%3Ahttp%3A%2F%2Flocalhost%2Ftest"
                    if resource == "web/viewer.html"
                    else ""
                )
                url = f"{origin}{prefix}/{resource}{query}"
                with urlopen(url, timeout=2) as response:
                    assert response.status == 200
                    assert response.headers.get_content_type() == mime
                    assert response.read() == (tmp_path / "ui" / "pdfjs" / resource).read_bytes()

            for path in (f"{prefix}/missing.mjs", "/pdfjs/web/viewer.html"):
                with pytest.raises(HTTPError) as error:
                    urlopen(f"{origin}{path}", timeout=2)
                assert error.value.code == 404
        finally:
            if process.poll() is None:
                try:
                    subprocess.run([*command, "-s", "stop"], cwd=tmp_path, timeout=5, check=True)
                    process.wait(timeout=5)
                except (subprocess.SubprocessError, OSError):
                    process.kill()
