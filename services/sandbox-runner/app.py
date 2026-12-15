import hmac
import os
import platform
import time
import docker
from docker.errors import APIError, NotFound
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

app = FastAPI(title="sandbox-runner")

SANDBOX_TOKEN = os.environ.get("SANDBOX_TOKEN", "")
SANDBOX_IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
TIMEOUT_SEC = float(os.environ.get("SANDBOX_TIMEOUT", "10"))

SANDBOX_RUNS = Counter(
    "day28_sandbox_runs_total",
    "Total sandbox executions by outcome",
    ["outcome"],
)

docker_client = docker.from_env()


def verify_token(authorization: str | None = Header(default=None)):
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = authorization.split(" ", 1)[1]
    if not SANDBOX_TOKEN or not hmac.compare_digest(token, SANDBOX_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid sandbox token")


def detect_runtime() -> str:
    try:
        info = docker_client.info()
        runtimes = info.get("Runtimes") or {}
        if "runsc" in runtimes:
            return "runsc"
        return info.get("DefaultRuntime", "runc")
    except Exception:
        return "runc"


class RunRequest(BaseModel):
    code: str = Field(..., min_length=1, max_length=8000)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe", dependencies=[Depends(verify_token)])
def probe():
    return {
        "kernel": platform.release(),
        "runtime": detect_runtime(),
    }


@app.post("/run", dependencies=[Depends(verify_token)])
def run_code(req: RunRequest):
    runtime_to_use = detect_runtime()
    t0 = time.perf_counter()
    container = None
    timed_out = False
    exit_code = -1
    stdout = ""
    stderr = ""
    oom_killed = False
    actual_runtime = runtime_to_use

    try:
        container = docker_client.containers.create(
            image=SANDBOX_IMAGE,
            command=["python", "-I", "-c", req.code],
            network_mode="none",
            read_only=True,
            cap_drop=["ALL"],
            security_opt=["no-new-privileges:true"],
            pids_limit=64,
            mem_limit="128m",
            memswap_limit="128m",
            nano_cpus=500_000_000,  # 0.5 CPU
            user="65534:65534",
            tmpfs={"/tmp": "rw,noexec,nosuid,size=16m"},
            runtime=runtime_to_use,
        )
        container.start()
        try:
            res = container.wait(timeout=TIMEOUT_SEC)
            exit_code = int(res.get("StatusCode", -1))
        except Exception:
            timed_out = True
            exit_code = 137
            try:
                container.kill()
            except Exception:
                pass

        container.reload()
        attrs = container.attrs or {}
        state = attrs.get("State") or {}
        oom_killed = bool(state.get("OOMKilled", False))
        actual_runtime = (attrs.get("HostConfig") or {}).get("Runtime") or runtime_to_use

        raw_out = container.logs(stdout=True, stderr=False) or b""
        raw_err = container.logs(stdout=False, stderr=True) or b""
        stdout = raw_out.decode("utf-8", errors="replace")[:4000]
        stderr = raw_err.decode("utf-8", errors="replace")[:2000]

    except APIError as e:
        stderr = f"Docker API error: {e}"
        exit_code = 1
    finally:
        if container is not None:
            try:
                container.remove(force=True)
            except (NotFound, Exception):
                pass

    elapsed = round(time.perf_counter() - t0, 4)
    if timed_out:
        outcome = "timeout"
    elif exit_code == 0 and not oom_killed:
        outcome = "ok"
    else:
        outcome = "error"
    SANDBOX_RUNS.labels(outcome=outcome).inc()

    return {
        "exit_code": exit_code,
        "timed_out": timed_out,
        "stdout": stdout,
        "stderr": stderr,
        "oom_killed": oom_killed,
        "runtime": actual_runtime,
        "seconds": elapsed,
    }