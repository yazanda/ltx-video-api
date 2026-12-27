"""Small, testable pieces of the Slurm -> ComfyUI integration."""

import copy
import json
import os
import re
import shlex
import subprocess
import time
from pathlib import Path

import requests
from PIL import Image


def setting(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


class SSHUnavailable(RuntimeError):
    """A transient SSH transport failure, not a failed remote command."""


def parse_group(pattern: str, value: str, group: str) -> str:
    match = re.search(pattern, value)
    if not match:
        raise RuntimeError(f"Could not find {group} with configured pattern")
    return match.group(group)


def parse_job_id(output: str) -> str:
    job_id = parse_group(setting("HPC_JOB_ID_PATTERN"), output, "job_id")
    if not job_id.isdigit():
        raise RuntimeError("Slurm job ID must be numeric")
    return job_id


def parse_comfy_endpoint(log: str) -> tuple[str, int]:
    host = parse_group(setting("COMFY_HOST_PATTERN"), log, "host")
    port = int(parse_group(setting("COMFY_PORT_PATTERN"), log, "port"))
    if not re.fullmatch(r"[A-Za-z0-9.-]+", host) or not 1 <= port <= 65535:
        raise RuntimeError("Invalid ComfyUI endpoint in Slurm log")
    return host, port


def build_workflow(image_path: Path, uploaded_name: str, prompt: str, seed: int,
                   duration: int, job_id: str) -> dict:
    with open(setting("WORKFLOW_PATH", "/app/workflow.json"), encoding="utf-8") as file:
        workflow = copy.deepcopy(json.load(file))
    with Image.open(image_path) as image:
        width, height = image.size
    workflow["395"]["inputs"]["image"] = uploaded_name
    workflow["398:376"]["inputs"]["value"] = prompt
    workflow["398:339"]["inputs"]["noise_seed"] = seed
    workflow["398:338"]["inputs"]["noise_seed"] = seed
    workflow["398:362"]["inputs"]["value"] = duration
    workflow["398:383"]["inputs"]["value"] = True
    workflow["403"]["inputs"]["aspect_ratio"] = (
        "9:16 (Portrait Widescreen)" if height > width else "16:9 (Widescreen)"
    )
    workflow["398:370"]["inputs"].pop("audio", None)
    workflow["75"]["inputs"]["filename_prefix"] = f"ltx-api/{job_id}"
    return workflow


def video_from_history(history: dict, prompt_id: str) -> dict | None:
    record = history.get(prompt_id, {})
    output = record.get("outputs", {}).get("75", {})
    for bucket in ("images", "videos", "gifs"):
        for item in output.get(bucket, []):
            if str(item.get("filename", "")).lower().endswith((".mp4", ".webm", ".mov", ".mkv")):
                return item
    return None


class SSHComfy:
    def __init__(self):
        self.tunnel: subprocess.Popen | None = None
        self.endpoint: tuple[str, int] | None = None
        self.url = f"http://127.0.0.1:{int(setting('COMFY_LOCAL_PORT', '18188'))}"

    @staticmethod
    def ssh_options(key_path: str) -> list[str]:
        return ["-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
                "-o", f"UserKnownHostsFile={setting('SSH_KNOWN_HOSTS_PATH', '/ssh/known_hosts')}",
                "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=20",
                "-o", "ServerAliveCountMax=3", "-i", key_path]

    def on_master(self, command: str, timeout: int = 30) -> str:
        target = f"{setting('HPC_MASTER_USER')}@{setting('HPC_MASTER_HOST')}"
        try:
            result = subprocess.run(
                ["ssh", *self.ssh_options(setting("HPC_SSH_KEY_PATH")), target, command],
                capture_output=True, text=True, timeout=timeout,
            )
        except subprocess.TimeoutExpired as error:
            raise SSHUnavailable("HPC SSH connection timed out") from error
        if result.returncode:
            detail = result.stderr.strip()[:500]
            if result.returncode == 255 and not any(
                phrase in detail.lower() for phrase in ("permission denied", "host key verification failed")
            ):
                raise SSHUnavailable(f"HPC SSH unavailable: {detail}")
            raise RuntimeError(f"HPC SSH command failed: {detail}")
        return result.stdout

    def submit(self) -> str:
        command = setting("HPC_SUBMIT_COMMAND")
        if not command:
            raise RuntimeError("HPC_SUBMIT_COMMAND is not configured")
        return parse_job_id(self.on_master(command))

    def read_log(self, job_id: str) -> str:
        template = setting("HPC_LOG_PATH_TEMPLATE")
        if not template:
            raise RuntimeError("HPC_LOG_PATH_TEMPLATE is not configured")
        path = template.format(job_id=job_id)
        return self.on_master(f"cat -- {shlex.quote(path)}")

    def log_tail(self, job_id: str, lines: int = 12) -> tuple[bool, str]:
        path = setting("HPC_LOG_PATH_TEMPLATE").format(job_id=job_id)
        if not 1 <= lines <= 200:
            raise ValueError("Log line count must be between 1 and 200")
        output = self.on_master(
            f"if test -f {shlex.quote(path)}; then printf '__LTX_LOG_EXISTS__\\n'; "
            f"tail -n {lines} -- {shlex.quote(path)}; fi"
        )
        if not output.startswith("__LTX_LOG_EXISTS__\n"):
            return False, ""
        return True, output.partition("\n")[2]

    def tail_log(self, job_id: str) -> str:
        return self.log_tail(job_id)[1]

    def slurm_final_state(self, job_id: str) -> str:
        output = self.on_master(f"sacct -j {job_id} -n -P -o State | head -1")
        return output.strip().split("|")[0].upper() or "UNKNOWN"

    def slurm_status(self, job_id: str) -> tuple[str, str | None]:
        output = self.on_master(f"squeue -h -j {job_id} -o '%T|%R'").strip()
        if output:
            state, reason = output.split("|", 1)
            return state, reason
        return self.slurm_final_state(job_id), None

    def slurm_active(self, job_id: str) -> bool:
        return self.slurm_state(job_id) in {"RUNNING", "COMPLETING"}

    def slurm_state(self, job_id: str) -> str:
        return self.on_master(f"squeue -h -j {job_id} -o %T").strip().upper()

    def start_tunnel(self, host: str, port: int) -> None:
        if self.tunnel and self.tunnel.poll() is None and self.endpoint == (host, port):
            return
        self.stop_tunnel()
        target = f"{setting('SSH_GATEWAY_USER')}@{setting('SSH_GATEWAY_HOST')}"
        local_port = int(setting("COMFY_LOCAL_PORT", "18188"))
        self.tunnel = subprocess.Popen(
            ["ssh", *self.ssh_options(setting("SSH_GATEWAY_KEY_PATH")),
             "-o", "ExitOnForwardFailure=yes", "-N", "-L",
             f"127.0.0.1:{local_port}:{host}:{port}", target],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        self.endpoint = (host, port)

    def healthy(self) -> bool:
        if not self.tunnel or self.tunnel.poll() is not None:
            return False
        try:
            return requests.get(f"{self.url}/system_stats", timeout=5).ok
        except requests.RequestException:
            return False

    def wait_healthy(self, seconds: int = 30) -> bool:
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            if self.healthy():
                return True
            time.sleep(2)
        return False

    def stop_tunnel(self) -> None:
        if self.tunnel and self.tunnel.poll() is None:
            self.tunnel.terminate()
            try:
                self.tunnel.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.tunnel.kill()
        self.tunnel = None
        self.endpoint = None
