#!/usr/bin/env python3
"""Submit, poll, and download one LTX video using only Python's standard library."""

import argparse
import json
import mimetypes
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]


def env_value(name):
    if os.environ.get(name):
        return os.environ[name]
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            if line.startswith(name + "="):
                return line.split("=", 1)[1].strip().strip('"\'')
    return ""


def request(base, key, path, *, data=None, content_type=None, timeout=60):
    headers = {"Authorization": "Bearer " + key}
    if content_type:
        headers["Content-Type"] = content_type
    req = urllib.request.Request(base + path, data=data, headers=headers)
    try:
        return urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as exc:
        detail = exc.read(1000).decode("utf-8", "replace")
        raise RuntimeError(f"HTTP {exc.code} from {path}: {detail}") from exc


def multipart(image, prompt, seed, duration):
    boundary = "ltx-" + uuid4().hex
    parts = []
    for name, value in (("prompt", prompt), ("duration_seconds", duration), ("seed", seed)):
        if value is not None:
            parts.append((f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n{value}\r\n').encode())
    kind = mimetypes.guess_type(image.name)[0] or "application/octet-stream"
    parts.append((f'--{boundary}\r\nContent-Disposition: form-data; name="image"; filename="{image.name}"\r\nContent-Type: {kind}\r\n\r\n').encode())
    parts.extend((image.read_bytes(), f"\r\n--{boundary}--\r\n".encode()))
    return b"".join(parts), "multipart/form-data; boundary=" + boundary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", type=Path, help="JPEG, PNG, or WebP first frame")
    parser.add_argument("--prompt", help="Video motion prompt")
    parser.add_argument("--duration", type=int, default=2, help="Seconds (1–20; default: 2)")
    parser.add_argument("--seed", type=int)
    parser.add_argument("--job-id", help="Resume polling an existing API job instead of submitting")
    parser.add_argument("--api-url", default="http://127.0.0.1:" + (env_value("API_PORT") or "8000"))
    parser.add_argument("--api-key", default=env_value("LTX_API_KEY"))
    parser.add_argument("--output-dir", type=Path, default=ROOT / "outputs")
    parser.add_argument("--poll-seconds", type=float, default=5)
    parser.add_argument("--timeout-seconds", type=int, default=7200)
    args = parser.parse_args()
    if not args.api_key:
        parser.error("Set LTX_API_KEY in .env or pass --api-key")
    if args.poll_seconds <= 0 or args.timeout_seconds <= 0:
        parser.error("Polling interval and timeout must be positive")
    if not args.job_id and (not args.image or not args.prompt):
        parser.error("--image and --prompt are required unless --job-id is given")
    if args.image and not args.image.is_file():
        parser.error(f"Image not found: {args.image}")
    base = args.api_url.rstrip("/")
    with urllib.request.urlopen(base + "/healthz", timeout=10) as response:
        print("API health:", json.load(response)["status"], flush=True)
    job_id = args.job_id
    if not job_id:
        body, kind = multipart(args.image, args.prompt, args.seed, args.duration)
        with request(base, args.api_key, "/v1/videos", data=body, content_type=kind) as response:
            job_id = json.load(response)["id"]
        print("Submitted job:", job_id, flush=True)
    deadline = time.monotonic() + args.timeout_seconds
    last_status = None
    while True:
        with request(base, args.api_key, "/v1/videos/" + job_id) as response:
            job = json.load(response)
        if job["status"] != last_status:
            print("Status:", job["status"], flush=True)
            last_status = job["status"]
        if job["status"] == "failed":
            raise RuntimeError(job.get("error") or "Video generation failed")
        if job["status"] == "completed":
            break
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Job {job_id} is still {job['status']}; resume with --job-id {job_id}")
        time.sleep(args.poll_seconds)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    output = args.output_dir / (job_id + ".mp4")
    with request(base, args.api_key, job["download_url"], timeout=120) as response, output.open("wb") as file:
        while chunk := response.read(1024 * 1024):
            file.write(chunk)
    if not output.stat().st_size:
        output.unlink()
        raise RuntimeError("Downloaded video is empty")
    print(f"Saved: {output} ({output.stat().st_size:,} bytes)")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
        print("Error:", exc, file=sys.stderr)
        sys.exit(1)
