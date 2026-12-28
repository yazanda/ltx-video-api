#!/usr/bin/env python3
"""Submit a first frame and movement ID, then download the generated video."""

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]


def api(base, key, path, body=None, content_type=None):
    headers = {"Authorization": "Bearer " + key}
    if content_type:
        headers["Content-Type"] = content_type
    request = urllib.request.Request(base + path, data=body, headers=headers)
    try:
        return urllib.request.urlopen(request, timeout=120)
    except urllib.error.HTTPError as error:
        raise RuntimeError(f"HTTP {error.code}: {error.read(500).decode('utf-8', 'replace')}") from error


def upload_body(image, movement_id):
    boundary = uuid4().hex
    filename = image.name.replace('"', "_").replace("\r", "_").replace("\n", "_")
    prefix = (
        f'--{boundary}\r\nContent-Disposition: form-data; name="movement_id"\r\n\r\n{movement_id}\r\n'
        f'--{boundary}\r\nContent-Disposition: form-data; name="image"; filename="{filename}"\r\n'
        'Content-Type: application/octet-stream\r\n\r\n'
    ).encode()
    return prefix + image.read_bytes() + f'\r\n--{boundary}--\r\n'.encode(), boundary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image", nargs="?", type=Path)
    parser.add_argument("movement_id", nargs="?")
    parser.add_argument("--list", action="store_true", help="list available movement IDs")
    parser.add_argument("--job-id", help="resume a submitted job without creating a new one")
    args = parser.parse_args()

    env_file = ROOT / ".env"
    key = os.getenv("LTX_API_KEY", "")
    if not key and env_file.exists():
        key = next((line.split("=", 1)[1] for line in env_file.read_text().splitlines()
                    if line.startswith("LTX_API_KEY=")), "")
    if not key:
        parser.error("Set LTX_API_KEY in .env or your shell")
    base = os.getenv("LTX_API_URL", "http://127.0.0.1:8000").rstrip("/")

    if args.list:
        with api(base, key, "/v1/movements") as response:
            for item in json.load(response):
                print(f"{item['id']}\t{item['name']}")
        return

    job_id = args.job_id
    if not job_id:
        if not args.image or not args.movement_id:
            parser.error("Provide IMAGE_PATH and MOVEMENT_ID (see --list)")
        if not args.image.is_file():
            parser.error(f"Image not found: {args.image}")
        body, boundary = upload_body(args.image, args.movement_id)
        with api(base, key, "/v1/videos", body, f"multipart/form-data; boundary={boundary}") as response:
            job_id = json.load(response)["id"]
        print("Submitted job:", job_id, flush=True)

    previous = None
    while True:
        with api(base, key, "/v1/videos/" + job_id) as response:
            job = json.load(response)
        if job["status"] != previous:
            print("Status:", job["status"], flush=True)
            previous = job["status"]
        if job["status"] == "failed":
            raise RuntimeError(job.get("error") or "Generation failed")
        if job["status"] == "completed":
            break
        time.sleep(10)

    output = ROOT / "outputs" / (job_id + ".mp4")
    output.parent.mkdir(exist_ok=True)
    with api(base, key, job["download_url"]) as response, output.open("wb") as file:
        while chunk := response.read(1024 * 1024):
            file.write(chunk)
    print("Saved:", output)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError) as error:
        print("Error:", error, file=sys.stderr)
        sys.exit(1)
