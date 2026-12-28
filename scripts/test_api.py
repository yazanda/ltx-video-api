#!/usr/bin/env python3
"""Send one video request: python3 scripts/test_api.py IMAGE_PATH MOVEMENT_ID"""

import os
import sys
import urllib.error
import urllib.request
from pathlib import Path
from uuid import uuid4


if len(sys.argv) != 3:
    sys.exit("Usage: python3 scripts/test_api.py IMAGE_PATH MOVEMENT_ID")

image, movement_id = Path(sys.argv[1]), sys.argv[2]
root = Path(__file__).resolve().parents[1]
key = os.getenv("LTX_API_KEY") or next(
    line.split("=", 1)[1] for line in (root / ".env").read_text().splitlines()
    if line.startswith("LTX_API_KEY=")
)
boundary = uuid4().hex
body = (
    f'--{boundary}\r\nContent-Disposition: form-data; name="movement_id"\r\n\r\n{movement_id}\r\n'
    f'--{boundary}\r\nContent-Disposition: form-data; name="image"; filename="first_frame.png"\r\n'
    'Content-Type: application/octet-stream\r\n\r\n'
).encode() + image.read_bytes() + f'\r\n--{boundary}--\r\n'.encode()

url = os.getenv("LTX_API_URL", "http://127.0.0.1:8000").rstrip("/") + "/v1/videos"
request = urllib.request.Request(url, data=body, headers={
    "Authorization": f"Bearer {key}",
    "Content-Type": f"multipart/form-data; boundary={boundary}",
}, method="POST")
try:
    with urllib.request.urlopen(request, timeout=60) as response:
        print(f"HTTP {response.status}: {response.read().decode()}")
except urllib.error.HTTPError as error:
    sys.exit(f"HTTP {error.code}: {error.read().decode()}")
