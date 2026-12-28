# LTX 2.5 video API

This standalone project contains a Dockerized API in [`service/`](service/), its LTX 2.5 ComfyUI workflow in [`workflow/`](workflow/), Nginx, PostgreSQL, and MinIO. Cluster addresses, SSH credentials, the Slurm submission command, and the startup-log path belong in a private `.env` file. The included `.env.example` provides the required keys.

## Goal

Accept a first-frame image and selected movement ID through an API, generate a video using the existing ComfyUI workflow on the HPC cluster, and return a job status and a stable video download URL. Requests are asynchronous because GPU allocation and video generation can take time.

The service runs on this PC initially, with the API bound to localhost. Public access through your Cloudflare domain is a later deployment step.

## Service flow

```mermaid
flowchart TD
    Client[API client] -->|HTTP on localhost| Nginx[Nginx access and rate limits]
    Nginx -->|POST image + movement ID| API[FastAPI service]
    API -->|Save request and status| DB[(PostgreSQL)]
    API -->|202: video job ID| Nginx
    Worker[Background worker in API container] -->|Claim queued job| DB
    Worker -->|If no healthy session: submit one Slurm job| Master[HPC master 192.168.200.2]
    Master -->|Slurm allocates L40S GPU| GPU[GPU node running ComfyUI]
    Master -->|Job ID and startup log| Worker
    Worker -->|SSH tunnel through configured host| Gateway[SSH forwarding host]
    Gateway -->|Forward to GPU node and port from log| GPU
    Worker -->|Upload image, submit workflow, poll history, fetch video| GPU
    Worker -->|Store input and finished video| Storage[(MinIO)]
    Worker -->|Update status and video key| DB
    Client -->|GET job status or download| Nginx
    Storage -->|Video bytes for download| API
    API -->|Video response| Nginx
    Nginx --> Client
```

One ComfyUI allocation is reused for many API requests. The worker starts a new allocation only when queued work needs one and no healthy ComfyUI session is available. The current Slurm allocation lasts about eight hours; its actual end is determined from Slurm and ComfyUI health, not assumed from each API request.

For a temporary manually managed tunnel, set `COMFY_EXTERNAL_URL` to its URL as seen from the API container, such as `http://host.docker.internal:47776` on Docker Desktop. In this mode the worker uses the existing ComfyUI session and does not submit a Slurm job. The tunnel must stay open until generation and output transfer finish. Clear `COMFY_EXTERNAL_URL` and restart the API to restore automatic Slurm management.

Generated videos are stored in the MinIO `ltx-videos` bucket and served by the authenticated download endpoint. The local `outputs/` directory is for copies you download to your PC; the API does not write there automatically.

## Minimal deployment

Docker Compose runs four containers:

| Container | Responsibility |
| --- | --- |
| `nginx` | Localhost reverse proxy, connection and request rate limits, optional future IP allowlist |
| `api` | FastAPI endpoints, one background queue worker, SSH/Slurm session management, and ComfyUI client |
| `postgres` | Persistent video-job and HPC-session metadata |
| `minio` | Persistent input images and generated video files, using the publicly available Chainguard MinIO image |

The API and worker share one container and process. PostgreSQL supplies the durable queue, so a separate Redis, Celery, or worker container is unnecessary. PostgreSQL and MinIO use persistent Docker volumes. Only Nginx binds to `127.0.0.1` on the PC; the API, MinIO, and PostgreSQL are accessible only on the Compose network.

## API

All `/v1` endpoints require an API key in `Authorization: Bearer <key>`, including downloads.

| Endpoint | Behavior |
| --- | --- |
| `GET /v1/movements` | Lists the available movement IDs and names. |
| `POST /v1/videos` | Multipart JPEG/PNG/WebP `image` (20 MB maximum) and `movement_id` only; returns HTTP 202 and a video job ID. The API selects the saved prompt and seed and uses a 6-second duration. |
| `GET /v1/videos/{id}` | Returns `queued`, `starting`, `running`, `completed`, or `failed`, plus a download URL when completed or an error when failed. |
| `GET /v1/videos/{id}/download` | Streams the completed video from MinIO; unavailable until the job is completed. |
| `GET /v1/videos/{id}/logs?lines=100` | Returns the Slurm state, queue reason, and the last 1–200 log lines. While the job is pending, `log_available` is `false`. |
| `GET /healthz` | Reports API health. |

The API responds quickly to submission; clients poll the status endpoint. Video generation runs one request at a time on the GPU, with additional requests waiting in PostgreSQL. The download URL points to the API, so MinIO remains private and storage can be changed later without changing client URLs.

Example request and polling flow:

```bash
curl http://localhost:8000/v1/movements \
  -H "Authorization: Bearer $LTX_API_KEY"

curl -X POST http://localhost:8000/v1/videos \
  -H "Authorization: Bearer $LTX_API_KEY" \
  -F "image=@first_frame.png" \
  -F "movement_id=chair_seated_front_strict_fullmove"

curl http://localhost:8000/v1/videos/VIDEO_JOB_ID \
  -H "Authorization: Bearer $LTX_API_KEY"

curl 'http://localhost:8000/v1/videos/VIDEO_JOB_ID/logs?lines=100' \
  -H "Authorization: Bearer $LTX_API_KEY"

curl -L http://localhost:8000/v1/videos/VIDEO_JOB_ID/download \
  -H "Authorization: Bearer $LTX_API_KEY" \
  -o generated.mp4
```

The seven movement IDs come from the selected gallery's `action_name` values. Their prompts and seeds are copied to [`selected_movements.json`](workflow/selected_movements.json), so the API container does not need the gallery directory mounted. To list IDs and run a repeatable end-to-end test from the project directory (Python 3, no extra packages):

```bash
python3 scripts/test_api.py --list
python3 scripts/test_api.py /path/to/first-frame.png chair_seated_front_strict_fullmove
```

If a test is interrupted, resume it without submitting another job with `python3 scripts/test_api.py --job-id VIDEO_JOB_ID`. Set `LTX_API_URL` if the API is not on `http://127.0.0.1:8000`.

## HPC and ComfyUI lifecycle

1. The worker connects by SSH to the HPC master and runs the Slurm submission command configured in `.env`. It saves the returned Slurm job ID.
2. It reads the job's startup log using a configurable path template and extracts the assigned GPU host and ComfyUI port using configurable patterns. This is necessary because the real submission command and complete startup log are not available in this repository.
3. It maintains a local SSH forward through the configured forwarding host to that GPU host and port, then checks ComfyUI health. SSH usernames, hosts, key paths, and the local tunnel port come from `.env`.
4. For each video, it uploads the image to ComfyUI, copies [`ltx2_5_i2v.json`](workflow/ltx2_5_i2v.json), applies the selected movement's prompt, seed, and 6-second duration plus the request image, aspect ratio, and output prefix, then submits it to ComfyUI.
5. It tracks the ComfyUI prompt ID, retrieves the saved video, copies it to MinIO, and marks the API job completed.
6. After a backend restart, the worker checks the saved Slurm session and reconnects if ComfyUI is still healthy. If an allocation ends mid-generation and the result is not already stored, it starts a new allocation and retries that video **once**; a second interruption marks it failed. A Slurm job that fails before ComfyUI becomes ready fails the video request immediately and reports the end of its log. Other queued requests remain queued. A video left only on an expired GPU node cannot be recovered by this service.

## Configuration and secrets

Copy [`.env.example`](.env.example) to `.env` and set these values:

| Setting | Purpose |
| --- | --- |
| `LTX_API_KEY` | API authentication key |
| `HPC_MASTER_HOST`, `HPC_MASTER_USER`, `HPC_SSH_KEY_PATH` | Slurm submission SSH connection |
| `HPC_SUBMIT_COMMAND`, `HPC_JOB_ID_PATTERN`, `HPC_LOG_PATH_TEMPLATE` | Remote submission and job-log discovery |
| `COMFY_HOST_PATTERN`, `COMFY_PORT_PATTERN` | Extract GPU host and ComfyUI port from the startup log |
| `SSH_GATEWAY_HOST`, `SSH_GATEWAY_USER`, `SSH_GATEWAY_KEY_PATH`, `COMFY_LOCAL_PORT` | Persistent tunnel through the gateway |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Job metadata database |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `MINIO_BUCKET` | Object storage |

SSH private-key **paths** and usernames belong in `.env`; private-key contents remain in files mounted read-only into the API container. Put both private keys and a verified `known_hosts` file inside `SSH_KEY_DIR`. The SSH commands run non-interactively (`BatchMode=yes`), so these keys must work without a password prompt. Do not commit `.env`, private keys, or generated media. The backend uses strict SSH host-key verification, an image size limit, and remote-operation timeouts.

## Local operation and later public access

1. Copy `.env.example` to `.env`. Fill in the real submission command, log path template, usernames, key paths, and secrets. `HPC_LOG_PATH_TEMPLATE` must contain `{job_id}`. The two log patterns must have named capture groups `host` and `port`; the submission pattern must have `job_id`.
2. Put both SSH keys and a verified `known_hosts` file in the directory named by `SSH_KEY_DIR`. `HPC_SSH_KEY_PATH`, `SSH_GATEWAY_KEY_PATH`, and `SSH_KNOWN_HOSTS_PATH` are paths **inside** the container, usually under `/ssh/`. The gateway must be able to reach the ComfyUI port on the GPU node.
3. Run `docker compose up --build -d`, then check `docker compose ps` and `curl http://localhost:8000/healthz`. See worker activity with `docker compose logs -f api`.
4. Submit a test request using the commands above and poll its job ID. `GET /v1/videos/{id}` includes a `download_url` when the video is stored.

Compose starts Nginx, the API, PostgreSQL, and MinIO, but it does **not** submit an HPC job until a video is queued. A pending Slurm allocation keeps the request queued; the worker logs the Slurm and tunnel state. The API key is required even on localhost. The configured local port is `API_PORT` (default `8000`). For the `curl` examples, set `LTX_API_KEY` in your shell to the value from `.env`; do not run `.env` as a shell script.

Slurm does not create the job's output log while the allocation is pending. Use the logs endpoint to see its current state and queue reason; `log_available` becomes `true` after Slurm starts writing the configured output file. `docker compose logs -f api` shows the local worker's polling messages separately.

Nginx allows three immediate submissions per client IP and then refills at three per minute. Other requests allow a burst of 30 and refill at ten per second. It also limits concurrent connections and uploads to 21 MB. [`nginx/access.conf`](nginx/access.conf) currently says `allow all` because the published port is localhost-only. For later direct exposure, replace that rule with trusted IP `allow` rules followed by `deny all`, or enforce access through Cloudflare Access. Do not trust arbitrary `X-Forwarded-For` headers as client IPs. Keep the FastAPI key requirement in either case.

If a request stays queued, check the API logs and verify `HPC_SUBMIT_COMMAND`, Slurm job state, log path, and the host/port patterns. If it stays in `starting`, verify the gateway SSH key and host keys, GPU network reachability, and ComfyUI `/system_stats`. If it fails after generation, verify the ComfyUI `SaveVideo` output and MinIO connectivity.

When the local service works end to end, put HTTPS in front of the API using your Cloudflare domain. Keep PostgreSQL and MinIO private and retain API-key protection. The Cloudflare routing is intentionally left for that deployment step.

## Current local validation

On 28 December 2026, the end-to-end test completed in automatic mode. The API accepted an image and prompt, submitted Slurm job `149100`, opened its own SSH tunnel to ComfyUI, generated a 2.04-second video, stored it in MinIO, and downloaded the 1,381,246-byte MP4 to `outputs/0493e760-a9fb-4d0b-b1ad-4ce23482cc4c.mp4`. The earlier manually managed tunnel was not used. A second request through the same allocation downloaded another 2.04-second video to `outputs/536bed5d-891c-4e92-a287-2782359bd431.mp4`.

After switching to movement IDs, the API listed all seven selected movements and rejected an unknown ID and a client-supplied prompt override with HTTP 422. A request with `chair_seated_front_strict_fullmove` stored the gallery's exact prompt and seed `761550284307119`, reused Slurm job `149100`, and downloaded a 6.04-second MP4 to `outputs/f6a19326-cc08-4552-920d-d408594a28b7.mp4`. The local UI's movement catalog, job status, download, and form proxy were also checked.

The Python test script was also run from submission through download with the same movement ID. It saved a 6.04-second MP4 to `outputs/2ad9734e-11c7-4ebd-98a1-09bc5f57f0ba.mp4`.
