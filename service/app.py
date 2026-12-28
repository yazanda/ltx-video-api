"""Minimal persistent API and single background worker for LTX video jobs."""

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Event, Thread
from uuid import UUID, uuid4
import hmac
import json
import logging
import time

import boto3
import psycopg
import requests
from botocore.exceptions import ClientError
from fastapi import Depends, FastAPI, File, Form, Header, HTTPException, Query, Request, UploadFile
from fastapi.responses import StreamingResponse
from PIL import Image, UnidentifiedImageError
from psycopg.rows import dict_row

from service.core import SSHComfy, SSHUnavailable, build_workflow, parse_comfy_endpoint, setting, video_from_history


logging.basicConfig(level=logging.INFO)
log = logging.getLogger("ltx-api")
BUCKET = setting("MINIO_BUCKET", "ltx-videos")
STOP = Event()
SSH = SSHComfy()
S3 = boto3.client(
    "s3", endpoint_url=setting("S3_ENDPOINT", "http://minio:9000"),
    aws_access_key_id=setting("MINIO_ROOT_USER"),
    aws_secret_access_key=setting("MINIO_ROOT_PASSWORD"),
    region_name="us-east-1",
)
MOVEMENTS = {item["id"]: item for item in json.loads(
    (Path(__file__).resolve().parents[1] / "workflow/selected_movements.json").read_text()
)}


class Pending(Exception):
    """The queue item should be checked again without failing it."""


def db():
    return psycopg.connect(setting("DATABASE_URL"), row_factory=dict_row)


def initialize() -> None:
    if not setting("LTX_API_KEY"):
        raise RuntimeError("LTX_API_KEY is required")
    if not setting("DATABASE_URL"):
        raise RuntimeError("DATABASE_URL is required")
    for attempt in range(30):
        try:
            with db() as connection:
                connection.execute("""
                    CREATE TABLE IF NOT EXISTS video_jobs (
                        id UUID PRIMARY KEY,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                        status TEXT NOT NULL,
                        movement_id TEXT,
                        prompt TEXT NOT NULL,
                        seed BIGINT NOT NULL,
                        duration_seconds INTEGER NOT NULL,
                        input_key TEXT NOT NULL,
                        output_key TEXT,
                        error TEXT,
                        retry_count INTEGER NOT NULL DEFAULT 0,
                        slurm_job_id TEXT,
                        comfy_prompt_id TEXT,
                        submitted_at TIMESTAMPTZ
                    )
                """)
                connection.execute("""
                    CREATE TABLE IF NOT EXISTS hpc_session (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        slurm_job_id TEXT NOT NULL,
                        host TEXT,
                        port INTEGER,
                        running_at TIMESTAMPTZ,
                        ready_at TIMESTAMPTZ,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT now()
                    )
                """)
                connection.execute("ALTER TABLE hpc_session ADD COLUMN IF NOT EXISTS running_at TIMESTAMPTZ")
                connection.execute("ALTER TABLE hpc_session ADD COLUMN IF NOT EXISTS ready_at TIMESTAMPTZ")
                connection.execute("ALTER TABLE video_jobs ADD COLUMN IF NOT EXISTS movement_id TEXT")
            try:
                S3.head_bucket(Bucket=BUCKET)
            except ClientError as error:
                if error.response.get("ResponseMetadata", {}).get("HTTPStatusCode") != 404:
                    raise
                S3.create_bucket(Bucket=BUCKET)
            return
        except Exception:
            if attempt == 29:
                raise
            time.sleep(2)


def get_job(job_id: str) -> dict | None:
    with db() as connection:
        return connection.execute("SELECT * FROM video_jobs WHERE id = %s::uuid", (job_id,)).fetchone()


def update_job(job_id: str, **values) -> None:
    values["updated_at"] = datetime.now(timezone.utc)
    assignments = ", ".join(f"{key} = %s" for key in values)
    with db() as connection:
        connection.execute(f"UPDATE video_jobs SET {assignments} WHERE id = %s::uuid", (*values.values(), job_id))


def get_session() -> dict | None:
    with db() as connection:
        return connection.execute("SELECT * FROM hpc_session WHERE id = 1").fetchone()


def save_session(job_id: str, host: str | None = None, port: int | None = None) -> None:
    with db() as connection:
        connection.execute("""
            INSERT INTO hpc_session (id, slurm_job_id, host, port, running_at)
            VALUES (1, %s, %s, %s, NULL)
            ON CONFLICT (id) DO UPDATE SET slurm_job_id = EXCLUDED.slurm_job_id,
                host = EXCLUDED.host, port = EXCLUDED.port,
                running_at = CASE WHEN hpc_session.slurm_job_id = EXCLUDED.slurm_job_id
                                  THEN hpc_session.running_at ELSE NULL END,
                ready_at = CASE WHEN hpc_session.slurm_job_id = EXCLUDED.slurm_job_id
                                THEN hpc_session.ready_at ELSE NULL END,
                created_at = CASE WHEN hpc_session.slurm_job_id = EXCLUDED.slurm_job_id
                                  THEN hpc_session.created_at ELSE now() END
        """, (job_id, host, port))


def clear_session() -> None:
    SSH.stop_tunnel()
    with db() as connection:
        connection.execute("DELETE FROM hpc_session WHERE id = 1")


def bind_allocation(job: dict, session_id: str) -> dict:
    if job["slurm_job_id"] == session_id:
        return job
    if job["slurm_job_id"] and job["retry_count"] >= 1:
        raise RuntimeError("Generation interrupted by Slurm allocation twice")
    update_job(str(job["id"]), retry_count=job["retry_count"] + (1 if job["slurm_job_id"] else 0),
               comfy_prompt_id=None, submitted_at=None, slurm_job_id=session_id,
               status="starting", error=None)
    return get_job(str(job["id"]))


def ended_session(job: dict, session: dict) -> None:
    job_id = session["slurm_job_id"]
    startup_failure = (job["slurm_job_id"] == job_id and not session["ready_at"]
                       and not job["comfy_prompt_id"])
    if startup_failure:
        try:
            state = SSH.slurm_final_state(job_id)
            lines = SSH.tail_log(job_id).strip().splitlines()
            detail = lines[-1][-650:] if lines else "No Slurm log output"
        except Exception as error:
            state, detail = "UNKNOWN", str(error)
    clear_session()
    if startup_failure:
        raise RuntimeError(f"Slurm job {job_id} failed before ComfyUI was ready ({state}): {detail}")
    raise Pending("Slurm job ended; starting a new allocation")


def ensure_session(job: dict) -> dict:
    session = get_session()
    if not session:
        if job["slurm_job_id"] and job["retry_count"] >= 1:
            raise RuntimeError("Generation interrupted by Slurm allocation twice")
        try:
            job_id = SSH.submit()
        except SSHUnavailable as error:
            raise RuntimeError(f"Slurm submission outcome unknown after SSH loss: {error}") from error
        log.info("Submitted Slurm job %s", job_id)
        save_session(job_id)
        bind_allocation(job, job_id)
        raise Pending("Waiting for Slurm job startup")

    if not session["host"] or not session["port"]:
        try:
            startup_log = SSH.read_log(session["slurm_job_id"])
            host, port = parse_comfy_endpoint(startup_log)
        except Exception as error:
            state = SSH.slurm_state(session["slurm_job_id"])
            if state not in {"PENDING", "CONFIGURING", "RUNNING", "COMPLETING"}:
                ended_session(job, session)
            if state in {"PENDING", "CONFIGURING"}:
                bind_allocation(job, session["slurm_job_id"])
                raise Pending(f"Waiting for Slurm allocation ({state})") from error
            if not session["running_at"]:
                with db() as connection:
                    connection.execute("UPDATE hpc_session SET running_at = now() WHERE id = 1")
                session = get_session()
            run_age = (datetime.now(timezone.utc) - session["running_at"]).total_seconds()
            if run_age > int(setting("HPC_STARTUP_TIMEOUT_SECONDS", "1200")):
                clear_session()
                raise RuntimeError(f"Slurm startup timed out: {error}") from error
            raise Pending(f"Waiting for ComfyUI startup log: {error}") from error
        save_session(session["slurm_job_id"], host, port)
        session = get_session()

    if not session["running_at"]:
        with db() as connection:
            connection.execute("UPDATE hpc_session SET running_at = now() WHERE id = 1")
        session = get_session()
    if SSH.endpoint == (session["host"], session["port"]) and SSH.healthy():
        if not session["ready_at"]:
            with db() as connection:
                connection.execute("UPDATE hpc_session SET ready_at = now() WHERE id = 1")
            session = get_session()
        return session
    if not SSH.slurm_active(session["slurm_job_id"]):
        ended_session(job, session)
    SSH.start_tunnel(session["host"], session["port"])
    if not SSH.wait_healthy(10):
        run_age = (datetime.now(timezone.utc) - session["running_at"]).total_seconds()
        if not session["ready_at"] and run_age > int(setting("HPC_STARTUP_TIMEOUT_SECONDS", "1200")):
            clear_session()
            raise Pending("ComfyUI did not become healthy; starting a new allocation")
        raise Pending("Waiting for ComfyUI through SSH tunnel")
    if not session["ready_at"]:
        with db() as connection:
            connection.execute("UPDATE hpc_session SET ready_at = now() WHERE id = 1")
    return session


def comfy(method: str, path: str, **kwargs) -> requests.Response:
    base_url = setting("COMFY_EXTERNAL_URL").rstrip("/") or SSH.url
    response = requests.request(method, f"{base_url}{path}", timeout=60, **kwargs)
    response.raise_for_status()
    return response


def submit_video(job: dict) -> str:
    suffix = Path(job["input_key"]).suffix
    with NamedTemporaryFile(suffix=suffix) as file:
        S3.download_fileobj(BUCKET, job["input_key"], file)
        file.flush()
        file.seek(0)
        with open(file.name, "rb") as image:
            upload = comfy("POST", "/upload/image", files={"image": (f"{job['id']}{suffix}", image)},
                           data={"type": "input", "subfolder": "ltx-api", "overwrite": "true"}).json()
        name = upload["name"]
        subfolder = upload.get("subfolder", "")
        uploaded_name = f"{subfolder}/{name}" if subfolder else name
        workflow = build_workflow(Path(file.name), uploaded_name, job["prompt"],
                                  job["seed"], job["duration_seconds"], str(job["id"]))
    response = comfy("POST", "/prompt", json={"prompt": workflow}).json()
    if not response.get("prompt_id"):
        raise RuntimeError(f"ComfyUI rejected workflow: {str(response)[:500]}")
    return response["prompt_id"]


def poll_video(job: dict) -> None:
    prompt_id = job["comfy_prompt_id"]
    history = comfy("GET", f"/history/{prompt_id}").json()
    record = history.get(prompt_id)
    if not record:
        limit = int(setting("GENERATION_TIMEOUT_SECONDS", "7200"))
        if job["submitted_at"] and (datetime.now(timezone.utc) - job["submitted_at"]).total_seconds() > limit:
            raise RuntimeError("ComfyUI generation timed out")
        raise Pending("ComfyUI generation is still running")
    status = record.get("status", {})
    if status.get("status_str") == "error":
        raise RuntimeError(f"ComfyUI generation failed: {str(status.get('messages', []))[:500]}")
    if not status.get("completed"):
        raise Pending("ComfyUI generation is still running")
    output = video_from_history(history, prompt_id)
    if not output:
        raise RuntimeError("ComfyUI completed but SaveVideo returned no video file")
    name = output["filename"]
    extension = Path(name).suffix.lower()
    key = f"videos/{job['id']}{extension}"
    with comfy("GET", "/view", params={
        "filename": name, "subfolder": output.get("subfolder", ""),
        "type": output.get("type", "output"),
    }, stream=True) as response:
        with NamedTemporaryFile() as file:
            for chunk in response.iter_content(1024 * 1024):
                if chunk:
                    file.write(chunk)
            if file.tell() == 0:
                raise RuntimeError("ComfyUI returned an empty video")
            file.seek(0)
            S3.upload_fileobj(file, BUCKET, key, ExtraArgs={"ContentType": media_type(extension)})
    update_job(str(job["id"]), status="completed", output_key=key, error=None)
    log.info("Completed video job %s", job["id"])


def process_job(job: dict) -> None:
    if setting("COMFY_EXTERNAL_URL"):
        comfy("GET", "/system_stats")
    else:
        session = ensure_session(job)
        session_id = session["slurm_job_id"]
        job = bind_allocation(job, session_id)
    if not job["comfy_prompt_id"]:
        prompt_id = submit_video(job)
        update_job(str(job["id"]), comfy_prompt_id=prompt_id, status="running",
                   submitted_at=datetime.now(timezone.utc))
        log.info("Submitted video job %s as ComfyUI prompt %s", job["id"], prompt_id)
    else:
        poll_video(job)


def worker_loop() -> None:
    while not STOP.is_set():
        try:
            with db() as connection:
                job = connection.execute("""
                    SELECT * FROM video_jobs WHERE status IN ('queued', 'starting', 'running')
                    ORDER BY CASE WHEN status = 'running' THEN 0
                                  WHEN status = 'starting' THEN 1 ELSE 2 END, created_at
                    LIMIT 1
                """).fetchone()
            if job:
                try:
                    process_job(job)
                except Pending as pending:
                    log.info("Job %s: %s", job["id"], pending)
                except SSHUnavailable as error:
                    log.warning("Job %s: %s; keeping it queued", job["id"], error)
                except requests.RequestException as error:
                    log.warning("ComfyUI connection issue for %s: %s", job["id"], error)
                    if isinstance(error, requests.HTTPError) and error.response is not None and error.response.status_code < 500:
                        update_job(str(job["id"]), status="failed", error=f"ComfyUI rejected request: {str(error)[:500]}")
                        continue
                    if not setting("COMFY_EXTERNAL_URL") and not SSH.healthy():
                        # Reconnect to the same allocation first. Slurm state decides if it expired.
                        SSH.stop_tunnel()
                except Exception as error:
                    log.exception("Job %s failed", job["id"])
                    update_job(str(job["id"]), status="failed", error=str(error)[:1000])
        except Exception:
            log.exception("Worker cycle failed")
        STOP.wait(5)


def media_type(extension: str) -> str:
    return {".mp4": "video/mp4", ".webm": "video/webm", ".mov": "video/quicktime",
            ".mkv": "video/x-matroska"}.get(extension, "application/octet-stream")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    initialize()
    STOP.clear()
    thread = Thread(target=worker_loop, name="ltx-worker", daemon=True)
    thread.start()
    yield
    STOP.set()
    thread.join(timeout=10)
    SSH.stop_tunnel()


app = FastAPI(title="LTX 2.5 video API", lifespan=lifespan)


def authenticated(authorization: str | None = Header(default=None)) -> None:
    expected = f"Bearer {setting('LTX_API_KEY')}"
    if not authorization or not hmac.compare_digest(authorization, expected):
        raise HTTPException(status_code=401, detail="Valid API key required")


@app.get("/healthz")
def health():
    try:
        with db() as connection:
            connection.execute("SELECT 1")
        S3.head_bucket(Bucket=BUCKET)
    except Exception:
        raise HTTPException(503, "Database or object storage unavailable")
    return {"status": "ok"}


@app.get("/v1/movements", dependencies=[Depends(authenticated)])
def list_movements():
    return [{"id": item["id"], "name": item["name"]} for item in MOVEMENTS.values()]


async def only_video_fields(request: Request):
    extra = set(await request.form()) - {"image", "movement_id"}
    if extra:
        raise HTTPException(422, f"Unexpected fields: {', '.join(sorted(extra))}")


@app.post("/v1/videos", status_code=202,
          dependencies=[Depends(authenticated), Depends(only_video_fields)])
def create_video(image: UploadFile = File(...), movement_id: str = Form(...)):
    movement = MOVEMENTS.get(movement_id)
    if not movement:
        raise HTTPException(422, "Unknown movement_id; see GET /v1/movements")

    maximum = int(setting("MAX_IMAGE_BYTES", "20971520"))
    body = BytesIO()
    while chunk := image.file.read(1024 * 1024):
        body.write(chunk)
        if body.tell() > maximum:
            raise HTTPException(413, "Image is too large")
    if not body.tell():
        raise HTTPException(422, "Image is empty")
    body.seek(0)
    try:
        with Image.open(body) as decoded:
            fmt = decoded.format
            decoded.verify()
    except (UnidentifiedImageError, OSError, ValueError):
        raise HTTPException(422, "Invalid image")
    if fmt not in {"JPEG", "PNG", "WEBP"}:
        raise HTTPException(422, "Image must be JPEG, PNG, or WebP")
    extension = {"JPEG": ".jpg", "PNG": ".png", "WEBP": ".webp"}[fmt]
    content_type = {"JPEG": "image/jpeg", "PNG": "image/png", "WEBP": "image/webp"}[fmt]
    job_id = str(uuid4())
    key = f"inputs/{job_id}{extension}"
    body.seek(0)
    try:
        S3.upload_fileobj(body, BUCKET, key, ExtraArgs={"ContentType": content_type})
        with db() as connection:
            connection.execute("""
                INSERT INTO video_jobs (id, status, movement_id, prompt, seed, duration_seconds, input_key)
                VALUES (%s::uuid, 'queued', %s, %s, %s, %s, %s)
            """, (job_id, movement_id, movement["prompt"], movement["seed"],
                  movement["duration_seconds"], key))
    except Exception:
        S3.delete_object(Bucket=BUCKET, Key=key)
        raise
    return {"id": job_id, "movement_id": movement_id, "status": "queued",
            "status_url": f"/v1/videos/{job_id}"}


@app.get("/v1/videos/{job_id}", dependencies=[Depends(authenticated)])
def video_status(job_id: str):
    try:
        UUID(job_id)
    except ValueError:
        raise HTTPException(404, "Video job not found")
    job = get_job(job_id)
    if not job:
        raise HTTPException(404, "Video job not found")
    result = {"id": str(job["id"]), "movement_id": job["movement_id"], "status": job["status"],
              "created_at": job["created_at"], "updated_at": job["updated_at"],
              "retry_count": job["retry_count"]}
    if job["status"] == "completed":
        result["download_url"] = f"/v1/videos/{job_id}/download"
    if job["status"] == "failed":
        result["error"] = job["error"]
    return result


@app.get("/v1/videos/{job_id}/download", dependencies=[Depends(authenticated)])
def download_video(job_id: str):
    try:
        UUID(job_id)
    except ValueError:
        raise HTTPException(404, "Video job not found")
    job = get_job(job_id)
    if not job:
        raise HTTPException(404, "Video job not found")
    if job["status"] != "completed" or not job["output_key"]:
        raise HTTPException(409, "Video is not ready")
    item = S3.get_object(Bucket=BUCKET, Key=job["output_key"])
    body = item["Body"]

    def chunks():
        try:
            for chunk in body.iter_chunks(chunk_size=1024 * 1024):
                if chunk:
                    yield chunk
        finally:
            body.close()

    ext = Path(job["output_key"]).suffix.lower()
    return StreamingResponse(chunks(), media_type=media_type(ext), headers={
        "Content-Disposition": f'attachment; filename="{job_id}{ext}"',
        "Content-Length": str(item["ContentLength"]),
    })


@app.get("/v1/videos/{job_id}/logs", dependencies=[Depends(authenticated)])
def video_logs(job_id: str, lines: int = Query(default=100, ge=1, le=200)):
    try:
        UUID(job_id)
    except ValueError:
        raise HTTPException(404, "Video job not found")
    job = get_job(job_id)
    if not job:
        raise HTTPException(404, "Video job not found")
    slurm_id = job["slurm_job_id"]
    if not slurm_id:
        return {"slurm_job_id": None, "slurm_state": None, "reason": None,
                "log_available": False, "log": ""}
    try:
        state, reason = SSH.slurm_status(slurm_id)
        available, log_text = SSH.log_tail(slurm_id, lines)
    except SSHUnavailable as error:
        raise HTTPException(503, f"HPC SSH temporarily unavailable: {error}")
    except RuntimeError as error:
        raise HTTPException(502, f"Could not read Slurm log: {error}")
    return {"slurm_job_id": slurm_id, "slurm_state": state, "reason": reason,
            "log_available": available, "log": log_text}
