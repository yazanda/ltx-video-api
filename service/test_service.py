import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

os.environ.setdefault("MINIO_ROOT_USER", "test")
os.environ.setdefault("MINIO_ROOT_PASSWORD", "test")
os.environ.setdefault("WORKFLOW_PATH", str(Path(__file__).resolve().parents[1] / "workflow/ltx2_5_i2v.json"))

from PIL import Image
from fastapi import HTTPException

from service import app as service_app
from service.core import SSHComfy, SSHUnavailable, build_workflow, parse_comfy_endpoint, parse_job_id, video_from_history


class IntegrationPiecesTest(unittest.TestCase):
    def test_selected_movement_supplies_prompt_seed_and_duration(self):
        movement = service_app.MOVEMENTS["chair_seated_front_strict_fullmove"]
        with tempfile.TemporaryDirectory() as directory:
            image_path = Path(directory) / "first.png"
            Image.new("RGB", (576, 1024)).save(image_path)
            workflow = build_workflow(image_path, "first.png", movement["prompt"],
                                      movement["seed"], movement["duration_seconds"], "job")
        self.assertEqual(workflow["398:376"]["inputs"]["value"], movement["prompt"])
        self.assertEqual(workflow["398:339"]["inputs"]["noise_seed"], 761550284307119)
        self.assertEqual(workflow["398:362"]["inputs"]["value"], 6)

    def test_unknown_movement_rejected_before_upload(self):
        with self.assertRaises(HTTPException) as error:
            service_app.create_video(image=Mock(), movement_id="unknown")
        self.assertEqual(error.exception.status_code, 422)

    def test_healthy_tunnel_keeps_working_when_master_ssh_is_unavailable(self):
        session = {"host": "192.168.200.5", "port": 49100, "running_at": "set",
                   "slurm_job_id": "149100", "ready_at": "set"}
        with patch.object(service_app, "get_session", return_value=session), \
             patch.object(service_app.SSH, "endpoint", (session["host"], session["port"])), \
             patch.object(service_app.SSH, "healthy", return_value=True), \
             patch.object(service_app.SSH, "slurm_active") as slurm_active:
            self.assertEqual(service_app.ensure_session({}), session)
            slurm_active.assert_not_called()

    def test_log_parsing(self):
        with patch.dict(os.environ, {
            "HPC_JOB_ID_PATTERN": r"Submitted batch job (?P<job_id>\d+)",
            "COMFY_HOST_PATTERN": r"@(?P<host>[A-Za-z0-9.-]+)",
            "COMFY_PORT_PATTERN": r"-L\s+\d+:127\.0\.0\.1:(?P<port>\d+)",
        }):
            self.assertEqual(parse_job_id("Submitted batch job 68742"), "68742")
            self.assertEqual(parse_comfy_endpoint(
                "ssh -N -L 38916:127.0.0.1:38916 yazanda@192.168.200.5"
            ), ("192.168.200.5", 38916))

    def test_workflow_uses_uploaded_image_and_request_values(self):
        with tempfile.TemporaryDirectory() as directory:
            image_path = Path(directory) / "first.png"
            Image.new("RGB", (576, 1024)).save(image_path)
            workflow = build_workflow(image_path, "ltx-api/first.png", "Stand up", 123, 6, "abc")
        self.assertEqual(workflow["395"]["inputs"]["image"], "ltx-api/first.png")
        self.assertEqual(workflow["398:376"]["inputs"]["value"], "Stand up")
        self.assertEqual(workflow["398:339"]["inputs"]["noise_seed"], 123)
        self.assertEqual(workflow["398:338"]["inputs"]["noise_seed"], 123)
        self.assertEqual(workflow["398:362"]["inputs"]["value"], 6)
        self.assertEqual(workflow["403"]["inputs"]["aspect_ratio"], "9:16 (Portrait Widescreen)")
        self.assertNotIn("audio", workflow["398:370"]["inputs"])
        self.assertEqual(workflow["75"]["inputs"]["filename_prefix"], "ltx-api/abc")

    def test_savevideo_result_in_images_bucket(self):
        history = {"prompt-1": {"outputs": {"75": {"images": [
            {"filename": "abc_00001_.mp4", "subfolder": "ltx-api", "type": "output"}
        ]}}}}
        self.assertEqual(video_from_history(history, "prompt-1")["filename"], "abc_00001_.mp4")

    def test_one_retry_when_slurm_allocation_changes(self):
        job = {"id": "job-1", "slurm_job_id": "old", "retry_count": 0, "comfy_prompt_id": "old-prompt"}
        updated = {**job, "slurm_job_id": "new", "retry_count": 1, "comfy_prompt_id": None}
        with patch.dict(os.environ, {"COMFY_EXTERNAL_URL": ""}), \
             patch.object(service_app, "ensure_session", return_value={"slurm_job_id": "new"}), \
             patch.object(service_app, "update_job") as update, \
             patch.object(service_app, "get_job", return_value=updated), \
             patch.object(service_app, "submit_video", return_value="new-prompt"):
            service_app.process_job(job)
            self.assertEqual(update.call_args_list[0].kwargs["retry_count"], 1)
            with self.assertRaisesRegex(RuntimeError, "twice"):
                service_app.process_job({**job, "retry_count": 1})

    def test_existing_tunnel_skips_slurm(self):
        job = {"id": "external-test", "comfy_prompt_id": None}
        with patch.dict(os.environ, {"COMFY_EXTERNAL_URL": "http://host.docker.internal:47776"}), \
             patch.object(service_app, "comfy"), \
             patch.object(service_app, "ensure_session") as ensure, \
             patch.object(service_app, "submit_video", return_value="prompt-1"), \
             patch.object(service_app, "update_job") as update:
            service_app.process_job(job)
            ensure.assert_not_called()
            self.assertEqual(update.call_args.kwargs["status"], "running")

    def test_failed_startup_reports_slurm_error_without_retry(self):
        job = {"slurm_job_id": "143750", "comfy_prompt_id": None}
        session = {"slurm_job_id": "143750", "ready_at": None}
        with patch.object(service_app.SSH, "slurm_final_state", return_value="FAILED"), \
             patch.object(service_app.SSH, "tail_log", return_value="ImportError: libtorch_cpu.so failed"), \
             patch.object(service_app, "clear_session"):
            with self.assertRaisesRegex(RuntimeError, "libtorch_cpu"):
                service_app.ended_session(job, session)

    def test_master_connection_drop_is_transient(self):
        with patch("service.core.subprocess.run", return_value=Mock(returncode=255, stderr="Connection closed by host port 22")):
            with self.assertRaises(SSHUnavailable):
                SSHComfy().on_master("squeue -h -j 147779")

    def test_pending_job_has_no_log_yet(self):
        with patch.object(SSHComfy, "on_master", return_value=""):
            self.assertEqual(SSHComfy().log_tail("147779"), (False, ""))


if __name__ == "__main__":
    unittest.main()
