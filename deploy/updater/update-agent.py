#!/usr/bin/env python3
"""Deployment updater: polls Elastio for latest-only upgrades. Run outside the agent."""
import json
import os
import pathlib
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


def command(*args, env=None):
    # Deployment commands may contain credentials in their output: never echo it.
    result = subprocess.run(args, capture_output=True, text=True, env=env, timeout=600)
    if result.returncode:
        raise RuntimeError(f"{args[0]} operation failed; inspect deployment logs")
    return result.stdout


def api(path, body=None):
    url = os.environ["ELASTIO_DBMON_SERVER_URL"].rstrip("/") + "/agents/" + os.environ["ELASTIO_DBMON_AGENT_ID"] + path
    headers = {"Authorization": "Bearer " + os.environ["ELASTIO_DBMON_API_KEY"], "X-Quell-Agent": "deployment-updater/1", "Content-Type": "application/json"}
    request = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else None, headers=headers)
    with urllib.request.urlopen(request, timeout=30) as reply:
        raw = reply.read()
        return json.loads(raw) if raw else None


def report(job, status, version="", detail=""):
    return api("/update/report", {"request_id": job["request_id"], "status": status, "target_version": version, "detail": detail})


def latest_image():
    channel = os.environ.get("ELASTIO_DBMON_UPDATE_CHANNEL", "production")
    if channel not in ("production", "development"):
        raise RuntimeError("update channel must be production or development")
    registry = "elastio" if channel == "production" else "elastio-development"
    return "public.ecr.aws/" + registry + "/elastio-database-monitoring-agent:latest"


def pull_latest():
    image = latest_image()
    command("docker", "pull", image)
    data = json.loads(command("docker", "image", "inspect", image))[0]
    version = data["Config"]["Labels"]["org.opencontainers.image.version"]
    digest = next(d for d in data["RepoDigests"] if d.startswith(image.rsplit(":", 1)[0] + "@sha256:"))
    if not version:
        raise RuntimeError("published image has no version label")
    key = pathlib.Path(os.environ["ELASTIO_DBMON_UPDATE_PUBLIC_KEY"])
    if not key.is_file():
        raise RuntimeError("configure the trusted Elastio image signing public key")
    command("cosign", "verify", "--key", str(key), digest)
    return version, digest


def restart_ecs(image):
    cluster = os.environ["ELASTIO_DBMON_ECS_CLUSTER"]
    service = os.environ["ELASTIO_DBMON_ECS_SERVICE"]
    name = os.environ.get("ELASTIO_DBMON_ECS_CONTAINER", "elastio-dbmon-agent")
    deployment = json.loads(command("aws", "ecs", "describe-services", "--cluster", cluster, "--services", service))["services"][0]
    task = json.loads(command("aws", "ecs", "describe-task-definition", "--task-definition", deployment["taskDefinition"]))["taskDefinition"]
    containers = [c for c in task["containerDefinitions"] if c["name"] == name]
    if len(containers) != 1:
        raise RuntimeError("configured ECS agent container was not found")
    containers[0]["image"] = image
    for key in ("taskDefinitionArn", "revision", "status", "requiresAttributes", "compatibilities", "registeredAt", "registeredBy", "deregisteredAt"):
        task.pop(key, None)
    # Private temporary file: task definitions may contain customer secrets.
    with tempfile.TemporaryDirectory() as directory:
        path = pathlib.Path(directory) / "task.json"
        path.write_text(json.dumps(task))
        path.chmod(0o600)
        arn = json.loads(command("aws", "ecs", "register-task-definition", "--cli-input-json", "file://" + str(path)))["taskDefinition"]["taskDefinitionArn"]
    command("aws", "ecs", "update-service", "--cluster", cluster, "--service", service, "--task-definition", arn)


def restart_docker(image):
    env = dict(os.environ, ELASTIO_DBMON_AGENT_IMAGE=image)
    compose = os.environ["ELASTIO_DBMON_COMPOSE_FILE"]
    service = os.environ.get("ELASTIO_DBMON_COMPOSE_SERVICE", "agent")
    config = json.loads(command("docker", "compose", "-f", compose, "config", "--format", "json", env=env))
    if config["services"][service].get("image") != image:
        raise RuntimeError("compose agent image must use ${ELASTIO_DBMON_AGENT_IMAGE}")
    command("docker", "compose", "-f", compose, "up", "-d", "--no-deps", service, env=env)
    # Refuse a compose file that ignored the image variable.
    container = command("docker", "compose", "-f", compose, "ps", "-q", service, env=env).strip()
    configured = json.loads(command("docker", "inspect", container))[0]["Config"]["Image"]
    if configured != image:
        raise RuntimeError("compose agent image must use ${ELASTIO_DBMON_AGENT_IMAGE}")


def restart_vm(image):
    binary = pathlib.Path(os.environ.get("ELASTIO_DBMON_BINARY", "/usr/local/bin/elastio-dbmon-agent"))
    service = os.environ.get("ELASTIO_DBMON_SYSTEMD_SERVICE", "elastio-dbmon-agent.service")
    container = command("docker", "create", image).strip()
    staged = binary.with_name(binary.name + ".update")
    backup = binary.with_name(binary.name + ".previous")
    try:
        command("docker", "cp", container + ":/usr/local/bin/elastio-dbmon-agent", str(staged))
        staged.chmod(0o755)
        if not binary.is_file():
            raise RuntimeError("configured agent binary does not exist")
        backup.write_bytes(binary.read_bytes())
        backup.chmod(binary.stat().st_mode)
        os.replace(staged, binary)
        try:
            command("systemctl", "restart", service)
        except Exception:
            os.replace(backup, binary)
            command("systemctl", "restart", service)
            raise
    finally:
        command("docker", "rm", container)
        staged.unlink(missing_ok=True)


def update(job, deployment):
    claimed = False
    version = ""
    try:
        report(job, "checking")
        claimed = True
        report(job, "downloading")
        version, image = pull_latest()
        # Even if the image was cached, inspect the freshly resolved latest digest.
        if version == job["current_version"]:
            # A check is not a rollout and must not show a replacement completed.
            report(job, "idle", version, "Already running the latest published version")
            return
        report(job, "restarting", version)
        {"ecs": restart_ecs, "docker": restart_docker, "vm": restart_vm}[deployment](image)
        report(job, "verifying", version)
    except Exception as error:
        if claimed:
            try:
                report(job, "failed", version, str(error)[:1024])
            except Exception:
                pass
        print("Update did not complete; inspect updater and deployment status", flush=True)


def main():
    deployment = os.environ["ELASTIO_DBMON_DEPLOYMENT"]
    if deployment not in ("ecs", "docker", "vm"):
        raise RuntimeError("unsupported deployment")
    while True:
        try:
            job = api("/update/work?deployment=" + deployment + "&channel=" + os.environ.get("ELASTIO_DBMON_UPDATE_CHANNEL", "production"))
            if job["status"] == "queued":
                update(job, deployment)
        except Exception:
            print("Updater cannot reach Elastio; retrying", flush=True)
        time.sleep(5)


if __name__ == "__main__":
    main()
