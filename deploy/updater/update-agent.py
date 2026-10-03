#!/usr/bin/env python3
"""Deployment updater: polls Elastio for latest-only upgrades. Run outside the agent."""
import base64
import contextlib
import json
import os
import pathlib
import shutil
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

AGENT_IMAGE = "elastio-database-monitoring-agent"


def command(*args, env=None, stdin=None):
    # Deployment commands may contain credentials in their output: never echo it.
    # A secret goes in on stdin, never in args, which any local user can read in ps.
    result = subprocess.run(args, capture_output=True, text=True, env=env, input=stdin, timeout=600)
    if result.returncode:
        raise RuntimeError(f"{args[0]} operation failed; inspect deployment logs")
    return result.stdout


class NoAgentId(RuntimeError):
    """ELASTIO_DBMON_AGENT_ID is unset or empty."""


def agent_id():
    # Empty is the same as unset: the Terraform module always passes the
    # variable, empty until the operator copies the id from Elastio. Elastio
    # has no route that names an agent from its token alone -- /register
    # returns the id, but only for a full registration from the agent itself,
    # and an updater that re-registered with a payload of its own would be
    # rewriting the agent's identity. So the id is configured, not discovered.
    value = os.environ.get("ELASTIO_DBMON_AGENT_ID", "").strip()
    if not value:
        raise NoAgentId("ELASTIO_DBMON_AGENT_ID is not set")
    return value


def api(path, body=None):
    url = os.environ["ELASTIO_DBMON_SERVER_URL"].rstrip("/") + "/agents/" + agent_id() + path
    # An explicit User-Agent: Elastio sits behind Cloudflare, whose browser
    # integrity check refuses urllib's default ("Python-urllib/3.x") with 403,
    # error 1010, before the request reaches Elastio (#24).
    headers = {"Authorization": "Bearer " + os.environ["ELASTIO_DBMON_API_KEY"], "X-Quell-Agent": "deployment-updater/1",
               "User-Agent": USER_AGENT, "Content-Type": "application/json"}
    request = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else None, headers=headers)
    with urllib.request.urlopen(request, timeout=30) as reply:
        raw = reply.read()
        return json.loads(raw) if raw else None


def report(job, status, version="", detail=""):
    return api("/update/report", {"request_id": job["request_id"], "status": status, "target_version": version, "detail": detail})


def channel():
    value = os.environ.get("ELASTIO_DBMON_UPDATE_CHANNEL", "production")
    if value not in ("production", "development"):
        raise RuntimeError("update channel must be production or development")
    return value


def public_repository():
    # Derived locally, never taken from a reply: the fallback has to work when
    # Elastio cannot be asked anything at all.
    registry = "elastio" if channel() == "production" else "elastio-development"
    return "public.ecr.aws/" + registry + "/" + AGENT_IMAGE


def latest_image():
    return public_repository() + ":latest"


# Where the updater image keeps the signing key it was built with, one file per
# channel; see Dockerfile. An explicit ELASTIO_DBMON_UPDATE_PUBLIC_KEY wins.
BAKED_KEYS = pathlib.Path("/etc/elastio-dbmon/keys")


def signing_key():
    configured = os.environ.get("ELASTIO_DBMON_UPDATE_PUBLIC_KEY", "").strip()
    key = pathlib.Path(configured) if configured else BAKED_KEYS / f"cosign-{channel()}.pub"
    if not key.is_file():
        raise RuntimeError("configure the trusted Elastio image signing public key")
    return key


def verify(reference, env=None):
    command("cosign", "verify", "--key", str(signing_key()), reference, env=env)


def resolve(repository, env=None, daemonless=False):
    """Pull repository:latest, return (version, repository@digest), verified."""
    if daemonless:
        return resolve_daemonless(repository, env=env)
    image = repository + ":latest"
    command("docker", "pull", image, env=env)
    data = json.loads(command("docker", "image", "inspect", image, env=env))[0]
    version = (data["Config"].get("Labels") or {}).get("org.opencontainers.image.version")
    digest = next(d for d in data["RepoDigests"] if d.startswith(repository + "@sha256:"))
    if not version:
        raise RuntimeError("published image has no version label")
    verify(digest, env=env)
    return version, digest


def inspect_daemonless(repository, env=None):
    """(version, repository@digest) of repository:latest, read from the registry without a daemon."""
    digest = command("crane", "digest", repository + ":latest", env=env).strip()
    if not digest.startswith("sha256:"):
        raise RuntimeError("registry returned no digest for latest")
    reference = repository + "@" + digest
    config = json.loads(command("crane", "config", reference, env=env))
    version = ((config.get("config") or {}).get("Labels") or {}).get("org.opencontainers.image.version")
    if not version:
        raise RuntimeError("published image has no version label")
    return version, reference


def resolve_daemonless(repository, env=None):
    version, reference = inspect_daemonless(repository, env=env)
    verify(reference, env=env)
    return version, reference


class PathFailed(Exception):
    """The registry path failed at a named step; the updater falls back."""

    def __init__(self, step):
        super().__init__(step + " failed")
        self.step = step


def pull_credential():
    try:
        reply = api("/update/pull-credential", {"channel": channel()})
    except urllib.error.HTTPError as error:
        # 503 carries {"error", "fallback"}: Elastio has no credential to give.
        raise PathFailed(f"pull-credential (HTTP {error.code})") from None
    except Exception:
        raise PathFailed("pull-credential (Elastio unreachable)") from None
    try:
        registry = reply["registry"]
        username, password = reply["username"], reply["password"]
        image = reply["images"]["agent"]
    except (KeyError, TypeError):
        raise PathFailed("pull-credential (malformed reply)") from None
    # The reply names a registry, never an arbitrary image: a server that could
    # point the updater anywhere could serve an older signed agent.
    if not (registry and username and password) or image != f"{registry}/{channel()}/{AGENT_IMAGE}":
        raise PathFailed("pull-credential (unexpected image)")
    return registry, username, password, image


@contextlib.contextmanager
def registry_login(registry, username, password):
    """Docker and cosign environment logged in to the registry, in a throwaway DOCKER_CONFIG."""
    directory = tempfile.mkdtemp(prefix="elastio-dbmon-registry-")
    try:
        # A config that already holds an auth entry stops Docker detecting a
        # host credential store (pass, secretservice, osxkeychain), which would
        # keep the password after this directory is gone.
        (pathlib.Path(directory) / "config.json").write_text(json.dumps({"auths": {registry: {}}}))
        env = dict(os.environ, DOCKER_CONFIG=directory)
        try:
            command("docker", "login", "--username", username, "--password-stdin", registry, env=env, stdin=password)
        except Exception:
            raise PathFailed("registry login") from None
        yield env
    finally:
        shutil.rmtree(directory, ignore_errors=True)


@contextlib.contextmanager
def registry_config(registry, username, password):
    """crane and cosign environment authenticated to the registry, with no daemon and no login.

    The auth entry is written straight into a throwaway DOCKER_CONFIG, so no
    credential helper or store is ever consulted or written: the password
    lives in one 0600 file in a 0700 directory, removed on the way out.
    """
    directory = tempfile.mkdtemp(prefix="elastio-dbmon-registry-")
    try:
        path = pathlib.Path(directory) / "config.json"
        auth = base64.b64encode(f"{username}:{password}".encode()).decode()
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w") as config:
            json.dump({"auths": {registry: {"auth": auth}}}, config)
        yield dict(os.environ, DOCKER_CONFIG=directory)
    finally:
        shutil.rmtree(directory, ignore_errors=True)


def via_registry_daemonless():
    registry, username, password, image = pull_credential()
    with registry_config(registry, username, password) as env:
        try:
            version, reference = inspect_daemonless(image, env=env)
        except Exception:
            raise PathFailed("registry resolve") from None
        try:
            verify(reference, env=env)
        except Exception:
            raise PathFailed("signature verification through the registry") from None
    return version, reference


def via_registry():
    registry, username, password, image = pull_credential()
    with registry_login(registry, username, password) as env:
        try:
            command("docker", "pull", image + ":latest", env=env)
        except Exception:
            raise PathFailed("registry pull") from None
        data = json.loads(command("docker", "image", "inspect", image + ":latest", env=env))[0]
        version = (data["Config"].get("Labels") or {}).get("org.opencontainers.image.version")
        digest = next((d for d in data["RepoDigests"] if d.startswith(image + "@sha256:")), None)
        if not version or not digest:
            raise PathFailed("registry resolve")
        try:
            verify(digest, env=env)
        except Exception:
            raise PathFailed("signature verification through the registry") from None
    return version, digest


def resolve_latest(deployment):
    """(version, image to deploy, path) -- registry first, ECR Public on any failure."""
    public = public_repository()
    # ECS runs this updater on Fargate, which has no Docker daemon: everything
    # is read from the registries directly. Docker and VM keep pulling, which
    # is what puts the image in the local cache a restart depends on.
    daemonless = deployment == "ecs"
    try:
        version, digest = via_registry_daemonless() if daemonless else via_registry()
        path = "via registry"
    except Exception as error:
        step = error.step if isinstance(error, PathFailed) else "registry path"
        print(f"Registry pull path unavailable ({step}); falling back to ECR Public", flush=True)
        version, digest = resolve(public, daemonless=daemonless)
        return version, digest, f"via ECR Public (registry unavailable: {step})"
    if deployment != "ecs":
        # Pulled into the local image cache, so a restart never needs the registry.
        return version, digest, path
    # Fargate keeps no image cache and re-pulls on every task restart, so the
    # task definition must not depend on the registry being up, or holding a
    # credential that expires in an hour. The registry decided and verified
    # WHAT is deployed; ECS runs the same digest from ECR Public, which is
    # confirmed to exist and verify there first.
    reference = public + "@" + digest.split("@", 1)[1]
    try:
        verify(reference)
    except Exception:
        raise RuntimeError("the digest resolved through the registry is not published and signed on ECR Public") from None
    return version, reference, path


# Fields describe_task_definition returns that register_task_definition refuses.
TASK_DEFINITION_READ_ONLY = ("taskDefinitionArn", "revision", "status", "requiresAttributes", "compatibilities",
                             "registeredAt", "registeredBy", "deregisteredAt")


def ecs_client():
    import boto3  # Only the ECS path needs it; Docker and VM hosts need not install it.
    return boto3.client("ecs")


def restart_ecs(image):
    cluster = os.environ["ELASTIO_DBMON_ECS_CLUSTER"]
    service = os.environ["ELASTIO_DBMON_ECS_SERVICE"]
    name = os.environ.get("ELASTIO_DBMON_ECS_CONTAINER", "").strip() or "elastio-dbmon-agent"
    ecs = ecs_client()
    services = ecs.describe_services(cluster=cluster, services=[service])["services"]
    if len(services) != 1:
        raise RuntimeError("configured ECS agent service was not found")
    task = ecs.describe_task_definition(taskDefinition=services[0]["taskDefinition"])["taskDefinition"]
    containers = [c for c in task["containerDefinitions"] if c["name"] == name]
    if len(containers) != 1:
        raise RuntimeError("configured ECS agent container was not found")
    # Only the agent's image changes: secrets, sidecars, volumes, sizing and
    # networking are copied as they are. The copy is never written to disk.
    containers[0]["image"] = image
    for key in TASK_DEFINITION_READ_ONLY:
        task.pop(key, None)
    arn = ecs.register_task_definition(**task)["taskDefinition"]["taskDefinitionArn"]
    # The full family:revision ARN: the module's IAM policy allows
    # UpdateService only with a task definition of the agent's family named so.
    ecs.update_service(cluster=cluster, service=service, taskDefinition=arn)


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
        version, image, path = resolve_latest(deployment)
        # Even if the image was cached, inspect the freshly resolved latest digest.
        if version == job["current_version"]:
            # A check is not a rollout and must not show a replacement completed.
            report(job, "idle", version, f"Already running the latest published version ({path})")
            return
        report(job, "restarting", version, path)
        {"ecs": restart_ecs, "docker": restart_docker, "vm": restart_vm}[deployment](image)
        report(job, "verifying", version, path)
    except Exception as error:
        if claimed:
            try:
                report(job, "failed", version, str(error)[:1024])
            except Exception:
                pass
        print("Update did not complete; inspect updater and deployment status", flush=True)


USER_AGENT = "elastio-dbmon-updater/1"


def failure(error):
    """What a failed poll says: enough to act on, never a URL, token or credential."""
    if isinstance(error, urllib.error.HTTPError):
        return f"Elastio answered HTTP {error.code}"
    if isinstance(error, urllib.error.URLError):
        return f"cannot reach Elastio ({type(error.reason).__name__})"
    return f"update failed ({type(error).__name__})"


# How often an updater without an agent id says so.
NO_AGENT_ID_EVERY = 300


def main():
    deployment = os.environ["ELASTIO_DBMON_DEPLOYMENT"]
    if deployment not in ("ecs", "docker", "vm"):
        raise RuntimeError("unsupported deployment")
    while True:
        try:
            agent_id()
        except NoAgentId:
            # Stays up rather than exiting, so ECS does not restart it in a
            # loop; the fix is a configuration change, which redeploys it.
            print("ELASTIO_DBMON_AGENT_ID is empty: set the deployment's agent_id to the id the agent logs on "
                  "every start (\"registered as <id>\"). Updates are off until then.", flush=True)
            time.sleep(NO_AGENT_ID_EVERY)
            continue
        break
    while True:
        try:
            job = api("/update/work?deployment=" + deployment + "&channel=" + os.environ.get("ELASTIO_DBMON_UPDATE_CHANNEL", "production"))
            if job["status"] == "queued":
                update(job, deployment)
        except Exception as error:
            print("Updater: " + failure(error) + "; retrying", flush=True)
        time.sleep(5)


if __name__ == "__main__":
    main()
