# Agent updates controlled by Elastio

Run `update-agent.py` as a supervised process **outside the agent it replaces**.
It checks in using the deployment's existing scoped agent token, receives manual
requests and opt-in automatic checks, resolves the latest published image, and
reports rollout stages. Completion requires the replacement agent to register
the resolved version. The UI never sends an executable, image URL or version.

Required environment:

- `ELASTIO_DBMON_SERVER_URL`: agent API base, ending in `/database-monitoring/agent`.
- `ELASTIO_DBMON_AGENT_ID`: the agent's id in Elastio; the agent logs it on every
  start as `registered as <id>`. Empty
  is treated as unset: the updater asks Elastio nothing and says, every five
  minutes, that the id is missing. It cannot be discovered: Elastio's only
  route that returns an agent id is the agent's own `/register`, which takes
  the agent's full registration, and an updater re-registering on the agent's
  behalf would be rewriting the agent's identity. Copy the id from Elastio once
  the agent has registered.
- `ELASTIO_DBMON_API_KEY`: existing deployment token; store with your secret manager.
- `ELASTIO_DBMON_UPDATE_PUBLIC_KEY`: local file containing the trusted Elastio artifact signing public key for this channel. The updater image carries its channel's key (`/etc/elastio-dbmon/keys/cosign-<channel>.pub`) and uses it when this is unset.
- `ELASTIO_DBMON_DEPLOYMENT`: `ecs`, `docker` or `vm`.
- `ELASTIO_DBMON_UPDATE_CHANNEL`: `production` (default) or `development` for UAT.

On a host, the updater needs Python 3.10+, Docker, cosign, and network access to Elastio,
to Elastio's image registry (`registry.devops.elastio.us`, or your appliance's
own registry) and to public ECR. It resolves the selected channel's `latest`
image to an immutable digest and verifies that digest with the configured
signing key before replacing any process. Manual updates cannot pin or downgrade. Automatic checks recur every five minutes
when enabled in the UI. It uses stage progress, not estimated download percentages.
Do not mount a Docker socket into the database monitoring agent.

## Where the image comes from

Each update tries the registry first and falls back to ECR Public:

1. **Registry.** The updater asks Elastio for a pull credential
   (`POST …/agents/{agent_id}/update/pull-credential`, with the same agent
   token). Elastio returns a short-lived, pull-only credential scoped to the
   agent and encryption-detector images of this channel. The updater puts it
   in a throwaway `DOCKER_CONFIG` directory, which is removed whether the
   update succeeds or fails, resolves `latest` to a digest, and runs
   `cosign verify` on that digest through the registry. Docker and VM
   deployments log Docker in there and pull; the password reaches Docker on
   standard input only. ECS has no daemon (below): the auth entry is written
   straight into the directory's `config.json` (mode 0600, directory 0700) for
   `crane` and `cosign` to read, so no `docker login` runs and no credential
   helper or store is ever involved. Either way it never appears on a command
   line, in a log line or in a job report.
2. **ECR Public.** If any of that fails -- Elastio answers 503 or cannot be
   reached, the login is refused, the pull or the signature check fails -- the
   updater logs a warning naming the step and resolves and verifies `latest`
   from `public.ecr.aws/elastio` (production) or
   `public.ecr.aws/elastio-development` (development) exactly as before. An
   outage of the registry delays nothing; it only changes the path.

The job detail in Elastio says which path was taken: `via registry`, or
`via ECR Public (registry unavailable: <step>)`.

The updater talks to Elastio and pulls images. **It never calls the registry's
API**, and nothing else on your side does either: the image pull, with the
credential Elastio handed out, is the only contact. The ECR Public location is
derived from the configured channel, not taken from Elastio's reply, and the
reply may only name `<registry>/<channel>/elastio-database-monitoring-agent`;
anything else is treated as a failure and falls back.

What is deployed is the verified digest:

- **Docker and native VM:** the image is run, or the binary extracted, by
  digest from whichever registry the updater used. It is in the local image
  cache, so a later restart does not need that registry.
- **ECS/Fargate:** Fargate keeps no image cache and pulls the image again
  every time a task starts, including the restarts ECS does on its own. A task
  definition that named the registry would make every future restart depend on
  the registry being reachable, with a credential that expires in an hour.
  So the task definition always names **ECR Public at the same digest**
  (`public.ecr.aws/…/elastio-database-monitoring-agent@sha256:…`), after the
  updater has confirmed that digest is published and verifies there. The
  registry still decides and verifies *what* is deployed; ECR Public is only
  where Fargate fetches it from. Release CI copies every image to both with an
  identical digest, so the two cannot differ.

## ECS/Fargate

The Terraform module (`elastio/elastio-stack`, `database-monitoring/terraform`)
runs the updater for you, as a second ECS service in the agent's cluster. Apply
the module once without it, so the agent's service exists, then set **both**:

```hcl
runtime_updates = true
updater         = true
agent_id        = "<the id the agent logs as: registered as <id>>"
```

The module refuses `updater = true` without `runtime_updates = true` or without
a UUID `agent_id` (elastio/elastio-stack#129), and `runtime_updates` needs the
service to exist already, hence the two applies. Run outside the module with an
empty id, the updater runs and does nothing but say so every five minutes.

The service runs the updater image,
`public.ecr.aws/elastio/elastio-database-monitoring-updater` (production,
tagged with the release version) or
`public.ecr.aws/elastio-development/elastio-database-monitoring-updater:latest`
(development), published and signed by the same release job as the agent. ECS
pulls it from ECR Public for the same reason it runs the agent from there: a
task restart must not depend on the registry. Configuration is environment
only, plus the agent's existing API-key secret: `ELASTIO_DBMON_SERVER_URL`,
`ELASTIO_DBMON_AGENT_ID`, `ELASTIO_DBMON_API_KEY`,
`ELASTIO_DBMON_DEPLOYMENT=ecs`, `ELASTIO_DBMON_UPDATE_CHANNEL`,
`ELASTIO_DBMON_ECS_CLUSTER`, `ELASTIO_DBMON_ECS_SERVICE` and
`ELASTIO_DBMON_ECS_CONTAINER` (empty or unset means `elastio-dbmon-agent`).

**Daemonless.** Fargate has no Docker daemon, so the ECS mode uses none:
`crane digest` resolves `latest`, `crane config` reads the version label at
that digest, `cosign verify` checks it, and boto3 rewrites the task
definition. It copies the current task definition, changes only the agent
container's image, registers it, and updates the service with the new
revision's full ARN (the module's policy allows `UpdateService` only with a
task definition named that way). Database secrets, sidecars, volumes, sizing
and networking are preserved. Its task role needs only DescribeServices,
DescribeTaskDefinition, RegisterTaskDefinition, UpdateService and PassRole for
the agent's own task and execution roles, which is what the module grants.

**The image.** `python:3.12-slim`, with `cosign` 2.4.1 and `crane` 0.22.1 each
pinned by version and SHA-256, and boto3 installed with `--require-hashes`
from [`requirements.txt`](requirements.txt). It runs as uid:gid
**65532:65532** and writes only under **`/tmp`**: `HOME` and `TMPDIR` point
there, and it holds the throwaway registry config and cosign's `~/.sigstore`
cache. A task definition can therefore set `readonlyRootFilesystem` with a
writable `/tmp` mount. Built with `docker buildx build deploy/updater`; a local
build carries no signing key and refuses every update until
`ELASTIO_DBMON_UPDATE_PUBLIC_KEY` names one.

To run the ECS mode from your own controller instead, run `update-agent.py`
with Python 3.10+, `crane`, `cosign` and boto3 (`pip install --require-hashes
-r requirements.txt`), AWS credentials through its role or the normal AWS
configuration, and the same environment.

The module's `runtime_updates` reads the service's currently deployed images
before applying a size change, so an older Terraform image pin cannot undo a
UI upgrade. Upgrade the module before enabling automatic updates for a
Terraform-managed deployment.

## Docker or Compose on a VM

Set `ELASTIO_DBMON_COMPOSE_FILE` and optionally `ELASTIO_DBMON_COMPOSE_SERVICE`
(default `agent`). The agent service's image must be
`${ELASTIO_DBMON_AGENT_IMAGE}`. The updater validates the rendered Compose config
before restarting; it keeps all other services and configuration intact.

## Native VM service

Set `ELASTIO_DBMON_BINARY` (default `/usr/local/bin/elastio-dbmon-agent`) and
`ELASTIO_DBMON_SYSTEMD_SERVICE` (default `elastio-dbmon-agent.service`). Run under
a service account allowed to replace that binary and restart that service.
Docker extracts the native binary for the VM architecture from the same published
image. Replacement is atomic; a `.previous` binary is retained, and a restart
failure restores it. Database credentials and the existing service configuration
are preserved. Supervise the updater separately from the agent.

After installation, the UI shows updater availability, Update to latest,
Enable auto-upgrade, and a progress bar. A missing updater produces an explicit
setup message, rather than a button that cannot perform a deployment.

## Troubleshooting

The updater logs one line per failed poll and says which kind of failure it
was: `Elastio answered HTTP <code>` (the request reached Elastio's edge and was
refused), `cannot reach Elastio (<reason>)` (network or TLS), or
`update failed (<type>)` (the update itself). It never logs a URL, token or
credential. Every request names itself `User-Agent: elastio-dbmon-updater/1`:
Elastio's edge (Cloudflare) refuses urllib's default with 403, error 1010.
