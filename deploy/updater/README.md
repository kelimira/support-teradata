# Agent updates controlled by Elastio

Run `update-agent.py` as a supervised process **outside the agent it replaces**.
It checks in using the deployment's existing scoped agent token, receives manual
requests and opt-in automatic checks, resolves the latest published image, and
reports rollout stages. Completion requires the replacement agent to register
the resolved version. The UI never sends an executable, image URL or version.

Required environment:

- `ELASTIO_DBMON_SERVER_URL`: agent API base, ending in `/database-monitoring/agent`.
- `ELASTIO_DBMON_AGENT_ID`: primary deployment identity shown in Elastio.
- `ELASTIO_DBMON_API_KEY`: existing deployment token; store with your secret manager.
- `ELASTIO_DBMON_UPDATE_PUBLIC_KEY`: local file containing the trusted Elastio artifact signing public key for this channel.
- `ELASTIO_DBMON_DEPLOYMENT`: `ecs`, `docker` or `vm`.
- `ELASTIO_DBMON_UPDATE_CHANNEL`: `production` (default) or `development` for UAT.

The updater needs Python 3.10+, Docker, cosign, and network access to Elastio,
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
   agent and encryption-detector images of this channel. The updater logs
   Docker in with it inside a throwaway `DOCKER_CONFIG` directory, which is
   removed whether the update succeeds or fails, pulls `latest`, and runs
   `cosign verify` on the resolved digest through the registry. The password
   reaches Docker on standard input only; it never appears on a command line,
   in a log line or in a job report.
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

Run the updater on your deployment controller or a separate VM with Docker and
AWS CLI. Configure `ELASTIO_DBMON_ECS_CLUSTER`, `ELASTIO_DBMON_ECS_SERVICE`,
`ELASTIO_DBMON_ECS_CONTAINER` (default `elastio-dbmon-agent`), and AWS credentials
through its role or normal CLI configuration. Its role needs DescribeServices,
DescribeTaskDefinition, RegisterTaskDefinition, UpdateService and PassRole for
only the existing task/execution roles. It copies the current task definition,
changes only the agent image, and updates the existing service. Database secrets,
sidecars, volumes, sizing and networking are preserved.

After bootstrap, set `runtime_updates = true` in the Terraform module. The
updated module reads the service's currently deployed images before applying a
size change, so an older Terraform image pin cannot undo a UI upgrade. The ECS
service must exist before enabling this setting. Upgrade the module before
enabling automatic updates for a Terraform-managed deployment.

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
