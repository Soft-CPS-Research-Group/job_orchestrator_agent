# Getting started with Batuta

Batuta runs experiments for a research group on the computers the group already has, from a lab computer to a laptop at home, a cloud GPU service or a supercomputer, while keeping one queue and one record of every job. It has two components: the **Job Orchestrator**, which receives jobs, keeps the queue and stores the job record, and the **Worker Agent**, which runs on or next to each computing resource, asks the Job Orchestrator for work and reports back. This guide sets up a new installation in five steps. It first describes the parts, then installs the Job Orchestrator on one machine, starts a Worker Agent in each kind of environment, submits a first job and, finally, shows where the results are stored.

The commands use neutral names such as `orchestrator.example.org`, `lab-pc-01` and `my-team`. Replace them with the names of your own machines and group, and keep real addresses, tokens and passwords in private, untracked files.

## 1. What the parts are

![Batuta architecture: researchers submit jobs to the Job Orchestrator, Worker Agents on each computing resource take jobs and report progress, and results return to the researchers.](images/batuta-architecture.png)

Researchers, their scripts or a shared training platform submit jobs to the Job Orchestrator through its execution interface, and each job carries the code version, configuration, data and seed it needs. The Job Orchestrator places the job in its queue, freezes its input data and keeps a record of every attempt. Worker Agents ask the Job Orchestrator for jobs they can run, report progress while the job runs and place the outputs in the job folder, from where the results return to the researcher. Every Worker Agent uses one **executor**, the part that decides how the job actually runs. With the Docker executor the job runs as a container on the worker's own computer, while the Union and Slurm executors submit the job to a cloud service or to a supercomputer's batch scheduler and bring the results back.

![Example deployment: the Job Orchestrator, the shared data folder and the remote-submission workers on one machine, a Docker worker on a lab computer, a laptop over a VPN, a cloud GPU service and a supercomputer.](images/example-deployment.png)

A typical installation looks like the example above. One machine in the group runs the Job Orchestrator, its PostgreSQL database and the shared data folder, exported over NFS so that Docker workers on other computers can read inputs and write results in the same place. The Worker Agents for the cloud service and the supercomputer usually run on that same machine, since they start and follow remote runs and copy data in and out without running the job themselves. A lab computer on the local network and a laptop connected through a VPN run Docker workers that mount the shared folder and talk to the Job Orchestrator over HTTP on port 8011.

## 2. Install the Job Orchestrator

The Job Orchestrator runs as one container on a Linux machine that the workers can reach. This step prepares the shared data folder, optionally starts PostgreSQL, declares the workers and the job image, creates a token for the people who submit jobs and starts the service.

Requirements:

- A Linux machine with Docker Engine and the Docker Compose plugin.
- Enough disk space for datasets and results, since every job writes its outputs to the shared data folder.
- Port 8011 reachable from the workers and from the people who submit jobs. The worker interface has no login, so keep this port on the lab network or the VPN and away from the public internet.
- An NFS server on the same machine if Docker workers on other computers will run jobs.

### Shared data folder

Create the folder that will hold configurations, datasets, queue files and job results. The Job Orchestrator creates its subfolders on the first start. Then export the folder over NFS to the networks where the Docker workers live, using your own network ranges in place of the documentation ranges below.

```sh
sudo mkdir -p /opt/opeva_shared_data
echo '/opt/opeva_shared_data 192.0.2.0/24(rw,sync,no_subtree_check) 198.51.100.0/24(rw,sync,no_subtree_check)' | sudo tee -a /etc/exports
sudo exportfs -ra
```

Job containers usually run as root, and NFS maps root to an anonymous user by default. Check that a container on a worker can write into the mounted folder before running real jobs, and adjust the export options or the folder permissions if it cannot.

### PostgreSQL (optional)

Without a database, the Job Orchestrator keeps its queue and job record in files under the shared folder. This file-backed mode is enough to try Batuta on one machine. For an installation that several people use, PostgreSQL keeps the queue and the record consistent when many jobs and workers act at the same time, and the Job Orchestrator creates its tables on the first start. The Compose file at the end of this step includes a PostgreSQL service, and `JOB_DATABASE_URL` points the Job Orchestrator to it. Back up the database together with the shared folder, since a database restore alone does not bring back the result files.

### Settings: workers and job image

Write the settings in a private `.env` file next to the Compose file. `AVAILABLE_HOSTS` lists the worker IDs that may receive jobs, and every Worker Agent you start later must use one of these IDs. `REMOTE_WORKER_HOSTS` marks workers whose connection may drop for a while, such as a laptop on a VPN, so that the Job Orchestrator waits longer before it marks their running job as failed. `JOB_IMAGE_REPOSITORY` is the Docker Hub repository, written as `namespace/name`, that holds your job image, and each submission picks a tag from it.

```sh
mkdir -p ~/batuta && cd ~/batuta
cat > .env <<'EOF'
AVAILABLE_HOSTS=["lab-pc-01","laptop-01"]
REMOTE_WORKER_HOSTS=["laptop-01"]
UNION_WORKER_HOSTS=[]
PERSISTENT_RECOVERY_WORKER_HOSTS=[]
JOB_DATABASE_URL=postgresql+psycopg2://batuta:change-me@db:5432/batuta
EXECUTION_CLIENTS_FILE=/etc/batuta/clients.json
JOB_IMAGE_REPOSITORY=my-team/hello-job
DEFAULT_JOB_IMAGE=my-team/hello-job:latest
JOB_EMAIL_NOTIFICATIONS_ENABLED=false
EOF
chmod 600 .env
```

The job image is the program that runs your experiment. The Worker Agent starts it with the arguments `--config <file> --job_id <id>` and, for isolated attempts, `--base-dir <folder>`, with the shared folder mounted at `/data`. The image should read the configuration file and write its outputs under `<base-dir>/jobs/<job_id>/`, in folders such as `results/`, `progress/` and `checkpoints/`. When `--base-dir` is absent, the same folders live under `/data/jobs/<job_id>/`. Section 4 builds a small image that follows this contract. The remaining settings, such as e-mail notifications, heartbeat timeouts and image tag suffixes for special hardware, are described in [`app/config.py`](../app/config.py).

### Execution client token

People and services submit jobs with a bearer token. The Job Orchestrator stores the SHA-256 hash of each token in a clients file, together with the namespaces the client may use and, optionally, an input root from which it may register datasets. The `operator` flag also allows the client to administer workers. The file is read on every request, so new clients take effect without a restart.

```sh
TOKEN=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
HASH=$(printf %s "$TOKEN" | sha256sum | cut -d' ' -f1)
sudo mkdir -p /etc/batuta
printf '{"my-team": {"token_sha256": "%s", "namespaces": ["my-team"], "input_root": "/opt/opeva_shared_data/inputs", "operator": true}}\n' "$HASH" | sudo tee /etc/batuta/clients.json >/dev/null
echo "$TOKEN"
```

Store the printed token in a password manager and give it to the people who submit jobs. The server keeps its hash and never the token itself.

### Start and check

The Compose file below runs the Job Orchestrator from its published image together with PostgreSQL. Change the database password here and in `JOB_DATABASE_URL` before the first start.

```sh
cat > compose.yaml <<'EOF'
services:
  db:
    image: postgres:15
    environment:
      POSTGRES_USER: batuta
      POSTGRES_PASSWORD: change-me
      POSTGRES_DB: batuta
    volumes:
      - batuta-db:/var/lib/postgresql/data
    restart: unless-stopped
  job_orchestrator:
    image: calof/job_orchestrator_agent:latest
    env_file: .env
    ports:
      - "8011:8011"
    volumes:
      - /opt/opeva_shared_data:/opt/opeva_shared_data
      - /etc/batuta:/etc/batuta:ro
    depends_on:
      - db
    restart: unless-stopped
volumes:
  batuta-db:
EOF
docker compose up -d
curl -s http://localhost:8011/health
```

The health check answers `{"status":"ok"}` when the service is running. To build the image from this repository instead, run `docker build -t batuta-orchestrator .` in the repository root and use that name in the Compose file.

Checklist:

- [ ] `curl http://orchestrator.example.org:8011/health` answers from a worker computer.
- [ ] `docker compose logs job_orchestrator` shows no errors after the start.
- [ ] Every worker you plan to start has its ID in `AVAILABLE_HOSTS`.
- [ ] The token is stored outside the server, and `/etc/batuta/clients.json` holds its hash.
- [ ] A Docker worker computer can mount `/opt/opeva_shared_data` over NFS and write to it.

## 3. Start a Worker Agent

Each computing resource gets one Worker Agent, published as the image `calof/job_worker_agent` and configured through environment variables. The source, Compose files and helper scripts live in the [Worker Agent repository](https://github.com/Soft-CPS-Research-Group/job_worker_agent), and every worker computer needs a copy of it.

```sh
git clone https://github.com/Soft-CPS-Research-Group/job_worker_agent.git
cd job_worker_agent
```

Every Worker Agent needs the same few settings, whatever its environment:

- `WORKER_ID`: a unique name that appears in the Job Orchestrator's `AVAILABLE_HOSTS`.
- `OPEVA_SERVER`: the Job Orchestrator's address as seen from inside the agent container, for example `http://orchestrator.example.org:8011`.
- `WORKER_EXECUTOR`: `docker` (the default), `union` or `deucalion` for the Slurm executor.
- `WORKER_ENABLE_GPU` and `WORKER_REQUIRE_GPU`: set the first to `true` on computers with a GPU, and the second as well when a job must fail instead of falling back to the CPU.
- `LOCAL_SHARED_DIR` and `OPEVA_SHARED_DIR`: where the shared data folder is mounted on the worker computer and inside the agent container. Using the same path for both keeps the setup simple.

A Worker Agent sends a heartbeat every 30 seconds, and the Job Orchestrator shows the worker as online while these heartbeats arrive. A heartbeat proves that the worker can reach the Job Orchestrator, although a job may still fail if the worker cannot read its inputs, and for this reason each checklist below also checks the shared folder.

### Docker worker on a lab computer

A lab computer on the same network as the Job Orchestrator mounts the shared folder over NFS and runs jobs as Docker containers through the local Docker daemon. GPU jobs also need the NVIDIA Container Toolkit, and a CUDA container started with `--gpus all` shows whether Docker can use the GPU before the worker starts.

```sh
sudo mkdir -p /mnt/opeva_shared
sudo mount -t nfs4 orchestrator.example.org:/opt/opeva_shared_data /mnt/opeva_shared
export WORKER_ID=lab-pc-01
export WORKER_CONTAINER_NAME="job-worker-$WORKER_ID"
export OPEVA_SERVER=http://orchestrator.example.org:8011
export LOCAL_SHARED_DIR=/mnt/opeva_shared OPEVA_SHARED_DIR=/mnt/opeva_shared
export WORKER_JOB_IMAGE=my-team/hello-job:latest
export WORKER_ENABLE_GPU=false
mountpoint -q "$LOCAL_SHARED_DIR" && docker compose -f docker-compose.local.yml up -d
docker compose -f docker-compose.local.yml logs --tail=50
```

The Compose file mounts the Docker socket so that the agent can start job containers next to itself. Add the NFS mount to `/etc/fstab` so that it returns after a reboot, and set `WORKER_AGENT_IMAGE` to a published revision of the agent when every computer should run the same version.

Checklist:

- [ ] `findmnt /mnt/opeva_shared` shows the NFS mount, and `touch /mnt/opeva_shared/.write-test` succeeds.
- [ ] The agent log shows heartbeats and no connection errors.
- [ ] The worker appears as online in the host list (see Section 4).

### Laptop over a VPN

A laptop outside the lab reaches the Job Orchestrator and the NFS export through the group's VPN. The helper script `scripts/local_worker.sh` brings up the NetworkManager VPN profile, mounts the shared folder, starts the Docker worker and stops it cleanly, letting the active job finish before the laptop disconnects. Its settings live in the private file `.local-worker.env`, which Git ignores.

```sh
test -e .local-worker.env || cp .local-worker.env.example .local-worker.env
# Edit WORKER_ID, OPEVA_SERVER, NFS_SERVER, NFS_EXPORT, MOUNT_POINT,
# VPN_CONNECTION (the NetworkManager profile name) and the GPU flags.
sudo scripts/local_worker.sh serve
sudo scripts/local_worker.sh status
sudo scripts/local_worker.sh logs
```

Add the laptop's worker ID to `REMOTE_WORKER_HOSTS` on the Job Orchestrator, so that a short VPN drop does not fail a running job straight away. Before shutting the laptop down, run `sudo scripts/local_worker.sh stop`, which asks the worker to stop taking jobs and waits for the active one. The [laptop notes](https://github.com/Soft-CPS-Research-Group/job_worker_agent/blob/main/docs/laptop_worker_notes.md) cover the NFS and VPN checks in more detail.

Checklist:

- [ ] The VPN profile connects, and `sudo scripts/local_worker.sh status` shows the mount and the running worker.
- [ ] The laptop's ID is in both `AVAILABLE_HOSTS` and `REMOTE_WORKER_HOSTS`.
- [ ] A GPU laptop has `WORKER_ENABLE_GPU=true`, and Docker can see the GPU.

### Cloud worker (remote submission)

A cloud worker sends jobs to a hosted Flyte service from Union, where they run on cloud GPUs. It uploads the configuration and the referenced datasets to the service's object storage, starts a remote run, follows it and installs the results back into the job folder. The cloud worker runs on the Job Orchestrator machine with the shared folder mounted and uses the separate image built from `Dockerfile.union`, with no Docker socket and no NFS on the cloud side. It also needs an account and a project on the Union service, and either a device-flow login kept in a persistent Docker volume or an API key file mounted as a secret.

```sh
cat > cloud-worker.env <<'EOF'
WORKER_ID=union-inesctec
WORKER_EXECUTOR=union
OPEVA_SERVER=http://orchestrator.example.org:8011
OPEVA_SHARED_DIR=/opt/opeva_shared_data
UNION_AUTH_MODE=device_flow
UNION_ENDPOINT=dns:///your-org.hosted.unionai.cloud
UNION_ORG=your-org
UNION_PROJECT=your-project
UNION_DOMAIN=development
UNION_RUNNER_IMAGE=calof/job_worker_agent:union-latest
UNION_GPU_COUNT=1
EOF
docker run -d --name worker-cloud --restart unless-stopped --env-file cloud-worker.env \
  -v /opt/opeva_shared_data:/opt/opeva_shared_data \
  calof/job_worker_agent:union-latest
```

Add the credential volume or the API key file, and any private certificate authority, as the [runtime guide](https://github.com/Soft-CPS-Research-Group/job_worker_agent/blob/main/docs/worker_runtime_overview.md#union-inesc-tec-mode) describes, since that guide also lists the timeouts, recovery settings and concurrency limits. On the Job Orchestrator, add the worker's ID to `AVAILABLE_HOSTS`, `UNION_WORKER_HOSTS` and `PERSISTENT_RECOVERY_WORKER_HOSTS`, so that a job whose remote compute has finished keeps waiting for its results instead of returning to the queue. The Job Orchestrator appends `UNION_IMAGE_TAG_SUFFIX` to the image tag of cloud jobs, so either publish job images with that suffix or set the suffix to an empty value. In the current release the browser login request and part of the recovery logic are tied to the worker ID `union-inesctec`, and the example keeps that ID for this reason.

Checklist:

- [ ] The worker's heartbeat reaches the Job Orchestrator, and the login, when needed, has been completed.
- [ ] The worker ID is in `AVAILABLE_HOSTS`, `UNION_WORKER_HOSTS` and `PERSISTENT_RECOVERY_WORKER_HOSTS`.
- [ ] A job image with the expected tag exists in the repository the cloud service pulls from.

### Slurm worker on a supercomputer (remote submission)

A Slurm worker connects to the supercomputer's login node over SSH, copies the configuration and any missing datasets, submits the job with `sbatch`, follows it with `squeue` and `sacct`, and copies logs and results back. On the supercomputer the job runs from a Singularity image, which the worker downloads from an OCI repository (`DEUCALION_SIF_REPOSITORY`, matching `JOB_SIF_REPOSITORY` on the Job Orchestrator) into a cache under the remote root. The worker runs on the Job Orchestrator machine, with an SSH key that can log in to the cluster and a `known_hosts` file, both mounted read-only.

```sh
export WORKER_ID=deucalion
export OPEVA_SERVER=http://orchestrator.example.org:8011
export LOCAL_SHARED_DIR=/opt/opeva_shared_data OPEVA_SHARED_DIR=/opt/opeva_shared_data
export DEUCALION_SSH_HOST=login.hpc.example.org DEUCALION_SSH_USER=your-user
export DEUCALION_SSH_KEY_PATH_HOST=/etc/batuta/hpc/id_ed25519
export DEUCALION_SSH_KNOWN_HOSTS_HOST=/etc/batuta/hpc/known_hosts
export DEUCALION_REMOTE_ROOT=/projects/your-project/batuta
export DEUCALION_SLURM_ACCOUNT_CPU=your-cpu-account DEUCALION_SLURM_ACCOUNT_GPU=your-gpu-account
export DEUCALION_SLURM_PARTITION_CPU=your-cpu-partition DEUCALION_SLURM_PARTITION_GPU=your-gpu-partition
docker compose -f docker-compose.deucalion.yml up -d
```

The Compose file's defaults for the remote root, accounts and partitions belong to the group that wrote Batuta, so set all of them for your own allocation. The executor and its settings are still named after the first supercomputer Batuta ran on, and in the current release the Job Orchestrator applies the Slurm rules, such as explicit targeting, per-profile limits and Singularity image checks, to the worker ID `deucalion`. Keep that ID for a Slurm worker and submit its jobs with `"target_host": "deucalion"`, because jobs never reach it automatically. The partition limits that the Job Orchestrator checks also come from that first supercomputer, so jobs for another cluster should stay within that cluster's own limits.

Checklist:

- [ ] `ssh -i <key> your-user@login.hpc.example.org sinfo` works from the Job Orchestrator machine.
- [ ] The remote root exists, and the Singularity image for your job tag is published in the OCI repository.
- [ ] The worker log shows heartbeats and a successful SSH check.

## 4. Submit a first job and follow it

A first job with a tiny image shows that the whole path works, from the submission through the queue and the worker to the result files. The image below reads the configuration, writes a small result file and prints a line to the job log. Build it on a computer with Docker and push it to the Docker Hub repository named in `JOB_IMAGE_REPOSITORY`.

```sh
mkdir hello-job && cd hello-job
cat > hello.py <<'EOF'
import argparse, json, pathlib, shutil, time

parser = argparse.ArgumentParser()
parser.add_argument("--config", required=True)
parser.add_argument("--job_id", required=True)
parser.add_argument("--base-dir", default="/data")
args = parser.parse_args()

results = pathlib.Path(args.base_dir) / "jobs" / args.job_id / "results"
results.mkdir(parents=True, exist_ok=True)
shutil.copy(args.config, results / "config.yaml")
(results / "hello.json").write_text(json.dumps({"job_id": args.job_id, "finished_at": time.time()}))
print("Hello from Batuta, job", args.job_id)
EOF
cat > Dockerfile <<'EOF'
FROM python:3.11-slim
COPY hello.py /hello.py
ENTRYPOINT ["python", "/hello.py"]
EOF
docker build -t my-team/hello-job:0.1 . && docker push my-team/hello-job:0.1
```

Jobs are submitted through the execution interface under `/api/execution/v1`, either with the small client in this repository or with any HTTP client. The request names the namespace, a unique idempotency key, the configuration, the image tag and, optionally, the worker that must run the job. Sending the same request again with the same key returns the same job and never creates a second one.

```sh
pip install 'git+https://github.com/Soft-CPS-Research-Group/job_orchestrator_agent.git'
export EXECUTION_URL=http://orchestrator.example.org:8011
export EXECUTION_TOKEN='<the token from Section 2>'
cat > request.json <<'EOF'
{
  "namespace": "my-team",
  "idempotency_key": "first-job-0001",
  "job_name": "hello batuta",
  "target_host": "lab-pc-01",
  "image_tag": "0.1",
  "config": {"message": "hello"}
}
EOF
python -m app.execution_cli submit request.json
```

The answer contains the job ID that the remaining commands use. Without `target_host`, any compatible worker may take the job, and `"target_worker_profile": "gpu"` restricts it to workers that advertise a GPU.

```sh
JOB_ID='<job id from the answer>'
python -m app.execution_cli status "$JOB_ID"
python -m app.execution_cli artifacts "$JOB_ID"
curl -s -H "Authorization: Bearer $EXECUTION_TOKEN" "$EXECUTION_URL/api/execution/v1/hosts"
python -m app.execution_cli cancel "$JOB_ID"
```

A job normally moves from `queued` to `dispatched`, `setup`, `running` and `finished`. A job that stays `queued` is usually waiting for its target worker, a GPU or a free slot, and the host list shows whether that worker is online. The [job lifecycle](jobs.md) explains the other states, including what happens when a worker disappears, and the [client contract](execution-boundary.md) explains how to register datasets as frozen inputs before a submission refers to them. The interactive API description is available at `/docs` on the running service.

Checklist:

- [ ] The submission answers with a job ID and the status `queued`.
- [ ] The status reaches `finished`, and the worker log shows the job.
- [ ] The artifact list contains `results/hello.json`.

## 5. Where results land

Every job has its own folder in the shared data folder, at `/opt/opeva_shared_data/jobs/<job_id>/`. The folder holds the submitted and resolved configuration (`config.submitted.yaml`, `config.resolved.yaml`), the job information and status (`job_info.json`, `status.json`), the job log under `logs/<job_id>.log` and the job's own outputs under `results/`, `progress/` and `checkpoints/`. When a job is retried, each attempt writes to its own folder under `.attempts/`, and the top-level folders point to the current attempt, so a failed attempt never overwrites the files of a later one. After a successful job, `.worker/result-storage.json` records how many files and bytes were installed.

Researchers usually read results through the execution interface instead of the file system. `GET /api/execution/v1/result/<job_id>` returns the result document, `GET /api/execution/v1/artifacts/<job_id>` lists the files that exist, each with its path, size and SHA-256, and `GET /api/execution/v1/artifacts/<job_id>/<path>` downloads one of them. The list shows the files that were actually produced, and this matters because not every job writes metrics, time series or a model.

Checklist:

- [ ] `ls /opt/opeva_shared_data/jobs/<job_id>/results` on the Job Orchestrator machine shows `hello.json`.
- [ ] The shared data folder is part of the machine's backups, together with the PostgreSQL database.
