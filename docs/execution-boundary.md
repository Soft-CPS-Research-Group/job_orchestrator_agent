# Execution client contract

All paths below are relative to `/api/execution/v1`. Send the client's bearer token in the Authorization header. `EXECUTION_CLIENTS_FILE` maps each client to its `token_sha256`, permitted `namespaces` and optional `input_root`. A workspace or job ID alone does not grant access. Worker administration and source-code execution additionally require an operator principal.

1. **Register inputs.** For files under the client's granted input root, send `POST /inputs` with `relative_path` (a directory) and `sha256` (the digest of the canonical map of relative filenames to file hashes). Use the returned snapshot name and hash in the submission. See the [snapshot implementation](../app/services/execution_inputs.py) for the exact digest encoding.
2. **Submit.** Send `POST /jobs` with an authorized `namespace`, an `idempotency_key` (8–160 characters), the resolved `config` object and, if needed, an `inputs` list of `{name, sha256}` references. Optional fields include opaque `source` metadata, `job_name`, `image_tag`, and either `target_host` or `target_worker_profile`. Retry the same logical request with the same key and content. Conflicting reuse returns 409. Save the returned job ID. After deletion, a matching replay of that key returns 410.
3. **Observe.** Use `GET /status/{job_id}` and `GET /progress/{job_id}`. A queued job may be waiting for a specific host, GPU or image. Use `GET /hosts` to inspect worker availability. Cancel a queued job with `POST /ops/jobs/{job_id}/cancel`. Request worker termination for active work with `POST /ops/jobs/{job_id}/stop`. [Job lifecycle](jobs.md)
4. **Collect.** Use `GET /result/{job_id}` for the result document and `GET /artifacts/{job_id}` for downloadable files in the supported artifact paths. Each entry has a relative path, size and SHA-256. Download via `GET /artifacts/{job_id}/{relative}`. Result and simulation-data reads can also follow the runner's `latest_attempt.json` pointer.

The executor verifies registered inputs before dispatch. With `EXECUTION_PIN_IMAGES=true`, submission records supported Docker image digests by destination in the frozen intent. Only destinations in that map can claim the job. Training retains its own dataset/configuration versions, job link and provenance. Its database credentials are separate. Historical jobs may still use the legacy execution transport. Dataset and configuration catalog routes belong to Training.

For access to historical jobs through v1, `EXECUTION_LEGACY_OWNER` specifies
the owning client and normal namespace checks still apply. The unversioned
`/run-simulation` route has its own `X-Training-Token` compatibility path.

## Operator source execution

For source-backed runs, send the raw ZIP bytes in the body of
`PUT /namespaces/{namespace}/source-bundles/{bundle_id}`. Set `bundle_id` to
`sha256:<lowercase hex digest of the archive bytes>`. The archive limit is 32 MiB.
Read `image_ref` from `GET /source-runtime` with `target_host` and `image_tag`
as query parameters. The lookup checks `online` and the advertised
`algorithms_source_v1` capability in the host snapshot. Submit the resolved configuration with the same host and
tag, `source_bundle_id` and `source_image_ref`. Dispatch requires a worker
advertising both `algorithms_source_v1` and `attempt_fencing_v1`. The source
archive is scoped to the client and namespace.
The worker's source verification is associated with its fenced execution
attempt. `GET /jobs/{job_id}/source-execution` returns the receipt for the
current attempt when available. [Source handling](../app/services/source_runs.py)

## Training integration result retention

`DELETE /jobs/{job_id}/integration-results/{request_id}` is scoped to the owning
Training client and the matching terminal BAU integration request. It releases
result files and preserves the job record, inputs and logs. Ordinary job deletion
has a separate contract. [Retention implementation](../app/services/result_retention.py)
