Example job artifacts for testing the API.
Use these fixtures in a disposable test directory to inspect
result, log, progress, and status formats. Copying files does not register a job in the production SQL queue.

Available examples:
- `sample_job`  – finished job with full results
- `running_job` – job mid-execution at 45% progress
- `failed_job`  – job that encountered an error at 80% progress
- `queued_job`  – job awaiting dispatch with 0% progress
