---
title: "Monitoring"
linkTitle: "Monitoring"
weight: 75
---

## Prometheus Metrics

`kopia server start` exposes [Prometheus](https://prometheus.io/) metrics at `/metrics` on the server address. The endpoint includes:

- repository internals such as blob storage operations, cache usage and content manager activity
- server state and activity, described below (`kopia_server_*`)

By default `/metrics` does not require authentication. Server metrics include host names, user names and source paths, so on a server reachable by untrusted clients either:

- start the server with `--metrics-require-auth`, which requires the server control credentials (`--server-control-username` and `--server-control-password`) for `/metrics`, or
- expose metrics on a separate, private address with `--metrics-listen-addr=127.0.0.1:9090`, which serves `/metrics` without authentication.

Example Prometheus scrape configuration with authentication:

```yaml
scrape_configs:
  - job_name: kopia
    scheme: https
    tls_config:
      ca_file: /etc/prometheus/kopia-server.pem
    basic_auth:
      username: server-control
      password_file: /etc/prometheus/kopia-server-control-password
    static_configs:
      - targets: ["kopia.example.com:51515"]
```

### Snapshot Sources

These metrics have `host`, `user` and `path` labels identifying the snapshot source.

| Metric | Description |
|---|---|
| `kopia_server_source_state{state}` | 1 for the current state of the source (`IDLE`, `PENDING`, `UPLOADING`, `PAUSED`, `FAILED`, `REMOTE`, ...), 0 for the others |
| `kopia_server_source_paused` | 1 if scheduled snapshots are paused |
| `kopia_server_source_next_snapshot_timestamp_seconds` | time of the next scheduled snapshot, absent if none is scheduled |
| `kopia_server_source_last_snapshot_start_timestamp_seconds` | start time of the most recent snapshot, complete or not |
| `kopia_server_source_last_snapshot_end_timestamp_seconds` | end time of the most recent snapshot, complete or not |
| `kopia_server_source_last_complete_snapshot_end_timestamp_seconds` | end time of the most recent complete snapshot |
| `kopia_server_source_last_snapshot_size_bytes` | total size of files in the most recent snapshot |
| `kopia_server_source_last_snapshot_files` | number of files in the most recent snapshot |
| `kopia_server_source_last_snapshot_errors{kind}` | number of `fatal` and `ignored` errors in the most recent snapshot |
| `kopia_server_source_last_attempt_timestamp_seconds` | end time of the most recent snapshot attempt made by this server |
| `kopia_server_source_last_attempt_success` | 0 if the most recent snapshot attempt made by this server failed (an error, or files that could not be read), 1 otherwise. A canceled snapshot does not count as a failure; use `kopia_server_source_last_complete_snapshot_end_timestamp_seconds` to detect sources that never complete |

The server only takes snapshots of sources that belong to its own host and user. Sources of other clients appear with state `REMOTE`, and their snapshot metrics are only updated when the server refreshes, which happens every `--refresh-interval` (4 hours by default).

| Metric | Description |
|---|---|
| `kopia_server_snapshot_runs_total{outcome}` | snapshot runs, by outcome: `success`, `incomplete`, `failed` or `canceled`. A snapshot that could not read some files counts as `failed`, the same as for `kopia snapshot create` and snapshot notifications, unless the errors are ignored by the error handling policy |
| `kopia_server_snapshot_duration_seconds{outcome}` | histogram of snapshot run durations |
| `kopia_server_parallel_snapshots` | snapshots currently being uploaded |
| `kopia_server_max_parallel_snapshots` | maximum number of parallel snapshot uploads |

### Maintenance

Maintenance metrics are present only when the server runs maintenance, that is when it is connected directly to the repository and the connection is not read-only.

| Metric | Description |
|---|---|
| `kopia_server_maintenance_next_timestamp_seconds` | time of the next maintenance run |
| `kopia_server_maintenance_last_run_end_timestamp_seconds` | end time of the most recent maintenance run made by this server |
| `kopia_server_maintenance_last_run_success` | 1 if the most recent maintenance run succeeded |
| `kopia_server_maintenance_runs_total{outcome}` | maintenance runs, by outcome: `success`, `failed` or `canceled` |
| `kopia_server_maintenance_duration_seconds{outcome}` | histogram of maintenance run durations |

### Repository Server Clients

| Metric | Description |
|---|---|
| `kopia_server_grpc_active_sessions` | client sessions currently open |
| `kopia_server_grpc_sessions_total{outcome}` | finished client sessions, by outcome: `ok`, `auth_failed`, `handshake_failed` or `error` |
| `kopia_server_grpc_inflight_requests` | client requests currently being handled, limited by `--max-concurrency` |
| `kopia_server_grpc_requests_total{type,outcome}` | client requests by type (for example `write_content`, `find_manifests`) and outcome (`success` or `error`) |
| `kopia_server_grpc_request_duration_seconds{type}` | histogram of client request durations |

An `error` outcome includes expected errors such as a client looking up a manifest that does not exist.

### HTTP API

| Metric | Description |
|---|---|
| `kopia_server_http_requests_total{route,method,code}` | UI and control API requests, by route template (for example `/api/v1/sources`), method and status code |
| `kopia_server_http_request_duration_seconds{route,method}` | histogram of UI and control API request durations |

### Example Alerts

```yaml
groups:
  - name: kopia
    rules:
      - alert: KopiaSnapshotStale
        expr: time() - kopia_server_source_last_complete_snapshot_end_timestamp_seconds > 26 * 3600
        for: 15m
        annotations:
          summary: "No complete snapshot of {{ $labels.user }}@{{ $labels.host }}:{{ $labels.path }} in over 26 hours"

      - alert: KopiaSnapshotFailing
        expr: kopia_server_source_last_attempt_success == 0
        for: 1h

      - alert: KopiaMaintenanceFailing
        expr: kopia_server_maintenance_last_run_success == 0
        for: 6h
```

### Other Commands

Commands other than `kopia server start` can also expose repository metrics while they run:

- `--metrics-listen-addr` serves `/metrics` on the given address
- `--metrics-push-addr` and related flags push metrics to a Prometheus push gateway
- `--metrics-store-on-exit` writes metrics to a file in `--diagnostics-output-directory` when the command exits

These flags are hidden from `--help` output.
