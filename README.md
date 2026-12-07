# Labflow

![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)
![Dependencies: Zero](https://img.shields.io/badge/dependencies-stdlib%20only-brightgreen)

**Stop OOMing your daily-driver LLM server when you run benchmarks, evals, or fine-tunes.**
Labflow is a lightweight, Slurm-free local GPU job queue that serializes GPU work, pauses and restores your local inference server (Docker, Ollama, vLLM, `local-studio`, or Strata), and freezes immutable experiment contracts—in pure Python stdlib.

## What's Included

| Capability | Details |
| --- | --- |
| **GPU Queue** | Priority queue (SQLite WAL + `fcntl.flock`) with single-GPU and `--gpu 0,1` multi-GPU support |
| **Crash Recovery** | `recovery.json` + `/proc/<pid>/stat` start-time verification prevents signaling recycled PIDs |
| **Server Integration** | Built-in Docker router snapshot/restore + `pre_job_cmd`/`post_job_cmd` hooks for Ollama, vLLM, `local-studio`, Strata |
| **Experiment Contracts** | `.labflow/experiment.json` hashes scripts, args, and weights so changed configs never mix outputs |

## Install

```sh
uv tool install git+https://github.com/discochuck/labflow.git
# or: pipx install git+https://github.com/discochuck/labflow.git
```

## Quickstart (60 seconds, no GPU required)

```sh
python3 labflow.py doctor
python3 labflow.py run --project /tmp/demo --no-router -- python3 -c "print('hello from labflow')"
python3 labflow.py queue
```

Example `labflow queue` output:

```text
ID          STATE         GPU       PRI  EXIT  PROJECT
----------------------------------------------------------------------------
a62327d19f  running       0          10     -  /tmp/bench-llama
8f5ad484c6  completed     default     0     0  /tmp/demo
```

## Multi-GPU & Router Configuration

By default, Labflow manages a single shared GPU (`default`) with router recovery disabled.

- **Multi-GPU:** Pass `--gpu 0`, `--gpu 1`, or `--gpu 0,1` to `labflow run` and `labflow recover`. Numeric GPU specs automatically export `ROCR_VISIBLE_DEVICES`, `HIP_VISIBLE_DEVICES`, and `CUDA_VISIBLE_DEVICES`.
- **Docker router & service hooks:** Copy [config.example.toml](config.example.toml) to `~/.config/labflow/config.toml` (or set `LABFLOW_CONFIG`) to enable Docker router snapshotting or `pre_job_cmd`/`post_job_cmd` hooks (e.g. `systemctl --user stop ollama.service` / `start ollama.service`).

## CLI Reference

```sh
labflow run --project /path/to/project [--gpu 0] [--priority 10] [--objective '...'] -- <command...>
labflow queue [--json] [--limit 30]
labflow watch [--interval 2]
labflow pause
labflow resume
labflow cancel <job-id-prefix>
labflow recover [--gpu 0]
labflow doctor
labflow status /path/to/project
```

## Testing

```sh
python3 -m unittest discover -p 'test_*.py' -v
```

Licensed under [MIT](LICENSE).
