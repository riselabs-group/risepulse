# RISEPulse 🏴‍☠️

[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](https://www.gnu.org/licenses/gpl-3.0)
[![Built with Rust](https://img.shields.io/badge/Built%20with-Rust-orange.svg)](https://www.rust-lang.org/)
[![Delta Chat](https://img.shields.io/badge/Delta_Chat-Compatible-blue.svg)](https://delta.chat/)

**RISEPulse** is a high-performance SMTP/IMAP benchmarking suite. Developed by xSoshiant @ R.I.S.E. Labs, it is designed to stress-test Deltachat relays, mail servers (e.g., Stalwart, Maddy, Dovecot), and network queues under extreme, concurrent workloads.

## 🚀 Features
- **Decoupled P2P Benchmark (1-to-1):** Simulates massive symmetric duplex communication to evaluate pure throughput and CPU stress.
- **Broadcast Fan-out Stress Test (1-to-N):** Executes asymmetric bulk injection to measure queue dynamics, disk I/O bottlenecks, and database lock contention.
- **OS-Level Tuning Guidance:** Built-in heuristics to help sysadmins tune Linux kernels for massive socket concurrency.

## 🛠️ Installation & Usage

### 0. Download the Executable
Head over to the [Releases](../../releases) page and download the compiled binary that matches your server's architecture (e.g., `linux-x86_64-gnu-avx2`), along with the Python payload generator.

### 1. Pre-computation (Payload Generation)
To prevent local CPU cryptographic overhead from skewing network metrics, you must generate the PGP/MIME payloads first:
```bash
python3 -m venv venv
source venv/bin/activate
python3 risepulse-payload-gen.py
```

### 2. Execution
Run the compiled binary. If no `config.toml` is found, RISEPulse generates a documented template.

```bash
chmod +x risepulse-linux-x86_64-gnu-avx2
./risepulse-linux-x86_64-gnu-avx2
```

Edit `config.toml` with the target server, ports, credentials, and a **fresh `benchmark_run_id` for every repetition**. The run ID is embedded in each message and used by IMAP verification so stale mailbox contents cannot be counted as new deliveries.

For reproducible automation, bypass the interactive menu:

```bash
# Scenario 1: P2P
./risepulse-linux-x86_64-gnu-avx2 --scenario 1

# Scenario 2: broadcast fan-out
./risepulse-linux-x86_64-gnu-avx2 --scenario 2
```

RISEPulse writes a human-readable text report and a machine-readable JSON report under `results/`:

```text
results/<run-id>/scenario1.txt
results/<run-id>/scenario1.json
results/<run-id>/scenario2.txt
results/<run-id>/scenario2.json
```

Reports are written through a temporary file and atomically published. Existing reports are never overwritten; reusing a run ID fails closed. Keep `random_seed` identical across directly compared variants so payload assignment and configured jitter are reproducible. Archive the exact config, Cargo lockfile, binary checksum, and both reports with each benchmark run. Do not commit real passwords from `config.toml`.

### 3. Measurement integrity

The benchmark build:

- verifies the exact run-specific sequence set with `X-RISEPulse-Run-ID` and `X-RISEPulse-Sequence`;
- rejects missing, duplicate, unexpected, malformed, and stale-run observations;
- requires the final SMTP response after `DATA` to be `250` before counting a message as accepted;
- reports nearest-rank p50, p95, and p99 latency;
- records expected, SMTP-accepted, and IMAP-observed counts separately;
- rejects reused broadcast run IDs found in subscriber mailboxes;
- starts end-to-end timing before injection begins.

A benchmark is not trustworthy if the load generator itself saturates. Capture RISEPulse CPU, RSS, file descriptors, socket errors, and event-channel pressure alongside server telemetry.

## 👥 Contributing
Maintained by `@xSoshiant` @ [R.I.S.E. Labs](https://github.com/riselabs-group). 
Pull requests, issue reports, and kernel-tuning suggestions are highly welcome.

## 📄 License
This project is licensed under the GNU General Public License v3.0.