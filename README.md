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
Run the compiled binary. If no `config.toml` is found, RISEPulse will generate a documented template for you.
```bash
chmod +x risepulse-linux-x86_64-gnu
./risepulse-linux-x86_64-gnu-avx2
```
Edit the generated `config.toml` with your target server IP, ports, and credentials, then rerun the executable to access the interactive orchestration dashboard.

## 👥 Contributing
Maintained by `@xSoshiant` @ [R.I.S.E. Labs](https://github.com/riselabs-group). 
Pull requests, issue reports, and kernel-tuning suggestions are highly welcome.

## 📄 License
This project is licensed under the GNU General Public License v3.0.