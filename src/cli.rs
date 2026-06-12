use std::io::{self, Write};

pub fn show_menu() -> String {
    if cfg!(unix) {
        let _ = std::process::Command::new("clear").status();
    }

    println!("{}", "=".repeat(85));
    println!("    ____  _________ ___________      __         ");
    println!("   / __ \\/  _/ ___// ____/ __ \\__  __/ /_  ___  ");
    println!("  / /_/ // / \\__ \\/ __/ / /_/ / / / / / / ___/  ");
    println!(" / _, _// / ___/ / /___/ ____/ /_/ / / (__  )   ");
    println!("/_/ |_/___//____/_____/_/    \\__,_/_/_/____/    ");
    println!("                                                ");
    println!(" 🛠️  HIGH-PERFORMANCE MAIL SERVER BENCHMARKING SUITE");
    println!(" 🏴‍☠️  Powered by R.I.S.E. (riselabs) | v0.1.0");
    println!("{}", "=".repeat(85));

    println!(" ⚠️  CRITICAL: UNLEASH MAXIMUM PERFORMANCE (OS TUNING)");
    println!(" Default Linux kernels aggressively restrict massive concurrent connections to");
    println!(" prevent DDoS attacks. To utilize 100% of RISEPulse capabilities and avoid");
    println!(" silent connection drops, execute these tuning parameters on the CLIENT node:");
    println!();
    println!("   $ sudo sysctl -w net.ipv4.ip_local_port_range=\"1024 65535\"");
    println!("   $ sudo sysctl -w net.ipv4.tcp_tw_reuse=1");
    println!("   $ sudo sysctl -w fs.file-max=1000000");
    println!("   $ sudo sysctl -w net.core.somaxconn=65535");
    println!("   $ ulimit -n 1000000");
    println!("{}", "=".repeat(85));

    println!(" [1] Execute Scenario 1: Decoupled Peer-to-Peer Load Test");
    println!("     - Evaluates continuous concurrent connections, throughput, and CPU stress.");
    println!(" [2] Execute Scenario 2: Broadcast Fan-out Stress Test");
    println!("     - Evaluates mail queue dynamics, disk I/O bottlenecks, and db backpressure.");
    println!(" [3] 📚 Technical Reference & Deployment Guide (Documentation)");
    println!(" [0] Terminate");
    println!("{}", "=".repeat(85));

    print!("\nSelect an option [0-3]: ");
    io::stdout().flush().unwrap();

    let mut choice = String::new();
    io::stdin().read_line(&mut choice).unwrap();

    choice
}

pub fn print_tutorial() {
    if cfg!(unix) {
        let _ = std::process::Command::new("clear").status();
    }

    println!("\n{}", "=".repeat(90));
    println!(" 📚 TECHNICAL REFERENCE & DEPLOYMENT GUIDE [RISEPULSE]");
    println!("{}", "=".repeat(90));
    println!(
        "RISEPulse is a benchmarking tool designed to stress-test SMTP/IMAP\n\
         subsystems (e.g., Stalwart, Maddy, Dovecot).\n"
    );

    println!("🛠️  PRE-EXECUTION CHECKLIST & WORKFLOW:");
    println!("{}", "-".repeat(40));

    println!(
        "1. PRE-COMPUTED PAYLOAD GENERATION\n\
            - To prevent local CPU encryption bottlenecks from skewing network metrics,\n\
              email payloads must be pre-generated before executing the benchmark.\n\
            - Execute the utility script: `python3 risepulse-payload-gen.py`\n\
            - This allocates a static memory pool on disk containing uniquely initialized\n\
              PGP/MIME encrypted (.eml) structures mimicking standard Delta Chat clients.\n"
    );

    println!(
        "2. ENVIRONMENT CONFIGURATION (`config.toml`)\n\
            - Ensure the following mandatory variables are accurately defined:\n\
              * `target_host`: Target IPv4 address or FQDN of the destination mail server.\n\
              * `user_password`: Shared authentication credential utilized across all test users.\n\
              * `global_socket_timeout`: Maximum explicit wait time allocated for TCP/TLS steps.\n\
              * `s2_max_workers`: Defines the maximum concurrency ceiling for IMAP tracking tasks.\n"
    );

    println!(
        "3. MAILBOX PROVISIONING (SERVER-SIDE REQUIREMENTS)\n\
            - Before triggering the network orchestra, you must provision the target accounts\n\
              on your server instance matching the templates specified in the configuration:\n\
              * Scenario 1: Provision `bench1@<domain>` through `bench200@<domain>`.\n\
                (Calculated as: `s1_pairs_count` * 2, factoring in the `s1_receiver_offset`).\n\
              * Scenario 2: Provision the broadcast authority `channel_admin@<domain>` (Admin account)\n\
                and subscriber array `sub1@<domain>` through `sub2000@<domain>`.\n"
    );

    println!("📊 SYSTEM ARCHITECTURE & SCENARIO METRICS:");
    println!("{}", "-".repeat(40));

    println!(
        "- Scenario 1 (Decoupled P2P):\n\
           Simulates symmetric 1-to-1 duplex communication channels. Spawns dedicated IMAP\n\
           listeners utilizing IMAP IDLE to monitor arrival deltas instantly, while concurrent\n\
           SMTP senders inject payloads. Ideal for measuring baseline latency distribution (P50/P95).\n"
    );

    println!(
        "- Scenario 2 (Mass Broadcast Fan-out):\n\
           Executes asymmetric 1-to-N bulk injection. A singular administrative connection\n\
           submits an email containing thousands of expanded RCPT TO envelopes. Measures internal\n\
           routing degradation, queue delivery velocity, disk flush cycles, and lock contention.\n"
    );

    println!("⚙️  ADVANCED KERNEL & NETWORK TUNING (AVOIDING SILENT BOTTLENECKS):");
    println!("{}", "-".repeat(40));
    println!(
        "When injecting thousands of concurrent connections, the OS network stack becomes the primary\n\
         bottleneck. System Administrators MUST be aware of the following mitigation strategies:\n"
    );

    println!(
        " 🔴 1. Ephemeral Port Exhaustion & TIME_WAIT Traps\n\
         \t- Symptom: 'Cannot assign requested address' errors during Scenario 1.\n\
         \t- Cause: Closed TCP sockets enter a 60-second TIME_WAIT state, depleting available ports.\n\
         \t- Fix: `sysctl -w net.ipv4.tcp_tw_reuse=1` and expand `net.ipv4.ip_local_port_range`.\n"
    );

    println!(
        " 🔴 2. File Descriptor Limits (OS Error 24)\n\
         \t- Symptom: 'Too many open files' resulting in application crashes.\n\
         \t- Cause: Unix-like systems limit the number of active sockets per user (default: 1024).\n\
         \t- Fix: Execute `ulimit -n 1000000` in the active terminal before running RISEPulse.\n"
    );

    println!(
        " 🔴 3. SYN Cookies & Connection Drops (Target Server)\n\
         \t- Symptom: 'Connection timed out' or sluggish SMTP handshakes during Scenario 2.\n\
         \t- Cause: The target server interprets the massive Fan-out injection as a SYN Flood attack.\n\
         \t- Fix: On the TARGET SERVER, increase backlog via `sysctl -w net.core.somaxconn=65535`.\n"
    );

    println!(
        " 🔴 4. Firewall State Tracking (nf_conntrack)\n\
         \t- Symptom: Silent packet drops. Latency skyrockets while the target server CPU is idle.\n\
         \t- Cause: Iptables/Kubernetes CNI fills its connection tracking table (default 65k).\n\
         \t- Fix: Check `dmesg` for 'nf_conntrack: table full'. If present, bypass firewall for\n\
         \t  test IPs or increase `net.netfilter.nf_conntrack_max`.\n"
    );

    println!(
        " 🔴 5. Target Server Traps (Hardware Bottlenecks)\n\
         \t- TLS Handshake Overhead: Establishing 2000 concurrent TLS sessions is CPU-bound.\n\
         \t  If `SMTP Connect` times are high, your CPU is failing, not the network.\n\
         \t- Disk I/O Wait (fsync): Mail servers wait for disk flushes before sending '250 OK'.\n\
         \t  If `SMTP Payload Inject` P95 latency is extremely high, your storage (SSD/HDD) is \n\
         \t  bottlenecking the queue, causing internal backpressure.\n"
    );

    print!("Press [ENTER] to return to the principal command dashboard...");
    io::stdout().flush().unwrap();
    let mut discard = String::new();
    io::stdin().read_line(&mut discard).unwrap();
}
