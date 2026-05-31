#!/usr/bin/env python3
"""Generate realistic infrastructure log files for parallel analysis benchmarking.

Generates 6 types of log files:
  - nginx.log      (web server access/error logs)
  - app.log        (application structured logs)
  - database.log   (database query/connection logs)
  - auth.log       (authentication events)
  - system.log     (syslog-style system events)
  - network.log    (network/firewall events)

Each file contains correlated events (failure chains), temporal patterns,
and enough volume to benefit from parallel processing.

Usage:
    python3 gen_data.py [--dir DIR] [--size-mb N] [--seed S]
"""
import argparse
import os
import random
import time
from datetime import datetime, timedelta

# ─── Configuration ───────────────────────────────────────────────────────────

HOSTS = [
    "web-01", "web-02", "web-03", "web-04",
    "app-01", "app-02", "app-03",
    "db-master", "db-replica-01", "db-replica-02",
    "cache-01", "cache-02",
    "lb-01", "lb-02",
    "auth-01", "auth-02",
    "queue-01",
    "monitor-01",
]

SERVICES = [
    "nginx", "apache", "tomcat", "node-api", "python-api",
    "postgresql", "mysql", "redis", "memcached",
    "rabbitmq", "kafka", "elasticsearch",
    "haproxy", "keepalived",
    "sshd", "pam", "systemd", "crond", "journald",
    "iptables", "ufw", "openvpn",
]

ENDPOINTS = [
    "/api/v1/users", "/api/v1/orders", "/api/v1/products",
    "/api/v1/payments", "/api/v1/auth/login", "/api/v1/auth/logout",
    "/api/v1/search", "/api/v1/notifications", "/api/v1/reports",
    "/api/v2/graphql", "/api/v2/websocket", "/api/v2/stream",
    "/health", "/metrics", "/status",
    "/static/js/app.js", "/static/css/main.css", "/static/img/logo.png",
    "/admin/dashboard", "/admin/users", "/admin/logs",
]

HTTP_METHODS = ["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"]
HTTP_STATUS = [200, 200, 200, 200, 200, 201, 204, 301, 302, 304,
               400, 401, 403, 404, 404, 405, 408, 429,
               500, 502, 503, 504]

ERROR_MESSAGES = [
    "Connection timed out after 30000ms",
    "Connection refused to upstream server",
    "Authentication failed for user",
    "Out of memory: kill process",
    "No space left on device",
    "Segmentation fault (core dumped)",
    "Service unavailable: circuit breaker open",
    "Network unreachable: no route to host",
    "Database connection pool exhausted",
    "Too many open files (ulimit reached)",
    "SSL handshake failed: certificate expired",
    "DNS resolution failed for hostname",
    "Disk I/O error: read-only filesystem",
    "Process killed by OOM killer",
    "Maximum retry attempts exceeded",
    "Queue overflow: messages dropped",
    "Replication lag exceeded threshold",
    "Deadlock detected: rolling back transaction",
    "Connection reset by peer",
    "Permission denied: insufficient privileges",
]

WARNING_MESSAGES = [
    "High CPU usage detected: 92%",
    "Memory usage above threshold: 87%",
    "Disk usage warning: /var/log at 85%",
    "Connection pool near capacity: 45/50",
    "Response time degraded: avg 2500ms",
    "Cache hit ratio below threshold: 62%",
    "Replication lag increasing: 3.2s",
    "Queue depth growing: 15000 messages",
    "GC pause exceeded 200ms",
    "File descriptor count high: 900/1024",
    "SSL certificate expires in 7 days",
    "Slow query detected: 4500ms",
    "Rate limit approaching for client",
    "Health check response delayed: 5000ms",
    "Background job queue backlog: 500 jobs",
]

INFO_MESSAGES = [
    "Request processed successfully",
    "Connection established to upstream",
    "Cache refreshed for key",
    "Background job completed",
    "Configuration reloaded",
    "Health check passed",
    "Session created for user",
    "Query executed in {ms}ms",
    "File uploaded successfully: {size}MB",
    "Deployment completed: version {ver}",
    "Backup completed: {size}GB",
    "Index rebuild completed",
    "Connection pool resized: {n} connections",
    "Log rotation completed",
    "Scheduled task executed",
]

DB_QUERIES = [
    "SELECT * FROM users WHERE id = ?",
    "INSERT INTO orders (user_id, amount) VALUES (?, ?)",
    "UPDATE sessions SET last_active = NOW() WHERE token = ?",
    "DELETE FROM cache_entries WHERE expires_at < NOW()",
    "SELECT COUNT(*) FROM events WHERE created_at > ?",
    "BEGIN; UPDATE accounts SET balance = balance - ?; COMMIT",
    "CREATE INDEX CONCURRENTLY idx_events_ts ON events(timestamp)",
    "VACUUM ANALYZE large_table",
    "EXPLAIN ANALYZE SELECT * FROM orders JOIN users ON ...",
    "ALTER TABLE logs ADD PARTITION FOR VALUES FROM (...) TO (...)",
]

USERNAMES = [
    "admin", "root", "deploy", "service-account", "john.doe",
    "jane.smith", "api-gateway", "monitoring", "backup-agent",
    "unknown", "scanner-bot", "test-user",
]

IPS = [f"10.0.{random.randint(1,254)}.{random.randint(1,254)}" for _ in range(50)] + \
      [f"192.168.{random.randint(1,10)}.{random.randint(1,254)}" for _ in range(30)] + \
      [f"172.16.{random.randint(0,31)}.{random.randint(1,254)}" for _ in range(20)]


def gen_timestamp(base: datetime, offset_seconds: float) -> str:
    """ISO 8601 timestamp."""
    ts = base + timedelta(seconds=offset_seconds)
    return ts.strftime("%Y-%m-%dT%H:%M:%S.") + f"{random.randint(0,999):03d}Z"


def gen_nginx_line(ts: str, rng: random.Random) -> str:
    """Nginx combined log format."""
    ip = rng.choice(IPS)
    method = rng.choice(HTTP_METHODS)
    endpoint = rng.choice(ENDPOINTS)
    status = rng.choice(HTTP_STATUS)
    size = rng.randint(100, 500000) if status < 400 else rng.randint(50, 500)
    response_ms = rng.randint(1, 200) if status < 400 else rng.randint(500, 30000)
    host = rng.choice(["web-01", "web-02", "web-03", "web-04"])

    # Determine severity from status
    if status >= 500:
        sev = rng.choice(["ERROR", "CRITICAL"])
        msg = rng.choice(ERROR_MESSAGES[:6])
    elif status >= 400:
        sev = "WARNING"
        msg = f"{method} {endpoint} returned {status}"
    else:
        sev = "INFO"
        msg = f"{method} {endpoint} completed in {response_ms}ms"

    return f"{ts} {host} nginx {sev} {ip} {method} {endpoint} {status} {size} {response_ms}ms {msg}\n"


def gen_app_line(ts: str, rng: random.Random) -> str:
    """Application structured log."""
    host = rng.choice(["app-01", "app-02", "app-03"])
    service = rng.choice(["node-api", "python-api", "tomcat"])

    roll = rng.random()
    if roll < 0.005:
        sev = "CRITICAL"
        msg = rng.choice(ERROR_MESSAGES)
    elif roll < 0.03:
        sev = "ERROR"
        msg = rng.choice(ERROR_MESSAGES)
    elif roll < 0.08:
        sev = "WARNING"
        msg = rng.choice(WARNING_MESSAGES)
    elif roll < 0.15:
        sev = "DEBUG"
        msg = f"Trace: processing request from {rng.choice(IPS)}"
    else:
        sev = "INFO"
        msg = rng.choice(INFO_MESSAGES).format(
            ms=rng.randint(5, 500), size=rng.randint(1, 50),
            ver=f"2.{rng.randint(0,9)}.{rng.randint(0,99)}",
            n=rng.randint(10, 100))

    return f"{ts} {host} {service} {sev} {msg}\n"


def gen_database_line(ts: str, rng: random.Random) -> str:
    """Database log."""
    host = rng.choice(["db-master", "db-replica-01", "db-replica-02"])
    service = rng.choice(["postgresql", "mysql"])

    roll = rng.random()
    if roll < 0.003:
        sev = "CRITICAL"
        msg = rng.choice([
            "Database connection pool exhausted",
            "Deadlock detected: rolling back transaction",
            "Replication stream broken: failover initiated",
            "Out of memory: kill process postgresql",
        ])
    elif roll < 0.02:
        sev = "ERROR"
        msg = rng.choice([
            f"Query timeout after 30000ms: {rng.choice(DB_QUERIES)}",
            "Connection refused: too many connections (max 500)",
            "Lock wait timeout exceeded: aborting statement",
            "Disk write failed: no space left on device",
        ])
    elif roll < 0.06:
        sev = "WARNING"
        msg = rng.choice([
            f"Slow query ({rng.randint(1000, 10000)}ms): {rng.choice(DB_QUERIES)}",
            f"Replication lag: {rng.uniform(0.5, 5.0):.1f}s behind master",
            f"Connection pool usage: {rng.randint(40, 49)}/50",
            f"Table bloat detected: {rng.choice(['users', 'events', 'logs'])} at {rng.randint(30,80)}%",
        ])
    else:
        sev = "INFO"
        query_time = rng.randint(1, 200)
        msg = f"Query completed in {query_time}ms: {rng.choice(DB_QUERIES)}"

    return f"{ts} {host} {service} {sev} {msg}\n"


def gen_auth_line(ts: str, rng: random.Random) -> str:
    """Authentication log."""
    host = rng.choice(["auth-01", "auth-02"])
    service = rng.choice(["sshd", "pam"])
    ip = rng.choice(IPS)
    user = rng.choice(USERNAMES)

    roll = rng.random()
    if roll < 0.01:
        sev = "CRITICAL"
        msg = f"Brute force detected: {rng.randint(50,500)} failed attempts from {ip}"
    elif roll < 0.06:
        sev = "ERROR"
        msg = rng.choice([
            f"Authentication failed for user {user} from {ip}",
            f"Invalid SSH key for user {user} from {ip}",
            f"Account locked after {rng.randint(3,10)} failed attempts: {user}",
            f"Permission denied: {user} attempted privileged operation",
        ])
    elif roll < 0.12:
        sev = "WARNING"
        msg = rng.choice([
            f"Multiple login attempts from {ip} for user {user}",
            f"Session expired for user {user}",
            f"Unusual login time for user {user} from {ip}",
            f"Password near expiration for user {user}: {rng.randint(1,7)} days",
        ])
    else:
        sev = "INFO"
        msg = rng.choice([
            f"Successful login for user {user} from {ip}",
            f"Session created for user {user}",
            f"Password changed for user {user}",
            f"SSH key rotated for user {user}",
        ])

    return f"{ts} {host} {service} {sev} {msg}\n"


def gen_system_line(ts: str, rng: random.Random) -> str:
    """System/syslog style."""
    host = rng.choice(HOSTS)
    service = rng.choice(["systemd", "crond", "journald", "kernel"])

    roll = rng.random()
    if roll < 0.004:
        sev = "CRITICAL"
        msg = rng.choice([
            "Kernel panic: not syncing",
            f"Out of memory: kill process {rng.randint(1000,9999)}",
            "Segmentation fault (core dumped)",
            "System halt initiated: thermal emergency",
        ])
    elif roll < 0.025:
        sev = "ERROR"
        msg = rng.choice([
            f"Service {rng.choice(SERVICES)} failed to start",
            f"Disk I/O error on /dev/sd{rng.choice('abcd')}{rng.randint(1,4)}",
            "No space left on device: /var/log",
            f"Process {rng.randint(1000,9999)} killed by OOM killer",
            "Too many open files: ulimit reached",
        ])
    elif roll < 0.07:
        sev = "WARNING"
        msg = rng.choice([
            f"High CPU usage: {rng.randint(85,99)}% on core {rng.randint(0,15)}",
            f"Memory pressure: {rng.randint(85,98)}% used",
            f"Disk space warning: {rng.choice(['/var/log', '/tmp', '/home'])} at {rng.randint(80,95)}%",
            f"NTP clock drift: {rng.uniform(0.1, 2.0):.3f}s",
            f"Load average high: {rng.uniform(8.0, 32.0):.2f}",
        ])
    else:
        sev = "INFO"
        msg = rng.choice([
            f"Service {rng.choice(SERVICES)} started",
            "System clock synchronized",
            "Log rotation completed",
            f"Cron job executed: /etc/cron.d/{rng.choice(['backup', 'cleanup', 'report', 'monitor'])}",
            f"Kernel module loaded: {rng.choice(['ext4', 'nf_conntrack', 'overlay', 'br_netfilter'])}",
        ])

    return f"{ts} {host} {service} {sev} {msg}\n"


def gen_network_line(ts: str, rng: random.Random) -> str:
    """Network/firewall log."""
    host = rng.choice(["lb-01", "lb-02", "queue-01", "monitor-01"])
    service = rng.choice(["iptables", "haproxy", "openvpn", "keepalived"])
    src_ip = rng.choice(IPS)
    dst_ip = rng.choice(IPS)
    port = rng.choice([22, 80, 443, 5432, 6379, 8080, 9200, 5672, 3306])

    roll = rng.random()
    if roll < 0.005:
        sev = "CRITICAL"
        msg = rng.choice([
            f"Network unreachable: no route to {dst_ip}",
            "BGP session lost with upstream provider",
            "VPN tunnel down: all connections dropped",
            f"DDoS detected: {rng.randint(10000, 100000)} packets/s from {src_ip}",
        ])
    elif roll < 0.03:
        sev = "ERROR"
        msg = rng.choice([
            f"Connection refused: {src_ip}:{port} -> {dst_ip}:{port}",
            f"Connection reset by peer: {dst_ip}:{port}",
            f"Backend server unavailable: {dst_ip}:{port}",
            f"TCP SYN flood detected from {src_ip}",
        ])
    elif roll < 0.08:
        sev = "WARNING"
        msg = rng.choice([
            f"High latency to {dst_ip}: {rng.randint(200, 2000)}ms RTT",
            f"Packet loss detected: {rng.randint(5, 30)}% to {dst_ip}",
            f"Connection limit approaching: {rng.randint(900, 990)}/1000",
            f"Bandwidth threshold exceeded on eth{rng.randint(0, 3)}",
        ])
    else:
        sev = "INFO"
        msg = rng.choice([
            f"Connection accepted: {src_ip} -> {dst_ip}:{port}",
            f"Firewall rule matched: ACCEPT {src_ip} -> {dst_ip}:{port}",
            f"Health check passed for backend {dst_ip}:{port}",
            f"VPN client connected: {src_ip}",
        ])

    return f"{ts} {host} {service} {sev} {msg}\n"


# ─── Failure chain injection ────────────────────────────────────────────────

def inject_failure_chain(lines_by_file: dict, base_time: datetime,
                         offset: float, rng: random.Random) -> float:
    """Inject a correlated failure chain across multiple log files."""
    chain_type = rng.choice([
        "database_cascade", "network_outage", "oom_cascade",
        "auth_attack", "disk_failure",
    ])

    ts_base = offset
    if chain_type == "database_cascade":
        # DB slow → pool exhausted → app errors → nginx 503
        ts = gen_timestamp(base_time, ts_base)
        lines_by_file["database"].append(
            f"{ts} db-master postgresql WARNING Slow query (8500ms): {rng.choice(DB_QUERIES)}\n")
        ts = gen_timestamp(base_time, ts_base + 2)
        lines_by_file["database"].append(
            f"{ts} db-master postgresql ERROR Database connection pool exhausted\n")
        ts = gen_timestamp(base_time, ts_base + 3)
        lines_by_file["app"].append(
            f"{ts} app-01 python-api ERROR Connection timed out after 30000ms\n")
        ts = gen_timestamp(base_time, ts_base + 3.5)
        lines_by_file["app"].append(
            f"{ts} app-02 node-api ERROR Database connection pool exhausted\n")
        ts = gen_timestamp(base_time, ts_base + 4)
        lines_by_file["nginx"].append(
            f"{ts} web-01 nginx ERROR {rng.choice(IPS)} GET /api/v1/users 503 0 30001ms Service unavailable: circuit breaker open\n")
        ts = gen_timestamp(base_time, ts_base + 4.5)
        lines_by_file["system"].append(
            f"{ts} db-master systemd CRITICAL Out of memory: kill process postgresql\n")
        return ts_base + 5

    elif chain_type == "network_outage":
        ts = gen_timestamp(base_time, ts_base)
        lines_by_file["network"].append(
            f"{ts} lb-01 haproxy WARNING High latency to 10.0.5.1: 1500ms RTT\n")
        ts = gen_timestamp(base_time, ts_base + 1)
        lines_by_file["network"].append(
            f"{ts} lb-01 haproxy ERROR Connection refused: 10.0.5.1:8080 -> 10.0.5.2:8080\n")
        ts = gen_timestamp(base_time, ts_base + 2)
        lines_by_file["network"].append(
            f"{ts} lb-01 keepalived CRITICAL Network unreachable: no route to 10.0.5.2\n")
        ts = gen_timestamp(base_time, ts_base + 2.5)
        lines_by_file["nginx"].append(
            f"{ts} web-01 nginx ERROR {rng.choice(IPS)} GET /api/v1/orders 502 0 15000ms Connection refused to upstream server\n")
        ts = gen_timestamp(base_time, ts_base + 3)
        lines_by_file["app"].append(
            f"{ts} app-01 node-api CRITICAL Service unavailable: circuit breaker open\n")
        return ts_base + 4

    elif chain_type == "oom_cascade":
        ts = gen_timestamp(base_time, ts_base)
        lines_by_file["system"].append(
            f"{ts} app-02 kernel WARNING Memory pressure: 95% used\n")
        ts = gen_timestamp(base_time, ts_base + 1)
        lines_by_file["system"].append(
            f"{ts} app-02 kernel ERROR Process {rng.randint(1000,9999)} killed by OOM killer\n")
        ts = gen_timestamp(base_time, ts_base + 1.5)
        lines_by_file["app"].append(
            f"{ts} app-02 python-api CRITICAL Out of memory: kill process\n")
        ts = gen_timestamp(base_time, ts_base + 2)
        lines_by_file["nginx"].append(
            f"{ts} web-02 nginx ERROR {rng.choice(IPS)} POST /api/v1/payments 503 0 0ms Service unavailable: circuit breaker open\n")
        return ts_base + 3

    elif chain_type == "auth_attack":
        ip = f"45.{rng.randint(1,254)}.{rng.randint(1,254)}.{rng.randint(1,254)}"
        for i in range(5):
            ts = gen_timestamp(base_time, ts_base + i * 0.5)
            lines_by_file["auth"].append(
                f"{ts} auth-01 sshd ERROR Authentication failed for user {rng.choice(USERNAMES)} from {ip}\n")
        ts = gen_timestamp(base_time, ts_base + 3)
        lines_by_file["auth"].append(
            f"{ts} auth-01 pam CRITICAL Brute force detected: {rng.randint(50,200)} failed attempts from {ip}\n")
        ts = gen_timestamp(base_time, ts_base + 3.5)
        lines_by_file["network"].append(
            f"{ts} lb-01 iptables INFO Firewall rule matched: DROP {ip} -> 10.0.1.1:22\n")
        return ts_base + 4

    else:  # disk_failure
        ts = gen_timestamp(base_time, ts_base)
        lines_by_file["system"].append(
            f"{ts} db-replica-01 kernel WARNING Disk space warning: /var/log at 92%\n")
        ts = gen_timestamp(base_time, ts_base + 5)
        lines_by_file["system"].append(
            f"{ts} db-replica-01 kernel ERROR Disk I/O error on /dev/sda1\n")
        ts = gen_timestamp(base_time, ts_base + 6)
        lines_by_file["database"].append(
            f"{ts} db-replica-01 postgresql CRITICAL Disk write failed: no space left on device\n")
        ts = gen_timestamp(base_time, ts_base + 7)
        lines_by_file["database"].append(
            f"{ts} db-replica-01 postgresql ERROR Replication stream broken: failover initiated\n")
        return ts_base + 8


# ─── Main generation ─────────────────────────────────────────────────────────

GENERATORS = {
    "nginx":    gen_nginx_line,
    "app":      gen_app_line,
    "database": gen_database_line,
    "auth":     gen_auth_line,
    "system":   gen_system_line,
    "network":  gen_network_line,
}


def generate_logs(output_dir: str, target_mb: int, seed: int):
    """Generate all 6 log files."""
    rng = random.Random(seed)
    os.makedirs(output_dir, exist_ok=True)

    base_time = datetime(2026, 5, 30, 0, 0, 0)
    target_bytes_per_file = target_mb * 1024 * 1024

    # Pre-generate failure chains
    chain_lines = {k: [] for k in GENERATORS}
    chain_offset = 0.0
    num_chains = max(50, target_mb // 2)
    total_seconds = 24 * 3600  # 24 hours of logs

    for _ in range(num_chains):
        chain_start = rng.uniform(0, total_seconds)
        inject_failure_chain(chain_lines, base_time, chain_start, rng)

    for file_type, gen_fn in GENERATORS.items():
        filepath = os.path.join(output_dir, f"{file_type}.log")
        print(f"  Generating {filepath} (~{target_mb} MB)...")
        written = 0
        chain_idx = 0
        sorted_chains = sorted(chain_lines[file_type])

        with open(filepath, "w") as f:
            offset = 0.0
            while written < target_bytes_per_file:
                # Interleave normal lines with chain events
                step = rng.uniform(0.001, 0.5)
                offset += step
                if offset > total_seconds:
                    offset = 0.0  # wrap around

                # Insert any pending chain lines
                while chain_idx < len(sorted_chains):
                    line = sorted_chains[chain_idx]
                    f.write(line)
                    written += len(line)
                    chain_idx += 1
                    if chain_idx >= len(sorted_chains):
                        break
                    # Check if next chain line is "close" in sequence
                    if rng.random() > 0.3:
                        break

                ts = gen_timestamp(base_time, offset)
                line = gen_fn(ts, rng)
                f.write(line)
                written += len(line)

        actual_mb = written / (1024 * 1024)
        print(f"    → {actual_mb:.1f} MB written")

    print(f"\n  Total: {sum(os.path.getsize(os.path.join(output_dir, f'{t}.log')) for t in GENERATORS) / (1024*1024):.1f} MB across 6 files")


def main():
    parser = argparse.ArgumentParser(description="Generate infrastructure log files")
    parser.add_argument("--dir", default="data", help="Output directory")
    parser.add_argument("--size-mb", type=int, default=50,
                        help="Target size per file in MB (default: 50)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    args = parser.parse_args()

    print(f"Generating 6 log files × {args.size_mb} MB each (seed={args.seed})...")
    t0 = time.time()
    generate_logs(args.dir, args.size_mb, args.seed)
    elapsed = time.time() - t0
    print(f"Done in {elapsed:.1f}s")


if __name__ == "__main__":
    main()
