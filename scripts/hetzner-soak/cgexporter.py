#!/usr/bin/env python3
"""Per-container cgroup v2 exporter (cAdvisor replacement for the soak host)."""
import http.server, subprocess, time, os

CACHE = {"t": 0, "m": {}}

def containers():
    if time.time() - CACHE["t"] > 30:
        out = subprocess.run(["docker", "ps", "--no-trunc", "--format", "{{.ID}} {{.Names}}"], capture_output=True, text=True).stdout
        CACHE["m"] = dict(l.split(" ", 1) for l in out.split("\n") if l.strip())
        CACHE["t"] = time.time()
    return CACHE["m"]

def kv(path):
    d = {}
    try:
        for l in open(path):
            k, v = l.split()
            d[k] = int(v)
    except OSError:
        pass
    return d

class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        lines = []
        for cid, name in containers().items():
            base = f"/sys/fs/cgroup/system.slice/docker-{cid}.scope"
            if not os.path.isdir(base):
                continue
            cpu = kv(base + "/cpu.stat")
            mem = kv(base + "/memory.stat")
            try:
                cur = int(open(base + "/memory.current").read())
            except OSError:
                continue
            l = f'name="{name}"'
            lines.append(f"container_cpu_usage_seconds_total{{{l}}} {cpu.get('usage_usec', 0) / 1e6}")
            lines.append(f"container_memory_current_bytes{{{l}}} {cur}")
            lines.append(f"container_memory_working_set_bytes{{{l}}} {max(0, cur - mem.get('inactive_file', 0))}")
            lines.append(f"container_memory_rss{{{l}}} {mem.get('anon', 0)}")
            lines.append(f"container_memory_file_bytes{{{l}}} {mem.get('file', 0)}")
            lines.append(f"container_pgmajfault_total{{{l}}} {mem.get('pgmajfault', 0)}")
        body = ("\n".join(lines) + "\n").encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *a):
        pass

http.server.ThreadingHTTPServer(("0.0.0.0", 9105), H).serve_forever()
