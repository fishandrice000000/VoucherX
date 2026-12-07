"""在 WSL 用本地轻量 HTTP 回包验证最高档的实际起发能力，结果仅用于发生器检查。"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import gc
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import multiprocessing
import os
from pathlib import Path
import sys
import time
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/eval"))
from batch import validate_batch_plan
from evidence import write_json
from redemption_capacity import driver_window
from run import Application, REDEEM_PATH, arguments, dispatch_rows


class Reply(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        self.send_response(200 if self.path == REDEEM_PATH else 202)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, *args):
        pass


def serve(pipe, cpus):
    os.sched_setaffinity(0, cpus)
    class Server(ThreadingHTTPServer):
        request_queue_size = 256

    with Server(("127.0.0.1", 0), Reply) as server:
        pipe.send((server.server_port, sorted(os.sched_getaffinity(0))))
        pipe.close()
        server.serve_forever()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    out = args.out or Path(os.environ["VOUCHERX_RESULT_DIR"]) / "driver-smoke"
    config = Path(__file__).with_name("016-1.toml")
    batch = arguments(["--config", str(config), "--out", str(out)])
    validate_batch_plan(batch)
    trial = batch.rounds[batch.batch["sequence"][-1]].options
    out.mkdir(parents=True, exist_ok=False)
    ctx = multiprocessing.get_context("spawn")
    receive, send = ctx.Pipe(duplex=False)
    server = ctx.Process(target=serve, args=(send, batch.cpu.service), daemon=True)
    server.start()
    send.close()
    try:
        if not receive.poll(10):
            raise RuntimeError("轻量 HTTP 服务未就绪")
        port, server_cpus = receive.recv()
        os.sched_setaffinity(0, batch.cpu.driver)
        driver_cpus = sorted(os.sched_getaffinity(0))
        if set(server_cpus) != set(batch.cpu.service) or set(driver_cpus) != set(batch.cpu.driver):
            raise RuntimeError("发生器或回包端实际 CPU 掩码与配置不符")
        app = SimpleNamespace(http_port=port, options=trial, services=SimpleNamespace(token="fixture"))
        app.request = Application.request.__get__(app)
        gc.collect()
        gc.disable()
        try:
            with ThreadPoolExecutor(trial.concurrency) as workers:
                futures, omitted = dispatch_rows(workers, trial, app, trial.workload.rows, time.monotonic() + .2)
                replies = [f.result() for f in futures] + omitted
        finally:
            gc.enable()
    finally:
        receive.close()
        server.terminate()
        server.join()
    windows = [driver_window(replies, s, s + 30) for s in range(90, 270, 30)]
    http_errors = sum(r["sent"] and r["status"] != (200 if r["kind"] == "redeem" else 202) for r in replies)
    passed = not omitted and not http_errors and all(
        w[k]["start_lag_p99_ms"] is not None and w[k]["start_lag_p99_ms"] <= 20
        for w in windows for k in ("claim", "redeem"))
    write_json(out / "responses.json", replies)
    write_json(out / "driver-smoke.json", {"passed": passed, "http_errors": http_errors, "omitted": len(omitted),
               "logical_sha256": trial.workload.logical_sha256, "concurrency": trial.concurrency,
               "driver_cpus": driver_cpus, "server_cpus": server_cpus, "windows": windows})
    if not passed:
        raise SystemExit("最高档起发冒烟未通过，详见 driver-smoke.json")


if __name__ == "__main__":
    main()
