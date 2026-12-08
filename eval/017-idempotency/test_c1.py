"""验证定点断连和窗口分母的离线夹具。"""
from collections import defaultdict
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
from types import SimpleNamespace
import unittest

from c1 import proxy_for
from c1_review import target_result

RID = "00000000-0000-4000-8000-000000000001"
ROW = dict(kind="claim", user=1, activity=1, request_id=RID)
BODY = dict(requestId=RID, activityId=1, status="PENDING")
PATH = "/api/activities/1/claims"


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        self.server.requests.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
        payload = json.dumps(BODY).encode()
        self.send_response(self.server.code)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *_):
        pass


@contextmanager
def upstream(code):
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.requests, server.code = [], code
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        try:
            yield server
        finally:
            server.shutdown()
            worker.join()


class C1Tests(unittest.TestCase):
    def test_cuts_only_the_initial_202_before_sending_response(self):
        for upstream_status in (202, 409):
            with self.subTest(upstream_status=upstream_status), upstream(upstream_status) as server:
                app = SimpleNamespace(http_port=server.server_port, options=SimpleNamespace(request_timeout=2),
                                      services=SimpleNamespace(token="fixture"))
                with proxy_for(app, {RID: ROW}) as proxy:
                    status, body = proxy.request(PATH, 1, {"requestId": RID})
                    self.assertEqual(server.requests, [{"requestId": RID}])
                    self.assertEqual(proxy.receipts[RID]["status"], upstream_status)
                    if upstream_status == 202:
                        self.assertIsNone(status)
                        self.assertEqual(body["transport_error"], "RemoteDisconnected")
                        self.assertEqual(proxy.receipts[RID]["downstream_bytes"], 0)
                    else:
                        self.assertEqual((status, body), (upstream_status, BODY))
                        self.assertFalse(proxy.receipts[RID]["cut"])

    def test_wrong_retry_still_counts_as_a_window_hit(self):
        first = dict(sent=True, status=None, body={"transport_error": "RemoteDisconnected"},
                     reply_at="1970-01-01T00:00:01.010Z")
        proxy = dict(status=202, body=BODY, cut=True, downstream_bytes=0, received_at="1970-01-01T00:00:01Z")
        follow = dict(before_retry=dict(user=1, activity=1, status="PENDING", coupons=0, accepted_at="1", due_at="6"),
                      lookup=dict(status=200, body=BODY, sent_at="1970-01-01T00:00:01.020Z"),
                      retry=dict(status=409, body={}, sent_at="1970-01-01T00:00:01.030Z"))
        logs = defaultdict(list, c1_gate_enter=[{}], c1_gate_release=[{"epoch_ms": "1040", "reason": "client"}])
        report = target_result(ROW, first, proxy, follow, {}, {}, logs, [])
        self.assertTrue(report["hit"])
        self.assertFalse(report["passed"])
        self.assertIn("pending_receipts", report["errors"])


if __name__ == "__main__":
    unittest.main()
