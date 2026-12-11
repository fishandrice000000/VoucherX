#!/usr/bin/env python3
"""在独立部署按原号完成购票、收款、出票、验票及独立渠道核对。"""
import json
import os
import secrets
import subprocess
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from bt_job import check_platform_outcome_store, check_synchronous_broker
import bt_mock
from bt_plan import HTTP_TIMEOUT_MS, PAYMENT_HTTP_TIMEOUT_MS, payment_post

ROOT = Path(__file__).resolve().parents[2]
STATE = Path(os.environ.get("BETHERE_STATE_DIR", Path.home() / "voucherx-runner/state/bethere"))
RESULT = Path(os.environ["VOUCHERX_RESULT_DIR"])
PORT = int(subprocess.check_output(
    ["bash", "-euc", 'source "$1"; printf "%s" "${BETHERE_PLATFORM_PORT:-18089}"',
     "bethere-port", str(STATE / ".env")], text=True))
BASE = f"http://127.0.0.1:{PORT}"
PROJECT = os.environ.get("BETHERE_SMOKE_PROJECT", "bethere")
COMPOSE = ["docker", "compose", "-p", PROJECT, "--env-file", str(STATE / ".env")]
FIXTURE = (RESULT if os.environ.get("BETHERE_SMOKE_FRESH") == "1" else STATE) / "smoke-order.json"
RECEIPT_HEADER = "X-BeThere-Receipt"


def api(method, path, token=None, body=None, *, receipt=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    if receipt:
        headers[RECEIPT_HEADER] = receipt
    req = Request(BASE + path, headers=headers, method=method,
                  data=None if body is None else json.dumps(body).encode())
    timeout_ms = PAYMENT_HTTP_TIMEOUT_MS if payment_post(method, path) else HTTP_TIMEOUT_MS
    try:
        with urlopen(req, timeout=timeout_ms / 1000) as response:
            return response.status, json.load(response), response.headers.get(RECEIPT_HEADER)
    except HTTPError as error:
        return error.code, json.load(error), None


def sql(statement):
    command = COMPOSE + ["exec", "-T", "mysql", "sh", "-ec",
                         'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -N -B -u "$MYSQL_USER" "$MYSQL_DATABASE"']
    return subprocess.check_output(command, input=statement, text=True, cwd=ROOT).strip()


def wait_platform(process):
    for _ in range(160):
        if process.poll() is not None:
            raise RuntimeError(f"平台退出 {process.returncode}")
        try:
            if api("GET", "/actuator/health")[0] == 200 and check_platform_outcome_store(RESULT / "platform.log"):
                return
        except (OSError, URLError, ValueError):
            pass
        time.sleep(0.25)
    raise TimeoutError("平台启动超时")


def exercise(tokens, platform_pid):
    now = datetime.now(timezone.utc)
    def window(hours):
        return {"start": (now - timedelta(minutes=5)).isoformat(), "end": (now + timedelta(hours=hours)).isoformat()}
    if FIXTURE.exists():
        fixture = json.loads(FIXTURE.read_text())
    else:
        fixture = {"requestId": str(uuid.uuid4()), "attemptId": str(uuid.uuid4()), "checkInNo": str(uuid.uuid4()),
                   "publish": {"publishRequestNo": str(uuid.uuid4()), "name": "BeThere 单笔功能核对",
                               "priceCents": 18000, "totalQuantity": 10, "bucketCount": 3,
                               "saleWindow": window(12), "admissionWindow": window(24)}}
        FIXTURE.write_text(json.dumps(fixture))
    sql("INSERT INTO organizer VALUES(901,'BeThere smoke') ON DUPLICATE KEY UPDATE id=id")
    status, published, _ = api("POST", "/api/organizer/sessions", tokens[0], fixture["publish"])
    assert status in (200, 201), (status, published)
    session = int(published["sessionId"])
    assert fixture.get("sessionId", session) == session
    fixture["sessionId"] = session
    FIXTURE.write_text(json.dumps(fixture))
    status, replay, _ = api("POST", "/api/organizer/sessions", tokens[0], fixture["publish"])
    assert status == 200 and replay["sessionId"] == session
    remaining = sql(f"SELECT remaining_quantity FROM inventory_bucket WHERE session_id={session} ORDER BY bucket_no")
    print(json.dumps({"stage": "publish", "sessionId": session, "publishRequestNo": fixture["publish"]["publishRequestNo"],
                      "requestId": fixture["requestId"], "replay": status, "buckets": remaining.splitlines()}))

    sql("INSERT INTO audience_account VALUES(902,'BeThere smoke') ON DUPLICATE KEY UPDATE id=id")
    request = fixture["requestId"]
    for _ in range(120):
        status, accepted, purchase_receipt = api("POST", f"/api/sessions/{session}/purchase-requests", tokens[1],
                                                {"requestId": request})
        if status in (200, 202):
            break
        if status != 503:
            raise AssertionError((status, accepted))
        time.sleep(.25)
    assert status in (200, 202), (status, accepted)
    assert accepted.get("requestId") == request and (status != 202 or purchase_receipt), (status, accepted)
    for _ in range(120):
        result_code, result, _ = api("GET", f"/api/purchase-requests/{request}", tokens[1], receipt=purchase_receipt)
        if result_code == 200 and result.get("order"):
            break
        time.sleep(.25)
    order = result["order"]
    assert order["priceCents"] == 18000 and order["purchaseRequestId"] == request
    assert sql(f"SELECT COUNT(*) FROM ticket_order WHERE purchase_request_id=UUID_TO_BIN('{request}') "
               f"AND id={int(order['id'])} AND session_id={session} AND account_id=902 "
               "AND lock_decided_at IS NOT NULL AND status NOT IN ('LOCK_FAILED','REQUEST_CLOSED')") == "1"
    assert fixture.get("orderId", order["id"]) == order["id"]
    fixture["orderId"] = order["id"]
    FIXTURE.write_text(json.dumps(fixture))
    print(json.dumps({"stage": "lock", "submissionStatus": status, "receiptReceived": bool(purchase_receipt),
                      "requestId": request, "order": order}))

    if order["status"] == "AWAITING_PAYMENT":
        assert sql(f"SELECT COUNT(*) FROM ticket_payment WHERE order_id={order['id']}") == "0"
    pay_status, payment, _ = api("POST", f"/api/orders/{order['id']}/payments", tokens[1],
                                 {"attemptId": fixture["attemptId"]})
    assert pay_status == 200 and payment.get("attemptStatus") == "PAID", (pay_status, payment)
    assert (payment["orderId"], payment["attemptId"]) == (order["id"], fixture["attemptId"]), payment
    for _ in range(160):
        _, progress, _ = api("GET", f"/api/purchase-requests/{request}", tokens[1], receipt=purchase_receipt)
        if progress["progress"] in ("PAID_PENDING_ISSUE","ISSUED","CHECKED_IN"):
            break
        time.sleep(.25)
    assert progress["progress"] in ("PAID_PENDING_ISSUE","ISSUED","CHECKED_IN"), progress
    receipt = sql(f"SELECT transaction_id,received_cents FROM ticket_payment WHERE order_id={order['id']}")
    assert receipt.split()[-1] == "18000", receipt
    source = sql(f"SELECT confirmation_source FROM ticket_payment WHERE order_id={order['id']}")
    assert source in ("DIRECT", "NOTICE"), source
    # 即使同步回执先确认，也要独立看到渠道收到 204。已入库通知须完成消费。
    for _ in range(80):
        snapshot = bt_mock.ledger(bt_mock.request("snapshot"))
        channel_payments = {p["payment_id"]: p for p in snapshot["channel"]}
        ids = [r for r in snapshot["callbacks"] if r["payment_id"] == payment["paymentId"]]
        acknowledged = any(r["acknowledged"] and r["acknowledged_at"] for r in ids)
        notice = sql(f"SELECT status FROM ticket_payment_notice WHERE payment_id='{payment['paymentId']}'")
        published = sql(f"""SELECT COUNT(*) FROM ticket_payment_outbox
            WHERE payment_id='{payment['paymentId']}' AND event_type='PAYMENT_CONFIRMED'
            AND published_at IS NOT NULL AND next_publish_at IS NULL""")
        if acknowledged and published == "1" and (notice == "DONE" or (not notice and source in ("DIRECT", "RECONCILE"))):
            break
        time.sleep(.25)
    else:
        raise AssertionError((source, acknowledged, notice, published))
    independent = channel_payments[payment["paymentId"]]
    assert independent["order_id"] == int(order["id"]), independent
    channel = f"{independent['transaction_id']}\t{independent['received_cents']}"
    assert channel == receipt and payment["transactionId"] == independent["transaction_id"], (payment, channel, receipt)
    fixture["paymentId"] = payment["paymentId"]
    FIXTURE.write_text(json.dumps(fixture))
    print(json.dumps({"stage":"payment", "orderId":order["id"], "payment":payment, "receipt":receipt,
                      "progress":progress["progress"], "notification":notice or "FAST_ACK", "channelAcknowledged":acknowledged, "confirmedBy":source, "channelReceipt":channel,
                      "clientTimeoutMs":PAYMENT_HTTP_TIMEOUT_MS}))

    env = dict(os.environ, BETHERE_AUDIENCE_TOKEN=tokens[1], BETHERE_ORGANIZER_TOKEN=tokens[0])
    client, ledger = RESULT / "client", RESULT / "ledger"
    subprocess.run(["python3", "-B", "scripts/eval/bethere_driver.py", "smoke", "--base-url", BASE,
                    "--fixture", str(FIXTURE), "--output", str(client)], cwd=ROOT, env=env, check=True)
    subprocess.run(["python3", "-B", "scripts/eval/bethere_ledger.py", "snapshot", "--compose-env", str(STATE / ".env"),
                    "--project", PROJECT, "--platform-pid", str(platform_pid), "--platform-log", str(RESULT / "platform.log"),
                    "--fault-since", now.isoformat(), "--payment-outbox", "--output", str(ledger)], cwd=ROOT, check=True)
    verify = ["python3", "-B", "scripts/eval/bethere_ledger.py", "verify", str(ledger), "--client", str(client)]
    with (ledger / "verification.json").open("x") as report:
        subprocess.run(verify, cwd=ROOT, stdout=report, check=True)
    verified = json.loads((ledger / "verification.json").read_text())
    stage = verified["stages"]["requests"][0]
    print(json.dumps({"stage": "checkin", "requestId": request, "orderId": order["id"],
                      "ticketId": stage["ticketId"], "checkInNo": stage["checkInNo"],
                      "checkedInAt": stage["checkedInAt"], "outcome": stage["outcome"],
                      "issues": verified["issues"]}))


def main():
    if not os.environ.get("BETHERE_MOCK_OBSERVATION_TOKEN"):
        raise RuntimeError("从本部署的私有 Mock 配置加载 BETHERE_MOCK_OBSERVATION_TOKEN")
    os.environ.setdefault("BETHERE_MOCK_OBSERVATION_URL", "http://127.0.0.1:18090")
    status = bt_mock.request("status")
    os.environ.update(BT_MOCK_BOOT_ID=status["bootId"], BT_MOCK_RUN_ID=status["runId"])
    check_synchronous_broker(COMPOSE, RESULT, port=11911)
    tokens = [secrets.token_hex(24), secrets.token_hex(24)]
    credentials = [{"token": tokens[0], "role": "organizer", "organizer-id": 901},
                   {"token": tokens[1], "role": "user", "user-id": 902}]
    auth_settings = {"bethere": {"dev-auth": {"credentials": credentials}}}
    environment = dict(os.environ, SPRING_APPLICATION_JSON=json.dumps(auth_settings))
    with (RESULT / "platform.log").open("w") as log:
        process = subprocess.Popen([str(ROOT / "scripts/remote-test/run-bethere.sh")],
                                   stdout=log, stderr=log, env=environment)
        try:
            wait_platform(process)
            exercise(tokens, process.pid)
        finally:
            process.terminate()
            process.wait(timeout=30)


if __name__ == "__main__":
    main()
