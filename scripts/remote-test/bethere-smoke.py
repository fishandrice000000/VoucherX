#!/usr/bin/env python3
"""在独立票务库发布一个真实场次，留下后续批次可以查回的原号。"""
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

ROOT = Path(__file__).resolve().parents[2]
STATE = Path(os.environ.get("BETHERE_STATE_DIR", Path.home() / "voucherx-runner/state/bethere"))
RESULT = Path(os.environ["VOUCHERX_RESULT_DIR"])
PORT = int(os.environ.get("BETHERE_PLATFORM_PORT", "18089"))
BASE = f"http://127.0.0.1:{PORT}"
COMPOSE = ["docker", "compose", "-p", "bethere", "--env-file", str(STATE / ".env")]
FIXTURE = STATE / "smoke-order.json"


def api(method, path, token=None, body=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    req = Request(BASE + path, headers=headers, method=method,
                  data=None if body is None else json.dumps(body).encode())
    try:
        with urlopen(req, timeout=4) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, json.load(error)


def sql(statement, database_service="mysql"):
    command = COMPOSE + ["exec", "-T", database_service, "sh", "-ec",
                         'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -N -B -u "$MYSQL_USER" "$MYSQL_DATABASE"']
    return subprocess.check_output(command, input=statement, text=True, cwd=ROOT).strip()


def wait_platform(process):
    for _ in range(160):
        if process.poll() is not None:
            raise RuntimeError(f"平台退出 {process.returncode}")
        try:
            if api("GET", "/actuator/health")[0] == 200:
                return
        except (OSError, URLError):
            pass
        time.sleep(0.25)
    raise TimeoutError("平台启动超时")


def exercise(tokens):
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
    status, published = api("POST", "/api/organizer/sessions", tokens[0], fixture["publish"])
    assert status in (200, 201), (status, published)
    session = int(published["sessionId"])
    assert fixture.get("sessionId", session) == session
    fixture["sessionId"] = session
    FIXTURE.write_text(json.dumps(fixture))
    status, replay = api("POST", "/api/organizer/sessions", tokens[0], fixture["publish"])
    assert status == 200 and replay["sessionId"] == session
    remaining = sql(f"SELECT remaining_quantity FROM inventory_bucket WHERE session_id={session} ORDER BY bucket_no")
    print(json.dumps({"stage": "publish", "sessionId": session, "publishRequestNo": fixture["publish"]["publishRequestNo"],
                      "requestId": fixture["requestId"], "replay": status, "buckets": remaining.splitlines()}))

    sql("INSERT INTO audience_account VALUES(902,'BeThere smoke') ON DUPLICATE KEY UPDATE id=id")
    request = fixture["requestId"]
    for _ in range(120):
        status, accepted = api("POST", f"/api/sessions/{session}/purchase-requests", tokens[1],
                               {"requestId": request})
        if status in (200, 202):
            break
        if status != 503:
            raise AssertionError((status, accepted))
        time.sleep(.25)
    assert status in (200, 202), (status, accepted)
    assert sql(f"SELECT COUNT(*) FROM purchase_request WHERE request_id=UUID_TO_BIN('{request}')") == "1"
    for _ in range(120):
        result_code, result = api("GET", f"/api/purchase-requests/{request}", tokens[1])
        if result_code == 200 and result.get("order"):
            break
        time.sleep(.25)
    order = result["order"]
    assert order["priceCents"] == 18000 and order["purchaseRequestId"] == request
    assert fixture.get("orderId", order["id"]) == order["id"]
    fixture["orderId"] = order["id"]
    FIXTURE.write_text(json.dumps(fixture))
    print(json.dumps({"stage": "lock", "submissionStatus": status, "requestId": request, "order": order}))

    if order["status"] == "AWAITING_PAYMENT":
        assert sql(f"SELECT COUNT(*) FROM ticket_payment WHERE order_id={order['id']}") == "0"
    pay_status, payment = api("POST", f"/api/orders/{order['id']}/payments", tokens[1],
                              {"attemptId": fixture["attemptId"]})
    assert pay_status == 200, (pay_status, payment)
    for _ in range(160):
        _, progress = api("GET", f"/api/purchase-requests/{request}", tokens[1])
        if progress["progress"] in ("PAID_PENDING_ISSUE","ISSUED","CHECKED_IN"):
            break
        time.sleep(.25)
    assert progress["progress"] in ("PAID_PENDING_ISSUE","ISSUED","CHECKED_IN"), progress
    receipt = sql(f"SELECT transaction_id,received_cents FROM ticket_payment WHERE order_id={order['id']}")
    assert receipt.split()[-1] == "18000", receipt
    notice = sql(f"SELECT status FROM ticket_payment_notice WHERE payment_id='{payment['paymentId']}'")
    assert notice == "DONE", notice
    source = sql(f"SELECT confirmation_source FROM ticket_payment WHERE order_id={order['id']}")
    assert source == "NOTICE", source
    channel = sql(f"SELECT transaction_id,received_cents FROM channel_payment WHERE order_id={order['id']}", "channel-mysql")
    assert channel == receipt, (channel, receipt)
    fixture["paymentId"] = payment["paymentId"]
    FIXTURE.write_text(json.dumps(fixture))
    print(json.dumps({"stage":"payment", "orderId":order["id"], "payment":payment, "receipt":receipt,
                      "progress":progress["progress"], "notification":notice, "confirmedBy":source, "channelReceipt":channel}))


def main():
    tokens = [secrets.token_hex(24), secrets.token_hex(24)]
    auth = []
    for i, (role, field, ident) in enumerate([("organizer", "organizer-id", 901), ("user", "user-id", 902)]):
        prefix = f"--bethere.dev-auth.credentials[{i}]."
        auth.extend([prefix + "token=" + tokens[i], prefix + "role=" + role, prefix + field + "=" + str(ident)])
    with (RESULT / "platform.log").open("w") as log:
        process = subprocess.Popen([str(ROOT / "scripts/remote-test/run-bethere.sh"), "--bethere.order.payment-window=2h", *auth], stdout=log, stderr=log)
        try:
            wait_platform(process)
            exercise(tokens)
        finally:
            process.terminate()
            process.wait(timeout=30)


if __name__ == "__main__":
    main()
