"""Independent MySQL statement digest counters for the isolated entry workload."""

import json
import re
import time

from bt_drive_http import until
from bt_plan import write_json


async def observe(stores, path, start, end):
    async def snapshot():
        began = time.time_ns()
        rows = await stores.exec(
            "mysql",
            ["sh", "-ec", 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -BNr'],
            """SELECT JSON_OBJECT('digest',DIGEST,'sql',DIGEST_TEXT,'count',COUNT_STAR)
               FROM performance_schema.events_statements_summary_by_digest
               WHERE SCHEMA_NAME='bethere' AND DIGEST_TEXT LIKE 'SELECT%'
               AND (DIGEST_TEXT LIKE '%ticket_order%' OR DIGEST_TEXT LIKE '%ticket_session%');""",
        )
        return {"beginNs": began, "endNs": time.time_ns(), "digests": [json.loads(line) for line in rows.splitlines()]}

    await until(start)
    before = await snapshot()
    await until(end)
    after = await snapshot()
    previous = {r["digest"]: r["count"] for r in before["digests"]}
    summary = []
    for row in after["digests"]:
        text = re.sub(r"\s*,\s*", ", ", row["sql"].replace("`", "").lower())
        if "purchase_request_id as request_id" in text and "from ticket_order where purchase_request_id" in text:
            name = "request"
        elif "from ticket_session where id =" in text and text.startswith("select reservation_version, entry_state") and not text.endswith("for share"):
            name = "session"
        elif "from ticket_order where session_id =" in text and "and account_id =" in text:
            name = "account-contains-lock-consumer"
        else:
            continue
        summary.append(dict(row, reason=name, delta=row["count"] - previous.get(row["digest"], 0)))
    write_json(path, dict(before=before, after=after, summary=summary))
