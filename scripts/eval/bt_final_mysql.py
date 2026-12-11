"""Read the independent MySQL statement history for the ordinary entry pool."""

import json
import re
import time

from bt_drive_http import until
from bt_plan import write_json


SQL_MARKER = "SELECT 'bt-final-{}' AS final_boundary"
ROOT_SQL = ["sh", "-ec", 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -BNr']
HISTORY = """
WITH boundaries AS (
    SELECT MAX(CASE WHEN SQL_TEXT='SELECT ''bt-final-entry-start'' AS final_boundary' THEN TIMER_START END) AS started,
           MAX(CASE WHEN SQL_TEXT='SELECT ''bt-final-entry-end'' AS final_boundary' THEN TIMER_START END) AS ended
    FROM performance_schema.events_statements_history_long
)
SELECT JSON_OBJECT('started',started,'ended',ended) FROM boundaries;
WITH boundaries AS (
    SELECT MAX(CASE WHEN SQL_TEXT='SELECT ''bt-final-entry-start'' AS final_boundary' THEN TIMER_START END) AS started,
           MAX(CASE WHEN SQL_TEXT='SELECT ''bt-final-entry-end'' AS final_boundary' THEN TIMER_START END) AS ended
    FROM performance_schema.events_statements_history_long
)
SELECT JSON_OBJECT('digest',h.DIGEST,'sql',h.DIGEST_TEXT,'count',COUNT(*),
                   'pool',a.ATTR_VALUE,'tagged',MAX(h.SQL_TEXT LIKE '%/* bt-final-entry */%'),
                   'firstTimer',MIN(h.TIMER_START),'lastTimer',MAX(h.TIMER_START))
FROM boundaries b
JOIN performance_schema.events_statements_history_long h ON h.TIMER_START >= b.started AND h.TIMER_START < b.ended
LEFT JOIN performance_schema.threads t ON h.THREAD_ID=t.THREAD_ID
LEFT JOIN performance_schema.session_connect_attrs a ON t.PROCESSLIST_ID=a.PROCESSLIST_ID AND a.ATTR_NAME='bt_pool'
WHERE h.CURRENT_SCHEMA='bethere' AND h.DIGEST_TEXT LIKE 'SELECT%'
  AND (h.DIGEST_TEXT LIKE '%ticket_order%' OR h.DIGEST_TEXT LIKE '%ticket_session%')
GROUP BY h.DIGEST,h.DIGEST_TEXT,a.ATTR_VALUE,(h.SQL_TEXT LIKE '%/* bt-final-entry */%');
"""


def statement_kind(statement):
    text = re.sub(r"\s*,\s*", ", ", statement.replace("`", "").lower())
    if "purchase_request_id as request_id" in text and "from ticket_order where purchase_request_id" in text:
        return "request"
    if "from ticket_session where id =" in text and text.startswith("select reservation_version, entry_state") and not text.endswith("for share"):
        return "session"
    if "from ticket_order where session_id =" in text and "and account_id =" in text:
        return "account"
    return None


async def observe(stores, path, start, end):
    async def marker(name):
        began = time.time_ns()
        response = await stores.exec("mysql", ROOT_SQL, SQL_MARKER.format(name) + ";")
        return {"beginNs": began, "endNs": time.time_ns(), "response": response}

    await until(start)
    before = await marker("entry-start")
    await until(end)
    after = await marker("entry-end")
    rows = (await stores.exec("mysql", ROOT_SQL, HISTORY)).splitlines()
    timers, *digests = [json.loads(row) for row in rows]
    summary = []
    for row in digests:
        if reason := statement_kind(row["sql"]):
            summary.append(dict(row, reason=reason, delta=row["count"] if row["pool"] == "ordinary" and row["tagged"] else 0))
    write_json(path, dict(before=before, after=after, timers=timers, digests=digests, summary=summary))
