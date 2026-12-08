"""验证末张窗口与换号回执分别计数。"""
from collections import defaultdict
from decimal import Decimal
import unittest

from c3 import BUCKETS, sample_ids
from c3_review import inspect_target


class C3Tests(unittest.TestCase):
    def test_wrong_response_is_still_a_real_hit(self):
        rid, other = sample_ids()[0]
        row = dict(request_id=rid, other_id=other, user=200, activity=300, kind="claim")
        before = dict(stock=1, buckets=BUCKETS, r2_count=0, other_binding="-", user_coupons=0, claimed=0,
                      quota=1, owner="-", holders=0, due=0, status="-", r1_count=0, binding="-")
        window = before | dict(quota=0, owner=rid, holders=1, due=1, status="PENDING", r1_count=1,
                               binding="300:1:200", accepted="1.100", started_at="1970-01-01T00:00:01.200Z",
                               observed_at="1970-01-01T00:00:01.300Z")
        pending = dict(status=202, body={"requestId": rid, "activityId": 300, "status": "PENDING"},
                       sent_at="1970-01-01T00:00:01.100Z", reply_at="1970-01-01T00:00:01.190Z")
        late = dict(status=409, body={"code": "NO_QUOTA_AVAILABLE"}, sent_at="1970-01-01T00:00:01.400Z",
                    reply_at="1970-01-01T00:00:01.500Z")
        by_id = defaultdict(lambda: defaultdict(list))
        by_id[rid]["c1_gate_enter"].append({})
        by_id[rid]["c1_gate_release"].append({"reason": "client", "epoch_ms": "1600"})
        race = dict(before=before, first=pending, window=window, other=late)
        db = dict(claims={}, violations={})
        result = inspect_target(row, race, {}, db, by_id, {}, Decimal(1), Decimal(2))
        self.assertTrue(result["sent"])
        self.assertTrue(result["hit"])
        self.assertFalse(result["passed"])
        self.assertIn("wrong_conflict_or_pointer", result["errors"])

        race["other"]["reply_at"] = "1970-01-01T00:00:01.800Z"
        expired = inspect_target(row, race, {}, db, by_id, {}, Decimal(1), Decimal(2))
        self.assertTrue(expired["sent"])
        self.assertFalse(expired["hit"])


if __name__ == "__main__":
    unittest.main()
