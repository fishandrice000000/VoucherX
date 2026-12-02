"""009-3 唯一 202、计量边界和三种竞争预测的回归。"""

import unittest

from admissions import NS, comparison, count_bounds, epoch_ns, prediction, timelines


def at(seconds):
    return f'1970-01-01T00:00:{seconds:02d}.000000+00:00'


def claim(request, start, status, reply, code=None):
    return {'kind':'claim', 'sent':True, 'request_id':request, 'start_s':start,
            'status':status, 'reply_at':at(reply), 'body':{'code': code}}


class AdmissionTests(unittest.TestCase):
    def test_earliest_202_in_actual_response_order_and_busy_only(self):
        rows = [claim('a',8,202,16),claim('b',9,503,11,'BUSY'),claim('a',7,202,10),
                claim('c',6,503,8,'BUSY'),claim('b',12,202,13),
                {**claim('d',1,202,2), 'sent':False}, {**claim('e',1,202,2), 'kind':'redeem'}]
        seq, info = timelines(rows, {'a':{},'b':{},'redemption_fixture':{}}, epoch_ns(at(11)),11)
        self.assertEqual(seq['first_202'],[-NS,2*NS])
        self.assertEqual((info['warmup_sent'],info['warmup_http_503_busy_by_request_start']),(4,2))
        self.assertEqual(info['unique_202_received_before_steady'],1)
        self.assertTrue(info['database']['matched'])
        _, gap = timelines(rows, {'a':{},'c':{}},epoch_ns(at(11)),11)
        self.assertFalse(gap['database']['matched'])
        self.assertEqual(gap['database']['busy_only_ids_in_database'],1)
        self.assertEqual(gap['database']['unique_202_missing_database'],1)

    def test_event_brackets_and_uncovered_low_rate_arm(self):
        self.assertEqual(count_bounds([3,5,5,9],[5,5]),[1,3])
        self.assertEqual(prediction([1,2,3,6],[1,3]),[1,6])
        self.assertIsNone(prediction([1,2,3,6],[3,4]))

    def test_202_is_unique_only_when_alternatives_are_separated(self):
        # Half 有三笔起发、两笔收到 202；quarter 在 10/20/30 秒附近分别满足三种模型。
        clocks = {'half':{'sent':[1,2,3,15], 'first_202':[1,3,15]},
                  'quarter':{'sent':[1,2,30,31], 'first_202':[1,20,21]}}
        clocks = {arm:{k:[n*NS for n in v] for k,v in seq.items()} for arm,seq in clocks.items()}
        result = comparison([10*NS]*2,[20*NS]*2,clocks)
        self.assertEqual(result['unique_supported_prediction'],'first_202')
        self.assertEqual(result['predictions']['elapsed']['relative_error_pct_of_predicted_elapsed'],[100,100])
        self.assertTrue(result['pairwise']['sent_vs_first_202']['distinguishable'])
        self.assertIsNone(comparison([10*NS]*2,[20*NS]*2,clocks,valid_db=False)['unique_supported_prediction'])
        clocks['quarter']['sent'] = [NS,2*NS,20*NS,21*NS]
        result = comparison([10*NS]*2,[20*NS]*2,clocks)
        self.assertFalse(result['pairwise']['sent_vs_first_202']['distinguishable'])
        self.assertIsNone(result['unique_supported_prediction'])

    def test_partial_overlap_is_neither_support_nor_exclusion(self):
        clocks = {arm:{model:[NS,9*NS,16*NS] for model in ('sent','first_202')} for arm in ('half','quarter')}
        result = comparison([7*NS,7*NS],[9*NS,12*NS],clocks)
        self.assertEqual(result['predictions']['elapsed']['classification'],'overlaps_tolerance_edge')


if __name__ == '__main__':
    unittest.main()
