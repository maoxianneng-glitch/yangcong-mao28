"""Exact amplitude over an engine-owned ordered trade deque, without full scans."""
from collections import deque
import math


class TradeAmplitudeIndex:
    def __init__(self):
        self.buckets = deque()
        self.size = 0
        self.valid = True

    def clear(self):
        self.buckets.clear()
        self.size = 0
        self.valid = True

    def append(self, row):
        if not self.valid:
            return
        ts, price = float(row['timestamp']), float(row['price'])
        if not math.isfinite(ts) or not math.isfinite(price) or price <= 0:
            self.buckets.clear()
            self.valid = False
            return
        second = math.floor(ts)
        if self.buckets and ts < float(self.buckets[-1]['rows'][-1]['timestamp']):
            self.buckets.clear()
            self.valid = False
            return
        if not self.buckets or self.buckets[-1]['second'] != second:
            self.buckets.append(dict(second=second, rows=deque(), low=deque(), high=deque()))
        bucket = self.buckets[-1]
        bucket['rows'].append(row)
        for name, lower in [('low', True), ('high', False)]:
            queue = bucket[name]
            while queue and (float(queue[-1]['price']) > price if lower else float(queue[-1]['price']) < price):
                queue.pop()
            queue.append(row)
        self.size += 1

    def popleft(self, row):
        if not self.valid:
            return
        if not self.buckets or self.buckets[0]['rows'][0] is not row:
            self.buckets.clear()
            self.valid = False
            return
        bucket = self.buckets[0]
        bucket['rows'].popleft()
        for name in ('low', 'high'):
            if bucket[name] and bucket[name][0] is row:
                bucket[name].popleft()
        self.size -= 1
        if not bucket['rows']:
            self.buckets.popleft()

    def matches(self, rows):
        return (self.valid and self.size == len(rows) and
                (not rows or (self.buckets[0]['rows'][0] is rows[0]
                              and self.buckets[-1]['rows'][-1] is rows[-1])))

    def amplitude(self, now, window_s=60.0):
        # Do not expire by query time: callers may query event time after wall time.
        cutoff = float(now) - float(window_s)
        count, opening, low, high = 0, None, None, None
        for bucket in self.buckets:
            if bucket['second'] + 1 <= cutoff:
                continue
            if bucket['second'] >= cutoff:
                rows = bucket['rows']
                first = float(rows[0]['price'])
                lo, hi = float(bucket['low'][0]['price']), float(bucket['high'][0]['price'])
                n = len(rows)
            else:
                # Only the fractional boundary second needs individual filtering.
                prices = [float(row['price']) for row in bucket['rows']
                          if float(row['timestamp']) >= cutoff]
                if not prices:
                    continue
                first, lo, hi, n = prices[0], min(prices), max(prices), len(prices)
            if opening is None:
                opening = first
            low = lo if low is None else min(low, lo)
            high = hi if high is None else max(high, hi)
            count += n
        return (high-low)/opening if count >= 2 and opening > 0 else None
