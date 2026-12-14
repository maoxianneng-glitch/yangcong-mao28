import unittest

from core.confirm_gates import should_skip_w_volume_shrink


class TestFlushSkipVolumeShrink(unittest.TestCase):
    def _call(self, **kwargs):
        defaults = dict(
            enabled=True,
            reanchor_count=0,
            drop_24h=0.0,
            bounce_from_anchor=0.0,
            bounce_speed=0.0,
            deep_drop_min=0.25,
            flush_bounce_min=0.006,
            bounce_speed_min=0.0025,
        )
        defaults.update(kwargs)
        return should_skip_w_volume_shrink(**defaults)

    def test_disabled_never_skips(self):
        self.assertFalse(self._call(enabled=False, reanchor_count=3))

    def test_reanchor_skips(self):
        self.assertTrue(self._call(reanchor_count=1))

    def test_deep_violent_bounce_skips(self):
        self.assertTrue(
            self._call(
                drop_24h=0.39,
                bounce_from_anchor=0.012,
                bounce_speed=0.003,
            )
        )

    def test_shallow_bounce_does_not_skip(self):
        self.assertFalse(
            self._call(
                drop_24h=0.10,
                bounce_from_anchor=0.003,
                bounce_speed=0.001,
            )
        )


if __name__ == "__main__":
    unittest.main()
