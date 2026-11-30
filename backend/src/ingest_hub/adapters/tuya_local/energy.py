"""Energy in whole watt-hours from a plug's power samples, the way the cloud source stored it.

The cloud reported ``add_ele``: the energy used since the previous report, in whole Wh. The local
source has no such report, so it integrates the plug's power over each interval between samples
(trapezoidal) and keeps the fraction of a watt-hour that a whole number does not cover, adding it
to the next interval. Over a long run the stored total is therefore the integral to within one
watt-hour, and each point's ``add_ele`` stays an integer, which is the column's type.

An interval longer than ``max_gap_ms`` (the plug was unreachable) contributes nothing: the power
in between is unknown, and holding the last reading across it would invent energy.
"""

from __future__ import annotations

MS_PER_HOUR = 3_600_000


class Integrator:
    """Turns successive (time, power) samples into whole watt-hours per interval."""

    def __init__(self, max_gap_ms: int) -> None:
        self._max_gap_ms = max_gap_ms
        self._last: tuple[int, float] | None = None
        self._carry_wh = 0.0

    def step(self, time_ms: int, power_w: float) -> int:
        """The whole watt-hours used since the previous sample.

        Zero for the first sample and after a gap.

        A sample not later than the previous one is ignored, so a clock step backwards cannot
        make energy negative.
        """
        if self._last is None:
            self._last = (time_ms, power_w)
            return 0
        last_ms, last_w = self._last
        elapsed = time_ms - last_ms
        if elapsed <= 0:
            return 0
        self._last = (time_ms, power_w)
        if elapsed > self._max_gap_ms:
            self._carry_wh = 0.0
            return 0
        # A plug does not draw negative power; a negative reading is taken as zero.
        last_w, power_w = max(last_w, 0.0), max(power_w, 0.0)
        self._carry_wh += (last_w + power_w) / 2 * elapsed / MS_PER_HOUR
        whole = int(self._carry_wh)
        self._carry_wh -= whole
        return whole
