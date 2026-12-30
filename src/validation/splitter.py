from bisect import bisect_right
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from functools import lru_cache

import exchange_calendars as xcals
from pydantic import BaseModel, ConfigDict

from pit_research.db.temporal import ensure_utc
from validation.features import Step3EventSample


class SplitConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    n_splits: int = 5
    min_train_events: int = 300
    embargo_sessions: int = 5
    purge_use_label_window: bool = True


class FoldSplit(BaseModel):
    model_config = ConfigDict(frozen=True)

    fold_index: int
    train_start_utc: datetime
    train_end_utc: datetime
    purge_cutoff_utc: datetime
    embargo_end_utc: datetime
    test_start_utc: datetime
    test_end_utc: datetime
    n_train_raw: int
    n_purged: int
    n_embargoed: int
    n_train_effective: int
    n_test: int
    train_samples: tuple[Step3EventSample, ...]
    test_samples: tuple[Step3EventSample, ...]


@lru_cache(maxsize=4)
def _canonical_xnys_sessions() -> tuple[date, ...]:
    cal = xcals.get_calendar("XNYS")
    return tuple(ts.date() for ts in cal.sessions)


def _step_business_days(anchor: date, delta_sessions: int) -> date:
    if delta_sessions == 0:
        return anchor
    step = 1 if delta_sessions > 0 else -1
    rem = abs(delta_sessions)
    cur = anchor
    while rem > 0:
        cur += timedelta(days=step)
        if cur.weekday() < 5:
            rem -= 1
    return cur


def shift_trading_sessions_utc(ref_utc: datetime, delta_sessions: int) -> datetime:
    ref = ensure_utc(ref_utc)
    if delta_sessions == 0:
        return ref
    ref_date = ref.date()
    sessions = _canonical_xnys_sessions()
    if sessions[0] <= ref_date <= sessions[-1]:
        idx = bisect_right(sessions, ref_date) - 1
        on_day = idx >= 0 and sessions[idx] == ref_date
        if delta_sessions < 0:
            target_idx = idx + delta_sessions if on_day else idx + delta_sessions + 1
        else:
            target_idx = idx + delta_sessions
        if 0 <= target_idx < len(sessions):
            td = sessions[target_idx]
            return datetime(
                td.year,
                td.month,
                td.day,
                ref.hour,
                ref.minute,
                ref.second,
                ref.microsecond,
                tzinfo=UTC,
            )
    td = _step_business_days(ref_date, delta_sessions)
    return datetime(td.year, td.month, td.day, ref.hour, ref.minute, ref.second, ref.microsecond, tzinfo=UTC)


class ExpandingPurgedSplitter:
    def split(
        self,
        samples: Sequence[Step3EventSample],
        config: SplitConfig | None = None,
    ) -> list[FoldSplit]:
        cfg = config or SplitConfig()
        labeled = sorted(
            [s for s in samples if s.y_true is not None and s.result_status == "COMPLETE"],
            key=lambda s: (ensure_utc(s.prediction_as_of_utc), s.event_id),
        )
        if not labeled:
            raise ValueError("No labeled COMPLETE events available for purged walk-forward splitting.")

        grouped_by_ts: list[tuple[datetime, list[Step3EventSample]]] = []
        for s in labeled:
            ts = ensure_utc(s.prediction_as_of_utc)
            if grouped_by_ts and grouped_by_ts[-1][0] == ts:
                grouped_by_ts[-1][1].append(s)
            else:
                grouped_by_ts.append((ts, [s]))

        first_feasible_idx: int | None = None
        for g_idx, (test_ts, _) in enumerate(grouped_by_ts):
            embargo_cutoff = shift_trading_sessions_utc(test_ts, -cfg.embargo_sessions)
            eligible = [
                r
                for _, grp in grouped_by_ts[:g_idx]
                for r in grp
                if ensure_utc(r.label_window_end_utc) < test_ts
                and ensure_utc(r.label_available_at_utc) < test_ts
                and ensure_utc(r.label_available_at_utc) <= embargo_cutoff
            ]
            if len(eligible) >= cfg.min_train_events and len({r.prediction_as_of_utc for r in eligible}) >= 2:
                first_feasible_idx = g_idx
                break

        if first_feasible_idx is None:
            raise ValueError(
                f"Insufficient matured training events >= {cfg.min_train_events} after "
                f"label purge + embargo ({cfg.embargo_sessions} sessions)."
            )

        remaining = grouped_by_ts[first_feasible_idx:]
        if len(remaining) < 2 * cfg.n_splits:
            raise ValueError(
                f"Insufficient distinct test timestamps ({len(remaining)}) for n_splits={cfg.n_splits}."
            )

        total_test = sum(len(grp) for _, grp in remaining)
        target_per_fold = total_test / float(cfg.n_splits)

        splits: list[FoldSplit] = []
        cursor = 0
        for fold_idx in range(cfg.n_splits):
            if fold_idx == cfg.n_splits - 1:
                end_g = len(remaining)
            else:
                folds_left = cfg.n_splits - 1 - fold_idx
                max_end_g = len(remaining) - 2 * folds_left
                end_g = cursor
                acc = 0
                while end_g < max_end_g and (end_g - cursor < 2 or acc < target_per_fold):
                    acc += len(remaining[end_g][1])
                    end_g += 1

            test_slice = remaining[cursor:end_g]
            if len(test_slice) < 2:
                raise ValueError(f"Fold {fold_idx} has fewer than 2 distinct test timestamps.")

            test_samples = [r for _, grp in test_slice for r in grp]
            test_start_utc = ensure_utc(test_slice[0][0])
            test_end_utc = ensure_utc(test_slice[-1][0])
            embargo_cutoff_utc = shift_trading_sessions_utc(test_start_utc, -cfg.embargo_sessions)
            embargo_end_utc = shift_trading_sessions_utc(test_end_utc, cfg.embargo_sessions)

            abs_idx = first_feasible_idx + cursor
            train_raw = [r for _, grp in grouped_by_ts[:abs_idx] for r in grp]

            non_overlapping: list[Step3EventSample] = []
            n_purged = 0
            for r in train_raw:
                lw_end = ensure_utc(r.label_window_end_utc)
                lbl_avail = ensure_utc(r.label_available_at_utc)
                if lw_end < test_start_utc and lbl_avail < test_start_utc:
                    non_overlapping.append(r)
                else:
                    n_purged += 1

            train_effective: list[Step3EventSample] = []
            n_embargoed = 0
            for r in non_overlapping:
                lbl_avail = ensure_utc(r.label_available_at_utc)
                if cfg.embargo_sessions <= 0 or lbl_avail <= embargo_cutoff_utc:
                    train_effective.append(r)
                else:
                    n_embargoed += 1

            if len(train_effective) < cfg.min_train_events:
                raise ValueError(
                    f"Fold {fold_idx} effective train size {len(train_effective)} < "
                    f"min_train_events={cfg.min_train_events}."
                )

            train_start_utc = min(ensure_utc(r.prediction_as_of_utc) for r in train_effective)
            train_end_utc = max(ensure_utc(r.prediction_as_of_utc) for r in train_effective)

            splits.append(
                FoldSplit(
                    fold_index=fold_idx,
                    train_start_utc=train_start_utc,
                    train_end_utc=train_end_utc,
                    purge_cutoff_utc=embargo_cutoff_utc,
                    embargo_end_utc=embargo_end_utc,
                    test_start_utc=test_start_utc,
                    test_end_utc=test_end_utc,
                    n_train_raw=len(train_raw),
                    n_purged=n_purged,
                    n_embargoed=n_embargoed,
                    n_train_effective=len(train_effective),
                    n_test=len(test_samples),
                    train_samples=tuple(train_effective),
                    test_samples=tuple(test_samples),
                )
            )
            cursor = end_g

        return splits
