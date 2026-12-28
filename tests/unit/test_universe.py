from datetime import UTC, datetime

from pit_research.db.temporal import is_valid_at
from pit_research.universe.seeder import (
    build_sandbox_universe_spec,
    resolve_spec_symbol_as_of,
    verify_spec_temporal_integrity,
)


def test_sandbox_universe_temporal_integrity_and_determinism() -> None:
    spec1 = build_sandbox_universe_spec()
    spec2 = build_sandbox_universe_spec()
    verify_spec_temporal_integrity(spec1)
    assert [e.entity_id for e in spec1.entities] == [e.entity_id for e in spec2.entities]
    assert len(spec1.entities) == 12


def test_point_in_time_name_ticker_and_survivorship_reconstruction() -> None:
    spec = build_sandbox_universe_spec()
    as_of_2020 = datetime(2020, 6, 1, 12, 0, tzinfo=UTC)
    as_of_2024 = datetime(2024, 6, 1, 12, 0, tzinfo=UTC)

    fb_2020 = resolve_spec_symbol_as_of(spec, "XNAS", "TICKER", "FB", as_of_2020)
    assert fb_2020 is not None
    assert resolve_spec_symbol_as_of(spec, "XNAS", "TICKER", "META", as_of_2020) is None

    meta_2024 = resolve_spec_symbol_as_of(spec, "XNAS", "TICKER", "META", as_of_2024)
    assert meta_2024 == fb_2020
    assert resolve_spec_symbol_as_of(spec, "XNAS", "TICKER", "FB", as_of_2024) is None

    meta_records_2020 = [
        m for m in spec.metadata_history if m.entity_id == fb_2020 and is_valid_at(m.valid_from, m.valid_to, as_of_2020)
    ]
    assert len(meta_records_2020) == 1
    assert meta_records_2020[0].legal_name == "Facebook, Inc."

    active_us_2020 = {
        m.entity_id
        for m in spec.memberships
        if m.market == "US" and m.membership_status == "INCLUDED" and is_valid_at(m.valid_from, m.valid_to, as_of_2020)
    }
    active_us_2024 = {
        m.entity_id
        for m in spec.memberships
        if m.market == "US" and m.membership_status == "INCLUDED" and is_valid_at(m.valid_from, m.valid_to, as_of_2024)
    }
    assert len(active_us_2020) == 5
    assert len(active_us_2024) == 3

    active_in_2020 = {
        m.entity_id
        for m in spec.memberships
        if m.market == "IN" and m.membership_status == "INCLUDED" and is_valid_at(m.valid_from, m.valid_to, as_of_2020)
    }
    active_in_2024 = {
        m.entity_id
        for m in spec.memberships
        if m.market == "IN" and m.membership_status == "INCLUDED" and is_valid_at(m.valid_from, m.valid_to, as_of_2024)
    }
    assert len(active_in_2020) == 5
    assert len(active_in_2024) == 3
