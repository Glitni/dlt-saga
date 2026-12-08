"""Unit tests for ``historize.deletion_keys`` config handling."""

import base64
import json

import pytest

from dlt_saga.historize.config import DeletionKeySource, HistorizeConfig
from dlt_saga.historize.state import HistorizeStateManager


def _config(**historize):
    historize.setdefault("delivery", "incremental")
    return HistorizeConfig.from_dict(historize, top_level_primary_key=["id"])


def _keys(**entry):
    return [{"pipeline": "api__orders_keys", **entry}]


@pytest.mark.unit
class TestDeletionKeysParsing:
    def test_unset_by_default(self):
        assert _config().deletion_key_specs == ()

    def test_entry_with_defaults(self):
        assert _config(deletion_keys=_keys()).deletion_key_specs == (
            DeletionKeySource(pipeline="api__orders_keys"),
        )

    def test_scope_and_guard(self):
        config = _config(
            deletion_keys=_keys(
                scope={"column": "modified_at"}, max_deleted_fraction=0.2
            )
        )
        assert config.deletion_key_specs == (
            DeletionKeySource(
                pipeline="api__orders_keys",
                scope_column="modified_at",
                max_deleted_fraction=0.2,
            ),
        )

    def test_entries_keep_config_order(self):
        config = _config(
            deletion_keys=[{"pipeline": "keys_recent"}, {"pipeline": "keys_all"}]
        )
        assert [s.pipeline for s in config.deletion_key_specs] == [
            "keys_recent",
            "keys_all",
        ]

    @pytest.mark.parametrize(
        "raw, message",
        [
            ({"pipeline": "keys"}, "must be a non-empty list"),
            ([], "must be a non-empty list"),
            (["keys"], "must be a mapping"),
            ([{}], "'pipeline' is required"),
            ([{"pipeline": " "}], "'pipeline' is required"),
            ([{"pipeline": "keys", "window": 3}], "unknown key"),
            ([{"pipeline": "keys"}, {"pipeline": "keys"}], "more than once"),
            ([{"pipeline": "keys", "scope": "modified_at"}], "'scope' must be"),
            (
                [{"pipeline": "keys", "scope": {"column": "a", "lookback_days": 3}}],
                "'scope' must be",
            ),
            (
                [{"pipeline": "keys", "scope": {"column": "a b"}}],
                "valid SQL identifier",
            ),
        ],
    )
    def test_malformed_rejected(self, raw, message):
        with pytest.raises(ValueError, match=message):
            _config(deletion_keys=raw)

    @pytest.mark.parametrize("fraction", [0, 1, 1.5, -0.1, True, "0.2"])
    def test_guard_must_be_a_fraction(self, fraction):
        with pytest.raises(ValueError, match="max_deleted_fraction must be"):
            _config(deletion_keys=_keys(max_deleted_fraction=fraction))


@pytest.mark.unit
class TestDeletionKeysCompatibility:
    def test_requires_incremental_delivery(self):
        with pytest.raises(ValueError, match="only applies to delivery: incremental"):
            _config(delivery="full", deletion_keys=_keys())

    def test_rejected_for_insert_only(self):
        with pytest.raises(ValueError, match="not supported with strategy"):
            _config(strategy="insert_only", deletion_keys=_keys())

    def test_requires_load_time_snapshot_column(self):
        with pytest.raises(ValueError, match="requires snapshot_column to be"):
            _config(snapshot_column="modified_at", deletion_keys=_keys())

    def test_custom_arrival_column_as_snapshot_column_accepted(self):
        config = _config(
            snapshot_column="loaded_at",
            arrival_column="loaded_at",
            deletion_keys=_keys(),
        )
        assert config.deletion_key_specs

    def test_track_deletions_stays_off(self):
        """deletion_keys is its own switch: nothing is read from snapshot absence."""
        assert _config(deletion_keys=_keys()).track_deletions is False

    def test_track_deletions_error_names_deletion_keys(self):
        with pytest.raises(ValueError, match="historize.deletion_keys"):
            _config(track_deletions=True)

    def test_scope_column_cannot_be_snapshot_column(self):
        with pytest.raises(ValueError, match="is snapshot_column"):
            _config(deletion_keys=_keys(scope={"column": "_dlt_ingested_at"}))

    def test_scope_column_cannot_be_excluded(self):
        with pytest.raises(ValueError, match="exclude_columns"):
            _config(
                exclude_columns=["modified_at"],
                deletion_keys=_keys(scope={"column": "modified_at"}),
            )

    def test_scd1_order_by_must_start_with_snapshot_column(self):
        with pytest.raises(ValueError, match="remove deletion_keys"):
            _config(strategy="scd1", order_by=["lsn"], deletion_keys=_keys())

    def test_scd1_renamed_deleted_column_accepted(self):
        config = _config(
            strategy="scd1", is_deleted_column="is_gone", deletion_keys=_keys()
        )
        assert config.is_deleted_column == "is_gone"


@pytest.mark.unit
class TestEmitsIsDeleted:
    def test_scd2_always(self):
        assert _config().emits_is_deleted

    def test_scd1_without_deletions(self):
        assert not _config(strategy="scd1").emits_is_deleted

    def test_scd1_with_track_deletions(self):
        config = _config(strategy="scd1", delivery="full", track_deletions=True)
        assert config.emits_is_deleted

    def test_scd1_with_deletion_keys(self):
        assert _config(strategy="scd1", deletion_keys=_keys()).emits_is_deleted

    def test_insert_only_never(self):
        assert not _config(strategy="insert_only").emits_is_deleted


@pytest.mark.unit
class TestDeletionKeysFingerprint:
    def _fp(self, **historize):
        return HistorizeStateManager.decode_fingerprint(
            HistorizeStateManager.compute_fingerprint(_config(**historize))
        )

    def _state(self, fingerprint: dict):
        return HistorizeStateManager.PipelineState(
            last_snapshot_value="2026-01-01 00:00:00",
            config_fingerprint=base64.b64encode(
                json.dumps(fingerprint).encode()
            ).decode(),
            has_successful_run=True,
        )

    def test_adding_to_scd2_needs_no_rebuild(self):
        manager = HistorizeStateManager.__new__(HistorizeStateManager)
        state = self._state(self._fp())
        assert not manager.config_changed(state, _config(deletion_keys=_keys()))

    def test_changing_the_entries_needs_no_rebuild(self):
        manager = HistorizeStateManager.__new__(HistorizeStateManager)
        state = self._state(self._fp(deletion_keys=_keys()))
        changed = _config(
            deletion_keys=[
                {"pipeline": "other_keys", "scope": {"column": "modified_at"}}
            ]
        )
        assert not manager.config_changed(state, changed)

    def test_adding_to_scd1_adds_a_column_and_blocks(self):
        manager = HistorizeStateManager.__new__(HistorizeStateManager)
        state = self._state(self._fp(strategy="scd1"))
        changes = manager.fingerprint_changes(
            state, _config(strategy="scd1", deletion_keys=_keys())
        )
        assert changes.blocking == ["is_deleted_output"]

    @pytest.mark.parametrize(
        "historize, expected",
        [
            ({}, True),
            ({"strategy": "scd1"}, False),
            ({"strategy": "scd1", "delivery": "full", "track_deletions": True}, True),
        ],
    )
    def test_older_fingerprint_derives_the_flag(self, historize, expected):
        legacy = self._fp(**historize)
        del legacy["is_deleted_output"]
        encoded = base64.b64encode(json.dumps(legacy).encode()).decode()
        decoded = HistorizeStateManager.decode_fingerprint(encoded)
        assert decoded["is_deleted_output"] is expected
