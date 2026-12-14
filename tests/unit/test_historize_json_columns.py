"""Unit tests for ``historize.json_columns``.

Covers config parsing and validation, the config fingerprint, the derived
source relation, and the destination methods it is built from. End-to-end
behaviour on DuckDB lives in ``tests/integration/test_historize_json_columns.py``.
"""

from unittest.mock import MagicMock

import pytest

from dlt_saga.historize.config import HistorizeConfig, JsonColumn
from dlt_saga.historize.sql import HistorizeSqlBuilder, build_source_relation
from dlt_saga.historize.state import HistorizeStateManager


def _config(**overrides):
    return HistorizeConfig(**{"primary_key": ["id"], **overrides})


# ---------------------------------------------------------------------------
# Parsing and validation
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestParse:
    def test_unset_is_empty(self):
        assert _config().json_column_specs == ()

    def test_data_type_defaults_to_text(self):
        specs = _config(
            json_columns={"user_id": {"column": "payload", "path": "user_id"}}
        ).json_column_specs
        assert specs == (
            JsonColumn(name="user_id", column="payload", path=("user_id",)),
        )
        assert specs[0].data_type == "text"

    def test_dotted_and_list_paths_parse_alike(self):
        dotted = _config(
            json_columns={"tenant": {"column": "payload", "path": "meta.tenant"}}
        )
        listed = _config(
            json_columns={"tenant": {"column": "payload", "path": ["meta", "tenant"]}}
        )
        assert dotted.json_column_specs == listed.json_column_specs
        assert dotted.json_column_specs[0].path == ("meta", "tenant")

    def test_config_order_kept(self):
        specs = _config(
            json_columns={
                "b": {"column": "payload", "path": "b"},
                "a": {"column": "payload", "path": "a", "data_type": "bigint"},
            }
        ).json_column_specs
        assert [s.name for s in specs] == ["b", "a"]

    def test_from_dict(self):
        config = HistorizeConfig.from_dict(
            {
                "json_columns": {
                    "t": {"column": "p", "path": "t", "data_type": "timestamp"}
                }
            },
            top_level_primary_key=["id"],
        )
        assert config.json_column_specs[0].data_type == "timestamp"


@pytest.mark.unit
class TestValidation:
    @pytest.mark.parametrize(
        "json_columns, match",
        [
            (["payload"], "must be a mapping"),
            ({"x": "payload"}, "must be a mapping with 'column'"),
            ({"x": {}}, "'column' is required"),
            ({"x": {"column": "p"}}, "'path' is required"),
            ({"x": {"column": "p", "path": None}}, "'path' is required"),
            ({"x": {"column": "pay load", "path": "x"}}, "'column' is required"),
            ({"x": {"column": "p", "type": "text"}}, r"unknown key\(s\) \['type'\]"),
            (
                {"x": {"column": "p", "path": "x", "data_type": "decimal"}},
                "data_type must be one of",
            ),
            (
                {"x": {"column": "p", "path": "x", "data_type": "JSON"}},
                "data_type must be one of",
            ),
            ({"x": {"column": "p", "path": ""}}, "'path' is empty"),
            ({"x": {"column": "p", "path": []}}, "non-empty list"),
            ({"bad-name": {"column": "p"}}, "valid SQL identifier"),
            (
                {"x": {"column": "p", "path": "x"}, "X": {"column": "p", "path": "X"}},
                "case-insensitive",
            ),
            (
                {"_dlt_ingested_at": {"column": "p", "path": "_dlt_ingested_at"}},
                "reserved for historize",
            ),
            (
                {"_saga_snapshot": {"column": "p", "path": "_saga_snapshot"}},
                "reserved for historize",
            ),
            (
                {"_DLT_VALID_FROM": {"column": "p", "path": "_DLT_VALID_FROM"}},
                "reserved for historize",
            ),
        ],
    )
    def test_rejected(self, json_columns, match):
        with pytest.raises(ValueError, match=match):
            _config(json_columns=json_columns)

    def test_configured_scd2_column_names_reserved(self):
        with pytest.raises(ValueError, match="reserved for historize"):
            _config(
                valid_from_column="valid_from",
                json_columns={"valid_from": {"column": "p", "path": "valid_from"}},
            )

    def test_name_may_be_the_snapshot_column(self):
        """A derived column can serve as the snapshot column."""
        config = _config(
            snapshot_column="event_time",
            json_columns={
                "event_time": {
                    "column": "p",
                    "path": "event_time",
                    "data_type": "timestamp",
                }
            },
        )
        assert config.json_column_specs[0].name == "event_time"


_DOCUMENT = {"identity": {"column": "payload", "path": "identity", "data_type": "json"}}


@pytest.mark.unit
class TestDocumentColumns:
    """A ``data_type: json`` entry is a value column only."""

    def test_parsed(self):
        (spec,) = _config(json_columns=_DOCUMENT).json_column_specs
        assert spec.is_document
        assert spec.definition() == ["payload", ["identity"], "json"]

    @pytest.mark.parametrize(
        "setting",
        [
            {"snapshot_column": "identity"},
            {"arrival_column": "identity"},
            {"strategy": "scd1", "order_by": ["identity"]},
            {"partition_column": "identity"},
            {"cluster_columns": ["identity"]},
            {"filters": [{"column": "identity", "value": "x"}]},
            {"filters": [{"column": "IDENTITY", "op": "in", "value": ["x"]}]},
        ],
    )
    def test_cannot_be_compared_ordered_or_clustered(self, setting):
        with pytest.raises(ValueError, match="can't be compared, ordered or clustered"):
            _config(json_columns=_DOCUMENT, **setting)

    def test_cannot_be_a_key(self):
        config = _config(primary_key=["identity"], json_columns=_DOCUMENT)
        with pytest.raises(ValueError, match="can't be compared, so it can't identify"):
            config.validate()

    def test_cannot_be_an_inherited_key(self):
        config = HistorizeConfig.from_dict(
            {"json_columns": _DOCUMENT}, top_level_primary_key=["identity"]
        )
        with pytest.raises(ValueError, match="can't identify a key"):
            config.validate()

    @pytest.mark.parametrize(
        "setting",
        [
            {"filters": [{"column": "identity", "op": "is_null"}]},
            {"filters": [{"column": "identity", "op": "is_not_null"}]},
            {"filters": [{"column": "identity", "path": "source", "value": "x"}]},
            {"ignore_columns": ["identity"]},
            {"track_columns": ["identity"]},
            {"exclude_columns": ["payload"]},
        ],
    )
    def test_value_column_uses_allowed(self, setting):
        config = _config(json_columns=_DOCUMENT, **setting)
        config.validate()

    def test_filter_check_reads_the_filter_grammar(self):
        """A malformed filter is the filter parser's error, not a misread."""
        with pytest.raises(ValueError, match="filters"):
            _config(
                json_columns=_DOCUMENT, filters=[{"column": "identity", "path": ""}]
            )


_ARRAY = {"tags": {"column": "payload", "path": "tags", "array": True}}


@pytest.mark.unit
class TestArrayColumns:
    """An ``array: true`` entry is a value column only."""

    def test_parsed(self):
        (spec,) = _config(json_columns=_ARRAY).json_column_specs
        assert spec.array and spec.is_value_only and not spec.is_document
        assert spec.definition() == ["payload", ["tags"], "array<text>"]

    def test_unset_keeps_the_definition_of_a_single_value(self):
        columns = {"tags": {"column": "payload", "path": "tags", "array": False}}
        (spec,) = _config(json_columns=columns).json_column_specs
        assert spec.definition() == ["payload", ["tags"], "text"]

    def test_must_be_a_boolean(self):
        columns = {"tags": {"column": "payload", "path": "tags", "array": "yes"}}
        with pytest.raises(ValueError, match="'array' must be true or false"):
            _config(json_columns=columns)

    @pytest.mark.parametrize(
        "setting",
        [
            {"snapshot_column": "tags"},
            {"arrival_column": "tags"},
            {"strategy": "scd1", "order_by": ["tags"]},
            {"partition_column": "tags"},
            {"cluster_columns": ["tags"]},
            {"filters": [{"column": "tags", "value": "x"}]},
            {"filters": [{"column": "tags", "op": "is_not_null"}]},
            {"filters": [{"column": "tags", "path": "a", "value": "x"}]},
        ],
    )
    def test_cannot_be_compared_ordered_clustered_or_filtered(self, setting):
        with pytest.raises(ValueError, match="can't be compared, ordered or clustered"):
            _config(json_columns=_ARRAY, **setting)

    def test_cannot_be_a_key(self):
        config = _config(primary_key=["tags"], json_columns=_ARRAY)
        with pytest.raises(ValueError, match="can't identify a key"):
            config.validate()

    @pytest.mark.parametrize(
        "setting",
        [
            {"ignore_columns": ["tags"]},
            {"track_columns": ["tags"]},
            {"exclude_columns": ["payload"]},
        ],
    )
    def test_value_column_uses_allowed(self, setting):
        _config(json_columns=_ARRAY, **setting).validate()


# ---------------------------------------------------------------------------
# Fingerprint
# ---------------------------------------------------------------------------


def _decoded(config):
    return HistorizeStateManager.decode_fingerprint(
        HistorizeStateManager.compute_fingerprint(config)
    )


def _state_for(config):
    state = HistorizeStateManager.PipelineState(
        has_successful_run=True,
        config_fingerprint=HistorizeStateManager.compute_fingerprint(config),
    )
    return state


@pytest.mark.unit
class TestFingerprint:
    def test_spelled_out_default_is_not_a_change(self):
        short = _config(
            json_columns={"user_id": {"column": "payload", "path": "user_id"}}
        )
        explicit = _config(
            json_columns={
                "user_id": {"column": "payload", "path": "user_id", "data_type": "text"}
            }
        )
        assert _decoded(short) == _decoded(explicit)

    def test_entry_order_is_not_a_change(self):
        first = _config(
            json_columns={
                "a": {"column": "p", "path": "a"},
                "b": {"column": "p", "path": "b"},
            }
        )
        second = _config(
            json_columns={
                "b": {"column": "p", "path": "b"},
                "a": {"column": "p", "path": "a"},
            }
        )
        assert _decoded(first) == _decoded(second)

    @pytest.mark.parametrize(
        "changed",
        [
            {"uid": {"column": "payload", "path": "user_id"}},
            {
                "user_id": {"column": "payload", "path": "user_id"},
                "tenant": {"column": "payload", "path": "tenant"},
            },
            {},
        ],
    )
    def test_adding_or_removing_an_entry_is_schema_evolution(self, changed):
        """An entry on one side only is reconciled on the target, not rebuilt."""
        manager = HistorizeStateManager.__new__(HistorizeStateManager)
        before = _config(
            json_columns={"user_id": {"column": "payload", "path": "user_id"}}
        )
        assert not manager.config_changed(
            _state_for(before), _config(json_columns=changed)
        )

    @pytest.mark.parametrize(
        "redefined",
        [
            {"column": "payload", "path": "user.id"},
            {"column": "envelope", "path": "user_id"},
            {"column": "payload", "path": "user_id", "data_type": "bigint"},
            {"column": "payload", "path": "user_id", "data_type": "json"},
        ],
    )
    def test_redefining_an_entry_blocks(self, redefined):
        """An entry kept under its name with another definition needs a rebuild."""
        manager = HistorizeStateManager.__new__(HistorizeStateManager)
        before = _config(
            json_columns={"user_id": {"column": "payload", "path": "user_id"}}
        )
        changes = manager.fingerprint_changes(
            _state_for(before), _config(json_columns={"user_id": redefined})
        )
        assert changes.blocking == ["json_columns"]
        # Described per entry, naming only the redefined one.
        (line,) = changes.describe(changes.blocking)
        assert line.startswith(
            "  json_columns.user_id: ['payload', ['user_id'], 'text'] → "
        )
        assert redefined["column"] in line

    def test_adding_to_a_table_historized_before_the_key_existed(self):
        """A stored fingerprint without the key reads as 'no json_columns'.

        Such a table has no derived column that could be redefined, so adding
        entries to it is schema evolution like on any other table.
        """
        import base64
        import json

        legacy = _decoded(_config())
        del legacy["json_columns"]
        state = HistorizeStateManager.PipelineState(
            has_successful_run=True,
            config_fingerprint=base64.b64encode(json.dumps(legacy).encode()).decode(),
        )
        manager = HistorizeStateManager.__new__(HistorizeStateManager)
        assert not manager.config_changed(state, _config())
        assert not manager.config_changed(
            state,
            _config(json_columns={"tenant": {"column": "payload", "path": "tenant"}}),
        )


# ---------------------------------------------------------------------------
# Source relation and SQL
# ---------------------------------------------------------------------------


def _stub_destination():
    dest = MagicMock()
    dest.quote_identifier.side_effect = lambda s: f"`{s}`"
    dest.escape_string_literal.side_effect = lambda s: s
    dest.is_pseudo_column.return_value = False
    dest.json_extract_text.side_effect = lambda col, path, col_type: (
        f"TEXT({col}, {'.'.join(path)}, {col_type})"
    )
    dest.json_extract_document.side_effect = lambda col, path, col_type: (
        f"DOC({col}, {'.'.join(path)}, {col_type})"
    )
    dest.json_path_expression.side_effect = lambda col, path, extract: extract(
        col, path
    )
    dest.safe_cast.side_effect = lambda expr, t: f"SAFE({expr} AS {t})"
    dest.dlt_type_to_native.side_effect = lambda t: t.upper()
    dest.type_name.side_effect = lambda t: t.upper()
    dest.build_historize_create_table_sql.side_effect = lambda **kw: kw
    return dest


# The source's catalog types, as the runner reads them before binding.
_TYPES = {"payload": "STRING"}


def _builder(config, dest=None):
    dest = dest or _stub_destination()
    return HistorizeSqlBuilder(
        config=config,
        destination=dest,
        source_table_id="proj.ds.src",
        target_table_id="proj.ds.tgt",
        primary_key=["id"],
        source_relation=build_source_relation(
            dest, "proj.ds.src", config.json_column_specs, _TYPES
        ),
        source_column_types=_TYPES,
    )


_SPECS = {
    "event_time": {"column": "payload", "path": "eventTime", "data_type": "timestamp"},
    "user_id": {"column": "payload", "path": "user_id"},
}


@pytest.mark.unit
class TestSourceRelation:
    def test_without_json_columns_reads_the_table(self):
        assert build_source_relation(_stub_destination(), "proj.ds.src", ()) == (
            "proj.ds.src"
        )

    def test_relation_needs_the_source_column_types(self):
        specs = _config(json_columns=_SPECS).json_column_specs
        with pytest.raises(RuntimeError, match="no catalog type for column 'payload'"):
            build_source_relation(_stub_destination(), "proj.ds.src", specs)

    def test_document_entry_is_not_converted(self):
        specs = _config(json_columns={**_SPECS, **_DOCUMENT}).json_column_specs
        relation = build_source_relation(
            _stub_destination(), "proj.ds.src", specs, {"payload": "JSON"}
        )
        assert "DOC(`payload`, identity, JSON) AS `identity`" in relation
        assert "SAFE(DOC" not in relation
        # The column's own type reaches every entry.
        assert "SAFE(TEXT(`payload`, user_id, JSON) AS text) AS `user_id`" in relation

    def test_sql_builder_binds_the_relation_later(self):
        """The runner binds the relation once the catalog types are read."""
        dest = _stub_destination()
        builder = HistorizeSqlBuilder(
            config=_config(json_columns=_SPECS, detect_failed_casts=True),
            destination=dest,
            source_table_id="proj.ds.src",
            target_table_id="proj.ds.tgt",
            primary_key=["id"],
        )
        assert builder.source_relation == "proj.ds.src"
        builder.set_source_relation("(derived)", {"payload": "JSON"})
        assert builder.build_null_pk_probe_sql().startswith(
            "SELECT CASE WHEN `id` IS NULL THEN 1 ELSE 0 END AS _null_pk_0 FROM (derived)"
        )
        assert "TEXT(`payload`, eventTime, JSON)" in builder.failed_cast_checks()[0][1]

    def test_without_json_columns_sql_is_unchanged(self):
        dest = _stub_destination()
        plain = HistorizeSqlBuilder(
            config=_config(),
            destination=dest,
            source_table_id="proj.ds.src",
            target_table_id="proj.ds.tgt",
            primary_key=["id"],
        )
        relation = _builder(_config(json_columns={}), dest)
        assert relation.build_full_reprocess_sql(["v"]) == (
            plain.build_full_reprocess_sql(["v"])
        )

    def test_relation_adds_converted_columns(self):
        relation = build_source_relation(
            _stub_destination(),
            "proj.ds.src",
            _config(json_columns=_SPECS).json_column_specs,
            _TYPES,
        )
        assert relation == (
            "(\n  SELECT *,\n"
            "    SAFE(TEXT(`payload`, eventTime, STRING) AS timestamp) AS `event_time`,\n"
            "    SAFE(TEXT(`payload`, user_id, STRING) AS text) AS `user_id`\n"
            "  FROM proj.ds.src\n)"
        )

    def test_every_source_read_uses_the_relation(self):
        builder = _builder(_config(json_columns=_SPECS))
        statements = [
            builder.build_full_reprocess_sql(["payload", "event_time"]),
            builder.build_incremental_sql(
                ["payload", "event_time"], ["2026-01-01"], "2025-12-31"
            ),
            builder.build_null_pk_probe_sql(),
            *builder.build_rollback_sql("2026-01-01", "r1", "ds"),
        ]
        for sql in statements:
            assert "FROM proj.ds.src\n)" in sql or "proj.ds.src" not in sql
        # The bare table is never read directly.
        joined = "\n".join(statements)
        assert joined.count("FROM proj.ds.src") == joined.count("FROM proj.ds.src\n)")

    def test_create_table_hints_carry_derived_columns(self):
        hints = _builder(
            _config(json_columns={**_SPECS, **_DOCUMENT})
        ).build_create_target_table_sql(
            ["payload", "event_time", "user_id", "identity"]
        )["hints"]
        assert hints.derived_columns == [
            ("event_time", "TIMESTAMP"),
            ("user_id", "TEXT"),
            ("identity", "JSON"),
        ]

    def test_entries_sharing_an_element_select_it_once(self):
        pytest.importorskip("google.cloud.bigquery")
        from dlt_saga.destinations.bigquery.destination import BigQueryDestination

        dest = BigQueryDestination.__new__(BigQueryDestination)
        dest.config = MagicMock()
        article = {"path": "schema", "op": "matches", "value": "^vendor/article/"}
        page = {"path": "schema", "value": "vendor/page/1"}
        config = _config(
            json_columns={
                "article_id": {"column": "payload", "path": ["data", article, "id"]},
                "words": {
                    "column": "payload",
                    "path": ["data", article, "words"],
                    "data_type": "bigint",
                },
                "url": {"column": "payload", "path": ["data", page, "url"]},
                "user_id": {"column": "payload", "path": "user_id"},
            }
        )

        relation = build_source_relation(
            dest, "proj.ds.src", config.json_column_specs, _TYPES
        )

        assert relation.count("UNNEST(") == 2
        assert "SELECT * EXCEPT (`_saga_sel0`, `_saga_sel1`)," in relation
        assert "JSON_VALUE(`_saga_sel0`, '$.id')" in relation
        assert "JSON_VALUE(`_saga_sel0`, '$.words')" in relation
        assert "JSON_VALUE(`_saga_sel1`, '$.url')" in relation
        assert "JSON_VALUE(`payload`, '$.user_id')" in relation
        assert relation.endswith("FROM proj.ds.src\n  )\n)")

    def test_failed_casts_are_not_checked_unless_asked_for(self):
        builder = _builder(_config(json_columns=_SPECS))
        assert builder.failed_cast_checks() == []
        assert builder.build_failed_cast_probe_sql() is None

    def test_failed_cast_checks_skip_text_and_json(self):
        checks = _builder(
            _config(json_columns={**_SPECS, **_DOCUMENT}, detect_failed_casts=True)
        ).failed_cast_checks()
        assert checks == [
            (
                "event_time",
                "(TEXT(`payload`, eventTime, STRING) IS NOT NULL "
                "AND `event_time` IS NULL)",
            )
        ]

    def test_failed_cast_probe(self):
        builder = _builder(_config(json_columns=_SPECS, detect_failed_casts=True))
        sql = builder.build_failed_cast_probe_sql()
        assert "MAX(CASE WHEN (TEXT(`payload`, eventTime, STRING) IS NOT NULL" in sql
        assert "AS _cast_fail_0" in sql
        assert "FROM (\n  SELECT *," in sql

    def test_failed_cast_probe_bounded_by_snapshot_from(self):
        builder = _builder(_config(json_columns=_SPECS, detect_failed_casts=True))
        sql = builder.build_failed_cast_probe_sql(snapshot_from="2026-01-02 00:00:00")
        assert "WHERE `_dlt_ingested_at` >= TIMESTAMP '2026-01-02 00:00:00'" in sql

    def test_no_failed_cast_probe_for_text_only(self):
        builder = _builder(
            _config(json_columns={"user_id": {"column": "payload", "path": "user_id"}})
        )
        assert builder.build_failed_cast_probe_sql() is None


# ---------------------------------------------------------------------------
# Destination dialects
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestDialects:
    def test_base_defaults_are_sql_2016(self):
        """A destination without overrides still reads a path, as for filters."""
        from dlt_saga.destinations.base import Destination

        bare = type(
            "Bare",
            (Destination,),
            {name: lambda *a, **k: None for name in Destination.__abstractmethods__},
        )
        dest = bare.__new__(bare)
        assert dest.json_extract_text('"p"', ("a", "b"), "JSON") == (
            "COALESCE(JSON_VALUE(\"p\", '$.a.b'), JSON_QUERY(\"p\", '$.a.b'))"
        )
        assert dest.json_extract_document('"p"', ("a",), "JSON") == (
            "JSON_QUERY(\"p\", '$.a')"
        )

    def test_bigquery(self):
        pytest.importorskip("google.cloud.bigquery")
        from dlt_saga.destinations.bigquery.destination import BigQueryDestination

        dest = BigQueryDestination.__new__(BigQueryDestination)
        dest.config = MagicMock()
        assert dest.json_extract_scalar("`p`", ("a", "b")) == "JSON_VALUE(`p`, '$.a.b')"
        # The JSONPath's \" survives GoogleSQL's own backslash escaping of the
        # literal (a " needs none inside a single-quoted literal).
        assert dest.json_extract_scalar("`p`", ("content-type", 'q"k')) == (
            'JSON_VALUE(`p`, \'$."content-type"."q\\\\"k"\')'
        )
        assert dest.safe_cast("x", "text") == "SAFE_CAST(x AS STRING)"
        assert dest.dlt_type_to_native("json") == "JSON"

    def test_bigquery_timestamp_cast_drops_digits_beyond_microseconds(self):
        """BigQuery refuses a seventh fractional digit, which would NULL the value."""
        pytest.importorskip("google.cloud.bigquery")
        from dlt_saga.destinations.bigquery.destination import BigQueryDestination

        dest = BigQueryDestination.__new__(BigQueryDestination)
        dest.config = MagicMock()
        assert dest.safe_cast("x", "timestamp") == (
            r"SAFE_CAST(REGEXP_REPLACE(x, r'(\.\d{6})\d+', r'\1') AS TIMESTAMP)"
        )
        assert dest.safe_cast("x", "date") == "SAFE_CAST(x AS DATE)"

    def test_bigquery_reads_a_json_column_and_a_string_apart(self):
        """JSON_QUERY keeps the input's type, so the two need different SQL."""
        pytest.importorskip("google.cloud.bigquery")
        from dlt_saga.destinations.bigquery.destination import BigQueryDestination

        dest = BigQueryDestination.__new__(BigQueryDestination)
        dest.config = MagicMock()
        assert dest.json_extract_text("`p`", ("a",), "JSON") == (
            "CASE WHEN JSON_TYPE(JSON_QUERY(`p`, '$.a')) IN ('object', 'array') "
            "THEN TO_JSON_STRING(JSON_QUERY(`p`, '$.a')) ELSE JSON_VALUE(`p`, '$.a') END"
        )
        assert dest.json_extract_text("`p`", ("a",), "STRING") == (
            "COALESCE(JSON_VALUE(`p`, '$.a'), NULLIF(JSON_QUERY(`p`, '$.a'), 'null'))"
        )
        assert dest.json_extract_document("`p`", ("a",), "JSON") == (
            "CASE WHEN JSON_TYPE(JSON_QUERY(`p`, '$.a')) = 'null' "
            "THEN NULL ELSE JSON_QUERY(`p`, '$.a') END"
        )
        assert dest.json_extract_document("`p`", ("a",), "STRING") == (
            "SAFE.PARSE_JSON(NULLIF(JSON_QUERY(`p`, '$.a'), 'null'), "
            "wide_number_mode => 'round')"
        )
        # The catalog's spelling of the type decides, however it is cased.
        assert dest.json_extract_document("`p`", ("a",), "json").startswith("CASE")

    def test_databricks(self):
        pytest.importorskip("databricks.sql")
        from dlt_saga.destinations.databricks.destination import DatabricksDestination

        dest = DatabricksDestination.__new__(DatabricksDestination)
        dest.config = MagicMock()
        assert dest.json_extract_scalar("`p`", ("a", "b")) == "`p`:a.b"
        assert dest.json_extract_text("`p`", ("a", "b"), "string") == "`p`:a.b"
        # Backticks for a key that isn't a plain identifier, doubled inside.
        assert dest.json_extract_scalar("`p`", ("content-type", "a`b")) == (
            "`p`:`content-type`.`a``b`"
        )
        assert dest.json_extract_document("`p`", ("a",), "string") == (
            "TRY_CAST(`p`:a AS STRING)"
        )
        assert dest.dlt_type_to_native("json") == "STRING"
        assert dest.safe_cast("x", "text") == "TRY_CAST(x AS STRING)"
        assert dest.safe_cast("x", "bool") == "TRY_CAST(x AS BOOLEAN)"

    def test_duckdb(self):
        from dlt_saga.destinations.duckdb.destination import DuckDBDestination

        dest = DuckDBDestination.__new__(DuckDBDestination)
        assert dest.safe_cast("x", "timestamp") == "TRY_CAST(x AS TIMESTAMPTZ)"
        assert "json_valid" in dest.json_extract_scalar('"p"', ("a",))
        assert dest.json_extract_text('"p"', ("a",), "VARCHAR") == (
            'CASE WHEN json_valid("p") THEN json_extract_string("p", \'$.a\') END'
        )
        assert dest.json_extract_document('"p"', ("a",), "VARCHAR") == (
            "CASE WHEN json_valid(\"p\") AND json_type(\"p\", '$.a') <> 'NULL' "
            "THEN json_extract(\"p\", '$.a') END"
        )
        assert dest.dlt_type_to_native("json") == "JSON"

    def test_bigquery_array(self):
        pytest.importorskip("google.cloud.bigquery")
        from dlt_saga.destinations.bigquery.destination import BigQueryDestination

        dest = BigQueryDestination.__new__(BigQueryDestination)
        dest.config = MagicMock()
        assert dest.json_array_values("`p`", ("a",), "el", "V(el)") == (
            "ARRAY(SELECT el_value FROM (SELECT V(el) AS el_value, el_pos "
            "FROM UNNEST(JSON_QUERY_ARRAY(`p`, '$.a')) AS el WITH OFFSET AS el_pos) "
            "WHERE el_value IS NOT NULL ORDER BY el_pos)"
        )
        assert dest.array_type("STRING") == "ARRAY<STRING>"
        assert dest.empty_array("STRING") == "ARRAY<STRING>[]"
        assert dest.array_length("x") == "ARRAY_LENGTH(x)"
        # A NULL array is stored as an empty one, which hashes differently.
        assert dest.stored_null("ARRAY<STRING>") == "ARRAY<STRING>[]"
        assert dest.stored_null("array<STRUCT<a INT64>>") == "array<STRUCT<a INT64>>[]"
        assert dest.stored_null("STRING") == "CAST(NULL AS STRING)"

    def test_databricks_array(self):
        pytest.importorskip("databricks.sql")
        from dlt_saga.destinations.databricks.destination import DatabricksDestination

        dest = DatabricksDestination.__new__(DatabricksDestination)
        dest.config = MagicMock()
        assert dest.json_array_values("`p`", ("a",), "el", "V(el)") == (
            "filter(transform(from_json(TRY_CAST(`p`:a AS STRING), 'array<string>'), "
            "el -> V(el)), el_value -> el_value IS NOT NULL)"
        )
        assert dest.array_type("STRING") == "ARRAY<STRING>"
        assert dest.empty_array("STRING") == "CAST(array() AS ARRAY<STRING>)"
        assert dest.array_length("x") == "size(x)"

    def test_duckdb_array(self):
        from dlt_saga.destinations.duckdb.destination import DuckDBDestination

        dest = DuckDBDestination.__new__(DuckDBDestination)
        assert dest.json_array_values('"p"', ("a",), "el", "V(el)") == (
            'CASE WHEN json_valid("p") THEN [el_value for el_value in '
            "[V(el) for el in json_extract(\"p\", '$.a[*]')] "
            "if el_value IS NOT NULL] END"
        )
        assert dest.array_type("VARCHAR") == "VARCHAR[]"
        assert dest.empty_array("VARCHAR") == "CAST([] AS VARCHAR[])"
        # The catalog spells an array's element type in its long form too.
        assert dest.normalize_type_name("timestamp with time zone[]") == (
            "TIMESTAMPTZ[]"
        )

    def test_array_entry_is_built_from_its_elements(self):
        """Each element is read like a single value; no array is an empty one."""
        from dlt_saga.historize.sql import json_column_expression

        dest = _stub_destination()
        dest.json_array_values.side_effect = lambda col, path, element, value: (
            f"VALUES({col}, {'.'.join(path)}, {element}, {value})"
        )
        dest.array_type.side_effect = lambda t: f"ARRAY<{t}>"
        dest.empty_array.side_effect = lambda t: f"EMPTY<{t}>"
        columns = {
            "scores": {
                "column": "payload",
                "path": "meta.scores",
                "data_type": "bigint",
                "array": True,
            }
        }
        (spec,) = _config(json_columns=columns).json_column_specs
        assert json_column_expression(dest, spec, "STRING") == (
            "COALESCE(VALUES(`payload`, meta.scores, _saga_item, "
            "SAFE(TEXT(_saga_item, , STRING) AS bigint)), EMPTY<BIGINT>)"
        )


# ---------------------------------------------------------------------------
# Runner checks that need the destination but not the source
# ---------------------------------------------------------------------------


def _bare_runner(config, pseudo):
    from dlt_saga.historize.runner import HistorizeRunner

    runner = object.__new__(HistorizeRunner)
    runner.config = config
    runner.pipeline_name = "test__events"
    runner.destination = MagicMock()
    runner.destination.is_pseudo_column.side_effect = lambda name: name in pseudo
    return runner


@pytest.mark.unit
class TestPseudoColumns:
    def test_pseudo_snapshot_column_rejected(self):
        runner = _bare_runner(
            _config(
                snapshot_column="_PARTITIONTIME",
                json_columns={"user_id": {"column": "payload", "path": "user_id"}},
            ),
            pseudo={"_PARTITIONTIME"},
        )
        with pytest.raises(ValueError, match="pseudo-column snapshot_column"):
            runner._validate_json_columns_on_destination()

    def test_pseudo_arrival_column_rejected(self):
        runner = _bare_runner(
            _config(
                snapshot_column="ingested_at",
                arrival_column="_PARTITIONTIME",
                json_columns={"user_id": {"column": "payload", "path": "user_id"}},
            ),
            pseudo={"_PARTITIONTIME"},
        )
        with pytest.raises(ValueError, match="pseudo-column arrival_column"):
            runner._validate_json_columns_on_destination()

    def test_reserved_output_name_rejected(self):
        runner = _bare_runner(
            _config(
                json_columns={
                    "_partition_x": {"column": "payload", "path": "_partition_x"}
                }
            ),
            pseudo={"_partition_x"},
        )
        with pytest.raises(ValueError, match="reserves this name"):
            runner._validate_json_columns_on_destination()

    def test_pseudo_snapshot_without_json_columns_unaffected(self):
        runner = _bare_runner(
            _config(snapshot_column="_PARTITIONTIME"), pseudo={"_PARTITIONTIME"}
        )
        runner._validate_json_columns_on_destination()


# ---------------------------------------------------------------------------
# Conditional entries (when)
# ---------------------------------------------------------------------------

_ORDER = {"column": "event_name", "value": "order"}
_AMOUNT = {"column": "payload", "path": "amount", "data_type": "bigint"}


@pytest.mark.unit
class TestWhen:
    def test_unset_is_no_condition(self):
        (spec,) = _config(json_columns={"amount": _AMOUNT}).json_column_specs
        assert spec.when == ()

    def test_mapping_and_list_parse_alike(self):
        (single,) = _config(
            json_columns={"amount": {**_AMOUNT, "when": _ORDER}}
        ).json_column_specs
        (listed,) = _config(
            json_columns={"amount": {**_AMOUNT, "when": [_ORDER]}}
        ).json_column_specs
        assert single == listed
        (condition,) = single.when
        assert (condition.column, condition.op, condition.value) == (
            "event_name",
            "eq",
            "order",
        )

    @pytest.mark.parametrize(
        "when, match",
        [
            ("event_name", "must be a list of mappings"),
            ([], "at least one condition"),
            ({"value": "order"}, "'column' is required"),
            ({"column": "event_name", "op": "like", "value": "o"}, "unknown op"),
            ({"column": "event_name"}, "requires 'value'"),
            ({"column": "tenant", "value": "t1"}, "which is a json_columns entry"),
        ],
    )
    def test_rejected(self, when, match):
        with pytest.raises(ValueError, match=match):
            _config(
                json_columns={
                    "amount": {**_AMOUNT, "when": when},
                    "tenant": {"column": "payload", "path": "tenant"},
                }
            )

    def test_error_names_the_entry(self):
        with pytest.raises(ValueError, match=r"historize\.json_columns\.amount\.when"):
            _config(json_columns={"amount": {**_AMOUNT, "when": {"value": "order"}}})

    def test_entry_without_a_condition_keeps_its_fingerprint(self):
        """Tables historized before the key existed see no config change."""
        decoded = _decoded(_config(json_columns={"amount": _AMOUNT}))
        assert decoded["json_columns"] == {"amount": ["payload", ["amount"], "bigint"]}

    def test_spelled_out_default_is_not_a_change(self):
        short = _config(json_columns={"amount": {**_AMOUNT, "when": _ORDER}})
        explicit = _config(
            json_columns={"amount": {**_AMOUNT, "when": [{**_ORDER, "op": "eq"}]}}
        )
        assert _decoded(short) == _decoded(explicit)

    @pytest.mark.parametrize(
        "before, after",
        [
            (None, _ORDER),
            (_ORDER, None),
            (_ORDER, {"column": "event_name", "value": "refund"}),
            (_ORDER, [_ORDER, {"column": "payload", "path": "v", "value": 2}]),
        ],
    )
    def test_changing_the_condition_blocks(self, before, after):
        """The stored column would change meaning under one name."""

        def entry(when):
            return {"amount": {**_AMOUNT, "when": when} if when else _AMOUNT}

        manager = HistorizeStateManager.__new__(HistorizeStateManager)
        changes = manager.fingerprint_changes(
            _state_for(_config(json_columns=entry(before))),
            _config(json_columns=entry(after)),
        )
        assert changes.blocking == ["json_columns"]

    def test_value_is_read_only_where_the_condition_holds(self):
        dest = _stub_destination()
        dest.render_filter.side_effect = lambda specs: " AND ".join(
            f"COND({spec.column})" for spec in specs
        )
        specs = _config(
            json_columns={
                "amount": {
                    **_AMOUNT,
                    "when": [_ORDER, {"column": "payload", "path": "v", "value": 2}],
                },
                "note": {"column": "payload", "path": "note", "when": _ORDER},
                "identity": {
                    "column": "payload",
                    "path": "identity",
                    "data_type": "json",
                    "when": _ORDER,
                },
                "user_id": {"column": "payload", "path": "user_id"},
            }
        ).json_column_specs
        relation = build_source_relation(dest, "proj.ds.src", specs, _TYPES)
        assert (
            "SAFE(CASE WHEN COND(event_name) AND COND(payload) THEN "
            "TEXT(`payload`, amount, STRING) END AS bigint) AS `amount`"
        ) in relation
        assert (
            "CASE WHEN COND(event_name) THEN DOC(`payload`, identity, STRING) END "
            "AS `identity`"
        ) in relation
        assert "SAFE(TEXT(`payload`, user_id, STRING) AS text) AS `user_id`" in relation

    def test_failed_cast_check_skips_rows_the_condition_excludes(self):
        dest = _stub_destination()
        dest.render_filter.side_effect = lambda specs: "COND"
        builder = _builder(
            _config(
                json_columns={"amount": {**_AMOUNT, "when": _ORDER}},
                detect_failed_casts=True,
            ),
            dest,
        )
        assert builder.failed_cast_checks() == [
            (
                "amount",
                "(CASE WHEN COND THEN TEXT(`payload`, amount, STRING) END IS NOT NULL "
                "AND `amount` IS NULL)",
            )
        ]
