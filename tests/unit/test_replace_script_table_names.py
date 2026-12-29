import pytest

from dbt_checkpoint.replace_script_table_names import (
    get_ref_from_name,
    get_source_from_name,
    main,
)

# Input, expected return value, expected output
TESTS = (  # type: ignore
    # every occurrence is replaced (re.IGNORECASE used to be passed as count=2)
    (
        """
    SELECT * FROM replaced_model a
    JOIN replaced_model b ON a.id = b.id
    JOIN replaced_model c ON a.id = c.id
    """,
        1,
        """
    SELECT * FROM {{ ref('replaced_model') }} a
    JOIN {{ ref('replaced_model') }} b ON a.id = b.id
    JOIN {{ ref('replaced_model') }} c ON a.id = c.id
    """,
        True,
        True,
    ),
    # table names are matched case-insensitively
    (
        """
    SELECT * FROM Replaced_Model
    """,
        1,
        """
    SELECT * FROM {{ ref('replaced_model') }}
    """,
        True,
        True,
    ),
    (
        """
    SELECT *, bb.replaced_model, replaced_model.aa FROM replaced_model
    """,
        1,
        """
    SELECT *, bb.replaced_model, replaced_model.aa FROM {{ ref('replaced_model') }}
    """,
        True,
        True,
    ),
    (
        """
    SELECT * FROM ff.replaced_model
    """,
        1,
        """
    SELECT * FROM {{ ref('replaced_model') }}
    """,
        True,
        True,
    ),
    (
        """
    SELECT * FROM {{ ref('replaced_model') }}
    """,
        0,
        """
    SELECT * FROM {{ ref('replaced_model') }}
    """,
        True,
        True,
    ),
    (
        """
    SELECT * FROM {{ ref('replaced_model') }}
    """,
        1,
        """
    SELECT * FROM {{ ref('replaced_model') }}
    """,
        False,
        True,
    ),
    (
        """
    SELECT * FROM replaced_model
    JOIN source1.table1
    """,
        1,
        """
    SELECT * FROM {{ ref('replaced_model') }}
    JOIN {{ source('source1', 'table1') }}
    """,
        True,
        True,
    ),
    (
        """
    SELECT * FROM replaced_model
    JOIN source1.table1
    JOIN ff.bb
    """,
        1,
        """
    SELECT * FROM {{ ref('replaced_model') }}
    JOIN {{ source('source1', 'table1') }}
    JOIN {{ source('ff', 'bb') }}
    """,
        True,
        True,
    ),
    (
        """
    SELECT * FROM replaced_model
    JOIN source1.table1
    JOIN ff.bb
    JOIN aa
    """,
        1,
        """
    SELECT * FROM {{ ref('replaced_model') }}
    JOIN {{ source('source1', 'table1') }}
    JOIN {{ source('ff', 'bb') }}
    JOIN aa
    """,
        True,
        True,
    ),
    (
        """
    SELECT * FROM replaced_model
    JOIN source1.table1
    JOIN source1.table2
    """,
        1,
        """
    SELECT * FROM {{ ref('replaced_model') }}
    JOIN {{ source('source1', 'table1') }}
    JOIN {{ source('source1', 'table2') }}
    """,
        True,
        True,
    ),
    (
        """
    SELECT * FROM replaced_model
    JOIN aa.source1.table1
    JOIN source3.table3
    JOIN source1.table2
    """,
        1,
        """
    SELECT * FROM {{ ref('replaced_model') }}
    JOIN {{ source('source1', 'table1') }}
    JOIN {{ source('source3', 'table3') }}
    JOIN {{ source('source1', 'table2') }}
    """,
        True,
        True,
    ),
    (
        """
    SELECT * FROM {{ ref('replaced_model') }}
    """,
        0,
        """
    SELECT * FROM {{ ref('replaced_model') }}
    """,
        True,
        False,
    ),
)


@pytest.mark.parametrize(
    ("input_s", "expected_status_code", "output", "valid_manifest", "valid_config"),
    TESTS,
)
def test_replace_script_table_names(
    input_s,
    expected_status_code,
    output,
    valid_manifest,
    valid_config,
    manifest_path_str,
    config_path_str,
    tmpdir,
):
    path = tmpdir.join("file.txt")
    path.write_text(input_s, "utf-8")
    input_args = [str(path), "--is_test"]

    if valid_manifest:
        input_args.extend(["--manifest", manifest_path_str])

    if valid_config:
        input_args.extend(["--config", config_path_str])

    ret = main(input_args)

    assert ret == expected_status_code
    result = path.read_text(encoding="utf-8")
    assert result == output


def test_replace_script_table_names_utf8_preserved(
    manifest_path_str, config_path_str, tmpdir
):
    """Non-ASCII characters (e.g. umlauts) must survive a read-replace-write cycle."""
    sql = "-- Ä Ö Ü ä ö ü ß\nSELECT * FROM {{ ref('replaced_model') }}\n"
    path = tmpdir.join("model.sql")
    path.write_text(sql, "utf-8")
    ret = main(
        [str(path), "--is_test", "--manifest", manifest_path_str, "--config", config_path_str]
    )
    assert ret == 0
    assert path.read_text(encoding="utf-8") == sql


REF_MANIFEST = {
    "nodes": {
        "model.p.stg_users": {"name": "stg_users", "alias": "users"},
        "model.p.finance__orders": {
            "name": "finance__orders",
            "alias": "orders",
            "database": "PROD",
            "schema": "finance",
        },
        "model.p.sales__orders": {
            "name": "sales__orders",
            "alias": "orders",
            "database": "PROD",
            "schema": "sales",
        },
        "model.p.dim.v1": {"name": "dim", "alias": "dim_v1", "version": 1},
        "model.p.dim.vb": {"name": "dim", "alias": "dim_vb", "version": "b"},
        "model.p.shared": {"name": "shared", "alias": "shared", "schema": "a"},
        "model.q.shared": {"name": "shared", "alias": "shared", "schema": "b"},
        "test.p.is_ok": {"name": "is_ok", "alias": "is_ok"},
        "test.p.users": {"name": "users", "alias": "users"},
        "seed.p.raw_countries": {"name": "raw_countries", "alias": "countries"},
    }
}


@pytest.mark.parametrize(
    ("tables", "expected"),
    [
        # ref() takes the name of the model, not its alias
        ({"analytics.users"}, {"analytics.users": "{{ ref('stg_users') }}"}),
        ({"countries"}, {"countries": "{{ ref('raw_countries') }}"}),
        # models which share an alias are told apart by schema and database
        (
            {"finance.orders", "prod.sales.orders"},
            {
                "finance.orders": "{{ ref('finance__orders') }}",
                "prod.sales.orders": "{{ ref('sales__orders') }}",
            },
        ),
        # it is not known which of the models is used
        ({"orders", "hr.orders", "dev.sales.orders"}, {}),
        # versioned models
        (
            {"a.dim_v1", "a.dim_vb"},
            {
                "a.dim_v1": "{{ ref('dim', v=1) }}",
                "a.dim_vb": "{{ ref('dim', v='b') }}",
            },
        ),
        # both models have the same ref
        ({"c.shared"}, {"c.shared": "{{ ref('shared') }}"}),
        # tests cannot be used in ref()
        ({"a.is_ok"}, {}),
    ],
)
def test_get_ref_from_name(tables, expected):
    remaining = tables - set(expected)
    assert dict(get_ref_from_name(REF_MANIFEST, tables)) == expected
    assert tables == remaining


def test_get_source_from_name(manifest):
    result = get_source_from_name(
        manifest, {"prod.source1.src3", "dev.source1.src3", "dev2.source1.src3"}
    )
    assert list(result) == [
        ("prod.source1.src3", "{{ source('source1', 'src3') }}"),
        ("dev2.source1.src3", "{{ source('source1', 'src3') }}"),
    ]
