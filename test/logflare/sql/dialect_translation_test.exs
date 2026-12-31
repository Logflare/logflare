defmodule Logflare.Sql.DialectTranslationTest do
  use ExUnit.Case, async: true

  alias Logflare.Sql.DialectTranslation

  doctest DialectTranslation

  @outer_timestamp_casts [
    {"CAST", "TIMESTAMP"},
    {"CAST", "DATETIME"},
    {"SAFE_CAST", "DATETIME"}
  ]

  test "translates BigQuery backticks to PostgreSQL double quotes" do
    bq_query = "SELECT `field_name` FROM `table_name`"

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert is_binary(pg_query)

    # Should convert backticks to double quotes
    refute String.contains?(pg_query, "`")
    assert String.contains?(pg_query, "\"")
  end

  test "translates BigQuery field access to PostgreSQL JSON operators" do
    bq_query = "SELECT user_id FROM logs"

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert is_binary(pg_query)

    # Should convert field access to JSON operators
    assert String.contains?(pg_query, "body")
    assert String.contains?(pg_query, "->")
  end

  test "removes parentheses from CURRENT_TIMESTAMP function" do
    bq_query = "SELECT CURRENT_TIMESTAMP() as now"

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert is_binary(pg_query)

    # Should remove parentheses from CURRENT_TIMESTAMP
    refute String.contains?(pg_query, "CURRENT_TIMESTAMP()")
    assert String.contains?(pg_query, "current_timestamp")
  end

  test "handles null values in AST without syntax errors" do
    bq_query = """
    WITH cte1 AS (
      SELECT field1, field2 FROM table1 WHERE condition = 'value'
    ),
    cte2 AS (
      SELECT field3, field4 FROM table2 WHERE other = 'test'
    )
    SELECT * FROM cte1
    UNION ALL
    SELECT * FROM cte2
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query, "_analytics")
    assert is_binary(pg_query)

    # Should not contain syntax errors
    refute String.contains?(pg_query, "AS null")
    refute String.contains?(pg_query, "AS <null>")

    # Should have valid AS clauses
    assert String.match?(pg_query, ~r/AS \w+/)
  end

  test "handles multiple nested CTEs with metadata field access" do
    bq_query = """
    WITH edge_logs AS (
      SELECT timestamp, id, event_message, metadata FROM log_events
      WHERE project = 'test' AND timestamp > TIMESTAMP('2025-01-01')
    ),
    postgres_logs AS (
      SELECT timestamp, id, event_message FROM log_events
      WHERE project = 'test2'
    )
    SELECT * FROM edge_logs
    UNION ALL
    SELECT * FROM postgres_logs
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query, "_analytics")
    assert is_binary(pg_query)

    # Ensure no null values leaked into aliases
    refute String.contains?(String.downcase(pg_query), "as null")

    # Check for valid PG syntax
    # JSON ops
    assert String.contains?(pg_query, "->")
    # CTE preserved
    assert String.contains?(pg_query, "WITH")
  end

  test "translates REGEXP_CONTAINS to use text extraction for JSONB fields" do
    # This tests the fix for "operator does not exist: jsonb ~ unknown" error
    bq_query = """
    SELECT user_id, email
    FROM users
    WHERE REGEXP_CONTAINS(email, '@example\\.com$')
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query, "_analytics")
    assert is_binary(pg_query)

    # Should use ->> (text extraction) not -> (jsonb extraction) for regex
    # The regex operator ~ requires text operands
    assert String.contains?(pg_query, "->>") or String.contains?(pg_query, "::text")

    # Should not have the problematic "jsonb ~ unknown" pattern
    refute String.match?(pg_query, ~r/\-\>\s*'[^']+'\s*~/)

    # Should have the regex operator
    assert String.contains?(pg_query, "~")
  end

  test "handles REGEXP_CONTAINS in WHERE clause with other conditions" do
    bq_query = """
    SELECT id, email
    FROM logs
    WHERE status = 'active' AND REGEXP_CONTAINS(email, '@example\\.com$')
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query, "_analytics")
    assert is_binary(pg_query)

    # Should generate valid PG SQL with proper type casting
    assert String.contains?(pg_query, "~")

    # Should use text extraction operators
    assert String.contains?(pg_query, "->>")

    # Should have both conditions
    assert String.contains?(pg_query, "AND")
  end

  test "handles timestamp conversions from null identifiers" do
    # This tests for errors related to a CompoundIdentifier with null values
    bq_query = """
    SELECT
      id,
      timestamp,
      event_message,
      metadata
    FROM auth_logs
    WHERE timestamp > TIMESTAMP('2025-01-01')
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query, "_analytics")
    assert is_binary(pg_query)

    # Should have valid timestamp conversion
    assert String.contains?(pg_query, "to_timestamp")
    assert String.contains?(pg_query, "AT TIME ZONE")

    # Should not have malformed identifiers
    refute String.contains?(pg_query, "null.")
    refute String.contains?(pg_query, ".null")
  end

  test "handles CTE with UNNEST metadata alias correctly" do
    bq_query = """
    WITH auth_logs AS (
      SELECT t.timestamp, t.id, t.event_message, t.metadata
      FROM `project.dataset.table` AS t
      CROSS JOIN UNNEST(metadata) AS m
      WHERE t.project = 'test'
    )
    SELECT
      id,
      auth_logs.timestamp,
      event_message,
      metadata.level,
      metadata.status,
      metadata.msg
    FROM auth_logs
    CROSS JOIN UNNEST(metadata) AS metadata
    ORDER BY timestamp DESC
    LIMIT 100
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert is_binary(pg_query)

    # Should use metadata field for accessing nested properties, not timestamp
    assert String.contains?(pg_query, "metadata")
    refute String.contains?(pg_query, "timestamp #>>")
    refute String.contains?(pg_query, "to_timestamp") and String.contains?(pg_query, "#>>")

    # Should have proper JSONB access for metadata.level (direct access, not doubled path)
    assert String.contains?(pg_query, "metadata -> 'level'") or
             String.contains?(pg_query, "metadata ->> 'level'")
  end

  test "translates a CTE whose body is a UNION (non-SELECT body)" do
    bq_query =
      "WITH x AS (SELECT a FROM t UNION SELECT b FROM t2) SELECT c FROM x"

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert is_binary(pg_query)
    assert String.contains?(pg_query, "UNION")
  end

  test "translates three-part CTE column access to JSON operators" do
    bq_query = """
    WITH logs AS (
      SELECT t.metadata FROM `table` AS t
    )
    SELECT logs.metadata.msg, logs.metadata.level FROM logs
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert is_binary(pg_query)

    refute String.match?(pg_query, ~r/logs\.metadata\.msg(?!\s*->)/)
    assert String.contains?(pg_query, "logs.metadata ->")
    assert String.contains?(pg_query, "'msg'")
    assert String.contains?(pg_query, "'level'")
  end

  test "translates deeply nested CTE column access to JSON path operators" do
    bq_query = """
    WITH logs AS (
      SELECT t.metadata FROM `table` AS t
    )
    SELECT logs.metadata.nested.deep FROM logs
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert is_binary(pg_query)

    assert String.contains?(pg_query, "logs.metadata")
    assert String.contains?(pg_query, "#>") or String.contains?(pg_query, "#>>")
    assert String.contains?(pg_query, "{nested,deep}")
  end

  test "handles missing UNNEST alias gracefully without crashing" do
    bq_query = """
    WITH logs AS (
      SELECT t.metadata
      FROM `table` AS t
      CROSS JOIN UNNEST(t.metadata) AS m
    )
    SELECT m.field FROM logs
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert is_binary(pg_query)
    assert String.contains?(pg_query, "->")
  end

  test "handles UNNEST alias matching CTE column name without doubling path" do
    bq_query = """
    WITH logs AS (
      SELECT t.timestamp, t.id, t.event_message, t.metadata
      FROM `table` AS t
      CROSS JOIN UNNEST(t.metadata) AS m
      WHERE t.project = @project
    )
    SELECT id, logs.timestamp, event_message,
           metadata.level, metadata.status, metadata.msg as msg
    FROM logs
    CROSS JOIN UNNEST(metadata) AS metadata
    ORDER BY timestamp DESC
    LIMIT 100
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query, "_analytics")
    assert is_binary(pg_query)

    refute String.contains?(pg_query, "{metadata,level}")
    refute String.contains?(pg_query, "{metadata,status}")
    refute String.contains?(pg_query, "{metadata,msg}")

    assert String.contains?(pg_query, "metadata -> 'level'") or
             String.contains?(pg_query, "metadata ->> 'level'")

    assert String.contains?(pg_query, "metadata -> 'msg'") or
             String.contains?(pg_query, "metadata ->> 'msg'")
  end

  test "keeps a CROSS JOIN with a table or a subquery" do
    for relation <- ["`c.d.f` u", "(SELECT count(*) AS c FROM `c.d.f`) u"] do
      bq_query = "SELECT t.id FROM `c.d.e` t CROSS JOIN #{relation}"

      assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
      assert pg_query =~ "CROSS JOIN"
      assert pg_query =~ ~s("c.d.f")
    end
  end

  test "drops a join with UNNEST" do
    for join <- ["CROSS JOIN UNNEST(t.metadata) m", "INNER JOIN UNNEST(t.metadata) m ON true"] do
      assert {:ok, pg_query} =
               DialectTranslation.translate_bq_to_pg("SELECT t.id FROM `c.d.e` t #{join}")

      refute pg_query =~ "JOIN"
      refute pg_query =~ "UNNEST"
    end
  end

  test "handles CROSS JOIN UNNEST being dropped from AST" do
    bq_query = """
    WITH data AS (
      SELECT t.timestamp, t.metadata
      FROM `table` AS t
      CROSS JOIN UNNEST(t.metadata) AS m
      WHERE m.project = 'test'
    )
    SELECT * FROM data
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert is_binary(pg_query)

    # CROSS JOIN UNNEST should be removed
    refute String.contains?(String.upcase(pg_query), "CROSS JOIN")
    refute String.contains?(String.upcase(pg_query), "UNNEST")

    # JSONB path operators should be present
    assert String.contains?(pg_query, "#>>") or String.contains?(pg_query, "->>")
  end

  test "handles null CompoundIdentifier values" do
    bq_query = """
    SELECT t.field1, t.field2
    FROM `table` AS t
    CROSS JOIN UNNEST(t.metadata) AS m
    WHERE m.nested_field = 'value'
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert is_binary(pg_query)

    # Should produce valid PostgreSQL
    assert String.contains?(pg_query, "body")
    assert String.contains?(pg_query, "->") or String.contains?(pg_query, "->>")
  end

  test "casts CTE identifiers to text when used with regex operators" do
    # This tests the fix for "operator does not exist: jsonb ~ unknown" when
    # a CTE field (which is JSONB) is used in a regex comparison
    bq_query = """
    WITH postgres_logs AS (
      SELECT t.timestamp, t.event_message
      FROM `table` AS t
      WHERE t.project = 'test'
    )
    SELECT event_message
    FROM postgres_logs
    WHERE REGEXP_CONTAINS(event_message, 'cron job')
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert is_binary(pg_query)

    # Should cast event_message to text for regex comparison
    # Look for either ::text or ->> (text extraction)
    assert String.contains?(pg_query, "::text") or String.contains?(pg_query, "::TEXT")

    # Should have the regex operator
    assert String.contains?(pg_query, "~")
  end

  test "handles CAST to numeric types on CTE fields by adding ::TEXT first" do
    # This tests the fix for "cannot cast type jsonb to bigint" errors
    # when CTE fields (which are JSONB) are cast to numeric types
    bq_query = """
    WITH logs AS (
      SELECT t.timestamp, t.id
      FROM `table` AS t
      WHERE t.project = 'test'
    )
    SELECT *
    FROM logs
    WHERE CAST(timestamp AS BIGINT) > 1000000
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert is_binary(pg_query)

    # Should add ::TEXT before casting to BIGINT
    # Pattern: CAST(timestamp::TEXT AS BIGINT) or CAST(CAST(timestamp AS TEXT) AS BIGINT)
    assert String.contains?(pg_query, "::text") or String.contains?(pg_query, "::TEXT") or
             String.contains?(pg_query, "AS TEXT")
  end

  test "converts SAFE_CAST and INT64 from BigQuery to PostgreSQL" do
    # This tests conversion of BigQuery SAFE_CAST to PostgreSQL CAST
    # and INT64 type to BIGINT
    bq_query = """
    SELECT SAFE_CAST(status AS INT64) as status_code
    FROM logs
    WHERE SAFE_CAST(code AS INT64) > 400
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert is_binary(pg_query)

    # Should not contain SAFE_CAST or INT64
    refute String.contains?(pg_query, "SAFE_CAST")
    refute String.contains?(pg_query, "INT64")

    # Should contain regular CAST and BIGINT
    assert String.contains?(pg_query, "CAST")
    assert String.contains?(pg_query, "BIGINT") or String.contains?(pg_query, "bigint")
  end

  test "translates IFNULL to COALESCE" do
    bq_query = """
    SELECT
      IFNULL(m.level, '') AS level,
      IFNULL(SAFE_CAST(m.status_code AS INT64), 0) AS status
    FROM `edge_logs` t
    CROSS JOIN UNNEST(t.metadata) AS m
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)

    refute pg_query =~ ~r/ifnull/i
    assert pg_query =~ ~r/coalesce\(\(body #>> '\{metadata,level\}'\), ''\)/i
    assert pg_query =~ ~r/coalesce\(cast\(.+ as bigint\), 0\)/i
  end

  test "reads nested JSON paths as text in COALESCE with a string fallback" do
    bq_query = """
    SELECT IFNULL(m.level, '') AS level
    FROM `edge_logs` t
    CROSS JOIN UNNEST(t.metadata) AS m
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert pg_query =~ ~r/coalesce\(\(body #>> '\{metadata,level\}'\), ''\)/i
  end

  test "keeps JSON access as jsonb in COALESCE without a string fallback" do
    bq_query = """
    SELECT COALESCE(m.level, m.severity) AS level
    FROM `edge_logs` t
    CROSS JOIN UNNEST(t.metadata) AS m
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)

    assert pg_query =~
             ~r/coalesce\(\(body #> '\{metadata,level\}'\), \(body #> '\{metadata,severity\}'\)\)/i
  end

  test "translates CAST(timestamp AS DATETIME) on CTE queries to TIMESTAMP with to_timestamp conversion" do
    bq_query = """
    WITH auth_logs AS (
      SELECT t.timestamp, t.id, t.event_message, t.metadata
      FROM `gotrue.logs.prod` AS t
    )
    SELECT CAST(timestamp AS DATETIME) AS timestamp, event_message, metadata
    FROM auth_logs
    LIMIT 10
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)

    refute pg_query =~ ~r/\bdatetime\b/i

    assert String.downcase(pg_query) =~
             "cast((to_timestamp(cast(timestamp::text as bigint) / 1000000.0) " <>
               "at time zone 'utc') as timestamp)"
  end

  test "does not convert an already projected CTE timestamp a second time" do
    cte_queries = [
      "SELECT timestamp FROM my_table",
      "SELECT timestamp AS timestamp FROM my_table",
      "SELECT CAST(t.timestamp AS TIMESTAMP) AS timestamp FROM my_table t",
      "SELECT CAST(t.timestamp AS DATETIME) AS timestamp FROM my_table t",
      "SELECT SAFE_CAST(t.timestamp AS DATETIME) AS timestamp FROM my_table t",
      "SELECT TIMESTAMP_TRUNC(t.timestamp, HOUR) AS timestamp FROM my_table t",
      "SELECT Timestamp_Trunc(t.timestamp, HOUR) AS timestamp FROM my_table t"
    ]

    for cte_query <- cte_queries,
        {cast_fn, target_type} <- @outer_timestamp_casts,
        field <- ["timestamp", "c.timestamp"] do
      query = "WITH c AS (#{cte_query}) SELECT #{cast_fn}(#{field} AS #{target_type}) FROM c"

      assert {:ok, sql} = DialectTranslation.translate_bq_to_pg(query)
      assert [_] = Regex.scan(~r/to_timestamp\(/i, sql)
      assert sql =~ ~r/SELECT CAST\(\(#{Regex.escape(field)}\) AS TIMESTAMP\) FROM c/i
      [_, outer] = String.split(sql, ") SELECT ", parts: 2)
      refute outer =~ ~r/timestamp::text/i
      refute outer =~ ~r/AS BIGINT/i
      refute sql =~ ~r/\bdatetime\b/i
      refute sql =~ ~r/safe_cast/i
    end
  end

  test "still epoch-converts raw CTE timestamp projections on outer cast" do
    cte_queries = [
      "SELECT t.timestamp FROM my_table t",
      "SELECT t.timestamp AS timestamp FROM my_table t",
      "SELECT CAST(t.timestamp AS INT64) AS timestamp FROM my_table t"
    ]

    for cte_query <- cte_queries,
        {cast_fn, target_type} <- @outer_timestamp_casts,
        field <- ["timestamp", "c.timestamp"] do
      query = "WITH c AS (#{cte_query}) SELECT #{cast_fn}(#{field} AS #{target_type}) FROM c"

      assert {:ok, sql} = DialectTranslation.translate_bq_to_pg(query)
      assert [_] = Regex.scan(~r/to_timestamp\(/i, sql)

      assert String.downcase(sql) =~
               "cast((to_timestamp(cast(#{field}::text as bigint) / 1000000.0) " <>
                 "at time zone 'utc') as timestamp)"

      refute sql =~ ~r/\bdatetime\b/i
      refute sql =~ ~r/safe_cast/i
    end
  end

  test "translates a DATETIME cast nested in TIMESTAMP_TRUNC" do
    query = "SELECT TIMESTAMP_TRUNC(CAST(timestamp AS DATETIME), HOUR) FROM my_table"
    assert {:ok, sql} = DialectTranslation.translate_bq_to_pg(query)
    assert sql =~ ~r/date_trunc\('hour', CAST\(.+ AS TIMESTAMP\)\)/i
    refute sql =~ ~r/datetime/i
  end

  test "translates CTE CAST and SAFE_CAST of timestamp to DATETIME and TIMESTAMP" do
    bq_query = """
    WITH auth_logs AS (
      SELECT t.timestamp
      FROM `gotrue.logs.prod` AS t
    )
    SELECT
      CAST(auth_logs.timestamp AS DATETIME) AS qualified_dt,
      CAST(timestamp AS TIMESTAMP) AS ts,
      SAFE_CAST(timestamp AS DATETIME) AS safe_dt
    FROM auth_logs
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    downcased = String.downcase(pg_query)

    refute pg_query =~ ~r/\bdatetime\b/i
    refute pg_query =~ ~r/safe_cast/i

    assert downcased =~
             "cast((to_timestamp(cast(auth_logs.timestamp::text as bigint) / 1000000.0) " <>
               "at time zone 'utc') as timestamp) as qualified_dt"

    assert downcased =~
             "cast((to_timestamp(cast(timestamp::text as bigint) / 1000000.0) " <>
               "at time zone 'utc') as timestamp) as ts"

    assert downcased =~
             "cast((to_timestamp(cast(timestamp::text as bigint) / 1000000.0) " <>
               "at time zone 'utc') as timestamp) as safe_dt"
  end

  test "translates direct table CAST of timestamp to DATETIME" do
    assert {:ok, bare_pg} =
             DialectTranslation.translate_bq_to_pg(
               "SELECT CAST(timestamp AS DATETIME) FROM my_table"
             )

    refute bare_pg =~ ~r/\bdatetime\b/i

    assert String.downcase(bare_pg) =~
             "cast((to_timestamp((body ->> 'timestamp')::bigint / 1000000.0) " <>
               "at time zone 'utc') as timestamp)"

    assert {:ok, aliased_pg} =
             DialectTranslation.translate_bq_to_pg(
               "SELECT CAST(t.timestamp AS DATETIME) FROM my_table t"
             )

    refute aliased_pg =~ ~r/\bdatetime\b/i

    assert String.downcase(aliased_pg) =~
             "cast((to_timestamp((t.body ->> 'timestamp')::bigint / 1000000.0) " <>
               "at time zone 'utc') as timestamp)"
  end

  test "translates CAST to DATETIME on non-timestamp fields, literals, and precision types" do
    bq_query = """
    SELECT
      CAST(col AS DATETIME) AS dt,
      CAST('2025-01-01 00:00:00' AS DATETIME) AS lit,
      CAST(col AS DATETIME(6)) AS dt6
    FROM my_table
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)

    refute pg_query =~ ~r/\bdatetime\b/i
    refute pg_query =~ ~r/to_timestamp/i
    assert pg_query =~ ~r/CAST\(\(body ->> 'col'\) AS TIMESTAMP\) AS dt/i
    assert pg_query =~ ~r/CAST\('2025-01-01 00:00:00' AS TIMESTAMP\) AS lit/i
    assert pg_query =~ ~r/CAST\(\(body ->> 'col'\) AS TIMESTAMP\(6\)\) AS dt6/i
  end

  test "does not double-wrap timestamp casts in WHERE clauses" do
    bq_query = """
    WITH auth_logs AS (
      SELECT t.timestamp
      FROM `gotrue.logs.prod` AS t
      WHERE CAST(t.timestamp AS TIMESTAMP) > '2025-01-01'
    )
    SELECT timestamp
    FROM auth_logs
    WHERE CAST(timestamp AS DATETIME) > '2025-01-01'
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    downcased = String.downcase(pg_query)

    refute pg_query =~ ~r/\bdatetime\b/i
    refute pg_query =~ ~r/::text::text/i
    assert [_, _] = Regex.scan(~r/to_timestamp/i, pg_query)

    assert downcased =~
             "where cast((to_timestamp((t.body ->> 'timestamp')::bigint / 1000000.0) " <>
               "at time zone 'utc') as timestamp) > '2025-01-01'"

    assert downcased =~
             "where cast((to_timestamp(cast(timestamp::text as bigint) / 1000000.0) " <>
               "at time zone 'utc') as timestamp) > '2025-01-01'"
  end

  test "translates every BigQuery string literal quote style to a PostgreSQL string literal" do
    bq_query = ~S|SELECT "hello" AS a, 'x' AS b, """tri""" AS c, r"raw\d" AS d, "it's" AS e|

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert pg_query =~ "'hello' AS a"
    assert pg_query =~ "'x' AS b"
    assert pg_query =~ "'tri' AS c"
    assert pg_query =~ ~S|'raw\d' AS d|
    assert pg_query =~ "'it''s' AS e"
    refute pg_query =~ ~s|"hello"|
  end

  test "translates double-quoted strings in IN lists, BETWEEN bounds and join constraints" do
    bq_query = """
    SELECT a.x FROM t a JOIN u b ON b.z = "k"
    WHERE a.x IN ("a", "b") AND a.y NOT IN ("c") AND a.w BETWEEN "1" AND "5"
    """

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert pg_query =~ "= 'k'"
    assert pg_query =~ "IN ('a', 'b')"
    assert pg_query =~ "NOT IN ('c')"
    assert pg_query =~ "BETWEEN '1' AND '5'"
    refute pg_query =~ ~s|"|
  end

  test "keeps regexp_contains string and raw pattern arguments" do
    bq_query = ~S|SELECT regexp_contains('abc', r"\d+") AS a, regexp_contains("abc", 'b') AS b|

    assert {:ok, pg_query} = DialectTranslation.translate_bq_to_pg(bq_query)
    assert pg_query =~ ~S|'abc' ~ '\d+' AS a|
    assert pg_query =~ "'abc' ~ 'b' AS b"
  end

  test "returns an error instead of raising when the query cannot be parsed" do
    assert {:error, "sql parser error: " <> _} =
             DialectTranslation.translate_bq_to_pg("SELEC broken")
  end
end
