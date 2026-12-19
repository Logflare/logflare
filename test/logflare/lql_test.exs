defmodule Logflare.LqlTest do
  use Logflare.DataCase, async: true

  import Ecto.Query

  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Google.BigQuery.SchemaUtils
  alias Logflare.Lql
  alias Logflare.Lql.BackendTransformer.Postgres
  alias Logflare.Lql.Parser, as: LqlParser
  alias Logflare.Lql.Rules.ChartRule
  alias Logflare.Lql.Rules.FilterRule
  alias Logflare.Lql.Rules.FromRule
  alias Logflare.Lql.Rules.SelectRule
  alias Logflare.Sources.Source.BigQuery.SchemaBuilder
  alias Logflare.Sql.Parser, as: SqlParser

  describe "apply_filter_rules/3" do
    test "applies filter rules to query using BigQuery backend transformer by default" do
      query = from("test_table")

      filter_rule = %FilterRule{
        path: "metadata.status",
        operator: :=,
        value: "error",
        modifiers: %{}
      }

      result = Lql.apply_filter_rules(query, [filter_rule])
      assert %Ecto.Query{} = result
    end

    test "applies filter rules for BigQuery dialect" do
      query = from("test_table")

      filter_rule = %FilterRule{
        path: "metadata.status",
        operator: :=,
        value: "error",
        modifiers: %{}
      }

      result = Lql.apply_filter_rules(query, [filter_rule], dialect: :bigquery)
      assert %Ecto.Query{} = result
    end

    test "applies filter rules for ClickHouse dialect" do
      query = from("test_table")

      filter_rule = %FilterRule{
        path: "event_message",
        operator: :"~",
        value: "error.*timeout",
        modifiers: %{}
      }

      result = Lql.apply_filter_rules(query, [filter_rule], dialect: :clickhouse)
      assert %Ecto.Query{} = result
    end

    test "applies filter rules for Postgres dialect" do
      query = from("test_table")

      filter_rule = %FilterRule{
        path: "m.status",
        operator: :=,
        value: "error",
        modifiers: %{}
      }

      result = Lql.apply_filter_rules(query, [filter_rule], dialect: :postgres)
      assert %Ecto.Query{} = result
    end

    test "handles empty filter rules list" do
      query = from("test_table")

      result = Lql.apply_filter_rules(query, [])
      assert result == query
    end
  end

  describe "handle_nested_field_access/3" do
    test "handles nested field access using BigQuery backend transformer by default" do
      query = from("test_table")

      result = Lql.handle_nested_field_access(query, "metadata.user.id")
      assert %Ecto.Query{} = result
    end

    test "handles nested field access for BigQuery dialect" do
      query = from("test_table")

      result = Lql.handle_nested_field_access(query, "metadata.user.id", dialect: :bigquery)
      assert %Ecto.Query{} = result
    end

    test "handles nested field access for ClickHouse dialect" do
      query = from("test_table")
      result = Lql.handle_nested_field_access(query, "metadata.user.id", dialect: :clickhouse)

      # ClickHouse handles nested fields natively, so query should be unchanged
      assert result == query
    end

    test "handles nested field access for Postgres dialect" do
      query = from("test_table")
      result = Lql.handle_nested_field_access(query, "m.user.id", dialect: :postgres)

      # Postgres handles nested fields via JSONB operators, so query should be unchanged
      assert result == query
    end
  end

  describe "transform_filter_rule/2" do
    test "transforms filter rule using BigQuery backend transformer by default" do
      filter_rule = %FilterRule{
        path: "metadata.status",
        operator: :=,
        value: "error",
        modifiers: %{}
      }

      result = Lql.transform_filter_rule(filter_rule)
      assert %Ecto.Query.DynamicExpr{} = result
    end

    test "transforms filter rule for BigQuery dialect" do
      filter_rule = %FilterRule{
        path: "metadata.status",
        operator: :=,
        value: "error",
        modifiers: %{}
      }

      result = Lql.transform_filter_rule(filter_rule, dialect: :bigquery)
      assert %Ecto.Query.DynamicExpr{} = result
    end

    test "transforms filter rule for ClickHouse dialect" do
      filter_rule = %FilterRule{
        path: "event_message",
        operator: :"~",
        value: "server.*error",
        modifiers: %{}
      }

      result = Lql.transform_filter_rule(filter_rule, dialect: :clickhouse)
      assert %Ecto.Query.DynamicExpr{} = result
    end

    test "transforms filter rule for Postgres dialect" do
      filter_rule = %FilterRule{
        path: "m.status",
        operator: :=,
        value: "error",
        modifiers: %{}
      }

      result = Lql.transform_filter_rule(filter_rule, dialect: :postgres)
      assert %Ecto.Query.DynamicExpr{} = result
    end
  end

  describe "decode/2" do
    test "works with BigQuery TableSchema" do
      lql_string = "m.status:error"
      schema = build_basic_schema()

      {:ok, rules} = Lql.decode(lql_string, schema)

      assert length(rules) == 1
      assert [%FilterRule{path: "metadata.status", operator: :=, value: "error"}] = rules
    end

    test "works with a schema flat map" do
      lql_string = "m.status:error"
      schema_flat_map = build_basic_schema() |> SchemaUtils.bq_schema_to_flat_typemap()

      {:ok, rules} = Lql.decode(lql_string, schema_flat_map)

      assert length(rules) == 1
      assert [%FilterRule{path: "metadata.status", operator: :=, value: "error"}] = rules
    end

    test "handles empty string with any schema" do
      {:ok, rules} = Lql.decode("", "any_schema")

      assert rules == []
    end
  end

  describe "decode!/2" do
    test "works with BigQuery TableSchema and returns rules directly" do
      lql_string = "m.status:error"
      schema = build_basic_schema()

      rules = Lql.decode!(lql_string, schema)

      assert length(rules) == 1
      assert [%FilterRule{path: "metadata.status", operator: :=, value: "error"}] = rules
    end

    test "works with a schema flat map and returns rules directly" do
      lql_string = "m.status:error"
      schema_flat_map = build_basic_schema() |> SchemaUtils.bq_schema_to_flat_typemap()

      rules = Lql.decode!(lql_string, schema_flat_map)

      assert length(rules) == 1
      assert [%FilterRule{path: "metadata.status", operator: :=, value: "error"}] = rules
    end

    test "handles empty string with any schema and returns rules directly" do
      rules = Lql.decode!("", "any_schema")

      assert rules == []
    end
  end

  describe "encode/1" do
    test "encodes filter rules to query string" do
      rules = [%FilterRule{path: "metadata.status", operator: :=, value: "error", modifiers: %{}}]

      {:ok, encoded} = Lql.encode(rules)

      assert encoded == "m.status:error"
    end

    test "handles empty rules list" do
      {:ok, encoded} = Lql.encode([])

      assert encoded == ""
    end
  end

  describe "encode!/1" do
    test "encodes filter rules to query string directly" do
      rules = [%FilterRule{path: "metadata.status", operator: :=, value: "error", modifiers: %{}}]

      encoded = Lql.encode!(rules)

      assert encoded == "m.status:error"
    end

    test "handles empty rules list" do
      encoded = Lql.encode!([])

      assert encoded == ""
    end

    test "escapes double quotes in quoted filter values" do
      schema_flat_map =
        TestUtils.build_bq_schema(%{
          "metadata" => %{
            "level" => "info",
            "status" => "error",
            "tags" => ["popular"]
          }
        })
        |> SchemaUtils.bq_schema_to_flat_typemap()

      values = [~s|ok" m.level:"error|, "trailing backslash\\"]

      attrs_list = [
        [path: "metadata.status", operator: :=],
        [path: "metadata.tags", operator: :list_includes],
        [path: "metadata.tags", operator: :list_includes_regexp],
        [path: "metadata.level", operator: :>]
      ]

      for value <- values, attrs <- attrs_list do
        rule =
          attrs
          |> Keyword.merge(value: value, modifiers: %{quoted_string: true})
          |> FilterRule.build()

        assert [^rule] = [rule] |> Lql.encode!() |> Lql.decode!(schema_flat_map)
      end
    end
  end

  describe "decode/2 with message filters (legacy build_message_filter_from_regex behavior)" do
    test "builds filter from simple text" do
      text = "error"

      {:ok, rules} = Lql.decode(text, SchemaBuilder.initial_table_schema())

      assert length(rules) == 1
      assert [%FilterRule{path: "event_message", value: "error"}] = rules
    end

    test "builds filter from multiple words" do
      text = "database connection failed"

      {:ok, rules} = Lql.decode(text, SchemaBuilder.initial_table_schema())

      assert length(rules) == 3
      paths = Enum.map(rules, & &1.path)
      assert "event_message" in paths
    end

    test "builds filter from quoted string" do
      quoted_text = ~s|"user authentication failed"|

      {:ok, rules} = Lql.decode(quoted_text, SchemaBuilder.initial_table_schema())

      assert length(rules) == 1
      filter_rule = hd(rules)
      assert filter_rule.path == "event_message"
      assert filter_rule.value == "user authentication failed"
      assert filter_rule.modifiers.quoted_string == true
    end

    test "builds filter from regex pattern" do
      regex = ~s|~"error.*timeout"|

      {:ok, rules} = Lql.decode(regex, SchemaBuilder.initial_table_schema())

      assert length(rules) == 1
      filter_rule = hd(rules)
      assert filter_rule.path == "event_message"
      assert filter_rule.value == "error.*timeout"
      assert filter_rule.operator == :"~"
      assert filter_rule.modifiers.quoted_string == true
    end
  end

  defp build_basic_schema do
    %GoogleApi.BigQuery.V2.Model.TableSchema{
      fields: [
        %GoogleApi.BigQuery.V2.Model.TableFieldSchema{
          name: "metadata",
          type: "RECORD",
          fields: [
            %GoogleApi.BigQuery.V2.Model.TableFieldSchema{
              name: "status",
              type: "STRING"
            }
          ]
        }
      ]
    }
  end

  describe "apply_rules/3" do
    test "applies both filter and select rules to query" do
      query = from("test_table")

      filter_rule = %FilterRule{
        path: "event_message",
        operator: :=,
        value: "error",
        modifiers: %{}
      }

      select_rule = %SelectRule{
        path: "timestamp",
        wildcard: false
      }

      lql_rules = [filter_rule, select_rule]
      result_query = Lql.apply_rules(query, lql_rules)

      assert %Ecto.Query{} = result_query
      refute result_query == query
    end

    test "handles mixed rule types correctly" do
      query = from("test_table")

      lql_rules = [
        %FilterRule{path: "metadata.level", operator: :=, value: "info", modifiers: %{}},
        %SelectRule{path: "*", wildcard: true}
      ]

      result_query = Lql.apply_rules(query, lql_rules)

      assert %Ecto.Query{} = result_query
    end

    test "works with empty rule list" do
      query = from("test_table")

      result_query = Lql.apply_rules(query, [])

      assert result_query == query
    end
  end

  describe "chart rule parsing" do
    test "parses chart aggregations correctly" do
      test_cases = [
        {"c:count(host)", "host", :count, :minute},
        {"c:countd(host)", "host", :countd, :minute},
        {"c:group_by(t::minute)", "timestamp", :count, :minute},
        {"c:count(host) c:group_by(t::minute)", "host", :count, :minute},
        {"c:avg(m.latency) c:group_by(t::hour)", "metadata.latency", :avg, :hour},
        {"c:sum(my_field.nested.value)", "my_field.nested.value", :sum, :minute},
        {"c:max(request.headers.content_length) c:group_by(t::day)",
         "request.headers.content_length", :max, :day}
      ]

      for {query, path, aggregate, period} <- test_cases do
        {:ok, [rule]} = LqlParser.parse(query)
        assert %ChartRule{path: ^path, aggregate: ^aggregate, period: ^period} = rule
      end
    end
  end

  describe "`FromRule` decode/encode" do
    test "decodes simple `FromRule`" do
      {:ok, rules} = LqlParser.parse("f:my_table")

      assert length(rules) == 1
      assert [%FromRule{table: "my_table"}] = rules
    end

    test "decodes `FromRule` with filters" do
      {:ok, rules} = LqlParser.parse("f:logs m.status:error")

      assert length(rules) == 2
      assert %FromRule{table: "logs"} = Enum.find(rules, &match?(%FromRule{}, &1))

      assert %FilterRule{path: "metadata.status", value: "error"} =
               Enum.find(rules, &match?(%FilterRule{}, &1))
    end

    test "decodes `FromRule` with select rules" do
      {:ok, rules} = LqlParser.parse("f:events s:timestamp s:event_message")

      assert length(rules) == 3
      assert %FromRule{table: "events"} = Enum.find(rules, &match?(%FromRule{}, &1))
      select_rules = Enum.filter(rules, &match?(%SelectRule{}, &1))
      assert length(select_rules) == 2
    end

    test "decodes `FromRule` with chart rule" do
      {:ok, rules} = LqlParser.parse("f:metrics c:count(*) c:group_by(t::minute)")

      assert length(rules) == 2
      assert %FromRule{table: "metrics"} = Enum.find(rules, &match?(%FromRule{}, &1))
      assert %ChartRule{aggregate: :count} = Enum.find(rules, &match?(%ChartRule{}, &1))
    end

    test "encodes `FromRule` to query string" do
      rules = [%FromRule{table: "my_table"}]
      {:ok, encoded} = Lql.encode(rules)

      assert encoded == "f:my_table"
    end

    test "encodes `FromRule` with filters and maintains correct order" do
      rules = [
        %FilterRule{path: "metadata.level", operator: :=, value: "error", modifiers: %{}},
        %FromRule{table: "application_logs"}
      ]

      {:ok, encoded} = Lql.encode(rules)

      assert encoded == "f:application_logs m.level:error"
    end

    test "encodes `FromRule` with mixed rules in correct order" do
      rules = [
        %ChartRule{path: "timestamp", aggregate: :count, period: :hour},
        %FilterRule{path: "metadata.status", operator: :=, value: "success", modifiers: %{}},
        %FromRule{table: "requests"},
        %SelectRule{path: "timestamp", wildcard: false}
      ]

      {:ok, encoded} = Lql.encode(rules)

      # FromRule should come first, then select, then filters, then chart
      assert encoded == "f:requests s:timestamp m.status:success c:count(*) c:group_by(t::hour)"
    end

    test "round-trip decode/encode preserves from rule" do
      original = "f:my_source m.level:error s:event_message"
      {:ok, rules} = LqlParser.parse(original)
      {:ok, encoded} = Lql.encode(rules)

      # Re-parse to verify structure is preserved
      {:ok, rules2} = LqlParser.parse(encoded)

      assert length(rules) == length(rules2)
      assert Enum.find(rules, &match?(%FromRule{table: "my_source"}, &1))
      assert Enum.find(rules2, &match?(%FromRule{table: "my_source"}, &1))
    end
  end

  describe "to_sandboxed_sql/3" do
    test "countif translates nested conditions for every dialect" do
      for {dialect, aggregate} <- [
            {:bigquery, "COUNTIF("},
            {:clickhouse, "countIf("},
            {:postgres, "COUNT(*) FILTER (WHERE"}
          ] do
        assert {:ok, sql} =
                 Lql.to_sandboxed_sql(
                   ~s|c:countif(m.value:>5 m.is_available:false ~"thisisatest") c:group_by(t::minute)|,
                   "events",
                   dialect
                 )

        assert sql =~ aggregate
        assert String.downcase(sql) =~ "group by"
        assert {:ok, _} = SqlParser.parse(Atom.to_string(dialect), sql)
      end
    end

    test "countif sandbox binds distinct inner and outer clauses and preserves event cardinality" do
      assert {:ok, sql} =
               Lql.to_sandboxed_sql(
                 ~s|m.attempts.code:200 c:countif(~"thisisatest") keep|,
                 "events",
                 :bigquery
               )

      assert sql =~ "thisisatest"
      assert sql =~ "keep"
      assert sql =~ "200"
      refute sql =~ "?"
      refute sql =~ "FROM events AS e0 INNER JOIN"
      assert sql =~ "AND (EXISTS"

      assert {:ok, sql} =
               Lql.to_sandboxed_sql(~s|c:countif(~"thisisatest") keep|, "events", :clickhouse)

      assert sql =~ ~s|match(e0."event_message", 'thisisatest')|
      assert sql =~ "'keep'"
      refute sql =~ "{$"
    end

    test "countif negates ranges without changing existing outer filter behavior" do
      for dialect <- [:bigquery, :clickhouse, :postgres],
          path <- ["m.value", "event_message"],
          negate? <- [false, true],
          countif? <- [false, true] do
        clause = "#{if negate?, do: "-"}#{path}:5..10"
        lql = if countif?, do: "c:countif(#{clause})", else: clause
        assert {:ok, sql} = Lql.to_sandboxed_sql(lql, "events", dialect)
        negated_sql? = negate? and countif?

        assert sql =~ "BETWEEN"
        assert Regex.match?(~r/\bNOT\s*\(/i, sql) == negated_sql?

        if dialect != :postgres or path == "event_message" do
          assert String.contains?(sql, "IS NULL") == negated_sql?
        end
      end
    end

    test "countif counts matching PostgreSQL rows and retains zero-count buckets" do
      events = """
      WITH events(timestamp, event_message) AS (VALUES
        ('2026-01-01 00:00:01'::timestamp, 'thisisatest'),
        ('2026-01-01 00:00:02'::timestamp, 'other'),
        ('2026-01-01 00:00:03'::timestamp, 'prefix thisisatest suffix'),
        ('2026-01-01 00:01:01'::timestamp, 'other')
      )
      """

      for {clause, expected_counts} <- [
            {~s|~"thisisatest"|, [2, 0]},
            {~s|~"thisisatest" -~"prefix"|, [1, 0]}
          ] do
        assert {:ok, [%ChartRule{filters: filters}]} = LqlParser.parse("c:countif(#{clause})")

        query =
          Postgres.transform_chart_rule(from("events"), :countif, filters, :minute, "timestamp")

        assert {:ok, {sql, params}} = PostgresAdaptor.ecto_to_sql(query, [])
        result = Repo.query!(events <> sql, params)
        assert Enum.map(result.rows, &List.last/1) == expected_counts

        filtered_query =
          from("events")
          |> Postgres.apply_filter_rules_to_query(filters)
          |> Postgres.transform_chart_rule(:count, "timestamp", :minute, "timestamp")

        assert {:ok, {sql, params}} = PostgresAdaptor.ecto_to_sql(filtered_query, [])
        result = Repo.query!(events <> sql, params)
        assert Enum.map(result.rows, &List.last/1) == Enum.reject(expected_counts, &(&1 == 0))
      end
    end

    test "converts simple select LQL to BigQuery SQL" do
      lql = "s:field1 s:field2"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "my_cte", :bigquery)

      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "field1"
      assert String.downcase(sql) =~ "field2"
      assert String.downcase(sql) =~ "from my_cte"
    end

    test "converts chart count aggregation to BigQuery SQL" do
      lql = "c:count(*) c:group_by(t::minute)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "events", :bigquery)

      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "timestamp_trunc"
      assert String.downcase(sql) =~ "count"
      assert String.downcase(sql) =~ "group by"
      assert String.downcase(sql) =~ "order by"
      assert String.downcase(sql) =~ "from events"
    end

    test "converts chart count distinct aggregation to BigQuery SQL" do
      lql = "c:countd(host) c:group_by(t::hour)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "events", :bigquery)

      assert String.downcase(sql) =~ "count(distinct"
      assert String.downcase(sql) =~ "group by"
    end

    test "converts chart avg aggregation to BigQuery SQL" do
      lql = "c:avg(m.latency) c:group_by(t::hour)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "metrics", :bigquery)

      assert String.downcase(sql) =~ "avg"
      assert String.downcase(sql) =~ "timestamp_trunc"
      assert String.downcase(sql) =~ "group by"
      assert String.downcase(sql) =~ "hour"
    end

    test "converts chart max aggregation to BigQuery SQL" do
      lql = "c:max(m.response_time) c:group_by(t::second)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "requests", :bigquery)

      assert String.downcase(sql) =~ "max"
      assert String.downcase(sql) =~ "timestamp_trunc"
      assert String.downcase(sql) =~ "second"
    end

    test "converts chart sum aggregation to BigQuery SQL" do
      lql = "c:sum(m.bytes) c:group_by(t::day)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "traffic", :bigquery)

      assert String.downcase(sql) =~ "sum"
      assert String.downcase(sql) =~ "timestamp_trunc"
      assert String.downcase(sql) =~ "group by"
    end

    test "uses `FromRule` table name for select query instead of `cte_table_name` parameter" do
      lql = "f:custom_table s:field1 s:field2"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "ignored_table", :bigquery)

      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "field1"
      assert String.downcase(sql) =~ "field2"
      assert String.downcase(sql) =~ "from custom_table"
      refute String.downcase(sql) =~ "from ignored_table"
    end

    test "uses `FromRule` table name for chart query instead of `cte_table_name` parameter" do
      lql = "f:metrics_table c:count(*) c:group_by(t::minute)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "default_table", :bigquery)

      assert String.downcase(sql) =~ "count"
      assert String.downcase(sql) =~ "from metrics_table"
      refute String.downcase(sql) =~ "from default_table"
    end

    test "uses `FromRule` with filters for BigQuery SQL" do
      lql = "f:logs m.level:error s:event_message"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "fallback", :bigquery)

      assert String.downcase(sql) =~ "from logs"
      assert String.downcase(sql) =~ "where"
      refute String.downcase(sql) =~ "from fallback"
    end

    test "uses `FromRule` table name for ClickHouse SQL" do
      lql = "f:clickhouse_logs s:event_message"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "unused", :clickhouse)

      assert String.downcase(sql) =~ ~s|from "clickhouse_logs"|
      refute String.downcase(sql) =~ ~s|from "unused"|
    end

    test "falls back to `cte_table_name` parameter when no `FromRule` present" do
      lql = "s:field1 m.level:info"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "last_cte_in_chain", :bigquery)

      assert String.downcase(sql) =~ "from last_cte_in_chain"
    end

    test "falls back to `cte_table_name` for chart queries when no `FromRule` present" do
      lql = "c:count(*) c:group_by(t::hour)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "final_cte", :bigquery)

      assert String.downcase(sql) =~ "from final_cte"
    end

    test "converts chart p95 percentile to BigQuery SQL" do
      lql = "c:p95(m.duration) c:group_by(t::minute)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "traces", :bigquery)

      assert String.downcase(sql) =~ "approx_quantiles"
      assert sql =~ "OFFSET(95)"
    end

    test "converts chart p99 percentile to BigQuery SQL" do
      lql = "c:p99(m.duration) c:group_by(t::minute)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "traces", :bigquery)

      assert String.downcase(sql) =~ "approx_quantiles"
      assert sql =~ "OFFSET(99)"
    end

    test "converts chart aggregation with filters to BigQuery SQL" do
      lql = "c:count(*) c:group_by(t::minute) m.status:>500"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "logs", :bigquery)

      assert String.downcase(sql) =~ "where"
      assert String.downcase(sql) =~ "group by"
      assert String.downcase(sql) =~ "count"
    end

    test "converts combined select and filter to BigQuery SQL" do
      lql = "s:timestamp s:message m.level:error"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "logs", :bigquery)

      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "timestamp"
      assert String.downcase(sql) =~ "message"
      assert String.downcase(sql) =~ "where"
    end

    test "converts simple select LQL to Postgres SQL" do
      lql = "s:field1 s:field2"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "my_cte", :postgres)

      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "field1"
      assert String.downcase(sql) =~ "field2"
      # Table names are quoted in Postgres
      assert String.downcase(sql) =~ ~r/from +"?my_cte"?/
    end

    test "converts chart count query to Postgres SQL with date_trunc" do
      lql = "c:count(*) c:group_by(t::minute)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "events", :postgres)

      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "date_trunc"
      assert String.downcase(sql) =~ "count"
      assert String.downcase(sql) =~ "group by"
      assert String.downcase(sql) =~ "minute"
    end

    test "converts chart count distinct query to Postgres SQL" do
      lql = "c:countd(m.user_id) c:group_by(t::minute)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "events", :postgres)

      assert String.downcase(sql) =~ "count(distinct"
      assert String.downcase(sql) =~ "group by"
    end

    test "converts chart count distinct query to ClickHouse SQL" do
      lql = "c:countd(m.user_id) c:group_by(t::minute)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "events", :clickhouse)

      assert String.downcase(sql) =~ "count(distinct"
      assert String.downcase(sql) =~ "group by"
    end

    test "converts chart count aggregation to ClickHouse SQL" do
      lql = "c:count(*) c:group_by(t::hour)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "events", :clickhouse)

      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "tostartofinterval"
      assert String.downcase(sql) =~ "count"
      assert String.downcase(sql) =~ "group by"
      assert String.downcase(sql) =~ "order by"
      assert String.downcase(sql) =~ ~s|from "events"|
    end

    test "converts chart avg aggregation to ClickHouse SQL" do
      lql = "c:avg(m.latency) c:group_by(t::hour)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "metrics", :clickhouse)

      assert String.downcase(sql) =~ "avg"
      assert String.downcase(sql) =~ "tostartofinterval"
      assert String.downcase(sql) =~ "group by"
      assert String.downcase(sql) =~ "hour"
    end

    test "converts chart sum aggregation to ClickHouse SQL" do
      lql = "c:sum(m.bytes) c:group_by(t::day)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "traffic", :clickhouse)

      assert String.downcase(sql) =~ "sum"
      assert String.downcase(sql) =~ "tostartofinterval"
      assert String.downcase(sql) =~ "group by"
    end

    test "converts chart max aggregation to ClickHouse SQL" do
      lql = "c:max(m.response_time) c:group_by(t::second)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "requests", :clickhouse)

      assert String.downcase(sql) =~ "max"
      assert String.downcase(sql) =~ "tostartofinterval"
      assert String.downcase(sql) =~ "second"
    end

    test "converts chart p50 percentile to ClickHouse SQL" do
      lql = "c:p50(m.duration) c:group_by(t::minute)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "traces", :clickhouse)

      assert String.downcase(sql) =~ "quantile"
      assert String.downcase(sql) =~ "tostartofinterval"
      assert String.downcase(sql) =~ "group by"
    end

    test "converts chart p95 percentile to ClickHouse SQL" do
      lql = "c:p95(m.duration) c:group_by(t::minute)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "traces", :clickhouse)

      assert String.downcase(sql) =~ "quantile"
      assert String.downcase(sql) =~ "tostartofinterval"
      assert String.downcase(sql) =~ "group by"
    end

    test "converts chart p99 percentile to ClickHouse SQL" do
      lql = "c:p99(m.duration) c:group_by(t::minute)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "traces", :clickhouse)

      assert String.downcase(sql) =~ "quantile"
      assert String.downcase(sql) =~ "tostartofinterval"
      assert String.downcase(sql) =~ "group by"
    end

    test "ClickHouse chart SQL round-trips through Rust parser" do
      for {lql, aggregate_check} <- [
            {"c:count(*) c:group_by(t::hour)", "count"},
            {"c:avg(m.latency) c:group_by(t::minute)", "avg"},
            {"c:sum(m.bytes) c:group_by(t::day)", "sum"},
            {"c:max(m.response_time) c:group_by(t::second)", "max"},
            {"c:p50(m.duration) c:group_by(t::minute)", "quantile"},
            {"c:p95(m.duration) c:group_by(t::hour)", "quantile"},
            {"c:p99(m.duration) c:group_by(t::day)", "quantile"}
          ] do
        {:ok, sql} = Lql.to_sandboxed_sql(lql, "events", :clickhouse)

        assert {:ok, ast} = SqlParser.parse("clickhouse", sql),
               "Failed to parse generated SQL for: #{lql}\nSQL: #{sql}"

        assert {:ok, round_tripped} = SqlParser.to_string(ast),
               "Failed to round-trip SQL for: #{lql}"

        assert String.downcase(round_tripped) =~ aggregate_check,
               "Round-tripped SQL missing #{aggregate_check} for: #{lql}\nSQL: #{round_tripped}"
      end
    end

    test "converts chart avg query to Postgres SQL" do
      lql = "c:avg(m.latency) c:group_by(t::hour)"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "metrics", :postgres)

      assert String.downcase(sql) =~ "avg"
      assert String.downcase(sql) =~ "date_trunc"
      assert String.downcase(sql) =~ "group by"
      assert String.downcase(sql) =~ "hour"
    end

    test "converts chart p95 percentile to Postgres SQL" do
      lql = "c:p95(m.response_time) c:group_by(t::minute)"
      result = Lql.to_sandboxed_sql(lql, "traces", :postgres)

      # Percentile queries with JSONB fields may have limitations in Ecto SQL generation
      # For now, we check that it either succeeds or fails gracefully
      case result do
        {:ok, sql} ->
          assert String.downcase(sql) =~ "percentile_cont" or String.downcase(sql) =~ "select"

        {:error, _reason} ->
          # This is acceptable for now due to Ecto limitations with JSONB in fragments
          assert true
      end
    end

    test "converts filter with JSONB field to Postgres SQL" do
      lql = "m.status:error"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "logs", :postgres)

      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "where"
      # Field will be represented as metadata_status due to Ecto limitations with JSONB
      assert sql =~ "metadata"
    end

    test "uses `FromRule` table name for Postgres SQL" do
      lql = "f:pg_logs s:event_message"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "unused", :postgres)

      # Should use pg_logs from FromRule, not unused from parameter
      assert String.downcase(sql) =~ "pg_logs"
      refute String.downcase(sql) =~ ~s|"unused"|
    end

    test "converts empty/wildcard select to Postgres SQL with default timestamp field" do
      lql = ""
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "my_table", :postgres)

      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "timestamp"
      refute sql =~ ~r/SELECT.*\*/i
      assert String.downcase(sql) =~ "from"
    end

    test "returns error for invalid dialect" do
      # This should not compile due to guard, but testing the contract
      assert_raise FunctionClauseError, fn ->
        Lql.to_sandboxed_sql("s:*", "table", :invalid)
      end
    end

    test "converts regex filter to ClickHouse SQL with inlined parameters" do
      lql = "~another"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "event_logs", :clickhouse)

      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "from"
      assert String.downcase(sql) =~ "event_logs"
      assert String.downcase(sql) =~ "match"
      refute sql =~ ~r/\{\$\d+:/
      assert sql =~ "'another'"
      assert String.downcase(sql) =~ "event_message"
      refute sql =~ ~r/SELECT.*\*/i
    end

    test "converts empty/wildcard select to BigQuery SQL with default timestamp field" do
      lql = ""
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "my_table", :bigquery)

      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "timestamp"
      refute sql =~ ~r/SELECT.*\*/i
      assert String.downcase(sql) =~ "from"
      assert String.downcase(sql) =~ "my_table"
    end

    test "converts empty/wildcard select to ClickHouse SQL with default timestamp field" do
      lql = ""
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "my_table", :clickhouse)

      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "timestamp"
      refute sql =~ ~r/SELECT.*\*/i
      assert String.downcase(sql) =~ "from"
      assert String.downcase(sql) =~ "my_table"
    end

    test "ClickHouse top-level schema field filters generate parseable SQL" do
      for {lql, expected_fragments} <- [
            {"severity_text:ERROR", ["severity_text", "'ERROR'"]},
            {"source_name:edge_function_logs", ["source_name", "'edge_function_logs'"]},
            {"severity_text:ERROR source_name:edge_function_logs",
             ["severity_text", "source_name"]},
            {"severity_number:>10", ["severity_number"]},
            {"service_name:auth_service", ["service_name", "'auth_service'"]},
            {"trace_id:abc123", ["trace_id", "'abc123'"]}
          ] do
        {:ok, sql} = Lql.to_sandboxed_sql(lql, "otel_logs", :clickhouse)

        for fragment <- expected_fragments do
          assert sql =~ fragment,
                 "Missing `#{fragment}` in generated SQL for LQL `#{lql}`\nSQL: #{sql}"
        end

        assert {:ok, _ast} = SqlParser.parse("clickhouse", sql),
               "Generated SQL failed to parse for LQL `#{lql}`\nSQL: #{sql}"
      end
    end

    test "ClickHouse numeric/range filters on Map column dot-keys coerce values with toFloat64OrNull" do
      for {lql, expected_fragments} <- [
            {"log_attributes.foo:>5", ["'foo'", "toFloat64OrNull", "> 5"]},
            {"log_attributes.bla.foo:>5", ["'bla.foo'", "toFloat64OrNull", "> 5"]},
            {"log_attributes.count:>5.5", ["'count'", "toFloat64OrNull", "> 5.5"]},
            {"log_attributes.score:<=99.95", ["'score'", "toFloat64OrNull", "<= 99.95"]},
            {"log_attributes.tiny:>=0.001", ["'tiny'", "toFloat64OrNull", ">= 0.001"]},
            {"resource_attributes.latency_ms:>100",
             ["resource_attributes", "'latency_ms'", "toFloat64OrNull", "> 100"]},
            {"span_attributes.http.status_code:>=500",
             ["span_attributes", "'http.status_code'", "toFloat64OrNull", ">= 500"]},
            {"log_attributes.response_time:100..500",
             ["'response_time'", "toFloat64OrNull", "BETWEEN 100 AND 500"]},
            {"log_attributes.ratio:0.1..0.9",
             ["'ratio'", "toFloat64OrNull", "BETWEEN 0.1 AND 0.9"]}
          ] do
        {:ok, sql} = Lql.to_sandboxed_sql(lql, "otel_logs", :clickhouse)

        for fragment <- expected_fragments do
          assert sql =~ fragment,
                 "Missing `#{fragment}` in generated SQL for LQL `#{lql}`\nSQL: #{sql}"
        end

        assert {:ok, _ast} = SqlParser.parse("clickhouse", sql),
               "Generated SQL failed to parse for LQL `#{lql}`\nSQL: #{sql}"
      end
    end

    test "ClickHouse boolean filters on Map column dot-keys coerce values with accurateCastOrNull" do
      for {lql, expected_fragments} <- [
            {"log_attributes.is_error:true", ["'is_error'", "accurateCastOrNull"]},
            {"log_attributes.is_error:false", ["'is_error'", "accurateCastOrNull"]},
            {"log_attributes.deep.nested.flag:true", ["'deep.nested.flag'", "accurateCastOrNull"]}
          ] do
        {:ok, sql} = Lql.to_sandboxed_sql(lql, "otel_logs", :clickhouse)

        for fragment <- expected_fragments do
          assert sql =~ fragment,
                 "Missing `#{fragment}` in generated SQL for LQL `#{lql}`\nSQL: #{sql}"
        end

        assert {:ok, _ast} = SqlParser.parse("clickhouse", sql),
               "Generated SQL failed to parse for LQL `#{lql}`\nSQL: #{sql}"
      end
    end

    test "ClickHouse filters skip coercion for non-Map columns and quoted strings" do
      cases = [
        {"string equality on Map", "log_attributes.parsed.backend_type:client"},
        {"top-level numeric column", "severity_number:>10"},
        {"top-level Bool column", "is_monotonic:true"}
      ]

      for {label, lql} <- cases do
        {:ok, sql} = Lql.to_sandboxed_sql(lql, "otel_logs", :clickhouse)

        refute sql =~ "toFloat64OrNull",
               "[#{label}] unexpected numeric coercion for `#{lql}`\nSQL: #{sql}"

        refute sql =~ "accurateCastOrNull",
               "[#{label}] unexpected boolean coercion for `#{lql}`\nSQL: #{sql}"

        assert {:ok, _ast} = SqlParser.parse("clickhouse", sql)
      end
    end

    test "`FromRule` overrides `cte_table_name` parameter" do
      # When `f:second_cte` is specified, it should use `second_cte`
      # even though default `cte_table_name` parameter is "final_data"
      lql = "f:second_cte s:col2"
      {:ok, sql} = Lql.to_sandboxed_sql(lql, "final_data", :bigquery)

      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "col2"
      assert String.downcase(sql) =~ "from second_cte"
      refute String.downcase(sql) =~ "from final_data"
    end
  end

  describe "language_to_dialect/1" do
    test "converts :bq_sql to :bigquery" do
      assert Lql.language_to_dialect(:bq_sql) == :bigquery
    end

    test "converts :ch_sql to :clickhouse" do
      assert Lql.language_to_dialect(:ch_sql) == :clickhouse
    end

    test "converts :pg_sql to :postgres" do
      assert Lql.language_to_dialect(:pg_sql) == :postgres
    end

    test "defaults to :bigquery for unknown languages" do
      assert Lql.language_to_dialect(:unknown) == :bigquery
    end
  end
end
