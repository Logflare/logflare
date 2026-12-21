defmodule Logflare.Logs.SearchOperationsTest do
  use Logflare.DataCase, async: false

  import Ecto.Query
  import Logflare.Utils.Guards
  import Logflare.TestUtils

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Logs.SearchOperation, as: SO
  alias Logflare.Lql
  alias Logflare.Logs.SearchOperations
  alias Logflare.Lql.Parser
  alias Logflare.Lql.Rules.ChartRule
  alias Logflare.Lql.Rules.FilterRule
  alias Logflare.Lql.Rules.SelectRule

  @postgres_search_attrs %{
    source: nil,
    querystring: "",
    query: nil,
    chart_data_shape_id: nil,
    tailing?: false,
    tailing_initial?: nil,
    partition_by: :timestamp,
    type: :events,
    backend_type: :postgres,
    lql_rules: [],
    lql_ts_filters: [],
    lql_meta_and_msg_filters: []
  }

  setup do
    insert(:plan)

    [user: insert(:user)]
  end

  describe "unnesting metadata if present" do
    setup %{user: user} do
      source = insert(:source, user: user, bq_table_id: "1")

      [
        so: %Logflare.Logs.SearchOperation{
          source: source,
          querystring: "SELECT * FROM test",
          chart_data_shape_id: nil,
          tailing?: false,
          type: :events,
          partition_by: :timestamp
        }
      ]
    end

    test "unnest_recommended_fields/1 without metadata.level", %{so: so} do
      so =
        so
        |> SearchOperations.apply_query_defaults()
        |> SearchOperations.apply_select_rules()

      {:ok, {sql, _}} = BigQueryAdaptor.ecto_to_sql(so.query, [])

      refute sql =~ "UNNEST(t0.metadata)"
    end

    test "unnest_recommended_fields/1 with metadata.level", %{so: so} do
      insert(:source_schema,
        source: so.source,
        bigquery_schema: TestUtils.build_bq_schema(%{"metadata" => %{"level" => "value"}})
      )

      TestUtils.retry_assert(fn ->
        Cachex.clear(Logflare.SourceSchemas.Cache)

        so =
          so
          |> SearchOperations.apply_query_defaults()
          |> SearchOperations.apply_select_rules()

        {:ok, {sql, _}} = BigQueryAdaptor.ecto_to_sql(so.query, [])

        assert sql =~ "LEFT OUTER JOIN UNNEST(t0.metadata)"
      end)
    end
  end

  describe "new_event_page/4" do
    setup do
      [
        so: %SO{
          chart_data_shape_id: nil,
          querystring: "",
          partition_by: :timestamp,
          chart_rules: [%ChartRule{period: :minute}],
          tailing?: true
        }
      ]
    end

    test "creates an initial page request for a tailing search", %{so: so} do
      assert {:ok, %{event_page_request: request}} =
               SearchOperations.new_event_page(so, :initial, nil, nil)

      assert request == %{intent: :initial, cursor: nil}
    end

    test "creates a page request from its cursor", %{so: so} do
      cursor = %{id: "event-id", timestamp: 1_769_904_600_000_000}

      requested_at = 1_769_904_700_000_000

      assert {:ok, %{event_page_request: request}} =
               %{so | tailing?: false}
               |> SearchOperations.new_event_page(:next, cursor, 600, requested_at)

      assert request == %{
               intent: :next,
               cursor: cursor,
               window_seconds: 600,
               requested_at: requested_at
             }
    end

    test "returns an invalid request error when a page cursor is missing", %{so: so} do
      for intent <- [:previous, :next] do
        assert {:error, :invalid_request} =
                 %{so | tailing?: false} |> SearchOperations.new_event_page(intent, nil, 600)
      end
    end

    test "returns an invalid request error when a page window is missing", %{so: so} do
      cursor = %{id: "event-id", timestamp: 1_769_904_600_000_000}

      for window_seconds <- [nil, 0] do
        assert {:error, :invalid_request} =
                 SearchOperations.new_event_page(
                   %{so | tailing?: false},
                   :previous,
                   cursor,
                   window_seconds
                 )
      end
    end

    test "returns a tailing error for tailing searches", %{so: so} do
      assert {:error, :tailing} = SearchOperations.new_event_page(so, :previous, nil, nil)
    end
  end

  describe "chart aggregation query generation" do
    setup %{user: user} do
      source = insert(:source, user: user, bq_table_id: "test_table")

      base_so = %SO{
        source: source,
        querystring: "",
        chart_data_shape_id: nil,
        tailing?: false,
        partition_by: :timestamp,
        type: :aggregates,
        lql_ts_filters: [],
        lql_meta_and_msg_filters: []
      }

      [base_so: base_so]
    end

    test "countif keeps nested predicates inside the aggregate and preserves outer filters", %{
      base_so: base_so
    } do
      assert {:ok, [chart, outer]} =
               Parser.parse(~s|c:countif(m.value:>5 m.is_available:false ~"thisisatest") outside|)

      so = %{
        base_so
        | chart_rules: [chart],
          lql_meta_and_msg_filters: [outer],
          query: from(base_so.source.bq_table_id)
      }

      so = SearchOperations.apply_numeric_aggs(so)
      assert {:ok, {sql, params}} = BigQueryAdaptor.ecto_to_sql(so.query, [])

      assert sql =~ "COUNTIF("
      assert sql =~ "t0.metadata"
      assert sql =~ "t0.event_message"
      assert sql =~ "REGEXP_CONTAINS"
      assert sql =~ ") AS value FROM test_table AS t0"
      refute sql =~ "FROM test_table AS t0 INNER JOIN"
      assert sql =~ "WHERE (STRPOS(t0.event_message, ?) > 0)"
      values = Enum.map(params, & &1.parameterValue.value)
      assert Enum.take(values, -4) == [5, false, "thisisatest", "outside"]
    end

    test "countif restricts repeated outer fields without multiplying events", %{base_so: base_so} do
      assert {:ok, [chart, outer]} =
               Parser.parse(~s|m.attempts.code:200 c:countif(~"thisisatest")|)

      so = %{
        base_so
        | chart_rules: [chart],
          lql_meta_and_msg_filters: [outer],
          query: from(base_so.source.bq_table_id)
      }

      so = SearchOperations.apply_numeric_aggs(so)
      assert {:ok, {sql, _params}} = BigQueryAdaptor.ecto_to_sql(so.query, [])
      refute sql =~ "FROM test_table AS t0 INNER JOIN"
      assert sql =~ ~r/WHERE \(exists/i
    end

    test "top-level field aggregation should reference base table, not joined table", %{
      base_so: base_so
    } do
      chart_rule = %ChartRule{
        path: "value",
        aggregate: :max,
        period: :minute,
        value_type: :integer
      }

      nested_filter = %FilterRule{
        path: "attributes.name",
        operator: :"~",
        value: "jose",
        modifiers: %{}
      }

      so = %{
        base_so
        | chart_rules: [chart_rule],
          lql_meta_and_msg_filters: [nested_filter],
          query: from(base_so.source.bq_table_id)
      }

      so = SearchOperations.apply_numeric_aggs(so)
      {:ok, {sql, _}} = BigQueryAdaptor.ecto_to_sql(so.query, [])

      assert sql =~ "MAX(t0.value)"
      refute sql =~ "MAX(f1.value)"
    end

    test "nested field aggregation should reference joined table correctly", %{base_so: base_so} do
      chart_rule = %ChartRule{
        path: "metadata.level",
        aggregate: :count,
        period: :minute,
        value_type: :string
      }

      so = %{base_so | chart_rules: [chart_rule], query: from(base_so.source.bq_table_id)}
      so = SearchOperations.apply_numeric_aggs(so)
      {:ok, {sql, _}} = BigQueryAdaptor.ecto_to_sql(so.query, [])

      assert sql =~ "UNNEST"
      assert sql =~ "COUNT(f1.level)"
    end

    test "text filter with count aggregation on event_message generates only one where clause",
         %{base_so: base_so} do
      text_filter = %FilterRule{
        path: "event_message",
        operator: :string_contains,
        value: "metrics",
        modifiers: %{}
      }

      chart_rule = %ChartRule{
        path: "event_message",
        aggregate: :count,
        period: :hour,
        value_type: :string
      }

      so = %{
        base_so
        | chart_rules: [chart_rule],
          lql_meta_and_msg_filters: [text_filter],
          query: from(base_so.source.bq_table_id)
      }

      so = SearchOperations.apply_numeric_aggs(so)
      {:ok, {sql, _}} = BigQueryAdaptor.ecto_to_sql(so.query, [])

      strpos_matches = Regex.scan(~r/STRPOS\([^,)]*event_message/i, sql)
      assert length(strpos_matches) == 1, "SQL: #{sql}"

      assert [%{params: [{"metrics", :any}]}] = so.query.wheres
    end
  end

  describe "postgres chart aggregation" do
    setup_single_tenant(backend_type: :postgres)

    setup %{user: user} do
      source = insert(:source, user: user)

      base_so =
        @postgres_search_attrs
        |> Map.merge(%{source: source, type: :aggregates})
        |> SO.new()
        |> Map.put(:chart_rules, [%ChartRule{}])

      [base_so: base_so]
    end

    test "chart-path filters are excluded from WHERE clause", %{base_so: base_so} do
      chart_filter = %FilterRule{
        path: "event_message",
        operator: :string_contains,
        value: "metrics",
        modifiers: %{}
      }

      non_chart_filter = %FilterRule{
        path: "metadata.level",
        operator: :=,
        value: "error",
        modifiers: %{}
      }

      chart_rule = %ChartRule{
        path: "event_message",
        aggregate: :count,
        period: :minute,
        value_type: :string
      }

      so = %{
        base_so
        | chart_rules: [chart_rule],
          lql_meta_and_msg_filters: [chart_filter, non_chart_filter],
          query: from("test_table")
      }

      so = SearchOperations.apply_numeric_aggs(so)

      assert length(so.query.wheres) == 1
    end

    test "uses postgres regex syntax for event message filters", %{base_so: base_so} do
      regex_filter = %FilterRule{path: "event_message", operator: :"~", value: "(?i)error"}

      so = %{
        base_so
        | lql_meta_and_msg_filters: [regex_filter],
          query: from("test_table")
      }

      so = SearchOperations.apply_numeric_aggs(so)
      {:ok, {sql, _params}} = PostgresAdaptor.ecto_to_sql(so.query, [])

      assert sql =~ ~s|t0."event_message" ~ $1|
      refute sql =~ "REGEXP_CONTAINS"
    end

    test "generates expected SQL for all aggregate types", %{base_so: base_so} do
      for agg <- [:count, :avg, :sum, :max, :countd, :p50, :p95, :p99] do
        chart_rule = %ChartRule{
          path: "event_message",
          aggregate: agg,
          period: :minute,
          value_type: :string
        }

        so = %{
          base_so
          | chart_rules: [chart_rule],
            query: from("test_table")
        }

        so = SearchOperations.apply_numeric_aggs(so)
        {:ok, {sql, _params}} = PostgresAdaptor.ecto_to_sql(so.query, [])
        sql = String.downcase(sql)

        expected_aggregate_sql =
          case agg do
            :count -> ~s|count(t0."timestamp")|
            :countd -> ~s|count(distinct t0."event_message")|
            :p50 -> ~s|percentile_cont(|
            :p95 -> ~s|percentile_cont(|
            :p99 -> ~s|percentile_cont(|
            _ -> ~s|#{agg}(t0."event_message")|
          end

        assert sql =~ expected_aggregate_sql
      end
    end
  end

  describe "postgres query defaults and rules" do
    setup_single_tenant(backend_type: :postgres)

    setup %{user: user} do
      source = insert(:source, user: user)

      so =
        %{@postgres_search_attrs | source: source}
        |> SO.new()

      [so: so]
    end

    test "apply_query_defaults/1 uses the postgres table name", %{so: so} do
      so = SearchOperations.apply_query_defaults(so)

      {:ok, {sql, params}} = PostgresAdaptor.ecto_to_sql(so.query, [])

      assert sql =~ ~s|FROM "#{PostgresAdaptor.table_name(so.source)}"|
      assert sql =~ ~s|ORDER BY l0."timestamp" DESC|
      assert sql =~ ~s|LIMIT $1|
      assert params == [SearchOperations.default_limit()]
    end

    test "apply_select_rules/1 uses postgres dialect defaults", %{so: so} do
      so =
        so
        |> SearchOperations.apply_query_defaults()
        |> SearchOperations.apply_select_rules()

      {:ok, {sql, _params}} = PostgresAdaptor.ecto_to_sql(so.query, [])

      assert sql =~ ~s|SELECT l0."timestamp", l0."id", l0."event_message"|
    end

    test "apply_filters/1 uses postgres dialect for top-level fields", %{so: so} do
      filter = %FilterRule{
        path: "event_message",
        operator: :=,
        value: "error",
        modifiers: %{}
      }

      so =
        %{so | lql_meta_and_msg_filters: [filter]}
        |> SearchOperations.apply_query_defaults()
        |> SearchOperations.apply_filters()

      {:ok, {sql, params}} = PostgresAdaptor.ecto_to_sql(so.query, [])

      assert sql =~ ~s|l0."event_message"|
      assert params == ["error", SearchOperations.default_limit()]
    end
  end

  describe "apply_local_timestamp_correction/1" do
    test "skips timestamp filters with absolute timestamp origin" do
      value = ~N[2026-03-17 14:47:02]

      so =
        %SO{
          partition_by: :timestamp,
          querystring: "",
          tailing?: false,
          chart_data_shape_id: nil,
          lql_ts_filters: [
            %FilterRule{
              path: "timestamp",
              operator: :>,
              value: value,
              modifiers: %{timestamp_origin: :absolute}
            }
          ],
          search_timezone: "Australia/Brisbane"
        }

      corrected = SearchOperations.apply_local_timestamp_correction(so)

      assert corrected.lql_ts_filters == so.lql_ts_filters
    end

    test "applies the daylight saving offset that is in effect on the filter's date" do
      summer = ~N[2026-07-01 12:00:00]
      winter = ~N[2026-01-15 12:00:00]

      so =
        %SO{
          partition_by: :timestamp,
          querystring: "",
          tailing?: false,
          chart_data_shape_id: nil,
          lql_ts_filters: [
            %FilterRule{path: "timestamp", operator: :>, value: summer, modifiers: %{}},
            %FilterRule{path: "timestamp", operator: :>, value: winter, modifiers: %{}}
          ],
          search_timezone: "America/New_York"
        }

      assert %{lql_ts_filters: [summer_rule, winter_rule]} =
               SearchOperations.apply_local_timestamp_correction(so)

      assert summer_rule.value == ~U[2026-07-01 16:00:00Z]
      assert winter_rule.value == ~U[2026-01-15 17:00:00Z]
    end

    test "shifts a time inside a daylight saving gap forward by the gap length" do
      so =
        %SO{
          partition_by: :timestamp,
          querystring: "",
          tailing?: false,
          chart_data_shape_id: nil,
          lql_ts_filters: [
            %FilterRule{
              path: "timestamp",
              operator: :>,
              value: ~N[2026-03-08 02:30:00],
              modifiers: %{}
            }
          ],
          search_timezone: "America/New_York"
        }

      assert %{lql_ts_filters: [%FilterRule{value: value}]} =
               SearchOperations.apply_local_timestamp_correction(so)

      assert value == ~U[2026-03-08 07:30:00Z]
    end

    test "uses the first occurrence of a time inside a daylight saving overlap" do
      so =
        %SO{
          partition_by: :timestamp,
          querystring: "",
          tailing?: false,
          chart_data_shape_id: nil,
          lql_ts_filters: [
            %FilterRule{
              path: "timestamp",
              operator: :>,
              value: ~N[2026-11-01 01:30:00],
              modifiers: %{}
            }
          ],
          search_timezone: "America/New_York"
        }

      assert %{lql_ts_filters: [%FilterRule{value: value}]} =
               SearchOperations.apply_local_timestamp_correction(so)

      assert value == ~U[2026-11-01 05:30:00Z]
    end

    test "converts range bounds that fall in a gap or an overlap" do
      so =
        %SO{
          partition_by: :timestamp,
          querystring: "",
          tailing?: false,
          chart_data_shape_id: nil,
          lql_ts_filters: [
            %FilterRule{
              path: "timestamp",
              operator: :range,
              value: nil,
              values: [~N[2026-03-08 02:15:00], ~N[2026-03-08 03:15:00]],
              modifiers: %{timestamp_origin: :local}
            }
          ],
          search_timezone: "America/New_York"
        }

      assert %{lql_ts_filters: [%FilterRule{values: values}]} =
               SearchOperations.apply_local_timestamp_correction(so)

      assert values == [~U[2026-03-08 07:15:00Z], ~U[2026-03-08 07:15:00Z]]
    end

    test "keeps the times on both sides of a daylight saving gap unchanged in meaning" do
      so =
        %SO{
          partition_by: :timestamp,
          querystring: "",
          tailing?: false,
          chart_data_shape_id: nil,
          lql_ts_filters: [
            %FilterRule{
              path: "timestamp",
              operator: :>,
              value: ~N[2026-03-08 01:59:59],
              modifiers: %{}
            },
            %FilterRule{
              path: "timestamp",
              operator: :>,
              value: ~N[2026-03-08 03:00:00],
              modifiers: %{}
            }
          ],
          search_timezone: "America/New_York"
        }

      assert %{lql_ts_filters: [before_gap, after_gap]} =
               SearchOperations.apply_local_timestamp_correction(so)

      assert before_gap.value == ~U[2026-03-08 06:59:59Z]
      assert after_gap.value == ~U[2026-03-08 07:00:00Z]
    end

    test "raises a descriptive error for an unknown search timezone" do
      so =
        %SO{
          partition_by: :timestamp,
          querystring: "",
          tailing?: false,
          chart_data_shape_id: nil,
          lql_ts_filters: [
            %FilterRule{
              path: "timestamp",
              operator: :>,
              value: ~N[2026-03-08 02:30:00],
              modifiers: %{}
            }
          ],
          search_timezone: "Not/AZone"
        }

      assert_raise ArgumentError, ~r/cannot convert/, fn ->
        SearchOperations.apply_local_timestamp_correction(so)
      end
    end

    test "shifts local timestamp filters using the search timezone" do
      range_start = ~N[2026-03-17 14:47:02]
      range_end = ~N[2026-03-17 15:47:02]

      so =
        %SO{
          partition_by: :timestamp,
          querystring: "",
          tailing?: false,
          chart_data_shape_id: nil,
          lql_ts_filters: [
            %FilterRule{
              path: "timestamp",
              operator: :range,
              value: nil,
              values: [range_start, range_end],
              modifiers: %{timestamp_origin: :local}
            }
          ],
          search_timezone: "Australia/Brisbane"
        }

      corrected = SearchOperations.apply_local_timestamp_correction(so)

      assert [
               %FilterRule{
                 values: [~U[2026-03-17 04:47:02Z], ~U[2026-03-17 05:47:02Z]]
               }
             ] = corrected.lql_ts_filters
    end

    test "does not shift shorthand timestamp filters" do
      schema = TestUtils.default_bq_schema()

      for {querystring, shorthand} <-
            [
              {"t:last@1hour", "last@1hour"},
              {"t:this@day", "this@day"},
              {"t:yesterday", "yesterday"}
            ] do
        {:ok, lql_rules} = Lql.decode(querystring, schema)
        [timestamp_filter] = Enum.filter(lql_rules, &(&1.path == "timestamp"))

        so =
          %SO{
            partition_by: :timestamp,
            querystring: querystring,
            tailing?: false,
            chart_data_shape_id: nil,
            lql_ts_filters: [timestamp_filter],
            search_timezone: "Australia/Brisbane"
          }

        corrected = SearchOperations.apply_local_timestamp_correction(so)

        assert %FilterRule{
                 operator: :range,
                 shorthand: ^shorthand,
                 modifiers: %{timestamp_origin: :absolute}
               } = timestamp_filter

        assert corrected.lql_ts_filters == so.lql_ts_filters
      end
    end
  end

  describe "postgres timestamp filter rules" do
    setup_single_tenant(backend_type: :postgres)

    setup %{user: user} do
      source = insert(:source, user: user)

      base_so =
        @postgres_search_attrs
        |> Map.merge(%{
          source: source,
          tailing_initial?: false,
          query: from("test_table")
        })
        |> SO.new()

      [base_so: base_so]
    end

    test "events live tail query applies the 10 minute timestamp window", %{base_so: base_so} do
      before_call = DateTime.utc_now()

      so =
        %{base_so | tailing?: true}
        |> SearchOperations.apply_timestamp_filter_rules()

      after_call = DateTime.utc_now()
      [%{params: [{cutoff, _type}]}] = so.query.wheres

      assert DateTime.compare(cutoff, DateTime.add(before_call, -601, :second)) == :gt
      assert DateTime.compare(cutoff, DateTime.add(after_call, -599, :second)) == :lt
    end

    test "events initial tail query applies the default 2 day window", %{base_so: base_so} do
      before_call = DateTime.utc_now()

      so =
        %{base_so | tailing?: true, tailing_initial?: true}
        |> SearchOperations.apply_timestamp_filter_rules()

      after_call = DateTime.utc_now()
      [%{params: [{cutoff, _type}]}] = so.query.wheres

      assert DateTime.compare(cutoff, DateTime.add(before_call, -(2 * 24 * 3600 + 1), :second)) ==
               :gt

      assert DateTime.compare(cutoff, DateTime.add(after_call, -(2 * 24 * 3600 - 1), :second)) ==
               :lt
    end

    test "events explicit timestamp filters use postgres filter rules", %{base_so: base_so} do
      min = ~U[2026-01-29 04:13:48.748909Z]
      max = ~U[2026-01-29 06:13:48.748909Z]

      timestamp_filter = %FilterRule{
        path: "timestamp",
        operator: :range,
        values: [min, max],
        modifiers: %{}
      }

      so =
        %{base_so | lql_ts_filters: [timestamp_filter]}
        |> SearchOperations.apply_timestamp_filter_rules()

      [%{params: params}] = so.query.wheres

      assert [{^min, _}, {^max, _}] = params
    end

    test "aggregate query without filter applys min/max", %{base_so: base_so} do
      chart_rule = %ChartRule{
        path: "timestamp",
        aggregate: :count,
        period: :minute,
        value_type: :datetime
      }

      so =
        %{base_so | type: :aggregates, chart_rules: [chart_rule], query: nil}
        |> SearchOperations.apply_timestamp_filter_rules()

      assert so.query.from.source == {PostgresAdaptor.table_name(base_so.source), nil}
      assert length(so.query.wheres) == 1

      [%{params: params}] = so.query.wheres

      assert [{%DateTime{}, _}, {%DateTime{}, _}] = params
    end

    test "aggregate query uses filters and timestamp", %{base_so: base_so} do
      min = ~U[2026-01-29 04:13:48.748909Z]
      max = ~U[2026-01-29 06:13:48.748909Z]

      chart_rule = %ChartRule{
        path: "timestamp",
        aggregate: :count,
        period: :minute,
        value_type: :datetime
      }

      timestamp_filter = %FilterRule{
        path: "timestamp",
        operator: :range,
        values: [min, max],
        modifiers: %{}
      }

      so =
        %{
          base_so
          | type: :aggregates,
            chart_rules: [chart_rule],
            lql_ts_filters: [timestamp_filter],
            query: nil
        }
        |> SearchOperations.apply_timestamp_filter_rules()

      assert length(so.query.wheres) == 2

      [first_where, second_where] = so.query.wheres

      assert [{^min, _}, {^max, _}] = first_where.params
      assert [{^min, _}, {^max, _}] = second_where.params
    end
  end

  describe "postgres backend adaptor integration" do
    setup_single_tenant(backend_type: :postgres)

    setup %{user: user} do
      Mimic.copy(PostgresAdaptor)

      source = insert(:source, user: user)
      backend = build(:backend, type: :postgres)

      base_so =
        %{@postgres_search_attrs | source: source, query: from("test_table")}
        |> SO.new()

      [backend: backend, base_so: base_so]
    end

    test "do_query/1 uses Postgres backend adaptor and passes through event rows", %{
      backend: backend,
      base_so: base_so
    } do
      timestamp_us = DateTime.to_unix(~U[2026-01-29 05:13:48.748909Z], :microsecond)
      inserted_at_us = DateTime.to_unix(~U[2026-01-29 05:14:48.748909Z], :microsecond)
      seen_at_us = DateTime.to_unix(~U[2026-01-29 05:15:48.748909Z], :microsecond)

      rows = [
        %{
          "event_message" => "postgres event",
          "timestamp" => timestamp_us,
          "inserted_at" => inserted_at_us,
          "log_date" => "2026-01-29",
          "metadata" => %{"level" => "error", "seen_at" => seen_at_us},
          "tags" => ["2026-01-29", inserted_at_us]
        }
      ]

      Backends
      |> expect(:get_default_backend, fn user ->
        assert user.id == base_so.source.user.id
        backend
      end)

      PostgresAdaptor
      |> expect(:execute_query, fn ^backend, %Ecto.Query{} = query, opts ->
        assert opts == [query_type: :search]
        assert %Ecto.Query{} = query

        {:ok, QueryResult.new(rows, %{total_rows: length(rows)})}
      end)

      result_so = SearchOperations.do_query(base_so)

      assert result_so.rows == rows
      refute result_so.error
    end

    test "do_query/1 propagates postgres backend errors", %{backend: backend, base_so: base_so} do
      Backends
      |> expect(:get_default_backend, fn _user -> backend end)

      PostgresAdaptor
      |> expect(:execute_query, fn ^backend, %Ecto.Query{}, [query_type: :search] ->
        raise Postgrex.Error,
          postgres: %{
            code: "26000",
            pg_code: :invalid_sql_statement_name,
            message: "connection refused",
            severity: "ERROR"
          }
      end)

      assert_raise Postgrex.Error, fn ->
        SearchOperations.do_query(base_so)
      end
    end

    test "do_query/1 renames count to value for aggregates and process_query_result/1 adds datetime",
         %{
           backend: backend,
           base_so: base_so
         } do
      unix_timestamp = DateTime.to_unix(~U[2026-01-29 05:13:48.748909Z], :microsecond)

      Backends
      |> expect(:get_default_backend, fn _user -> backend end)

      PostgresAdaptor
      |> expect(:execute_query, fn ^backend, %Ecto.Query{}, [query_type: :search] ->
        rows = [%{"count" => 2, "timestamp" => unix_timestamp}]
        {:ok, QueryResult.new(rows, %{total_rows: length(rows)})}
      end)

      result_so =
        %{base_so | type: :aggregates}
        |> SearchOperations.do_query()
        |> SearchOperations.process_query_result()

      assert result_so.rows == [
               %{
                 "value" => 2,
                 "timestamp" => unix_timestamp,
                 "datetime" => Timex.from_unix(unix_timestamp, :microsecond)
               }
             ]
    end
  end

  describe "put_chart_data_shape_id/1" do
    setup %{user: user} do
      source = insert(:source, user: user, bq_table_id: "test_table")

      insert(:source_schema,
        source: source,
        bigquery_schema:
          TestUtils.build_bq_schema(%{"metadata" => %{"response" => %{"status_code" => 200}}})
      )

      base_so = %SO{
        source: source,
        querystring: "",
        chart_data_shape_id: nil,
        tailing?: false,
        partition_by: :timestamp,
        type: :aggregates
      }

      [base_so: base_so]
    end

    test "sets custom data shape for count timestamp charts", %{base_so: base_so} do
      so = %{
        base_so
        | chart_rules: [
            %ChartRule{
              path: "timestamp",
              aggregate: :count,
              period: :minute,
              value_type: :datetime
            }
          ]
      }

      assert SearchOperations.put_chart_data_shape_id(so).chart_data_shape_id ==
               :cloudflare_status_codes
    end

    test "nil custom data shape for non-count metric charts", %{base_so: base_so} do
      so = %{
        base_so
        | chart_rules: [
            %ChartRule{
              path: "metadata.response.origin_time",
              aggregate: :p99,
              period: :minute,
              value_type: :integer
            }
          ]
      }

      assert SearchOperations.put_chart_data_shape_id(so).chart_data_shape_id == nil
    end
  end

  describe "apply_select_rules/1" do
    setup %{user: user} do
      source = insert(:source, user: user, bq_table_id: "test_table")

      so = %SO{
        source: source,
        querystring: "",
        query: from("test_table"),
        chart_data_shape_id: nil,
        tailing?: false,
        partition_by: :timestamp,
        type: :events,
        lql_rules: [],
        lql_ts_filters: [],
        lql_meta_and_msg_filters: []
      }

      [so: so]
    end

    test "applies default SelectRules to query", %{so: so} do
      so =
        so
        |> SearchOperations.apply_query_defaults()
        |> SearchOperations.apply_select_rules()

      {:ok, {sql, _}} = BigQueryAdaptor.ecto_to_sql(so.query, [])

      assert sql =~ "t0.event_message"
      assert sql =~ "t0.timestamp"
      assert sql =~ "t0.id"
      refute sql =~ "UNNEST"
    end

    test "applies suggested keys as SelectRules to query", %{so: so} do
      source =
        so.source
        |> Ecto.Changeset.change(suggested_keys: "m.request_id, metadata.user_id")
        |> Logflare.Repo.update!()

      # Create schema with the suggested key fields as top-level fields
      insert(:source_schema,
        source: source,
        bigquery_schema:
          TestUtils.build_bq_schema(%{
            "metadata" => %{"request_id" => "req123", "user_id" => 123}
          })
      )

      TestUtils.retry_assert(fn ->
        Cachex.clear(Logflare.SourceSchemas.Cache)

        so =
          %{so | source: source}
          |> SearchOperations.apply_query_defaults()
          |> SearchOperations.apply_select_rules()

        {:ok, {sql, _}} = BigQueryAdaptor.ecto_to_sql(so.query, [])

        # Default fields should be present
        assert sql =~ "t0.event_message"
        assert sql =~ "t0.timestamp"
        assert sql =~ "t0.id"

        # Suggested keys should be selected
        assert sql =~ "request_id"
        assert sql =~ "user_id"
      end)
    end

    test "strips trailing exclamation point when working with `suggested_keys`", %{so: so} do
      source =
        so.source
        |> Ecto.Changeset.change(suggested_keys: "project!")
        |> Logflare.Repo.update!()

      insert(:source_schema,
        source: source,
        bigquery_schema: TestUtils.build_bq_schema(%{"project" => "my-project"})
      )

      TestUtils.retry_assert(fn ->
        Cachex.clear(Logflare.SourceSchemas.Cache)

        schema = TestUtils.build_bq_schema(%{"project" => "my-project"})
        {:ok, lql_rules} = Parser.parse("-project:NULL", schema)

        so =
          %{so | source: source, lql_rules: lql_rules}
          |> SearchOperations.apply_query_defaults()
          |> SearchOperations.apply_select_rules()

        {:ok, {sql, _}} = BigQueryAdaptor.ecto_to_sql(so.query, [])

        assert sql =~ "t0.event_message"
        assert sql =~ "t0.timestamp"
        assert sql =~ "t0.id"

        assert sql =~ "project"
        refute sql =~ "project!"
      end)
    end

    test "applies user rules and default SelectRules to query", %{so: so} do
      user_select_rule = %SelectRule{path: "user_id", wildcard: false}

      so =
        %{so | lql_rules: [user_select_rule]}
        |> SearchOperations.apply_query_defaults()
        |> SearchOperations.apply_select_rules()

      {:ok, {sql, _}} = BigQueryAdaptor.ecto_to_sql(so.query, [])

      assert sql =~ "t0.event_message"
      assert sql =~ "t0.timestamp"
      assert sql =~ "t0.id"
      assert sql =~ "user_id"
      refute sql =~ "UNNEST"
    end
  end

  describe "get_min_max_filter_timestamps/2" do
    setup do
      ts = ~N[2026-01-29 05:13:48.748909]

      ts_filters = [
        %FilterRule{
          path: "timestamp",
          operator: :=,
          value: ts,
          values: nil,
          modifiers: %{}
        }
      ]

      [ts: ts, ts_filters: ts_filters]
    end

    test "handles exact timestamp filter", %{ts: ts, ts_filters: filters} do
      %{min: min_ts, max: max_ts, message: nil} =
        SearchOperations.Helpers.get_min_max_filter_timestamps(filters, :minute)

      assert min_ts == Timex.shift(ts, minutes: -1)
      assert max_ts == Timex.shift(ts, minutes: 1)
    end

    test "returns unbounded interval message for open timestamp", %{
      ts_filters: ts_filters
    } do
      filters = [%{hd(ts_filters) | operator: :>}]

      %{message: message} =
        SearchOperations.Helpers.get_min_max_filter_timestamps(filters, :hour)

      assert message =~ "number of chart ticks is limited"
    end
  end

  describe "intersperse_missing_range_timestamps/4" do
    test "fills the empty buckets between min and max" do
      populated_ts =
        ~N[2026-09-17 12:02:00]
        |> DateTime.from_naive!("Etc/UTC")
        |> DateTime.to_unix(:microsecond)

      aggs = [%{"timestamp" => populated_ts, "datetime" => ~N[2026-09-17 12:02:00], "value" => 7}]

      rows =
        SearchOperations.intersperse_missing_range_timestamps(
          aggs,
          ~N[2026-09-17 12:00:00],
          ~N[2026-09-17 12:04:00],
          :minute
        )

      timestamps = Enum.map(rows, & &1["timestamp"])

      assert length(rows) == 5
      assert timestamps == Enum.sort(timestamps, :desc)
      assert Enum.find(rows, &(&1["timestamp"] == populated_ts))["value"] == 7
      assert Enum.count(rows, &(&1["value"] == 0)) == 4
    end

    test "returns the aggregates when the range is narrower than one chart period" do
      aggs = [%{"timestamp" => 123, "value" => 7}]

      assert SearchOperations.intersperse_missing_range_timestamps(
               aggs,
               ~N[2026-09-17 12:00:10],
               ~N[2026-09-17 12:00:40],
               :minute
             ) == aggs
    end

    test "returns the aggregates when the range is inverted" do
      aggs = [%{"timestamp" => 123, "value" => 7}]

      assert SearchOperations.intersperse_missing_range_timestamps(
               aggs,
               ~N[2026-09-17 13:00:00],
               ~N[2026-09-17 12:00:00],
               :minute
             ) == aggs
    end

    test "returns an empty list when there are no aggregates and the range is invalid" do
      assert SearchOperations.intersperse_missing_range_timestamps(
               [],
               ~N[2026-09-17 12:00:10],
               ~N[2026-09-17 12:00:40],
               :minute
             ) == []
    end

    test "still fills a single second bucket when min and max collapse" do
      rows =
        SearchOperations.intersperse_missing_range_timestamps(
          [],
          ~N[2026-09-17 12:00:10],
          ~N[2026-09-17 12:00:10],
          :second
        )

      refute rows == []
    end
  end

  describe "event page window" do
    @page_cursor_timestamp 1_789_490_000_000_000
    @page_requested_at 1_789_500_000_000_000

    setup %{user: user} do
      source = insert(:source, user: user, bq_table_id: "test_table")
      [source: source]
    end

    defp page_sql(source, intent, ts_filters, window_seconds, requested_at \\ @page_requested_at) do
      cursor = %{id: "cursor-uuid", timestamp: @page_cursor_timestamp}

      so =
        %SO{
          source: source,
          querystring: "",
          query: from("test_table"),
          chart_data_shape_id: nil,
          tailing?: false,
          partition_by: :timestamp,
          type: :events,
          lql_ts_filters: ts_filters,
          lql_meta_and_msg_filters: []
        }
        |> SearchOperations.apply_query_defaults()

      {:ok, so} =
        SearchOperations.new_event_page(so, intent, cursor, window_seconds, requested_at)

      so =
        so
        |> SearchOperations.apply_timestamp_filter_rules()
        |> SearchOperations.apply_cursor()

      {:ok, {sql, params}} = BigQueryAdaptor.ecto_to_sql(so.query, [])
      {sql, Enum.map(params, & &1.parameterValue.value)}
    end

    defp range_filter(min, max) do
      [FilterRule.build(path: "timestamp", operator: :range, values: [min, max])]
    end

    test "a previous page scans one window back from the cursor", %{source: source} do
      ts_filters = range_filter(~N[2026-09-15 10:00:00], ~N[2026-09-15 10:10:00])

      {sql, params} = page_sql(source, :previous, ts_filters, 600)

      assert sql =~ "t0.timestamp >= TIMESTAMP_MICROS(?)"
      assert sql =~ "t0.timestamp <= TIMESTAMP_MICROS(?)"
      assert sql =~ "EXTRACT(DATE FROM t0.timestamp) >= ?"
      assert sql =~ "EXTRACT(DATE FROM t0.timestamp) <= ?"

      assert [min_us, max_us | _] = params
      assert max_us == 1_789_490_000_000_000
      assert max_us - min_us == 600 * 1_000_000
    end

    test "a next page scans one window forward from the cursor", %{source: source} do
      ts_filters = range_filter(~N[2026-09-15 10:00:00], ~N[2026-09-15 10:10:00])

      {_sql, params} = page_sql(source, :next, ts_filters, 600)

      assert [min_us, max_us | _] = params
      assert min_us == 1_789_490_000_000_000
      assert max_us - min_us == 600 * 1_000_000
    end

    test "a next page scans no further than the request time", %{source: source} do
      requested_at = @page_cursor_timestamp + 60 * 1_000_000

      {_sql, params} = page_sql(source, :next, [], 600, requested_at)

      assert [min_us, max_us | _] = params
      assert min_us == @page_cursor_timestamp
      assert max_us == requested_at
    end

    test "a next page from a cursor past the request time scans nothing past the cursor", %{
      source: source
    } do
      requested_at = @page_cursor_timestamp - 60 * 1_000_000

      {_sql, params} = page_sql(source, :next, [], 600, requested_at)

      assert [min_us, max_us | _] = params
      assert min_us == @page_cursor_timestamp
      assert max_us == @page_cursor_timestamp
    end

    test "a page scans the window its request carries, whatever the filter", %{source: source} do
      {_sql, params} = page_sql(source, :previous, [], 120)

      assert [min_us, max_us | _] = params
      assert max_us - min_us == 120 * 1_000_000
    end
  end

  describe "chart_timestamp_range/3" do
    test "covers the default tick count back from now without a timestamp filter" do
      now = ~N[2026-09-15 12:00:00]

      assert SearchOperations.chart_timestamp_range([], :minute, now) ==
               %{min: ~N[2026-09-15 10:00:00], max: now}
    end

    test "keeps a closed range as it is" do
      rules = [
        %FilterRule{
          path: "timestamp",
          operator: :range,
          values: [~N[2026-09-15 10:00:00], ~N[2026-09-15 10:10:00]]
        }
      ]

      assert SearchOperations.chart_timestamp_range(rules, :minute, ~N[2026-09-15 12:00:00]) ==
               %{min: ~N[2026-09-15 10:00:00], max: ~N[2026-09-15 10:10:00]}
    end

    test "keeps a lower bound and stops at now" do
      rules = [%FilterRule{path: "timestamp", operator: :>, value: ~N[2026-09-15 11:30:00]}]

      assert SearchOperations.chart_timestamp_range(rules, :minute, ~N[2026-09-15 12:00:00]) ==
               %{min: ~N[2026-09-15 11:30:00], max: ~N[2026-09-15 12:00:00]}
    end

    test "keeps an upper bound and reaches the open interval length back from it" do
      upper = ~N[2026-09-15 11:30:00]
      rules = [%FilterRule{path: "timestamp", operator: :<, value: upper}]

      assert SearchOperations.chart_timestamp_range(rules, :hour, ~N[2026-09-15 12:00:00]) ==
               %{min: NaiveDateTime.add(upper, -1_000 * 3_600, :second), max: upper}
    end
  end

  describe "backend adaptor integration" do
    setup %{user: user} do
      source = insert(:source, user: user, bq_table_id: "test_table")

      base_so = %SO{
        source: source,
        querystring: "",
        query: from("test_table"),
        chart_data_shape_id: nil,
        tailing?: false,
        partition_by: :timestamp,
        type: :events,
        lql_ts_filters: [],
        lql_meta_and_msg_filters: []
      }

      [base_so: base_so]
    end

    test "do_query/1 fetches the sentinel row but stores canonical page SQL", %{base_so: base_so} do
      base_so = SearchOperations.apply_query_defaults(base_so)

      Mimic.stub(BigQueryAdaptor, :execute_query, fn identifier, query, opts ->
        Process.put(:captured_identifier, identifier)
        Process.put(:captured_query, query)
        Process.put(:captured_opts, opts)

        {:ok,
         QueryResult.new([%{"test" => "data"}], %{
           total_rows: 1,
           query_string: "SELECT * FROM test_table LIMIT ?",
           bq_params: [SearchOperations.default_limit()]
         })}
      end)

      result_so = SearchOperations.do_query(base_so)

      captured_identifier = Process.get(:captured_identifier)
      captured_query = Process.get(:captured_query)
      captured_opts = Process.get(:captured_opts)

      assert {project_id, dataset_id, user_id} = captured_identifier
      assert is_non_empty_binary(project_id)
      assert is_non_empty_binary(dataset_id)
      assert is_integer(user_id)
      assert user_id == base_so.source.user.id
      assert %Ecto.Query{} = captured_query
      assert captured_opts == [query_type: :search]

      assert {:ok, {executed_sql, executed_params}} =
               BigQueryAdaptor.ecto_to_sql(captured_query, [])

      assert executed_sql =~ "LIMIT ?"
      assert List.last(executed_params).parameterValue.value == SearchOperations.default_limit()

      assert result_so.sql_string =~ "LIMIT ?"

      assert List.last(result_so.sql_params).parameterValue.value ==
               SearchOperations.default_limit()

      assert result_so.rows == [%{"test" => "data"}]
      refute result_so.error
    end
  end
end
