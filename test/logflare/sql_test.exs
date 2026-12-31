defmodule Logflare.SqlTest do
  use Logflare.DataCase

  import ExUnit.CaptureLog

  import Logflare.ClickHouseMappedEvents

  alias Logflare.SingleTenant
  alias Logflare.Sql
  alias Logflare.User
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Backends.AdaptorSupervisor
  alias Logflare.Backends.Adaptor.QueryResult

  @logflare_project_id "logflare-project-id"
  @user_project_id "user-project-id"
  @user_dataset_id "user-dataset-id"
  @env "test"

  setup do
    insert(:plan)
    values = Application.get_env(:logflare, Logflare.Google)
    to_put = Keyword.put(values, :project_id, @logflare_project_id)
    Application.put_env(:logflare, Logflare.Google, to_put)

    on_exit(fn ->
      Application.put_env(:logflare, Logflare.Google, values)
    end)
  end

  describe "format/1" do
    test "formats a query" do
      assert {:ok, formatted} = Sql.format("select 1 as id")
      assert formatted =~ "select\n  1 as id"
    end

    test "does not uppercase identifiers that collide with reserved words" do
      assert {:ok, formatted} =
               Sql.format("with logs as (select id from otel_logs) select id from logs")

      assert formatted =~ "logs"
      refute formatted =~ "LOGS"
    end
  end

  describe "extract_table_names/2" do
    test "extracts simple table names" do
      assert {:ok, ["my_table"]} = Sql.extract_table_names("SELECT * FROM my_table")
    end

    test "extracts quoted table names" do
      assert {:ok, ["my.source"]} = Sql.extract_table_names("SELECT * FROM `my.source`")
    end

    test "extracts multiple table names" do
      query = "SELECT * FROM table1 JOIN table2 ON table1.id = table2.id"
      {:ok, names} = Sql.extract_table_names(query)

      assert "table1" in names
      assert "table2" in names
    end

    test "extracts table names from CTE queries" do
      query = """
      WITH cte AS (SELECT * FROM source_table)
      SELECT * FROM cte
      """

      {:ok, names} = Sql.extract_table_names(query)

      assert "source_table" in names
      refute "cte" in names
    end

    test "optionally includes CTE aliases for conservative named-query expansion" do
      query = "WITH cte AS (SELECT * FROM source_table) SELECT * FROM cte"

      assert {:ok, names} = Sql.extract_table_names(query, include_cte_aliases: true)
      assert Enum.sort(names) == ["cte", "source_table"]
    end

    test "returns error for invalid SQL" do
      assert {:error, _} = Sql.extract_table_names("INVALID SQL QUERY!!!")
    end
  end

  describe "bigquery dialect" do
    test "parser can handle struct definitions" do
      user = insert(:user)

      for input <- [
            "select STRUCT(1,2,3)",
            "select STRUCT(\'abc\')",
            "select STRUCT(1, t.str_col)",
            "select STRUCT(str_col AS abc)"
            # Note: empty STRUCT() is not supported in sqlparser 0.39.0
          ] do
        assert {:ok, _v2} = Sql.transform(:bq_sql, input, user)
      end
    end

    test "parser can handle sandboxed CTEs with union all" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")

      # valid CTE queries with UNION ALL
      input = """
      with cte1 as (select a from my_table),
           cte2 as (select b from my_table),
           edge_logs as (select b from my_table),
           postgres_logs as (select b from my_table),
           auth_logs as (select b from my_table)
      select a from cte1
      union all
      select b from cte2
      union all
      \nselect el.id as id from edge_logs as el\nunion all\nselect pgl.id as id from postgres_logs as pgl\nunion all\nselect al.id as id from auth_logs as al
      """

      assert {:ok, _result} = Sql.transform(:bq_sql, input, user)
    end

    test "sandboxed queries keep backslashes and quotes inside consumer strings" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      cte_query = "with src as (select a from my_table) select a from src"

      for {consumer_query, expected} <- [
            {~S|select a from src where a = 'x\\' and a = ' b from other -- '|,
             ~S|a = 'x\\' AND a = ' b from other -- '|},
            {~S|select '\'' as a, '\' b from other -- ' as b from src|,
             ~S|'\'' AS a, '\' b from other -- ' AS b|}
          ] do
        assert {:ok, sql} = Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
        assert sql =~ expected
      end
    end

    test "sandboxed queries keep consumer SQL that serializes unchanged" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      cte_query = "with src as (select a from my_table) select a from src"

      for consumer_query <- [
            ~S|select a from src where regexp_contains(a, r'\d+')|,
            ~S|select -(-2) as b, 1 - -1 as c, 'it''s' as d, '''triple''' as e from src|,
            "select a, 'line one\nline two' as d from src"
          ] do
        assert {:ok, _sql} = Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
      end
    end

    test "sandboxed queries reject raw strings and backtick identifiers that end early for BigQuery" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      cte_query = "with src as (select a from my_table) select a from src"

      for consumer_query <- [
            ~S|select r'x\' as a, ' b from other -- ' as b from src|,
            ~S|select b'x\' as a, ' b from other -- ' as b from src|,
            ~S|select b"x\" as a, " b from other -- " as b from src|,
            ~S|select b'''x\''' as a, ''' b from other -- ''' as b from src|,
            ~S|select r"x\" as a, " b from other -- " as b from src|,
            ~S|select r'''x\\\''' as a from src|
          ] do
        assert {:error, "Raw string and byte literals in BigQuery SQL" <> _} =
                 Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
      end

      for consumer_query <- [
            ~S|select a from src as `x\` join src as ` b from other -- ` on true|,
            ~S|select a as `x\\y` from src|
          ] do
        assert {:error, "Quoted identifiers in BigQuery SQL" <> _} =
                 Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
      end
    end

    test "sandboxed queries keep raw strings and backtick identifiers BigQuery reads the same way" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      cte_query = "with src as (select a from my_table) select a from src"

      for consumer_query <- [
            ~S|select a from src where regexp_contains(a, r'\d+\.\w')|,
            ~S|select r'x\\' as a, r"y" as b, r'''z\'q''' as c from src|,
            "select `a` as `b c` from `src`"
          ] do
        assert {:ok, _sql} = Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
      end
    end

    test "sandboxed queries reject sources referenced outside the first FROM relation" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      insert(:source, user: user, name: "other_table")
      cte_query = "with src as (select a from my_table where a = @project) select a from src"

      for consumer_query <- [
            "select o.a from src s join my_table o on true",
            "select o.a from src s left join other_table o on s.a = o.a",
            "select o.a from src s cross join my_table o",
            "select o.a from (src s join my_table o on true)",
            "select o.a from (my_table o cross join src s)",
            "select a from src where a in (select s.a from src s join my_table o on true)",
            "with c as (select o.a from src s join my_table o on true) select a from c",
            "select x from my_table pivot(count(a) as x for b in ('y'))",
            "select o.a from unnest([1]) as x join my_table o on true"
          ] do
        assert {:error, "Table not found in CTE: (" <> _} =
                 Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
      end

      assert {:error, "Pipe syntax is not supported in sandboxed BigQuery SQL"} =
               Sql.transform(:bq_sql, {cte_query, "from src s |> join my_table o on true"}, user)
    end

    test "sandboxed queries keep consumer CTEs named after sources as CTE references" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      cte_query = "with src as (select a from my_table where a = @project) select a from src"
      consumer_query = "with my_table as (select a from src) select t.a from my_table t"

      assert {:ok, sql} = Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
      assert sql =~ "SELECT t.a FROM my_table t"
      assert length(String.split(sql, "#{user.id}_test.")) == 2
    end

    test "sandboxed queries reject CTE names referenced outside their scope" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      cte_query = "with src as (select a from my_table where a = @project) select a from src"

      for {consumer_query, name} <- [
            {"select a from (with my_table as (select a from src) select a from my_table) join my_table on true",
             "my_table"},
            {"select a from (with x as (select a from src) select a from x), x", "x"},
            {"with y as (select a from src) select a from (select a from y) join (with z as (select a from y) select a from z) on true join z on true",
             "z"}
          ] do
        assert {:error, "Table not found in CTE: (#{name})"} ==
                 Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
      end
    end

    test "sandboxed queries only let a consumer CTE read CTEs declared before it" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      cte_query = "with src as (select a from my_table where a = @project) select a from src"

      for {consumer_query, name} <- [
            {"with x as (select a from x) select a from x", "x"},
            {"with x as (select a from y), y as (select a from src) select a from x", "y"},
            {"select a from (with t as (select a from t) select a from t)", "t"}
          ] do
        assert {:error, "Table not found in CTE: (#{name})"} ==
                 Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
      end

      for consumer_query <- [
            "with y as (select a from src), x as (select a from y) select a from x",
            "with src as (select a from src where a > 0) select a from src",
            "with recursive x as (select a from src union all select a from x) select a from x"
          ] do
        assert {:ok, sql} = Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
        assert length(String.split(sql, "#{user.id}_test.")) == 2
      end
    end

    test "sandboxed queries accept consumer CTEs nested in subqueries" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      cte_query = "with src as (select a from my_table where a = @project) select a from src"

      for consumer_query <- [
            "select a from (with x as (select a from src) select a from x)",
            "with y as (select a from (with x as (select a from src) select a from x)) select a from y",
            "select a from src where a in (with x as (select a from src) select a from x)"
          ] do
        assert {:ok, sql} = Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
        assert length(String.split(sql, "#{user.id}_test.")) == 2
      end
    end

    test "sandboxed queries reject table functions over CTEs and sources" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      cte_query = "with src as (select a from my_table where a = @project) select a from src"

      for consumer_query <- [
            "select a from src join src(1) on true",
            "select a from src join my_table(1) on true",
            "select a from src, table(src)"
          ] do
        assert {:error,
                "Table functions and other non-CTE relations are not allowed in sandboxed BigQuery SQL"} =
                 Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
      end
    end

    test "sandboxed queries keep joins, subqueries and UNNEST over CTEs" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      cte_query = "with src as (select a, b from my_table where a = @project) select a from src"

      for consumer_query <- [
            "select s.a from src s join src t on s.a = t.a",
            "select s.a from src s left join (select a from src) t on s.a = t.a",
            "with c as (select a from src) select c.a from c join src s on c.a = s.a",
            "select a from src where a in (select a from src)",
            "select x from src cross join unnest([1, 2]) as x",
            "select a from src union all select b as a from src",
            "select x from src pivot(count(a) as x for b in ('y'))"
          ] do
        assert {:ok, _sql} = Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
      end
    end

    test "restricted functions are rejected inside another function's arguments" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      cte_query = "with src as (select a from my_table) select a from src"

      for consumer_query <- [
            "select lower(session_user()) as u from src",
            "select concat('x', case when true then session_user() else '' end) as u from src",
            "select count(a) over (partition by lower(session_user())) as n from src"
          ] do
        assert {:error, "Restricted function session_user"} =
                 Sql.transform(:bq_sql, {cte_query, consumer_query}, user)

        assert {:error, "Restricted function session_user"} =
                 Sql.transform(:bq_sql, String.replace(consumer_query, "src", "my_table"), user)
      end

      assert {:ok, _sql} =
               Sql.transform(:bq_sql, {cte_query, "select lower(upper(a)) as b from src"}, user)
    end

    test "sandboxed queries report the parser size limit when the combined query is too large" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      values = Enum.map_join(1..6_000, ", ", &Integer.to_string/1)
      cte_query = "with src as (select a from my_table where a in (#{values})) select a from src"
      consumer_query = "select a from src where a in (#{values})"

      assert {:ok, _sql} = Sql.transform(:bq_sql, {cte_query, "select a from src"}, user)

      assert {:error, "sql parser error: Query is too complex to parse" <> _} =
               Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
    end

    test "parser can handle complex sql" do
      user = insert(:user)

      for input <- [
            "select d[0]",
            "select d[offset(0)]"
          ] do
        assert {:ok, _v2} = Sql.transform(:bq_sql, input, user)
      end
    end

    test "non-BYOB - transforms table names correctly" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_table")
      source_dots = insert(:source, user: user, name: "my.table.name")
      source_other = insert(:source, user: user, name: "other_table")
      table = bq_table_name(source)
      table_other = bq_table_name(source_other)
      table_dots = bq_table_name(source_dots)

      for {input, expected} <- [
            # quoted
            {"select val from `my_table` where `my_table`.val > 5",
             "select val from #{table} where #{table}.val > 5"},
            #  source names with dots
            {"select val from `my.table.name` where `my.table.name`.val > 5",
             "select val from #{table_dots} where #{table_dots}.val > 5"},
            # joins
            {"select a from my_table join other_table as f on a = 123",
             "select a from #{table} join #{table_other} as f on a = 123"},
            # cross join + unnest with no join condition
            {"select a from my_table cross join unnest(my_table.col) as f",
             "select a from #{table} cross join unnest(#{table}.col) as f"},
            #  inner join  + unnest with join condition
            {"select a from my_table join unnest(my_table.col) on true",
             "select a from #{table} join unnest(#{table}.col) on true"},
            # where
            {"select val from my_table where my_table.val > 5",
             "select val from #{table} where #{table}.val > 5"},
            # select named column
            {"select val, my_table.abc from my_table", "select val, #{table}.abc from #{table}"},
            # group by
            {"select val from my_table group by my_table.val",
             "select val from #{table} group by #{table}.val"},
            #  order by
            {"select val from my_table order by my_table.val",
             "select val from #{table} order by #{table}.val"},
            #  CTE
            {"with src as (select n from `my_table`) select n from src",
             "with src as (select n from #{table}) select n from src"},
            # having
            {"select val from my_table group by my_table.abc having count(my_table.id) > 5",
             "select val from #{table} group by #{table}.abc having count(#{table}.id) > 5"},
            # alias
            {"select a from my_table as src where src.b > 5",
             "select a from #{table} as src where src.b > 5"},
            # joins
            {"select a from my_table left join other_table on my_table.d = other_table.e",
             "select a from #{table} left join #{table_other} on #{table}.d = #{table_other}.e"},
            # CTE with union
            {"with abc as (select val from my_table where val > 5) select val from abc union select a from other_table",
             "with abc as (select val from #{table} where val > 5) select val from abc union select a from #{table_other}"},
            # recursive CTE
            {"with src as (select a from my_table union select a from src) select a from src",
             "with src as (select a from #{table} union select a from src) select a from src"},
            # CTE referencing
            {
              "with src as (select a from my_table), abc as (select b from src) select c from abc union select a from src",
              "with src as (select a from #{table}), abc as (select b from src) select c from abc union select a from src"
            },
            # sandboxed queries
            {
              {"with src as (select a from my_table), src2 as (select a from src where a > 5) select c from src",
               "select a, b, c from src2"},
              "with src as (select a from #{table}), src2 as (select a from src where a > 5) select a, b, c from src2"
            },
            # sandboxed queries with order by
            {
              {"with src as (select a from my_table) select c from src",
               "select c from src order by c asc"},
              "with src as (select a from #{table}) select c from src order by c asc"
            },
            # sandboxed query with a derived table (subquery) in the FROM clause
            {
              {"with src as (select a from my_table) select c from src",
               "select c from (select c from src) as sub"},
              "with src as (select a from #{table}) select c from (select c from src) as sub"
            },
            # sandboxed query with UNNEST (a non-table relation) in the FROM clause
            {
              {"with src as (select a from my_table) select c from src",
               "select c from src, unnest(src.col) as f"},
              "with src as (select a from #{table}) select c from src, unnest(src.col) as f"
            },
            # sandboxed CTEs with union all
            {
              {"with cte1 as (select a from my_table), cte2 as (select b from my_table) select a from cte1",
               "select a from cte1 union all select b from cte2"},
              "with cte1 as (select a from #{table}), cte2 as (select b from #{table}) select a from cte1 union all select b from cte2"
            },
            # multiple union alls
            {
              {"with cte1 as (select a from my_table), cte2 as (select b from my_table) select a from cte1",
               "select a from cte1 union all select b from cte2 union all select c from cte2"},
              "with cte1 as (select a from #{table}), cte2 as (select b from #{table}) select a from cte1 union all select b from cte2 union all select c from cte2"
            },
            # handle nested CTEs
            {
              {"with cte1 as (select 'val' as a) select a from cte1",
               "with cte2 as (select 'val' as b) select a, b from cte1, cte2"},
              "with cte1 as (select 'val' as a) (with cte2 as (select 'val' as b) select a, b from cte1, cte2)"
            }
          ] do
        assert {:ok, v2} = Sql.transform(:bq_sql, input, user)
        assert String.downcase(v2) == expected
        assert {:ok, v2} = Sql.transform(:bq_sql, input, user.id)
        assert String.downcase(v2) == expected
      end

      # queries where v1 differs from v2, don't test for equality
      for {input, expected} <- [
            # subquery
            {"select a from (select b from my_table)", "select a from (select b from #{table})"}
          ] do
        assert {:ok, v2} = Sql.transform(:bq_sql, input, user)
        assert String.downcase(v2) == expected
      end
    end

    test "non-BYOB invalid queries" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      insert(:source, user: user, name: "other_table")

      # invalid queries
      for {input, expected} <- [
            # select-into queries are not parsed.
            {"SELECT a FROM a INTO b", "end of statement"},
            {
              {"with src as (select a from my_table) select c from src",
               "select a from src into src"},
              "end of statement"
            },
            # block no wildcard select
            {"select * from a", "restricted wildcard"},
            {"SELECT a.* FROM a", "restricted wildcard"},
            {"SELECT q, a.* FROM a", "restricted wildcard"},
            {"SELECT a FROM (SELECT * FROM a)", "restricted wildcard"},
            {"WITH q AS (SELECT a FROM a) SELECT * FROM q", "restricted wildcard"},
            {"SELECT a FROM a UNION ALL SELECT * FROM b", "restricted wildcard"},
            {
              {"with src as (select a from my_table) select c from src", "select * from src"},
              "restricted wildcard"
            },
            # sandbox: restricted table references not in CTE
            {
              {"with src as (select a from my_table) select c from src",
               "select a from my_table"},
              "Table not found in CTE: (my_table)"
            },
            # sandbox: disallowed table inside a subquery FROM is still caught
            {
              {"with src as (select a from my_table) select c from src",
               "select c from (select a from my_table) as sub"},
              "Table not found in CTE: (my_table)"
            },
            # sandbox: restricted functions
            {"SELECT SESSION_USER()", "Restricted function session_user"},
            {"SELECT EXTERNAL_QUERY('','')", "Restricted function external_query"},
            {
              {"with src as (select a from my_table) select c from src", "select session_user()"},
              "Restricted function session_user"
            },
            {
              {"with src as (select a from my_table) select c from src",
               "select external_query('','')"},
              "Restricted function external_query"
            },
            # block DML
            # https://cloud.google.com/bigquery/docs/reference/standard-sql/dml-syntax
            {
              "insert a (x,y) values ('test', 5)",
              "Only SELECT queries allowed"
            },
            {
              "show policies on \"programs\"",
              "Only SELECT queries allowed"
            },
            {
              "update a set x = 1",
              "Only SELECT queries allowed"
            },
            {
              "delete from a where x = 1",
              "Only SELECT queries allowed"
            },
            {
              "truncate table a",
              "Only SELECT queries allowed"
            },
            {
              "MERGE t USING s ON t.product = s.product
                WHEN MATCHED THEN
                  UPDATE SET quantity = t.quantity + s.quantity
                WHEN NOT MATCHED THEN
                  INSERT (product, quantity) VALUES(product, quantity) ",
              "Only SELECT queries allowed"
            },
            {
              "drop table a",
              "Only SELECT queries allowed"
            },
            {"create schema other_dataset", "Only SELECT queries allowed"},
            {"alter schema `p.other_dataset` set options(description='x')",
             "Only SELECT queries allowed"},
            {"drop function other_dataset.fn", "Only SELECT queries allowed"},
            {"drop procedure other_dataset.p", "Only SELECT queries allowed"},
            {"export data options(uri='gs://bucket/x-*.csv', format='CSV') as select a from my_table",
             "Only SELECT queries allowed"},
            {"begin select a from my_table; end", "Only SELECT queries allowed"},
            {"declare x int64", "Only SELECT queries allowed"},
            {"set @@dataset_id = 'other_dataset'", "Only SELECT queries allowed"},
            {"begin transaction", "Only SELECT queries allowed"},
            {"assert true", "Only SELECT queries allowed"},
            {"raise using message = 'x'", "Only SELECT queries allowed"},
            {"explain select a from my_table", "Only SELECT queries allowed"},
            {{"with src as (select a from my_table) select c from src", "update a set x=2"},
             "Only SELECT queries allowed"},
            {{"with src as (select a from my_table) select c from src", "drop table a"},
             "Only SELECT queries allowed"},
            #  Block multiple queries
            {
              "select a from b; select c from d;",
              "Only singular query allowed"
            },
            {{"with src as (select a from my_table) select c from src",
              "select a from b; select c from d;"}, "Only singular query allowed"},
            {"select datetime() from `light-two-os-directions-test`",
             "can't find source light-two-os-directions-test"},
            {"with src as (select a from unknown_table) select datetime() from my_table",
             "can't find source unknown_table"},
            # cannot query logflare project
            {"select a from `#{@logflare_project_id}.mydataset.mytable`", "can't find source"},
            # fully qualified name that is not a source name should be rejected
            {"select a from `a.b.c`", "can't find source"}
          ] do
        assert {:error, err} = Sql.transform(:bq_sql, input, user)

        assert String.downcase(err) =~ String.downcase(expected),
               "should error with '#{expected}'. input: #{inspect(input)}"
      end
    end

    test "a consumer statement that is not a query is rejected with the query string in metadata" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")

      query = "with src as (select a from my_table) select c from src"

      assert {:error, "Only SELECT queries allowed"} =
               Sql.transform(:bq_sql, {query, "SHOW TABLES"}, user)

      assert Keyword.get(Logger.metadata(), :query_string) == query
    end
  end

  describe "CTE names" do
    test "a CTE name only stands in for a single-part table name" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")

      for query <- [
            "with `other_ds.other_table` as (select 1 as x) select t.x from `other_ds`.`other_table` as t",
            "with `other-project.other_ds.other_table` as (select 1 as x) select t.x from `other-project`.`other_ds`.`other_table` as t",
            "with `other_ds.INFORMATION_SCHEMA.TABLES` as (select 1 as x) select t.x from `other_ds`.INFORMATION_SCHEMA.TABLES as t"
          ] do
        assert {:error, _reason} = Sql.transform(:bq_sql, query, user)
      end
    end

    test "BigQuery CTE names can't contain a dot" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")

      insert(:source, user: user, name: "my.table.name")

      for query <- [
            "with `other_ds.other_table` as (select 1 as x) select x from `other_ds.other_table`",
            "with src as (select a from my_table), `a.b` as (select 1 as x) select a from src",
            "with `my.table.name` as (select 1 as n) select n from my.table.name"
          ] do
        assert {:error, _reason} = Sql.transform(:bq_sql, query, user)
      end

      cte_query = "with src as (select a from my_table) select a from src"

      consumer_query =
        "with `other_ds.other_table` as (select a from src) select a from `other_ds.other_table`"

      assert {:error, _reason} = Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
    end

    test "BigQuery CTE names can't contain escape sequences" do
      user = insert(:user)

      for name <- [~S|other_ds\x2eother_table|, ~S|other_ds\056other_table|, ~S|other_ds\u002et|],
          query <- [
            "with `#{name}` as (select x from `#{name}`) select x from `#{name}`",
            "with `#{name}` as (select 1 as x) select x from `#{name}`"
          ] do
        assert {:error, "Quoted identifiers in BigQuery SQL" <> _} =
                 Sql.transform(:bq_sql, query, user)
      end
    end

    test "CTEs, quoted CTE names and dotted source names keep working" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      dotted = insert(:source, user: user, name: "app.web.logs")

      for query <- [
            "with logs as (select a from my_table) select a from logs",
            "with `logs` as (select a from my_table) select a from `logs`",
            "with logs as (select a from `app.web.logs`) select a from logs"
          ] do
        assert {:ok, transformed} = Sql.transform(:bq_sql, query, user)
        refute transformed =~ "app.web.logs"
      end

      assert {:ok, transformed} = Sql.transform(:bq_sql, "select a from `app.web.logs`", user)
      assert transformed =~ bq_table_name(dotted)

      cte_query = "with src as (select a from my_table) select a from src"
      consumer_query = "with `filtered` as (select a from src) select a from `filtered`"
      assert {:ok, _sql} = Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
    end

    test "a Postgres CTE name only stands in for a single-part table name" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")

      assert {:error, _reason} =
               Sql.transform(
                 :pg_sql,
                 ~s|with "other_schema.other_table" as (select 1 as x) select x from other_schema.other_table|,
                 user
               )

      assert {:ok, _sql} =
               Sql.transform(:pg_sql, "with src as (select 1 as x) select x from src", user)
    end

    test "Postgres CTE names follow the scope and case rules" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")

      for query <- [
            "with other_table as (select a from other_table) select a from other_table",
            "with x as (select a from other_table), other_table as (select 1 as a) select a from x",
            "select a from (with other_table as (select 1 as a) select a from other_table) q, other_table",
            ~s|with "OTHER" as (select 1 as a), x as (select a from OTHER) select a from x|,
            "with other_table as (select 1 as a) select a from other_table('b')"
          ] do
        assert {:error, "can't find source " <> _} = Sql.transform(:pg_sql, query, user)
      end

      for query <- [
            "with my_table as (select a from my_table) select a from my_table",
            "with x as (select a from my_table), y as (select a from x) select a from y",
            ~s|with "Src" as (select a from my_table) select a from "Src"|,
            "with recursive n as (select 1 as a union all select a + 1 from n where a < 3) select a from n",
            "with x as (select a from my_table) select a from (select a from x) q where a in (select a from x)"
          ] do
        assert {:ok, _sql} = Sql.transform(:pg_sql, query, user)
      end
    end

    test "TABLE expressions in a result column are refused like a wildcard" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")

      for language <- [:pg_sql, :bq_sql, :ch_sql],
          query <- [
            "select exists(table my_table) as x",
            "select a from (select exists(table my_table) as a) q"
          ] do
        assert {:error, "restricted wildcard" <> _} = Sql.transform(language, query, user)
      end

      assert {:error, "restricted wildcard" <> _} =
               Sql.transform(:pg_sql, "select array(table my_table) as x", user)

      assert {:ok, _sql} =
               Sql.transform(:pg_sql, "select exists(select a from my_table) as x", user)
    end

    test "Postgres queries only return rows" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")

      assert {:error, "Only SELECT queries allowed"} =
               Sql.transform(:pg_sql, "select a into b from my_table", user)
    end
  end

  describe "BigQuery quoting" do
    test "raw strings, byte strings and quoted names with unsupported backslashes are rejected" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")

      for literal <- [
            ~S|r'x\'|,
            ~S|r"x\"|,
            ~S|r'''x\'''|,
            ~S|r"""x\"""|,
            ~S|b'x\'|,
            ~S|b"x\"|,
            ~S|b'''x\'''|,
            ~S|b"""x\"""|
          ] do
        assert {:error, "Raw string and byte literals in BigQuery SQL" <> _} =
                 Sql.transform(:bq_sql, "select #{literal} as a from my_table", user)
      end

      for query <- [
            ~S|select a as `x\` from my_table|,
            ~S|select t.a from my_table as `x\y`|,
            "select a as `x``y` from my_table"
          ] do
        assert {:error, "Quoted identifiers in BigQuery SQL" <> _} =
                 Sql.transform(:bq_sql, query, user)
      end
    end

    test "literal types that BigQuery doesn't have are rejected" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")

      for literal <- [
            "x'6162'",
            "X'6162'",
            "x'''a'",
            "0x1F",
            "n'abc'",
            "N'abc'",
            "n'''a'",
            "$$abc$$",
            "$t$abc$t$"
          ] do
        assert {:error,
                "X'...', 0x..., N'...' and $$...$$ literals are not supported in BigQuery SQL"} =
                 Sql.transform(:bq_sql, "select #{literal} as a from my_table", user)
      end

      assert {:ok, sql} = Sql.transform(:bq_sql, "select x, n, 'x' as b from my_table", user)
      assert String.starts_with?(sql, "SELECT x, n, 'x' AS b FROM `")
    end

    test "ordinary raw strings, byte strings and quoted names are kept" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")

      for {query, expected} <- [
            {~S|select regexp_contains(a, r'\d+\.\w') as b from my_table|, ~S|R'\d+\.\w'|},
            {~S|select r'x\\' as b from my_table|, ~S|R'x\\'|},
            {~S|select b'ab\x01' as b from my_table|, ~S|B'ab\x01'|},
            {"select `a` as `b c` from `my_table`", "`a` AS `b c`"}
          ] do
        assert {:ok, sql} = Sql.transform(:bq_sql, query, user)
        assert sql =~ expected
      end
    end

    test "strings are written back with the escapes BigQuery expects" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")

      for {literal, expected} <- [
            {~S|'it\'s'|, ~S|'it\'s'|},
            {~S|'it''s'|, ~S|'it\'s'|},
            {~S|'\'x'|, ~S|'\'x'|},
            {~S|'a\'\'b'|, ~S|'a\'\'b'|},
            {~S|'x\\'|, ~S|'x\\'|},
            {~S|'x\\\'y'|, ~S|'x\\\'y'|},
            {~S|'\\d+'|, ~S|'\\d+'|},
            {~S|'a\nb'|, ~S|'a\nb'|},
            {"'a\nb'", ~S|'a\nb'|},
            {~S|"say \"hi\""|, ~S|"say \"hi\""|},
            {~S|"x\\"|, ~S|"x\\"|},
            {~S|"it's"|, ~S|"it's"|},
            {~S|'''a\''' b'''|, ~S|'''a\'\'\' b'''|},
            {~S|'''x\\'''|, ~S|'''x\\'''|},
            {~S|"""x\\"""|, ~S|"""x\\"""|}
          ] do
        assert {:ok, sql} =
                 Sql.transform(:bq_sql, "select #{literal} as b, a from my_table", user)

        assert String.starts_with?(sql, "SELECT #{expected} AS b, a FROM `")
      end
    end

    test "strings inside other clauses are escaped too" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")

      assert {:ok, sql} =
               Sql.transform(
                 :bq_sql,
                 ~S|with c as (select a from my_table where a like 'x\\') select if(a in ('\'y'), 'z\\', '') as b from c|,
                 user
               )

      assert sql =~ ~S|LIKE 'x\\'|
      assert sql =~ ~S|IN ('\'y'), 'z\\', ''|
    end

    test "a query that can't be written back unchanged is rejected" do
      user = insert(:user)
      insert(:source, user: user, name: "my_table")
      query = ~S|select cast(a as my_type('x\\')) as b from my_table|

      assert {:error, "Unsupported query syntax" <> _} = Sql.transform(:bq_sql, query, user)
    end

    test "a source name with a backslash still resolves to its table" do
      user = insert(:user)
      source = insert(:source, user: user, name: ~S|my\source|)

      assert {:ok, sql} = Sql.transform(:bq_sql, ~S|select a from `my\source`|, user)
      assert sql =~ bq_table_name(source)
    end
  end

  describe "ClickHouse quoting" do
    test "strings are written back with their backslashes and quotes" do
      user = insert(:user)

      for {literal, expected} <- [
            {~S|'it\'s'|, ~S|'it''s'|},
            {~S|'it''s'|, ~S|'it''s'|},
            {~S|'a\'\'b'|, ~S|'a\'\'b'|},
            {~S|'x\\'|, ~S|'x\\'|},
            {~S|'x\\\'y'|, ~S|'x\\\'y'|},
            {~S|'\\bword\\b'|, ~S|'\\bword\\b'|},
            {~S|'a\0b'|, ~S|'a\0b'|},
            {"'line one\nline two'", "'line one\nline two'"}
          ] do
        assert {:ok, sql} = Sql.transform(:ch_sql, "select #{literal} as b, 1 as c", user)
        assert sql == "SELECT #{expected} AS b, 1 AS c"
      end
    end

    test "quoted names with unsupported backslashes are rejected" do
      user = insert(:user)

      for query <- [
            ~S|select 1 as `x\`|,
            ~S|select 1 as "x\"|,
            ~S|with `a\nb` as (select 1 as x) select x from `a\nb`|
          ] do
        assert {:error, "Quoted identifiers in ClickHouse SQL" <> _} =
                 Sql.transform(:ch_sql, query, user)
      end
    end

    test "a query that can't be written back unchanged is rejected" do
      user = insert(:user)

      for query <- [
            ~S|select cast(1 as DateTime64(3, 'x\\')) as a|,
            ~S|select cast('x' as Enum('x\\' = 1)) as a|
          ] do
        assert {:error, "Unsupported query syntax" <> _} = Sql.transform(:ch_sql, query, user)
      end
    end

    test "ordinary quoted names, types and dotted source names are kept" do
      user = insert(:user)
      insert(:source, user: user, name: "app.logs")

      for {query, expected} <- [
            {~S|select 1 as `my col`, 2 as "a""b"|, ~S|SELECT 1 AS `my col`, 2 AS "a""b"|},
            {"select cast(1 as DateTime64(3, 'UTC')) as a",
             "SELECT CAST(1 AS DateTime64(3, 'UTC')) AS a"},
            {"select a from `app.logs`", "SELECT a FROM app.logs"},
            {"select `app.logs`.a as b from `app.logs`", "SELECT app.logs.a AS b FROM app.logs"}
          ] do
        assert {:ok, ^expected} = Sql.transform(:ch_sql, query, user)
      end
    end
  end

  describe "Postgres quoting" do
    test "strings and quoted names are written back with their backslashes and quotes" do
      user = insert(:user)

      for {query, expected} <- [
            {~S|select 'it''s' as b, 1 as c|, ~S|SELECT 'it''s' AS b, 1 AS c|},
            {~S|select 'x\''y' as b, 1 as c|, ~S|SELECT 'x\''y' AS b, 1 AS c|},
            {~S|select 'x''''y' as b, 1 as c|, ~S|SELECT 'x''''y' AS b, 1 AS c|},
            {~S|select 'x\' as b, 1 as c|, ~S|SELECT 'x\' AS b, 1 AS c|},
            {~S|select 1 as "x\""y"|, ~S|SELECT 1 AS "x\""y"|}
          ] do
        assert {:ok, ^expected} = Sql.transform(:pg_sql, query, user)
      end
    end

    test "operator names follow the Postgres rules" do
      user = insert(:user)

      assert {:error, "Unsupported query syntax"} =
               Sql.transform(:pg_sql, "select 1 </* 'x' as b", user)

      assert {:ok, "SELECT 1 <-> 2 AS b"} = Sql.transform(:pg_sql, "select 1 <-> 2 as b", user)

      assert {:ok, "SELECT 1 < 2 AS b"} =
               Sql.transform(:pg_sql, "select 1 < /* note */ 2 as b", user)
    end

    test "keywords that Postgres reads as functions aren't table names" do
      user = insert(:user)

      for name <- ["current_user", "CURRENT_CATALOG", "user", "localtime"] do
        cte = ~s|with "#{String.downcase(name)}" as (select 1 as a)|

        assert {:error, "can't find source #{name}"} ==
                 Sql.transform(:pg_sql, "#{cte} select a from #{name} b (a)", user)

        assert {:ok, _sql} =
                 Sql.transform(:pg_sql, ~s|#{cte} select a from "#{String.downcase(name)}"|, user)
      end

      assert {:ok, _sql} =
               Sql.transform(:pg_sql, "with users as (select 1 as a) select a from users", user)
    end

    test "dollar quote tags follow the Postgres rules" do
      user = insert(:user)

      for tag <- ["1a", "1"] do
        assert {:error, "Unsupported query syntax"} =
                 Sql.transform(:pg_sql, "select $#{tag}$ x $#{tag}$ as b", user)
      end

      for tag <- ["", "a1", "_a", "é"] do
        assert {:ok, _sql} =
                 Sql.transform(:pg_sql, "select $#{tag}$ x $#{tag}$ as b", user)
      end

      assert {:ok, "SELECT $1 AS b"} = Sql.transform(:pg_sql, "select $1 as b", user)
    end

    test "functions that run SQL or change state are restricted" do
      user = insert(:user)

      for call <- [
            "ts_stat('a')",
            "ts_rewrite('a'::tsquery, 'b')",
            "pg_catalog.ts_stat('a')",
            "nextval('a')",
            "setval('a', 1)",
            "txid_current()",
            "crosstab('a')",
            "xpath_table('a', 'b', 'c', 'd', 'e')",
            "cursor_to_xmlschema('a', true, true, '')",
            "cron.schedule('a', 'b', 'c')",
            "has_table_privilege('a', 'b')",
            "has_largeobject_privilege('a', 'b')",
            "http_get('a')",
            "set_limit(0.9)",
            "lives_ok('a')",
            "results_eq('a', 'b')",
            "pgmq.send('a', 'b')",
            "pgr_dijkstra('a', 1, 2)",
            "hypopg_create_index('a')",
            "heap_force_kill('a', 'b')",
            "autoprewarm_start_worker()",
            "xslt_process('a', 'b')"
          ] do
        assert {:error, "Restricted function " <> _} =
                 Sql.transform(:pg_sql, "select #{call} as x", user)
      end

      for call <- [
            "to_tsvector('a')",
            "random()",
            "clock_timestamp()",
            "xmlcomment('a')",
            "http_status_class(200)",
            "has_errors('a')",
            "heap_size('a')"
          ] do
        assert {:ok, _sql} = Sql.transform(:pg_sql, "select #{call} as x", user)
      end
    end

    test "translated BigQuery strings keep their backslashes and quotes" do
      for literal <- [~S|'x\\\'y'|, ~S|r"x\'y"|, ~S|"x\\'y"|] do
        assert {:ok, ~S|SELECT 'x\''y' AS b, 1 AS c|} =
                 Sql.translate(:bq_sql, :pg_sql, "select #{literal} as b, 1 as c")
      end
    end

    test "translated names keep their quotes when they need them" do
      for {query, expected} <- [
            {"select 1 as `x y`", ~s|SELECT 1 AS "x y"|},
            {~S|select 1 as `x"y`|, ~S|SELECT 1 AS "x""y"|},
            {"select `x y` from `a.b`", ~s|SELECT (body -> 'x y') AS "x y" FROM "a.b"|},
            {"with q as (select 1 as `x y`) select q.`x y` from q",
             ~s|WITH q AS (SELECT 1 AS "x y") SELECT q."x y" AS "x y" FROM q|},
            {"select a from `a.b`", ~s|SELECT (body -> 'a') AS a FROM "a.b"|},
            {"select 1 as plain_name", "SELECT 1 AS plain_name"}
          ] do
        assert {:ok, ^expected} = Sql.translate(:bq_sql, :pg_sql, query)
      end
    end

    test "byte strings aren't translated" do
      for literal <- ["b'01'", ~s|b"01"|] do
        assert {:error, "Byte strings are not supported"} =
                 Sql.translate(:bq_sql, :pg_sql, "select #{literal} as b")
      end

      assert {:ok, _sql} = Sql.translate(:bq_sql, :pg_sql, "select 'b' as b")
    end
  end

  describe "verify_translated/3" do
    setup do
      token = "9a075489_3eeb_4452_ab70_d661f1b99c64"
      %{original: "select a from `proj.ds.#{token}`", table: "log_events_#{token}"}
    end

    test "accepts the tables of the original query and CTEs", %{original: original, table: table} do
      for {query, prefix} <- [
            {~s|SELECT a FROM "#{table}"|, nil},
            {~s|SELECT a FROM "my_schema"."#{table}"|, "my_schema"},
            {~s|WITH x AS (SELECT a FROM "#{table}") SELECT a FROM x|, nil}
          ] do
        assert {:ok, ^query} = Sql.verify_translated(query, original, prefix)
      end
    end

    test "refuses other tables and statements", %{original: original, table: table} do
      for {query, prefix} <- [
            {"SELECT a FROM other_table", nil},
            {"SELECT a FROM public.other_table", nil},
            {~s|SELECT a FROM "log_events_1b075489_3eeb_4452_ab70_d661f1b99c64"|, nil},
            {~s|SELECT a FROM "#{table}"|, "my_schema"},
            {~s|SELECT a FROM "other_schema"."#{table}"|, "my_schema"},
            {~s|SELECT a FROM "my_schema"."#{table}"|, nil},
            {~s|SELECT EXISTS (TABLE "#{table}") AS a|, nil},
            {~s|SELECT a INTO b FROM "#{table}"|, nil},
            {~s|DELETE FROM "#{table}"|, nil},
            {~s|SELECT a FROM "#{table}"; SELECT 1|, nil},
            {"SELECT pg_read_file('a')", nil}
          ] do
        assert {:error, _reason} = Sql.verify_translated(query, original, prefix)
      end
    end

    test "a sandboxed query can't use the name of a log event table" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_table")
      table = "log_events_#{source.token |> to_string() |> String.replace("-", "_")}"
      upper = String.upcase(table)
      cte_query = "with src as (select a from my_table) select a from src"

      for consumer_query <- [
            "with `#{upper}` as (select 1 as a) select a from #{upper}",
            "with `#{upper}` as (select 1 as a) select a from `#{upper}`",
            "with x as (with `#{table}` as (select 1 as a) select a from `#{table}`) select a from `#{table}`"
          ] do
        with {:ok, original} <- Sql.transform(:bq_sql, {cte_query, consumer_query}, user) do
          assert {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, original)
          assert {:error, _reason} = Sql.verify_translated(translated, original, nil)
        end
      end

      consumer_query = "with x as (select a from src) select a from x"
      assert {:ok, original} = Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
      assert {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, original)
      assert {:ok, sql} = Sql.verify_translated(translated, original, nil)
      assert sql =~ ~s|FROM "#{table}"|
    end

    test "table names are read the same way in both dialects" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_table")
      table = "log_events_#{source.token |> to_string() |> String.replace("-", "_")}"
      cte_query = "with src as (select a from my_table) select a from src"

      for name <- [table, "`#{table}`"] do
        consumer_query =
          "select (with `only` as (select 1 as a) select a from only #{name}) as b"

        assert {:ok, original} = Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
        assert {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, original)
        assert {:error, _reason} = Sql.verify_translated(translated, original, nil)
        assert {:error, _reason} = Sql.verify_translated(translated, original, "my_schema")
      end

      for consumer_query <- [
            "select a from src union all select a from src",
            "with `only` as (select a from src) select a from `only` b",
            "with x as (select 1 as a) select a from x #{table}"
          ] do
        assert {:ok, original} = Sql.transform(:bq_sql, {cte_query, consumer_query}, user)
        assert {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, original)
        assert {:ok, _sql} = Sql.verify_translated(translated, original, nil)
      end
    end

    test "table names are read the same way when the query has joins" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_table")
      table = "log_events_#{source.token |> to_string() |> String.replace("-", "_")}"

      for {join, table_count} <- [
            {"cross join my_table z", 2},
            {"cross join (select count(*) as c from my_table) z", 2},
            {"cross join unnest(array(select id from my_table)) z", 1},
            {"inner join unnest(array(select id from my_table)) z on true", 1},
            {"cross join unnest(t.metadata) z", 1}
          ] do
        cte_query = "with src as (select t.id from my_table t #{join}) select id from src"
        only = "select (with `only` as (select 1 as a) select a from only #{table}) as b from src"

        assert {:ok, original} = Sql.transform(:bq_sql, {cte_query, only}, user)
        assert {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, original)
        assert {:error, _reason} = Sql.verify_translated(translated, original, nil)

        assert {:ok, original} = Sql.transform(:bq_sql, {cte_query, "select id from src"}, user)
        assert {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, original)
        assert {:ok, sql} = Sql.verify_translated(translated, original, nil)
        assert length(String.split(sql, table)) == table_count + 1
      end
    end

    test "a CTE and its reference are matched with the Postgres case rules", %{table: table} do
      name = String.upcase(table)
      original = "with `#{name}` as (select 1 as a) select a from #{name}"

      assert {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, original)

      assert {:error, "can't find source " <> _} =
               Sql.verify_translated(translated, original, nil)
    end
  end

  describe "Bigquery fully qualified" do
    test "able to use fully qualified names in queries" do
      user =
        insert(:user,
          bigquery_project_id: @user_project_id,
          bigquery_dataset_id: @user_dataset_id
        )

      source_abc = insert(:source, user: user, name: "a.b.c")
      source_cxy = insert(:source, user: user, name: "c.x.y")
      source_cxyz = insert(:source, user: user, name: "c.x.y.z")

      for {input, expected} <- [
            # fully qualified names must start with the user's bigquery project
            {"select a from `#{@user_project_id}.#{@user_dataset_id}.mytable`",
             "select a from `#{@user_project_id}`.`#{@user_dataset_id}`.`mytable`"},
            #  source names that look like dataset format
            {"select a from `a.b.c`", "select a from #{bq_table_name(source_abc)}"},
            {"with a as (select b from `c.x.y`) select b from a",
             "with a as (select b from #{bq_table_name(source_cxy)}) select b from a"},
            {"with a as (select b from `c.x.y.z`) select b from a",
             "with a as (select b from #{bq_table_name(source_cxyz)}) select b from a"}
          ] do
        assert Sql.transform(:bq_sql, input, user) |> elem(1) |> String.downcase() == expected
      end
    end

    test "fully qualified names must start with exactly the user's bigquery project" do
      user = insert(:user, bigquery_project_id: "ogflare-project-id")
      own_dataset = User.generate_bq_dataset_id(user)

      for name <- [
            "#{@logflare_project_id}.other_dataset.other_table",
            "#{@logflare_project_id}.region-us.INFORMATION_SCHEMA.SCHEMATA",
            "xogflare-project-id.#{own_dataset}.other_table",
            "ogflare-project-id.#{own_dataset}",
            "ogflare-project-id..other_table"
          ] do
        assert {:error, "can't find source " <> _} =
                 Sql.transform(:bq_sql, "select a from `#{name}`", user)
      end

      for name <- [
            "ogflare-project-id.#{own_dataset}.my_table",
            "ogflare-project-id.#{own_dataset}.INFORMATION_SCHEMA.TABLES"
          ] do
        assert {:ok, _sql} = Sql.transform(:bq_sql, "select a from `#{name}`", user)
      end
    end

    test "fully qualified names in the shared Logflare project are refused when loading the user by id" do
      free_user = insert(:user)
      insert(:source, user: free_user, name: "my_table")
      shared_user = insert(:user, bigquery_project_id: @logflare_project_id)
      byob_user = insert(:user, bigquery_project_id: @user_project_id)
      shared_table = "`#{@logflare_project_id}.999_prod.other_table`"

      for user <- [free_user, shared_user], consistency <- [:cached, :fresh] do
        assert {:error, "can't find source " <> _} =
                 Sql.transform(:bq_sql, "select a from #{shared_table}", user.id,
                   consistency: consistency
                 )
      end

      assert {:ok, _sql} = Sql.transform(:bq_sql, "select a from my_table", free_user.id)

      assert {:ok, _sql} =
               Sql.transform(
                 :bq_sql,
                 "select a from `#{@user_project_id}.#{User.generate_bq_dataset_id(byob_user)}.my_table`",
                 byob_user.id
               )
    end

    test "fully qualified names in the user's project are limited to the user's datasets" do
      user =
        insert(:user,
          bigquery_project_id: @user_project_id,
          bigquery_dataset_id: "logs",
          metadata: %{
            "project_ref" => "abc",
            "bigquery_query_datasets" => [
              "#{@user_project_id}.reports",
              "other-project.archive",
              "archive"
            ]
          }
        )

      for dataset <- ["logs", "reports"] do
        assert {:ok, _sql} =
                 Sql.transform(:bq_sql, "select a from `#{@user_project_id}.#{dataset}.t`", user)
      end

      for name <- [
            "#{@user_project_id}.other.t",
            "#{@user_project_id}.archive.t",
            "other-project.archive.t",
            "#{@user_project_id}.region-us.INFORMATION_SCHEMA.SCHEMATA",
            "#{@user_project_id}.Logs.t"
          ] do
        assert {:error, "can't find source " <> _} =
                 Sql.transform(:bq_sql, "select a from `#{name}`", user)
      end
    end

    test "fully qualified names allow only the user's own dataset without extra datasets" do
      for metadata <- [
            nil,
            %{"project_ref" => "abc"},
            %{"bigquery_query_datasets" => "#{@user_project_id}.reports"},
            %{"bigquery_query_datasets" => ["reports", "other-project.reports"]}
          ] do
        user =
          insert(:user,
            bigquery_project_id: @user_project_id,
            bigquery_dataset_id: "logs",
            metadata: metadata
          )

        assert {:ok, _sql} =
                 Sql.transform(:bq_sql, "select a from `#{@user_project_id}.logs.t`", user)

        assert {:error, "can't find source " <> _} =
                 Sql.transform(:bq_sql, "select a from `#{@user_project_id}.reports.t`", user)
      end
    end

    test "fully qualified names accept a domain-scoped user project" do
      user = insert(:user, bigquery_project_id: "example.com:proj", bigquery_dataset_id: "ds")

      for table <- [
            "`example.com:proj.ds.tbl`",
            "`example.com:proj`.ds.tbl",
            "`example.com:proj`.`ds`.`tbl`"
          ] do
        assert {:ok, _sql} = Sql.transform(:bq_sql, "select a from #{table}", user)
      end

      for table <- ["`example.com:proj.ds`", "`xexample.com:proj.ds.tbl`", "`example.com.ds.tbl`"] do
        assert {:error, "can't find source " <> _} =
                 Sql.transform(:bq_sql, "select a from #{table}", user)
      end
    end

    # This test checks if a source name starting with a logflare project id will # get transformed correctly to the
    # source value this ensures  users cannot access other users' sources.
    test "source name replacement attack check - transform sources that have a fully-qualified name starting with global logflare project id" do
      user = insert(:user)
      source_name = "#{@logflare_project_id}.some.table"
      insert(:source, user: user, name: source_name)
      input = "select a from `#{source_name}`"

      assert {:ok, transformed} = Sql.transform(:bq_sql, input, user)
      refute transformed =~ source_name
    end
  end

  describe "bigquery single tenant - fully qualified name check" do
    @single_tenant_bq_project_id "single-tenant-id"
    TestUtils.setup_single_tenant(
      seed_user: true,
      bigquery_project_id: @single_tenant_bq_project_id
    )

    test "able to transform queries using provided bigquery project id" do
      user = SingleTenant.get_default_user()
      insert(:source, user: user, name: "a.b.c")
      input = " select a from `a.b.c`"

      assert {:ok, transformed} = Sql.transform(:bq_sql, input, user)
      assert transformed =~ @single_tenant_bq_project_id
      refute transformed =~ @logflare_project_id
    end

    test "allow user to set fully-qualified names" do
      user = SingleTenant.get_default_user()
      input = " select a from `#{@single_tenant_bq_project_id}.my_dataset.my_table`"

      assert {:ok, transformed} = Sql.transform(:bq_sql, input, user)
      assert transformed =~ "`#{@single_tenant_bq_project_id}`.`my_dataset`.`my_table`"
      refute transformed =~ @logflare_project_id
    end

    test "fully qualified names in another project ending with the configured id are rejected" do
      user = SingleTenant.get_default_user()
      input = "select a from `other-#{@single_tenant_bq_project_id}.ds.tbl`"

      assert {:error, "can't find source " <> _} = Sql.transform(:bq_sql, input, user)
    end
  end

  describe "clickhouse dialect" do
    test "rejects converter-only native positional parameters in customer SQL" do
      user = insert(:user)
      insert(:source, user: user, name: "my_ch_table")

      for sql <- ["select {$0:String} as v from my_ch_table", "select v from {$0:Identifier}"] do
        assert {:error, _reason} = Sql.transform(:ch_sql, sql, user)
      end

      assert {:error, _reason} =
               Sql.transform(
                 :ch_sql,
                 {"WITH data AS (SELECT a FROM my_ch_table) SELECT a FROM data",
                  "SELECT {$0:String} AS v FROM data"},
                 user
               )
    end

    test "preserves FINAL on a source table" do
      user = insert(:user)
      insert(:source, user: user, name: "my_ch_table")

      assert {:ok, transformed} =
               Sql.transform(:ch_sql, "select a from my_ch_table FINAL where b = 1", user)

      assert transformed =~ ~r/FROM my_ch_table FINAL WHERE/i
    end

    test "preserves ARRAY JOIN on a source table" do
      user = insert(:user)
      insert(:source, user: user, name: "my_ch_table")

      assert {:ok, transformed} =
               Sql.transform(:ch_sql, "select a, x from my_ch_table array join arr as x", user)

      assert transformed =~ ~r/FROM my_ch_table ARRAY JOIN arr AS x/i
    end

    test "parser can handle tuple definitions" do
      user = insert(:user)

      for input <- [
            "select tuple(1,2,3) as foo",
            "select tuple(\'abc\')",
            "select tuple(1, t.str_col) from values(\'str_col String\', (\'hello\'), (\'world\'), (\'test\')) t",
            "SELECT tuple(t.str_col) AS abc from values(\'str_col String\', (\'hello\'), (\'world\'), (\'test\')) t"
          ] do
        assert {:ok, _v2} = Sql.transform(:ch_sql, input, user)
      end
    end

    test "parser can handle complex sql" do
      user = insert(:user)

      for input <- [
            "select d[0]",
            # Array indexing with expressions
            "select arr[1 + 2], arr[length(arr)] from values('arr Array(Int32)', ([10,20,30,40,50]))",
            # Map access with brackets
            "select map_col['key1'], map_col[concat('key', '2')] from (select map('key1', 100, 'key2', 200) as map_col)",
            # Array slicing
            "select arraySlice(arr, 2, 3) as slice_2_to_4, arraySlice(arr, 1, 3) as first_3, arraySlice(arr, 2) as from_2_onwards from values('arr Array(Int32)', ([1,2,3,4,5,6,7]))",
            # Nested access
            "select nested.names[1], nested.values[1] from values('nested Nested(names String, values Int32)', (['john', 'jane'], [25, 30]))"
          ] do
        assert {:ok, _v2} = Sql.transform(:ch_sql, input, user)
      end
    end

    test "parser can handle sandboxed CTEs with union all" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_ch_table")
      backend = insert(:backend, type: :clickhouse, user: user, sources: [source])
      _backend = backend

      # valid CTE queries with UNION ALL
      input = """
      with cte1 as (select a from my_ch_table),
           cte2 as (select b from my_ch_table),
           edge_logs as (select b from my_ch_table),
           postgres_logs as (select b from my_ch_table),
           auth_logs as (select b from my_ch_table)
      select a from cte1
      union all
      select b from cte2
      union all
      \nselect el.id as id from edge_logs as el\nunion all\nselect pgl.id as id from postgres_logs as pgl\nunion all\nselect al.id as id from auth_logs as al
      """

      assert {:ok, _result} = Sql.transform(:ch_sql, input, user)
    end

    test "can extract out parameter names in the SQL string" do
      for {input, output} <- [
            {"select event_message, JSONExtractString(body, 'metadata.custom_user_data.company') AS company, timestamp FROM foo.ch WHERE company = @company",
             ["company"]},
            {"select @a from old", ["a"]}
          ] do
        assert {:ok, ^output} = Sql.parameters(input, dialect: "clickhouse")
      end
    end

    test "parameters positions are extracted" do
      ch_query =
        "select event_message, JSONExtractString(body, 'metadata.custom_user_data.company') AS company, timestamp FROM foo.ch WHERE company = @company"

      assert {:ok, %{1 => "company"}} = Sql.parameter_positions(ch_query, dialect: "clickhouse")
    end

    test "sandboxed queries work with simple CTEs" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_ch_table")
      backend = insert(:backend, type: :clickhouse, user: user, sources: [source])
      _backend = backend

      cte_query = "with src as (select a from my_ch_table) select a from src"
      consumer_query = "select a from src where a > 5"

      assert {:ok, result} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      assert String.downcase(result) =~ "with src as"
      assert String.downcase(result) =~ "select a from src where a > 5"
    end

    test "sandboxed ClickHouse joins keep exposed CTE names even when a source has the same name" do
      user = insert(:user)
      insert(:source, user: user, name: "src")

      cte_query = "WITH src AS (SELECT 1 AS a), extra AS (SELECT 2 AS a) SELECT a FROM src"
      consumer_query = ~S|SELECT "src".a FROM "src" CROSS JOIN extra WHERE "src".a IN (1, 2)|

      assert {:ok, sql} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      assert String.downcase(sql) =~ String.downcase(consumer_query)
    end

    test "sandboxed ClickHouse queries parenthesize bare current_timestamp without changing columns" do
      user = insert(:user)

      cte_query =
        ~S|WITH src AS (SELECT 1 AS "current_timestamp") SELECT "current_timestamp" FROM src|

      consumer_query =
        ~S|SELECT CURRENT_TIMESTAMP AS clock, "current_timestamp" AS stored_value FROM src|

      assert {:ok, sql} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      assert sql =~ ~S|SELECT CURRENT_TIMESTAMP() AS clock, "current_timestamp" AS stored_value|
    end

    test "sandboxed ClickHouse queries preserve ARRAY JOIN and scoped IN forms" do
      user = insert(:user)

      cte_query = """
      WITH src AS (SELECT map('one', 1, 'two', 2) AS attrs),
           allowed_keys AS (SELECT 'two' AS k)
      SELECT attrs FROM src
      """

      for {condition, expected_condition} <- [
            {"k IN allowed_keys", "k IN (allowed_keys)"},
            {"in(k, allowed_keys)", "in(k, allowed_keys)"}
          ] do
        consumer_query = "SELECT k FROM src ARRAY JOIN mapKeys(attrs) AS k WHERE #{condition}"

        assert {:ok, sql} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
        assert sql =~ "ARRAY JOIN mapKeys(attrs) AS k WHERE #{expected_condition}"
      end
    end

    test "sandboxed queries with order by" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_ch_table")
      backend = insert(:backend, type: :clickhouse, user: user, sources: [source])
      _backend = backend

      cte_query = "with src as (select a from my_ch_table) select a from src"
      consumer_query = "select a from src order by a desc"

      assert {:ok, result} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      assert String.downcase(result) =~ "with src as"
      assert String.downcase(result) =~ "order by a desc"
    end

    test "sandboxed queries with union all" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_ch_table")
      backend = insert(:backend, type: :clickhouse, user: user, sources: [source])
      _backend = backend

      cte_query = """
      with cte1 as (select a from my_ch_table),
           cte2 as (select b from my_ch_table)
      select a from cte1
      """

      consumer_query = "select a from cte1 union all select b from cte2"

      assert {:ok, result} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      assert String.downcase(result) =~ "union all"
      assert String.downcase(result) =~ "select a from cte1"
      assert String.downcase(result) =~ "select b from cte2"
    end

    test "sandboxed queries apply LQL filters on ClickHouse top-level schema fields" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_ch_table")
      _backend = insert(:backend, type: :clickhouse, user: user, sources: [source])

      cte_query =
        "with src as (select timestamp, severity_text, source_name from my_ch_table) select timestamp, severity_text, source_name from src"

      cases = [
        {"severity_text:ERROR", "'ERROR'", :filter_only},
        {"source_name:edge_function_logs", "'edge_function_logs'", :filter_only},
        {"c:count(*) c:group_by(t::minute) severity_text:ERROR", "'ERROR'", :chart},
        {"c:count(*) c:group_by(t::hour) source_name:edge_function_logs", "'edge_function_logs'",
         :chart},
        {"c:count(*) c:group_by(t::minute) severity_text:ERROR source_name:edge_function_logs",
         "'edge_function_logs'", :chart}
      ]

      for {lql, expected_value_literal, shape} <- cases do
        {:ok, consumer_sql} = Logflare.Lql.to_sandboxed_sql(lql, "src", :clickhouse)

        assert {:ok, result} = Sql.transform(:ch_sql, {cte_query, consumer_sql}, user),
               "Sql.transform failed for LQL: #{lql}\nConsumer SQL: #{consumer_sql}"

        assert String.downcase(result) =~ "with src as"
        assert String.downcase(result) =~ "where"

        assert result =~ expected_value_literal,
               "Missing #{expected_value_literal} in transformed result for LQL: #{lql}\nResult: #{result}"

        if shape == :chart do
          assert String.downcase(result) =~ "group by",
                 "Missing GROUP BY in transformed chart result for LQL: #{lql}\nResult: #{result}"
        end
      end
    end

    test "sandboxed queries preserve Map column coercion for ClickHouse LQL filters" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_ch_table")
      _backend = insert(:backend, type: :clickhouse, user: user, sources: [source])

      cte_query =
        "with src as (select timestamp, event_message, log_attributes from my_ch_table) select timestamp, event_message, log_attributes from src"

      cases = [
        {"log_attributes.response_time:>100", ["'response_time'", "toFloat64OrNull", "> 100"]},
        {"log_attributes.response_time:100..500",
         ["'response_time'", "toFloat64OrNull", "BETWEEN 100 AND 500"]},
        {"log_attributes.ratio:>0.75", ["'ratio'", "toFloat64OrNull", "> 0.75"]},
        {"log_attributes.ratio:0.1..0.5", ["'ratio'", "toFloat64OrNull", "BETWEEN 0.1 AND 0.5"]},
        {"log_attributes.bla.foo:>=5", ["'bla.foo'", "toFloat64OrNull", ">= 5"]},
        {"log_attributes.is_error:true", ["'is_error'", "accurateCastOrNull"]},
        {"log_attributes.is_error:false", ["'is_error'", "accurateCastOrNull"]},
        {"log_attributes.deep.nested.flag:true", ["'deep.nested.flag'", "accurateCastOrNull"]}
      ]

      for {lql, expected_fragments} <- cases do
        {:ok, consumer_sql} = Logflare.Lql.to_sandboxed_sql(lql, "src", :clickhouse)

        assert {:ok, result} = Sql.transform(:ch_sql, {cte_query, consumer_sql}, user),
               "Sql.transform failed for LQL: #{lql}\nConsumer SQL: #{consumer_sql}"

        assert String.downcase(result) =~ "with src as"
        assert String.downcase(result) =~ "where"

        for fragment <- expected_fragments do
          assert result =~ fragment,
                 "Missing `#{fragment}` in transformed result for LQL: #{lql}\nResult: #{result}"
        end
      end
    end

    test "sandboxed queries cannot access sources/tables outside of CTE scope" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_ch_table")
      other_source = insert(:source, user: user, name: "other_ch_table")

      # setup local clickhouse for e2e test
      {source, backend} = setup_clickhouse_test(source: source, user: user)

      {:ok, _pid} = ClickHouseAdaptor.start_link(backend)
      assert :ok = ClickHouseAdaptor.provision_ingest_tables(backend)

      log_events = [
        build_mapped_log_event(
          source: source,
          message: "Test message 1",
          body: %{"metadata" => %{"value" => 10}}
        ),
        build_mapped_log_event(
          source: source,
          message: "Test message 2",
          body: %{"metadata" => %{"value" => 20}}
        )
      ]

      assert :ok = ClickHouseAdaptor.insert_log_events(backend, log_events, :log)

      Process.sleep(200)

      table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

      cte_query =
        "with src as (select event_message from #{table_name}) select event_message from src"

      consumer_query = "select event_message from src"

      assert {:ok, transformed} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)

      assert {:ok, %QueryResult{rows: results}} =
               ClickHouseAdaptor.execute_query(backend, transformed, [])

      assert length(results) == 2

      # cannot access the source table directly
      consumer_query_accessing_table = "select event_message from #{table_name}"

      assert {:error, err} =
               Sql.transform(:ch_sql, {cte_query, consumer_query_accessing_table}, user)

      assert String.downcase(err) =~ "table not found in cte"

      # cannot access another known source that exists but is not in the CTE
      consumer_query_accessing_other_source = "select event_message from #{other_source.name}"

      assert {:error, err} =
               Sql.transform(:ch_sql, {cte_query, consumer_query_accessing_other_source}, user)

      assert String.downcase(err) =~ "table not found in cte"
    end

    test "sandboxed LQL chart queries transform correctly through full pipeline" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_ch_table")
      _backend = insert(:backend, type: :clickhouse, user: user, sources: [source])

      cte_query = "with src as (select timestamp from my_ch_table) select timestamp from src"

      for {lql, expected_fragment} <- [
            {"c:count(*) c:group_by(t::hour)", "count"},
            {"c:count(*) c:group_by(t::minute)", "count"},
            {"c:count(*) c:group_by(t::second)", "count"},
            {"c:count(*) c:group_by(t::day)", "count"},
            {"c:avg(m.latency) c:group_by(t::minute)", "avg"},
            {"c:sum(m.bytes) c:group_by(t::day)", "sum"},
            {"c:max(m.response_time) c:group_by(t::second)", "max"},
            {"c:p50(m.duration) c:group_by(t::minute)", "quantile"},
            {"c:p95(m.duration) c:group_by(t::hour)", "quantile"},
            {"c:p99(m.duration) c:group_by(t::day)", "quantile"}
          ] do
        {:ok, consumer_sql} = Logflare.Lql.to_sandboxed_sql(lql, "src", :clickhouse)

        assert {:ok, result} = Sql.transform(:ch_sql, {cte_query, consumer_sql}, user),
               "Sql.transform failed for LQL: #{lql}\nConsumer SQL: #{consumer_sql}"

        assert String.downcase(result) =~ "with src as",
               "Missing CTE in transformed result for: #{lql}\nResult: #{result}"

        assert String.downcase(result) =~ expected_fragment,
               "Missing #{expected_fragment} in transformed result for: #{lql}\nResult: #{result}"

        assert String.downcase(result) =~ "group by",
               "Missing GROUP BY in transformed result for: #{lql}\nResult: #{result}"

        assert String.downcase(result) =~ "order by",
               "Missing ORDER BY in transformed result for: #{lql}\nResult: #{result}"
      end
    end

    test "sandboxed queries reject table references not in CTE" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_ch_table")
      backend = insert(:backend, type: :clickhouse, user: user, sources: [source])
      _backend = backend

      cte_query = "with src as (select a from my_ch_table) select a from src"
      consumer_query = "select a from my_ch_table"

      assert {:error, err} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      assert String.downcase(err) =~ "table not found in cte"
    end

    test "sandboxed ClickHouse SQL rejects quote delimiters and backslashes in quoted identifiers" do
      user = insert(:user)
      cte_query = "WITH src AS (SELECT 1 AS a) SELECT a FROM src"

      for consumer_query <- [
            ~S(SELECT a AS `display\label` FROM src),
            ~S(SELECT a AS "display\label" FROM src),
            ~S(SELECT a AS `display``label` FROM src),
            ~S(SELECT a FROM src AS "table""label"),
            ~S|SELECT a FROM (SELECT a, a AS `display\label` FROM src)|
          ] do
        assert {:error, "Quoted identifiers in sandboxed ClickHouse SQL" <> _} =
                 Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      end
    end

    test "sandboxed ClickHouse SQL names unsupported clauses and shadowed CTEs in its errors" do
      user = insert(:user)
      cte_query = "WITH src AS (SELECT 1 AS a) SELECT a FROM src"

      for {consumer_query, message} <- [
            {"SELECT a FROM src FORMAT JSON",
             "Unsupported FORMAT clause in sandboxed ClickHouse SQL"},
            {"SELECT a INTO t FROM src", "Unsupported INTO clause in sandboxed ClickHouse SQL"},
            {"SELECT a FROM src FOR UPDATE",
             "Unsupported locking clause in sandboxed ClickHouse SQL"},
            {"WITH src AS (SELECT 2 AS a) SELECT a FROM src",
             "CTE src shadows an existing CTE in sandboxed ClickHouse SQL"}
          ] do
        assert {:error, ^message} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      end
    end

    test "sandboxed ClickHouse SQL rejects string values the formatter cannot preserve" do
      user = insert(:user)
      cte_query = "WITH src AS (SELECT 1 AS a) SELECT a FROM src"

      for consumer_query <- [
            ~S(SELECT 'workspace\\folder' AS label FROM src),
            ~S(SELECT 'O''''Reilly' AS label FROM src),
            ~S(SELECT 'before\0after' AS label FROM src)
          ] do
        assert {:error, "String literals in sandboxed ClickHouse SQL" <> _} =
                 Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      end

      assert {:error, "Unsupported string literal syntax in sandboxed ClickHouse SQL"} =
               Sql.transform(
                 :ch_sql,
                 {cte_query, "SELECT N'ordinary text' AS label FROM src"},
                 user
               )
    end

    test "sandboxed ClickHouse SQL keeps negation and multi-line strings that serialize unchanged" do
      user = insert(:user)
      cte_query = "WITH src AS (SELECT 1 AS a) SELECT a FROM src"
      consumer_query = "SELECT -(-2) AS b, 1 - -1 AS c, 'line one\nline two' AS d FROM src"

      assert {:ok, sql} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      assert sql =~ "'line one\nline two'"
    end

    test "ClickHouse quoting restrictions apply to the endpoint CTE only when sandboxing" do
      user = insert(:user)
      cte_query = "WITH 'src' AS (SELECT 1 AS label) SELECT label FROM src"

      assert {:ok, _sql} = Sql.transform(:ch_sql, cte_query, user)

      assert {:error, "Unsupported identifier quote style" <> _} =
               Sql.transform(:ch_sql, {cte_query, "SELECT label FROM src"}, user)
    end

    test "sandboxed ClickHouse SQL still accepts ordinary quoted identifiers and string literals" do
      user = insert(:user)
      cte_query = "WITH src AS (SELECT 1 AS a) SELECT a FROM src"

      consumer_query =
        ~S(SELECT a AS "display name", a AS `output label`, 'O''Reilly' AS label FROM src)

      assert {:ok, sql} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      assert sql =~ ~S(AS "display name")
      assert sql =~ ~S(AS `output label`)
      assert sql =~ "'O''Reilly'"
    end

    test "sandboxed queries reject wildcards" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_ch_table")
      backend = insert(:backend, type: :clickhouse, user: user, sources: [source])
      _backend = backend

      cte_query = "with src as (select a from my_ch_table) select a from src"
      consumer_query = "select * from src"

      assert {:error, err} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      assert String.downcase(err) =~ "restricted wildcard"
    end

    test "sandboxed queries reject DML operations" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_ch_table")
      backend = insert(:backend, type: :clickhouse, user: user, sources: [source])
      _backend = backend

      cte_query = "with src as (select a from my_ch_table) select a from src"
      consumer_query = "delete from src where a = 1"

      assert {:error, err} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      assert String.downcase(err) =~ "only select queries allowed"
    end

    test "rejects restricted functions" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_ch_table")
      backend = insert(:backend, type: :clickhouse, user: user, sources: [source])
      _backend = backend

      restricted_functions = [
        {"file", "select col1 from file('/etc/passwd', 'CSV')"},
        {"url", "select col1 from url('http://example.com/data.csv', 'CSV')"},
        {"s3", "select col1 from s3('s3://bucket/file.csv', 'CSV')"},
        {"remote", "select col1 from remote('localhost', 'default', 'table')"},
        {"mysql", "select col1 from mysql('localhost:3306', 'db', 'table', 'user', 'pass')"},
        {"currentuser", "select currentUser()"}
      ]

      for {function_name, query} <- restricted_functions do
        assert {:error, err} = Sql.transform(:ch_sql, query, user)
        assert String.downcase(err) =~ "restricted function #{function_name}"
      end
    end

    test "rejects restricted functions in sandboxed queries" do
      user = insert(:user)
      source = insert(:source, user: user, name: "my_ch_table")
      backend = insert(:backend, type: :clickhouse, user: user, sources: [source])
      _backend = backend

      cte_query = "with src as (select a from my_ch_table) select a from src"

      restricted_queries = [
        {"url", "select col1 from url('http://example.com/data.csv', 'CSV')"},
        {"s3", "select col1 from s3('s3://bucket/file.csv', 'CSV')"},
        {"currentuser", "select currentUser()"}
      ]

      for {function_name, consumer_query} <- restricted_queries do
        assert {:error, err} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
        assert String.downcase(err) =~ "restricted function #{function_name}"
      end
    end

    test "allows allowlisted query-level settings" do
      user = insert(:user)
      _source = insert(:source, user: user, name: "my_ch_table")

      allowed_settings =
        ~w(
          distributed_index_analysis
          enable_multiple_prewhere_read_steps
          enable_parallel_replicas
          force_primary_key
          max_parallel_replicas
          optimize_read_in_order
          query_plan_direct_read_from_text_index
          use_skip_indexes
          use_skip_indexes_for_disjunctions
        )

      for setting <- allowed_settings do
        query = "select a from my_ch_table SETTINGS #{setting} = 1"
        assert {:ok, _transformed} = Sql.transform(:ch_sql, query, user)
      end
    end

    test "rejects disallowed query-level settings" do
      user = insert(:user)
      _source = insert(:source, user: user, name: "my_ch_table")

      query = "select a from my_ch_table SETTINGS allow_introspection_functions = 1"

      assert {:error, err} = Sql.transform(:ch_sql, query, user)
      assert String.downcase(err) =~ "restricted setting allow_introspection_functions"
    end

    test "rejects disallowed query-level settings in sandboxed queries" do
      user = insert(:user)
      _source = insert(:source, user: user, name: "my_ch_table")

      cte_query = "with src as (select a from my_ch_table) select a from src"
      consumer_query = "select a from src SETTINGS allow_introspection_functions = 1"

      assert {:error, err} = Sql.transform(:ch_sql, {cte_query, consumer_query}, user)
      assert String.downcase(err) =~ "restricted setting allow_introspection_functions"
    end
  end

  test "sources/2 creates a source mapping present for sources present in the query" do
    user = insert(:user)
    source = insert(:source, user: user, name: "my_table")
    other_source = insert(:source, user: user, name: "other.table")
    input = "select a from my_table"
    expected = %{"my_table" => Atom.to_string(source.token)}
    assert {:ok, ^expected} = Sql.sources(input, user)

    input = "select a from my_table, `other.table`"

    expected = %{
      "my_table" => Atom.to_string(source.token),
      "other.table" => Atom.to_string(other_source.token)
    }

    assert {:ok, ^expected} = Sql.sources(input, user)
  end

  test "sources/2 raises error on invalid query" do
    user = insert(:user)

    input = "select a from my_table, `other"
    assert {:error, "sql parser error" <> _} = Sql.sources(input, user)
  end

  test "source_mapping/3 updates an SQL string with renamed sources" do
    user = insert(:user)
    source = insert(:source, user: user, name: "my_table")

    mapping = %{
      "old" => Atom.to_string(source.token)
    }

    input = "select old.a from old"
    expected = "select new.a from new"

    Ecto.Changeset.change(source, name: "new")
    |> Logflare.Repo.update()

    assert {:ok, output} = Sql.source_mapping(input, user.id, mapping)
    assert String.downcase(output) == expected
    assert {:ok, output} = Sql.source_mapping(input, user, mapping)
    assert String.downcase(output) == expected
  end

  test "parameters/1 extracts out parameter names in the SQL string" do
    for {input, output} <- [
          {"select old.a from old where @test = 123", ["test"]},
          {"select @a from old", ["a"]},
          # system variables are not parameters
          {"select @a from old where @@time_zone = 'UTC'", ["a"]},
          {"select old.a from old where char_length(@c)", ["c"]},
          # backticked function
          {"select `some.function`(@c)", ["c"]},
          # case statement in function arg
          {"select `some.function`(CASE WHEN @c = 'hourly' THEN 1 ELSE 1 END)", ["c"]},
          {"select `some.function`((CASE WHEN @c = 'hourly' THEN 1 ELSE 1 END))", ["c"]},
          # double function arg case statements with select alias
          {"select `some.function`((CASE WHEN @c = 'hourly' THEN 1 ELSE 1 END), (CASE WHEN @c = 'hourly' THEN 1 ELSE 1 END)) as d",
           ["c"]},
          # CTEs
          {"with q as (select old.a from old where char_length(@c)) select 1", ["c"]},
          {"with q as (select @c from old) select 1", ["c"]},
          # quoted identifiers are column names, not parameters
          {"select `@field` from old", []},
          {"select `@field`, @a from old where `@other` = 1", ["a"]}
        ] do
      assert {:ok, ^output} = Sql.parameters(input)
      assert {:ok, ^output} = Sql.parameters(input)
    end
  end

  defp bq_table_name(
         %{user: user} = source,
         override_project_id \\ nil,
         override_dataset_id \\ nil
       ) do
    token =
      source.token
      |> Atom.to_string()
      |> String.replace("-", "_")

    project_id = override_project_id || user.bigquery_project_id || @logflare_project_id
    dataset_id = override_dataset_id || user.bigquery_dataset_id || "#{user.id}_#{@env}"

    "`#{project_id}.#{dataset_id}.#{token}`"
  end

  test "expand_subqueries/2 for :bq_sql will expand an alert/endpoint query into a subquery" do
    alert = build(:alert, name: "my.alert", query: "select 'id' as id", language: :bq_sql)

    endpoint =
      build(:endpoint, name: "my.endpoint", query: "select 'val' as val", language: :bq_sql)

    assert {:ok, result} =
             Sql.expand_subqueries(:bq_sql, "select test from `my.alert` as tester", [alert])

    assert String.downcase(result) =~ "from (select 'id' as id) as tester"

    assert {:ok, result} =
             Sql.expand_subqueries(:bq_sql, "select test from `my.endpoint` as tester", [endpoint])

    assert String.downcase(result) =~ "from (select 'val' as val) as tester"
  end

  test "expand_subqueries/2 for :pg_sql will expand an alert/endpoint query into a subquery" do
    alert = build(:alert, name: "my.alert", query: "select 'id' as id", language: :pg_sql)

    endpoint =
      build(:endpoint, name: "my.endpoint", query: "select 'val' as val", language: :pg_sql)

    assert {:ok, result} =
             Sql.expand_subqueries(:pg_sql, ~s(select test from "my.alert" as tester), [alert])

    assert String.downcase(result) =~ "from (select 'id' as id) as tester"

    assert {:ok, result} =
             Sql.expand_subqueries(:pg_sql, ~s(select test from "my.endpoint" as tester), [
               endpoint
             ])

    assert String.downcase(result) =~ "from (select 'val' as val) as tester"
  end

  test "expand_subqueries/3 keeps backslashes and quotes inside strings" do
    for {language, literal} <- [
          ch_sql: ~S|'a\\b'|,
          ch_sql: ~S|'it''s'|,
          bq_sql: ~S|'a\\b'|,
          bq_sql: ~S|'it\'s'|
        ] do
      saved =
        build(:endpoint, name: "saved", query: "select #{literal} as a", language: language)

      expected = "SELECT a FROM (SELECT #{literal} AS a)"

      assert {:ok, ^expected} =
               Sql.expand_subqueries(language, "select a from saved", [saved])
    end
  end

  test "expand_subqueries/3 logs and keeps its output when the expanded SQL changes when parsed again" do
    saved =
      build(:endpoint,
        name: "saved",
        query: ~S|select cast(b as DateTime64(3, 'x\\')) as a|,
        language: :ch_sql
      )

    logs =
      capture_log([level: :warning], fn ->
        assert {:ok, ~S|SELECT a FROM (SELECT CAST(b AS DateTime64(3, 'x\')) AS a)|} =
                 Sql.expand_subqueries(:ch_sql, "select a from saved", [saved])
      end)

    assert logs =~ "Rewritten saved SQL changes when parsed again"
  end

  test "expand_subqueries/3 does not log when the expanded SQL parses back the same" do
    logs =
      capture_log([level: :warning], fn ->
        for language <- [:ch_sql, :bq_sql, :pg_sql] do
          saved =
            build(:endpoint,
              name: "saved",
              query: "select 'ab' as a from t where b > 1",
              language: language
            )

          assert {:ok, "SELECT a FROM (SELECT 'ab' AS a FROM t WHERE b > 1) AS s"} =
                   Sql.expand_subqueries(language, "select a from saved as s", [saved])
        end
      end)

    refute logs =~ "Rewritten saved SQL"
  end

  test "expand_subqueries/3 returns the input unchanged when it references no saved query" do
    saved = build(:endpoint, name: "saved", query: "select 'ab' as a", language: :ch_sql)
    input = ~S|select a from other where a = 'a\\b'|

    assert {:ok, ^input} = Sql.expand_subqueries(:ch_sql, input, [saved])
  end

  test "source_mapping/4 keeps backslashes inside strings when a source is renamed" do
    user = insert(:user)
    source = insert(:source, user: user, name: "new_name")
    mapping = %{"old_name" => Atom.to_string(source.token)}

    logs =
      capture_log([level: :warning], fn ->
        for dialect <- ["clickhouse", "bigquery"] do
          assert {:ok, ~S|SELECT a FROM new_name WHERE a = 'a\\b'|} =
                   Sql.source_mapping(
                     ~S|select a from old_name where a = 'a\\b'|,
                     user.id,
                     mapping,
                     dialect: dialect
                   )
        end
      end)

    refute logs =~ "Rewritten saved SQL"
  end

  test "source_mapping/4 returns the input unchanged when no mapped source was renamed" do
    user = insert(:user)
    source = insert(:source, user: user, name: "same_name")
    mapping = %{"same_name" => Atom.to_string(source.token)}
    input = ~S|select a from same_name where match(a, '^\\d+$')|

    logs =
      capture_log([level: :warning], fn ->
        assert {:ok, ^input} =
                 Sql.source_mapping(input, user.id, mapping, dialect: "clickhouse")

        assert {:ok, ^input} = Sql.source_mapping(input, user.id, %{}, dialect: "clickhouse")
      end)

    refute logs =~ "Rewritten saved SQL"
  end

  test "source_mapping/4 returns the input unchanged when only an unreferenced source was renamed" do
    user = insert(:user)
    source = insert(:source, user: user, name: "current_name")
    mapping = %{"old_name" => Atom.to_string(source.token)}

    for input <- ["select 1 as v", ~S|select a from other_table where match(a, '\\bx\\b')|] do
      assert {:ok, ^input} = Sql.source_mapping(input, user.id, mapping, dialect: "clickhouse")
    end
  end

  test "expand_subqueries/3 returns sql parser errors" do
    alert = build(:alert, name: "my.alert", query: "select 'id' as id", language: :bq_sql)

    assert {:error, _} = Sql.expand_subqueries(:bq_sql, "select from", [alert])
  end

  test "expand_subqueries/3 returns an error for empty input" do
    alert = build(:alert, name: "my.alert", query: "select 'id' as id", language: :bq_sql)

    assert {:error, "Query cannot be empty"} = Sql.expand_subqueries(:bq_sql, "", [alert])
    assert {:error, "Query cannot be empty"} = Sql.expand_subqueries(:bq_sql, "", [])
  end

  describe "transform/3 for :postgres backends" do
    setup do
      user = insert(:user)
      source = insert(:source, user: user, name: "source_a")
      %{user: user, source: source}
    end

    test "changes query on FROM command to correct table name", %{
      source: %{name: name} = source,
      user: user
    } do
      input = "SELECT body, event_message, timestamp FROM #{name}"

      assert {:ok, transformed} = Sql.transform(:pg_sql, input, user)
      assert transformed =~ ~s("#{PostgresAdaptor.table_name(source)}")
    end

    test "keeps a same-name CTE distinct from its source input", %{source: source, user: user} do
      table = ~s("#{PostgresAdaptor.table_name(source)}")

      input =
        "WITH source_a AS (SELECT source_a.event_message FROM source_a) SELECT source_a.event_message FROM source_a"

      expected =
        "WITH source_a AS (SELECT #{table}.event_message FROM #{table}) SELECT source_a.event_message FROM source_a"

      assert {:ok, transformed} = Sql.transform(:pg_sql, input, user)
      assert_semantically_equal(transformed, expected)
    end

    for operation <- ["UNION ALL", "INTERSECT", "EXCEPT"] do
      test "binds CTE qualifiers in #{operation} branches", %{user: user} do
        operation = unquote(operation)

        input =
          "WITH source_a AS (SELECT 1 AS x) SELECT source_a.x FROM source_a #{operation} SELECT 2"

        assert {:ok, transformed} = Sql.transform(:pg_sql, input, user)
        assert_semantically_equal(transformed, input)
      end
    end

    test "keeps alias collisions isolated between set-operation branches", %{
      source: source,
      user: user
    } do
      other = insert(:source, user: user, name: "other_table")
      table = ~s("#{PostgresAdaptor.table_name(source)}")
      other_table = ~s("#{PostgresAdaptor.table_name(other)}")
      alias_branch = "SELECT source_a.event_message FROM other_table AS source_a"
      source_branch = "SELECT source_a.event_message FROM source_a"
      expected_alias = "SELECT source_a.event_message FROM #{other_table} AS source_a"
      expected_source = "SELECT #{table}.event_message FROM #{table}"

      for {input, expected} <- [
            {alias_branch, expected_alias},
            {"#{alias_branch} UNION ALL #{source_branch}",
             "#{expected_alias} UNION ALL #{expected_source}"},
            {"#{source_branch} UNION ALL #{alias_branch}",
             "#{expected_source} UNION ALL #{expected_alias}"}
          ] do
        assert {:ok, transformed} = Sql.transform(:pg_sql, input, user)
        assert_semantically_equal(transformed, expected)
      end
    end

    test "scopes CTE names without hiding their source inputs", %{source: source, user: user} do
      table = ~s("#{PostgresAdaptor.table_name(source)}")
      insert(:source, user: user, name: "earlier")

      recursive =
        "WITH RECURSIVE source_a AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM source_a WHERE n < 2) SELECT source_a.n FROM source_a"

      for {input, expected} <- [
            {recursive, recursive},
            {
              "SELECT event_message FROM (WITH source_a AS (SELECT event_message FROM source_a) SELECT source_a.event_message FROM source_a ORDER BY source_a.event_message) AS nested UNION ALL SELECT event_message FROM source_a",
              "SELECT event_message FROM (WITH source_a AS (SELECT event_message FROM #{table}) SELECT source_a.event_message FROM source_a ORDER BY source_a.event_message) AS nested UNION ALL SELECT event_message FROM #{table}"
            },
            {
              "WITH earlier AS (SELECT event_message FROM source_a), source_a AS (SELECT event_message FROM earlier) SELECT source_a.event_message FROM source_a",
              "WITH earlier AS (SELECT event_message FROM #{table}), source_a AS (SELECT event_message FROM earlier) SELECT source_a.event_message FROM source_a"
            }
          ] do
        assert {:ok, transformed} = Sql.transform(:pg_sql, input, user)
        assert_semantically_equal(transformed, expected)
      end
    end

    test "preserves outer source correlations when a nested CTE has the same name", %{
      source: source,
      user: user
    } do
      table = ~s("#{PostgresAdaptor.table_name(source)}")

      for from <- ["", " FROM source_a AS c"] do
        input =
          "SELECT (WITH source_a AS (SELECT 1 AS n) SELECT source_a.event_message#{from}) AS message FROM source_a"

        expected =
          "SELECT (WITH source_a AS (SELECT 1 AS n) SELECT #{table}.event_message#{from}) AS message FROM #{table}"

        assert {:ok, transformed} = Sql.transform(:pg_sql, input, user)
        assert_semantically_equal(transformed, expected)
      end
    end

    test "distinguishes a quoted CTE alias from a multipart source name", %{user: user} do
      source = insert(:source, user: user, name: "review.source_a")
      table = ~s("#{PostgresAdaptor.table_name(source)}")

      for {relation, expected_relation} <- [
            {"review.source_a", table},
            {~s("review.source_a"), ~s("review.source_a")}
          ] do
        input = ~s|WITH "review.source_a" AS (SELECT 1 AS n) SELECT n FROM #{relation}|

        expected =
          ~s|WITH "review.source_a" AS (SELECT 1 AS n) SELECT n FROM #{expected_relation}|

        assert {:ok, transformed} = Sql.transform(:pg_sql, input, user)
        assert_semantically_equal(transformed, expected)
      end
    end

    test "rejects DML UPDATE statements", %{source: %{name: name}, user: user} do
      assert {:error, msg} =
               Sql.transform(:pg_sql, "UPDATE #{name} SET admin = true WHERE id = 1", user)

      assert msg =~ "Only SELECT queries allowed"
    end

    test "rejects DML INSERT statements", %{source: %{name: name}, user: user} do
      assert {:error, msg} =
               Sql.transform(:pg_sql, "INSERT INTO #{name} (col) VALUES ('val')", user)

      assert msg =~ "Only SELECT queries allowed"
    end

    test "rejects DML DELETE statements", %{source: %{name: name}, user: user} do
      assert {:error, msg} =
               Sql.transform(:pg_sql, "DELETE FROM #{name} WHERE id = 1", user)

      assert msg =~ "Only SELECT queries allowed"
    end

    test "rejects multiple statements", %{source: %{name: name}, user: user} do
      assert {:error, msg} =
               Sql.transform(
                 :pg_sql,
                 "SELECT id FROM #{name}; SELECT id FROM #{name}",
                 user
               )

      assert msg =~ "Only singular query allowed"
    end

    test "rejects wildcard SELECT", %{source: %{name: name}, user: user} do
      assert {:error, msg} = Sql.transform(:pg_sql, "SELECT * FROM #{name}", user)
      assert msg =~ "wildcard"
    end

    test "rejects restricted function current_user", %{source: %{name: name}, user: user} do
      assert {:error, msg} =
               Sql.transform(:pg_sql, "SELECT current_user, id FROM #{name}", user)

      assert msg =~ "Restricted function"
    end

    test "does not treat a source named like a restricted identifier as a function call", %{
      user: user
    } do
      source = insert(:source, user: user, name: "current_role")

      assert {:ok, transformed} = Sql.transform(:pg_sql, "SELECT id FROM current_role", user)
      assert transformed =~ ~s("#{PostgresAdaptor.table_name(source)}")

      assert {:error, msg} =
               Sql.transform(:pg_sql, "SELECT current_role, id FROM current_role", user)

      assert msg =~ "Restricted function current_role"
    end

    test "rejects restricted function pg_read_file", %{source: %{name: name}, user: user} do
      assert {:error, msg} =
               Sql.transform(:pg_sql, "SELECT pg_read_file('/etc/passwd'), id FROM #{name}", user)

      assert msg =~ "Restricted function"
    end

    test "rejects restricted functions nested in another function's arguments", %{
      source: %{name: name},
      user: user
    } do
      for query <- [
            "SELECT length(pg_read_file('/etc/passwd')), id FROM #{name}",
            "SELECT coalesce(NULL, upper(current_setting('server_version'))), id FROM #{name}",
            "SELECT count(*) FILTER (WHERE pg_read_file('x') IS NULL), id FROM #{name} GROUP BY id"
          ] do
        assert {:error, "Restricted function " <> _} = Sql.transform(:pg_sql, query, user)
      end

      assert {:ok, _sql} =
               Sql.transform(
                 :pg_sql,
                 "SELECT upper(lower(pg_typeof(id)::text)) FROM #{name}",
                 user
               )
    end

    test "rejects restricted function lo_import", %{source: %{name: name}, user: user} do
      assert {:error, msg} =
               Sql.transform(:pg_sql, "SELECT lo_import('/etc/passwd'), id FROM #{name}", user)

      assert msg =~ "Restricted function"
    end

    test "rejects restricted function lo_export", %{source: %{name: name}, user: user} do
      assert {:error, msg} =
               Sql.transform(:pg_sql, "SELECT lo_export(1234, '/tmp/out'), id FROM #{name}", user)

      assert msg =~ "Restricted function"
    end

    test "rejects COPY TO PROGRAM DDL statement", %{source: %{name: name}, user: user} do
      assert {:error, msg} =
               Sql.transform(:pg_sql, "COPY (SELECT id FROM #{name}) TO PROGRAM 'id'", user)

      assert msg =~ "Only SELECT queries allowed"
    end

    test "rejects writable CTE with embedded DELETE", %{source: %{name: name}, user: user} do
      query = "WITH x AS (DELETE FROM #{name} WHERE id > 0 RETURNING id) SELECT id FROM x"

      assert {:error, msg} = Sql.transform(:pg_sql, query, user)
      assert msg =~ "Only SELECT queries allowed"
    end

    test "rejects writable CTE with embedded INSERT", %{source: %{name: name}, user: user} do
      query =
        "WITH x AS (INSERT INTO #{name} (id) VALUES (1) RETURNING id) SELECT id FROM x"

      assert {:error, msg} = Sql.transform(:pg_sql, query, user)
      assert msg =~ "Only SELECT queries allowed"
    end

    test "rejects writable CTE with embedded UPDATE", %{source: %{name: name}, user: user} do
      query =
        "WITH x AS (UPDATE #{name} SET id = 1 WHERE id = 0 RETURNING id) SELECT id FROM x"

      assert {:error, msg} = Sql.transform(:pg_sql, query, user)
      assert msg =~ "Only SELECT queries allowed"
    end

    test "rejects schema-qualified TVF pg_catalog.pg_ls_dir in FROM clause", %{
      source: %{name: name},
      user: user
    } do
      assert {:error, msg} =
               Sql.transform(
                 :pg_sql,
                 "SELECT id FROM pg_catalog.pg_ls_dir('/'), #{name}",
                 user
               )

      assert msg =~ "Restricted function"
    end

    test "rejects schema-qualified TVF pg_catalog.dblink in FROM clause", %{
      source: %{name: name},
      user: user
    } do
      assert {:error, msg} =
               Sql.transform(
                 :pg_sql,
                 "SELECT id FROM pg_catalog.dblink('host=attacker', 'SELECT 1'), #{name}",
                 user
               )

      assert msg =~ "Restricted function"
    end

    test "rejects restricted function passed as TVF argument via CTE alias", %{user: user} do
      query =
        "WITH f AS (SELECT 1) SELECT * FROM f(pg_read_file('/etc/passwd')) AS t"

      assert {:error, msg} = Sql.transform(:pg_sql, query, user)
      assert msg =~ "Restricted function"
    end

    test "rejects unknown source tables", %{user: user} do
      assert {:error, msg} =
               Sql.transform(:pg_sql, "SELECT id FROM nonexistent_table", user)

      assert msg =~ "can't find source"
    end

    test "rejects UNION TABLE set expression targeting system table", %{user: user} do
      assert {:error, msg} =
               Sql.transform(:pg_sql, "SELECT 1 UNION TABLE pg_shadow", user)

      assert msg =~ "wildcard"
    end

    test "rejects UNION TABLE set expression targeting an allowed source", %{
      source: %{name: name},
      user: user
    } do
      assert {:error, msg} =
               Sql.transform(:pg_sql, "SELECT 1 UNION TABLE #{name}", user)

      assert msg =~ "wildcard"
    end

    for fn_call <- [
          "pg_promote()",
          "pg_advisory_lock(1)",
          "pg_stat_reset()",
          "pg_get_functiondef(1)",
          "pg_logical_emit_message(true, 'a', 'b')",
          "pg_export_snapshot()",
          "pg_signal_backend(1)",
          "pg_replication_origin_create('x')",
          "pg_ls_logicalmapdir()",
          "pg_ls_logicalsnapdir()",
          "pg_ls_replslotdir('x')",
          "pg_ls_logdir()",
          "pg_ls_waldir()",
          "lo_creat(-1)",
          "lo_create(0)",
          "lo_from_bytea(0, '\\\\x00'::bytea)",
          "lo_put(1, 0, '\\\\x00'::bytea)",
          "lo_get(1)",
          "lo_truncate(1, 0)",
          "dblink_open('c', 'SELECT 1')",
          "dblink_send_query('c', 'SELECT 1')",
          "dblink_get_result('c')",
          "pg_total_relation_size('pg_shadow')",
          "pg_table_size('pg_shadow')",
          "pg_relation_size('pg_shadow')",
          "pg_indexes_size('pg_shadow')",
          "pg_database_size('postgres')",
          "has_table_privilege('pg_shadow', 'SELECT')",
          "has_schema_privilege('public', 'USAGE')",
          "has_database_privilege('postgres', 'CONNECT')",
          "current_role",
          "current_catalog"
        ] do
      test "rejects restricted function #{fn_call}", %{source: %{name: name}, user: user} do
        assert {:error, msg} =
                 Sql.transform(
                   :pg_sql,
                   "SELECT #{unquote(fn_call)} AS v, id FROM #{name}",
                   user
                 )

        assert msg =~ "Restricted function"
      end
    end

    for fn_call <- [
          "pg_typeof(id)",
          "pg_size_pretty(1024::bigint)",
          "pg_column_size(id)"
        ] do
      test "allows safe function #{fn_call}", %{source: %{name: name}, user: user} do
        assert {:ok, _} =
                 Sql.transform(
                   :pg_sql,
                   "SELECT #{unquote(fn_call)} AS v, id FROM #{name}",
                   user
                 )
      end
    end

    for {label, stmt} <- [
          {"CREATE INDEX", "CREATE INDEX idx ON source_a (id)"},
          {"SET ROLE", "SET ROLE postgres"},
          {"LISTEN", "LISTEN my_channel"},
          {"START TRANSACTION", "START TRANSACTION"},
          {"COMMENT ON", "COMMENT ON TABLE source_a IS 'x'"},
          {"DECLARE CURSOR", "DECLARE c CURSOR FOR SELECT 1"},
          {"ANALYZE", "ANALYZE source_a"},
          {"PREPARE", "PREPARE x AS SELECT 1"}
        ] do
      test "rejects non-SELECT statement: #{label}", %{user: user} do
        assert {:error, _msg} = Sql.transform(:pg_sql, unquote(stmt), user)
      end
    end
  end

  describe "contains_cte?/2" do
    test "returns true for queries with CTEs" do
      query_with_cte = """
      WITH users_summary AS (
        SELECT user_id, COUNT(*) as total_events
        FROM events
        GROUP BY user_id
      )
      SELECT * FROM users_summary WHERE total_events > 10
      """

      assert Sql.contains_cte?(query_with_cte)

      query_with_multiple_ctes = """
      WITH
        users_summary AS (
          SELECT user_id, COUNT(*) as total_events
          FROM events
          GROUP BY user_id
        ),
        recent_events AS (
          SELECT * FROM events WHERE timestamp > '2023-01-01'
        )
      SELECT u.user_id, u.total_events, r.timestamp
      FROM users_summary u
      JOIN recent_events r ON u.user_id = r.user_id
      """

      assert Sql.contains_cte?(query_with_multiple_ctes)

      recursive_cte = """
      WITH RECURSIVE employee_hierarchy AS (
        SELECT employee_id, manager_id, name, 0 as level
        FROM employees
        WHERE manager_id IS NULL
        UNION ALL
        SELECT e.employee_id, e.manager_id, e.name, eh.level + 1
        FROM employees e
        JOIN employee_hierarchy eh ON e.manager_id = eh.employee_id
      )
      SELECT * FROM employee_hierarchy
      """

      assert Sql.contains_cte?(recursive_cte)
    end

    test "returns false for queries without CTEs" do
      simple_query = "SELECT * FROM users"
      refute Sql.contains_cte?(simple_query)

      join_query = """
      SELECT u.name, e.event_type
      FROM users u
      JOIN events e ON u.id = e.user_id
      WHERE u.active = true
      """

      refute Sql.contains_cte?(join_query)

      subquery = """
      SELECT *
      FROM users
      WHERE id IN (SELECT user_id FROM events WHERE event_type = 'login')
      """

      refute Sql.contains_cte?(subquery)

      complex_query = """
      SELECT
        u.name,
        COUNT(e.id) as event_count,
        AVG(e.duration) as avg_duration
      FROM users u
      LEFT JOIN events e ON u.id = e.user_id
      WHERE u.created_at > '2023-01-01'
      GROUP BY u.id, u.name
      HAVING COUNT(e.id) > 5
      ORDER BY event_count DESC
      LIMIT 10
      """

      refute Sql.contains_cte?(complex_query)
    end

    test "works with different SQL dialects" do
      cte_query = """
      WITH user_stats AS (
        SELECT user_id, COUNT(*) as count
        FROM events
        GROUP BY user_id
      )
      SELECT * FROM user_stats
      """

      assert Sql.contains_cte?(cte_query)
      assert Sql.contains_cte?(cte_query, dialect: "bigquery")
      assert Sql.contains_cte?(cte_query, dialect: "postgres")
    end

    test "case insensitive WITH detection" do
      assert Sql.contains_cte?("with cte as (select 1) select * from cte")
      assert Sql.contains_cte?("WITH CTE AS (SELECT 1) SELECT * FROM CTE")
      assert Sql.contains_cte?("With Cte As (Select 1) Select * From Cte")
    end
  end

  describe "translate/2 with nested fields" do
    setup [:setup_postgres_backend]

    test "translate operator to numeric with between with 1 level nested field reference",
         %{user: user, source: source, backend: backend} = ctx do
      insert_log_event(ctx, %{
        "event_message" => "something",
        "col" => %{"nested" => 223}
      })

      insert_log_event(ctx, %{
        "event_message" => "something",
        "col" => %{"nested" => 400}
      })

      bq_query = ~s"""
      select count(t.id) as count from `#{source.name}` t
      cross join unnest(t.col) as c
      where c.nested between 200 and 299
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

      assert {:ok, %QueryResult{rows: [%{"count" => 1}]}} =
               PostgresAdaptor.execute_query(backend, transformed, [])
    end

    test "translate operator to numeric with between with 2 level nested field reference",
         %{user: user, source: source, backend: backend} = ctx do
      insert_log_event(ctx, %{
        "event_message" => "something",
        "col" => %{"nested" => %{"num" => 223}}
      })

      insert_log_event(ctx, %{
        "event_message" => "something",
        "col" => %{"nested" => %{"num" => 400}}
      })

      bq_query = ~s"""
      select count(t.id) as count from `#{source.name}` t
      cross join unnest(t.col) as c
      cross join unnest(c.nested) as d
      where d.num between 200 and 299
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

      assert {:ok, %QueryResult{rows: [%{"count" => 1}]}} =
               PostgresAdaptor.execute_query(backend, transformed, [])
    end

    test "CTE translation with cross join",
         %{user: user, source: source, backend: backend} = ctx do
      insert_log_event(ctx, %{
        "event_message" => "something",
        "metadata" => %{
          "request" => %{"method" => "GET", "path" => "/"},
          "response" => %{"status_code" => 200}
        }
      })

      bq_query = ~s"""
      select count(CASE WHEN (req.method IN ('GET', 'POST')) THEN 1 END) as count,
      from  `#{source.name}` t
      cross join unnest(metadata) as m
      cross join unnest(m.request) as req
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

      assert {:ok,
              %QueryResult{
                rows: [
                  %{
                    "count" => 1
                  }
                ]
              }} = PostgresAdaptor.execute_query(backend, transformed, [])
    end
  end

  describe "translate/2 with CTEs" do
    setup [:setup_postgres_backend]

    test "CTE translation with cross join",
         %{user: user, source: source, backend: backend} = ctx do
      insert_log_event(ctx, %{
        "event_message" => "something",
        "metadata" => %{
          "request" => %{"method" => "GET", "path" => "/"},
          "response" => %{"status_code" => 200}
        }
      })

      bq_query = ~s"""
      with logs as (
        select t.timestamp, t.id, t.event_message, t.metadata
        from  `#{source.name}` t
        cross join unnest(metadata) as m
      )
      select event_message, request.method, request.path, response.status_code
      from logs
      cross join unnest(metadata) as m
      cross join unnest(m.request) as request
      cross join unnest(m.response) as response
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

      assert {:ok,
              %QueryResult{
                rows: [
                  %{
                    "event_message" => "something",
                    "method" => "GET",
                    "path" => "/",
                    "status_code" => 200
                  }
                ]
              }} = PostgresAdaptor.execute_query(backend, transformed, [])
    end

    test "CTE translation with CAST(timestamp AS DATETIME) executes on Postgres",
         %{user: user, source: source, backend: backend} = ctx do
      insert_log_event(ctx, %{
        "event_message" => "something",
        "metadata" => %{"level" => "info"}
      })

      bq_query = ~s"""
      WITH auth_logs AS (
        SELECT t.timestamp, t.id, t.event_message, t.metadata
        FROM `#{source.name}` AS t
      )
      SELECT CAST(timestamp AS DATETIME) AS timestamp, event_message, metadata
      FROM auth_logs
      LIMIT 10
      """

      assert {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      refute translated =~ ~r/\bdatetime\b/i
      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

      assert {:ok,
              %QueryResult{
                rows: [
                  %{
                    "timestamp" => timestamp,
                    "event_message" => "something",
                    "metadata" => [%{"level" => "info"}]
                  }
                ]
              }} = PostgresAdaptor.execute_query(backend, transformed, [])

      assert is_integer(timestamp)
    end
  end

  describe "bq -> pg translation" do
    setup [:setup_postgres_backend]

    setup %{source: source, backend: backend} do
      log_event =
        Logflare.LogEvent.make(
          %{
            "event_message" => "something",
            "test" => "data",
            "metadata" => %{"nested" => "value", "num" => 123}
          },
          %{source: source}
        )

      PostgresAdaptor.insert_log_event(source, backend, log_event)
      :ok
    end

    test "UNNESTs into JSON-Query", %{backend: backend, user: user} do
      bq_query = """
      select test, m.nested from `c.d.e` t
      cross join unnest(t.metadata) as m
      where m.nested is not null
      """

      assert {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)

      translated = String.downcase(translated)
      # changes source quotes
      assert translated =~ ~s("c.d.e")
      assert translated =~ "body -> 'test'"
      assert translated =~ "body #> '{metadata,nested}'"
      # remove cross joining
      refute translated =~ "cross join"
      refute translated =~ "unnest"

      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)
      # execute it on PG
      assert {:ok, %QueryResult{rows: [%{"test" => "data", "nested" => "value"}]}} =
               PostgresAdaptor.execute_query(backend, transformed, [])
    end

    test "translate operator to numeric when nested field reference present", %{
      backend: backend,
      user: user
    } do
      bq_query = ~s"""
      select count(t.id) as count  from `c.d.e` t
      cross join unnest(t.metadata) as m
      where m.num > 100
      """

      pg_query = ~s"""
      select count((t.body -> 'id')) as count  from "c.d.e" t
      where ((body #>> '{metadata,num}')::jsonb #>> '{}')::numeric > 100
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)

      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

      assert {:ok, %QueryResult{rows: [%{"count" => 1}]}} =
               PostgresAdaptor.execute_query(backend, transformed, [])
    end

    test "REGEXP_CONTAINS is translated", %{backend: backend, user: user} do
      bq_query = ~s|select regexp_contains("string", "str") as has_substring|

      pg_query = ~s|select 'string' ~ 'str' as has_substring|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)

      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

      assert {:ok, %QueryResult{rows: [%{"has_substring" => true}]}} =
               PostgresAdaptor.execute_query(backend, transformed, [])
    end

    test "REGEXP_CONTAINS is translated with field reference", %{backend: backend, user: user} do
      bq_query = ~s|select regexp_contains(t.test, "str") as has_substring from `c.d.e` t|

      pg_query = ~s|select (t.body ->> 'test') ~ 'str' as has_substring from "c.d.e" t|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)

      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

      assert {:ok, %QueryResult{rows: [%{"has_substring" => false}]}} =
               PostgresAdaptor.execute_query(backend, transformed, [])
    end

    test "REGEXP_CONTAINS is translated with field reference with nested field", %{
      backend: backend,
      user: user
    } do
      bq_query =
        ~s|select regexp_contains(m.nested, "val") as has_substring from `c.d.e` t cross join unnest(t.metadata) as m|

      pg_query = ~s|select (body #>> '{metadata,nested}') ~ 'val' as has_substring from "c.d.e" t|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)

      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

      assert {:ok, %QueryResult{rows: [%{"has_substring" => true}]}} =
               PostgresAdaptor.execute_query(backend, transformed, [])
    end

    test "REGEXP_CONTAINS is translated with field reference with nested field in where", %{
      backend: backend,
      user: user
    } do
      bq_query =
        ~s|select m.nested as nested from `c.d.e` t cross join unnest(t.metadata) as m where regexp_contains(m.nested, "val")|

      pg_query =
        ~s|select (body #> '{metadata,nested}') as nested from "c.d.e" t where (body #>> '{metadata,nested}') ~ 'val'|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)

      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

      assert {:ok, %QueryResult{rows: [%{"nested" => "value"}]}} =
               PostgresAdaptor.execute_query(backend, transformed, [])
    end

    test "REGEXP_CONTAINS is translated with field reference with nested field in where with cte",
         %{backend: backend, user: user, source: source} do
      # Insert test data with the required nested structure
      log_event =
        Logflare.LogEvent.make(
          %{
            "event_message" => "something",
            "test" => "data",
            "metadata" => %{"nested" => "value", "num" => 123, "deep" => %{"even" => "deeper"}}
          },
          %{source: source}
        )

      PostgresAdaptor.insert_log_event(source, backend, log_event)

      bq_query =
        ~s|with data as (select metadata from `c.d.e`) select d.even as nested from data t cross join unnest(t.deep) as d where regexp_contains(d.even, "deep")|

      pg_query =
        ~s|with data as (select (body -> 'metadata') as metadata from "c.d.e") select (t.metadata #>> '{deep,even}') as nested from data t where (t.metadata #>> '{deep,even}') ~ 'deep'|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)

      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

      assert {:ok, %QueryResult{rows: [%{"nested" => "deeper"}]}} =
               PostgresAdaptor.execute_query(backend, transformed, [])
    end

    test "entities backtick to double quote" do
      bq_query = """
      select test from `c.d.e`
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert translated =~ ~s("c.d.e")
    end

    test "IFNULL with a string fallback is translated and runs", %{backend: backend, user: user} do
      bq_query = """
      select ifnull(m.nested, '') as nested, ifnull(m.missing, '') as missing
      from `c.d.e` t
      cross join unnest(t.metadata) as m
      """

      pg_query = ~s"""
      select coalesce((body #>> '{metadata,nested}'), '') as nested,
        coalesce((body #>> '{metadata,missing}'), '') as missing
      from "c.d.e" t
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)

      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

      assert {:ok, %QueryResult{rows: [%{"nested" => "value", "missing" => ""}]}} =
               PostgresAdaptor.execute_query(backend, transformed, [])
    end

    test "IFNULL with a numeric fallback is translated and runs", %{backend: backend, user: user} do
      bq_query = """
      select ifnull(safe_cast(m.num as int64), 0) as num,
        ifnull(safe_cast(m.missing as int64), 0) as missing
      from `c.d.e` t
      cross join unnest(t.metadata) as m
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      refute translated =~ ~r/ifnull/i

      assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

      assert {:ok, %QueryResult{rows: [%{"num" => 123, "missing" => 0}]}} =
               PostgresAdaptor.execute_query(backend, transformed, [])
    end

    test "CAST(timestamp AS DATETIME) on direct table executes on Postgres", %{
      backend: backend,
      user: user
    } do
      for bq_query <- [
            "select cast(timestamp as datetime) as timestamp from `c.d.e`",
            "select cast(t.timestamp as datetime) as timestamp from `c.d.e` t"
          ] do
        assert {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
        refute translated =~ ~r/\bdatetime\b/i
        assert {:ok, transformed} = Sql.transform(:pg_sql, translated, user)

        assert {:ok, %QueryResult{rows: [%{"timestamp" => timestamp}]}} =
                 PostgresAdaptor.execute_query(backend, transformed, [])

        assert is_integer(timestamp)
      end
    end

    test "countif into count-filter" do
      bq_query = "select countif(test = '1') from my_table"
      pg_query = ~s|select count(*) filter (where (body ->> 'test') = '1') from my_table|
      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "current_timestamp handling " do
      bq_query = "select current_timestamp() as t"
      pg_query = ~s|select current_timestamp as t|
      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
      refute translated =~ "current_timestamp()"

      # in cte
      bq_query = "with a as (select current_timestamp() as t) select a.t"
      pg_query = ~s|with a as (select current_timestamp as t) select a.t as t|
      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
      refute translated =~ "current_timestamp()"
    end

    test "timestamp_sub" do
      bq_query = "select timestamp_sub(current_timestamp(), interval 1 day) as t"
      pg_query = ~s|select current_timestamp - interval '1 day' as t|
      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "timestamp_trunc without a field reference" do
      bq_query = "select timestamp_trunc(current_timestamp(), day) as t"
      pg_query = ~s|select date_trunc('day', current_timestamp) as t|
      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "CTE aliases are not converted to json query" do
      bq_query =
        "with test as (select id, metadata from mytable) select id, metadata.request from test"

      pg_query =
        ~s|with test as (select (body -> 'id') as id, (body -> 'metadata') as metadata from mytable) select id as id, (metadata -> 'request') as request from test|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "CTE alias fields do not get converted to json query if referenced" do
      bq_query = ~s"""
      with a as (
        select 'test' as col
      ),
      b as (
        select 'btest' as other from a, my_table t
        where a.col = t.my_col
      )
      select a.col from a
      """

      pg_query = ~s"""
      with a as (
        select 'test' as col
      ),
      b as (
        select 'btest' as other from a, my_table t
        where (a.col::jsonb #>> '{}' )  = (t.body ->> 'my_col')
      )
      select a.col as col from a
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "CTE table quotations are converted" do
      bq_query = ~s"""
      with a as (select 'test' from `my.table` t) select 'test' from `a`
      """

      pg_query = ~s"""
      with a as (
        select 'test'
        from "my.table" t
      ) select 'test' from "a"
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "CTE cross join UNNESTs are removed" do
      bq_query = ~s"""
      with a as (
        select 'test' as col
        from my_table t
        cross join unnest(t.metadata) as m
      ) select a.col from a
      """

      pg_query = ~s"""
      with a as (
        select 'test' as col
        from my_table t
      ) select a.col as col from a
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "CTE order by is " do
      bq_query = ~s"""
      with a as (
        select 'test' as col
        from my_table t
        order by cast(t.my_col as timestamp) desc
      ) select a.col from a
      """

      pg_query = ~s"""
      with a as (
        select 'test' as col
        from my_table t
        order by cast( (t.body ->> 'my_col') as timestamp) desc
        ) select a.col as col from a
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "CTE order by without from " do
      bq_query = ~s"""
      with a as (
        select 'test' as col
        from my_table t
        order by cast(t.my_col as timestamp) desc
      ) select 'tester' as col
      """

      pg_query = ~s"""
      with a as (
        select 'test' as col
        from my_table t
        order by cast( (t.body ->> 'my_col') as timestamp) desc
        ) select 'tester' as col
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "CTE cross join UNNESTs with filter reference" do
      bq_query = ~s"""
      with a as (
        select 'test' as col
        from my_table t
        cross join unnest(t.metadata) as m
        where m.project = '123'
      ) select a.col from a
      """

      pg_query = ~s"""
      with a as (
        select 'test' as col
        from my_table t
        where (body #>> '{metadata,project}') = '123'
        ) select a.col as col from a
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "CTE cross join UNNESTs with multiple from" do
      bq_query = ~s"""
      with c as (select '123' as val), a as (
        select 'test' as col
        from c, my_table t
        cross join unnest(t.metadata) as m
        where m.project = '123'
      ) select a.col from a
      """

      pg_query = ~s"""
      with c as (select '123' as val), a as (
        select 'test' as col
        from c, my_table t
        where (body #>> '{metadata,project}') = '123'
        ) select a.col as col from a
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "field references within a cast() are converted to ->> syntax for string casting" do
      bq_query = ~s|select cast(col as timestamp) as date from my_table|
      pg_query = ~s|select cast( (body ->> 'col') as timestamp) as date from my_table|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "field references within a DATE_TRUNC() are converted to ->> syntax for string casting" do
      bq_query = ~s|select DATE_TRUNC('day', col) as date from my_table|
      pg_query = ~s|select DATE_TRUNC('day',  (body ->> 'col')) as date from my_table|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "field references in left-right operators are converted to ->> syntax" do
      bq_query = ~s|select t.id = 'test' as value from my_table t|
      pg_query = ~s|select (t.body ->> 'id') = 'test' as value from my_table t|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "order by json query" do
      bq_query = ~s|select id from my_source t order by t.my_col|

      pg_query = ~s|select (body -> 'id') as id from my_source t order by (t.body -> 'my_col')|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    # test "cte WHERE identifiers are translated correctly"

    test "parameters without an alias are neither aliased nor converted to json queries" do
      bq_query = ~s|select @test, coalesce(@test, '') from my_source|
      pg_query = ~s|select $1::text, coalesce($2::text, '') from my_source|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "parameters are translated" do
      # test that substring of another arg is replaced correctly
      bq_query =
        ~s|select @test as arg1, @test_another as arg2, coalesce(@test, '') > @test as arg_copy|

      pg_query =
        ~s|select $1::text as arg1, $2::text as arg2, coalesce($3::text, '') > $4::text as arg_copy|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
      # determines sequence of parameters
      assert {:ok, %{1 => "test", 2 => "test_another", 4 => "test"}} =
               Sql.parameter_positions(bq_query)
    end

    test "quoted identifiers starting with @ are columns, not parameters" do
      bq_query = ~s|select `@field` as f, @p from my_source where `@field` = @p|

      pg_query =
        ~s|select (body -> '@field') as f, $1::text from my_source where (body ->> '@field') = $2::text|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
      assert {:ok, ["p"]} = Sql.parameters(bq_query)
      assert {:ok, %{1 => "p", 2 => "p"}} = Sql.parameter_positions(bq_query)
    end

    test "parameters compared with Eq are not cast to jsonb" do
      for bq_query <- [
            "select id from my_source where project = @project",
            "select id from my_source where @project = project"
          ] do
        {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
        assert translated =~ "$1::text"
        refute String.downcase(translated) =~ "jsonb"
      end
    end

    test "column compared with a column in a CTE is still cast to jsonb" do
      bq_query = "with c as (select a, b from my_source) select a from c where a = b"

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert String.downcase(translated) =~ "jsonb"
    end

    test "malformed table name when global bq project id is not set" do
      # if global bq project id is not set, the first part will be empty
      input =
        "SELECT body, event_message, timestamp FROM `.1_prod.b658a216_0aef_427e_bae8_9dfc68aad6dd`"

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, input)
      assert translated =~ ~s("log_events_b658a216_0aef_427e_bae8_9dfc68aad6dd")
    end

    test "custom schema prefixing" do
      input =
        "SELECT body, event_message, timestamp FROM `.1_prod.b658a216_0aef_427e_bae8_9dfc68aad6dd`"

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, input)
      assert translated =~ ~s("log_events_b658a216_0aef_427e_bae8_9dfc68aad6dd")
      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, input, "my_schema")
      assert translated =~ ~s("my_schema"."log_events_b658a216_0aef_427e_bae8_9dfc68aad6dd")
    end

    test "unix microsecond timestamp handling" do
      bq_query = ~s|select t.timestamp as ts from my_table t|

      pg_query = ~s|select (t.body -> 'timestamp') as ts from my_table t|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)

      # only convert if not in projection
      bq_query = ~s|select t.id as id from my_table t where t.timestamp is not null|

      pg_query =
        ~s|select (t.body -> 'id') as id from my_table t where (to_timestamp( (t.body ->> 'timestamp')::bigint / 1000000.0) AT TIME ZONE 'UTC') is not null|

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "special handling of timestamp field and date_trunc : " do
      bq_query = ~s"""
      with edge_logs as (select t.timestamp from  `cloudflare.logs.prod` t)
      select timestamp_trunc(t.timestamp, day) as timestamp from edge_logs t
      """

      pg_query = ~s"""
      with edge_logs as ( select (t.body -> 'timestamp') as timestamp from  "cloudflare.logs.prod" t )
      SELECT date_trunc('day', (to_timestamp( t.timestamp::bigint / 1000000.0) AT TIME ZONE 'UTC') ) AS timestamp FROM edge_logs t
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "special handling of timestamp field for binary ops" do
      bq_query = ~s"""
      with edge_logs as (select t.timestamp from  `cloudflare.logs.prod` t)
      select t.timestamp as timestamp from edge_logs t
      where t.timestamp > '2023-08-05T09:00:00.000Z'
      """

      pg_query = ~s"""
      with edge_logs as ( select (t.body -> 'timestamp') as timestamp from  "cloudflare.logs.prod" t )
      SELECT t.timestamp AS timestamp FROM edge_logs t
      where (to_timestamp(CAST(t.timestamp::TEXT AS BIGINT) / 1000000.0) AT TIME ZONE 'UTC') > '2023-08-05T09:00:00.000Z'
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "CTE fields in binary op are cast to text only when equal" do
      bq_query = ~s"""
      with edge_logs as (select t.id from  `cloudflare.logs.prod` t)
      select t.id as id from edge_logs t
      where t.id = '123'
      """

      pg_query = ~s"""
      with edge_logs as ( select (t.body -> 'id') as id from  "cloudflare.logs.prod" t )
      SELECT t.id AS id FROM edge_logs t
      where (cast(t.id as jsonb) #>> '{}') = '123'
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "translate in operator arguments to text" do
      bq_query = ~s"""
      select t.col as col from `my.source` t
      where t.col in ('val') and t.col not in ('other')
      """

      pg_query = ~s"""
      select (t.body -> 'col') as col from "my.source" t
      where (t.body ->> 'col') in ('val') and (t.body ->> 'col') not in ('other')
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "translate between operator sides to numeric" do
      bq_query = ~s"""
      select t.col as col from `my.source` t
      where t.col between 200 and 299
      """

      pg_query = ~s"""
      select (t.body -> 'col') as col from "my.source" t
      where (t.body ->> 'col')::numeric  between 200 and 299
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    test "translate >, >=, =, <, <=  operator to numeric if comparison side is a number" do
      bq_query = ~s"""
      with mytable as (select f.col as col from `my.source` f)
      select t.col as col from mytable t
      where t.col >= 123
        and t.col <= 123
        and t.col = 123
        and t.col > 123
        and t.col < 123
        and 123 >= t.col
        and 123 <= t.col
        and 123 = t.col
        and 123 > t.col
        and 123 < t.col
      """

      pg_query = ~s"""
      with mytable as (select (f.body -> 'col') as col from "my.source" f)
      select t.col as col from mytable t
      where (t.col::jsonb #>> '{}')::numeric  >= 123
        and (t.col::jsonb #>> '{}')::numeric  <= 123
        and (t.col::jsonb #>> '{}')::numeric  = 123
        and (t.col::jsonb #>> '{}')::numeric  > 123
        and (t.col::jsonb #>> '{}')::numeric  < 123
        and 123 >= (t.col::jsonb #>> '{}')::numeric
        and 123 <= (t.col::jsonb #>> '{}')::numeric
        and 123 = (t.col::jsonb #>> '{}')::numeric
        and 123 > (t.col::jsonb #>> '{}')::numeric
        and 123 < (t.col::jsonb #>> '{}')::numeric
      """

      {:ok, translated} = Sql.translate(:bq_sql, :pg_sql, bq_query)
      assert_semantically_equal(translated, pg_query)
    end

    # functions metrics
    # test "APPROX_QUANTILES is translated"
    # tes "offset() and indexing is translated"
  end

  defp setup_postgres_backend(_context) do
    repo = Application.get_env(:logflare, Logflare.Repo)

    config = %{
      url:
        "postgresql://#{repo[:username]}:#{repo[:password]}@#{repo[:hostname]}/#{repo[:database]}"
    }

    user = insert(:user)
    source = insert(:source, user: user, name: "c.d.e")
    backend = insert(:backend, type: :postgres, sources: [source], config: config)

    pid = start_supervised!({AdaptorSupervisor, {source, backend}})

    on_exit(fn ->
      PostgresAdaptor.destroy_instance({source, backend})
    end)

    %{source: source, backend: backend, pid: pid, user: user}
  end

  defp insert_log_event(%{source: source, backend: backend}, event) do
    log_event =
      Logflare.LogEvent.make(
        event,
        %{source: source}
      )

    PostgresAdaptor.insert_log_event(source, backend, log_event)
  end

  # sqlparser 0.53+ records source-location metadata on the AST
  # (`span` byte offsets and `*_token` keys such as `select_token`).
  # The crate treats these as non-semantic. Its `AttachedToken`/span comparisons ignore them
  # but the NIF serializes them to JSON, so a plain `==` on the decoded ASTs would fail
  # on cosmetic differences (e.g. a lowercase `select` vs the rendered `SELECT`).
  #
  # These helpers compare two SQL strings for semantic equality by stripping that
  # metadata first, mirroring the crate's own equality semantics.
  defp assert_semantically_equal(actual_sql, expected_sql) do
    assert {:ok, actual_ast} = Sql.Parser.parse("postgres", actual_sql)
    assert {:ok, expected_ast} = Sql.Parser.parse("postgres", expected_sql)
    assert strip_source_metadata(actual_ast) == strip_source_metadata(expected_ast)
  end

  defp strip_source_metadata(%{} = node) do
    node
    |> Enum.reject(fn {key, _value} -> key == "span" or String.ends_with?(key, "_token") end)
    |> Map.new(fn {key, value} -> {key, strip_source_metadata(value)} end)
  end

  defp strip_source_metadata(list) when is_list(list),
    do: Enum.map(list, &strip_source_metadata/1)

  defp strip_source_metadata(other), do: other
end
