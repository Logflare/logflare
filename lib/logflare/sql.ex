defmodule Logflare.Sql do
  @moduledoc """
  SQL parsing and transformation based on open source parser.

  This module provides the main interface with the rest of the app.
  """

  import Logflare.Utils.Guards

  require Logger

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Cache.CachexOps
  alias Logflare.Endpoints
  alias Logflare.Endpoints.ClickHouseSqlSettings
  alias Logflare.QueryContext
  alias Logflare.Repo
  alias Logflare.SingleTenant
  alias Logflare.Sources.Catalog
  alias Logflare.Sources.Catalog.Cache, as: SourceCatalog
  alias Logflare.Sql.AstUtils
  alias Logflare.Sql.BigQueryConsumer
  alias Logflare.Sql.BigQuerySandbox
  alias Logflare.Sql.ClickHouseConsumer
  alias Logflare.Sql.ClickHouseSandbox
  alias Logflare.Sql.DialectTransformer
  alias Logflare.Sql.DialectTranslation
  alias Logflare.Sql.Parser
  alias Logflare.Sql.PostgresTables
  alias Logflare.User
  alias Logflare.Users

  @valid_query_languages ~w(bq_sql ch_sql pg_sql)a

  @typep query_language :: :bq_sql | :ch_sql | :pg_sql

  @bq_restricted_functions [
    "external_query",
    "session_user"
  ]

  @dml_statement_keys ~w(Delete Insert Update Truncate Merge Drop ShowVariable Copy SetVariable Grant Revoke CreateTable CreateFunction AlterTable AlterSystem Execute Do CreateView Call)

  # Postgres validation blocks the functions with these prefixes, plus the
  # non-prefixed functions below. The small allowlist exempts
  # benign helpers users embed in analytics SELECTs.
  @pg_safe_prefixed_functions ~w(
    pg_typeof
    pg_size_pretty
    pg_column_size
  )

  # sqlparser emits `current_role` as a bare `Identifier`, not a `Function`,
  # so it bypasses @pg_other_restricted_functions. Block at the identifier level.
  @pg_bareword_restricted_identifiers ~w(
    current_role
  )

  @pg_restricted_prefixes ~w(
    autoprewarm_
    binary_upgrade_
    brin_
    bt_index_
    bt_metap
    bt_multi_page_
    bt_page_
    citus_
    crosstab
    dblink
    dbms_
    file_fdw_
    gin_leafpage_
    gin_metapage_
    gin_page_
    gist_page_
    hash_bitmap_
    hash_metapage_
    hash_page_
    heap_force_
    heap_page_
    hypopg
    lo_
    pg_
    pgr_
    pgrowlocks
    pgstat
    plpgsql_
    postgres_fdw_
    run_command_on_
    ssl_
    txid_
    utl_
  )

  # Includes the schemas of common extensions, because every part of a function
  # name is checked.
  @pg_other_restricted_functions ~w(
    ag_catalog
    amvalidate
    bag_eq
    bag_has
    bag_hasnt
    bag_ne
    connectby
    cron
    current_catalog
    current_database
    current_query
    current_role
    current_schema
    current_schemas
    current_setting
    current_user
    currtid2
    currval
    cursor_to_xml
    cursor_to_xmlschema
    cypher
    database_to_xml
    database_to_xml_and_xmlschema
    database_to_xmlschema
    do_tap
    duckdb
    fsm_page_contents
    get_raw_page
    getpgusername
    gin_clean_pending_list
    graphql
    heap_tuple_infomask_flags
    http
    http_delete
    http_get
    http_head
    http_list_curlopt
    http_patch
    http_post
    http_put
    http_reset_curlopt
    http_set_curlopt
    index_advisor
    inet_client_addr
    inet_client_port
    inet_server_addr
    inet_server_port
    is_empty
    isnt_empty
    lastval
    lives_ok
    loread
    lowrite
    net
    nextval
    page_checksum
    page_header
    partman
    performs_ok
    performs_within
    pgmq
    pgroonga_command
    pgsodium
    pgtle
    query_to_xml
    query_to_xml_and_xmlschema
    query_to_xmlschema
    realtime
    repack
    results_eq
    results_ne
    row_eq
    runtests
    schema_to_xml
    schema_to_xml_and_xmlschema
    schema_to_xmlschema
    session_user
    set_config
    set_eq
    set_has
    set_hasnt
    set_limit
    set_ne
    setseed
    setval
    table_to_xml
    table_to_xml_and_xmlschema
    table_to_xmlschema
    throws_ilike
    throws_imatching
    throws_like
    throws_matching
    throws_ok
    ts_rewrite
    ts_stat
    tuple_data_split
    vault
    verify_heapam
    version
    xpath_table
    xslt_process
  )

  @ch_restricted_functions [
    "azureblobstorage",
    "buildid",
    "cluster",
    "connectionid",
    "currentdatabase",
    "currentprofiles",
    "currentroles",
    "currentschemas",
    "currentuser",
    "defaultprofiles",
    "defaultroles",
    "deltalake",
    "displayname",
    "enabledprofiles",
    "enabledroles",
    "file",
    "filesystemavailable",
    "filesystemcapacity",
    "filesystemunreserved",
    "fqdn",
    "gcs",
    "getclienthttpheader",
    "getmacro",
    "getmergetreesetting",
    "getoskernelversion",
    "getserverport",
    "getserversetting",
    "getsetting",
    "getsettingordefault",
    "hasthreadfuzzer",
    "hdfs",
    "hostname",
    "hudi",
    "iceberg",
    "jdbc",
    "mongodb",
    "mysql",
    "odbc",
    "postgresql",
    "redis",
    "remote",
    "remotesecure",
    "s3",
    "showcertificate",
    "sleep",
    "sleepeachrow",
    "sqlite",
    "tcpport",
    "uptime",
    "url",
    "version",
    "zookeepersessionuptime"
  ]

  @allowed_clickhouse_settings [
    "distributed_index_analysis",
    "enable_multiple_prewhere_read_steps",
    "enable_parallel_replicas",
    "force_data_skipping_indices",
    "force_index_by_date",
    "force_primary_key",
    "join_algorithm",
    "max_parallel_replicas",
    "optimize_aggregation_in_order",
    "optimize_move_to_prewhere",
    "optimize_move_to_prewhere_if_final",
    "optimize_read_in_order",
    "optimize_read_in_window_order",
    "optimize_use_implicit_projections",
    "query_plan_direct_read_from_text_index",
    "query_plan_text_index_add_hint",
    "text_index_hint_max_selectivity",
    "use_query_condition_cache",
    "use_skip_indexes",
    "use_skip_indexes_for_disjunctions",
    "use_skip_indexes_if_final"
  ]

  @doc """
  Formats a SQL query string for display.

  Keyword capitalization is disabled to avoid corrupting case-sensitive
  identifiers (e.g. a `logs` CTE being rewritten to `LOGS`).
  """
  @spec format(query :: String.t()) :: {:ok, String.t()}
  def format(query) when is_binary(query) do
    SqlFmt.format_query(query, uppercase: false)
  end

  @doc """
  Converts a language atom to its corresponding dialect.

  ## Examples

      iex> Logflare.Sql.to_dialect(:bq_sql)
      "bigquery"

      iex> Logflare.Sql.to_dialect(:ch_sql)
      "clickhouse"

      iex> Logflare.Sql.to_dialect(:pg_sql)
      "postgres"
  """
  @spec to_dialect(query_language()) :: String.t()
  defdelegate to_dialect(language), to: DialectTransformer

  @doc """
  Expands entity names that match query names into a subquery
  """
  @spec expand_subqueries(
          query_language(),
          input :: String.t(),
          queries :: [AlertQuery.t() | Endpoints.EndpointQuery.t()]
        ) ::
          {:ok, String.t()} | {:error, String.t()}
  def expand_subqueries(language, "", queries)
      when language in @valid_query_languages and is_list(queries),
      do: {:error, "Query cannot be empty"}

  def expand_subqueries(_language, input, []), do: {:ok, input}

  def expand_subqueries(language, input, queries)
      when language in @valid_query_languages and is_non_empty_binary(input) and is_list(queries) do
    with parser_dialect <- to_dialect(language),
         {:ok, statements} <- Parser.parse(parser_dialect, input),
         eligible_queries = Enum.filter(queries, &(&1.language == language)),
         {:ok, subqueries} <-
           parse_referenced_subqueries(statements, eligible_queries, parser_dialect) do
      expand_statements(statements, subqueries, parser_dialect, eligible_queries, input)
    end
  end

  @spec expand_statements([map()], map(), String.t(), list(), String.t()) ::
          {:ok, String.t()} | {:error, String.t()}
  defp expand_statements(_statements, subqueries, _dialect, _queries, input)
       when map_size(subqueries) == 0,
       do: {:ok, input}

  defp expand_statements(statements, subqueries, dialect, [query | _rest], _input) do
    statements
    |> AstUtils.transform_recursive(subqueries, &replace_subquery_reference/2)
    |> to_string_logging_round_trip(dialect,
      user_id: query.user_id,
      expanded_queries: subqueries |> Map.keys() |> Enum.sort() |> Enum.join(",")
    )
  end

  @spec to_string_logging_round_trip([map()], String.t(), keyword()) ::
          {:ok, String.t()} | {:error, String.t()}
  defp to_string_logging_round_trip(statements, dialect, metadata) do
    case Parser.to_string_verified(statements, dialect) do
      {:ok, sql} ->
        {:ok, sql}

      {:error, reason} ->
        Logger.warning(
          "Rewritten saved SQL changes when parsed again",
          [dialect: dialect, error_string: reason] ++ metadata
        )

        Parser.to_dialect_string(statements, dialect)
    end
  end

  @doc """
  Transforms and validates a SQL query for the specified dialect,
  which can be BigQuery (`:bq_sql`), ClickHouse (`:ch_sql`), or PostgreSQL (`:pg_sql`).

  The query is parsed, validated, and transformed to include fully-qualified table names
  appropriate for the target backend.

  Integer user IDs use uncached settings by default. Endpoint execution opts into
  `consistency: :cached`; these primary-backed snapshots are invalidated after
  application commits and by WAL, and are always bypassed inside transactions.

  ## Validation Rules

  All queries are validated to ensure:
  - Only SELECT statements are allowed (DML is blocked)
  - Single query only (no multiple statements)
  - No wildcard selects (`SELECT *`)
  - No restricted functions (managed using module attributes `@bq_restricted_functions` and `@ch_restricted_functions`)
  - All referenced tables/sources exist

  ## Sandboxed Queries

  BigQuery and ClickHouse support sandboxed queries via tuple input `{cte_query, consumer_query}`.
  This allows secure, parameterized endpoints where consumers can provide custom SQL while
  being restricted to pre-defined data subsets via CTEs.

  PostgreSQL does not currently support sandboxed queries.

  ## Examples

  Basic query transformation:

      transform(:bq_sql, "select a from my_table", user)
      # => {:ok, "select a from `my_project.my_dataset.source_token`"}

      transform(:ch_sql, "select a from my_table", user)
      # => {:ok, "select a from my_clickhouse_table"}

  Sandboxed query (BigQuery and ClickHouse only):

      cte = "with filtered as (select a from my_table where a > 0) select a from filtered"
      consumer_query = "select a from filtered where a < 100"

      transform(:bq_sql, {cte, consumer_query}, user)
      # => {:ok, "with filtered as (select a from `project.dataset.token` where a > 0) select a from filtered where a < 100"}

      transform(:ch_sql, {cte, consumer_query}, user)
      # => {:ok, "with filtered as (select a from my_clickhouse_table where a > 0) select a from filtered where a < 100"}
  """
  @typep input :: String.t() | {String.t(), String.t()}
  @spec transform(
          language :: query_language(),
          query :: input(),
          user_or_user_id :: User.t() | pos_integer() | nil,
          opts :: [consistency: :fresh | :cached, allow_clickhouse_sql_settings: boolean()]
        ) ::
          {:ok, String.t()} | {:error, String.t() | :database_unavailable}
  def transform(lang, input, user_or_user_id, opts \\ [])

  def transform(lang, input, user_id, opts) when is_integer(user_id) do
    case transformation_user(user_id, Keyword.get(opts, :consistency, :fresh)) do
      %User{} = user -> transform(lang, input, user, opts)
      nil -> {:error, "User not found"}
      {:error, :database_unavailable} = error -> error
    end
  end

  # clickhouse with sandboxed query support
  def transform(:ch_sql = language, input, %User{} = user, opts) do
    {query, sandboxed_query} =
      case input do
        q when is_non_empty_binary(q) -> {q, nil}
        other when is_tuple(other) -> other
      end

    sql_dialect = to_dialect(language)
    Logger.metadata(query_string: query, user_id: user.id)

    with sources when is_list(sources) <- SourceCatalog.list_by_user(user),
         source_mapping = source_mapping(sources),
         {:ok, statements} <- Parser.parse(sql_dialect, query),
         {:ok, sandboxed_query_ast} <- sandboxed_ast(sandboxed_query, sql_dialect),
         base_data = %{
           sources: sources,
           source_mapping: source_mapping,
           source_names: Map.keys(source_mapping),
           sandboxed_query: sandboxed_query,
           sandboxed_query_ast: sandboxed_query_ast,
           ast: statements,
           dialect: sql_dialect,
           allow_clickhouse_sql_settings: Keyword.get(opts, :allow_clickhouse_sql_settings, false)
         },
         data = DialectTransformer.ClickHouse.build_transformation_data(user, base_data),
         :ok <- validate_query(statements, data),
         :ok <- ClickHouseSqlSettings.validate_sandboxed(statements, sandboxed_query_ast),
         :ok <- maybe_validate_sandboxed_query_ast({statements, sandboxed_query_ast}, data) do
      consumer_ast =
        ClickHouseConsumer.parenthesize_current_timestamp(sandboxed_query_ast, sandboxed_query)

      statements
      |> do_transform(%{data | sandboxed_query_ast: consumer_ast})
      |> serialize_clickhouse(consumer_ast)
    end
  end

  # postgres (no sandboxed query support)
  def transform(:pg_sql = language, query, %User{} = user, _opts) do
    sql_dialect = to_dialect(language)
    Logger.metadata(query_string: query, user_id: user.id)

    with sources when is_list(sources) <- SourceCatalog.list_by_user(user),
         source_mapping = source_mapping(sources),
         {:ok, statements} <- Parser.parse(sql_dialect, query),
         data = %{
           sources: sources,
           source_mapping: source_mapping,
           source_names: Map.keys(source_mapping),
           dialect: sql_dialect,
           ast: statements,
           user_project_id: nil,
           logflare_project_id: nil,
           sandboxed_query_ast: nil
         },
         :ok <- validate_query(statements, data),
         transformed = do_transform(statements, data),
         tables = MapSet.new(sources, &postgres_table_name/1),
         :ok <- PostgresTables.validate(transformed, &(match?([_], &1) and hd(&1) in tables)) do
      Parser.to_string_verified(transformed, "postgres")
    end
  end

  # default to bq_sql
  def transform(lang, input, %User{} = user, _opts) when lang in [:bq_sql, nil] do
    {query, sandboxed_query} =
      case input do
        q when is_non_empty_binary(q) -> {q, nil}
        other when is_tuple(other) -> other
      end

    Logger.metadata(query_string: query, user_id: user.id)

    with sources when is_list(sources) <- SourceCatalog.list_by_user(user),
         source_mapping = source_mapping(sources),
         {:ok, statements} <- Parser.parse("bigquery", query),
         {:ok, sandboxed_query_ast} <- sandboxed_ast(sandboxed_query, "bigquery"),
         base_data = %{
           sources: sources,
           source_mapping: source_mapping,
           source_names: Map.keys(source_mapping),
           sandboxed_query: sandboxed_query,
           sandboxed_query_ast: sandboxed_query_ast,
           ast: statements,
           dialect: "bigquery"
         },
         data = DialectTransformer.BigQuery.build_transformation_data(user, base_data),
         :ok <- validate_query(statements, data),
         :ok <- maybe_validate_sandboxed_query_ast({statements, sandboxed_query_ast}, data) do
      data = %{data | sandboxed_query_ast: sandboxed_query_ast}

      statements
      |> do_transform(data)
      |> serialize_bigquery()
    end
  end

  # Handle nil user case (e.g., during form validation)
  def transform(language, query, nil, _opts) when language in [:ch_sql, :pg_sql, :bq_sql, nil] do
    {:ok, query}
  end

  defp transformation_user(user_id, :fresh), do: Users.get(user_id)
  defp transformation_user(user_id, :cached), do: QueryContext.get_user(user_id)

  @doc """
  Translates BigQuery SQL to PostgreSQL SQL.
  """
  @spec translate(
          from :: :bq_sql,
          to :: :pg_sql,
          query :: String.t(),
          schema_prefix :: String.t() | nil
        ) :: {:ok, String.t()} | {:error, String.t()}
  def translate(:bq_sql, :pg_sql, query, schema_prefix \\ nil) when is_non_empty_binary(query) do
    DialectTranslation.translate_bq_to_pg(query, schema_prefix)
  end

  @doc """
  Applies the rules for Postgres queries to SQL returned by `translate/4`.

  Tables other than CTEs must be the log event tables of the `original` BigQuery query, in
  `schema_prefix` when it is set. Returns the SQL to run.
  """
  @spec verify_translated(
          query :: String.t(),
          original :: String.t(),
          schema_prefix :: String.t() | nil
        ) :: {:ok, String.t()} | {:error, String.t()}
  def verify_translated(query, original, schema_prefix)
      when is_non_empty_binary(query) and is_non_empty_binary(original) do
    with {:ok, original_statements} <- Parser.parse("bigquery", original),
         :ok <- original_statements |> table_names() |> check_log_events_names(),
         names = original_statements |> DialectTranslation.convert_statements() |> table_names(),
         tables = log_events_tables(names, schema_prefix),
         {:ok, statements} <- Parser.parse("postgres", query),
         :ok <- validate_query_shape(statements, %{dialect: "postgres"}),
         :ok <- PostgresTables.validate(statements, &(&1 in tables)),
         :ok <- check_same_log_events_tables(statements, tables),
         do: Parser.to_string_verified(statements, "postgres")
  end

  @spec table_names([map()]) :: [String.t()]
  defp table_names(statements) do
    AstUtils.collect_from_ast(statements, fn
      {"Table", %{"name" => [_ | _] = parts}} ->
        {:collect, parts |> AstUtils.object_name_values() |> Enum.join(".")}

      _node ->
        :skip
    end)
  end

  # These names are reserved for the translation.
  @spec check_log_events_names([String.t()]) :: :ok | {:error, String.t()}
  defp check_log_events_names(names) do
    case Enum.find(names, &log_events_name?/1) do
      nil -> :ok
      name -> {:error, "can't find source #{name}"}
    end
  end

  # The printed SQL must name the same tables as the translation. `tables` are those the
  # translation prints, not all those the original names.
  @spec check_same_log_events_tables([map()], [[String.t()]]) :: :ok | {:error, String.t()}
  defp check_same_log_events_tables(statements, tables) do
    expected = Enum.map(tables, &(&1 |> Enum.join(".") |> String.downcase()))

    found =
      statements
      |> table_names()
      |> Enum.filter(&log_events_name?/1)
      |> Enum.map(&String.downcase/1)

    if Enum.sort(found) == Enum.sort(expected),
      do: :ok,
      else: {:error, "Unsupported query syntax"}
  end

  defp log_events_name?(name), do: name =~ ~r/(\A|\.)log_events_\w{36}\z/i

  @spec log_events_tables([String.t()], String.t() | nil) :: [[String.t()]]
  defp log_events_tables(names, schema_prefix) do
    Enum.flat_map(names, fn name ->
      case Regex.run(~r/\A[\w-]*\.[\w-]+\.(\w{36})\z/, name) do
        [_name, token] when is_nil(schema_prefix) -> [["log_events_" <> token]]
        [_name, token] -> [[schema_prefix, "log_events_" <> token]]
        nil -> []
      end
    end)
  end

  defp postgres_table_name(%{token: token}),
    do: "log_events_" <> String.replace(to_string(token), "-", "_")

  @doc """
  Returns a name-token mapping of all sources detected in the query.

  Excludes any unrecognized names (such as fully-qualified names).

  ### Example

    iex> sources("select a from my_table", %User{...})
    {:ok, %{"my_table" => "abced-weqqwe-..."}}
  """
  @spec sources(query :: String.t(), user :: User.t(), opts :: Keyword.t()) ::
          {:ok, %{String.t() => String.t()}} | {:error, String.t() | :database_unavailable}
  def sources(query, user, opts \\ []) when is_list(opts) do
    dialect = Keyword.get(opts, :dialect, "bigquery")

    with sources when is_list(sources) <- SourceCatalog.list_by_user(user),
         {:ok, ast} <- Parser.parse(dialect, query) do
      source_names = for s <- sources, do: s.name
      source_mapping = Map.new(sources, &{&1.name, &1})

      names =
        ast
        |> find_all_source_names()
        |> Enum.filter(fn name -> name in source_names end)

      {:ok, build_source_token_map(names, source_mapping)}
    end
  end

  defp build_source_token_map(names, source_mapping) do
    for name <- names, into: %{} do
      token =
        source_mapping
        |> Map.get(name)
        |> Map.get(:token)
        |> then(fn
          v when is_atom_value(v) -> Atom.to_string(v)
          v -> v
        end)

      {name, token}
    end
  end

  @doc """
  Extracts the raw table names found in a SQL query.

  Useful for determining which sources are referenced before having a full source mapping.
  Set `:include_cte_aliases` to include CTE relation names when checking for named-query expansion.

  ### Example

      iex> extract_table_names("SELECT * FROM `my.source` WHERE id = 1")
      {:ok, ["my.source"]}
  """
  @spec extract_table_names(String.t(), Keyword.t()) :: {:ok, [String.t()]} | {:error, String.t()}
  def extract_table_names(query, opts \\ []) when is_list(opts) do
    dialect = Keyword.get(opts, :dialect, "bigquery")

    with {:ok, ast} <- Parser.parse(dialect, query) do
      {:ok, find_all_source_names(ast, opts)}
    end
  end

  @doc """
  Extract out parameters from the SQL string.

  ### Example

    iex> query = "select f.to from my_table f where f.to = @something"
    iex> parameters(query)
    {:ok, ["something"]}
  """
  @spec parameters(String.t(), Keyword.t()) :: {:ok, [String.t()]} | {:error, String.t()}
  def parameters(query, opts \\ []) when is_list(opts) do
    dialect = Keyword.get(opts, :dialect, "bigquery")

    with {:ok, ast} <- Parser.parse(dialect, query) do
      {:ok, AstUtils.extract_parameters(ast)}
    end
  end

  @doc """
  Returns parameter positions mapped to their names.

  ### Example
  iex> parameter_positions("select @test as testing")
  %{1 => "test"}
  """
  @spec parameter_positions(query :: String.t(), opts :: Keyword.t()) ::
          {:ok, %{integer() => String.t()}}
  def parameter_positions(query, opts \\ []) when is_non_empty_binary(query) and is_list(opts) do
    {:ok, parameters} = parameters(query, opts)
    {:ok, do_parameter_positions_mapping(query, parameters)}
  end

  @doc """
  Checks if a query contains a Common Table Expression (CTE).
  """
  @spec contains_cte?(query :: String.t(), opts :: Keyword.t()) :: boolean()
  def contains_cte?(query, opts \\ []) when is_list(opts) do
    dialect = Keyword.get(opts, :dialect, "bigquery")

    with {:ok, ast} <- Parser.parse(dialect, query),
         [_ | _] <- do_extract_cte_aliases(ast) do
      true
    else
      _ -> false
    end
  end

  @doc """
  Extracts CTE (Common Table Expression) aliases from a SQL query.

  Returns a list of CTE table names defined in the query's WITH clause.

  ## Examples

      iex> Logflare.Sql.extract_cte_aliases("WITH errors AS (SELECT * FROM logs) SELECT * FROM errors")
      {:ok, ["errors"]}

      iex> Logflare.Sql.extract_cte_aliases("SELECT * FROM logs")
      {:ok, []}
  """
  @spec extract_cte_aliases(query :: String.t(), opts :: Keyword.t()) ::
          {:ok, [String.t()]} | {:error, String.t()}
  def extract_cte_aliases(query, opts \\ []) when is_non_empty_binary(query) and is_list(opts) do
    dialect = Keyword.get(opts, :dialect, "bigquery")

    with {:ok, ast} <- Parser.parse(dialect, query) do
      {:ok, do_extract_cte_aliases(ast)}
    end
  end

  @doc """
  Updates source names in a query based on a token mapping.

  ### Example

  iex> source_mapping("select a from old_table_name", %{"old_table_name"=> "abcde-fg123-..."}, %User{})
  {:ok, "select a from new_table_name"}
  """
  @spec source_mapping(
          query :: String.t(),
          user :: User.t() | pos_integer(),
          mapping :: map() | nil,
          opts :: Keyword.t()
        ) ::
          {:ok, String.t()} | {:error, String.t() | :database_unavailable}
  def source_mapping(query, user, mapping, opts \\ [])

  def source_mapping(query, %User{id: user_id}, mapping, opts) do
    source_mapping(query, user_id, mapping, opts)
  end

  def source_mapping(query, user_id, nil, opts) when is_list(opts) and is_integer(user_id) do
    source_mapping(query, user_id, %{}, opts)
  end

  def source_mapping(query, user_id, mapping, opts) when is_list(opts) and is_integer(user_id) do
    dialect = Keyword.get(opts, :dialect, "bigquery")

    with {:ok, ast} <- Parser.parse(dialect, query),
         referenced_mapping = Map.take(mapping, find_all_source_names(ast)),
         {:ok, sources} <- sources_for_mapping(user_id, referenced_mapping) do
      ast
      |> replace_old_source_names(%{sources: sources, mapping: mapping})
      |> print_renamed_sources(ast, query, dialect, user_id)
    end
  end

  @spec print_renamed_sources([map()], [map()], String.t(), String.t(), pos_integer()) ::
          {:ok, String.t()} | {:error, String.t()}
  defp print_renamed_sources(ast, ast, query, _dialect, _user_id), do: {:ok, query}

  defp print_renamed_sources(renamed_ast, _ast, _query, dialect, user_id),
    do: to_string_logging_round_trip(renamed_ast, dialect, user_id: user_id)

  defp sources_for_mapping(user_id, mapping) do
    with sources when is_list(sources) <- SourceCatalog.list_by_user(user_id) do
      if missing_mapped_source(mapping, sources) do
        fresh_sources_for_mapping(user_id, mapping)
      else
        {:ok, sources}
      end
    end
  end

  @spec fresh_sources_for_mapping(pos_integer(), map()) ::
          {:ok, [Logflare.Sources.Source.t()]} | {:error, String.t() | :database_unavailable}
  defp fresh_sources_for_mapping(user_id, mapping) do
    result =
      CachexOps.commit_or_ignore(fn ->
        Repo.with_primary(fn -> Catalog.list_by_user(user_id) end)
      end)

    with sources when is_list(sources) <-
           CachexOps.fetch_value(SourceCatalog, {:list_by_user, [user_id]}, result) do
      case missing_mapped_source(mapping, sources) do
        nil -> {:ok, sources}
        {name, _token} -> {:error, "can't find source #{name}"}
      end
    end
  end

  defp missing_mapped_source(mapping, sources) do
    tokens = MapSet.new(sources, &to_string(&1.token))
    Enum.find(mapping, fn {_name, token} -> not MapSet.member?(tokens, token) end)
  end

  @spec parse_referenced_subqueries(
          [map()],
          [AlertQuery.t() | Endpoints.EndpointQuery.t()],
          String.t()
        ) ::
          {:ok, map()} | {:error, String.t()}
  defp parse_referenced_subqueries(ast, queries, dialect) do
    ast
    |> AstUtils.collect_from_ast(&collect_subquery_reference/1)
    |> Enum.uniq()
    |> Stream.map(fn name -> Enum.find(queries, &(&1.name == name)) end)
    |> Enum.reduce_while({:ok, %{}}, fn
      nil, acc ->
        {:cont, acc}

      query, {:ok, bodies} ->
        case Parser.parse(dialect, query.query) do
          {:ok, [%{"Query" => body}]} -> {:cont, {:ok, Map.put(bodies, query.name, body)}}
          {:ok, _} -> {:halt, {:error, "Only SELECT queries can be used as subqueries"}}
          {:error, _} = error -> {:halt, error}
        end
    end)
  end

  @spec collect_subquery_reference(term()) :: {:collect, String.t()} | :skip
  defp collect_subquery_reference({"relation", %{"Table" => %{"name" => [_ | _] = parts}}}),
    do: {:collect, subquery_reference_name(parts)}

  defp collect_subquery_reference(_node), do: :skip

  @spec subquery_reference_name([map()]) :: String.t()
  defp subquery_reference_name(parts),
    do: parts |> AstUtils.object_name_values() |> Enum.join(".")

  @spec replace_subquery_reference(term(), map()) :: term()
  defp replace_subquery_reference(
         {"relation", %{"Table" => %{"alias" => table_alias, "name" => [_ | _] = parts}}} = node,
         subqueries
       ) do
    case Map.fetch(subqueries, subquery_reference_name(parts)) do
      {:ok, body} ->
        {"relation",
         %{
           "Derived" => %{
             "alias" => table_alias,
             "lateral" => false,
             "sample" => nil,
             "subquery" => body
           }
         }}

      :error ->
        node
    end
  end

  defp replace_subquery_reference(node, _subqueries), do: {:recurse, node}

  @spec serialize_clickhouse([map()], [map()] | nil) :: {:ok, String.t()} | {:error, String.t()}
  defp serialize_clickhouse(statements, nil) do
    with :ok <- ClickHouseSandbox.validate_identifiers(statements),
         do: Parser.to_string_verified(statements, "clickhouse")
  end

  defp serialize_clickhouse(statements, _consumer),
    do: Parser.to_string(statements, sandboxed_clickhouse_sql: true)

  @spec serialize_bigquery([map()]) :: {:ok, String.t()} | {:error, String.t()}
  defp serialize_bigquery(statements) do
    with :ok <- BigQuerySandbox.validate(statements),
         do: Parser.to_string_verified(statements, "bigquery")
  end

  defp sandboxed_ast(query, dialect) when is_non_empty_binary(query),
    do: Parser.parse(dialect, query)

  defp sandboxed_ast(_, _), do: {:ok, nil}

  # applies to both ctes, sandboxed queries, and non-ctes
  defp validate_query(ast, data) when is_list(ast) do
    with :ok <- validate_query_shape(ast, data), do: check_all_sources_allowed(ast, data)
  end

  defp validate_query_shape(ast, %{dialect: dialect} = data) do
    with :ok <- check_single_query_only(ast),
         :ok <- check_select_statement_only(ast, dialect),
         :ok <- check_cte_names(ast, dialect),
         :ok <- maybe_check_restricted_functions(ast, dialect, data),
         :ok <- maybe_check_restricted_settings(ast, dialect, data) do
      has_wildcard_in_select(ast)
    end
  end

  # BigQuery reads a quoted name containing dots as a table path, so a dotted CTE name can't be
  # told apart from a table reference.
  defp check_cte_names(ast, "bigquery") do
    if Enum.any?(do_extract_cte_aliases(ast), &String.contains?(&1, ".")),
      do: {:error, "CTE names cannot contain \".\""},
      else: :ok
  end

  defp check_cte_names(_ast, _dialect), do: :ok

  defp validate_consumer_query(ast, %{dialect: "bigquery"} = data),
    do: validate_query_shape(ast, data)

  defp validate_consumer_query(ast, data), do: validate_query(ast, data)

  defp maybe_check_restricted_functions(ast, dialect, data)
       when dialect in ~w(bigquery clickhouse postgres),
       do: has_restricted_functions(ast, data)

  defp maybe_check_restricted_functions(_ast, _dialect, _data), do: :ok

  defp maybe_check_restricted_settings(ast, "clickhouse", %{allow_clickhouse_sql_settings: true}) do
    with {:ok, stripped, _requests} <- ClickHouseSqlSettings.split_requests(ast),
         do: has_restricted_settings(stripped)
  end

  defp maybe_check_restricted_settings(ast, "clickhouse", _data), do: has_restricted_settings(ast)
  defp maybe_check_restricted_settings(_ast, _dialect, _data), do: :ok

  defp maybe_validate_sandboxed_query_ast({cte_ast, ast}, %{dialect: dialect} = data)
       when is_list(ast) do
    with :ok <- validate_consumer_query(ast, data),
         :ok <- validate_consumer_sources(dialect, cte_ast, ast),
         :ok <- validate_sandboxed_query_ast(ast, data) do
      :ok
    end
  end

  defp maybe_validate_sandboxed_query_ast(_, _data), do: :ok

  defp check_all_sources_allowed(statement, data),
    do: check_all_sources_allowed(statement, :ok, data)

  defp check_all_sources_allowed(_kv, {:error, _} = err, _data), do: err

  defp check_all_sources_allowed(
         {"Table", %{"name" => name}},
         _acc,
         %{
           source_names: source_names,
           user_project_id: user_project_id,
           logflare_project_id: logflare_project_id,
           sandboxed_query_ast: sandboxed_query_ast,
           ast: ast
         } = data
       )
       when is_list(name) do
    user_query_datasets = Map.get(data, :user_query_datasets, [])

    cte_names = do_extract_cte_aliases(ast)

    sandboxed_cte_names =
      if sandboxed_query_ast, do: do_extract_cte_aliases(sandboxed_query_ast), else: []

    qualified_name = name |> AstUtils.object_name_values() |> Enum.join(".")

    # A CTE is referenced by a single-part name, the same rule the rewriter uses.
    cte_reference? =
      match?([_part], name) and qualified_name in (cte_names ++ sandboxed_cte_names)

    [qualified_name]
    # remove known names
    |> Enum.reject(fn name ->
      cond do
        cte_reference? ->
          true

        name in source_names ->
          true

        SingleTenant.single_tenant?() and
            project_fully_qualified_name?(name, logflare_project_id) ->
          # single tenant mode, allow user to use the global BQ project id
          true

        user_project_id not in [nil, logflare_project_id] ->
          project_dataset_name?(name, user_project_id, user_query_datasets)

        # all else are unknown

        true ->
          false
      end
    end)
    |> case do
      [] ->
        :ok

      unknown ->
        {:error, "can't find source #{Enum.join(unknown, ", ")}"}
    end
  end

  defp check_all_sources_allowed(kv, acc, data) when is_list_or_map(kv) do
    Enum.reduce(kv, acc, fn kv, nested_acc ->
      check_all_sources_allowed(kv, nested_acc, data)
    end)
  end

  defp check_all_sources_allowed({_k, v}, acc, data) when is_list_or_map(v) do
    check_all_sources_allowed(v, acc, data)
  end

  defp check_all_sources_allowed(_kv, acc, _data), do: acc

  defp check_single_query_only([_stmt]), do: :ok

  defp check_single_query_only(_ast), do: {:error, "Only singular query allowed"}

  defp check_select_statement_only(ast, dialect) when dialect in ["postgres", "bigquery"] do
    with [%{"Query" => _}] <- ast,
         [] <- AstUtils.collect_from_ast(ast, &do_find_dml_statement/1) do
      :ok
    else
      _ -> {:error, "Only SELECT queries allowed"}
    end
  end

  defp check_select_statement_only(ast, _dialect) do
    found = AstUtils.collect_from_ast(ast, &do_find_dml_statement/1)

    if Enum.empty?(found) do
      :ok
    else
      {:error, "Only SELECT queries allowed"}
    end
  end

  defp do_find_dml_statement({key, _}) when key in @dml_statement_keys,
    do: {:collect, key}

  defp do_find_dml_statement(_), do: :skip

  defp has_restricted_functions(ast, data) when is_list(ast),
    do: has_restricted_functions(ast, :ok, data)

  defp has_restricted_functions(
         {"Function", %{"name" => names} = function},
         :ok,
         %{dialect: dialect} = data
       )
       when is_list(names) do
    with :ok <- check_names_against_dialect(names, dialect),
         do: has_restricted_functions(Map.delete(function, "name"), :ok, data)
  end

  defp has_restricted_functions(
         {"Identifier", %{"value" => value}},
         :ok,
         %{dialect: "postgres"}
       )
       when is_binary(value) do
    if String.downcase(value) in @pg_bareword_restricted_identifiers do
      {:error, "Restricted function #{String.downcase(value)}"}
    else
      :ok
    end
  end

  defp has_restricted_functions(
         {"Table", %{"args" => %{"args" => args}, "name" => [%{"Identifier" => _} | _] = names}},
         :ok,
         %{dialect: dialect} = data
       )
       when is_list(args) do
    with :ok <- check_names_against_dialect(names, dialect) do
      has_restricted_functions(args, :ok, data)
    end
  end

  defp has_restricted_functions({"name", [%{"Identifier" => _} | _]}, :ok = acc, _data), do: acc

  defp has_restricted_functions(kv, :ok = acc, data) when is_list_or_map(kv) do
    Enum.reduce(kv, acc, fn kv, nested_acc -> has_restricted_functions(kv, nested_acc, data) end)
  end

  defp has_restricted_functions({_k, v}, :ok = acc, data) when is_list_or_map(v) do
    has_restricted_functions(v, acc, data)
  end

  defp has_restricted_functions(_kv, acc, _data), do: acc

  defp check_names_against_dialect(names, dialect) do
    found_restricted =
      for name <- AstUtils.object_name_values(names),
          normalized = String.downcase(name),
          function_restricted?(normalized, dialect) do
        normalized
      end

    if Enum.empty?(found_restricted) do
      :ok
    else
      {:error, "Restricted function #{Enum.join(found_restricted, ", ")}"}
    end
  end

  @spec function_restricted?(String.t(), String.t()) :: boolean()
  defp function_restricted?(name, "postgres") do
    name not in @pg_safe_prefixed_functions and
      (name in @pg_other_restricted_functions or
         String.starts_with?(name, @pg_restricted_prefixes) or
         (String.starts_with?(name, "has_") and String.ends_with?(name, "_privilege")))
  end

  defp function_restricted?(name, "bigquery"), do: name in @bq_restricted_functions

  defp function_restricted?(name, "clickhouse"), do: name in @ch_restricted_functions
  defp function_restricted?(_name, _dialect), do: false

  defp has_restricted_settings(ast) when is_list(ast),
    do: has_restricted_settings(ast, :ok)

  defp has_restricted_settings({"settings", settings}, :ok) when is_list(settings) do
    check_settings_allowed(settings)
  end

  defp has_restricted_settings(kv, :ok = acc) when is_list_or_map(kv) do
    Enum.reduce(kv, acc, fn kv, nested_acc -> has_restricted_settings(kv, nested_acc) end)
  end

  defp has_restricted_settings({_k, v}, :ok = acc) when is_list_or_map(v) do
    has_restricted_settings(v, acc)
  end

  defp has_restricted_settings(_kv, acc), do: acc

  defp check_settings_allowed(settings) do
    found_restricted =
      for %{"key" => %{"value" => key}} <- settings,
          normalized = String.downcase(key),
          normalized not in @allowed_clickhouse_settings do
        normalized
      end

    if Enum.empty?(found_restricted) do
      :ok
    else
      {:error, "Restricted setting #{Enum.join(found_restricted, ", ")}"}
    end
  end

  @spec validate_consumer_sources(String.t(), list(), list()) :: :ok | {:error, String.t()}
  defp validate_consumer_sources("clickhouse", cte_ast, ast),
    do: ClickHouseConsumer.validate(cte_ast, ast)

  defp validate_consumer_sources("bigquery", cte_ast, ast),
    do: BigQueryConsumer.validate(cte_ast, ast)

  defp validate_consumer_sources(_dialect, cte_ast, ast) do
    aliases =
      for %{"Query" => %{"with" => %{"cte_tables" => tables}}} <- cte_ast,
          %{"alias" => %{"name" => %{"value" => table_alias}}} <- tables do
        table_alias
      end

    sandboxed_cte_names = do_extract_cte_aliases(ast)

    unknown_table_names =
      for statement <- ast,
          from <- extract_all_from(statement),
          %{"Identifier" => %{"value" => table_name}} <-
            get_in(from, ["relation", "Table", "name"]) || [],
          table_name not in aliases,
          table_name not in sandboxed_cte_names do
        table_name
      end

    if Enum.empty?(unknown_table_names) do
      :ok
    else
      {:error, "Table not found in CTE: (#{Enum.join(unknown_table_names, ", ")})"}
    end
  end

  defp validate_sandboxed_query_ast(ast, %{sandboxed_query: sandboxed_query} = data) do
    case extract_replacement_query_from_ast(ast, data) do
      {:ok, _replacement_query} ->
        :ok

      {:error, transformed_statements} ->
        Logger.warning(
          "Sandboxed query validation: would produce nil replacement query. Transform count: #{length(transformed_statements)}. First: #{inspect(List.first(transformed_statements))}",
          error_string: sandboxed_query
        )

        {:error, "Only SELECT queries allowed in sandboxed queries"}
    end
  end

  defp has_wildcard_in_select(statement),
    do: has_wildcard_in_select(statement, :ok)

  defp has_wildcard_in_select(_kv, {:error, _} = err), do: err

  defp has_wildcard_in_select({"projection", proj}, _acc) when is_list(proj) do
    proj
    |> Enum.any?(fn
      %{"Wildcard" => _} -> true
      %{"QualifiedWildcard" => _} -> true
      _ -> false
    end)
    |> case do
      true -> {:error, "restricted wildcard (*) in a result column"}
      false -> check_table_expressions(proj)
    end
  end

  defp has_wildcard_in_select({"Table", %{"table_name" => %{"value" => name}}}, _acc)
       when is_binary(name) do
    {:error, "restricted wildcard (*) in a result column"}
  end

  defp has_wildcard_in_select(kv, acc) when is_list_or_map(kv) do
    Enum.reduce(kv, acc, fn kv, nested_acc -> has_wildcard_in_select(kv, nested_acc) end)
  end

  defp has_wildcard_in_select({_k, v}, acc) when is_list_or_map(v) do
    has_wildcard_in_select(v, acc)
  end

  defp has_wildcard_in_select(_kv, acc), do: acc

  # `TABLE x` reads every column of `x`.
  defp check_table_expressions(ast) do
    ast
    |> AstUtils.collect_from_ast(fn
      {"Table", %{"table_name" => name}} -> {:collect, name}
      _node -> :skip
    end)
    |> case do
      [] -> :ok
      _found -> {:error, "restricted wildcard (*) in a result column"}
    end
  end

  defp do_transform(statements, data) when is_list(statements) do
    data = Map.merge(data, %{cte_names: [], source_qualifiers: data.source_names})

    statements
    |> Enum.map(fn statement ->
      statement
      |> replace_names(data)
      |> replace_sandboxed_query(data)
      |> Map.new()
    end)
  end

  defp replace_names(ast, data) do
    AstUtils.transform_recursive(ast, data, &do_replace_names/2)
  end

  defp do_replace_names(
         %{"with" => %{"cte_tables" => ctes, "recursive" => recursive?} = with_clause} = query,
         data
       ) do
    data =
      if recursive? do
        names = Enum.map(ctes, &get_in(&1, ["alias", "name", "value"]))
        %{data | cte_names: names ++ data.cte_names}
      else
        data
      end

    {ctes, data} =
      Enum.map_reduce(ctes, data, fn cte, data ->
        name = get_in(cte, ["alias", "name", "value"])
        cte = replace_names(cte, data)
        {cte, %{data | cte_names: [name | data.cte_names]}}
      end)

    query = query |> Map.put("with", nil) |> replace_names(data)
    %{query | "with" => %{with_clause | "cte_tables" => ctes}}
  end

  defp do_replace_names(%{"body" => %{"Select" => %{"from" => from}}} = query, data) do
    data = bind_source_qualifiers(from, data)
    Map.new(query, fn {key, value} -> {key, replace_names(value, data)} end)
  end

  defp do_replace_names({"Select", %{"from" => from} = select}, data) do
    {"Select", replace_names(select, bind_source_qualifiers(from, data))}
  end

  defp do_replace_names({"Table" = k, %{"name" => names} = v}, data) do
    transformer = DialectTransformer.for_dialect(data.dialect)
    dialect_quote_style = transformer.quote_style()

    qualified_name = names |> AstUtils.object_name_values() |> Enum.join(".")

    new_name_list =
      if Map.has_key?(data.source_mapping, qualified_name) and not cte_relation?(names, data) do
        transformed_name = transformer.transform_source_name(qualified_name, data)

        [AstUtils.build_object_name_part(transformed_name, dialect_quote_style)]
      else
        names
      end

    {k, %{v | "name" => new_name_list}}
  end

  defp do_replace_names({"CompoundIdentifier" = k, [first | other]}, data) do
    value = Map.get(first, "value")
    transformer = DialectTransformer.for_dialect(data.dialect)

    new_identifier =
      if value in data.source_qualifiers do
        Map.merge(
          first,
          %{
            "value" => transformer.transform_source_name(value, data),
            "quote_style" => transformer.quote_style()
          }
        )
      else
        first
      end

    {k, [new_identifier | other]}
  end

  defp do_replace_names(ast_node, _data), do: {:recurse, ast_node}

  @spec bind_source_qualifiers(list() | map(), map()) :: map()
  defp bind_source_qualifiers(from, data) when is_list(from) do
    Enum.reduce(from, data, &bind_source_qualifiers/2)
  end

  defp bind_source_qualifiers(%{"relation" => relation, "joins" => joins}, data) do
    Enum.reduce(joins, bind_source_qualifiers(relation, data), fn join, data ->
      bind_source_qualifiers(join["relation"], data)
    end)
  end

  defp bind_source_qualifiers(%{"Table" => %{"name" => names, "alias" => nil}}, data) do
    name = names |> AstUtils.object_name_values() |> Enum.join(".")

    source_qualifiers =
      cond do
        cte_relation?(names, data) -> List.delete(data.source_qualifiers, name)
        Map.has_key?(data.source_mapping, name) -> Enum.uniq([name | data.source_qualifiers])
        true -> data.source_qualifiers
      end

    %{data | source_qualifiers: source_qualifiers}
  end

  defp bind_source_qualifiers(
         %{"NestedJoin" => %{"table_with_joins" => table, "alias" => nil}},
         data
       ) do
    bind_source_qualifiers(table, data)
  end

  defp bind_source_qualifiers(relation, data) do
    for {_kind, %{"alias" => %{"name" => %{"value" => name}}}} <- relation, reduce: data do
      data -> %{data | source_qualifiers: List.delete(data.source_qualifiers, name)}
    end
  end

  @spec cte_relation?(list(), map()) :: boolean()
  defp cte_relation?([name], data), do: AstUtils.object_name_part_value(name) in data.cte_names
  defp cte_relation?(_names, _data), do: false

  defp replace_sandboxed_query(ast, data) do
    AstUtils.transform_recursive(ast, data, &do_replace_sandboxed_query/2)
  end

  @spec extract_replacement_query_from_ast(list(), map()) ::
          {:ok, map()} | {:error, list()}
  defp extract_replacement_query_from_ast([%{"Query" => query}], %{dialect: dialect})
       when dialect in ["clickhouse", "bigquery"],
       do: {:ok, query}

  defp extract_replacement_query_from_ast(ast, data) do
    transformed_statements = do_transform(ast, %{data | sandboxed_query: nil})

    replacement_query =
      transformed_statements
      |> List.first()
      |> get_in(["Query"])

    if is_nil(replacement_query) do
      {:error, transformed_statements}
    else
      {:ok, replacement_query}
    end
  end

  defp do_replace_sandboxed_query({"query", %{"body" => _}} = kv, _data), do: kv

  defp do_replace_sandboxed_query(
         {
           "Query" = k,
           %{"with" => %{"cte_tables" => _}} = sandbox_query
         },
         %{sandboxed_query: sandboxed_query, sandboxed_query_ast: ast} = data
       )
       when is_non_empty_binary(sandboxed_query) do
    case extract_replacement_query_from_ast(ast, data) do
      {:ok, %{"with" => with_clause} = replacement_query} when not is_nil(with_clause) ->
        {k, Map.merge(sandbox_query, %{"body" => %{"Query" => replacement_query}})}

      {:ok, replacement_query} ->
        {k, Map.merge(sandbox_query, Map.drop(replacement_query, ["with"]))}

      {:error, transformed_statements} ->
        Logger.warning(
          "Sandboxed query validation: would produce nil replacement query. Transform count: #{length(transformed_statements)}. First: #{inspect(List.first(transformed_statements))}",
          error_string: sandboxed_query
        )

        {k, sandbox_query}
    end
  end

  defp do_replace_sandboxed_query(ast_node, _data), do: {:recurse, ast_node}

  defp find_all_source_names(ast, opts \\ []),
    do:
      find_all_source_names(ast, [], %{ast: ast, include_cte_aliases: opts[:include_cte_aliases]})

  defp find_all_source_names({"Table", %{"name" => name}}, prev, %{ast: ast} = data)
       when is_list(name) do
    cte_names = if data.include_cte_aliases, do: [], else: do_extract_cte_aliases(ast)

    qualified_name = name |> AstUtils.object_name_values() |> Enum.join(".")

    new_names =
      if qualified_name not in prev and qualified_name not in cte_names do
        [qualified_name]
      else
        []
      end

    new_names ++ prev
  end

  defp find_all_source_names(kv, acc, data) when is_list_or_map(kv) do
    Enum.reduce(kv, acc, fn kv, nested_acc ->
      find_all_source_names(kv, nested_acc, data)
    end)
  end

  defp find_all_source_names({_k, v}, acc, data) when is_list_or_map(v) do
    find_all_source_names(v, acc, data)
  end

  defp find_all_source_names(_kv, acc, _data), do: acc

  defp do_extract_cte_aliases(ast) do
    for statement <- ast,
        %{"alias" => %{"name" => %{"value" => cte_name}}} <-
          get_in(statement, ["Query", "with", "cte_tables"]) || [] do
      cte_name
    end
  end

  defp replace_old_source_names({"Table" = k, %{"name" => names} = v}, %{
         sources: sources,
         mapping: mapping
       }) do
    new_name_list =
      Enum.map(names, fn
        %{"Identifier" => %{"value" => name_value} = identifier} = part
        when is_map_key(mapping, name_value) ->
          new_name = get_updated_source_name(name_value, mapping, sources)
          %{part | "Identifier" => %{identifier | "value" => new_name}}

        part ->
          part
      end)

    {k, %{v | "name" => new_name_list}}
  end

  defp replace_old_source_names({"CompoundIdentifier" = k, [first | other]}, %{
         sources: sources,
         mapping: mapping
       }) do
    value = Map.get(first, "value")

    new_first =
      if value in Map.keys(mapping) do
        new_name = get_updated_source_name(value, mapping, sources)
        %{first | "value" => new_name}
      else
        first
      end

    {k, [new_first | other]}
  end

  defp replace_old_source_names({k, v}, data) when is_list_or_map(v) do
    {k, replace_old_source_names(v, data)}
  end

  defp replace_old_source_names(kv, data) when is_list(kv) do
    Enum.map(kv, fn kv -> replace_old_source_names(kv, data) end)
  end

  defp replace_old_source_names(kv, data) when is_map(kv) do
    Enum.map(kv, fn kv -> replace_old_source_names(kv, data) end) |> Map.new()
  end

  defp replace_old_source_names(kv, _data), do: kv

  defp get_updated_source_name(old_name, mapping, sources) do
    source = Enum.find(sources, fn s -> "#{s.token}" == mapping[old_name] end)
    source.name
  end

  defp extract_all_from(ast) do
    AstUtils.collect_from_ast(ast, &do_extract_from/1)
    |> List.flatten()
    |> Enum.reject(&is_nil/1)
  end

  defp do_extract_from({"from", from}) when is_list(from), do: {:collect, from}
  defp do_extract_from(_ast_node), do: :skip

  # returns true if the name is fully qualified and has the project id prefix.
  @spec project_fully_qualified_name?(table_name :: String.t(), project_id :: String.t()) ::
          boolean()
  defp project_fully_qualified_name?(_table_name, nil), do: false

  defp project_fully_qualified_name?(table_name, project_id)
       when is_non_empty_binary(project_id) do
    case String.split(table_name, project_id <> ".", parts: 2) do
      ["", rest] -> rest |> String.split(".") |> dataset_and_table?()
      _parts -> false
    end
  end

  # returns true if the name is fully qualified with the project id prefix and names one of the
  # given datasets.
  @spec project_dataset_name?(String.t(), String.t(), [String.t()]) :: boolean()
  defp project_dataset_name?(table_name, project_id, datasets) do
    case String.split(table_name, project_id <> ".", parts: 2) do
      ["", rest] ->
        parts = String.split(rest, ".")
        dataset_and_table?(parts) and hd(parts) in datasets

      _parts ->
        false
    end
  end

  @spec dataset_and_table?([String.t()]) :: boolean()
  defp dataset_and_table?([_dataset, _table | _rest] = parts), do: "" not in parts
  defp dataset_and_table?(_parts), do: false

  @spec source_mapping(sources :: [Logflare.Sources.Source.t()]) :: %{
          String.t() => Logflare.Sources.Source.t()
        }
  defp source_mapping(sources) do
    for source <- sources, into: %{} do
      {source.name, source}
    end
  end

  @spec do_parameter_positions_mapping(query :: String.t(), params :: [String.t()]) :: %{
          integer() => String.t()
        }
  defp do_parameter_positions_mapping(_query, []), do: %{}

  defp do_parameter_positions_mapping(query, params)
       when is_non_empty_binary(query) and is_list(params) do
    str =
      params
      |> Enum.uniq()
      |> Enum.join("|")

    regexp = Regex.compile!("@(#{str})(?:\\s|$|\\,|\\,|\\)|\\()")

    Regex.scan(regexp, query)
    |> Enum.with_index(1)
    |> Enum.reduce(%{}, fn {[_, param], index}, acc ->
      Map.put(acc, index, String.trim(param))
    end)
  end
end
