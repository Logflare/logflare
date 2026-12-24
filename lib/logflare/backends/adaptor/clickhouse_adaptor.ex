defmodule Logflare.Backends.Adaptor.ClickHouseAdaptor do
  @moduledoc """
  ClickHouse backend adaptor that relies on the `:ch` library.

  This adaptor uses consolidated ingestion where all sources share a single
  pipeline and table per backend.
  """

  @behaviour Logflare.Backends.Adaptor

  use Supervisor

  import Logflare.Utils.Guards

  require Logger
  require Logflare.Backends.QueryError

  alias __MODULE__.CircuitBreaker
  alias __MODULE__.ConnectionManager
  alias __MODULE__.EndpointUtils
  alias __MODULE__.Ingester
  alias __MODULE__.Pipeline
  alias __MODULE__.Provisioner
  alias __MODULE__.QueryClassSettings
  alias __MODULE__.QueryConnectionSup
  alias __MODULE__.QueryErrorNormalizer
  alias __MODULE__.QueryTemplates
  alias Ecto.Changeset
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ReadClusterOverrides
  alias Logflare.Ecto.ClickHouse, as: EctoClickHouse
  alias Logflare.Backends.Backend
  alias Logflare.Backends.DynamicPipeline
  alias Logflare.Backends.Ecto.SqlUtils
  alias Logflare.Backends.IngestEventQueue
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Backends.QueryError
  alias Logflare.Endpoints.ClickHouseSettings
  alias Logflare.Endpoints.ClickHouseSqlSettings
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.LogEvent
  alias Logflare.LogEvent.TypeDetection
  alias Logflare.SingleTenant
  alias Logflare.Sources.Source
  alias Logflare.Sql.DialectTransformer.ClickHouse, as: ClickHouseSqlTransformer
  alias Mint.Types, as: MintTypes

  @min_pipelines 1
  @resolve_interval 10_000
  @scaling_threshold 15_000
  @pipeline_shutdown_ms 30_000
  @min_batch_size 1_000
  @min_batch_timeout_ms 1_000
  @max_batch_timeout_ms 30_000
  @pipeline_config_keys [:batch_size, :batch_timeout]
  @runtime_config_keys [
    :use_async_inserts_for_small_batches,
    :use_async_inserts_only,
    :async_insert_max_rows,
    :async_insert_busy_timeout_max_ms,
    :async_insert_max_data_size,
    :async_insert_cluster_url,
    :read_pool_size,
    :labeled_read_pool_size,
    :read_only_urls,
    :default_read_cluster,
    :query_class_settings,
    :read_cluster_overrides,
    :log_read_query_comments,
    :query_user,
    :query_password,
    :replica_routing_param
  ]
  @default_async_insert_busy_timeout_max_ms 3_000
  @async_insert_flush_bounds %{
    async_insert_busy_timeout_max_ms: %{min: 200, max: 4_000},
    async_insert_max_data_size: %{min: 52_428_800, max: 268_435_456}
  }
  @insert_max_execution_time_seconds 10

  if @async_insert_flush_bounds.async_insert_busy_timeout_max_ms.max >
       div(@insert_max_execution_time_seconds * 1_000, 2) do
    raise "async insert flush timeout maximum must not exceed half the insert execution timeout"
  end

  unless @default_async_insert_busy_timeout_max_ms in @async_insert_flush_bounds.async_insert_busy_timeout_max_ms.min..@async_insert_flush_bounds.async_insert_busy_timeout_max_ms.max do
    raise "default async insert flush timeout must be within its bounds"
  end

  @max_read_pool_size 4096
  @ch_slow_pool_checkout_ms 1_000
  @us_per_hour 3_600 * 1_000_000
  @default_max_event_age_hours 24
  @unlabeled_read_cluster_tag "(unlabeled)"
  @other_query_class_tag "other"
  @max_log_comment_label_bytes 64
  @max_otlp_count 9_223_372_036_854_775_807
  # ClickHouse error codes reported as their own query outcome; every other error is
  # `other_error` or `connection_error`.
  @query_outcome_codes %{
    159 => :timeout,
    241 => :memory_limit,
    307 => :too_many_bytes,
    394 => :cancelled
  }
  @replica_tag_header "x-clickhouse-replica-tag"
  @replica_tag_max_bytes 256
  @replica_tag_value_pattern ~r/\A[\x21-\x7E]+\z/
  @param_name_pattern ~r/\A\w+\z/
  @query_param_pattern ~r/'(?:[^'\\]++|\\.|'')*+'|"(?:[^"\\]++|\\.|"")*+"|`(?:[^`\\]++|\\.|``)*+`|\$(\w*)\$.*?\$\1\$|--[^\n]*+|#[^\n]*+|\/\/[^\n]*+|(?<block_comment>\/\*(?:[^*\/]++|\*(?!\/)|\/(?!\*)|(?&block_comment))*+(?:\*\/|\z))|@(\w+)/s

  @typep read_result ::
           {:ok, {[map()], non_neg_integer() | :not_supported}} | {:error, QueryError.t()}
  @typep read_attempt :: read_result() | {:pre_send_error, QueryError.t()}
  @typep query_context :: %{class: String.t(), log_comment: String.t() | nil}
  @typep query_read_count :: non_neg_integer() | :not_supported
  @typep pool_failure :: {:error, Exception.t()} | {:pre_send_error, term()}

  @spec async_insert_flush_bounds() :: %{
          async_insert_busy_timeout_max_ms: %{min: pos_integer(), max: pos_integer()},
          async_insert_max_data_size: %{min: pos_integer(), max: pos_integer()}
        }
  def async_insert_flush_bounds, do: @async_insert_flush_bounds

  @spec default_async_insert_busy_timeout_max_ms() :: pos_integer()
  def default_async_insert_busy_timeout_max_ms, do: @default_async_insert_busy_timeout_max_ms

  @doc false
  def child_spec(arg) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [arg]}
    }
  end

  @impl Logflare.Backends.Adaptor
  def consolidated_ingest?, do: true

  @impl Logflare.Backends.Adaptor
  def on_backend_config_changed(%Backend{id: backend_id}) do
    Provisioner.config_changed(backend_id)
    QueryConnectionSup.refresh_backend(backend_id)
  end

  @impl Logflare.Backends.Adaptor
  def on_backend_deleted(%Backend{id: backend_id}) do
    QueryConnectionSup.terminate_backend(backend_id)
  end

  @impl Logflare.Backends.Adaptor
  def pipeline_config_keys, do: @pipeline_config_keys

  @impl Logflare.Backends.Adaptor
  def runtime_config_keys, do: @runtime_config_keys

  @impl Logflare.Backends.Adaptor
  def replace_pipelines(%Backend{id: backend_id} = backend) do
    name = Backends.via_backend(backend, Pipeline)

    case GenServer.whereis(name) do
      pid when is_pid(pid) ->
        DynamicPipeline.replace_pipelines(name, fn -> changed_pipeline_args(name, backend_id) end)

      nil ->
        :ok
    end
  end

  @spec changed_pipeline_args(GenServer.name(), pos_integer()) :: keyword() | nil
  defp changed_pipeline_args(name, backend_id) do
    with %Backend{} = backend <- Backends.get_backend(backend_id),
         %{pipeline_args: running_args} <- DynamicPipeline.get_state(name),
         false <- Pipeline.batch_opts(running_args[:backend]) == Pipeline.batch_opts(backend) do
      [backend: backend]
    else
      _deleted_or_unchanged -> nil
    end
  end

  @doc false
  @impl Logflare.Backends.Adaptor
  @spec start_link(Backend.t()) :: Supervisor.on_start()
  def start_link(%Backend{} = backend) do
    Supervisor.start_link(__MODULE__, backend, name: Backends.via_backend(backend, __MODULE__))
  end

  @impl Logflare.Backends.Adaptor
  def ecto_to_sql(%Ecto.Query{} = query, opts) do
    case EctoClickHouse.to_sql(query, opts) do
      {:ok, {ch_sql, ch_params}} ->
        ch_params = Enum.map(ch_params, &SqlUtils.normalize_datetime_param/1)
        {:ok, {ch_sql, ch_params}}

      {:error, _reason} = error ->
        error
    end
  end

  @impl Logflare.Backends.Adaptor
  def redact_config(config) do
    config
    |> Map.put(:password, "REDACTED")
    |> Map.drop([:query_class_settings, :read_cluster_overrides])
    |> redact_query_password()
  end

  @impl Logflare.Backends.Adaptor
  def sanitize_config_for_display(config) do
    Adaptor.mask_config_values(config,
      except: [
        :url,
        :database,
        :port,
        :read_pool_size,
        :labeled_read_pool_size,
        :read_only_urls,
        :default_read_cluster,
        :log_read_query_comments,
        :use_async_inserts_for_small_batches,
        :use_async_inserts_only,
        :async_insert_cluster_url,
        :async_insert_max_rows,
        :async_insert_busy_timeout_max_ms,
        :async_insert_max_data_size,
        :batch_size,
        :batch_timeout,
        :max_event_age_hours,
        :replica_routing_param
      ]
    )
  end

  @doc false
  @impl Logflare.Backends.Adaptor
  def execute_query(%Backend{} = backend, query_string, opts)
      when is_non_empty_binary(query_string) and is_list(opts) do
    execute_query(backend, {query_string, []}, opts)
  end

  def execute_query(%Backend{} = backend, {query_string, params}, opts)
      when is_non_empty_binary(query_string) and is_list(params) and is_list(opts) do
    case execute_ch_query(backend, query_string, params, opts) do
      {:ok, {rows, bytes}} -> {:ok, QueryResult.new(rows, %{total_bytes_processed: bytes})}
      error -> error
    end
  end

  def execute_query(%Backend{} = backend, {query_string, declared_params, input_params}, opts)
      when is_non_empty_binary(query_string) and is_list(declared_params) and is_map(input_params) and
             is_list(opts) do
    execute_query_with_params(backend, query_string, declared_params, input_params, opts)
  end

  def execute_query(
        %Backend{} = backend,
        {query_string, declared_params, input_params, endpoint_query},
        opts
      )
      when is_non_empty_binary(query_string) and is_list(declared_params) and is_map(input_params) and
             is_list(opts) do
    with {:ok, {limited_query, max_rows}} <-
           limit_endpoint_query(query_string, endpoint_query, opts) do
      execute_query_with_params(
        backend,
        limited_query,
        declared_params,
        input_params,
        opts,
        max_rows
      )
    end
  end

  def execute_query(%Backend{} = backend, %Ecto.Query{} = query, opts) when is_list(opts) do
    with {:ok, {ch_sql, ch_params}} <- ecto_to_sql(query, opts) do
      execute_query(
        backend,
        {ch_sql, ch_params},
        Keyword.put(opts, :validated_clickhouse_sql, true)
      )
    end
  end

  @impl Logflare.Backends.Adaptor
  @spec explain_query(
          Backend.t(),
          {String.t(), [String.t()], map(), EndpointQuery.t()},
          Keyword.t()
        ) :: {:ok, String.t()} | {:error, QueryError.t()}
  def explain_query(
        %Backend{} = backend,
        {query_string, declared_params, input_params, endpoint_query},
        opts
      )
      when is_non_empty_binary(query_string) and is_list(declared_params) and is_map(input_params) and
             is_list(opts) do
    with {:ok, {limited_query, _max_rows}} <-
           limit_endpoint_query(query_string, endpoint_query, opts),
         {:ok, %QueryResult{rows: rows}} <-
           execute_query_with_params(
             backend,
             limited_query,
             declared_params,
             input_params,
             Keyword.put(opts, :explain_query, true)
           ) do
      {:ok, Enum.map_join(rows, "\n", fn %{"explain" => line} -> line end)}
    else
      {:error, %QueryError{} = error} -> {:error, error}
      {:error, reason} -> {:error, query_error(:invalid_query, reason)}
    end
  end

  @impl Logflare.Backends.Adaptor
  def supports_default_ingest?, do: true

  @doc """
  Default max event age in hours.
  """
  @spec default_max_event_age_hours() :: pos_integer()
  def default_max_event_age_hours, do: @default_max_event_age_hours

  @doc """
  Drops events older than the configured max age before they are
  queued for the consolidated pipeline.

  Late-arriving events land in older partitions, which increases the parts written
  per insert.

  Set the backend's `max_event_age_hours` config to `0` to disable the check.
  """
  @impl Logflare.Backends.Adaptor
  @spec pre_ingest(Source.t(), Backend.t(), [LogEvent.t()]) :: [LogEvent.t()]
  def pre_ingest(_source, _backend, []), do: []

  def pre_ingest(%Source{} = source, %Backend{} = backend, log_events) do
    case max_event_age_hours(backend) do
      0 -> log_events
      hours -> reject_stale_events(source, backend, log_events, hours)
    end
  end

  @spec max_event_age_hours(Backend.t()) :: non_neg_integer()
  defp max_event_age_hours(%Backend{config: %{max_event_age_hours: hours}})
       when is_non_negative_integer(hours),
       do: hours

  defp max_event_age_hours(_backend), do: @default_max_event_age_hours

  @spec reject_stale_events(Source.t(), Backend.t(), [LogEvent.t()], pos_integer()) :: [
          LogEvent.t()
        ]
  defp reject_stale_events(source, backend, log_events, max_age_hours) do
    min_allowed = System.system_time(:microsecond) - max_age_hours * @us_per_hour

    case Enum.count(log_events, &stale?(&1, min_allowed)) do
      0 ->
        log_events

      dropped ->
        log_stale_drop(source, backend, dropped, length(log_events), max_age_hours)
        Enum.reject(log_events, &stale?(&1, min_allowed))
    end
  end

  @spec stale?(LogEvent.t(), integer()) :: boolean()
  defp stale?(%LogEvent{body: %{"timestamp" => timestamp}}, min_allowed)
       when is_integer(timestamp),
       do: timestamp < min_allowed

  defp stale?(_log_event, _min_allowed), do: false

  @spec log_stale_drop(Source.t(), Backend.t(), pos_integer(), pos_integer(), pos_integer()) ::
          :ok
  defp log_stale_drop(source, backend, dropped, total, max_age_hours) do
    Logger.warning(
      "Dropping #{dropped} of #{total} ClickHouse event(s): timestamps older than #{max_age_hours}h",
      source_id: source.token,
      backend_id: backend.id,
      old_events_dropped: dropped,
      total_event_count: total
    )

    :telemetry.execute(
      [:logflare, :logs, :ingest_logs, :drop_stale],
      %{count: dropped},
      %{
        source_id: source.id,
        source_token: source.token,
        backend_id: backend.id,
        backend_type: :clickhouse
      }
    )
  end

  @doc false
  @impl Logflare.Backends.Adaptor
  def cast_config(%{} = params, existing_config \\ %{}) do
    {existing_config,
     %{
       url: :string,
       username: :string,
       password: :string,
       query_user: :string,
       query_password: :string,
       database: :string,
       port: :integer,
       read_pool_size: :integer,
       labeled_read_pool_size: :integer,
       read_only_urls: {:map, :string},
       default_read_cluster: :string,
       query_class_settings: :map,
       read_cluster_overrides: {:array, :map},
       log_read_query_comments: :boolean,
       use_async_inserts_for_small_batches: :boolean,
       use_async_inserts_only: :boolean,
       async_insert_cluster_url: :string,
       async_insert_max_rows: :integer,
       async_insert_busy_timeout_max_ms: :integer,
       async_insert_max_data_size: :integer,
       batch_size: :integer,
       batch_timeout: :integer,
       max_event_age_hours: :integer,
       replica_routing_param: :string
     }}
    |> Changeset.cast(params, [
      :url,
      :username,
      :password,
      :query_user,
      :query_password,
      :database,
      :port,
      :read_pool_size,
      :labeled_read_pool_size,
      :read_only_urls,
      :default_read_cluster,
      :query_class_settings,
      :read_cluster_overrides,
      :log_read_query_comments,
      :use_async_inserts_for_small_batches,
      :use_async_inserts_only,
      :async_insert_cluster_url,
      :async_insert_max_rows,
      :async_insert_busy_timeout_max_ms,
      :async_insert_max_data_size,
      :batch_size,
      :batch_timeout,
      :max_event_age_hours,
      :replica_routing_param
    ])
    |> preserve_blank_query_password()
    |> Logflare.Utils.default_field_value(:use_async_inserts_for_small_batches, false)
    |> Logflare.Utils.default_field_value(:use_async_inserts_only, false)
    |> Logflare.Utils.default_field_value(:async_insert_max_rows, 1_000)
    |> Logflare.Utils.default_field_value(:batch_size, Pipeline.max_batch_size())
    |> Logflare.Utils.default_field_value(:batch_timeout, Pipeline.default_batch_timeout())
    |> Logflare.Utils.default_field_value(
      :max_event_age_hours,
      @default_max_event_age_hours
    )
    |> strip_url_credentials()
  end

  @spec strip_url_credentials(Changeset.t()) :: Changeset.t()
  defp strip_url_credentials(%Changeset{types: types} = changeset) do
    types
    |> Map.keys()
    |> Enum.filter(&url_field?/1)
    |> Enum.reduce(changeset, fn field, acc ->
      Changeset.update_change(acc, field, &strip_credentials/1)
    end)
  end

  @spec url_field?(atom()) :: boolean()
  defp url_field?(field), do: field |> Atom.to_string() |> String.contains?("url")

  @spec strip_credentials(term()) :: term()
  defp strip_credentials(urls) when is_map(urls) do
    Map.new(urls, fn {label, url} -> {label, EndpointUtils.strip_credentials(url)} end)
  end

  defp strip_credentials(url), do: EndpointUtils.strip_credentials(url)

  @spec preserve_blank_query_password(Changeset.t()) :: Changeset.t()
  defp preserve_blank_query_password(changeset) do
    with {:ok, nil} <- Map.fetch(changeset.changes, :query_password),
         :error <- Map.fetch(changeset.changes, :query_user),
         password when is_non_empty_binary(password) <- Map.get(changeset.data, :query_password),
         user when is_non_empty_binary(user) <- Map.get(changeset.data, :query_user) do
      Changeset.delete_change(changeset, :query_password)
    else
      _ -> changeset
    end
  end

  @doc false
  @impl Logflare.Backends.Adaptor
  def validate_config(%Changeset{} = changeset) do
    import Ecto.Changeset

    changeset
    |> validate_required([:url, :database, :port])
    |> Changeset.validate_format(:url, ~r/https?\:\/\/.+/)
    |> Changeset.validate_format(:async_insert_cluster_url, ~r/https?\:\/\/.+/)
    |> validate_number(:async_insert_max_rows, greater_than: 0)
    |> validate_number(:async_insert_busy_timeout_max_ms,
      greater_than_or_equal_to: @async_insert_flush_bounds.async_insert_busy_timeout_max_ms.min,
      less_than_or_equal_to: @async_insert_flush_bounds.async_insert_busy_timeout_max_ms.max
    )
    |> validate_number(:async_insert_max_data_size,
      greater_than_or_equal_to: @async_insert_flush_bounds.async_insert_max_data_size.min,
      less_than_or_equal_to: @async_insert_flush_bounds.async_insert_max_data_size.max
    )
    |> validate_number(:batch_size,
      greater_than_or_equal_to: @min_batch_size,
      less_than_or_equal_to: Pipeline.max_batch_size()
    )
    |> validate_number(:batch_timeout,
      greater_than_or_equal_to: @min_batch_timeout_ms,
      less_than_or_equal_to: @max_batch_timeout_ms
    )
    |> validate_number(:max_event_age_hours, greater_than_or_equal_to: 0)
    |> validate_format(:replica_routing_param, @param_name_pattern,
      message: "must be a parameter name using only letters, numbers, and underscores"
    )
    |> validate_read_only_urls()
    |> validate_default_read_cluster()
    |> validate_query_class_settings()
    |> validate_read_cluster_overrides()
    |> validate_user_pass()
    |> validate_query_user_pass()
    |> validate_number(:read_pool_size,
      greater_than_or_equal_to: 1,
      less_than_or_equal_to: @max_read_pool_size
    )
    |> validate_number(:labeled_read_pool_size,
      greater_than_or_equal_to: 1,
      less_than_or_equal_to: @max_read_pool_size
    )
  end

  @doc """
  Resolves the `{username, password}` pair to use for query/read operations.

  A dedicated query user is only used when both `query_user` and `query_password`
  are populated. Otherwise the default `username`/`password` pair is used.
  """
  @spec query_credentials(Backend.t() | map()) :: {String.t() | nil, String.t() | nil}
  def query_credentials(%Backend{config: config}), do: query_credentials(config)

  def query_credentials(%{query_user: user, query_password: password})
      when is_non_empty_binary(user) and is_non_empty_binary(password),
      do: {user, password}

  def query_credentials(config) when is_map(config),
    do: {Map.get(config, :username), Map.get(config, :password)}

  @doc """
  Whether the backend is configured with a dedicated query user.
  """
  @spec dedicated_query_user?(Backend.t() | map()) :: boolean()
  def dedicated_query_user?(%Backend{config: config}), do: dedicated_query_user?(config)

  def dedicated_query_user?(%{query_user: user, query_password: password})
      when is_non_empty_binary(user) and is_non_empty_binary(password),
      do: true

  def dedicated_query_user?(config) when is_map(config), do: false

  @doc """
  GRANT checks to verify the configured user has the required ClickHouse permissions.

  Always checks the ingest cluster (primary `url`) for full write permissions using the
  default `username`/`password`.

  Then checks each configured read cluster for `SELECT` permission using the credentials
  resolved by `query_credentials/1`. When a dedicated query user is configured but no read
  cluster is, the primary `url` is checked for `SELECT` so those credentials are still
  validated.

  When async inserts are enabled and a parsable `async_insert_cluster_url` is configured,
  additionally checks that endpoint for connectivity and write permissions.
  """
  @impl Logflare.Backends.Adaptor
  @spec test_connection(Backend.t()) ::
          :ok
          | {:error, :permissions_missing}
          | {:error, :read_permissions_missing}
          | {:error, :async_permissions_missing}
          | {:error, :grant_check_unknown_failure}
  def test_connection(%Backend{config: config} = backend) do
    with :ok <- check_ingest_grants(backend, config),
         :ok <- check_read_grants(backend, config),
         :ok <- maybe_check_async_grants(backend, config) do
      :ok
    end
  end

  @doc """
  Connection test used on the provisioning path.

  Table provisioning only depends on the ingest credentials (and the async insert
  endpoint, when configured), so only those checks can fail this test. Read grants
  are still checked so misconfigured query credentials surface as warnings, but a
  read-side failure never blocks provisioning.
  """
  @spec test_ingest_connection(Backend.t()) ::
          :ok
          | {:error, :permissions_missing}
          | {:error, :async_permissions_missing}
          | {:error, :grant_check_unknown_failure}
  def test_ingest_connection(%Backend{config: config} = backend) do
    with :ok <- check_ingest_grants(backend, config),
         :ok <- maybe_check_async_grants(backend, config) do
      _ = check_read_grants(backend, config)
      :ok
    end
  end

  @spec check_ingest_grants(Backend.t(), map()) ::
          :ok | {:error, :permissions_missing} | {:error, :grant_check_unknown_failure}
  defp check_ingest_grants(%Backend{} = backend, config) do
    sql_statement = QueryTemplates.grant_check_statement()

    case execute_direct_query(config.url, config, sql_statement) do
      {:ok, [%{"result" => 1}]} ->
        :ok

      {:ok, [%{"result" => 0}]} ->
        Logger.warning(
          "ClickHouse ingest cluster GRANT check failed for #{config.url}. Required: `CREATE TABLE`, `ALTER TABLE`, `INSERT`, `SELECT`, `DROP TABLE`, `CREATE VIEW`, `DROP VIEW`",
          backend_id: backend.id,
          ingest_url: config.url
        )

        {:error, :permissions_missing}

      {:error, _} = error_result ->
        Logger.warning(
          "ClickHouse ingest cluster connection/GRANT check failed for #{config.url}. Unexpected error #{inspect(error_result)}",
          backend_id: backend.id,
          ingest_url: config.url
        )

        {:error, :grant_check_unknown_failure}
    end
  end

  @spec check_read_grants(Backend.t(), map()) ::
          :ok | {:error, :read_permissions_missing} | {:error, term()}
  defp check_read_grants(%Backend{} = backend, config) do
    config
    |> read_grant_targets()
    |> Enum.reduce_while(:ok, fn {label, url}, :ok ->
      case check_read_grant(backend, config, label, url) do
        :ok -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  end

  # When no dedicated read endpoint is configured, the primary URL is still checked
  # for `SELECT` so that a dedicated query user's read grants are validated.
  @spec read_grant_targets(map()) :: [{String.t() | nil, String.t()}]
  defp read_grant_targets(config) do
    urls = Map.get(config, :read_only_urls) || %{}

    case Map.to_list(urls) do
      [] -> unlabeled_read_grant_targets(config)
      labeled -> labeled
    end
  end

  @spec unlabeled_read_grant_targets(map()) :: [{nil, String.t()}]
  defp unlabeled_read_grant_targets(%{url: url} = config) when is_non_empty_binary(url) do
    if dedicated_query_user?(config), do: [{nil, url}], else: []
  end

  defp unlabeled_read_grant_targets(_config), do: []

  @spec check_read_grant(Backend.t(), map(), String.t() | nil, String.t()) ::
          :ok | {:error, :read_permissions_missing} | {:error, term()}
  defp check_read_grant(%Backend{} = backend, config, label, url) do
    sql_statement = QueryTemplates.read_grant_check_statement()
    target = describe_read_target(label, url)
    {query_user, _password} = credentials = query_credentials(config)

    case execute_direct_query(url, config, sql_statement, credentials) do
      {:ok, [%{"result" => 1}]} ->
        :ok

      {:ok, [%{"result" => 0}]} ->
        Logger.warning(
          "ClickHouse read cluster GRANT check failed for #{target}. Required: `SELECT`",
          backend_id: backend.id,
          clickhouse_read_cluster: label,
          clickhouse_read_cluster_url: url,
          clickhouse_query_user: query_user
        )

        {:error, :read_permissions_missing}

      {:error, _} = error_result ->
        Logger.warning(
          "ClickHouse read cluster connection/GRANT check failed for #{target}. Unexpected error #{inspect(error_result)}",
          backend_id: backend.id,
          clickhouse_read_cluster: label,
          clickhouse_read_cluster_url: url,
          clickhouse_query_user: query_user
        )

        {:error, :grant_check_unknown_failure}
    end
  end

  @spec describe_read_target(String.t() | nil, String.t()) :: String.t()
  defp describe_read_target(label, url) when is_non_empty_binary(label), do: "#{label} (#{url})"
  defp describe_read_target(_label, url), do: url

  @doc """
  Resolves a read cluster label
  """
  @spec resolve_read_cluster_label(Backend.t() | map(), String.t() | nil) :: String.t() | nil
  def resolve_read_cluster_label(%Backend{config: config}, read_cluster),
    do: resolve_read_cluster_label(config, read_cluster)

  def resolve_read_cluster_label(config, read_cluster) when is_map(config) do
    urls = Map.get(config, :read_only_urls) || %{}

    if is_non_empty_binary(read_cluster) and Map.has_key?(urls, read_cluster) do
      read_cluster
    else
      default_read_cluster_label(config, urls)
    end
  end

  @doc """
  Normalizes a read cluster label into a telemetry tag, mapping the unlabeled
  primary-URL pool to `#{@unlabeled_read_cluster_tag}`.

  The value is reserved: `read_only_urls` rejects it as a cluster label, so a
  labeled pool can never share a tag with the unlabeled one.
  """
  @spec read_cluster_tag(String.t() | nil) :: String.t()
  def read_cluster_tag(label) when is_non_empty_binary(label), do: label
  def read_cluster_tag(_label), do: @unlabeled_read_cluster_tag

  @spec default_read_cluster_label(Backend.t()) :: String.t() | nil
  defp default_read_cluster_label(%Backend{config: config}) do
    urls = Map.get(config, :read_only_urls) || %{}
    default_read_cluster_label(config, urls)
  end

  @spec default_read_cluster_label(map(), map()) :: String.t() | nil
  defp default_read_cluster_label(config, urls) do
    default = Map.get(config, :default_read_cluster)
    if is_non_empty_binary(default) and Map.has_key?(urls, default), do: default, else: nil
  end

  @spec maybe_check_async_grants(Backend.t(), map()) ::
          :ok | {:error, :async_permissions_missing} | {:error, :grant_check_unknown_failure}
  defp maybe_check_async_grants(%Backend{} = backend, config) do
    case async_grant_check_url(config) do
      nil -> :ok
      async_url -> check_async_grants(backend, config, async_url)
    end
  end

  # The dedicated async endpoint is only checked when async routing is enabled and a
  # set, parsable `async_insert_cluster_url` is configured.
  @spec async_grant_check_url(map()) :: String.t() | nil
  defp async_grant_check_url(%{use_async_inserts_only: true} = config),
    do: parsable_async_url(config)

  defp async_grant_check_url(%{use_async_inserts_for_small_batches: true} = config),
    do: parsable_async_url(config)

  defp async_grant_check_url(_config), do: nil

  @spec parsable_async_url(map()) :: String.t() | nil
  defp parsable_async_url(%{async_insert_cluster_url: url}) when is_non_empty_binary(url) do
    case EndpointUtils.host(url) do
      host when is_non_empty_binary(host) -> url
      _ -> nil
    end
  end

  defp parsable_async_url(_config), do: nil

  @spec check_async_grants(Backend.t(), map(), String.t()) ::
          :ok | {:error, :async_permissions_missing} | {:error, :grant_check_unknown_failure}
  defp check_async_grants(%Backend{} = backend, config, async_url) do
    sql_statement = QueryTemplates.async_insert_grant_check_statement()

    case execute_direct_query(async_url, config, sql_statement) do
      {:ok, [%{"result" => 1}]} ->
        :ok

      {:ok, [%{"result" => 0}]} ->
        Logger.warning(
          "ClickHouse async insert cluster GRANT check failed. Required: `INSERT`, `SELECT`",
          backend_id: backend.id
        )

        {:error, :async_permissions_missing}

      {:error, _} = error_result ->
        Logger.warning(
          "ClickHouse async insert cluster GRANT check failed. Unexpected error #{inspect(error_result)}",
          backend_id: backend.id
        )

        {:error, :grant_check_unknown_failure}
    end
  end

  @doc """
  Produces a type-specific ingest table name for ClickHouse.

  - `:log`    -> `otel_logs_<token>`
  - `:metric` -> `otel_metrics_<token>`
  - `:trace`  -> `otel_traces_<token>`

  Single-tenant defaults use the configured table suffix in place of `_<token>`.
  """
  @spec clickhouse_ingest_table_name(Backend.t(), TypeDetection.event_type()) :: String.t()
  def clickhouse_ingest_table_name(%Backend{} = backend, event_type)
      when event_type in [:log, :metric, :trace] do
    prefix = "otel_" <> to_string(event_type) <> "s"

    if SingleTenant.default_clickhouse_backend?(backend) do
      prefix <> "_" <> clickhouse_table_suffix()
    else
      build_otel_table_name(backend, prefix)
    end
  end

  @spec clickhouse_table_suffix() :: String.t()
  defp clickhouse_table_suffix, do: Application.fetch_env!(:logflare, :clickhouse_table_suffix)

  @spec build_otel_table_name(Backend.t(), String.t()) :: String.t()
  defp build_otel_table_name(%Backend{token: token}, prefix) do
    token_str = String.replace(token, "-", "_")
    table_name = "#{prefix}_#{token_str}"

    if String.length(table_name) >= 200 do
      raise "The dynamically generated ClickHouse resource name starting with `#{prefix}_` " <>
              "must be less than 200 characters. Got: #{String.length(table_name)}"
    end

    table_name
  end

  @doc """
  Executes a raw ClickHouse query using the query connection pool.

  This function is for read operations like SELECT queries and analytics.
  """
  @spec execute_ch_query(
          Backend.t(),
          statement :: iodata(),
          params :: map | [term] | [row :: [term]] | iodata | Enumerable.t(),
          [Ch.query_option()]
        ) :: {:ok, {[map()], non_neg_integer() | :not_supported}} | {:error, QueryError.t()}
  def execute_ch_query(backend, statement, params \\ [], opts \\ [])

  def execute_ch_query(%Backend{} = backend, statement, params, opts)
      when is_list_or_map(params) and is_list(opts) do
    requested = Keyword.get(opts, :read_cluster)
    label = resolve_read_cluster_label(backend, requested)

    with {:ok, statement} <- prepare_query_result(backend, statement, opts) do
      statement =
        if Keyword.get(opts, :explain_query, false),
          do: "EXPLAIN PLAN indexes = 1 " <> statement,
          else: statement

      warn_on_unconfigured_read_cluster(backend, requested, label)
      headers = Keyword.get(opts, :headers, [])
      context = query_context(backend, opts)

      {attempt, queried_label} =
        case do_ch_query_on_label(backend, statement, params, label, headers, context) do
          {:pre_send_error, %QueryError{}} = failure ->
            maybe_retry_on_default_cluster(
              backend,
              statement,
              params,
              label,
              headers,
              context,
              failure
            )

          result ->
            {result, label}
        end

      result =
        case attempt do
          {:pre_send_error, error} -> {:error, error}
          result -> result
        end

      emit_query_error_telemetry(result, %{
        backend_id: backend.id,
        read_cluster: read_cluster_tag(queried_label)
      })

      result
    else
      {:error, reason} ->
        :telemetry.execute(
          [:logflare, :clickhouse, :read_pool, :query_error],
          %{count: 1},
          %{
            backend_id: backend.id,
            read_cluster: read_cluster_tag(label),
            error_kind: :policy_rejection
          }
        )

        {:error, query_policy_error(reason, requested)}
    end
  end

  @spec query_policy_error(String.t() | ClickHouseSqlSettings.missing_baseline_error(), term()) ::
          QueryError.t()
  defp query_policy_error({:missing_clickhouse_sql_baseline, message}, requested_class) do
    %{
      query_error(:invalid_query, {:missing_clickhouse_sql_baseline, requested_class})
      | description: message
    }
  end

  defp query_policy_error(reason, _requested_class),
    do: %{query_error(:invalid_query, reason) | description: reason}

  @doc """
  Applies policy to reads. Recognized raw maintenance statements pass through
  unchanged; endpoint and validated SQL paths always retain policy enforcement.
  """
  @spec prepare_query(Backend.t(), iodata(), Keyword.t()) ::
          {:ok, String.t()} | {:error, String.t()}
  def prepare_query(%Backend{} = backend, statement, opts \\ []) do
    case prepare_query_result(backend, statement, opts) do
      {:error, {:missing_clickhouse_sql_baseline, message}} -> {:error, message}
      result -> result
    end
  end

  @spec prepare_query_result(Backend.t(), iodata(), keyword()) ::
          {:ok, String.t()}
          | {:error, String.t() | ClickHouseSqlSettings.missing_baseline_error()}
  defp prepare_query_result(%Backend{config: config}, statement, opts) do
    statement = IO.iodata_to_binary(statement)

    if raw_maintenance_query?(statement, opts) do
      {:ok, statement}
    else
      prepare_read_query(config, statement, opts)
    end
  end

  @spec prepare_read_query(map(), String.t(), keyword()) ::
          {:ok, String.t()}
          | {:error, String.t() | ClickHouseSqlSettings.missing_baseline_error()}
  defp prepare_read_query(config, statement, opts) do
    classes = Map.get(config, :query_class_settings) || %{}
    endpoint_settings = Keyword.get(opts, :enforced_clickhouse_settings, %{})

    with {:ok, settings} <-
           QueryClassSettings.resolve(
             classes,
             Keyword.get(opts, :read_cluster),
             endpoint_settings
           ) do
      settings = Map.merge(Keyword.get(opts, :filesystem_cache_settings, %{}), settings)

      cond do
        Keyword.get(opts, :query_type) == :endpoint and
            Keyword.get(opts, :allow_clickhouse_sql_settings, false) ->
          ClickHouseSqlSettings.enforce(statement, settings, opts)

        Keyword.get(opts, :validated_clickhouse_sql, false) ->
          ClickHouseSettings.enforce_validated(statement, settings, opts)

        true ->
          ClickHouseSettings.enforce(statement, settings, opts)
      end
    end
  end

  @spec raw_maintenance_query?(String.t(), keyword()) :: boolean()
  defp raw_maintenance_query?(statement, opts) do
    Keyword.get(opts, :query_type) != :endpoint and
      not Keyword.get(opts, :validated_clickhouse_sql, false) and
      Keyword.get(opts, :enforced_clickhouse_settings, %{}) == %{} and
      Regex.match?(
        ~r/\A\s*(?:ALTER|ATTACH|CHECK|CREATE|DESCRIBE|DETACH|DROP|EXISTS|GRANT|KILL|OPTIMIZE|RENAME|REVOKE|SHOW|SYSTEM|TRUNCATE)\b/i,
        statement
      ) and
      not Regex.match?(~r/;\s*\S/, statement)
  end

  @spec validate_query_class_settings(Changeset.t()) :: Changeset.t()
  defp validate_query_class_settings(
         %Changeset{params: %{"query_class_settings" => _}} = changeset
       ) do
    case Changeset.get_field(changeset, :query_class_settings) do
      nil ->
        changeset

      settings ->
        case QueryClassSettings.normalize(settings) do
          {:ok, settings} -> Changeset.put_change(changeset, :query_class_settings, settings)
          {:error, reason} -> Changeset.add_error(changeset, :query_class_settings, reason)
        end
    end
  end

  defp validate_query_class_settings(changeset), do: changeset

  @spec validate_read_cluster_overrides(Changeset.t()) :: Changeset.t()
  defp validate_read_cluster_overrides(changeset) do
    rules = Changeset.get_field(changeset, :read_cluster_overrides) || []
    urls = Changeset.get_field(changeset, :read_only_urls) || %{}
    policies = Changeset.get_field(changeset, :query_class_settings) || %{}

    case ReadClusterOverrides.validate(rules, urls, policies) do
      :ok -> changeset
      {:error, reason} -> Changeset.add_error(changeset, :read_cluster_overrides, reason)
    end
  end

  @spec do_ch_query_on_label(
          Backend.t(),
          iodata(),
          term(),
          String.t() | nil,
          MintTypes.headers(),
          query_context()
        ) :: read_attempt()
  defp do_ch_query_on_label(%Backend{} = backend, statement, params, label, headers, context) do
    timeout = if Application.get_env(:logflare, :env) == :test, do: 1_000, else: 60_000

    backend_id = backend.id
    log_fun = fn entry -> handle_read_pool_log(entry, backend_id, label) end

    ch_opts =
      [
        decode: false,
        timeout: timeout,
        log: log_fun,
        headers: headers,
        checkout_retries: 0
      ]
      |> put_query_log_comment(context.log_comment)

    query = fn pool -> Ch.query(pool, statement, params, ch_opts) end

    started_at = System.monotonic_time()
    pool_result = query_pool(backend, label, query)

    duration = System.monotonic_time() - started_at

    metadata = %{
      backend_id: backend_id,
      class: context.class,
      read_cluster: read_cluster_tag(label)
    }

    decoded_result = decode_pool_result(pool_result, duration, metadata)
    emit_query_stop(duration, metadata, query_outcome(decoded_result))

    case decoded_result do
      {:ok, {rows, headers}} ->
        {read_bytes, read_rows} = parse_summary_read_stats(headers)
        emit_query_read_telemetry(read_bytes, read_rows, metadata)
        {:ok, {rows, read_bytes}}

      {:error, error} ->
        {:error, error |> to_query_error() |> log_query_error(backend, label)}

      {:pre_send_error, reason} ->
        error = :connection_error |> query_error(reason) |> log_query_error(backend, label)
        {:pre_send_error, error}
    end
  end

  @spec query_pool(
          Backend.t(),
          String.t() | nil,
          (pid() -> {:ok, Ch.Result.t()} | {:error, Exception.t()}),
          boolean()
        ) :: {:ok, Ch.Result.t()} | pool_failure()
  defp query_pool(%Backend{} = backend, label, query, retry? \\ true) do
    with {:pool, {:ok, pool}} <- {:pool, ensure_query_connection_manager_started(backend, label)},
         {:ok, _result} = result <- query.(pool) do
      result
    else
      {:pool, {:error, reason}} ->
        {:pre_send_error, reason}

      {:error, %Mint.HTTPError{module: Mint.HTTP1, reason: :closed}} when retry? ->
        query_pool(backend, label, query, false)

      {:error, %Mint.HTTPError{module: Mint.HTTP1, reason: :closed} = error} ->
        {:pre_send_error, error}

      {:error, _reason} = error ->
        error
    end
  catch
    # DBConnection exits the caller, rather than returning an error, when the
    # pool stops mid-checkout. A pool stopped once drained after a refresh, or
    # when idle, exits with :normal, or :noproc if the pool is gone before
    # checkout; both are worth one retry.
    # Backend deletion exits with :shutdown and must not restart the pool.
    # The shape comes from the private DBConnection.Holder, so recheck it
    # on upgrades.
    :exit, {reason, {DBConnection.Holder, :checkout, _args}}
    when reason in [:normal, :noproc] and retry? ->
      query_pool(backend, label, query, false)

    :exit, {reason, {DBConnection.Holder, :checkout, _args}} ->
      {:pre_send_error, reason}
  end

  @spec log_query_error(QueryError.t(), Backend.t(), String.t() | nil) :: QueryError.t()
  defp log_query_error(%QueryError{} = error, %Backend{} = backend, label) do
    QueryError.log(error,
      user_id: backend.user_id,
      backend_id: backend.id,
      backend_token: backend.token,
      clickhouse_read_cluster: label,
      host: ConnectionManager.read_host(backend, label)
    )
  end

  @spec warn_on_unconfigured_read_cluster(Backend.t(), String.t() | nil, String.t() | nil) :: :ok
  defp warn_on_unconfigured_read_cluster(%Backend{} = backend, requested, label)
       when is_non_empty_binary(requested) and requested != label do
    level = if QueryClassSettings.class_label?(requested), do: :debug, else: :warning

    Logger.log(
      level,
      "ClickHouse read cluster not configured, falling back to resolved read cluster",
      user_id: backend.user_id,
      backend_id: backend.id,
      clickhouse_requested_read_cluster: requested,
      clickhouse_resolved_read_cluster: label
    )

    :ok
  end

  defp warn_on_unconfigured_read_cluster(_backend, _requested, _label), do: :ok

  @spec maybe_retry_on_default_cluster(
          Backend.t(),
          iodata(),
          term(),
          String.t() | nil,
          MintTypes.headers(),
          query_context(),
          {:pre_send_error, QueryError.t()}
        ) :: {read_attempt(), String.t() | nil}
  defp maybe_retry_on_default_cluster(
         %Backend{} = backend,
         statement,
         params,
         label,
         headers,
         context,
         {:pre_send_error, %QueryError{raw_error: reason}} = failure
       ) do
    default = default_read_cluster_label(backend)

    if is_non_empty_binary(default) and default != label and pool_failover_allowed?(reason) do
      {fail_over_to_default_cluster(backend, statement, params, label, headers, context, default),
       default}
    else
      {failure, label}
    end
  end

  @spec pool_failover_allowed?(term()) :: boolean()
  defp pool_failover_allowed?(:backend_not_found), do: false
  defp pool_failover_allowed?(:shutdown), do: false
  defp pool_failover_allowed?({:shutdown, _reason}), do: false
  defp pool_failover_allowed?(_reason), do: true

  @spec fail_over_to_default_cluster(
          Backend.t(),
          iodata(),
          term(),
          String.t() | nil,
          MintTypes.headers(),
          query_context(),
          String.t()
        ) :: read_attempt()
  defp fail_over_to_default_cluster(backend, statement, params, label, headers, context, default) do
    Logger.warning(
      "ClickHouse read cluster unhealthy, falling back to default read cluster",
      user_id: backend.user_id,
      backend_id: backend.id,
      clickhouse_read_cluster: label,
      clickhouse_default_read_cluster: default
    )

    :telemetry.execute(
      [:logflare, :clickhouse, :read_pool, :failover],
      %{count: 1},
      %{backend_id: backend.id, read_cluster: read_cluster_tag(label), class: context.class}
    )

    do_ch_query_on_label(backend, statement, params, default, headers, context)
  end

  @spec handle_read_pool_log(DBConnection.LogEntry.t(), pos_integer(), String.t() | nil) :: :ok
  defp handle_read_pool_log(
         %DBConnection.LogEntry{
           result: {:error, %DBConnection.ConnectionError{reason: reason}},
           connection_time: nil
         },
         backend_id,
         label
       ) do
    :telemetry.execute(
      [:logflare, :clickhouse, :read_pool, :checkout_error],
      %{count: 1},
      %{backend_id: backend_id, read_cluster: read_cluster_tag(label), reason: reason}
    )
  end

  defp handle_read_pool_log(%DBConnection.LogEntry{} = entry, backend_id, label) do
    metadata = %{backend_id: backend_id, read_cluster: read_cluster_tag(label)}

    measurements =
      entry
      |> Map.take(read_pool_measurement_keys(entry.result))
      |> Map.filter(fn {_key, value} -> is_integer(value) end)

    emit_checkout_telemetry(measurements, metadata)
    warn_on_slow_checkout(measurements, metadata)
  end

  @spec read_pool_measurement_keys(tuple()) :: [atom()]
  defp read_pool_measurement_keys({:error, %Mint.HTTPError{module: Mint.HTTP1, reason: :closed}}),
    do: [:pool_time, :idle_time]

  defp read_pool_measurement_keys(_result), do: [:pool_time, :idle_time, :connection_time]

  @spec emit_checkout_telemetry(map(), map()) :: :ok
  defp emit_checkout_telemetry(measurements, metadata) when map_size(measurements) > 0 do
    :telemetry.execute([:logflare, :clickhouse, :read_pool, :checkout], measurements, metadata)
  end

  defp emit_checkout_telemetry(_measurements, _metadata), do: :ok

  @spec emit_query_error_telemetry(term(), map()) :: :ok
  defp emit_query_error_telemetry({:error, %QueryError{kind: kind}}, _metadata)
       when QueryError.is_user_error(kind),
       do: :ok

  defp emit_query_error_telemetry({:error, %QueryError{kind: kind}}, metadata) do
    :telemetry.execute(
      [:logflare, :clickhouse, :read_pool, :query_error],
      %{count: 1},
      Map.put(metadata, :error_kind, kind)
    )
  end

  defp emit_query_error_telemetry(_result, _metadata), do: :ok

  @spec warn_on_slow_checkout(map(), map()) :: :ok
  defp warn_on_slow_checkout(%{pool_time: pool_time}, metadata) do
    pool_ms = System.convert_time_unit(pool_time, :native, :millisecond)

    if pool_ms >= slow_pool_checkout_ms() do
      Logger.warning(
        "ClickHouse slow connection checkout: waited #{pool_ms}ms for a pool connection",
        backend_id: metadata.backend_id,
        clickhouse_read_cluster: metadata.read_cluster
      )
    end

    :ok
  end

  defp warn_on_slow_checkout(_measurements, _metadata), do: :ok

  @spec slow_pool_checkout_ms() :: non_neg_integer()
  defp slow_pool_checkout_ms do
    Application.get_env(:logflare, __MODULE__)[:slow_pool_checkout_ms] ||
      @ch_slow_pool_checkout_ms
  end

  @spec to_query_error(term()) :: QueryError.t()
  defp to_query_error(%Ch.Error{} = error), do: QueryErrorNormalizer.normalize(error)

  defp to_query_error(%DBConnection.ConnectionError{reason: :queue_timeout} = error) do
    query_error(:pool_exhausted, error)
  end

  defp to_query_error(%DBConnection.ConnectionError{} = error) do
    query_error(:connection_error, error)
  end

  defp to_query_error(%Mint.TransportError{reason: :timeout} = error) do
    query_error(:timeout, error)
  end

  defp to_query_error(%Mint.TransportError{} = error) do
    query_error(:connection_error, error)
  end

  defp to_query_error(%Mint.HTTPError{} = error) do
    query_error(:connection_error, error)
  end

  defp to_query_error(error) do
    query_error(:backend_error, error)
  end

  @spec query_error(QueryError.kind(), term()) :: QueryError.t()
  defp query_error(kind, raw_error) do
    %QueryError{
      kind: kind,
      raw_error: raw_error,
      backend: __MODULE__
    }
  end

  @spec execute_direct_query(url :: String.t(), config :: map(), statement :: String.t()) ::
          {:ok, list()} | {:error, term()}
  defp execute_direct_query(url, config, statement) do
    execute_direct_query(url, config, statement, {config.username, config.password})
  end

  @spec execute_direct_query(
          url :: String.t(),
          config :: map(),
          statement :: String.t(),
          credentials :: {String.t() | nil, String.t() | nil}
        ) :: {:ok, list()} | {:error, term()}
  defp execute_direct_query(url, config, statement, {username, password}) do
    {scheme, hostname, port} = EndpointUtils.origin(url, Map.get(config, :port))
    timeout = if Application.get_env(:logflare, :env) == :test, do: 1_000, else: 30_000

    ch_opts = [
      scheme: scheme,
      hostname: hostname,
      port: port,
      database: config.database,
      username: username,
      password: password,
      pool_size: 1,
      settings: [],
      timeout: timeout
    ]

    case Ch.start_link(ch_opts) do
      {:ok, pid} ->
        try do
          run_direct_query(pid, statement, timeout)
        after
          stop_direct_pool(pid)
        end

      {:error, error} ->
        {:error, to_query_error(error)}
    end
  end

  @spec run_direct_query(pid(), String.t(), timeout()) :: {:ok, list()} | {:error, QueryError.t()}
  defp run_direct_query(pid, statement, timeout) do
    case Ch.query(pid, statement, [], decode: false, timeout: timeout) do
      {:ok, %Ch.Result{} = result} -> {:ok, decode_ch_result(result)}
      {:error, error} -> {:error, to_query_error(error)}
    end
  catch
    :exit, {_reason, {DBConnection.Holder, :checkout, _args}} = reason ->
      {:error, query_error(:connection_error, reason)}
  end

  defp stop_direct_pool(pid) do
    GenServer.stop(pid)
  catch
    :exit, {:noproc, {GenServer, :stop, _args}} -> :ok
  end

  @doc """
  Inserts a list of `LogEvent` structs into a type-specific ingest table.

  When `opts` includes `async: true`, the insert is routed through ClickHouse
  async inserts so the server coalesces sparse, late-arriving batches into
  fewer, fatter parts.

  All inserts carry a server-side `max_execution_time` of
  #{@insert_max_execution_time_seconds} seconds.
  """
  @spec insert_log_events(Backend.t(), [LogEvent.t()], TypeDetection.event_type(), keyword()) ::
          :ok | {:error, term()}
  def insert_log_events(backend, events, event_type, opts \\ [])

  def insert_log_events(%Backend{}, [], _event_type, _opts), do: :ok

  def insert_log_events(%Backend{} = backend, [%LogEvent{} | _] = events, event_type, opts)
      when is_event_type(event_type) do
    Logger.metadata(backend_id: backend.id)
    table_name = clickhouse_ingest_table_name(backend, event_type)
    async? = Keyword.get(opts, :async, false)
    insert_opts = [{:async, async?} | build_insert_opts(backend, opts)]

    backend
    |> Ingester.insert(table_name, events, event_type, insert_opts)
    |> handle_insert_result(backend, event_type, async?)
  end

  @doc """
  Inserts a pre-gzipped RowBinary payload into the appropriate type-specific ingest table.

  Bypasses encoding and compression. Intended for streaming-zlib pipelines.
  """
  @spec insert_log_events_compressed(
          Backend.t(),
          TypeDetection.event_type(),
          compressed :: binary(),
          opts :: keyword()
        ) :: :ok | {:error, term()}
  def insert_log_events_compressed(%Backend{} = backend, event_type, compressed, opts \\ [])
      when is_event_type(event_type) and is_binary(compressed) do
    Logger.metadata(backend_id: backend.id)
    table_name = clickhouse_ingest_table_name(backend, event_type)
    async? = Keyword.get(opts, :async, false)
    insert_opts = [{:async, async?} | build_insert_opts(backend, opts)]

    backend
    |> Ingester.insert_compressed(table_name, event_type, compressed, insert_opts)
    |> handle_insert_result(backend, event_type, async?)
  end

  @spec handle_insert_result(
          :ok | {:error, term()},
          Backend.t(),
          TypeDetection.event_type(),
          boolean()
        ) :: :ok | {:error, term()}
  defp handle_insert_result(:ok, backend, event_type, async?) do
    emit_insert_telemetry(backend, event_type, async?, :ok, :none)
    :ok
  end

  defp handle_insert_result({:error, reason}, backend, event_type, async?) do
    Logger.warning("ClickHouse http insert error.",
      host: insert_host(backend.config, async?),
      error_string: Ingester.error_string(reason)
    )

    emit_insert_telemetry(backend, event_type, async?, :error, Ingester.error_class(reason))

    {:error, reason}
  end

  @spec emit_insert_telemetry(
          Backend.t(),
          TypeDetection.event_type(),
          boolean(),
          :ok | :error,
          Ingester.error_class() | :none
        ) :: :ok
  defp emit_insert_telemetry(backend, event_type, async?, result, error_class) do
    :telemetry.execute(
      [:logflare, :clickhouse, :insert, :result],
      %{count: 1},
      %{
        backend_id: backend.id,
        event_type: event_type,
        async: async?,
        result: result,
        error_class: error_class
      }
    )
  end

  @spec build_insert_opts(Backend.t(), keyword()) :: keyword()
  defp build_insert_opts(%Backend{config: config}, opts) do
    insert_settings(Keyword.get(opts, :async, false), config || %{})
  end

  @spec insert_settings(boolean(), map()) :: keyword()
  defp insert_settings(true, config), do: base_insert_opts() ++ async_insert_opts(config)
  defp insert_settings(false, _config), do: base_insert_opts()

  @spec base_insert_opts() :: keyword()
  defp base_insert_opts do
    [max_execution_time: @insert_max_execution_time_seconds]
  end

  # The endpoint host an HTTP insert actually targets, for failure logging: async inserts
  # hit the dedicated `async_insert_cluster_url` when configured (falling back to the
  # primary URL), mirroring the routing in `Ingester`; everything else hits the primary URL.
  @spec insert_host(term(), boolean()) :: String.t() | nil
  defp insert_host(%{async_insert_cluster_url: async_url} = config, true)
       when is_non_empty_binary(async_url) do
    EndpointUtils.host(async_url) || EndpointUtils.host(Map.get(config, :url))
  end

  defp insert_host(config, _async?) when is_map(config) do
    EndpointUtils.host(Map.get(config, :url))
  end

  defp insert_host(_config, _async?), do: nil

  @spec async_insert_opts(map()) :: keyword()
  defp async_insert_opts(config) do
    [
      async_insert: 1,
      wait_for_async_insert: 1,
      wait_for_async_insert_timeout: @insert_max_execution_time_seconds,
      async_insert_busy_timeout_max_ms: async_insert_busy_timeout_max_ms(config)
    ] ++ async_insert_max_data_size_opts(config)
  end

  @spec async_insert_busy_timeout_max_ms(map()) :: pos_integer()
  defp async_insert_busy_timeout_max_ms(%{async_insert_busy_timeout_max_ms: timeout_ms})
       when is_integer(timeout_ms) do
    bounds = @async_insert_flush_bounds.async_insert_busy_timeout_max_ms
    timeout_ms |> max(bounds.min) |> min(bounds.max)
  end

  defp async_insert_busy_timeout_max_ms(_config), do: @default_async_insert_busy_timeout_max_ms

  @spec async_insert_max_data_size_opts(map()) :: keyword()
  defp async_insert_max_data_size_opts(%{async_insert_max_data_size: max_bytes})
       when is_integer(max_bytes) do
    bounds = @async_insert_flush_bounds.async_insert_max_data_size
    [async_insert_max_data_size: max_bytes |> max(bounds.min) |> min(bounds.max)]
  end

  defp async_insert_max_data_size_opts(_config), do: []

  @doc """
  Provisions all type-specific ingest tables for the backend, if they do not already exist.

  Creates one table per log type: `_logs`, `_metrics`, and `_traces`.
  """
  @spec provision_ingest_tables(Backend.t()) :: :ok | {:error, QueryError.t()}
  def provision_ingest_tables(%Backend{config: config} = backend) do
    cloud? = EndpointUtils.clickhouse_cloud_url?(config[:url])

    Enum.reduce_while([:log, :metric, :trace], :ok, fn event_type, :ok ->
      table_name = clickhouse_ingest_table_name(backend, event_type)
      ddl_opts = build_ddl_opts(event_type, cloud?)
      statement = QueryTemplates.create_table_statement(table_name, event_type, ddl_opts)

      case execute_direct_query(config.url, config, statement) do
        {:ok, _} -> {:cont, :ok}
        {:error, _} = error -> {:halt, error}
      end
    end)
  end

  @spec build_ddl_opts(TypeDetection.event_type(), boolean()) :: Keyword.t()
  defp build_ddl_opts(:log, cloud?), do: [clickhouse_cloud: cloud?]

  defp build_ddl_opts(_event_type, cloud?) do
    [clickhouse_cloud: cloud? and QueryTemplates.apply_cloud_settings_to_all_tables?()]
  end

  @doc false
  @impl Supervisor
  def init(%Backend{} = backend) do
    backend = Backends.typecast_config_string_map_to_atom_map(backend)

    IngestEventQueue.current_generation_tid({:consolidated, backend.id})
    IngestEventQueue.upsert_tid({:consolidated, backend.id, nil})

    children =
      if(Application.get_env(:logflare, :env) != :test,
        do: [Provisioner.child_spec(backend.id)],
        else: []
      ) ++
        [
          CircuitBreaker.child_spec(backend),
          {
            DynamicPipeline,
            name: Backends.via_backend(backend, Pipeline),
            pipeline: Pipeline,
            pipeline_args: [backend: backend],
            min_pipelines: @min_pipelines,
            max_pipelines: 1,
            initial_count: @min_pipelines,
            resolve_interval: @resolve_interval,
            shutdown: @pipeline_shutdown_ms,
            resolve_count: fn state ->
              lens = IngestEventQueue.list_pending_counts({:consolidated, backend.id})

              resolve_pipeline_count(state, lens)
            end
          }
        ]

    Supervisor.init(children, strategy: :one_for_one)
  end

  # produce fewer, larger batches for ClickHouse efficiency
  #
  # Exposed (not private) so it can be unit tested directly, same convention as
  # Backends.handle_resolve_count/3 (BigQuery's counterpart).
  @doc false
  @spec resolve_pipeline_count(map(), [{term(), non_neg_integer()}]) :: non_neg_integer()
  def resolve_pipeline_count(state, lens) do
    startup_size = startup_queue_size(lens)

    lens_no_startup =
      Enum.filter(lens, fn
        {{:consolidated, _bid, nil}, _val} -> false
        _ -> true
      end)

    lens_no_startup_values = Enum.map(lens_no_startup, fn {_, v} -> v end)
    len = Enum.map(lens, fn {_, v} -> v end) |> Enum.sum()

    last_decr = state.last_count_decrease || NaiveDateTime.utc_now()
    sec_since_last_decr = NaiveDateTime.diff(NaiveDateTime.utc_now(), last_decr)

    # Gated on every queue being above threshold, not the average: an average can
    # still be dragged over threshold by a single large outlier while every other
    # queue sits idle (e.g. [30_000, 0] and [60_000, 0, 0, 0] both average to
    # exactly @scaling_threshold with empty queues in the mix). Weighted routing
    # (see IngestEventQueue.weight_by_load/2) already fills the least-loaded queue
    # preferentially, so if even that one is over threshold the fleet genuinely
    # needs the extra pipeline.
    fleet_above_threshold? =
      lens_no_startup_values != [] and
        Enum.all?(lens_no_startup_values, &(&1 >= @scaling_threshold))

    cond do
      # Scale up if startup queue has events (pipeline not yet ready)
      startup_size > 0 ->
        state.pipeline_count + 1

      # Scale up only if the fleet is loaded on average, not just one outlier
      fleet_above_threshold? and len > 0 ->
        state.pipeline_count + 1

      # Faster decrease when queues are low
      Enum.all?(lens_no_startup_values, &(&1 < div(@scaling_threshold, 10))) and
        len < @scaling_threshold and state.pipeline_count > 1 and
          (sec_since_last_decr > 30 or state.last_count_decrease == nil) ->
        state.pipeline_count - 1

      true ->
        state.pipeline_count
    end
  end

  @spec startup_queue_size([{term(), non_neg_integer()}]) :: non_neg_integer()
  defp startup_queue_size(lens) do
    Enum.find_value(lens, 0, fn
      {{:consolidated, _bid, nil}, value} -> value
      _ -> false
    end)
  end

  @spec redact_query_password(map()) :: map()
  defp redact_query_password(%{query_password: password} = config)
       when is_non_empty_binary(password),
       do: %{config | query_password: "REDACTED"}

  defp redact_query_password(config), do: config

  defp validate_user_pass(changeset) do
    user = Changeset.get_field(changeset, :username)
    pass = Changeset.get_field(changeset, :password)
    user_pass = [user, pass]

    if user_pass != [nil, nil] and Enum.any?(user_pass, &is_nil/1) do
      msg = "Both username and password must be provided for auth"

      changeset
      |> Changeset.add_error(:username, msg)
      |> Changeset.add_error(:password, msg)
    else
      changeset
    end
  end

  @spec validate_query_user_pass(Changeset.t()) :: Changeset.t()
  defp validate_query_user_pass(changeset) do
    validate_query_user_pass(
      changeset,
      Changeset.get_field(changeset, :query_user),
      Changeset.get_field(changeset, :query_password)
    )
  end

  @spec validate_query_user_pass(Changeset.t(), term(), term()) :: Changeset.t()
  defp validate_query_user_pass(changeset, user, pass)
       when is_non_empty_binary(user) and is_non_empty_binary(pass),
       do: changeset

  defp validate_query_user_pass(changeset, user, pass)
       when not is_non_empty_binary(user) and not is_non_empty_binary(pass),
       do: changeset

  defp validate_query_user_pass(changeset, _user, _pass) do
    msg = "Both query user and query password must be provided for a dedicated query user"

    changeset
    |> Changeset.add_error(:query_user, msg)
    |> Changeset.add_error(:query_password, msg)
  end

  @spec validate_read_only_urls(Changeset.t()) :: Changeset.t()
  defp validate_read_only_urls(changeset) do
    changeset
    |> Changeset.get_field(:read_only_urls)
    |> case do
      urls when is_map(urls) -> Enum.reduce(urls, changeset, &validate_read_only_url_entry/2)
      _ -> changeset
    end
  end

  @spec validate_read_only_url_entry({String.t(), term()}, Changeset.t()) :: Changeset.t()
  defp validate_read_only_url_entry({@unlabeled_read_cluster_tag = label, _url}, changeset) do
    Changeset.add_error(
      changeset,
      :read_only_urls,
      "read cluster label \"#{label}\" is reserved for the unlabeled read pool"
    )
  end

  defp validate_read_only_url_entry({label, url}, changeset) do
    if is_non_empty_binary(url) and Regex.match?(~r/https?\:\/\/.+/, url) do
      changeset
    else
      Changeset.add_error(changeset, :read_only_urls, "invalid URL for read cluster \"#{label}\"")
    end
  end

  @spec validate_default_read_cluster(Changeset.t()) :: Changeset.t()
  defp validate_default_read_cluster(changeset) do
    urls = Changeset.get_field(changeset, :read_only_urls) || %{}
    default = Changeset.get_field(changeset, :default_read_cluster)

    validate_default_read_cluster(changeset, urls, default)
  end

  @spec validate_default_read_cluster(Changeset.t(), map(), term()) :: Changeset.t()
  defp validate_default_read_cluster(changeset, urls, _default) when map_size(urls) == 0,
    do: changeset

  defp validate_default_read_cluster(changeset, _urls, default)
       when not is_non_empty_binary(default),
       do: changeset

  defp validate_default_read_cluster(changeset, urls, default) do
    if Map.has_key?(urls, default) do
      changeset
    else
      Changeset.add_error(
        changeset,
        :default_read_cluster,
        "must match one of the defined read cluster labels"
      )
    end
  end

  @spec decode_pool_result({:ok, Ch.Result.t()} | pool_failure(), integer(), map()) ::
          {:ok, {[map()], MintTypes.headers()}} | pool_failure()
  defp decode_pool_result({:ok, %Ch.Result{} = result}, duration, metadata) do
    {:ok, {decode_ch_result(result), result.headers}}
  rescue
    error ->
      emit_query_stop(duration, metadata, :other_error)
      reraise error, __STACKTRACE__
  end

  defp decode_pool_result(failure, _duration, _metadata), do: failure

  @spec decode_ch_result(Ch.Result.t()) :: [map()]
  defp decode_ch_result(%Ch.Result{} = result) do
    format = get_response_header(result.headers, "x-clickhouse-format")

    case format do
      "RowBinaryWithNamesAndTypes" ->
        data = IO.iodata_to_binary(result.data)

        {_names, types, _rest} = parse_row_binary_header(data)
        [names | rows] = Ch.RowBinary.decode_names_and_rows(data)

        uuid_indices = uuid_column_indices(types)
        rows = convert_uuid_values(rows, uuid_indices)

        Enum.map(rows, fn row ->
          names |> Enum.zip(row) |> Map.new()
        end)

      _ ->
        []
    end
  end

  @spec get_response_header([{String.t(), String.t()}], String.t()) :: String.t() | nil
  defp get_response_header(headers, name) when is_list(headers) do
    Enum.find_value(headers, fn {k, v} -> if k == name, do: v end)
  end

  @doc """
  Returns the query class tag for metrics: a known query class, `"other"` for any other
  label, or `"(unlabeled)"` when no label was requested. Unknown labels are folded into
  one value so callers cannot create unbounded metric series.
  """
  @spec query_class_tag(term()) :: String.t()
  def query_class_tag(label) when is_non_empty_binary(label) do
    if QueryClassSettings.class_label?(label), do: label, else: @other_query_class_tag
  end

  def query_class_tag(_label), do: @unlabeled_read_cluster_tag

  @spec query_context(Backend.t(), keyword()) :: query_context()
  defp query_context(%Backend{config: config}, opts) do
    class = query_class_tag(Keyword.get(opts, :read_cluster))

    %{class: class, log_comment: query_log_comment(config, class, opts)}
  end

  @spec query_log_comment(map(), String.t(), keyword()) :: String.t() | nil
  defp query_log_comment(%{log_read_query_comments: true}, class, opts) do
    requested = Keyword.get_lazy(opts, :requested_read_cluster, fn -> opts[:read_cluster] end)

    Jason.encode!(%{
      "class" => class,
      "requested" => sanitize_log_comment_label(requested),
      "endpoint_id" => Keyword.get(opts, :endpoint_id),
      "rule" => Keyword.get(opts, :read_cluster_rule)
    })
  end

  defp query_log_comment(_config, _class, _opts), do: nil

  @spec sanitize_log_comment_label(term()) :: String.t() | nil
  defp sanitize_log_comment_label(label) when is_binary(label) do
    label
    |> String.replace_invalid()
    |> String.byte_slice(0, @max_log_comment_label_bytes)
  end

  defp sanitize_log_comment_label(_label), do: nil

  @spec put_query_log_comment([Ch.query_option()], String.t() | nil) :: [Ch.query_option()]
  defp put_query_log_comment(opts, nil), do: opts

  defp put_query_log_comment(opts, comment),
    do: Keyword.put(opts, :settings, log_comment: comment)

  @spec emit_query_stop(integer(), map(), atom()) :: :ok
  defp emit_query_stop(duration, metadata, outcome) do
    :telemetry.execute(
      [:logflare, :clickhouse, :query, :stop],
      %{duration: duration, count: 1},
      Map.put(metadata, :outcome, outcome)
    )
  end

  @spec emit_query_read_telemetry(query_read_count(), query_read_count(), map()) :: :ok
  defp emit_query_read_telemetry(read_bytes, read_rows, metadata)
       when is_integer(read_bytes) and is_integer(read_rows) do
    :telemetry.execute(
      [:logflare, :clickhouse, :query, :read],
      %{read_bytes: read_bytes, read_rows: read_rows},
      metadata
    )
  end

  defp emit_query_read_telemetry(_read_bytes, _read_rows, _metadata), do: :ok

  @spec query_outcome(term()) :: atom()
  defp query_outcome({:ok, _result}), do: :ok

  defp query_outcome({:error, %Ch.Error{code: code}}) when is_map_key(@query_outcome_codes, code),
    do: Map.fetch!(@query_outcome_codes, code)

  defp query_outcome({:error, %Mint.TransportError{reason: :timeout}}), do: :timeout
  defp query_outcome({:error, %Mint.TransportError{}}), do: :connection_error
  defp query_outcome({:error, %Mint.HTTPError{}}), do: :connection_error
  defp query_outcome({:error, %DBConnection.ConnectionError{}}), do: :connection_error
  defp query_outcome({:pre_send_error, _reason}), do: :connection_error
  defp query_outcome(_result), do: :other_error

  @spec parse_summary_read_stats([{String.t(), String.t()}]) ::
          {query_read_count(), query_read_count()}
  defp parse_summary_read_stats(headers) do
    with raw when is_binary(raw) <- get_response_header(headers, "x-clickhouse-summary"),
         {:ok, %{} = summary} <- Jason.decode(raw) do
      {parse_summary_count(summary["read_bytes"]), parse_summary_count(summary["read_rows"])}
    else
      _ -> {:not_supported, :not_supported}
    end
  end

  @spec parse_summary_count(term()) :: query_read_count()
  defp parse_summary_count(count)
       when is_integer(count) and count >= 0 and count <= @max_otlp_count,
       do: count

  defp parse_summary_count(count) when is_binary(count) do
    case Integer.parse(count) do
      {value, ""} -> parse_summary_count(value)
      _ -> :not_supported
    end
  end

  defp parse_summary_count(_count), do: :not_supported

  @spec parse_row_binary_header(binary()) :: {[String.t()], [String.t()], binary()}
  defp parse_row_binary_header(data) do
    {num_cols, rest} = decode_varuint(data)
    {names, rest} = decode_n_strings(rest, num_cols, [])
    {types, rest} = decode_n_strings(rest, num_cols, [])
    {names, types, rest}
  end

  defp decode_n_strings(data, 0, acc), do: {Enum.reverse(acc), data}

  defp decode_n_strings(data, n, acc) do
    {string, rest} = decode_lp_string(data)
    decode_n_strings(rest, n - 1, [string | acc])
  end

  defp decode_varuint(<<0::1, byte::7, rest::bytes>>), do: {byte, rest}

  defp decode_varuint(<<1::1, byte::7, rest::bytes>>) do
    {value, rest} = decode_varuint(rest)
    {byte + Bitwise.bsl(value, 7), rest}
  end

  defp decode_lp_string(data) do
    {len, rest} = decode_varuint(data)
    <<string::binary-size(^len), rest::bytes>> = rest
    {string, rest}
  end

  @spec uuid_column_indices([String.t()]) :: MapSet.t(non_neg_integer())
  defp uuid_column_indices(type_strings) do
    type_strings
    |> Enum.with_index()
    |> Enum.filter(fn {type, _idx} -> String.contains?(type, "UUID") end)
    |> Enum.map(fn {_type, idx} -> idx end)
    |> MapSet.new()
  end

  defp convert_uuid_values(rows, uuid_indices) do
    if MapSet.size(uuid_indices) > 0 do
      Enum.map(rows, &convert_row_uuids(&1, uuid_indices))
    else
      rows
    end
  end

  defp convert_row_uuids(row, uuid_indices) do
    row
    |> Enum.with_index()
    |> Enum.map(fn {value, idx} ->
      if MapSet.member?(uuid_indices, idx), do: cast_uuid_value(value), else: value
    end)
  end

  defp cast_uuid_value(nil), do: nil
  defp cast_uuid_value(values) when is_list(values), do: Enum.map(values, &cast_uuid_value/1)
  defp cast_uuid_value(<<_::128>> = bin), do: Ecto.UUID.cast!(bin)
  defp cast_uuid_value(other), do: other

  @spec execute_query_with_params(
          Backend.t(),
          query_string :: String.t(),
          declared_params :: [String.t()],
          input_params :: map(),
          opts :: Keyword.t()
        ) ::
          {:ok, QueryResult.t()} | {:error, any()}
  defp execute_query_with_params(
         %Backend{} = backend,
         query_string,
         declared_params,
         input_params,
         opts
       ) do
    execute_query_with_params(backend, query_string, declared_params, input_params, opts, nil)
  end

  @spec execute_query_with_params(
          Backend.t(),
          query_string :: String.t(),
          declared_params :: [String.t()],
          input_params :: map(),
          opts :: Keyword.t(),
          max_rows :: pos_integer() | nil
        ) ::
          {:ok, QueryResult.t()} | {:error, any()}
  defp execute_query_with_params(
         %Backend{} = backend,
         query_string,
         declared_params,
         input_params,
         opts,
         max_rows
       ) do
    converted_query = convert_query_params(query_string, declared_params)
    ch_params = Map.take(input_params, declared_params)
    query_opts = put_replica_tag_header(opts, backend, input_params)

    case execute_ch_query(backend, converted_query, ch_params, query_opts) do
      {:ok, {rows, bytes}} ->
        rows = if is_pos_integer(max_rows), do: Enum.take(rows, max_rows), else: rows
        {:ok, QueryResult.new(rows, %{total_bytes_processed: bytes})}

      error ->
        error
    end
  end

  @spec put_replica_tag_header(Keyword.t(), Backend.t(), map()) :: Keyword.t()
  defp put_replica_tag_header(
         opts,
         %Backend{config: %{replica_routing_param: param}},
         input_params
       )
       when is_non_empty_binary(param) do
    case Map.get(input_params, param) do
      value when is_non_empty_binary(value) and byte_size(value) <= @replica_tag_max_bytes ->
        put_replica_tag_value(opts, value)

      _ ->
        opts
    end
  end

  defp put_replica_tag_header(opts, _backend, _input_params), do: opts

  @spec put_replica_tag_value(Keyword.t(), String.t()) :: Keyword.t()
  defp put_replica_tag_value(opts, value) do
    if Regex.match?(@replica_tag_value_pattern, value) do
      headers = Keyword.get(opts, :headers, [])
      Keyword.put(opts, :headers, [{@replica_tag_header, value} | headers])
    else
      opts
    end
  end

  @spec limit_endpoint_query(String.t(), term(), keyword()) ::
          {:ok, {String.t(), pos_integer() | nil}} | {:error, String.t()}
  defp limit_endpoint_query(query_string, %{max_limit: max_limit}, opts)
       when is_pos_integer(max_limit) do
    with {:ok, limited_query} <-
           ClickHouseSqlTransformer.apply_limit(query_string, max_limit, opts) do
      {:ok, {limited_query, max_limit}}
    end
  end

  defp limit_endpoint_query(query_string, _endpoint_query, _opts), do: {:ok, {query_string, nil}}

  @spec convert_query_params(sql_statement :: String.t(), allowed_params :: [String.t()]) ::
          String.t()
  defp convert_query_params(sql_statement, allowed_params)
       when is_non_empty_binary(sql_statement) and is_list(allowed_params) do
    allowed_set = MapSet.new(allowed_params)

    Regex.replace(@query_param_pattern, sql_statement, fn match, _heredoc_tag, _comment, param ->
      if MapSet.member?(allowed_set, param), do: "{#{param}:String}", else: match
    end)
  end

  @spec ensure_query_connection_manager_started(Backend.t(), String.t() | nil) ::
          {:ok, pid()} | {:error, term()}
  defp ensure_query_connection_manager_started(%Backend{id: backend_id} = backend, label) do
    via = Backends.via_backend(backend, ConnectionManager, label)

    via
    |> GenServer.whereis()
    |> maybe_start_query_connection_manager(backend_id, label)
    |> case do
      :ok -> ensure_pool_and_notify(backend, label)
      error -> error
    end
  end

  @spec maybe_start_query_connection_manager(pid() | nil, non_neg_integer(), String.t() | nil) ::
          :ok | {:error, term()}
  defp maybe_start_query_connection_manager(nil, backend_id, label)
       when is_non_negative_integer(backend_id) do
    backend = Backends.Cache.get_backend(backend_id)

    with child_spec <- ConnectionManager.child_spec(backend, label),
         {:ok, _pid} <- QueryConnectionSup.start_connection_manager(child_spec) do
      Logger.info(
        "Started query ConnectionManager for ClickHouse backend",
        backend_id: backend.id,
        clickhouse_read_cluster: label
      )

      :ok
    else
      {:error, {:already_started, _pid}} ->
        :ok

      {:error, reason} = error ->
        Logger.warning(
          "Failed to start query ConnectionManager for backend",
          backend_id: backend_id,
          clickhouse_read_cluster: label,
          reason: reason
        )

        error
    end
  end

  defp maybe_start_query_connection_manager(pid, _backend_id, _label) when is_pid(pid), do: :ok

  @spec ensure_pool_and_notify(Backend.t(), String.t() | nil) :: {:ok, pid()} | {:error, term()}
  defp ensure_pool_and_notify(%Backend{} = backend, label) do
    with {:ok, pool} <- ConnectionManager.fetch_pool(backend, label) do
      ConnectionManager.notify_activity(backend, label)
      {:ok, pool}
    end
  end
end
