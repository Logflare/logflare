defmodule Logflare.Backends.Adaptor.BigQueryAdaptor do
  @moduledoc false

  @behaviour Logflare.Backends.Adaptor
  @behaviour Logflare.Backends.SystemBackend

  use Supervisor

  import Logflare.Utils.Guards

  require Logger
  require OpenTelemetry.Tracer

  alias Ecto.Changeset
  alias Google.Cloud.Bigquery.Storage.V1.AppendRowsRequest.ArrowData
  alias Google.Cloud.Bigquery.Storage.V1.AppendRowsResponse
  alias Google.Cloud.Bigquery.Storage.V1.AppendRowsResponse.AppendResult
  alias GoogleApi.IAM.V1.Api.Projects, as: IAMProjects
  alias GoogleApi.IAM.V1.Model.CreateServiceAccountRequest
  alias GoogleApi.BigQuery.V2.Model
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Adaptor.BigQueryAdaptor.GoogleApiClient
  alias Logflare.Backends.Backend
  alias Logflare.Backends.DynamicPipeline
  alias Logflare.Backends.Ecto.SqlUtils
  alias Logflare.Backends.IngestEventQueue
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Backends.QueryError
  alias Logflare.BigQuery.SchemaTypes
  alias Logflare.Billing
  alias Logflare.BqRepo
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.Google
  alias Logflare.Google.BigQuery
  alias Logflare.Google.BigQuery.EventUtils
  alias Logflare.Google.BigQuery.GCPConfig
  alias Logflare.Google.BigQuery.GenUtils
  alias Logflare.Google.CloudResourceManager
  alias Logflare.LogEvent
  alias Logflare.Rules
  alias Logflare.SingleTenant
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.Sources.Source.BigQuery.Pipeline
  alias Logflare.Sources.Source.BigQuery.Schema
  alias Logflare.User
  alias Logflare.Users
  alias Logflare.Utils.Tasks
  alias Model.QueryParameter, as: Param
  alias Model.QueryParameterType, as: Type
  alias Model.QueryParameterValue, as: Value

  @managed_service_account_partition_count 5
  @service_account_prefix "logflare-managed"
  @timeout_error_regex ~r/timed out/i
  @search_query_timeout_ms 60_000
  @endpoint_query_timeout_ms 60_000
  @connection_test_timeout to_timeout(second: 10)
  @temporary_table_retry_delays [250, 750, 1_500]

  @impl Logflare.Backends.SystemBackend
  @spec on_system_start() :: :ok
  def on_system_start do
    create_managed_service_accounts()
    update_iam_policy()
    :ok
  end

  @impl Logflare.Backends.SystemBackend
  @spec on_source_start(Source.t()) :: :ok
  def on_source_start(%Source{token: source_token} = source) do
    %{
      user_id: user_id,
      bigquery_table_ttl: bigquery_table_ttl,
      bigquery_project_id: bigquery_project_id,
      bigquery_dataset_location: bigquery_dataset_location,
      bigquery_dataset_id: bigquery_dataset_id
    } = GenUtils.get_bq_user_info(source)

    Tasks.start_child(fn ->
      BigQuery.init_table!(
        user_id,
        source_token,
        bigquery_project_id,
        bigquery_table_ttl,
        bigquery_dataset_location,
        bigquery_dataset_id
      )
    end)

    :ok
  end

  @impl Logflare.Backends.SystemBackend
  @spec on_supabase_start() :: :ok
  def on_supabase_start do
    :timer.sleep(3_000)
    SingleTenant.update_supabase_source_schemas()
    :ok
  end

  @impl Logflare.Backends.Adaptor
  def start_link({source, backend} = source_backend) do
    Supervisor.start_link(__MODULE__, source_backend,
      name: Backends.via_source(source, __MODULE__, backend.id)
    )
  end

  @impl true
  def init({source, backend}) do
    backend = backend || %Backend{}

    user = Users.Cache.get!(source.user_id)
    plan = Billing.Cache.get_plan_by_user(user)

    project_id = backend.config.project_id
    dataset_id = backend.config.dataset_id
    # TODO: remove source_id metadata to reduce confusion
    Logger.metadata(
      source_id: source.token,
      source_token: source.token,
      user_id: user.id,
      system_source: source.system_source
    )

    children = [
      {Schema,
       [
         plan: plan,
         source: source,
         bigquery_project_id: project_id,
         bigquery_dataset_id: dataset_id,
         name: Backends.via_source(source, Schema, backend.id)
       ]},
      {
        DynamicPipeline,
        # soft limit before a new pipeline is created
        name: Backends.via_source(source, Pipeline, backend.id),
        pipeline: Pipeline,
        pipeline_args: [
          source: source,
          backend: backend,
          bigquery_project_id: project_id,
          bigquery_dataset_id: dataset_id
        ],
        min_pipelines: 0,
        max_pipelines: System.schedulers_online(),
        initial_count: 1,
        resolve_interval: 2_500,
        resolve_count: fn state ->
          source = Sources.refresh_source_metrics_for_ingest(source)

          lens = IngestEventQueue.list_pending_counts({source.id, backend.id})

          Backends.handle_resolve_count(state, lens, source.metrics.avg)
        end
      }
    ]

    Supervisor.init(children, strategy: :one_for_one, max_restarts: 10)
  end

  def insert_log_events_via_storage_write_api(log_events, opts) do
    context =
      Keyword.validate!(opts, [
        :project_id,
        :dataset_id,
        :source_token,
        :source_id,
        :source_token,
        :backend_id
      ])

    table_id = format_table_name(opts[:source_token])

    arrow_data =
      OpenTelemetry.Tracer.with_span "ingest.bq_serialize", %{
        attributes: %{insert_method: :bq_storage_write}
      } do
        OpenTelemetry.Tracer.set_attribute(:input_bytes, :erlang.external_size(log_events))

        arrow_data = encode_storage_write_rows(log_events)

        OpenTelemetry.Tracer.set_attribute(
          :serialized_bytes,
          Enum.sum_by(arrow_data, &:erlang.external_size(&1))
        )

        arrow_data
      end

    # append rows
    OpenTelemetry.Tracer.with_span "ingest.bq_api_call", %{
      attributes: %{insert_method: :bq_storage_write}
    } do
      case GoogleApiClient.append_rows({:arrow, arrow_data}, context, table_id) do
        {:error, reason} ->
          OpenTelemetry.Tracer.set_status(:error, inspect(reason))

        _ ->
          :ok
      end
    end
  end

  @spec encode_storage_write_rows([LogEvent.t()]) :: [ArrowData.t()]
  defp encode_storage_write_rows(log_events) do
    log_events
    |> Enum.map(&log_event_to_df_struct/1)
    |> normalize_df_struct_fields()
    |> GoogleApiClient.encode_ndjson()
    |> GoogleApiClient.encode_arrow_data()
  end

  @spec format_table_name(atom) :: String.t()
  def format_table_name(source_token) when is_atom(source_token) do
    Atom.to_string(source_token)
    |> String.replace("-", "_")
  end

  @impl Logflare.Backends.Adaptor
  @spec test_connection(Backend.t()) :: :ok | {:error, reason}
        when reason:
               :connection_error
               | :dataset_not_owned
               | :http_client_error
               | :http_server_error
               | :insert_error
               | :invalid_config
               | :invalid_dataset_id
               | :invalid_project_id
               | :table_creation_error
               | :unknown_error
  def test_connection(%Backend{} = backend) do
    with {:ok, config, source} <- connection_test_target(backend),
         {:ok, target} <- prepare_connection_test_table(backend, config, source) do
      append_connection_test_row(backend, config, target)
    end
  end

  @spec connection_test_target(Backend.t()) ::
          {:ok, %{project_id: String.t(), dataset_id: String.t()}, Source.t() | nil}
          | {:error, :invalid_config | :invalid_project_id | :invalid_dataset_id}
  def connection_test_target(%Backend{} = backend) do
    with {:ok, config} <- validate_connection_test_config(backend) do
      {:ok, config, connection_test_source(backend)}
    end
  end

  @spec prepare_connection_test_table(
          Backend.t(),
          %{project_id: String.t(), dataset_id: String.t()},
          Source.t() | nil
        ) :: {:ok, Source.t() | String.t()} | {:error, :dataset_not_owned | :table_creation_error}
  defp prepare_connection_test_table(
         backend,
         %{project_id: project_id, dataset_id: dataset_id},
         nil
       ) do
    table_id = "logflare_connection_test_" <> String.replace(Ecto.UUID.generate(), "-", "_")

    case Google.BigQuery.create_connection_test_table(
           backend.user_id,
           project_id,
           dataset_id,
           table_id
         ) do
      {:ok, %Model.Table{}} ->
        {:ok, table_id}

      {:error, :dataset_not_owned} = error ->
        error

      failure ->
        details =
          case failure do
            {:error, %Tesla.Env{status: status}} -> [http_status: status]
            _ -> []
          end

        Logger.warning(
          "BigQuery connection test could not create a temporary table.",
          [backend_id: backend.id, user_id: backend.user_id, table_name: table_id] ++ details
        )

        {:error, :table_creation_error}
    end
  end

  defp prepare_connection_test_table(_backend, _config, %Source{} = source), do: {:ok, source}

  @spec append_connection_test_row(
          Backend.t(),
          %{project_id: String.t(), dataset_id: String.t()},
          Source.t() | String.t()
        ) :: :ok | {:error, atom()}
  defp append_connection_test_row(
         %Backend{id: backend_id, user_id: user_id},
         %{project_id: project_id, dataset_id: dataset_id},
         target
       ) do
    id = Ecto.UUID.generate()

    event = %LogEvent{
      id: id,
      body: %{
        "event_message" => "Logflare BigQuery connection test. No action required.",
        "id" => id,
        "timestamp" => System.system_time(:microsecond)
      }
    }

    {table_id, storage_write_api?, rest_target} =
      case target do
        %Source{token: token, bq_storage_write_api: enabled?} ->
          {format_table_name(token), enabled?, %{source_token: token}}

        table_id when is_binary(table_id) ->
          {table_id, false, %{table_id: table_id}}
      end

    response =
      if storage_write_api? do
        rows = encode_storage_write_rows([event])
        opts = [project_id: project_id, dataset_id: dataset_id]

        append_storage_write_test_row(rows, opts, table_id)
      else
        append_rest_connection_test_row(
          Map.merge(rest_target, %{
            bigquery_project_id: project_id,
            bigquery_dataset_id: dataset_id
          }),
          [Pipeline.le_to_bq_row(event)]
        )
      end

    case response do
      :ok when storage_write_api? ->
        :ok

      {:ok, %Model.TableDataInsertAllResponse{insertErrors: errors}} when errors in [nil, []] ->
        :ok

      failure ->
        {reason, details} =
          case failure do
            {:ok, %Model.TableDataInsertAllResponse{insertErrors: errors}}
            when is_list(errors) ->
              {:insert_error, [insert_error_count: length(errors)]}

            {:ok, %Model.TableDataInsertAllResponse{}} ->
              {:insert_error, []}

            {:error, %Tesla.Env{status: status}} when status in 400..499 ->
              {:http_client_error, [http_status: status]}

            {:error, %Tesla.Env{status: status}} when status in 500..599 ->
              {:http_server_error, [http_status: status]}

            {:error, %Tesla.Env{status: status}} when is_integer(status) ->
              {:unknown_error, [http_status: status]}

            {:error, error} when error in [:closed, :emfile, :timeout] ->
              {:connection_error, [transport_error: error]}

            {:error, reason}
            when storage_write_api? and reason in [:connection_error, :insert_error] ->
              {reason, []}

            {:error, reason}
            when storage_write_api? and
                   reason in [
                     :missing_acknowledgement,
                     :unexpected_append_response,
                     :invalid_test_rows
                   ] ->
              {:unknown_error, [storage_write_error: reason]}

            _ ->
              {:unknown_error, []}
          end

        Logger.warning(
          "BigQuery connection test failed.",
          [
            backend_id: backend_id,
            user_id: user_id,
            table_name: table_id,
            reason: reason
          ] ++ details
        )

        {:error, reason}
    end
  end

  @spec append_rest_connection_test_row(map(), [Model.TableDataInsertAllRequestRows.t()]) ::
          {:ok, Model.TableDataInsertAllResponse.t()} | {:error, term()}
  defp append_rest_connection_test_row(%{table_id: _table_id} = target, rows) do
    append_temporary_connection_test_row(target, rows, @temporary_table_retry_delays)
  end

  defp append_rest_connection_test_row(target, rows),
    do: Google.BigQuery.stream_batch!(target, rows)

  @spec append_temporary_connection_test_row(
          map(),
          [Model.TableDataInsertAllRequestRows.t()],
          [non_neg_integer()]
        ) :: {:ok, Model.TableDataInsertAllResponse.t()} | {:error, term()}
  defp append_temporary_connection_test_row(target, rows, []) do
    Google.BigQuery.stream_batch!(target, rows)
  end

  defp append_temporary_connection_test_row(target, rows, [delay | delays]) do
    case Google.BigQuery.stream_batch!(target, rows) do
      {:error, %Tesla.Env{status: 404}} ->
        Process.sleep(delay)
        append_temporary_connection_test_row(target, rows, delays)

      result ->
        result
    end
  end

  @spec append_storage_write_test_row([ArrowData.t()], keyword(), String.t()) ::
          :ok | {:error, atom()}
  defp append_storage_write_test_row([_row] = rows, opts, table) do
    append = fn ->
      response = GoogleApiClient.append_rows_no_retry({:arrow, rows}, opts, table)
      check_storage_write_test_acknowledgement(response)
    end

    case Tasks.run_within(append, @connection_test_timeout) do
      {:ok, result} -> result
      _ -> {:error, :connection_error}
    end
  end

  defp append_storage_write_test_row(_rows, _opts, _table), do: {:error, :invalid_test_rows}

  @spec check_storage_write_test_acknowledgement({:ok, Enumerable.t()} | {:error, term()}) ::
          :ok | {:error, atom()}
  defp check_storage_write_test_acknowledgement({:ok, responses}) do
    acknowledgements =
      Enum.reduce(responses, [], fn
        response, [] -> [response]
        _response, _ -> :multiple_responses
      end)

    case acknowledgements do
      [{:ok, %AppendRowsResponse{response: {:append_result, %AppendResult{}}, row_errors: []}}] ->
        :ok

      [{:ok, %AppendRowsResponse{row_errors: [_error | _rest]}}] ->
        {:error, :insert_error}

      [{:ok, %AppendRowsResponse{response: {:error, _status}}}] ->
        {:error, :insert_error}

      [{:error, _reason}] ->
        {:error, :connection_error}

      [] ->
        {:error, :missing_acknowledgement}

      _ ->
        {:error, :unexpected_append_response}
    end
  end

  defp check_storage_write_test_acknowledgement({:error, _reason}),
    do: {:error, :connection_error}

  @spec validate_connection_test_config(Backend.t()) ::
          {:ok, %{project_id: String.t(), dataset_id: String.t()}}
          | {:error, :invalid_config | :invalid_project_id | :invalid_dataset_id}
  defp validate_connection_test_config(%Backend{id: id, user_id: user_id, config: config})
       when is_integer(id) and is_integer(user_id) and is_map(config) do
    project_id = Map.get(config, :project_id)
    dataset_id = Map.get(config, :dataset_id)

    cond do
      not is_non_empty_binary(project_id) -> {:error, :invalid_project_id}
      not is_non_empty_binary(dataset_id) -> {:error, :invalid_dataset_id}
      true -> {:ok, %{project_id: project_id, dataset_id: dataset_id}}
    end
  end

  defp validate_connection_test_config(%Backend{}), do: {:error, :invalid_config}

  @spec connection_test_source(Backend.t()) :: Source.t() | nil
  defp connection_test_source(%Backend{id: backend_id, user_id: user_id}) do
    sources = Sources.list_sources(backend_id: backend_id, user_id: user_id)
    direct_source = Enum.min_by(sources, & &1.id, fn -> nil end)

    case direct_source do
      %Source{} = source ->
        source

      nil ->
        connection_test_rule_source(backend_id, user_id)
    end
  end

  @spec connection_test_rule_source(pos_integer(), pos_integer()) :: Source.t() | nil
  defp connection_test_rule_source(backend_id, user_id) do
    rules = Rules.list_rules_by_user_id(user_id, backend_id)
    rule = Enum.min_by(rules, & &1.source_id, fn -> nil end)

    case rule do
      %{source_id: source_id} ->
        case Sources.fetch_source_by(id: source_id, user_id: user_id) do
          {:ok, %Source{} = source} -> source
          {:error, :not_found} -> nil
        end

      nil ->
        nil
    end
  end

  @impl Logflare.Backends.Adaptor
  def ecto_to_sql(%Ecto.Query{} = query, _opts) do
    with {:ok, {pg_sql, pg_params}} <- SqlUtils.ecto_to_pg_sql(query) do
      bq_sql = pg_sql_to_bq_sql(pg_sql)
      bq_params = Enum.map(pg_params, &pg_param_to_bq_param/1)
      {:ok, {bq_sql, bq_params}}
    end
  end

  @impl Logflare.Backends.Adaptor
  def execute_query(%Backend{} = backend, query_string, opts)
      when is_non_empty_binary(query_string) and is_list(opts) do
    execute_query(backend, {query_string, [], %{}}, opts)
  end

  def execute_query(
        %Backend{user_id: user_id},
        {query_string, declared_params, input_params},
        opts
      )
      when is_non_empty_binary(query_string) and is_list(declared_params) and is_map(input_params) and
             is_list(opts) do
    execute_query_with_context(user_id, query_string, declared_params, input_params, nil, opts)
  end

  def execute_query(
        %Backend{user_id: user_id},
        {query_string, declared_params, input_params, endpoint_query},
        opts
      )
      when is_non_empty_binary(query_string) and is_list(declared_params) and is_map(input_params) and
             is_list(opts) do
    execute_query_with_context(
      user_id,
      query_string,
      declared_params,
      input_params,
      endpoint_query,
      opts
    )
  end

  def execute_query({project_id, dataset_id, user_id}, {sql_string, params}, opts)
      when is_non_empty_binary(sql_string) and is_list(params) and is_list(opts) do
    with %User{} = user <- Users.Cache.get(user_id) do
      query_opts = build_base_query_opts(user, [dataset_id: dataset_id] ++ opts)
      execute_user_query(user, project_id, sql_string, params, query_opts)
    end
  end

  def execute_query({_project_id, dataset_id, user_id}, %Ecto.Query{} = query, opts)
      when is_list(opts) do
    with {:ok, {bq_sql, bq_params}} <- ecto_to_sql(query, opts),
         %User{} = user <- Users.Cache.get(user_id) do
      bq_sql =
        String.replace(bq_sql, "$$__DEFAULT_DATASET__$$", "`#{escape_bq_identifier(dataset_id)}`")

      execute_user_query(
        user,
        bq_sql,
        bq_params,
        # ecto queries are always positional
        build_base_query_opts(user, [dataset_id: dataset_id] ++ opts) ++
          [parameterMode: "POSITIONAL"]
      )
    end
  end

  def execute_query(
        %Backend{user_id: user_id, config: %{project_id: _project_id}},
        %Ecto.Query{} = query,
        opts
      )
      when is_list(opts) do
    with {:ok, {bq_sql, bq_params}} <- ecto_to_sql(query, opts),
         %User{} = user <- Users.Cache.get(user_id) do
      execute_user_query(user, bq_sql, bq_params, build_base_query_opts(user, opts))
    end
  end

  @impl Logflare.Backends.Adaptor
  def supports_default_ingest?, do: true

  @impl Logflare.Backends.Adaptor
  def cast_config(params, existing_config \\ %{}) do
    {existing_config, %{project_id: :string, dataset_id: :string}}
    |> Changeset.cast(params, [:project_id, :dataset_id])
  end

  @bq_identifier_pattern ~r/\A[a-zA-Z0-9_]+\z/
  @gcp_project_id_pattern ~r/\A[a-z][a-z0-9\-]{4,28}[a-z0-9]\z/

  @spec bq_identifier_pattern() :: Regex.t()
  def bq_identifier_pattern, do: @bq_identifier_pattern

  @impl Logflare.Backends.Adaptor
  def validate_config(changeset) do
    changeset
    |> Changeset.validate_format(:dataset_id, @bq_identifier_pattern,
      message: "must contain only letters, numbers, and underscores"
    )
    |> Changeset.validate_format(:project_id, @gcp_project_id_pattern,
      message: "must be a valid GCP project ID"
    )
  end

  @impl Logflare.Backends.Adaptor
  def redact_config(config), do: config

  @impl Logflare.Backends.Adaptor
  def sanitize_config_for_display(config) do
    Adaptor.mask_config_values(config, except: [:project_id, :dataset_id])
  end

  @doc """
  Returns the email of a managed service account

    iex> managed_service_account_name("my-project", 0)
    "logflare-managed-0@my-project.iam.gserviceaccount.com"
  """
  @spec managed_service_account_name(String.t(), non_neg_integer()) :: String.t()
  def managed_service_account_name(project_id, service_account_index \\ 0) do
    "#{managed_service_account_id(service_account_index)}@#{project_id}.iam.gserviceaccount.com"
  end

  @doc """
  Returns the id of a managed service account

    iex> managed_service_account_id("my-project", 0)
    "logflare-managed-0"
  """
  @spec managed_service_account_id(non_neg_integer()) :: String.t()
  def managed_service_account_id(service_account_index \\ 0) do
    "#{@service_account_prefix}-#{service_account_index}"
  end

  @doc """
  Returns a list of all managed service account ids
  """
  def managed_service_account_ids do
    for i <- 0..(managed_service_account_pool_size() - 1),
        do: managed_service_account_id(i)
  end

  @doc """
  Lists all managed service accounts.

    iex> list_managed_service_accounts()
    [%GoogleApi.IAM.V1.Model.ServiceAccount{...}, ...]

    https://hexdocs.pm/google_api_iam/0.45.0/GoogleApi.IAM.V1.Model.ServiceAccount.html
  """
  @spec list_managed_service_accounts(String.t()) :: [GoogleApi.IAM.V1.Model.ServiceAccount.t()]
  def list_managed_service_accounts(project_id \\ nil) do
    project_id = project_id || GCPConfig.default_project_id()

    get_next_page(project_id, nil)
    |> Enum.filter(&(&1.name =~ @service_account_prefix))
  end

  @doc """
  Creates managed service accounts for the project. Multiple service accounts are created, each with partitioning.

    iex> create_managed_service_accounts()
    :ok
  """
  @spec create_managed_service_accounts(String.t()) ::
          {:ok, [GoogleApi.IAM.V1.Model.ServiceAccount.t()]}
  def create_managed_service_accounts(project_id \\ nil) do
    project_id = project_id || GCPConfig.default_project_id()

    # determine the ids of of service accounts to create, based on what service accounts already exist
    size =
      Application.get_env(:logflare, :bigquery_backend_adaptor)[
        :managed_service_account_pool_size
      ]

    accounts =
      if size > 0 do
        existing = list_managed_service_accounts(project_id) |> Enum.map(& &1.email)

        indexes =
          for i <- 0..(size - 1),
              managed_service_account_name(project_id, i) not in existing,
              do: i

        for i <- indexes, {:ok, sa} = create_managed_service_account(project_id, i) do
          sa
        end
      else
        []
      end

    {:ok, accounts}
  end

  @doc """
  Returns the size of the managed service account pool from configuration

    iex> managed_service_account_pool_size()
    5
  """
  @spec managed_service_account_pool_size :: integer()
  def managed_service_account_pool_size do
    Application.get_env(:logflare, :bigquery_backend_adaptor)[:managed_service_account_pool_size]
  end

  @doc """
  Returns true if managed service accounts are enabled
  """
  @spec managed_service_accounts_enabled? :: boolean()
  def managed_service_accounts_enabled? do
    managed_service_account_pool_size() > 0
  end

  @doc """
  Returns the number of partitions for each managed service account

    iex> managed_service_account_partition_count()
    #{@managed_service_account_partition_count}
  """
  @spec managed_service_account_partition_count :: integer()
  def managed_service_account_partition_count, do: @managed_service_account_partition_count

  @doc """
  Returns the number of partitions for the ingest service account, which accounts for number of schedulers.

    iex> ingest_service_account_partition_count()
    5
  """
  @spec ingest_service_account_partition_count :: integer()
  def ingest_service_account_partition_count do
    max(managed_service_account_partition_count(), System.schedulers_online())
  end

  # Goth provisioning

  @doc """
  Returns a child spec for the Goth PartitionSupervisor, which is partitioned for each service account.

    iex> partitioned_goth_child_spec()
    {PartitionSupervisor, ...}

  if no base service account is set, no child spec is returned.
  """
  @spec partitioned_goth_child_spec() :: Supervisor.child_spec() | nil
  def partitioned_goth_child_spec do
    if json = Application.get_env(:goth, :json) do
      {PartitionSupervisor,
       child_spec: goth_child_spec(json),
       name: Logflare.GothPartitionSup,
       partitions: ingest_service_account_partition_count(),
       with_arguments: fn [opts], partition ->
         [Keyword.put(opts, :name, {Logflare.Goth, partition})]
       end}
    end
  end

  @doc """
  Returns a Goth child spec for a given service account key. If `impersonate_service_account` is provided, the tokens generated will be impersonated by that service account.

    iex> goth_child_spec(json)
    {Goth, ...}
  """
  @spec goth_child_spec(String.t(), String.t() | nil) :: Supervisor.child_spec()
  def goth_child_spec(json, impersonate_service_account \\ nil) do
    credentials = Jason.decode!(json)

    source_opts =
      if impersonate_service_account,
        do: [impersonate_service_account: impersonate_service_account],
        else: []

    source = {:service_account, credentials, source_opts}

    {
      Goth,
      # https://hexdocs.pm/goth/Goth.html#fetch/2
      #  refresh 15 min before
      #  don't start server until fetch is made
      #  cap retries at 10s, warn when >5
      name: Logflare.Goth,
      source: source,
      refresh_before: 60 * 15,
      prefetch: :sync,
      http_client: &goth_finch_http_client/1,
      retry_delay: fn
        n when n < 3 ->
          1000

        n when n < 5 ->
          Logger.warning("Goth refresh retry count is #{n}")
          1000 * 3

        n when n < 10 ->
          Logger.warning("Goth refresh retry count is #{n}")
          1000 * 5

        n ->
          Logger.warning("Goth refresh retry count is #{n}")
          1000 * 10
      end
    }
  end

  @doc """
  Returns a list of partitioned Goth child specs with impersonation for the set service account.

    iex> impersonated_goth_child_specs()
    [{PartitionSupervisor, ...}, ...]
  """
  @spec impersonated_goth_child_specs :: [Supervisor.child_spec()]
  def impersonated_goth_child_specs do
    project_id = GCPConfig.default_project_id()
    pool_size = managed_service_account_pool_size()
    json = Application.get_env(:goth, :json)

    if json != nil and pool_size > 0 do
      for i <- 0..(pool_size - 1) do
        spec = goth_child_spec(json, managed_service_account_name(project_id, i))

        {PartitionSupervisor,
         child_spec: spec,
         partitions: @managed_service_account_partition_count,
         name: String.to_atom("Logflare.GothPartitionSup_#{i}"),
         with_arguments: fn [opts], partition ->
           [Keyword.put(opts, :name, {Logflare.GothQuery, i, partition})]
         end}
      end
    else
      []
    end
  end

  @doc """
  Updates the IAM policy for the project.

    iex> update_iam_policy()
    :ok
  """
  @spec update_iam_policy :: :ok
  def update_iam_policy(user \\ nil) do
    CloudResourceManager.set_iam_policy(async: false)

    if Map.get(user || %{}, :bigquery_project_id) ||
         Map.get(user || %{}, :bigquery_additional_projects) do
      # byob project or additional IAM projects, append managed SA to all policies
      append_managed_sa_to_all_iam_projects(user)
    end
  end

  defdelegate get_iam_policy(user), to: CloudResourceManager

  defdelegate append_managed_sa_to_iam_policy(user), to: CloudResourceManager

  defdelegate append_managed_sa_to_all_iam_projects(user), to: CloudResourceManager
  defdelegate append_managed_service_accounts(project_id, policy), to: CloudResourceManager
  defdelegate patch_dataset_access(user), to: Google.BigQuery
  defdelegate get_conn(conn_type), to: GenUtils

  defdelegate log_event_to_df_struct(log_event), to: EventUtils
  defdelegate normalize_df_struct_fields(dataframes), to: EventUtils

  # handles pagination for the IAM api
  defp get_next_page(project_id, page_token) do
    GenUtils.get_conn(:default)
    |> IAMProjects.iam_projects_service_accounts_list("projects/#{project_id}",
      pageSize: 100,
      pageToken: page_token
    )
    |> handle_api_response(project_id)
  end

  defp handle_api_response({:ok, response}, project_id) do
    case response do
      %{accounts: accounts, nextPageToken: nil} ->
        accounts

      %{accounts: accounts, nextPageToken: next_page_token} ->
        get_next_page(project_id, next_page_token) ++ accounts
    end
    |> List.flatten()
  end

  defp handle_api_response({:error, error}, _project_id) do
    Logger.error("Error listing managed service accounts: #{inspect(error)}")
    []
  end

  @spec create_managed_service_account(project_id :: String.t(), service_account_index :: integer) ::
          {:ok, GoogleApi.IAM.V1.Model.ServiceAccount.t()} | {:error, Tesla.Env.t() | String.t()}
  defp create_managed_service_account(project_id, service_account_index) do
    GenUtils.get_conn(:default)
    |> IAMProjects.iam_projects_service_accounts_create(
      "projects/#{project_id}",
      body: %CreateServiceAccountRequest{
        accountId: managed_service_account_id(service_account_index)
      }
    )
  end

  # tell goth to use our finch pool
  # https://github.com/peburrows/goth/blob/master/lib/goth/token.ex#L144
  defp goth_finch_http_client(options) do
    {method, options} = Keyword.pop!(options, :method)
    {url, options} = Keyword.pop!(options, :url)
    {headers, options} = Keyword.pop!(options, :headers)
    {body, options} = Keyword.pop!(options, :body)

    Finch.build(method, url, headers, body)
    |> Finch.request(Logflare.FinchGoth, options)
  end

  @spec build_bq_params(declared_params :: list(String.t()), input_params :: map()) :: list(map())
  defp build_bq_params(declared_params, input_params) do
    Enum.map(declared_params, fn input_name ->
      %{
        name: input_name,
        parameterValue: %{value: input_params[input_name]},
        parameterType: %{type: "STRING"}
      }
    end)
  end

  @spec build_base_query_opts(user :: User.t(), opts :: Keyword.t()) :: Keyword.t()
  defp build_base_query_opts(%User{} = user, opts) do
    query_type = Keyword.get(opts, :query_type)
    reservation = resolve_reservation(user, query_type, Keyword.get(opts, :reservation))

    [
      location: user.bigquery_dataset_location,
      use_query_cache: Keyword.get(opts, :use_query_cache, true),
      dryRun: Keyword.get(opts, :dry_run, false),
      query_type: query_type,
      reservation: reservation
    ] ++ query_timeout_opts(query_type, reservation)
  end

  @spec resolve_reservation(
          user :: User.t(),
          query_type :: atom() | nil,
          override :: String.t() | nil
        ) :: String.t() | nil
  defp resolve_reservation(%User{bigquery_reservation_search: reservation}, :search, nil),
    do: reservation

  defp resolve_reservation(%User{bigquery_reservation_alerts: reservation}, :alerts, nil),
    do: reservation

  defp resolve_reservation(%User{}, _query_type, nil), do: nil
  defp resolve_reservation(%User{}, _query_type, override), do: override

  @spec query_timeout_opts(query_type :: atom() | nil, reservation :: String.t() | nil) ::
          Keyword.t()
  defp query_timeout_opts(:search, _reservation) do
    [
      jobTimeoutMs: @search_query_timeout_ms,
      timeoutMs: @search_query_timeout_ms
    ]
  end

  defp query_timeout_opts(:endpoint, reservation) when is_non_empty_binary(reservation) do
    [
      jobTimeoutMs: @endpoint_query_timeout_ms,
      timeoutMs: @endpoint_query_timeout_ms
    ]
  end

  defp query_timeout_opts(_query_type, _reservation), do: []

  @spec execute_query_with_context(
          user_id :: integer(),
          query_string :: String.t(),
          declared_params :: [String.t()],
          input_params :: map(),
          nil | EndpointQuery.t(),
          opts :: Keyword.t()
        ) :: {:ok, QueryResult.t()} | {:error, any()}
  defp execute_query_with_context(user_id, query_string, declared_params, input_params, nil, opts) do
    user = Users.Cache.get(user_id)
    bq_params = build_bq_params(declared_params, input_params)
    query_opts = build_base_query_opts(user, opts) ++ [parameterMode: "NAMED"]

    execute_user_query(user, query_string, bq_params, query_opts)
  end

  @spec execute_query_with_context(
          user_id :: integer(),
          query_string :: String.t(),
          declared_params :: [String.t()],
          input_params :: map(),
          endpoint_query :: EndpointQuery.t(),
          opts :: Keyword.t()
        ) :: {:ok, QueryResult.t()} | {:error, any()}
  defp execute_query_with_context(
         user_id,
         query_string,
         declared_params,
         input_params,
         %EndpointQuery{} = endpoint_query,
         opts
       ) do
    user = Users.Cache.get(user_id)
    bq_params = build_bq_params(declared_params, input_params)

    query_opts =
      build_base_query_opts(user, opts) ++
        [
          parameterMode: "NAMED",
          maxResults: endpoint_query.max_limit,
          labels:
            Map.merge(
              %{"endpoint_id" => endpoint_query.id},
              endpoint_query.parsed_labels || %{}
            )
        ]

    execute_user_query(user, query_string, bq_params, query_opts)
  end

  @spec execute_user_query(
          user :: User.t(),
          query_string :: String.t(),
          bq_params :: [map()],
          query_opts :: Keyword.t()
        ) ::
          {:ok, QueryResult.t()}
          | {:error, any()}
  defp execute_user_query(%User{} = user, query_string, bq_params, query_opts)
       when is_non_empty_binary(query_string) and is_list(bq_params) and is_list(query_opts) do
    execute_user_query(
      user,
      user.bigquery_project_id || GCPConfig.default_project_id(),
      query_string,
      bq_params,
      query_opts
    )
  end

  @spec execute_user_query(
          user :: User.t(),
          project_id :: String.t(),
          query_string :: String.t(),
          bq_params :: [map()],
          query_opts :: Keyword.t()
        ) ::
          {:ok, QueryResult.t()}
          | {:error, QueryError.t()}
  defp execute_user_query(%User{} = user, project_id, query_string, bq_params, query_opts)
       when is_non_empty_binary(query_string) and is_list(bq_params) and is_list(query_opts) do
    case BqRepo.query_with_sql_and_params(
           user,
           project_id,
           query_string,
           bq_params,
           query_opts
         ) do
      {:ok, result} ->
        {:ok,
         QueryResult.new(result.rows, %{
           total_bytes_processed: result.total_bytes_processed,
           total_rows: result.total_rows,
           query_string: query_string,
           bq_params: bq_params
         })}

      {:error, error} ->
        query_type = Keyword.get(query_opts, :query_type)

        query_error =
          error
          |> to_query_error(user.id, query_type)
          |> QueryError.log(
            user_id: user.id,
            bigquery_project_id: project_id
          )

        {:error, query_error}
    end
  end

  @spec to_query_error(
          Tesla.Env.t() | GenUtils.transport_error(),
          pos_integer(),
          query_type :: atom() | nil
        ) :: QueryError.t()
  defp to_query_error(error, _user_id, _query_type) when error in [:timeout, :closed, :emfile] do
    %QueryError{
      kind: :connection_error,
      raw_error: error,
      backend: __MODULE__
    }
  end

  defp to_query_error(%{body: body}, user_id, query_type) when is_non_empty_binary(body) do
    with {:ok, %{"error" => raw_error}} <- Jason.decode(body),
         %{"message" => _message} = processed_error <-
           GenUtils.process_bq_errors(raw_error, user_id) do
      processed_error
      |> query_error_kind(query_type)
      |> query_error(processed_error)
    else
      _error -> query_error(:backend_error, body)
    end
  end

  defp to_query_error(%{body: body}, _user_id, _query_type) do
    query_error(:backend_error, body)
  end

  @spec query_error_kind(map(), query_type :: atom() | nil) :: QueryError.kind()
  defp query_error_kind(%{"reason" => "billingTierLimitExceeded"}, _query_type),
    do: :backend_error

  defp query_error_kind(%{"reason" => "invalidQuery"}, _query_type), do: :invalid_query

  defp query_error_kind(%{"errors" => errors} = processed_error, query_type)
       when is_list(errors) do
    cond do
      Enum.any?(errors, &match?(%{"reason" => "invalidQuery"}, &1)) -> :invalid_query
      timeout_error?(processed_error, query_type) -> :timeout
      true -> :backend_error
    end
  end

  defp query_error_kind(processed_error, query_type) do
    cond do
      invalid_query_error?(processed_error) -> :invalid_query
      timeout_error?(processed_error, query_type) -> :timeout
      true -> :backend_error
    end
  end

  @spec invalid_query_error?(map()) :: boolean()
  defp invalid_query_error?(%{"message" => message}) when is_non_empty_binary(message) do
    String.starts_with?(message, ["Unrecognized name:", "Field name"])
  end

  defp invalid_query_error?(_processed_error), do: false

  @spec timeout_error?(map(), query_type :: atom() | nil) :: boolean()
  defp timeout_error?(processed_error, :search), do: timeout_error?(processed_error)
  defp timeout_error?(_processed_error, _query_type), do: false

  @spec timeout_error?(map()) :: boolean()
  defp timeout_error?(%{"reason" => "timeout"}), do: true

  defp timeout_error?(%{"errors" => errors} = processed_error) when is_list(errors) do
    timeout_message?(processed_error["message"]) or Enum.any?(errors, &timeout_error?/1)
  end

  defp timeout_error?(%{"message" => message}), do: timeout_message?(message)
  defp timeout_error?(_processed_error), do: false

  @spec timeout_message?(term()) :: boolean()
  defp timeout_message?(message) when is_non_empty_binary(message),
    do: Regex.match?(@timeout_error_regex, message)

  defp timeout_message?(_message), do: false

  @spec query_error(QueryError.kind(), term()) :: QueryError.t()
  defp query_error(kind, raw_error) do
    %QueryError{
      kind: kind,
      raw_error: raw_error,
      backend: __MODULE__
    }
  end

  @spec pg_sql_to_bq_sql(sql :: String.t()) :: String.t()
  defp pg_sql_to_bq_sql(sql) when is_non_empty_binary(sql) do
    sql
    |> SqlUtils.pg_params_to_question_marks()
    |> String.replace(~r/\."([\w\.]+)"/, ".\\1")
    |> String.replace(~r/FROM\s+"(.+?)"/, "FROM \\1")
    |> String.replace(~r/AS\s+"(\w+)"/, "AS \\1")
  end

  @spec escape_bq_identifier(String.t()) :: String.t()
  def escape_bq_identifier(identifier), do: String.replace(identifier, "`", "\\`")

  @spec pg_param_to_bq_param(param :: any()) :: map()
  defp pg_param_to_bq_param(param) do
    param = SqlUtils.normalize_datetime_param(param)

    %Param{
      parameterType: %Type{type: SchemaTypes.to_schema_type(param)},
      parameterValue: %Value{value: param}
    }
  end
end
