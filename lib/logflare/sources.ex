defmodule Logflare.Sources do
  @moduledoc """
  Sources-related context
  """

  import Ecto.Query
  import Logflare.Utils.Guards, only: [is_pos_integer: 1]

  alias Logflare.Backends
  alias Logflare.Backends.IngestEventQueue
  alias Logflare.Billing
  alias Logflare.Billing.Plan
  alias Logflare.Cluster
  alias Logflare.ContextCache
  alias Logflare.Google.BigQuery
  alias Logflare.Google.BigQuery.GenUtils
  alias Logflare.Google.BigQuery.SchemaUtils
  alias Logflare.Logs.RejectedLogEvents
  alias Logflare.PubSubRates
  alias Logflare.Repo
  alias Logflare.SourceSchemas
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.Sources.Source.BigQuery.SchemaBuilder
  alias Logflare.TeamUsers.TeamUser
  alias Logflare.User
  alias Logflare.Users
  alias Logflare.Utils.NumberFormat
  alias Logflare.LogEvent

  require Logger

  @default_bucket_width 60
  @directive_prefix "__LF_"
  @only_default_backends_directive "__LF_ONLY_DEFAULT_BACKENDS"

  @spec count_sources_by_user(User.t() | pos_integer()) :: non_neg_integer()
  def count_sources_by_user(%User{id: user_id}), do: count_sources_by_user(user_id)

  def count_sources_by_user(user_id) do
    from(s in Source, where: s.user_id == ^user_id)
    |> Repo.aggregate(:count)
  end

  @spec list_sources_by_user(User.t() | pos_integer()) :: [Source.t()]
  def list_sources_by_user(%User{id: user_id}), do: list_sources_by_user(user_id)

  def list_sources_by_user(user_id) when is_integer(user_id) do
    from(s in Source, where: s.user_id == ^user_id)
    |> Repo.all()
    |> Enum.map(&put_retention_days/1)
  end

  @spec list_source_catalog_by_user(pos_integer()) :: [Source.t()]
  def list_source_catalog_by_user(user_id) when is_integer(user_id) do
    from(s in Source,
      where: s.user_id == ^user_id,
      select: struct(s, [:id, :user_id, :name, :token])
    )
    |> Repo.all()
  end

  @spec list_ingest_sources_by_user(pos_integer(), :all | [pos_integer()]) :: [map()]
  def list_ingest_sources_by_user(user_id, :all) do
    ingest_sources_query(user_id)
    |> Repo.all()
  end

  def list_ingest_sources_by_user(user_id, source_ids) when is_list(source_ids) do
    ingest_sources_query(user_id)
    |> where([s], s.id in ^source_ids)
    |> Repo.all()
  end

  defp ingest_sources_query(user_id) do
    from(s in Source,
      where: s.user_id == ^user_id and s.system_source == false,
      order_by: [asc: s.name, asc: s.token],
      select: %{token: s.token, name: s.name}
    )
  end

  @spec list_system_sources_by_user(User.t() | pos_integer()) :: [Source.t()]
  def list_system_sources_by_user(%User{id: user_id}), do: list_system_sources_by_user(user_id)

  def list_system_sources_by_user(user_id) do
    from(
      s in Source,
      where: s.user_id == ^user_id and s.system_source == true
    )
    |> Repo.all()
    |> Enum.map(&put_retention_days/1)
  end

  @doc """
  Lists sources based on provided filters.
  """
  @spec list_sources(Keyword.t()) :: [Source.t()]
  def list_sources(filters) when is_list(filters) do
    hydrate_retention_days? = Keyword.get(filters, :hydrate_retention_days?, false)

    sources =
      filters
      |> Enum.reduce(from(s in Source), fn
        {:backend_id, backend_id}, q when is_integer(backend_id) ->
          from(s in q,
            join: sb in "sources_backends",
            on: sb.source_id == s.id,
            where: sb.backend_id == ^backend_id
          )

        {:user_id, user_id}, q when is_integer(user_id) ->
          where(q, [s], s.user_id == ^user_id)

        {:user_id, user_ids}, q when is_list(user_ids) ->
          where(q, [s], s.user_id in ^user_ids)

        {:default_ingest_backend_enabled?, enabled}, q when is_boolean(enabled) ->
          where(q, [s], s.default_ingest_backend_enabled? == ^enabled)

        {:system_source, value}, q when is_boolean(value) ->
          where(q, [s], s.system_source == ^value)

        _, q ->
          q
      end)
      |> Repo.all()

    if hydrate_retention_days? do
      Enum.map(sources, &put_retention_days/1)
    else
      sources
    end
  end

  @doc """
  Fetches the lowest-ID source attached to the backend, falling back to the lowest-ID
  source routed through a drain rule. Returns `{:error, :source_missing}` if neither exists.
  """
  @spec fetch_first_source_for_backend(Backends.Backend.t()) ::
          {:ok, Source.t()} | {:error, :source_missing}
  def fetch_first_source_for_backend(backend) do
    source =
      first_associated_source(backend, :sources) ||
        first_associated_source(backend, [:rules, :source])

    if source do
      {:ok, source}
    else
      {:error, :source_missing}
    end
  end

  defp first_associated_source(backend, association) do
    Repo.one(
      from s in Ecto.assoc(backend, association),
        where: s.user_id == ^backend.user_id,
        order_by: s.id,
        limit: 1
    )
  end

  @type in_transaction() :: (Source.t() -> {:ok, term()} | {:error, term()})

  @spec create_source(map(), User.t()) :: {:ok, Source.t()} | {:error, Ecto.Changeset.t()}
  def create_source(source_params, user),
    do: create_source_with(source_params, user, &{:ok, &1})

  @doc """
  Like `create_source/2`, but also runs `in_transaction` on the new source in the insert's
  transaction. An error from it rolls back the insert. The BigQuery schema is created and the
  source started only after commit.
  """
  @spec create_source_with(map(), User.t(), in_transaction()) ::
          {:ok, Source.t()} | {:error, term()}
  def create_source_with(source_params, user, in_transaction) do
    source_params =
      source_params
      |> Map.new(fn {k, v} -> {to_string(k), v} end)
      |> Map.put_new("default_ingest_backend_enabled?", true)

    changeset =
      user
      |> Ecto.build_assoc(:sources)
      |> Source.update_by_user_changeset(source_params)

    with {:ok, source} <- write_with(&Repo.insert/1, changeset, in_transaction) do
      if Backends.bigquery_default_backend?() do
        create_big_query_schema_and_start_source(source)
      end

      updated =
        source
        |> put_retention_days()

      {:ok, updated}
    end
  end

  @doc """
  To be replaced by BigQuery v2 adaptor
  """
  def create_big_query_schema_and_start_source(source) do
    init_schema = SchemaBuilder.initial_table_schema()

    {:ok, _source_schema} =
      SourceSchemas.create_source_schema(source, %{
        bigquery_schema: init_schema,
        schema_flat_map: SchemaUtils.bq_schema_to_flat_typemap(init_schema)
      })

    Source.Supervisor.start_source(source.token)

    {:ok, source}
  end

  @doc """
  Creates the user's missing system sources of `Source.system_source_types/0`.

  Returns the user's system sources of those types. Other system sources, including those of
  types this release doesn't know, are left as they are.
  """
  @spec create_user_system_sources(pos_integer()) :: [Source.t()]
  def create_user_system_sources(user_id) do
    insert_missing_system_sources(user_id)

    user_id
    |> list_monitoring_sources_by_user()
    |> warn_missing_system_sources(user_id)
  end

  @doc """
  Lists the user's system sources created by system monitoring,
  i.e. of `Source.system_source_types/0` types.
  """
  @spec list_monitoring_sources_by_user(pos_integer()) :: [Source.t()]
  def list_monitoring_sources_by_user(user_id) do
    types = Source.system_source_types()

    user_id
    |> list_system_sources_by_user()
    |> Enum.filter(&(&1.system_source_type in types))
  end

  @doc """
  Creates and starts the missing system sources of `Source.system_source_types/0` for every user
  with system monitoring on.

  Returns the created sources.
  """
  @spec create_missing_system_sources() :: [Source.t()]
  def create_missing_system_sources do
    types = Source.system_source_types()

    user_ids =
      from(u in User,
        left_join: s in Source,
        on: s.user_id == u.id and s.system_source_type in ^types,
        where: u.system_monitoring,
        group_by: u.id,
        having: count(s.id) < ^length(types),
        select: u.id
      )
      |> Repo.all()

    for user_id <- user_ids, source <- insert_missing_system_sources(user_id) do
      Source.Supervisor.reset_source(source.token)
      source
    end
  end

  @spec insert_missing_system_sources(pos_integer()) :: [Source.t()]
  defp insert_missing_system_sources(user_id) do
    existing_types = Enum.map(list_system_sources_by_user(user_id), & &1.system_source_type)

    Source.system_source_types()
    |> Kernel.--(existing_types)
    |> Enum.map(&insert_system_source(user_id, &1))
    |> Enum.flat_map(fn
      {:ok, %Source{id: id} = source} when is_integer(id) -> [source]
      _conflict_or_error -> []
    end)
  end

  defp insert_system_source(user_id, type) do
    %Source{user_id: user_id}
    |> Source.changeset(%{
      name: "system.#{type}",
      system_source: true,
      system_source_type: type,
      favorite: true,
      default_ingest_backend_enabled?: false
    })
    |> Repo.insert(on_conflict: :nothing, conflict_target: [:user_id, :system_source_type])
  end

  @doc """
  Creates the `system.alerts` source of the user, if it doesn't exist yet. Returns
  `{:ok, %Source{id: nil}}` when it already exists.
  """
  @spec create_alerts_source(pos_integer()) :: {:ok, Source.t()} | {:error, Ecto.Changeset.t()}
  def create_alerts_source(user_id), do: insert_system_source(user_id, :alerts)

  defp warn_missing_system_sources(sources, user_id) do
    created_sources_types = Enum.map(sources, & &1.system_source_type)

    Source.system_source_types()
    |> Enum.each(fn type ->
      if type not in created_sources_types do
        Logger.warning("System source `#{type}` for user #{user_id} was not created")
      end
    end)

    sources
  end

  @doc """
  Retrieves a source by its uuid token
  """
  @spec get_source_by_token(atom | String.t()) :: Source.t() | nil
  def get_source_by_token(source_token) when is_atom(source_token) or is_binary(source_token) do
    get_by(token: source_token)
  end

  @doc """
  Retrieves a source by keyword, with `{:error, :not_found}` if not found.
  """
  @spec fetch_source_by(keyword()) :: {:ok, Source.t()} | {:error, :not_found}
  def fetch_source_by(kw) do
    source = get_by(kw)

    if source do
      {:ok, source}
    else
      {:error, :not_found}
    end
  end

  @doc """
  deprecated, use get_source_by_token/1 instead
  """
  @spec get(atom | integer) :: Source.t() | nil
  def get(source_token) when is_atom(source_token) do
    get_source_by_token(source_token)
  end

  def get(source_id) when is_integer(source_id) or is_binary(source_id) do
    Repo.get(Source, source_id)
    |> put_retention_days()
  end

  def update_source(source) do
    Repo.update(source)
  end

  def update_source(source, attrs) do
    source
    |> Source.changeset(attrs)
    |> Repo.update()
    |> post_update(source)
  end

  defp post_update({:ok, updated}, source) do
    # only update the default backend
    source = put_retention_days(source)
    updated = put_retention_days(updated)

    if source.retention_days != updated.retention_days and
         Backends.bigquery_default_backend?() do
      user = Users.Cache.get(updated.user_id)

      BigQuery.patch_table_ttl(
        updated.token,
        updated.retention_days * 86_400_000,
        user.bigquery_dataset_id,
        user.bigquery_project_id
      )
    end

    if source.bigquery_clustering_fields != updated.bigquery_clustering_fields and
         Backends.bigquery_default_backend?() do
      user = Users.Cache.get(updated.user_id)

      fields = String.split(updated.bigquery_clustering_fields || "", ",") ++ ["timestamp"]

      BigQuery.patch_table_clustering(
        updated.token,
        fields,
        user.bigquery_dataset_id,
        user.bigquery_project_id
      )
    end

    {:ok, updated}
  end

  defp post_update(res, _prev), do: res

  def update_source_by_user(source, attrs),
    do: update_source_by_user_with(source, attrs, &{:ok, &1})

  @doc """
  Like `update_source_by_user/2`, but also runs `in_transaction` on the updated source in the
  update's transaction. An error from it rolls back the update. BigQuery table patches run only
  after commit.
  """
  @spec update_source_by_user_with(Source.t(), map(), in_transaction()) ::
          {:ok, Source.t()} | {:error, term()}
  def update_source_by_user_with(source, attrs, in_transaction) do
    source
    |> Source.update_by_user_changeset(attrs)
    |> then(&write_with(fn changeset -> Repo.update(changeset) end, &1, in_transaction))
    |> post_update(source)
  end

  @spec write_with(
          (Ecto.Changeset.t() -> {:ok, Source.t()} | {:error, Ecto.Changeset.t()}),
          Ecto.Changeset.t(),
          in_transaction()
        ) :: {:ok, Source.t()} | {:error, term()}
  defp write_with(write, changeset, in_transaction) do
    Repo.transaction(fn ->
      with {:ok, source} <- write.(changeset),
           {:ok, _result} <- in_transaction.(source) do
        source
      else
        {:error, reason} -> Repo.rollback(reason)
      end
    end)
  end

  @doc """
  Counts the user's non-system sources and how many of them participate in default ingest.
  Leaves out sources that an IaC tool manages (`managed_by` is set), because
  `set_default_ingest_opt_in/2` skips them.
  """
  @spec count_default_ingest_opt_in(pos_integer()) :: %{
          eligible: non_neg_integer(),
          opted_in: non_neg_integer()
        }
  def count_default_ingest_opt_in(user_id) when is_pos_integer(user_id) do
    user_id
    |> default_ingest_eligible_query()
    |> select([s], %{
      eligible: count(s.id),
      opted_in: filter(count(s.id), s.default_ingest_backend_enabled? == true)
    })
    |> Repo.one()
  end

  @doc """
  Flips default-ingest participation for every non-system source owned by the user.
  Skips sources that an IaC tool manages (`managed_by` is set), because only the UI
  calls this function. Returns the number of sources updated.
  """
  @spec set_default_ingest_opt_in(pos_integer(), boolean()) :: {:ok, non_neg_integer()}
  def set_default_ingest_opt_in(user_id, opt_in?)
      when is_pos_integer(user_id) and is_boolean(opt_in?) do
    {count, ids} =
      user_id
      |> default_ingest_eligible_query()
      |> where(
        [s],
        is_nil(s.default_ingest_backend_enabled?) or
          s.default_ingest_backend_enabled? != ^opt_in?
      )
      |> select([s], s.id)
      |> Repo.update_all(set: [default_ingest_backend_enabled?: opt_in?])

    ContextCache.bust_keys(Enum.map(ids, &{__MODULE__, &1}))

    {:ok, count}
  end

  @spec default_ingest_eligible_query(pos_integer()) :: Ecto.Query.t()
  defp default_ingest_eligible_query(user_id) do
    from(s in Source,
      where: s.user_id == ^user_id and (s.system_source == false or is_nil(s.system_source)),
      where: is_nil(s.managed_by)
    )
  end

  def update_source_by_user(_source, _plan, %{"notifications_every" => ""}) do
    {:error, :select_frequency}
  end

  def update_source_by_user(source, plan, %{"notifications_every" => freq} = attrs) do
    freq = String.to_integer(freq)
    limit = plan.limit_alert_freq

    case freq < limit do
      true ->
        {:error, :upgrade}

      false ->
        update =
          source
          |> Source.update_by_user_changeset(attrs)
          |> Repo.update()

        case update do
          {:ok, source} = response ->
            Source.Supervisor.reset_source(source.token)

            response

          response ->
            response
        end
    end
  end

  @spec get_by(Keyword.t()) :: Source.t() | nil | {:error, :database_unavailable}
  def get_by(kw) do
    Repo.get_by(Source, kw)
    |> hydrate_retention_days()
  end

  @spec get_by_and_preload(Keyword.t()) :: Source.t() | nil | {:error, :database_unavailable}
  def get_by_and_preload(kw) do
    Source
    |> Repo.get_by(kw)
    |> then(fn
      nil -> nil
      s -> preload_defaults(s)
    end)
    |> hydrate_retention_days()
  end

  @spec get_by_and_preload(Keyword.t(), Keyword.t()) ::
          Source.t() | nil | {:error, :database_unavailable}
  def get_by_and_preload(kw, preloads) do
    Source
    |> Repo.get_by(kw)
    |> then(fn
      nil -> nil
      s -> Repo.preload(s, preloads)
    end)
    |> hydrate_retention_days()
  end

  @spec get_by_user_access(User.t() | TeamUser.t(), integer() | String.t()) :: Source.t() | nil
  def get_by_user_access(user, id) do
    Source
    |> Logflare.Teams.filter_by_user_access(user)
    |> where([query], query.id == ^id)
    |> Logflare.Repo.one()
  end

  @spec get_by_name_and_user_access(User.t() | TeamUser.t(), String.t()) :: Source.t() | nil
  def get_by_name_and_user_access(user, name) when is_binary(name) do
    Source
    |> Logflare.Teams.filter_by_user_access(user)
    |> where([query], query.name == ^name)
    |> Logflare.Repo.one()
  end

  def get_rate_limiter_metrics(source, bucket: :default) do
    cluster_size = Cluster.Utils.cluster_size()
    node_metrics = get_node_rate_limiter_metrics(source, bucket: :default)

    if source.api_quota * @default_bucket_width < node_metrics.sum * cluster_size do
      node_rate_limiter_failsafe(node_metrics, cluster_size)
    else
      PubSubRates.Cache.get_cluster_rates(source.token).limiter_metrics
    end
  end

  @spec delete_source(Source.t()) :: {:ok, Source.t()} | {:error, Ecto.Changeset.t()}
  def delete_source(%Source{} = source), do: Repo.delete(source)

  def node_rate_limiter_failsafe(node_metrics, cluster_size) do
    %{
      node_metrics
      | average: node_metrics.average * cluster_size,
        sum: node_metrics.sum * cluster_size
    }
  end

  def get_node_rate_limiter_metrics(source, bucket: :default) do
    source.token
    |> Source.RateCounterServer.get_data_from_ets()
    |> Map.get(:buckets)
    |> Map.get(@default_bucket_width)
    |> Map.drop([:queue])
  end

  def get_bq_schema(%Source{} = source) do
    case SourceSchemas.Cache.get_source_schema_by(source_id: source.id) do
      nil ->
        {:ok, SchemaBuilder.initial_table_schema()}

      %_{bigquery_schema: schema} ->
        schema = SchemaUtils.deep_sort_by_fields_name(schema)
        {:ok, schema}
    end
  end

  @spec preload_defaults(Source.t()) :: Source.t()
  def preload_defaults(source) do
    source
    |> Repo.preload([:backends, [user: :team]])
    |> refresh_source_metrics()
    |> put_bq_table_id()
  end

  def preload_rules(source) do
    source
    |> Repo.preload([:rules])
  end

  def preload_source_schema(source) do
    Repo.preload(source, :source_schema)
  end

  def preload_backends(source) do
    Repo.preload(source, :backends)
  end

  def get_source_metrics_for_ingest(%Source{token: token}),
    do: get_source_metrics_for_ingest(token)

  def get_source_metrics_for_ingest(source_token) when is_atom(source_token) do
    rates = PubSubRates.Cache.get_cluster_rates(source_token)

    metrics = %Source.Metrics{
      avg: rates.average_rate
    }

    metrics
  end

  def refresh_source_metrics_for_ingest(nil), do: nil

  def refresh_source_metrics_for_ingest({:error, :database_unavailable}), do: nil

  def refresh_source_metrics_for_ingest(%Source{token: token} = source) do
    rates = PubSubRates.Cache.get_cluster_rates(token)

    metrics = %Source.Metrics{
      avg: rates.average_rate
    }

    %{source | metrics: metrics}
  end

  def refresh_source_metrics(nil), do: nil

  def refresh_source_metrics(%Source{token: token} = source) do
    rates = PubSubRates.Cache.get_cluster_rates(token)
    buffer = PubSubRates.Cache.get_cluster_buffers(source.id)
    inserts = PubSubRates.Cache.get_cluster_inserts(token)
    inserts_string = NumberFormat.delimit(inserts)

    rejected_count = RejectedLogEvents.count(source)
    latest = Backends.fetch_latest_timestamp(source)
    fields = 0

    metrics = %Source.Metrics{
      rate: rates.last_rate,
      latest: latest,
      avg: rates.average_rate,
      max: rates.max_rate,
      buffer: buffer,
      inserts_string: inserts_string,
      inserts: inserts,
      rejected: rejected_count,
      fields: fields
    }

    %{source | metrics: metrics, has_rejected_events: rejected_count > 0}
  end

  def put_schema_field_count(%Source{} = source) do
    new_metrics = %{source.metrics | fields: Source.Data.get_schema_field_count(source)}

    %{source | metrics: new_metrics}
  end

  def valid_source_token_param?(string) do
    match?({:ok, _}, Ecto.UUID.dump(string))
  end

  def delete_slack_hook_url(source) do
    source
    |> Source.changeset(%{slack_hook_url: nil})
    |> Repo.update()
  end

  @spec put_bq_table_id(Source.t()) :: Source.t()
  def put_bq_table_id(%Source{} = source) do
    %{source | bq_table_id: Source.generate_bq_table_id(source)}
  end

  def put_bq_dataset_id(%Source{} = source) do
    %{bigquery_dataset_id: dataset_id} = GenUtils.get_bq_user_info(source.token)
    %{source | bq_dataset_id: dataset_id}
  end

  def count_for_billing(sources) do
    count = Enum.count(sources)

    if count == 0, do: 1, else: count
  end

  @spec get_source_for_lv_param(binary | integer) :: Logflare.Sources.Source.t()
  def get_source_for_lv_param(source_id) when is_binary(source_id) or is_integer(source_id) do
    get_by_and_preload(id: source_id)
    |> put_bq_table_id()
    |> put_bq_dataset_id()
  end

  @spec get_table_partition_type(Source.t()) :: :timestamp | :pseudo
  def get_table_partition_type(%Source{} = source) do
    case source.bq_table_partition_type do
      nil -> :pseudo
      x -> x
    end
  end

  @spec preload_for_dashboard(list(Source.t())) :: list(Source.t())
  def preload_for_dashboard(sources) do
    sources
    |> Repo.preload([:backends, :source_schema, [user: :team]])
    |> Enum.map(&refresh_source_metrics/1)
    |> Enum.map(&put_bq_table_id/1)
    |> Enum.map(&put_schema_field_count/1)
    |> Enum.sort_by(&{!&1.favorite, &1.name})
  end

  @doc "Checks if all ETS tables used for source ingestion are started"
  @spec ingest_ets_tables_started?() :: boolean()
  def ingest_ets_tables_started? do
    :ets.whereis(:rate_counters) != :undefined and :ets.whereis(:table_counters) != :undefined
  end

  @spec put_retention_days(Source.t() | nil) :: Source.t() | nil
  def put_retention_days(%Source{} = source) do
    user = Users.Cache.get(source.user_id)
    plan = Billing.Cache.get_plan_by_user(user)
    put_retention_days(source, plan)
  end

  def put_retention_days(source), do: source

  @doc """
  Same as `put_retention_days/1`, but returns `{:error, :database_unavailable}` when the user or
  plan lookup cannot reach the database, so a cached getter skips caching the source instead of
  caching it without its retention days.
  """
  @spec hydrate_retention_days(Source.t() | nil) ::
          Source.t() | nil | {:error, :database_unavailable}
  def hydrate_retention_days(%Source{} = source) do
    with %User{} = user <- Users.Cache.get(source.user_id),
         %Plan{} = plan <- Billing.Cache.get_plan_by_user(user) do
      put_retention_days(source, plan)
    else
      {:error, :database_unavailable} = error -> error
    end
  end

  def hydrate_retention_days(nil), do: nil

  @doc "Same as `put_retention_days/1`, but takes an already-fetched plan to avoid re-fetching it per source."
  @spec put_retention_days(Source.t() | nil, Plan.t()) :: Source.t() | nil
  def put_retention_days(%Source{} = source, %Plan{} = plan) do
    %{source | retention_days: source_ttl_to_days(source, plan)}
  end

  def put_retention_days(source, _plan), do: source

  @doc """
  Formats a source TTL to the specified unit
  """
  @spec source_ttl_to_days(Source.t(), Plan.t()) :: integer()
  def source_ttl_to_days(%Source{bigquery_table_ttl: ttl}, _plan)
      when ttl >= 0 and ttl != nil do
    round(ttl)
  end

  # fallback to plan value or default init value
  # use min to avoid misrepresenting what user should see, in cases where actual is more than plan.
  def source_ttl_to_days(_source, %Plan{limit_source_ttl: ttl}) do
    min(
      round(GenUtils.default_table_ttl_days()),
      round(ttl / :timer.hours(24))
    )
  end

  @doc """
  Shuts down idle source supervisors across the cluster.

  A source is idle when it has no recent ingest activity and no pending events in
  its per-source queues. Shared queues continue draining after the source stops.
  """
  @spec shutdown_idle_sources() :: :ok
  def shutdown_idle_sources do
    Sources.Cache
    |> Cachex.stream!()
    |> Stream.filter(fn
      # Filter for get_by calls that return a Source struct with an id
      {:entry, {:get_by, _args}, {:cached, %Source{id: id} = source}, _ts, _ttl}
      when is_integer(id) ->
        Backends.source_sup_started?(id) and source_idle?(source)

      _val ->
        false
    end)
    |> Stream.map(fn {:entry, {:get_by, _}, {:cached, %Source{id: id}}, _ts, _ttl} -> id end)
    |> Stream.uniq()
    |> Enum.to_list()
    |> then(fn
      [] ->
        []

      source_ids ->
        Logger.debug("Shutting down #{Enum.count(source_ids)} idle sources")

        source_ids
    end)
    |> Task.async_stream(
      fn source_id ->
        source = Sources.Cache.get_by_id(source_id)
        Source.Supervisor.stop_source_local(source)
      end,
      max_concurrency: 3,
      timeout: 30_000,
      on_timeout: :kill_task
    )
    |> Stream.run()

    :ok
  end

  @doc """
  Parses source labels from an event, for monitoring.


  """
  @spec get_labels_from_event(Source.t(), LogEvent.t()) :: map()
  def get_labels_from_event(source, log_event) do
    source
    |> get_labels_mapping()
    |> extract_labels(log_event)
  end

  @doc """
  Extracts label values from a log event using a precomputed label mapping
  (see `get_labels_mapping/1`). Useful when the mapping is resolved once and
  reused across many events, avoiding re-parsing the source's label config.
  """
  @spec extract_labels(map(), LogEvent.t()) :: map()
  def extract_labels(mapping, log_event) do
    for {label, path} <- mapping, into: %{} do
      {label, label_value(log_event.body, path)}
    end
  end

  @spec label_value(term(), [String.t()]) :: term()
  defp label_value(value, []), do: value
  defp label_value(%{} = map, [key | rest]), do: map |> Map.get(key) |> label_value(rest)
  defp label_value(_value, _path), do: nil

  @doc """
  Returns the source's label mapping, without `__LF_` directive labels.
  """
  @spec get_labels_mapping(Source.t() | map()) :: %{String.t() => [String.t()]}
  def get_labels_mapping(source) do
    for {label, path} <- parse_labels(source),
        not String.starts_with?(label, @directive_prefix),
        into: %{},
        do: {label, path}
  end

  @spec only_default_backends_directive() :: String.t()
  def only_default_backends_directive, do: @only_default_backends_directive

  @doc """
  Returns the field path of a `__LF_` directive label, or `nil` when unset.
  """
  @spec get_directive_path(Source.t() | map(), String.t()) :: [String.t()] | nil
  def get_directive_path(source, @directive_prefix <> _ = directive) do
    Enum.find_value(parse_labels(source), fn
      {^directive, path} -> path
      _ -> nil
    end)
  end

  @doc """
  Returns true when the directive's field on the event is the boolean `true`.
  """
  @spec directive_set?([String.t()] | nil, LogEvent.t()) :: boolean()
  def directive_set?(nil, _log_event), do: false
  def directive_set?(path, %LogEvent{body: body}), do: label_value(body, path) == true

  @spec parse_labels(Source.t() | map()) :: [{String.t(), [String.t()]}]
  defp parse_labels(%{labels: labels}) when labels in [nil, ""], do: []

  defp parse_labels(%{labels: labels}) do
    labels
    |> String.split(",")
    |> Enum.map(fn label ->
      label
      |> String.split("=", parts: 2)
      |> then(fn
        [label, "m." <> path] -> {label, ["metadata" | String.split(path, ".")]}
        [label, path] -> {label, String.split(path, ".")}
        [label] -> {label, [label]}
      end)
    end)
  end

  defp source_idle?(source) do
    metrics = get_source_metrics_for_ingest(source)

    metrics.avg == 0 and not pending_per_source_events?(source) and
      not has_recent_logs_within?(source, 5)
  end

  @spec pending_per_source_events?(Source.t()) :: boolean()
  defp pending_per_source_events?(%Source{} = source) do
    ingest_backends = Backends.list_dispatch_backends(source)

    rules_backends =
      Backends.Cache.list_backends(rules_source_id: source.id)
      |> Enum.map(&%{&1 | register_for_ingest: false})

    backend_queue_keys =
      (ingest_backends ++ rules_backends)
      |> Enum.map(&Backends.ingest_queue_key(source, &1))

    queue_keys = [Backends.system_default_ingest_queue_key(source) | backend_queue_keys]

    queue_keys
    |> Enum.reject(&IngestEventQueue.consolidated_key?/1)
    |> Enum.uniq()
    |> Enum.any?(&(IngestEventQueue.total_pending(&1) > 0))
  end

  @spec has_recent_logs_within?(Source.t(), non_neg_integer()) :: boolean()
  defp has_recent_logs_within?(%Source{} = source, minutes) when is_integer(minutes) do
    cutoff_time = DateTime.utc_now() |> DateTime.add(-minutes * 60, :second)

    case Backends.list_recent_logs_local(source, 1) do
      [] ->
        false

      [%LogEvent{ingested_at: ingested_at} | _] ->
        DateTime.compare(ingested_at, cutoff_time) == :gt
    end
  end

  @doc """
  Updates the source.log_events_updated_at timestamp to the given timestamp.
  If no timestamp is provided, the current UTC time is used.
  """
  @spec recent_events_touch(NaiveDateTime.t()) :: {:ok, non_neg_integer()} | {:error, any()}
  def recent_events_touch(timestamp \\ NaiveDateTime.utc_now()) do
    threshold = timestamp |> NaiveDateTime.add(-1, :hour)
    base_query = from(s in Source, where: s.log_events_updated_at <= ^threshold)

    filter = {:==, {:is_map, {:element, 2, :value}}, true}

    query =
      Cachex.Query.build(where: filter, output: :value)

    Sources.Cache
    |> Cachex.stream!(query)
    |> Stream.flat_map(fn
      {:cached, %Source{id: id, log_events_updated_at: %NaiveDateTime{} = last_update}} ->
        if NaiveDateTime.compare(last_update, threshold) == :lt do
          [id]
        else
          []
        end

      _val ->
        []
    end)
    |> Stream.uniq()
    |> Stream.take(500)
    |> Enum.chunk_every(100)
    |> Enum.map(fn ids ->
      new_query = where(base_query, [s], s.id in ^ids)
      {count, _} = Repo.update_all(new_query, set: [log_events_updated_at: timestamp])
      # give the db a break and let the transactions propagate via cainophile
      :timer.sleep(500)
      count
    end)
    |> Enum.sum()
    |> then(fn count ->
      Logger.debug("recent events touch: updated #{count} active sources")
      {:ok, count}
    end)
  end
end
