defmodule Logflare.Backends do
  @moduledoc false

  import Ecto.Query
  import Logflare.Utils.Guards

  require Logger

  alias Ecto.Changeset
  alias Logflare.Alerting.AlertQuery
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Backend
  alias Logflare.Backends.BackendRegistry
  alias Logflare.Backends.ConsolidatedSup
  alias Logflare.Backends.DefaultIngestRefresher
  alias Logflare.Backends.IngestEventQueue
  alias Logflare.Backends.SourceRegistry
  alias Logflare.Backends.SourceSupStarts
  alias Logflare.Backends.SourcesSup
  alias Logflare.Backends.SourceSup
  alias Logflare.Backends.Spool.DurableBuffer.Supervisor, as: SpoolDurableBufferSup
  alias Logflare.Backends.Spool.Encoder, as: SpoolEncoder
  alias Logflare.Backends.Spool.Health, as: SpoolHealth
  alias Logflare.Backends.SystemBackend
  alias Logflare.ContextCache
  alias Logflare.Cluster
  alias Logflare.IngressGate
  alias Logflare.LogEvent
  alias Logflare.Logs.DispatchTransforms
  alias Logflare.Logs.RejectedLogEvents
  alias Logflare.ManagedBy
  alias Logflare.PubSubRates
  alias Logflare.QueryContext
  alias Logflare.Repo
  alias Logflare.Rules.Rule
  alias Logflare.SingleTenant
  alias Logflare.Sources
  alias Logflare.Sources.Counters
  alias Logflare.Sources.Source
  alias Logflare.Sources.Source.RateSampler
  alias Logflare.Sources.SourceRouter
  alias Logflare.SystemMetrics
  alias Logflare.Teams
  alias Logflare.TeamUsers
  alias Logflare.TeamUsers.TeamUser
  alias Logflare.User

  defdelegate child_spec(arg), to: __MODULE__.Supervisor

  @max_future_event_us 1 * 3_600 * 1_000_000
  @max_pending_buffer_len_per_queue IngestEventQueue.max_queue_size()
  @default_source_sup_start_timeout :timer.seconds(30)
  @max_pipeline_swap_delay_ms 5_000

  @type one_or_list_or_nil :: Backend.t() | [Backend.t()] | nil
  @type change :: %{
          pipelines: :start | :restart | :replace | :keep,
          config_changed?: boolean(),
          cache: [{term(), term()}]
        }
  @typep dispatch_result() :: {:ok, non_neg_integer(), [String.t()]} | {:error, term()}
  @type ingest_queue_key ::
          IngestEventQueue.queues_key() | IngestEventQueue.consolidated_queues_key()
  @type queue_owner :: non_neg_integer() | :consolidated

  @doc """
  Retrieves the hardcoded max pending buffer length of an individual queue
  """
  @spec max_buffer_queue_len() :: non_neg_integer()
  def max_buffer_queue_len, do: @max_pending_buffer_len_per_queue

  @doc "Returns whether BigQuery is the deployment's default backend"
  @spec bigquery_default_backend?() :: boolean()
  def bigquery_default_backend?,
    do: not SingleTenant.single_tenant?() or SingleTenant.bigquery_backend?()

  @doc """
  Returns queue key used to buffer events for a source and backend.

  Consolidated backends share a queue keyed by backend ID, other backends scope
  to source and backend.
  """
  @spec ingest_queue_key(Source.t(), Backend.t() | nil) :: ingest_queue_key()
  def ingest_queue_key(%Source{}, %Backend{consolidated_ingest?: true, id: backend_id}) do
    {:consolidated, backend_id}
  end

  def ingest_queue_key(%Source{id: source_id}, %Backend{id: backend_id}) do
    {source_id, backend_id}
  end

  def ingest_queue_key(%Source{id: source_id}, nil), do: {source_id, nil}

  @doc """
  Returns the queue key used to buffer events for a source's system default backend.

  In single-tenant ClickHouse deployments, uses `ingest_queue_key/2` with the
  source user's default backend. Otherwise, returns `{source_id, nil}`.
  """
  @spec system_default_ingest_queue_key(Source.t() | pos_integer()) :: ingest_queue_key()
  def system_default_ingest_queue_key(source_id) when is_pos_integer(source_id),
    do: system_default_ingest_queue_key(%Source{id: source_id})

  def system_default_ingest_queue_key(%Source{} = source) do
    ingest_queue_key(source, SystemBackend.lookup_system_default_backend(source))
  end

  @doc """
  Returns the maximum time, in microseconds, that an event's timestamp may be in
  the future and still be accepted at ingestion. Events further ahead than this
  are dropped.

  There is no equivalent global lower bound. Dropping events for being too old is
  now a backend-specific concern (_see `Logflare.Backends.Adaptor.ClickHouseAdaptor.pre_ingest/3`_)
  """
  @spec max_future_event_us() :: non_neg_integer()
  def max_future_event_us, do: @max_future_event_us

  @doc """
  Lists `Backend`s for a given source.
  """
  @spec list_backends(keyword()) :: [Backend.t()]
  def list_backends(filters) when is_list(filters) do
    Backend
    |> filter_backends(filters)
    |> Repo.all()
    |> Enum.map(fn sb -> typecast_config_string_map_to_atom_map(sb) end)
  end

  defp filter_backends(query, filters) do
    {ingesting?, filters} = Keyword.pop(filters, :ingesting, false)
    {limit, filters} = Keyword.pop(filters, :limit)

    filters
    |> Enum.reduce(query, fn
      {:types, types}, q when is_list(types) ->
        where(q, [b], b.type in ^types)

      # filter down to backends of this source
      {:source_id, id}, q ->
        join(q, :inner, [b], s in assoc(b, :sources), on: s.id == ^id)

      # filter down to backends with rules destinations
      {:rules_source_id, source_id}, q ->
        join(q, :inner, [b], r in assoc(b, :rules), on: r.source_id == ^source_id)

      {:user_id, id}, q ->
        where(q, [b], b.user_id == ^id)

      {:type, type}, q when is_atom(type) ->
        where(q, [b], b.type == ^type)

      {:metadata, %{} = metadata}, q ->
        normalized =
          Enum.into(metadata, %{}, fn {k, v} ->
            {k, if(v in ["true", "false"], do: String.to_existing_atom(v), else: v)}
          end)

        where(q, [b], b.metadata == ^normalized)

      # filter by `default_ingest?` flag
      {:default_ingest?, true}, q ->
        where(q, [b], b.default_ingest? == true)

      {:has_sources_or_rules, true}, q ->
        q
        |> join(:left, [b], sb in "sources_backends", on: sb.backend_id == b.id)
        |> join(:left, [b], r in Rule, on: r.backend_id == b.id)
        |> where(
          [b, ..., sb, r],
          not is_nil(sb.backend_id) or not is_nil(r.backend_id) or b.default_ingest? == true
        )
        |> distinct_backends()

      _, q ->
        q
    end)
    |> maybe_filter_ingesting(ingesting?)
    |> maybe_limit(limit)
  end

  defp maybe_filter_ingesting(query, true) do
    backend_ids =
      query
      |> exclude(:distinct)
      |> select([b], b.id)
      |> distinct(true)

    activity =
      from(s in Source,
        join: sb in "sources_backends",
        on: sb.source_id == s.id,
        where: s.log_events_updated_at >= ago(1, "day"),
        group_by: sb.backend_id,
        select: %{
          backend_id: sb.backend_id,
          last_active_at: max(s.log_events_updated_at)
        }
      )

    from(b in Backend,
      join: a in subquery(activity),
      on: a.backend_id == b.id,
      where: b.id in subquery(backend_ids),
      order_by: [desc: a.last_active_at, asc: b.id]
    )
  end

  defp maybe_filter_ingesting(query, _ingesting?), do: query

  defp maybe_limit(query, limit) when is_pos_integer(limit), do: limit(query, ^limit)
  defp maybe_limit(query, _limit), do: query

  defp distinct_backends(%Ecto.Query{distinct: nil} = query), do: distinct(query, [b], b.id)
  defp distinct_backends(query), do: query

  @doc """
  Lists `Backend`s by user
  """
  @spec list_backends_by_user_id(integer()) :: [Backend.t()]
  def list_backends_by_user_id(id) when is_integer(id) do
    from(b in Backend, where: b.user_id == ^id)
    |> Repo.all()
    |> Enum.map(fn sb -> typecast_config_string_map_to_atom_map(sb) end)
  end

  @doc """
  Lists all backends a user has access to, including where the user is a team member.
  """
  @spec list_backends_by_user_access(User.t(), keyword()) :: [Backend.t()]
  def list_backends_by_user_access(%User{} = user, filters \\ []) when is_list(filters) do
    Backend
    |> Teams.filter_by_user_access(user)
    |> filter_backends(filters)
    |> Repo.all()
    |> Enum.map(fn sb -> typecast_config_string_map_to_atom_map(sb) end)
  end

  @doc """
  Gets a backend that the user has access to.
  Returns the backend if the user owns it or is a team member, otherwise returns nil.
  """
  @spec get_backend_by_user_access(User.t() | TeamUser.t(), integer() | String.t() | keyword()) ::
          Backend.t() | nil
  def get_backend_by_user_access(user_or_team_user, id) when is_integer(id) or is_binary(id) do
    get_backend_by_user_access(user_or_team_user, id: id)
  end

  def get_backend_by_user_access(user_or_team_user, filters) when is_list(filters) do
    Backend
    |> Teams.filter_by_user_access(user_or_team_user)
    |> where([backend], ^filters)
    |> Repo.one()
    |> typecast_config_string_map_to_atom_map()
  end

  @doc """
  Preload rules for a given backend
  """
  @spec preload_rules(one_or_list_or_nil()) :: one_or_list_or_nil()
  def preload_rules(backends) do
    Repo.preload(backends, rules: [:source])
  end

  @doc """
  Preload alerts key for a given backend
  """
  @spec preload_alerts(one_or_list_or_nil()) :: one_or_list_or_nil()
  def preload_alerts(backends) do
    Repo.preload(backends, [:alert_queries])
  end

  @doc """
  Preload sources for a given backend or list of backends
  """
  @spec preload_sources(one_or_list_or_nil()) :: one_or_list_or_nil()
  def preload_sources(backend_or_backends) do
    Repo.preload(backend_or_backends, :sources)
  end

  @doc """
  Creates a Backend for a given source.
  """
  @spec create_backend(User.t(), map()) :: {:ok, Backend.t()} | {:error, Changeset.t()}
  def create_backend(%User{} = user, attrs) do
    backend =
      user
      |> Ecto.build_assoc(:backends)
      |> Backend.changeset(attrs)
      |> Repo.insert()

    with {:ok, created} <- backend do
      QueryContext.invalidate_backend(created)
      if created.default_ingest?, do: default_ingest_flag_changed(created)

      created
      |> preload_sources()
      |> typecast_config_string_map_to_atom_map()
      |> apply_backend_change(%{pipelines: :start, config_changed?: false, cache: []})

      {:ok, typecast_config_string_map_to_atom_map(created)}
    end
  end

  @spec get_default_backend(User.t()) :: Backend.t() | nil
  def get_default_backend(%User{} = user) do
    cond do
      SingleTenant.clickhouse_backend?() ->
        SingleTenant.get_default_clickhouse_backend(user)

      SingleTenant.postgres_backend?() ->
        opts = SingleTenant.postgres_backend_adapter_opts()

        %Backend{
          type: :postgres,
          config: Map.new(opts),
          user_id: user.id,
          name: "Default PostgreSQL backend"
        }

      true ->
        project_id = user.bigquery_project_id || User.bq_project_id()
        dataset_id = user.bigquery_dataset_id || User.generate_bq_dataset_id(user.id)

        %Backend{
          type: :bigquery,
          config: %{project_id: project_id, dataset_id: dataset_id},
          user_id: user.id,
          name: "Default BigQuery backend"
        }
    end
  end

  @doc """
  Returns the backends flagged as the account's default ingest destinations, ordered by id.
  A unique index guarantees at most one per backend type, and only backends that are
  `Adaptor.default_ingest_capable?/1` are returned.
  """
  @spec list_default_ingest_backends(pos_integer()) :: [Backend.t()]
  def list_default_ingest_backends(user_id) when is_pos_integer(user_id) do
    from(b in Backend,
      where: b.user_id == ^user_id and b.default_ingest? == true,
      order_by: [asc: b.id]
    )
    |> Repo.all()
    |> Enum.filter(&Adaptor.default_ingest_capable?/1)
    |> Enum.map(&typecast_config_string_map_to_atom_map/1)
  end

  @doc """
  Backends a source dispatches to: its explicit links plus the account default ingest
  backends when the source participates in default ingest. Participation is read from the
  cached source, falling back to the given struct when it is not cached, so long-lived
  holders of a source struct follow opt in and opt out changes.
  """
  @spec list_dispatch_backends(Source.t()) :: [Backend.t()]
  def list_dispatch_backends(%Source{} = source) do
    case fetch_dispatch_backends(source) do
      {:ok, backends} ->
        backends

      {:error, :database_unavailable} ->
        raise DBConnection.ConnectionError,
              "database unavailable while listing dispatch backends for source #{source.id}"
    end
  end

  @doc """
  Same as `list_dispatch_backends/1`, but returns `{:error, :database_unavailable}` when a
  cached lookup cannot reach the database.
  """
  @spec fetch_dispatch_backends(Source.t()) ::
          {:ok, [Backend.t()]} | {:error, :database_unavailable}
  def fetch_dispatch_backends(%Source{id: source_id, user_id: user_id} = source) do
    with explicit when is_list(explicit) <- __MODULE__.Cache.list_backends(source_id: source_id),
         %Source{} = current <- cached_or_given_source(source),
         defaults when is_list(defaults) <- default_ingest_backends_for(current, user_id) do
      {:ok, defaults |> Enum.concat(explicit) |> Enum.uniq_by(& &1.id)}
    end
  end

  defp default_ingest_backends_for(%Source{default_ingest_backend_enabled?: true}, user_id),
    do: __MODULE__.Cache.list_default_ingest_backends(user_id)

  defp default_ingest_backends_for(_source, _user_id), do: []

  defp cached_or_given_source(%Source{id: source_id} = source) do
    case Sources.Cache.get_by_id(source_id) do
      %Source{} = cached -> cached
      nil -> source
      {:error, :database_unavailable} = error -> error
    end
  end

  @doc """
  Refreshes this node's cached account default ingest backend lookup from the primary
  database, whether or not it was cached. A missing entry is filled, so a WAL bust that just
  deleted it is not followed by a read from a lagging replica.

  The refresh is queued on this node's `DefaultIngestRefresher` partition for the user and
  this call waits for it to run, so refreshes for a user run one at a time in arrival order
  and each reads the primary when it runs. The refresh attempts to start the consolidated
  pipeline of each default on this node, then caches the lookup regardless of whether the
  start succeeded; events dispatched to a default whose pipeline is not running buffer in
  its consolidated queue until `ConsolidatedSupWorker` starts the pipeline.

  Because a refresh can start a pipeline after the read, a refresh that read a default just
  before it was disabled can start that pipeline again after the disable stopped it; the
  orphaned pipeline is stopped by `ConsolidatedSupWorker` on its next check.

  Returns `{:error, reason}` and leaves the cache untouched when the primary read fails with
  a database connection or Postgrex error.

  Multicast to every node when a backend's `default_ingest?` flag changes or a default
  backend is deleted.
  """
  @spec refresh_default_ingest_backends_cache(pos_integer()) :: :ok | {:error, Exception.t()}
  def refresh_default_ingest_backends_cache(user_id) when is_pos_integer(user_id),
    do: DefaultIngestRefresher.refresh(user_id)

  @doc """
  Returns the user ids whose cached account default ingest lookup on this node contains
  any of the given backend ids.
  """
  @spec cached_default_ingest_user_ids([pos_integer()]) :: [pos_integer()]
  def cached_default_ingest_user_ids([]), do: []

  def cached_default_ingest_user_ids(backend_ids) when is_list(backend_ids) do
    for backend_id <- backend_ids,
        {:list_default_ingest_backends, [user_id]} <-
          __MODULE__.Cache.keys_to_bust(id: backend_id),
        uniq: true,
        do: user_id
  end

  @doc """
  Updates the config of a Backend. Returns a changeset error if the backend no longer exists.
  """
  @spec update_backend(Backend.t(), map()) :: {:ok, Backend.t()} | {:error, Changeset.t()}
  def update_backend(%Backend{} = backend, attrs) do
    case update_backend_config(backend, attrs) do
      {:error, :not_found} -> {:error, gone_changeset(backend, "Backend no longer exists")}
      result -> result
    end
  end

  @doc """
  Adds one alert as a dependent of a backend. Changes only that row of
  `alert_queries_backends`, so a dependent alert that another writer added after the caller
  loaded the backend stays. Does nothing when the alert is already a dependent.

  Locks the alert row first, then the backend row, in the same order as an API alert update.
  With `guard_managed: true` the web UI refuses an alert that is managed on the locked row.
  Returns a changeset error if the backend or the alert no longer exists.
  """
  @spec add_alert_query(Backend.t(), AlertQuery.t(), keyword()) ::
          :ok | {:error, Changeset.t() | {:managed, ManagedBy.lock()}}
  def add_alert_query(%Backend{} = backend, %AlertQuery{id: alert_query_id}, opts \\ []),
    do: change_dependent_alert(:add, backend, alert_query_id, opts)

  @doc """
  Removes one dependent alert from a backend. Changes only that row of
  `alert_queries_backends`, so the other dependent alerts of the backend stay.

  The alert must be a dependent of the backend. Otherwise the function returns an error and
  does not check the lock state of the alert. Locks the alert row first, then the backend
  row. With `guard_managed: true` the web UI refuses an alert that is managed on the locked
  row. Returns a changeset error if the backend or the alert no longer exists.
  """
  @spec remove_alert_query(Backend.t(), AlertQuery.t(), keyword()) ::
          :ok | {:error, Changeset.t() | {:managed, ManagedBy.lock()}}
  def remove_alert_query(%Backend{} = backend, %AlertQuery{id: alert_query_id}, opts \\ []),
    do: change_dependent_alert(:remove, backend, alert_query_id, opts)

  @spec change_dependent_alert(:add | :remove, Backend.t(), pos_integer(), keyword()) ::
          :ok | {:error, Changeset.t() | {:managed, ManagedBy.lock()}}
  defp change_dependent_alert(action, backend, alert_query_id, opts) do
    dependent_query =
      from(ab in "alert_queries_backends",
        where: ab.backend_id == ^backend.id and ab.alert_query_id == ^alert_query_id
      )

    Repo.transact(fn ->
      with {:ok, alert} <- lock_alert_query(alert_query_id),
           {:ok, _locked} <- lock_backend(backend.id),
           :ok <- check_dependent(action, dependent_query),
           :ok <- ManagedBy.guard_loaded(alert, opts) do
        write_dependent(action, backend.id, alert_query_id, dependent_query)
        {:ok, :changed}
      end
    end)
    |> case do
      {:ok, :changed} -> :ok
      {:error, {:managed, _lock}} = error -> error
      {:error, reason} -> {:error, gone_changeset(backend, gone_message(reason))}
    end
  end

  @spec check_dependent(:add | :remove, Ecto.Query.t()) :: :ok | {:error, :not_dependent}
  defp check_dependent(:add, _dependent_query), do: :ok

  defp check_dependent(:remove, dependent_query) do
    if Repo.exists?(dependent_query), do: :ok, else: {:error, :not_dependent}
  end

  @spec write_dependent(:add | :remove, pos_integer(), pos_integer(), Ecto.Query.t()) ::
          {non_neg_integer(), nil}
  defp write_dependent(:add, backend_id, alert_query_id, _dependent_query) do
    Repo.insert_all(
      "alert_queries_backends",
      [%{alert_query_id: alert_query_id, backend_id: backend_id}],
      on_conflict: :nothing,
      conflict_target: [:alert_query_id, :backend_id]
    )
  end

  defp write_dependent(:remove, _backend_id, _alert_query_id, dependent_query),
    do: Repo.delete_all(dependent_query)

  @spec gone_message(:not_found | :alert_not_found | :not_dependent) :: String.t()
  defp gone_message(:not_found), do: "Backend no longer exists"
  defp gone_message(:alert_not_found), do: "Alert no longer exists"
  defp gone_message(:not_dependent), do: "Alert not found on this backend"

  @spec lock_alert_query(pos_integer()) :: {:ok, map()} | {:error, :alert_not_found}
  defp lock_alert_query(alert_query_id) do
    from(a in AlertQuery,
      where: a.id == ^alert_query_id,
      lock: "FOR UPDATE",
      select: %{managed_by: a.managed_by, managed_by_url: a.managed_by_url}
    )
    |> Repo.one()
    |> case do
      nil -> {:error, :alert_not_found}
      alert -> {:ok, alert}
    end
  end

  @spec gone_changeset(Backend.t(), String.t()) :: Changeset.t()
  defp gone_changeset(backend, message) do
    backend
    |> Changeset.change()
    |> Changeset.add_error(:base, message)
  end

  @doc """
  Persists backend query-class policy for backend owners, team members, or platform admins.
  Authorization is rechecked against the locked backend using the persisted actor.
  Pass `:expected_policy` to reject writes if the policy has changed since it was loaded.
  Successful saves do not guarantee immediate cluster-wide application;
  metadata cache propagation is eventual.
  """
  @spec configure_query_class_settings(User.t() | TeamUser.t(), Backend.t(), map()) ::
          {:ok, Backend.t()} | {:error, term()}
  @spec configure_query_class_settings(User.t() | TeamUser.t(), Backend.t(), map(), keyword()) ::
          {:ok, Backend.t()} | {:error, term()}
  def configure_query_class_settings(actor, %Backend{} = backend, settings, opts \\ []) do
    configure_backend_read_policy(actor, backend.id, :query_class_settings, settings, opts)
  end

  @doc "Reports whether this instance accepts writes to ClickHouse read routing rules."
  @spec read_routing_writes_enabled?() :: boolean()
  def read_routing_writes_enabled? do
    Application.get_env(:logflare, :clickhouse_read_routing_writes_enabled, false)
  end

  @doc """
  Reads the current ClickHouse backend from the primary for read routing rule validation.
  """
  @spec get_backend_for_read_routing(User.t() | TeamUser.t(), integer()) ::
          {:ok, Backend.t()} | {:error, term()}
  def get_backend_for_read_routing(actor, backend_id) do
    Repo.with_primary(fn ->
      with %Backend{} = current <- get_backend(backend_id),
           :ok <- authorize_query_policy_actor(persisted_policy_actor(actor), current),
           :ok <- validate_query_policy_backend(current) do
        {:ok, current}
      else
        nil -> {:error, :not_found}
        {:error, _reason} = error -> error
      end
    end)
  rescue
    DBConnection.ConnectionError -> {:error, :database_unavailable}
  end

  @doc """
  Saves ordered ClickHouse read routing rules without restarting ingest or read pools.
  Returns `{:error, :read_routing_writes_disabled}` when rollout has not enabled writes.
  Pass `:expected_rules` to reject stale edits.
  """
  @spec configure_read_cluster_overrides(User.t() | TeamUser.t(), Backend.t(), [map()]) ::
          {:ok, Backend.t()} | {:error, term()}
  @spec configure_read_cluster_overrides(User.t() | TeamUser.t(), Backend.t(), [map()], keyword()) ::
          {:ok, Backend.t()} | {:error, term()}
  def configure_read_cluster_overrides(actor, %Backend{} = backend, rules, opts \\ []) do
    if read_routing_writes_enabled?() do
      configure_backend_read_policy(actor, backend.id, :read_cluster_overrides, rules, opts)
    else
      {:error, :read_routing_writes_disabled}
    end
  end

  @doc "Validates a routing draft against the supplied backend without persisting it."
  @spec validate_read_cluster_overrides(Backend.t(), [map()]) :: :ok | {:error, Changeset.t()}
  def validate_read_cluster_overrides(%Backend{} = current, rules) do
    case read_policy_changeset(current, :read_cluster_overrides, rules) do
      %{valid?: true} -> :ok
      changeset -> {:error, changeset}
    end
  end

  @spec configure_backend_read_policy(
          User.t() | TeamUser.t(),
          integer(),
          :query_class_settings | :read_cluster_overrides,
          map() | [map()],
          keyword()
        ) :: {:ok, Backend.t()} | {:error, term()}
  defp configure_backend_read_policy(actor, backend_id, key, value, opts) do
    Repo.with_primary(fn ->
      result =
        Repo.transact(fn -> persist_read_policy(actor, backend_id, key, value, opts) end)

      with {:ok, updated} <- result do
        invalidate_query_policy(updated)
        {:ok, typecast_config_string_map_to_atom_map(updated)}
      end
    end)
  rescue
    DBConnection.ConnectionError -> {:error, :database_unavailable}
  end

  @spec persist_read_policy(
          User.t() | TeamUser.t(),
          integer(),
          :query_class_settings | :read_cluster_overrides,
          map() | [map()],
          keyword()
        ) :: {:ok, Backend.t()} | {:error, term()}
  defp persist_read_policy(actor, backend_id, key, value, opts) do
    {expected_key, empty, stale_error} =
      case key do
        :query_class_settings -> {:expected_policy, %{}, :stale_policy}
        :read_cluster_overrides -> {:expected_rules, [], :stale_rules}
      end

    with {:ok, current} <- lock_backend(backend_id),
         :ok <- authorize_query_policy_actor(persisted_policy_actor(actor), current),
         :ok <- validate_query_policy_backend(current),
         :ok <-
           check_expected_policy(opts, expected_key, current.config[key] || empty, stale_error) do
      current |> read_policy_changeset(key, value) |> Repo.update()
    end
  end

  @spec read_policy_changeset(Backend.t(), atom(), map() | [map()]) :: Changeset.t()
  defp read_policy_changeset(current, key, value) do
    Backend.changeset(current, %{config: %{key => value}}, allow_read_policy: key)
  end

  @spec persisted_policy_actor(User.t() | TeamUser.t()) :: User.t() | TeamUser.t() | nil
  defp persisted_policy_actor(%User{id: id}), do: Repo.get(User, id)
  defp persisted_policy_actor(%TeamUser{id: id}), do: TeamUsers.get_team_user_by(id: id)
  defp persisted_policy_actor(_actor), do: nil

  @spec authorize_query_policy_actor(User.t() | TeamUser.t() | nil, Backend.t()) ::
          :ok | {:error, :forbidden}
  defp authorize_query_policy_actor(%User{admin: true}, _backend), do: :ok
  defp authorize_query_policy_actor(nil, _backend), do: {:error, :forbidden}

  defp authorize_query_policy_actor(actor, backend) do
    case get_backend_by_user_access(actor, backend.id) do
      %Backend{} -> :ok
      nil -> {:error, :forbidden}
    end
  end

  @spec update_backend_config(Backend.t(), map()) ::
          {:ok, Backend.t()} | {:error, Changeset.t() | :not_found}
  defp update_backend_config(%Backend{} = backend, attrs) do
    default_ingest_modified? =
      Map.has_key?(attrs, "default_ingest?") or Map.has_key?(attrs, :default_ingest?)

    config_modified? = Map.has_key?(attrs, "config") or Map.has_key?(attrs, :config)

    result =
      Repo.transact(fn ->
        with {:ok, current} <- lock_backend(backend.id),
             {:ok, updated} <- persist_backend_config(current, attrs) do
          {:ok, {current, updated}}
        end
      end)

    case result do
      {:ok, {backend, updated}} ->
        if backend.type == updated.type and backend.user_id == updated.user_id,
          do: QueryContext.invalidate_backend_config(updated),
          else: QueryContext.invalidate_backend(updated)

        updated = preload_sources(updated)

        if backend.default_ingest? != updated.default_ingest? do
          default_ingest_flag_changed(updated)
        end

        updated = typecast_config_string_map_to_atom_map(updated)

        apply_backend_change(updated, %{
          pipelines: consolidated_pipeline_change(backend, updated, default_ingest_modified?),
          config_changed?: config_modified?,
          cache: []
        })

        {:ok, updated}

      error ->
        error
    end
  end

  @spec invalidate_query_policy(Backend.t()) :: :ok
  defp invalidate_query_policy(%Backend{id: id, user_id: user_id}) do
    keys = [
      {__MODULE__, id},
      {QueryContext, [backend_id: id, owner_id: user_id, keep_backend_type: true]}
    ]

    Repo.after_commit(fn ->
      Logflare.ContextCache.bust_keys(keys)
      Cluster.Utils.rpc_multicast(Logflare.ContextCache, :bust_keys, [keys])
    end)
  end

  @spec check_expected_policy(keyword(), atom(), map() | list(), atom()) ::
          :ok | {:error, atom()}
  defp check_expected_policy(opts, expected_key, current, stale_error) do
    case Keyword.fetch(opts, expected_key) do
      {:ok, expected} when expected != current -> {:error, stale_error}
      _ -> :ok
    end
  end

  @spec lock_backend(integer()) :: {:ok, Backend.t()} | {:error, :not_found}
  defp lock_backend(id) do
    case Repo.one(from(b in Backend, where: b.id == ^id, lock: "FOR UPDATE")) do
      nil -> {:error, :not_found}
      backend -> {:ok, typecast_config_string_map_to_atom_map(backend)}
    end
  end

  @spec persist_backend_config(Backend.t(), map()) :: {:ok, Backend.t()} | {:error, Changeset.t()}
  defp persist_backend_config(current, attrs) do
    alerts_modified? = Map.has_key?(attrs, :alert_queries)
    current = if alerts_modified?, do: Repo.preload(current, :alert_queries), else: current

    current
    |> Backend.changeset(attrs)
    |> maybe_put_backend_alerts(attrs, alerts_modified?)
    |> Repo.update()
  end

  @spec maybe_put_backend_alerts(Changeset.t(), map(), boolean()) :: Changeset.t()
  defp maybe_put_backend_alerts(changeset, attrs, true),
    do: Changeset.put_assoc(changeset, :alert_queries, Map.get(attrs, :alert_queries))

  defp maybe_put_backend_alerts(changeset, _attrs, false), do: changeset

  @spec apply_backend_change(Backend.t(), change()) :: :ok
  defp apply_backend_change(backend, change) do
    Repo.after_commit(fn ->
      change = %{change | cache: saved_cache_entries(backend)}
      Cluster.Utils.rpc_multicast(__MODULE__, :apply_backend_change_local, [backend, change])
    end)
  end

  @spec saved_cache_entries(Backend.t()) :: [{term(), term()}]
  defp saved_cache_entries(%Backend{id: id, sources: sources}) do
    [{{:get_backend, [id]}, get_backend(id)} | Enum.flat_map(sources, &source_cache_entries/1)]
  end

  @spec source_cache_entries(Source.t()) :: [{term(), [Backend.t()]}]
  defp source_cache_entries(%Source{id: source_id}) do
    for filters <- [[source_id: source_id], [rules_source_id: source_id]],
        do: {{:list_backends, [filters]}, list_backends(filters)}
  end

  @spec validate_query_policy_backend(Backend.t()) :: :ok | {:error, :not_clickhouse_backend}
  defp validate_query_policy_backend(%Backend{type: :clickhouse}), do: :ok
  defp validate_query_policy_backend(_backend), do: {:error, :not_clickhouse_backend}

  @spec default_ingest_flag_changed(Backend.t()) :: :ok
  defp default_ingest_flag_changed(%Backend{user_id: user_id}) do
    Repo.after_commit(fn ->
      Cluster.Utils.rpc_multicast(__MODULE__, :refresh_default_ingest_backends_cache, [user_id])
    end)
  end

  @doc """
  Updates the backends of a source wholly. Does not work on partial data, all backends must be provided.
  """
  @spec update_source_backends(Source.t(), [Backend.t()]) ::
          {:ok, Source.t()} | {:error, Changeset.t()}
  def update_source_backends(%Source{} = source, backends) do
    source_with_backends = Sources.preload_backends(source)

    changeset =
      source_with_backends
      |> Changeset.change()
      |> Changeset.put_assoc(:backends, backends)

    with {:ok, _} = result <- Repo.update(changeset) do
      backend_ids = Enum.map(backends, & &1.id)

      cache_keys =
        [{Logflare.Sources, source.id}] ++ Enum.map(backend_ids, &{Logflare.Backends, &1})

      ContextCache.bust_keys(cache_keys)
      clear_list_backends_cache(source.id)

      if source_sup_registered?(source) do
        sync_backend_children(source, source_with_backends.backends, backends)
      else
        :ok
      end

      result
    end
  end

  @spec sync_backend_children(
          source :: Source.t(),
          previous_backends :: [Backend.t()],
          current_backends :: [Backend.t()]
        ) :: :ok
  defp sync_backend_children(source, previous_backends, current_backends) do
    added_backends =
      Enum.filter(current_backends, fn cb ->
        not Enum.any?(previous_backends, &(&1.id == cb.id))
      end)

    removed_backends =
      Enum.filter(previous_backends, fn pb ->
        not Enum.any?(current_backends, &(&1.id == pb.id))
      end)

    for backend <- added_backends do
      SourceSup.start_backend_child(source, backend)
      Cluster.Utils.rpc_multicall(SourceSup, :start_backend_child, [source, backend])
    end

    for backend <- removed_backends do
      SourceSup.stop_backend_child(source, backend)
      Cluster.Utils.rpc_multicall(SourceSup, :stop_backend_child, [source, backend])
    end

    :ok
  end

  @doc """
  Clears cached `list_backends` queries for a specific source.
  """
  @spec clear_list_backends_cache(source_id :: integer()) :: :ok
  def clear_list_backends_cache(source_id) when is_integer(source_id) do
    {:ok, _deleted} = __MODULE__.Cache.delete_keys([{:list_backends, [[source_id: source_id]]}])
    :ok
  end

  # common typecasting from string map to attom for config
  def typecast_config_string_map_to_atom_map(nil), do: nil

  def typecast_config_string_map_to_atom_map(%Backend{type: type} = backend) do
    mod = Backend.adaptor_mapping()[type]

    updated =
      Map.update!(backend, :config_encrypted, fn config ->
        (config || %{})
        |> mod.cast_config()
        |> Changeset.apply_changes()
      end)

    updated
    |> Map.put(:config, updated.config_encrypted)
    |> Map.put(:consolidated_ingest?, Adaptor.consolidated_ingest?(backend))
  end

  @doc """
  Retrieves a Backend by id.
  """
  @spec get_backend(integer()) :: Backend.t() | nil
  def get_backend(0), do: SingleTenant.get_default_clickhouse_backend()

  def get_backend(id) do
    backend = Repo.get(Backend, id)

    typecast_config_string_map_to_atom_map(backend)
  end

  @doc """
  Retrieves a Backend by id from the primary database, so the result reflects every
  committed change.

  Returns an error instead of raising when the database can't be reached or the query
  fails.
  """
  @spec read_backend_from_primary(integer()) ::
          {:ok, Backend.t() | nil}
          | {:error,
             DBConnection.ConnectionError.t() | Postgrex.Error.t() | :database_unavailable}
  def read_backend_from_primary(id), do: read_from_primary(fn -> get_backend(id) end)

  @doc """
  Lists from the primary database the ids of up to `limit` backends saved at or after
  `since`, most recently saved first.

  Returns an error instead of raising when the database can't be reached or the query
  fails.
  """
  @spec list_saved_backend_ids_from_primary(NaiveDateTime.t(), pos_integer()) ::
          {:ok, [pos_integer()]}
          | {:error,
             DBConnection.ConnectionError.t() | Postgrex.Error.t() | :database_unavailable}
  def list_saved_backend_ids_from_primary(%NaiveDateTime{} = since, limit)
      when is_pos_integer(limit) do
    since = NaiveDateTime.truncate(since, :second)

    read_from_primary(fn ->
      from(b in Backend,
        where: b.updated_at >= ^since,
        order_by: [desc: b.updated_at],
        limit: ^limit,
        select: b.id
      )
      |> Repo.all()
    end)
  end

  defp read_from_primary(fun) do
    {:ok, Repo.with_primary(fun)}
  rescue
    error in [DBConnection.ConnectionError, Postgrex.Error] -> {:error, error}
  catch
    :exit, {_reason, {DBConnection.Holder, :checkout, _args}} -> {:error, :database_unavailable}
  end

  @doc """
  Retrieves a Backend by id.
  """
  @spec fetch_backend_by(keyword()) :: {:ok, Backend.t()} | {:error, :not_found}
  def fetch_backend_by(kw) do
    backend =
      Repo.get_by(Backend, kw)
      |> typecast_config_string_map_to_atom_map()

    if backend do
      {:ok, backend}
    else
      {:error, :not_found}
    end
  end

  @doc """
  Deletes a Backend
  """
  @spec delete_backend(Backend.t()) :: {:ok, Backend.t()} | {:error, Ecto.Changeset.t()}
  def delete_backend(%Backend{} = backend) do
    result =
      backend
      |> Changeset.change()
      |> Changeset.foreign_key_constraint(:sources,
        name: "sources_backends_backend_id_fkey",
        message: "There are still sources connected to this backend"
      )
      |> Repo.delete()

    with {:ok, deleted} <- result do
      after_backend_deleted(deleted)
      {:ok, deleted}
    end
  end

  @doc """
  Deletes all backends owned by a user, along with their source links.

  Must run inside a transaction: the user and backend rows are locked with `FOR UPDATE`, and the links and backends are deleted in separate statements.
  """
  @spec delete_user_backends(User.t()) :: {non_neg_integer(), [Backend.t()]}
  def delete_user_backends(%User{id: user_id}) do
    from(u in User, where: u.id == ^user_id, select: u.id, lock: "FOR UPDATE") |> Repo.all()

    backend_ids =
      from(b in Backend, where: b.user_id == ^user_id, select: b.id, lock: "FOR UPDATE")
      |> Repo.all()

    from(sb in "sources_backends", where: sb.backend_id in ^backend_ids) |> Repo.delete_all()

    {count, deleted} =
      from(b in Backend, where: b.id in ^backend_ids, select: b) |> Repo.delete_all()

    deleted = Enum.map(deleted, &typecast_config_string_map_to_atom_map/1)

    Repo.after_commit(fn -> Enum.each(deleted, &safe_after_backend_deleted/1) end)

    {count, deleted}
  end

  @spec safe_after_backend_deleted(Backend.t()) :: :ok
  defp safe_after_backend_deleted(%Backend{id: id} = backend) do
    after_backend_deleted(backend)
  catch
    kind, reason ->
      Logger.error(
        "backends: after-delete hooks failed for backend #{id}: " <>
          Exception.format(kind, reason, __STACKTRACE__)
      )
  end

  @spec after_backend_deleted(Backend.t()) :: :ok
  defp after_backend_deleted(deleted) do
    QueryContext.invalidate_backend(deleted)
    if deleted.default_ingest?, do: default_ingest_flag_changed(deleted)

    Repo.after_commit(fn ->
      args = [deleted.id, deleted.type]
      Cluster.Utils.rpc_multicast(__MODULE__, :apply_backend_deletion_local, args)
    end)
  end

  @doc """
  Stops a deleted backend's processes on the local node.

  Waits for other applies of the backend on this node to finish.
  """
  @spec apply_backend_deletion_local(pos_integer(), atom()) :: :ok
  def apply_backend_deletion_local(backend_id, type)
      when is_pos_integer(backend_id) and is_atom(type) do
    with_apply_lock(backend_id, fn ->
      with :ok <- ConsolidatedSup.stop_pipeline(backend_id) do
        Logger.info("Stopped consolidated pipeline", backend_id: backend_id)
      end

      Adaptor.on_backend_deleted(backend_id, type)
    end)
  end

  @doc """
  Tests the connection for a given backend.
  """
  @spec test_connection(Backend.t()) :: :ok | {:error, :not_implemented} | {:error, atom()}
  def test_connection(%Backend{} = backend) do
    adaptor = Adaptor.get_adaptor(backend)
    adaptor.test_connection(backend)
  end

  @doc """
  Applies a saved backend change to its processes on the local node.

  Restarts the `SourceSup` of each linked source running here, and starts, restarts or
  replaces the consolidated pipelines as `change` says. A replacement first waits a random delay of up
  to 5 s, which blocks the caller. Notifies the adaptor when the configuration changed.
  Expects `backend` with its sources loaded. The saved rows in `change` are cached first, so
  restarted processes don't read them from a lagging read replica.

  Waits for other applies of the backend on this node to finish. The replacement delay
  doesn't hold up other applies.
  """
  @spec apply_backend_change_local(Backend.t(), change()) :: :ok
  def apply_backend_change_local(%Backend{} = backend, change) do
    {locked_change, deferred_change} = split_pipeline_change(change.pipelines)

    with_apply_lock(backend.id, fn ->
      Enum.each(change.cache, fn {key, value} -> __MODULE__.Cache.put(key, value) end)
      Enum.each(backend.sources, &restart_source_sup/1)
      apply_pipeline_change(backend, locked_change)
      if change.config_changed?, do: Adaptor.on_backend_config_changed(backend)
    end)

    apply_pipeline_change(backend, deferred_change)
  end

  @spec split_pipeline_change(pipeline_change) :: {pipeline_change, pipeline_change}
        when pipeline_change: :start | :restart | :replace | :keep
  defp split_pipeline_change(:replace), do: {:keep, :replace}
  defp split_pipeline_change(pipelines), do: {pipelines, :keep}

  @doc """
  Brings the backend's processes on the local node in line with its row in the primary
  database, and caches that row here. Safe to repeat: a node already running the saved
  backend restarts nothing and keeps its cached entries.

  Replacing outdated consolidated pipelines first waits a random delay of up to 5 s,
  which blocks the caller. A deleted backend is left to `apply_backend_deletion_local/2`.
  A failed read logs a warning and changes nothing.

  Waits for other applies of the backend on this node to finish. The replacement delay
  doesn't hold up other applies.
  """
  @spec apply_saved_backend_local(pos_integer()) :: :ok
  def apply_saved_backend_local(backend_id) when is_pos_integer(backend_id) do
    case with_apply_lock(backend_id, fn -> apply_saved_backend(backend_id) end) do
      :replace -> _ = replace_pipelines_after_delay(backend_id)
      :keep -> :ok
    end

    :ok
  end

  @spec apply_saved_backend(pos_integer()) :: :replace | :keep
  defp apply_saved_backend(backend_id) do
    case read_backend_from_primary(backend_id) do
      {:ok, nil} ->
        :keep

      {:ok, backend} ->
        cache_saved_backend(backend)
        Adaptor.on_backend_config_changed(backend)
        apply_saved_ingest_local(backend)

      {:error, error} ->
        Logger.warning("Applying saved backend failed",
          backend_id: backend_id,
          error_string: inspect(error)
        )

        :keep
    end
  end

  @spec with_apply_lock(pos_integer(), (-> result)) :: result when result: term()
  defp with_apply_lock(backend_id, fun) do
    key = {:apply, backend_id}

    case Task.await(Task.async(fn -> run_locked(key, fun) end), :infinity) do
      {:ok, result} -> result
      {:raised, kind, reason, stacktrace} -> :erlang.raise(kind, reason, stacktrace)
      :lock_timeout -> with_apply_lock(backend_id, fun)
    end
  end

  @spec run_locked(term(), (-> result)) ::
          {:ok, result} | {:raised, atom(), term(), Exception.stacktrace()} | :lock_timeout
        when result: term()
  defp run_locked(key, fun) do
    Registry.lock(BackendRegistry, key, fn -> capture(fun) end)
  catch
    :exit, {:timeout, {GenServer, :call, [_partition, {:lock, ^key}, _timeout]}} ->
      :lock_timeout
  end

  @spec capture((-> result)) :: {:ok, result} | {:raised, atom(), term(), Exception.stacktrace()}
        when result: term()
  defp capture(fun) do
    {:ok, fun.()}
  catch
    kind, reason -> {:raised, kind, reason, __STACKTRACE__}
  end

  @spec cache_saved_backend(Backend.t()) :: :ok
  defp cache_saved_backend(%Backend{id: id} = backend) do
    if __MODULE__.Cache.peek_backend(id) != {:ok, backend} do
      ContextCache.bust_keys([{__MODULE__, id}])
      __MODULE__.Cache.put({:get_backend, [id]}, backend)
    end

    :ok
  end

  @spec apply_saved_ingest_local(Backend.t()) :: :replace | :keep
  defp apply_saved_ingest_local(%Backend{consolidated_ingest?: true} = backend) do
    for source <- Sources.list_sources(backend_id: backend.id), source_sup_started?(source) do
      stop_source_backend_child(source, backend.id)
    end

    cond do
      not ConsolidatedSup.pipeline_running?(backend) ->
        if backend.default_ingest?, do: maybe_start_consolidated_pipeline(backend)
        :keep

      Adaptor.pipelines_current?(backend) ->
        :keep

      true ->
        :replace
    end
  end

  defp apply_saved_ingest_local(%Backend{} = backend) do
    [backend_id: backend.id]
    |> Sources.list_sources()
    |> Enum.reject(&SourceSup.backend_child_current?(&1, backend))
    |> Enum.each(fn source ->
      with :ok <- stop_source_sup(source) do
        cache_source_backends(source)
        start_source_sup(source)
      end
    end)

    :keep
  end

  @spec stop_source_backend_child(Source.t(), pos_integer()) :: :ok | {:error, :not_found}
  defp stop_source_backend_child(source, backend_id) do
    SourceSup.stop_backend_child(source, backend_id)
  catch
    :exit, _reason -> {:error, :not_found}
  end

  @spec cache_source_backends(Source.t()) :: :ok
  defp cache_source_backends(source) do
    source
    |> source_cache_entries()
    |> Enum.each(fn {key, value} -> __MODULE__.Cache.put(key, value) end)
  end

  @doc """
  Adds log events to the source event buffer.
  The ingestion pipeline then pulls from the buffer and dispatches log events to the correct backends.

  Routes internally generated events directly to the registered backend queues,
  without spooling or acquiring another client write lease.
  """
  @type log_param :: map()
  @spec ingest_logs([log_param()], Source.t()) ::
          {:ok, count :: pos_integer()} | {:error, term()}
  @spec ingest_logs([log_param()], Source.t(), Backend.t() | nil) ::
          {:ok, count :: pos_integer()} | {:error, term()}
  def ingest_logs(event_params, source, backend \\ nil) do
    ingest(event_params, source, &dispatch_to_backend_path(source, backend, &1))
  end

  @doc """
  Hands off client-submitted events under the shutdown write lease.
  Spooling follows the node and source settings. In `:both` mode, a spool
  failure falls back to direct delivery; in `:producer` mode it is returned.
  """
  @spec ingest_client_logs([log_param()], Source.t()) ::
          {:ok, non_neg_integer()} | {:error, term()}
  def ingest_client_logs(event_params, source) do
    ingest(event_params, source, fn events ->
      IngressGate.with_write(fn -> dispatch_client_logs(source, events) end)
    end)
  end

  @doc """
  Makes sure that the SourceSup of the source is up before an ingest writes events.

  Returns `{:error, :source_not_found}` for a deleted source and `{:error, :source_unavailable}`
  for any other failed start. The caller must not write the events then.
  """
  @spec start_for_ingest(Source.t()) :: :ok | {:error, :source_not_found | :source_unavailable}
  def start_for_ingest(source) do
    case ensure_source_sup_started(source) do
      :ok -> :ok
      {:error, :not_found} -> {:error, :source_not_found}
      {:error, _reason} -> {:error, :source_unavailable}
    end
  end

  defp ingest(event_params, source, handoff) do
    with :ok <- start_for_ingest(source),
         events = split_valid_events(source, event_params),
         {:ok, count, errors} <- handoff.(events) do
      case errors do
        [] -> {:ok, count}
        errors -> {:error, errors}
      end
    end
  end

  @spec dispatch_client_logs(Source.t(), [LogEvent.t()]) :: dispatch_result()
  defp dispatch_client_logs(source, log_events) do
    if spoolable?(log_events, source) do
      case dispatch_to_spool_producer(log_events) do
        :ok -> {:ok, count_dispatched(source, log_events), []}
        {:error, reason} -> handle_spool_dispatch_error(source, log_events, reason)
      end
    else
      dispatch_to_backend_path(source, nil, log_events)
    end
  end

  defp handle_spool_dispatch_error(source, log_events, reason) do
    Logger.error("backends: spool dispatch failed for source #{source.token}: #{inspect(reason)}")

    if spool_mode() == :both do
      dispatch_to_backend_path(source, nil, log_events)
    else
      {:error, :spool_unavailable}
    end
  end

  @spec dispatch_to_backend_path(Source.t(), Backend.t() | nil, [LogEvent.t()]) ::
          dispatch_result()
  defp dispatch_to_backend_path(source, backend, log_events) do
    with {status, kept, rejected} <- enrich_and_dispatch(source, backend, log_events) do
      # The system backend accepted these events even if an attached backend failed.
      maybe_broadcast_and_route(source, kept)
      count = count_dispatched(source, kept)

      case {status, kept} do
        # Only the router needs the partial result so spool delivery can retry.
        {:partial, [%LogEvent{via_rule_id: id} | _]} when not is_nil(id) ->
          {:error, :partial_delivery}

        _ ->
          {:ok, count, Enum.map(rejected, &rejection_message/1)}
      end
    end
  end

  @spec rejection_message(LogEvent.t()) :: String.t()
  defp rejection_message(%LogEvent{pipeline_error: %{message: message}})
       when is_non_empty_binary(message),
       do: message

  defp rejection_message(%LogEvent{}), do: "event failed validation"

  @spec enrich_and_dispatch(Source.t(), Backend.t() | nil, [LogEvent.t()]) ::
          {:ok | :partial, [LogEvent.t()], [LogEvent.t()]} | {:error, :source_unavailable}
  defp enrich_and_dispatch(source, backend, log_events) do
    {kept, rejected} = DispatchTransforms.apply_all(log_events, source)

    case dispatch_to_backends(source, backend, kept) do
      status when status in [:ok, :partial] -> {status, kept, rejected}
      {:error, :not_initialized} -> {:error, :source_unavailable}
      {:error, :database_unavailable} -> {:error, :source_unavailable}
    end
  end

  @default_spool_append_timeout 15_000

  # No source/partition affinity needed — any partition will do, so a fresh
  # unique term per call spreads load across them the same way random
  # selection did.
  @spec dispatch_to_spool_producer([LogEvent.t()]) :: :ok | {:error, term()}
  defp dispatch_to_spool_producer([]), do: :ok

  defp dispatch_to_spool_producer(log_events) do
    payload = SpoolEncoder.encode_raw_chunk(log_events)
    partition_key = :erlang.unique_integer()

    result =
      case {spool_buffer(), spool_blocking_mode?()} do
        {:mem, false} ->
          DurableBuffer.append_async(SpoolDurableBufferSup.name(), partition_key, payload)

        _ ->
          # WAL mode always blocks on the local fsync tier (that IS its
          # durability guarantee — there's no non-durable ack to skip to);
          # mem mode blocks on the real upload only when spool_blocking_mode?.
          DurableBuffer.append(
            SpoolDurableBufferSup.name(),
            partition_key,
            payload,
            @default_spool_append_timeout
          )
      end

    case result do
      :ok -> :ok
      {:ok, _offset} -> :ok
      {:error, reason} -> {:error, reason}
    end
  rescue
    # The buffer was never started (fresh boot, spool disabled) —
    # DurableBuffer.config/1's :persistent_term lookup has nothing to find.
    ArgumentError -> {:error, :no_spool_partition_available}
  catch
    # The buffer's config is registered but its partition process is gone
    # (subtree crashed and is mid-restart) — the registry lookup resolves
    # to a via-tuple with no live process behind it.
    :exit, _reason -> {:error, :no_spool_partition_available}
  end

  @spec spoolable?([LogEvent.t()], Source.t()) :: boolean()
  defp spoolable?(log_events, source) do
    case spool_mode() do
      :producer ->
        true

      :both ->
        spool_write_healthy?() and (force_spooling?() or source.enable_spooling) and
          Enum.all?(log_events, &(&1.via_rule_id == nil))

      _ ->
        false
    end
  end

  @doc """
  Dispatches events from the spool consumer directly to backends, bypassing the spool producer path.
  Use this in the consumer pipeline to avoid re-routing events back to the spool in `:both` mode.

  `handle` is the spool queue message (SQS receipt handle / PubSub ack id)
  these records were decoded from, or `nil` if they didn't come from the
  spool. Stamped onto each event as `spool_handle` so `IngestEventQueue` can
  track, per handle, how many pipeline completions are still outstanding
  before `Logflare.Backends.Spool.SpoolAck` acks it — see that module's
  moduledoc.
  """
  @spec dispatch_from_spool([map()], Source.t(), term()) ::
          {:ok, non_neg_integer()}
          | {:error, :source_not_found | :source_unavailable | :database_unavailable}
  def dispatch_from_spool(spool_records, source, handle \\ nil) do
    with :ok <- start_for_ingest(source) do
      do_dispatch_from_spool(spool_records, source, handle)
    end
  end

  defp do_dispatch_from_spool(spool_records, source, handle) do
    log_events =
      Enum.map(spool_records, fn record ->
        LogEvent.make_from_spool(record, source, handle)
      end)

    count = length(log_events)

    :telemetry.execute(
      [:logflare, :backends, :spool_consumer, :dispatch],
      %{count: count},
      %{}
    )

    with {status, kept, rejected} <- enrich_and_dispatch(source, nil, log_events),
         :ok <- maybe_broadcast_and_route(source, kept) do
      case status do
        :ok ->
          Enum.each(rejected, &RejectedLogEvents.ingest/1)
          {:ok, count}

        :partial ->
          {:error, :source_unavailable}
      end
    end
  end

  @spec split_valid_events(Source.t(), [log_param()]) :: [LogEvent.t()]
  defp split_valid_events(source, event_params) do
    total = length(event_params)

    event_params
    |> Enum.map(&param_to_log_event(&1, source))
    |> DispatchTransforms.apply_pre_spool(source)
    |> drop_future_events(source, total)
  end

  @spec drop_future_events([LogEvent.t()], Source.t(), non_neg_integer()) :: [LogEvent.t()]
  defp drop_future_events(events, source, total) do
    max_allowed = System.system_time(:microsecond) + @max_future_event_us

    {events, dropped_future} =
      Enum.reduce(events, {[], 0}, fn
        %{body: %{"timestamp" => timestamp}}, {events, dropped_future}
        when timestamp > max_allowed ->
          {events, dropped_future + 1}

        event, {events, dropped_future} ->
          {[event | events], dropped_future}
      end)

    if dropped_future > 0 do
      emit_ingest_telemetry(%{drop_future: dropped_future}, source)

      Logger.warning(
        "Dropping #{dropped_future} of #{total} event(s): timestamps more than 1h in the future",
        source_id: source.token,
        future_events_dropped: dropped_future,
        total_event_count: total
      )
    end

    events
  end

  @spec param_to_log_event(LogEvent.t() | map(), Source.t()) :: LogEvent.t()
  defp param_to_log_event(%LogEvent{source_id: nil} = le, source),
    do: %{le | source_id: source.id}

  defp param_to_log_event(%LogEvent{} = le, _source), do: le
  defp param_to_log_event(param, source), do: LogEvent.make(param, %{source: source})

  @spec count_dispatched(Source.t(), [LogEvent.t()]) :: non_neg_integer()
  defp count_dispatched(source, events) do
    count = length(events)
    Sources.Counters.increment(source.token, count)
    SystemMetrics.AllLogsLogged.increment(:total_logs_logged, count)
    count
  end

  @spec spool_producer_mode?() :: boolean()
  def spool_producer_mode?, do: spool_mode() in [:producer, :both]

  # :wal mode writes to both tiers, so both must be healthy — a WAL that's
  # happily absorbing writes locally while GCS stays down still means the
  # spool isn't actually getting data to its durable home. :mem mode has no
  # local disk tier at all, so only :upload applies there.
  defp spool_write_healthy? do
    case spool_buffer() do
      :wal -> SpoolHealth.healthy?(:disk) and SpoolHealth.healthy?(:upload)
      :mem -> SpoolHealth.healthy?(:upload)
    end
  end

  @spec spool_consumer_mode?() :: boolean()
  def spool_consumer_mode?, do: spool_mode() in [:consumer, :both]

  @doc """
  Whether spool health should gate this node's own healthcheck. Only
  `:producer`-only mode gates on it — that's the only mode where a failing
  spool has no working fallback (see `ingest_logs/4`); `:both` still falls
  back to direct backend dispatch on spool failure, so it shouldn't be
  pulled out of rotation for it.
  """
  @spec spool_healthcheck_ok?() :: boolean()
  def spool_healthcheck_ok? do
    spool_mode() != :producer or spool_write_healthy?()
  end

  @doc """
  Which backend the node's spool `DurableBuffer` instance commits
  through — `:wal` (`Backends.RotatingWal`, local-disk-durable, wrapping
  `Backends.Cloud`, default) or `:mem` (`Backends.Cloud`, straight to
  cloud storage, never durable locally at all). Set via
  `SPOOL_BUFFER`/`:logflare, :spool, :buffer`.
  """
  @spec spool_buffer() :: :wal | :mem
  def spool_buffer,
    do: :logflare |> Application.get_env(:spool, []) |> Keyword.get(:buffer, :wal)

  @doc """
  Whether a spoolable event should block until its batch is actually
  committed, rather than just until it's durable in the buffer. Only
  meaningful in `:mem` buffer mode — `:wal` mode always blocks on the
  local fsync tier, since that's the only durability guarantee it has to
  give. Set via `SPOOL_BLOCKING`/`:logflare, :spool, :blocking` (default
  off).
  """
  @spec spool_blocking_mode?() :: boolean()
  def spool_blocking_mode?,
    do: :logflare |> Application.get_env(:spool, []) |> Keyword.get(:blocking, false)

  defp spool_mode,
    do: :logflare |> Application.get_env(:spool, []) |> Keyword.get(:mode, :disable)

  defp force_spooling?,
    do: :logflare |> Application.get_env(:spool, []) |> Keyword.get(:force_spooling, false)

  @broadcast_rate_ceiling 2

  defp maybe_broadcast_and_route(source, log_events) do
    if log_events != [] do
      RateSampler.bump(source.token, length(log_events))

      if RateSampler.rate(source.token) < @broadcast_rate_ceiling do
        Source.ChannelTopics.broadcast_new(log_events)
      end
    end

    SourceRouter.route(log_events, source)
  end

  defp dispatch_to_backends(_source, _backend, []), do: :ok

  defp dispatch_to_backends(source, %Backend{} = backend, log_events) do
    dispatch_to_default_backend(source, backend, log_events)
  end

  defp dispatch_to_backends(source, nil, log_events) do
    with {:ok, backends} <- fetch_dispatch_backends(source) do
      dispatch_to_configured_backends(source, backends, log_events)
    end
  end

  defp dispatch_to_configured_backends(source, backends, log_events) do
    system_backend = SystemBackend.lookup_system_default_backend(source)

    case Sources.get_directive_path(source, Sources.only_default_backends_directive()) do
      nil ->
        dispatch_to_all([system_backend | backends], source, log_events)

      path ->
        {flagged, unflagged} = Enum.split_with(log_events, &Sources.directive_set?(path, &1))
        default_backends = Enum.filter(backends, & &1.default_ingest?)

        case dispatch_to_all([system_backend | default_backends], source, flagged) do
          {:error, _} = error -> error
          status -> dispatch_to_all([system_backend | backends], source, unflagged, status)
        end
    end
  end

  # Only a failed system handoff stops dispatch. Carry partial delivery through
  # both directive groups so the spool caller can retry after all copies run.
  defp dispatch_to_all(backends, source, log_events, status \\ :ok)
  defp dispatch_to_all(_backends, _source, [], status), do: status

  defp dispatch_to_all([system_backend | backends], source, log_events, status) do
    with :ok <- dispatch_to_default_backend(source, system_backend, log_events) do
      dispatch_to_attached(backends, source, log_events, status)
    end
  end

  defp dispatch_to_attached(backends, source, log_events, status) do
    Enum.reduce(backends, status, fn backend, result ->
      case dispatch_to_default_backend(source, backend, log_events) do
        :ok -> result
        {:error, _} -> :partial
      end
    end)
  end

  @spec dispatch_to_default_backend(
          source :: Source.t(),
          backend :: Backend.t() | nil,
          log_events :: [LogEvent.t()]
        ) :: :ok | {:error, :not_initialized}
  defp dispatch_to_default_backend(source, backend, log_events) do
    queue_key = ingest_queue_key(source, backend)
    backend_type = if backend, do: backend.type, else: SingleTenant.backend_type()

    telemetry_metadata = %{backend_type: backend_type}

    :telemetry.span([:logflare, :backends, :ingest, :dispatch], telemetry_metadata, fn ->
      log_events =
        if backend, do: maybe_pre_ingest(source, backend, log_events), else: log_events

      result = IngestEventQueue.add_to_table(queue_key, log_events)

      :telemetry.execute(
        [:logflare, :backends, :ingest, :dispatch],
        %{count: length(log_events)},
        %{backend_type: backend_type}
      )

      {result, telemetry_metadata}
    end)
  end

  defp maybe_pre_ingest(source, backend, events) do
    mod = Adaptor.get_adaptor(backend)

    if Adaptor.exports?(mod, :pre_ingest, 3) do
      mod.pre_ingest(source, backend, events)
    else
      events
    end
  end

  @doc """
  Registers a unique source-related process on the source registry. Unique.
  For internal use only, should not be called outside of the `Logflare` namespace.

  ### Example
  iex> Backends.via_source(source,  __MODULE__, backend.id)
  iex> Backends.via_source(source, :buffer)
  """
  @spec via_source(Source.t() | non_neg_integer(), term()) :: {:via, module(), term()}
  @spec via_source(
          Source.t() | non_neg_integer(),
          module(),
          Backend.t() | non_neg_integer() | nil
        ) ::
          {:via, module(), term()}
  def via_source(%Source{id: sid}, mod, backend), do: via_source(sid, mod, backend)
  def via_source(source, mod, %Backend{id: bid}), do: via_source(source, mod, bid)
  def via_source(source_id, mod, backend_id), do: via_source(source_id, {mod, backend_id})

  def via_source(%Source{id: id}, process_id), do: via_source(id, process_id)

  def via_source(id, process_id) when is_number(id) do
    {:via, Registry, {SourceRegistry, {id, process_id}}}
  end

  @doc """
  Registers a unique backend-related process on the backend registry.
  """
  @spec via_backend(Backend.t() | non_neg_integer(), module()) :: {:via, module(), term()}
  def via_backend(%Backend{id: id}, mod), do: via_backend(id, mod)

  def via_backend(backend_id, mod) when is_number(backend_id) do
    {:via, Registry, {BackendRegistry, {mod, backend_id}}}
  end

  @doc """
  Like `via_backend/2` but adds a `label` dimension to the registry key. `nil` reuses the
  `via_backend/2` key, so legacy/unlabeled callers are unchanged.
  """
  @spec via_backend(Backend.t() | non_neg_integer(), module(), String.t() | nil) ::
          {:via, module(), term()}
  def via_backend(%Backend{id: id}, mod, label), do: via_backend(id, mod, label)

  def via_backend(backend_id, mod, nil), do: via_backend(backend_id, mod)

  def via_backend(backend_id, mod, label) when is_non_negative_integer(backend_id) do
    {:via, Registry, {BackendRegistry, {mod, backend_id, label}}}
  end

  @doc """
  drop in replacement for Source.Supervisor.lookup
  """
  def lookup(module, source_token) when is_atom(source_token) do
    source = Sources.Cache.get_source_by_token(source_token)
    lookup(module, source)
  end

  def lookup(module, %Source{} = source) do
    via_source(source, module)
    |> GenServer.whereis()
    |> case do
      pid when is_pid(pid) -> {:ok, pid}
      _ -> {:error, :not_started}
    end
  end

  @doc """
  Checks if the SourceSup for a given source is up and all its initial children are started.

  A `SourceSup` that is registered but still in its start returns `false`. See
  `Logflare.Backends.SourceSup.mark_ready/1`.
  """
  @spec source_sup_started?(Source.t() | non_neg_integer()) :: boolean()
  def source_sup_started?(%Source{id: id}), do: source_sup_started?(id)

  def source_sup_started?(id) when is_number(id) do
    match?([{_pid, :ready}], Registry.lookup(SourceRegistry, {id, SourceSup}))
  end

  @doc """
  Checks if the SourceSup for a given source is registered. It can still be in its start.

  Backend reconciliation uses this check. A child start or stop on a `SourceSup` in its start
  waits until its `init/1` returns. Thus a backend change during the start still reaches the
  `SourceSup`. Ingest must use `source_sup_started?/1`.
  """
  @spec source_sup_registered?(Source.t() | non_neg_integer()) :: boolean()
  def source_sup_registered?(%Source{id: id}), do: source_sup_registered?(id)

  def source_sup_registered?(id) when is_number(id) do
    Registry.lookup(SourceRegistry, {id, SourceSup}) != []
  end

  @doc """
  Starts the SourceSup of a source.

  Returns `{:error, :already_started}` when the SourceSup is already up.

  The start has two steps: `SourceSup.prefetch/1` warms the caches, then the `SourcesSup`
  partition starts the `SourceSup`. The caller waits for both steps for at most the
  `:source_sup_start_timeout` application environment value. The default is 30 seconds. After
  that time, the caller gets `{:error, :start_timeout}`. A blocked cache or partition can delay
  ingest, but it can not hold the callers forever. The partition still completes the start after
  the timeout.

  A failed start logs its reason, except for `:already_started` and `:not_found`.
  """
  @spec start_source_sup(Source.t()) ::
          :ok | {:error, :already_started | :not_found | :start_timeout | term()}
  def start_source_sup(%Source{} = source), do: do_start_source_sup(source.id, fn -> source end)

  @spec do_start_source_sup(pos_integer(), (-> Source.t() | nil | {:error, :database_unavailable})) ::
          :ok | {:error, :already_started | :not_found | :start_timeout | term()}
  defp do_start_source_sup(source_id, load_source) do
    timeout =
      Application.get_env(:logflare, :source_sup_start_timeout, @default_source_sup_start_timeout)

    task =
      Task.Supervisor.async_nolink(
        {:via, PartitionSupervisor, {Logflare.TaskSupervisors, source_id}},
        fn -> start_loaded_source_sup(load_source.()) end
      )

    case Task.yield(task, timeout) || Task.shutdown(task, :brutal_kill) do
      {:ok, result} ->
        result
        |> handle_start_child_result()
        |> log_start_failure(source_id)

      {:exit, reason} ->
        log_start_failure({:error, reason}, source_id)

      nil ->
        Logger.warning("SourceSup start timed out after #{timeout}ms", source_id: source_id)
        {:error, :start_timeout}
    end
  end

  defp start_loaded_source_sup(%Source{} = source) do
    with :ok <- prefetch_for_start(source, source_sup_started?(source)) do
      DynamicSupervisor.start_child(
        {:via, PartitionSupervisor, {SourcesSup, source.id}},
        SourceSup.child_spec(source)
      )
    end
  end

  defp start_loaded_source_sup(nil), do: :ignore
  defp start_loaded_source_sup({:error, :database_unavailable} = error), do: error

  defp prefetch_for_start(_source, true), do: :ok
  defp prefetch_for_start(source, false), do: SourceSup.prefetch(source)

  defp handle_start_child_result(result) do
    case result do
      {:ok, _pid} ->
        :ok

      :ignore ->
        {:error, :not_found}

      {:error, {:already_started = reason, _pid}} ->
        {:error, reason}

      {:error, {:shutdown, {:failed_to_start_child, _mod, {:already_started = reason, _pid}}}} ->
        {:error, reason}

      {:error, _reason} = error ->
        error
    end
  end

  defp log_start_failure({:error, reason} = error, source_id)
       when reason not in [:already_started, :not_found] do
    Logger.error("SourceSup start failed: #{inspect(reason)}", source_id: source_id)
    error
  end

  defp log_start_failure(result, _source_id), do: result

  @doc """
  Makes sure that the SourceSup of a source is up.

  Every ingest batch calls this function. When the SourceSup is down, the first caller for the
  source starts it. The other callers for that source wait for that start. Each caller gets the
  result of the same start. Thus the `SourcesSup` partition gets one `start_child` call per source.

  The start loads the source by id with `Sources.Cache.get_by_id_or_primary/1`. The lookup, the
  prefetch and the `start_child` call share the deadline of `start_source_sup/1`. So a stalled
  cache or primary read returns `{:error, :start_timeout}` to every caller.

  The function also takes a source id. Then the caller does not need its own lookup, which would
  run outside the deadline.

  A failed start returns `{:error, reason}`. It does not raise.
  """
  @spec ensure_source_sup_started(Source.t() | pos_integer()) ::
          :ok | {:error, :not_found | :start_timeout | term()}
  def ensure_source_sup_started(%Source{id: id}), do: ensure_source_sup_started(id)

  def ensure_source_sup_started(id) when is_integer(id) do
    if source_sup_started?(id) do
      :ok
    else
      SourceSupStarts
      |> Cachex.fetch(id, &start_source_sup_by_id/1)
      |> handle_source_sup_start()
    end
  end

  @spec start_source_sup_by_id(pos_integer()) :: {:ignore, :ok | {:error, term()}}
  defp start_source_sup_by_id(source_id) do
    {:ignore,
     do_start_source_sup(source_id, fn -> Sources.Cache.get_by_id_or_primary(source_id) end)}
  end

  defp handle_source_sup_start({:ignore, :ok}), do: :ok
  defp handle_source_sup_start({:ignore, {:error, :already_started}}), do: :ok
  defp handle_source_sup_start({:ignore, {:error, _reason} = error}), do: error
  defp handle_source_sup_start({:error, _reason} = error), do: error

  @doc """
  Stops a given SourceSup for a source. if not started, it will return an error tuple.
  """
  @spec stop_source_sup(Source.t()) :: :ok | {:error, :not_started}
  def stop_source_sup(%Source{} = source) do
    with [{pid, _}] <- Registry.lookup(SourceRegistry, {source.id, SourceSup}),
         :ok <-
           DynamicSupervisor.terminate_child(
             {:via, PartitionSupervisor, {SourcesSup, source.id}},
             pid
           ) do
      :ok
    else
      _ -> {:error, :not_started}
    end
  end

  @doc """
  Restarts a SourceSup of a given source.
  """
  @spec restart_source_sup(Source.t()) ::
          :ok | {:error, :already_started | :not_started | :not_found | :start_timeout | term()}
  def restart_source_sup(%Source{} = source) do
    with :ok <- stop_source_sup(source),
         :ok <- start_source_sup(source) do
      :ok
    end
  end

  @doc """
  Starts a consolidated pipeline for a backend if it supports consolidated ingestion.
  """
  @spec maybe_start_consolidated_pipeline(Backend.t()) :: :ok
  def maybe_start_consolidated_pipeline(%Backend{} = backend) do
    if Adaptor.consolidated_ingest?(backend) do
      case ConsolidatedSup.start_pipeline(backend) do
        {:ok, _pid} ->
          Logger.info("Started consolidated pipeline", backend_id: backend.id)

        {:error, {:already_started, _pid}} ->
          :ok

        {:error, reason} ->
          Logger.warning("Failed to start consolidated pipeline: #{inspect(reason)}",
            backend_id: backend.id
          )
      end
    end

    :ok
  end

  @spec consolidated_pipeline_change(Backend.t(), Backend.t(), boolean()) ::
          :restart | :replace | :keep
  defp consolidated_pipeline_change(backend, updated, default_ingest_modified?) do
    pipeline_keys = Adaptor.pipeline_config_keys(updated)
    runtime_keys = Adaptor.runtime_config_keys(updated)
    changes = changed_config_keys(backend, updated)
    other_changes = Enum.reject(changes, &(&1 in pipeline_keys or &1 in runtime_keys))

    cond do
      default_ingest_modified? or other_changes != [] or changes == [] -> :restart
      Enum.any?(changes, &(&1 in pipeline_keys)) -> :replace
      true -> :keep
    end
  end

  @spec apply_pipeline_change(Backend.t(), :start | :restart | :replace | :keep) :: :ok
  defp apply_pipeline_change(backend, :start), do: maybe_start_consolidated_pipeline(backend)
  defp apply_pipeline_change(backend, :restart), do: maybe_restart_consolidated_pipeline(backend)

  defp apply_pipeline_change(backend, :replace) do
    _ = replace_pipelines_after_delay(backend.id)
    :ok
  end

  defp apply_pipeline_change(_backend, :keep), do: :ok

  @doc false
  @spec replace_pipelines_after_delay(pos_integer()) :: :ok | {:error, term()}
  def replace_pipelines_after_delay(backend_id) when is_integer(backend_id) do
    Process.sleep(pipeline_swap_delay_ms())
    replace_pipelines_with_latest(backend_id)
  end

  @doc false
  @spec replace_pipelines_with_latest(integer()) :: :ok | {:error, term()}
  def replace_pipelines_with_latest(backend_id) when is_integer(backend_id) do
    case get_backend(backend_id) do
      nil -> :ok
      backend -> Adaptor.replace_pipelines(backend)
    end
  end

  @doc false
  @spec pipeline_swap_delay_ms() :: non_neg_integer()
  def pipeline_swap_delay_ms, do: :rand.uniform(@max_pipeline_swap_delay_ms + 1) - 1

  @spec changed_config_keys(Backend.t(), Backend.t()) :: [atom()]
  defp changed_config_keys(%Backend{config: before}, %Backend{config: after_update}) do
    (Map.keys(before) ++ Map.keys(after_update))
    |> Enum.uniq()
    |> Enum.reject(&(Map.get(before, &1) == Map.get(after_update, &1)))
  end

  @doc """
  Restarts a consolidated pipeline for a backend if it supports consolidated ingestion.
  """
  @spec maybe_restart_consolidated_pipeline(Backend.t()) :: :ok
  def maybe_restart_consolidated_pipeline(%Backend{} = backend) do
    if Adaptor.consolidated_ingest?(backend) do
      ConsolidatedSup.stop_pipeline(backend)
      maybe_start_consolidated_pipeline(backend)
    end

    :ok
  end

  @doc """
  Uses the buffers cache in `PubSubRates.Cache` to determine if a source's pending buffer
  is full on this node. All queues must be at capacity for consolidated backends,
  or over the limit for per-source backends.

  For sources with `default_ingest_backend_enabled? = true`, returns true if the system
  default backend buffer is full or the buffer of any `default_ingest?` backend among
  `list_dispatch_backends/1` is full. That covers both explicitly linked backends flagged
  `default_ingest?` and the account default ingest backends the source receives without a
  link. A consolidated backend is checked against its shared `{:consolidated, backend_id}`
  buffer and `IngestEventQueue.max_consolidated_queue_size/0`; any other backend against
  its per-source buffer and `max_buffer_queue_len/0`. Backends not flagged
  `default_ingest?` are ignored.

  For other sources, only the system default backend buffer is checked.
  """
  @spec cached_local_pending_buffer_full?(Source.t()) :: boolean()
  def cached_local_pending_buffer_full?(%Source{default_ingest_backend_enabled?: true} = source) do
    buffer_full_for_queue?(system_default_ingest_queue_key(source)) or
      source
      |> list_dispatch_backends()
      |> Enum.filter(& &1.default_ingest?)
      |> Enum.any?(&buffer_full_for_queue?(ingest_queue_key(source, &1)))
  end

  def cached_local_pending_buffer_full?(%Source{} = source) do
    source
    |> system_default_ingest_queue_key()
    |> buffer_full_for_queue?()
  end

  @spec buffer_full_for_queue?(ingest_queue_key()) :: boolean()
  defp buffer_full_for_queue?({:consolidated, backend_id}) do
    limit = IngestEventQueue.max_consolidated_queue_size()

    :consolidated
    |> PubSubRates.Cache.get_local_buffer(backend_id)
    |> all_queues_full?(&(&1 >= limit))
  end

  defp buffer_full_for_queue?({source_id, backend_id}) do
    source_id
    |> PubSubRates.Cache.get_local_buffer(backend_id)
    |> all_queues_full?(&(&1 > @max_pending_buffer_len_per_queue))
  end

  defp all_queues_full?(%{queues: [_ | _] = queues}, full?),
    do: Enum.all?(queues, fn {_key, count} -> full?.(count) end)

  defp all_queues_full?(_buffer, _full?), do: false

  @doc """
  Returns true if ANY of a source's ingest queues on this node currently exceeds its limit:
  the system default queue plus every backend in `list_dispatch_backends/1`, regardless of
  `default_ingest?` flags. A consolidated backend is checked through its shared
  `{:consolidated, backend_id}` queues against
  `IngestEventQueue.max_consolidated_queue_size/0`; any other backend through its
  per-source queues against `max_buffer_queue_len/0`. Unlike
  `cached_local_pending_buffer_full?/1` (scoped to the system default and `default_ingest?`
  backends for the HTTP 429 gate), this reads live `IngestEventQueue` sizes directly rather
  than a separately-cadenced cache, matching `QueueJanitor`'s own `get_table_size/1`-based
  overflow check. When the source is not cached, only its explicitly linked backends are
  checked.
  """
  @spec any_ingest_queue_over_limit?(pos_integer()) :: boolean()
  def any_ingest_queue_over_limit?(source_id) when is_pos_integer(source_id) do
    case backlog_queue_keys(source_id) do
      {:ok, queue_keys} -> Enum.any?(queue_keys, &any_queue_over_limit?/1)
      {:error, :database_unavailable} -> false
    end
  end

  defp backlog_queue_keys(source_id) do
    case Sources.Cache.get_by_id(source_id) do
      %Source{} = source -> cached_source_backlog_queue_keys(source)
      nil -> uncached_source_backlog_queue_keys(source_id)
      {:error, :database_unavailable} = error -> error
    end
  end

  defp cached_source_backlog_queue_keys(%Source{} = source) do
    with {:ok, backends} <- fetch_dispatch_backends(source) do
      backend_queue_keys = Enum.map(backends, &ingest_queue_key(source, &1))
      {:ok, [system_default_ingest_queue_key(source) | backend_queue_keys]}
    end
  end

  defp uncached_source_backlog_queue_keys(source_id) do
    case __MODULE__.Cache.list_backends(source_id: source_id) do
      backends when is_list(backends) ->
        backend_queue_keys = Enum.map(backends, &ingest_queue_key(%Source{id: source_id}, &1))

        system_queue_keys =
          if SingleTenant.clickhouse_backend?(), do: [], else: [{source_id, nil}]

        {:ok, system_queue_keys ++ backend_queue_keys}

      {:error, :database_unavailable} = error ->
        error
    end
  end

  defp any_queue_over_limit?({:consolidated, _backend_id} = queue_key),
    do: any_queue_over?(queue_key, IngestEventQueue.max_consolidated_queue_size())

  defp any_queue_over_limit?(queue_key), do: any_queue_over?(queue_key, max_buffer_queue_len())

  defp any_queue_over?(queues_key, limit) do
    queues_key
    |> IngestEventQueue.list_queues()
    |> Enum.any?(&queue_over_limit?(&1, limit))
  end

  defp queue_over_limit?(table_key, limit) do
    case IngestEventQueue.get_table_size(table_key) do
      size when is_integer(size) -> size > limit
      _ -> false
    end
  end

  @doc """
  Caches total buffer len. Includes ingested events that are awaiting cleanup.
  """
  @spec cache_local_buffer_lens(queue_owner(), non_neg_integer() | nil) ::
          {:ok,
           %{
             len: non_neg_integer(),
             queues: [{tuple(), non_neg_integer()}]
           }}
  def cache_local_buffer_lens(queue_owner, backend_id \\ nil) do
    queues = IngestEventQueue.list_counts({queue_owner, backend_id})

    len = for({_k, v} <- queues, do: v) |> Enum.sum()

    stats = %{len: len, queues: queues}
    payload = %{Node.self() => stats}
    PubSubRates.Cache.cache_buffers(queue_owner, backend_id, payload)
    {:ok, stats}
  end

  @doc """
  Get local pending buffer len of a source/backend combination.
  """
  @spec cached_local_pending_buffer_len(queue_owner(), non_neg_integer() | nil) :: map()
  def cached_local_pending_buffer_len(queue_owner, backend_id \\ nil)
      when is_integer(queue_owner) or queue_owner == :consolidated do
    PubSubRates.Cache.get_local_buffer(queue_owner, backend_id)
  end

  @doc """
  Retrieves cluster-wide pending buffer size stored in cache for a given backend/source combination.
  """
  @spec cached_pending_buffer_len(Source.t(), Backend.t() | nil) :: non_neg_integer()
  def cached_pending_buffer_len(%Source{} = source, backend \\ nil) do
    {queue_owner, backend_id} =
      if backend,
        do: ingest_queue_key(source, backend),
        else: system_default_ingest_queue_key(source)

    PubSubRates.Cache.get_cluster_buffers(queue_owner, backend_id)
  end

  @doc """
  Lists the latest recent logs of all caches across the cluster.
  Performs a check to ensure that the cache is started. If not started yet globally, it will start the cache locally.
  """
  @spec list_recent_logs(Source.t()) :: [LogEvent.t()]
  def list_recent_logs(%Source{} = source) do
    nodes = Cluster.Utils.node_list_all()

    :erpc.multicall(nodes, __MODULE__, :list_recent_logs_local, [source.id], 5_000)
    |> Enum.map(fn
      {:ok, result} when is_list(result) -> result
      _ -> []
    end)
    |> List.flatten()
    |> Enum.sort_by(& &1.body["timestamp"], &<=/2)
    |> Enum.take(-100)
  end

  def fetch_latest_timestamp(%Source{} = source) do
    Counters.get_source_changed_at_unix_ms(source.token)
  end

  @doc """
  Lists latest recent logs of only the local cache.

  For consolidated backends, returns an empty list since filtering by source
  in a consolidated queue would require scanning all events and is expensive.
  """
  @spec list_recent_logs_local(Source.t() | pos_integer()) :: [LogEvent.t()]
  @spec list_recent_logs_local(Source.t() | pos_integer(), n :: number()) :: [LogEvent.t()]
  @spec list_recent_logs_local(Source.t(), Backend.t()) :: [LogEvent.t()]
  def list_recent_logs_local(source, n \\ 100)

  def list_recent_logs_local(%Source{id: id}, n) when is_number(n),
    do: list_recent_logs_local(id, n)

  def list_recent_logs_local(%Source{} = source, %Backend{} = backend) do
    if Adaptor.consolidated_ingest?(backend) do
      []
    else
      list_recent_logs_local(source)
    end
  end

  def list_recent_logs_local(source_id, n) when is_integer(source_id) and is_number(n) do
    {:ok, events} = IngestEventQueue.fetch_events({source_id, nil}, n)

    events
    |> Enum.sort_by(& &1.body["timestamp"], &<=/2)
    |> Enum.take(-n)
  end

  @doc "Resolves the count of a single-shard pipeline using only node-local activity."
  @spec resolve_idle_count(
          %{pipeline_count: 0 | 1},
          non_neg_integer(),
          integer() | nil,
          non_neg_integer()
        ) :: 0 | 1
  def resolve_idle_count(%{pipeline_count: count}, pending, last_active_ms, idle_ms) do
    cond do
      pending > 0 -> 1
      count == 0 -> 0
      is_nil(last_active_ms) -> 1
      System.monotonic_time(:millisecond) - last_active_ms >= idle_ms -> 0
      true -> 1
    end
  end

  @doc """
  Pipeline count resolution logic, for DynamicPipeline, shared across BigQuery and ClickHouse.
  """
  @spec handle_resolve_count(
          %{
            pipeline_count: non_neg_integer(),
            max_pipelines: non_neg_integer(),
            last_count_increase: NaiveDateTime.t() | nil,
            last_count_decrease: NaiveDateTime.t() | nil
          },
          [
            {
              {pos_integer(), pos_integer() | nil, reference() | nil},
              non_neg_integer()
            }
          ],
          non_neg_integer()
        ) :: non_neg_integer()
  def handle_resolve_count(state, lens, avg_rate) do
    startup_size =
      Enum.find_value(lens, 0, fn
        {{_sid, _bid, nil}, val} -> val
        _ -> false
      end)

    lens_no_startup =
      Enum.filter(lens, fn
        {{_sid, _bid, nil}, _val} -> false
        _ -> true
      end)

    lens_no_startup_values = Enum.map(lens_no_startup, fn {_, v} -> v end)
    len = Enum.map(lens, fn {_, v} -> v end) |> Enum.sum()

    last_decr = state.last_count_decrease || NaiveDateTime.utc_now()
    sec_since_last_decr = NaiveDateTime.diff(NaiveDateTime.utc_now(), last_decr)

    any_above_threshold? = Enum.any?(lens_no_startup_values, &(&1 >= 500))

    cond do
      # max out pipelines, overflow risk
      startup_size > 0 ->
        state.pipeline_count + ceil(startup_size / 500)

      any_above_threshold? and len > 0 ->
        state.pipeline_count + ceil(len / 500)

      # gradual decrease
      Enum.all?(lens_no_startup_values, &(&1 < 50)) and len < 500 and state.pipeline_count > 1 and
          (sec_since_last_decr > 60 or state.last_count_decrease == nil) ->
        state.pipeline_count - 1

      len == 0 and avg_rate == 0 and
        state.pipeline_count == 1 and
          (sec_since_last_decr > 60 * 5 or state.last_count_decrease == nil) ->
        # scale to zero only if no items for > 5m
        0

      true ->
        state.pipeline_count
    end
  end

  defp emit_ingest_telemetry(tally, source) do
    for {reason, count} <- tally do
      :telemetry.execute(
        [:logflare, :logs, :ingest_logs, reason],
        %{count: count},
        %{source_id: source.id, source_token: source.token}
      )
    end
  end
end
