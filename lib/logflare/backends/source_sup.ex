defmodule Logflare.Backends.SourceSup do
  @moduledoc false
  use Supervisor

  import Logflare.Utils.Guards, only: [is_non_empty_binary: 1]

  require Logger

  alias Logflare.Backends.Backend
  alias Logflare.Backends.SourceRegistry
  alias Logflare.Backends.SourceSupWorker
  alias Logflare.Backends
  alias Logflare.Sources.Source
  alias Logflare.User
  alias Logflare.Users
  alias Logflare.Billing
  alias Logflare.Sources.Source.RateCounterServer
  alias Logflare.Sources.Source.EmailNotificationServer
  alias Logflare.Sources.Source.TextNotificationServer
  alias Logflare.Sources.Source.WebhookNotificationServer
  alias Logflare.Sources.Source.SlackHookServer
  alias Logflare.Sources.Source.BillingWriter
  alias Logflare.Backends.RecentInsertsCacher
  alias Logflare.Rules
  alias Logflare.Rules.Rule
  alias Logflare.SourceSchemas
  alias Logflare.Sources
  alias Logflare.Backends.AdaptorSupervisor

  @doc """
  Returns the child spec for the supervision tree of a source.

  The start arguments hold only the source id. A source with many rules is about 1 MB. The
  `SourcesSup` partition copies the start arguments into each `start_child` message. The
  partition also keeps them in its state. `init/1` loads the source and its rules from the cache.
  """
  @spec child_spec(Source.t() | pos_integer()) :: Supervisor.child_spec()
  def child_spec(%Source{id: id}), do: child_spec(id)

  def child_spec(source_id) when is_integer(source_id) do
    %{
      id: {__MODULE__, source_id},
      start: {__MODULE__, :start_link, [source_id]},
      restart: :transient
    }
  end

  @spec start_link(pos_integer()) :: Supervisor.on_start()
  def start_link(source_id) when is_integer(source_id) do
    Supervisor.start_link(__MODULE__, source_id, name: Backends.via_source(source_id, __MODULE__))
  end

  @doc """
  Warms cache-backed reads performed while a SourceSup and its initial children start.

  `DynamicSupervisor.start_child/2` runs the child initialization in the new SourceSup process,
  but the `SourcesSup` partition waits synchronously for the initial supervision tree to start.
  On a cold cache, a Postgres fallback therefore prevents that partition from starting any other
  source until the lookup returns.

  Calling this first moves those misses to the caller. `init/1` remains unchanged so automatic
  crash restarts still resolve configuration through the caches and pick up changes.

  Cache warmers do not make this redundant: they are capped, run asynchronously, and are
  registered `required: false`.
  """
  @spec prefetch(Source.t()) :: :ok | {:error, :database_unavailable | :user_not_found}
  def prefetch(%Source{} = source) do
    with cached when cached != {:error, :database_unavailable} <-
           Sources.Cache.get_by_id(source.id),
         rules when is_list(rules) <- Rules.Cache.rules_tree_by_source_id(source.id),
         {:ok, _plan, [default_backend | backends], rule_backends} <- load_ingest_config(source) do
      backends = Enum.reject(backends ++ rule_backends, & &1.consolidated_ingest?)

      if Enum.any?([default_backend | backends], &match?(%Backend{type: :bigquery}, &1)) do
        prefetch_schema(source.id)
      else
        :ok
      end
    end
  end

  defp prefetch_schema(source_id) do
    case SourceSchemas.Cache.get_source_schema_by(source_id: source_id) do
      {:error, :database_unavailable} = error -> error
      _schema -> :ok
    end
  end

  @doc """
  Loads the source and starts its children. Returns `:ignore` when the source does not exist.

  The cache can hold `nil` for a source that exists. The children read the source from the same
  cache entry. Thus `init/1` uses `Sources.Cache.get_by_id_or_primary/1`, which reads the primary
  database on a cached `nil` and repairs the entry.
  """
  def init(source_id) do
    with %Source{} = source <- Sources.Cache.get_by_id_or_primary(source_id),
         {:ok, plan, backends, rule_backends} <- load_ingest_config(source) do
      init_children(source, plan, backends, rule_backends)
    else
      nil -> :ignore
      {:error, reason} -> exit(reason)
    end
  end

  defp load_ingest_config(source) do
    with backends when is_list(backends) <- Backends.Cache.list_backends(source_id: source.id),
         rule_backends when is_list(rule_backends) <-
           Backends.Cache.list_backends(rules_source_id: source.id),
         %User{} = user <- Users.Cache.get(source.user_id),
         %Billing.Plan{} = plan <- Billing.Cache.get_plan_by_user(user) do
      {:ok, plan, [Backends.get_default_backend(user) | backends], rule_backends}
    else
      nil -> {:error, :user_not_found}
      {:error, :database_unavailable} = error -> error
    end
  end

  defp init_children(source, plan, backends, rule_backends) do
    # A malformed legacy rule must not prevent the source itself from starting.
    # The router confirms the failure against the primary when the rule matches.
    rule_backends =
      for backend <- rule_backends, rule_configured?(backend) do
        %{backend | register_for_ingest: false}
      end

    specs =
      backends
      |> Enum.concat(rule_backends)
      |> Enum.reject(&is_nil/1)
      |> Enum.reject(& &1.consolidated_ingest?)
      |> Enum.map(&Backend.child_spec(source, &1))
      |> Enum.uniq()

    children =
      [
        {RateCounterServer, [source: source]},
        {RecentInsertsCacher, [source: source]},
        {EmailNotificationServer, [source: source]},
        {TextNotificationServer, [source: source, plan: plan]},
        {WebhookNotificationServer, [source: source]},
        {SlackHookServer, [source: source]},
        {BillingWriter, [source: source]}
      ] ++
        if(Application.get_env(:logflare, :env) != :test,
          do: [{SourceSupWorker, [source: source]}],
          else: []
        ) ++ specs ++ [ready_marker_spec(source.id)]

    Supervisor.init(children, strategy: :one_for_one)
  end

  defp ready_marker_spec(source_id) do
    Supervisor.child_spec(%{id: :ready_marker, start: {__MODULE__, :mark_ready, [source_id]}},
      restart: :temporary
    )
  end

  @doc """
  Sets the `SourceRegistry` value of the `SourceSup` to `:ready`.

  `Supervisor.start_link/3` registers the name before the children start. So a registered
  `SourceSup` can still be in its start. The `SourceSup` calls this function as the start of its
  last child. The supervisor process runs child starts in order, so all other children are up
  then. The function returns `:ignore`, so it starts no process.
  """
  @spec mark_ready(pos_integer()) :: :ignore
  def mark_ready(source_id) do
    {:ready, _old} =
      Registry.update_value(SourceRegistry, {source_id, __MODULE__}, fn _ -> :ready end)

    :ignore
  end

  @doc """
  Checks if a rule child is started for a given source/rule.
  Must be a backend rule.
  """
  @spec rule_child_started?(Rule.t()) :: boolean()
  def rule_child_started?(%Rule{backend_id: backend_id, source_id: source_id})
      when backend_id != nil,
      do: backend_child_started?(backend_id, source_id)

  @doc """
  Checks if a given backend associated with source is started.
  """
  @spec backend_child_started?(non_neg_integer(), non_neg_integer()) :: boolean()
  def backend_child_started?(backend_id, source_id) do
    via = Backends.via_source(source_id, AdaptorSupervisor, backend_id)

    if GenServer.whereis(via) do
      true
    else
      false
    end
  end

  @doc """
  Wrapper calling `start_backend_child_by_id/2` with backend and source ids
  associated with given rule
  """
  @spec start_rule_child(Rule.t()) :: Supervisor.on_start_child() | :noop
  def start_rule_child(%Rule{} = rule),
    do: start_backend_child_by_id(rule.backend_id, rule.source_id)

  @doc """
  Starts a rule-only child using already resolved metadata. A primary read may
  have found a destination that the replica-backed cache still reports missing.
  """
  @spec start_rule_child(Source.t(), Backend.t()) :: Supervisor.on_start_child() | :noop
  def start_rule_child(%Source{}, %Backend{consolidated_ingest?: true}), do: :noop

  def start_rule_child(%Source{} = source, %Backend{} = backend) do
    if rule_configured?(backend) do
      start_child(source, %{backend | register_for_ingest: false})
    else
      {:error, :invalid_backend_config}
    end
  end

  defp rule_configured?(%Backend{type: :bigquery, config: config}) do
    match?(
      %{project_id: project, dataset_id: dataset}
      when is_non_empty_binary(project) and is_non_empty_binary(dataset),
      config
    )
  end

  defp rule_configured?(%Backend{}), do: true

  @doc """
  Starts a backend child spec for the given backend id and source id.
  This backend will not be registered for ingest dispatching.

  This allows for zero-downtime ingestion, as we don't restart the SourceSup supervision tree.
  """
  @spec start_backend_child_by_id(non_neg_integer(), non_neg_integer()) ::
          Supervisor.on_start_child() | :noop
  def start_backend_child_by_id(backend_id, source_id) do
    case {Backends.Cache.get_backend(backend_id), Sources.Cache.get_by_id(source_id)} do
      {%Backend{} = backend, %Source{} = source} ->
        start_rule_child(source, backend)

      {{:error, :database_unavailable} = error, _} ->
        error

      {_, {:error, :database_unavailable} = error} ->
        error

      {backend, source} ->
        missing =
          for({name, nil} <- [backend: backend, source: source], do: name)
          |> Enum.join(" and ")

        Logger.warning("Cannot start rule backend child: #{missing} not found",
          backend_id: backend_id,
          source_id: source_id
        )

        :noop
    end
  end

  @doc """
  Starts a given backend-souce combination when SourceSup is already running.
  This allows for zero-downtime ingestion, as we don't restart the SourceSup supervision tree.

  Consolidated backends are excluded.
  """
  @spec start_backend_child(Source.t(), Backend.t()) :: Supervisor.on_start_child() | :noop
  def start_backend_child(%Source{}, %Backend{consolidated_ingest?: true}), do: :noop

  def start_backend_child(%Source{} = source, %Backend{} = backend) do
    with %Source{} = current <- Sources.Cache.get_by_id(source.id) do
      start_child(current, backend)
    else
      nil -> :noop
      {:error, :database_unavailable} = error -> error
    end
  end

  defp start_child(source, backend) do
    via = Backends.via_source(source, __MODULE__)
    Supervisor.start_child(via, Backend.child_spec(source, backend))
  end

  @doc """
  Returns whether the source's `SourceSup` runs on this node with a child for the
  backend that has the type and config of `backend`. Returns `false` when the
  `SourceSup` exits while it is checked, e.g. because it is being restarted.
  """
  @spec backend_child_current?(Source.t(), Backend.t()) :: boolean()
  def backend_child_current?(%Source{} = source, %Backend{} = backend) do
    with pid when is_pid(pid) <- GenServer.whereis(Backends.via_source(source, __MODULE__)),
         child_id when child_id != nil <- find_backend_child_id(pid, backend.id),
         {:ok, %{start: {_mod, _fun, [{_source, running}]}}} <-
           :supervisor.get_childspec(pid, child_id) do
      Map.take(running, [:type, :config]) == Map.take(backend, [:type, :config])
    else
      _no_child -> false
    end
  catch
    :exit, _reason -> false
  end

  @doc """
  Stops a given backend child on SourceSup that is associated with the given Rule.
  """
  @spec stop_rule_child(Rule.t()) :: :ok | {:error, :not_found}
  def stop_rule_child(%Rule{backend_id: backend_id, source_id: source_id}) do
    case Sources.Cache.get_by_id(source_id) do
      %Source{} = source -> stop_backend_child(source, backend_id)
      nil -> {:error, :not_found}
    end
  end

  @doc """
  Stops a backend child based on a provide source-backend combination.
  """
  @spec stop_backend_child(Source.t(), Backend.t()) :: :ok | {:error, :not_found}
  def stop_backend_child(%Source{} = source, %Backend{id: id}), do: stop_backend_child(source, id)

  def stop_backend_child(%Source{} = source, backend_id) when backend_id != nil do
    via = Backends.via_source(source, __MODULE__)

    if found_id = find_backend_child_id(via, backend_id) do
      Supervisor.terminate_child(via, found_id)
      Supervisor.delete_child(via, found_id)
      :ok
    else
      {:error, :not_found}
    end
  end

  @spec find_backend_child_id(Supervisor.supervisor(), pos_integer()) :: term() | nil
  defp find_backend_child_id(via, backend_id) do
    via
    |> Supervisor.which_children()
    |> Enum.find_value(fn
      {{_mod, _source_id, ^backend_id} = child_id, _pid, _type, _sup} -> child_id
      _child -> nil
    end)
  end
end
