defmodule Logflare.Endpoints.ResultsCache do
  @moduledoc """
  Handles the Endpoint query results caching logic.
  """

  import Logflare.Utils.Guards, only: [is_non_empty_binary: 1, is_pos_integer: 1]

  require Logger

  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.QueryError
  alias Logflare.Endpoints
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.Utils

  use GenServer, restart: :temporary

  @latest_version :latest
  @isolated_scope :endpoint_isolated_results

  defstruct query_tasks: [],
            waiting_callers: [],
            params: %{},
            opts: [],
            route: :legacy,
            label_definition: nil,
            cached_result: nil,
            cache_name: nil,
            draining?: false,
            shutdown_timer: nil,
            refresh_timer: nil,
            endpoint_query_id: nil,
            endpoint_query_token: nil,
            endpoint_version_number: nil,
            parsed_labels: %{}

  @type route ::
          :legacy
          | {:quarantine, pos_integer(), boolean()}
          | {:routed, {pos_integer(), String.t(), boolean()}}
  @type execution_route :: {route(), String.t() | nil}

  @type t :: %__MODULE__{
          endpoint_query_id: integer(),
          endpoint_query_token: String.t(),
          endpoint_version_number: integer() | nil,
          query_tasks: list(%Task{}),
          waiting_callers: [GenServer.from()],
          params: map(),
          opts: keyword(),
          route: route(),
          label_definition: String.t() | nil,
          cached_result: map() | nil,
          cache_name: tuple(),
          draining?: boolean(),
          shutdown_timer: reference() | nil,
          refresh_timer: reference() | nil,
          parsed_labels: map()
        }

  def start_link({query, params, opts}), do: start_link({query, params, opts, :legacy})

  def start_link({query, params, opts, route}) do
    GenServer.start_link(__MODULE__, {query, params, opts, route}, hibernate_after: 5_000)
  end

  @doc """
  Initiate a query. Times out at 30 seconds. BigQuery should also timeout at 25 seconds.
  We have a %GoogleApi.BigQuery.V2.Model.ErrorProto{} model but it's missing fields we see in error responses.
  """
  def query(cache) when is_pid(cache) do
    GenServer.call(cache, :query, 65_000)
  catch
    :exit, {:timeout, _call} ->
      Logger.warning("Endpoint query timeout")

      message = """
      Backend query timeout! Optimizing your query will help. Some tips:

      - `select` fewer columns. Only columns in the `select` statement are scanned.
      - Narrow the date range - e.g `where timestamp > timestamp_sub(current_timestamp, interval 1 hour)`.
      - Aggregate data. Analytics databases are designed to perform well when using aggregate functions.
      - Run the query again. This error could be intermittent.

      If you continue to see this error please contact support.
      """

      err = %{
        "code" => 504,
        "errors" => [],
        "message" => message,
        "status" => "TIMEOUT"
      }

      {:error, err}

    :exit, {reason, _call} when reason in [:noproc, :normal] ->
      {:error, :stale_cache}

    :exit, reason ->
      Logger.error("Endpoint query exited for an unknown reason", error_string: inspect(reason))

      err = %{
        "code" => 502,
        "errors" => [],
        "message" =>
          "Something went wrong! Unknown error. If this continues please contact support.",
        "status" => "UNKNOWN"
      }

      {:error, err}
  end

  @doc """
  Removes the cache from lookup, allowing pending foreground responses to finish before stopping.
  """
  @spec invalidate(pid()) :: {:ok, :stopped | :draining} | {:error, term()}
  def invalidate(cache) when is_pid(cache) do
    GenServer.call(cache, :invalidate)
  catch
    :exit, {:noproc, _call} -> {:ok, :stopped}
    :exit, {:normal, _call} -> {:ok, :stopped}
    :exit, reason -> {:error, reason}
  end

  @impl true
  def init({query, params, opts, route}) do
    cache_name = {:via, :syn, {scope, key}} = name(query, params, route, opts)

    case :syn.register(scope, key, self()) do
      :ok -> init_cache(query, params, opts, route, cache_name)
      {:error, :taken} -> :ignore
    end
  end

  @spec init_cache(EndpointQuery.t(), map(), keyword(), route(), {:via, :syn, {atom(), tuple()}}) ::
          {:ok, t()}
  defp init_cache(query, params, opts, route, cache_name) do
    {query_id, _} = endpoint_key = endpoint_cache_key(query)
    :syn.join(cache_scope(route, endpoint_key), endpoint_key, self())
    :syn.join(:core, {__MODULE__, query_id, :all_versions}, self())

    shutdown_timer = schedule_shutdown(query.cache_duration_seconds)

    refresh_timer =
      if disable_cache?(query),
        do: nil,
        else: schedule_refresh(query.proactive_requerying_seconds)

    opts =
      case route do
        {:quarantine, _backend_id, redact_pii} ->
          Keyword.put(opts, :redact_pii, redact_pii)

        _route ->
          opts
      end

    state =
      %__MODULE__{
        cache_name: cache_name,
        endpoint_query_id: query.id,
        endpoint_query_token: query.token,
        endpoint_version_number: query.version_number,
        params: params,
        opts: opts,
        route: route,
        label_definition: query.labels,
        shutdown_timer: shutdown_timer,
        refresh_timer: refresh_timer,
        parsed_labels: query.parsed_labels
      }

    {:ok, state}
  end

  @impl true
  def handle_call(:query, _from, %__MODULE__{draining?: true} = state),
    do: {:reply, {:error, :stale_cache}, state}

  def handle_call(:query, from, %__MODULE__{cached_result: nil} = state) do
    state = %{state | waiting_callers: [from | state.waiting_callers]}
    {:noreply, start_query(state)}
  end

  def handle_call(:query, _from, %__MODULE__{cached_result: cached_result} = state) do
    {:reply, {:ok, cached_result}, state}
  end

  def handle_call(:invalidate, _from, %__MODULE__{draining?: true} = state),
    do: {:reply, {:ok, :draining}, state}

  def handle_call(:invalidate, _from, state) do
    {:via, :syn, {scope, key}} = state.cache_name
    :ok = :syn.unregister(scope, key)

    leave_cache_groups(state)
    cancel_timer(state.refresh_timer)
    cancel_timer(state.shutdown_timer)

    state = %{
      state
      | draining?: true,
        cached_result: nil,
        refresh_timer: nil,
        shutdown_timer: nil
    }

    if state.waiting_callers == [] do
      {:stop, :normal, {:ok, :stopped}, state}
    else
      {:reply, {:ok, :draining}, state}
    end
  end

  @impl true
  def handle_info(:refresh, %__MODULE__{draining?: true} = state), do: {:noreply, state}
  def handle_info(:refresh, state), do: {:noreply, start_query(state)}

  def handle_info(:shutdown, %__MODULE__{cached_result: nil, waiting_callers: [_ | _]} = state),
    do: {:noreply, %{state | shutdown_timer: nil}}

  def handle_info(:shutdown, state) do
    Logger.debug("#{__MODULE__}: shutting down cache normally")
    {:stop, :normal, state}
  end

  def handle_info({ref, {:ok, results, query}}, state) when is_reference(ref) do
    state = complete_query(state, ref, {:ok, results})

    cancel_timer(state.refresh_timer)

    if state.draining? or disable_cache?(query) or is_nil(state.shutdown_timer) do
      {:stop, :normal, state}
    else
      refresh_timer = schedule_refresh(query.proactive_requerying_seconds)
      {:noreply, %{state | cached_result: results, refresh_timer: refresh_timer}}
    end
  end

  def handle_info(
        {ref,
         {:error, %QueryError{raw_error: {:missing_clickhouse_sql_baseline, _class}} = response,
          _query}},
        %__MODULE__{draining?: false} = state
      )
      when is_reference(ref) do
    retire_cache(state, ref, response)
  end

  def handle_info({ref, {:error, {:stale_route, _snapshot} = error, _query}}, state)
      when is_reference(ref) do
    retire_cache(state, ref, error)
  end

  def handle_info(
        {ref,
         {:error,
          %QueryError{
            backend: ClickHouseAdaptor,
            kind: :connection_error,
            raw_error: %Mint.TransportError{reason: :closed}
          } = error,
          %EndpointQuery{cache_duration_seconds: ttl, proactive_requerying_seconds: interval}}},
        %__MODULE__{draining?: false, cached_result: cached, shutdown_timer: shutdown_timer} =
          state
      )
      when is_reference(ref) and is_map(cached) and is_reference(shutdown_timer) and
             is_pos_integer(ttl) and is_pos_integer(interval) do
    state = complete_query(state, ref, {:error, error})
    cancel_timer(state.refresh_timer)
    {:noreply, %{state | refresh_timer: schedule_refresh(interval)}}
  end

  def handle_info({ref, {:error, response, _query}}, state) when is_reference(ref) do
    {:stop, :normal, complete_query(state, ref, {:error, response})}
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, state) do
    Logger.warning("#{__MODULE__}: task exited with reason #{inspect(reason)}")
    {:stop, :normal, complete_query(state, ref, {:error, stopped_error()})}
  end

  @impl true
  def terminate(_reason, state) do
    Enum.each(state.query_tasks, &Task.shutdown(&1, :brutal_kill))
    reply_waiting_callers(state, {:error, stopped_error()})
  end

  @spec cancel_timer(reference() | nil) :: :ok
  defp cancel_timer(timer) do
    if is_reference(timer), do: Process.cancel_timer(timer)
    :ok
  end

  @spec start_query(t()) :: t()
  defp start_query(%__MODULE__{query_tasks: []} = state) do
    task =
      Task.Supervisor.async_nolink(
        {:via, PartitionSupervisor, {Logflare.TaskSupervisors, self()}},
        __MODULE__,
        :do_query,
        [state]
      )

    %{state | query_tasks: [task]}
  end

  defp start_query(state), do: state

  @spec retire_cache(t(), reference(), term()) :: {:stop, :normal, t()}
  defp retire_cache(state, ref, error) do
    {:via, :syn, {scope, key}} = state.cache_name
    pid = self()
    if match?({^pid, _meta}, :syn.lookup(scope, key)), do: :syn.unregister(scope, key)
    leave_cache_groups(state)

    {:stop, :normal, complete_query(state, ref, {:error, error})}
  end

  @spec leave_cache_groups(t()) :: :ok
  defp leave_cache_groups(%__MODULE__{} = state) do
    query_id = state.endpoint_query_id
    version_key = version_cache_key(state.endpoint_version_number)
    endpoint_key = {query_id, version_key}
    :syn.leave(cache_scope(state.route, endpoint_key), endpoint_key, self())
    :syn.leave(:core, {__MODULE__, query_id, :all_versions}, self())
    :ok
  end

  @spec complete_query(t(), reference(), term()) :: t()
  defp complete_query(state, ref, response) do
    Process.demonitor(ref, [:flush])
    reply_waiting_callers(state, response)
    %{state | query_tasks: Enum.reject(state.query_tasks, &(&1.ref == ref)), waiting_callers: []}
  end

  @spec reply_waiting_callers(t(), term()) :: :ok
  defp reply_waiting_callers(state, response),
    do: Enum.each(state.waiting_callers, &GenServer.reply(&1, response))

  @spec stopped_error() :: map()
  defp stopped_error do
    %{
      "code" => 503,
      "errors" => [],
      "status" => "CACHE_STOPPED",
      "message" => "Query cache stopped before execution completed. Retry the request."
    }
  end

  def do_query(state) do
    with %EndpointQuery{} = query <- endpoint_query(state) do
      query = Map.put(query, :parsed_labels, state.parsed_labels)

      Endpoints.run_query(
        query,
        state.params,
        Keyword.put(state.opts, :cache_execution_route, {state.route, state.label_definition})
      )
      |> Utils.append_to_tuple(query)
    else
      {:error, error} ->
        {:error, error, nil}

      nil ->
        {:error, :not_found, nil}
    end
  end

  @spec version_cache_scopes(tuple()) :: [atom()]
  def version_cache_scopes(endpoint_key),
    do: [cache_scope(:legacy, endpoint_key), @isolated_scope]

  @spec cache_scope(route(), tuple()) :: atom()
  defp cache_scope(:legacy, partition_key) do
    part = :erlang.phash2(partition_key, System.schedulers_online())
    "endpoints_#{part}" |> String.to_existing_atom()
  end

  defp cache_scope(_isolated_route, _partition_key), do: @isolated_scope

  @doc "Equivalent default and explicitly disabled options share a registry name."
  @spec name(EndpointQuery.t(), map(), route(), keyword()) :: {:via, :syn, {atom(), tuple()}}
  def name(%EndpointQuery{} = query, params, route \\ :legacy, opts \\ []) do
    {query_id, version_key} = endpoint_cache_key(query)
    scope = cache_scope(route, {query_id, version_key, params})

    opts_key = {:execution_v1, execution_opts_digest(query, route, opts)}
    key = result_key({query_id, version_key}, params, route, opts_key)
    {:via, :syn, {scope, key}}
  end

  @spec execution_opts_digest(EndpointQuery.t(), route(), keyword()) :: binary()
  defp execution_opts_digest(query, route, opts) do
    # Ordinary query classes intentionally share successful results; isolated
    # routes already carry the effective read cluster.
    opts = Keyword.delete(opts, :read_cluster)

    opts =
      case route do
        :legacy ->
          Keyword.put_new(opts, :redact_pii, query.redact_pii)

        {:quarantine, _backend_id, _redact_pii} ->
          Keyword.delete(opts, :redact_pii)

        {:routed, {_backend_id, _label, redact_pii}} ->
          # A routed entry already carries the effective cluster and redaction.
          if Keyword.get(opts, :redact_pii, redact_pii) == redact_pii,
            do: Keyword.delete(opts, :redact_pii),
            else: opts
      end

    # Keyword lookups use the first value for duplicate keys. Normalize insertion
    # order and the controller's optional nil headers without changing that meaning.
    opts
    |> Enum.reverse()
    |> Map.new()
    |> Map.reject(fn {key, value} -> key == :reservation and is_nil(value) end)
    |> params_digest()
  end

  @spec result_key({integer(), tuple()}, map(), route(), tuple()) :: tuple()
  defp result_key({query_id, version_key}, params, :legacy, opts_key),
    do: {query_id, version_key, cache_params_key(params, params["sql"], params["lql"]), opts_key}

  defp result_key({query_id, version_key}, params, route, opts_key),
    do:
      {query_id, version_key, cache_params_key(params, params["sql"], params["lql"]), route,
       opts_key}

  @spec params_digest(map()) :: binary()
  defp params_digest(params),
    do: :crypto.hash(:sha256, :erlang.term_to_binary(params, [:deterministic]))

  @spec cache_params_key(map(), term(), term()) :: {:sandbox_v5 | :params_v1, binary()}
  defp cache_params_key(params, sql, lql)
       when is_non_empty_binary(sql) or is_non_empty_binary(lql),
       do: {:sandbox_v5, params_digest(params)}

  defp cache_params_key(params, _sql, _lql), do: {:params_v1, params_digest(params)}

  @spec cache_partition_key(EndpointQuery.t(), map(), route()) :: tuple()
  def cache_partition_key(%EndpointQuery{} = query, params, route) do
    {query_id, version_key} = endpoint_cache_key(query)

    {query_id, version_key, params, route}
  end

  def endpoint_cache_key(%EndpointQuery{id: id, version_number: version_number}),
    do: {id, version_cache_key(version_number)}

  defp version_cache_key(version_number) when is_integer(version_number),
    do: {:version, version_number}

  defp version_cache_key(_version_number), do: {:version, @latest_version}

  @spec endpoint_query(t()) :: EndpointQuery.t() | {:error, atom() | String.t()} | nil
  defp endpoint_query(%__MODULE__{endpoint_version_number: version_number} = state)
       when is_integer(version_number) do
    with %EndpointQuery{} = current <- Endpoints.Cache.get_endpoint_query(state.endpoint_query_id),
         {:ok, query} <-
           Endpoints.Cache.get_endpoint_query_at_version(state.endpoint_query_id, version_number) do
      %{
        query
        | sandboxable: current.sandboxable,
          enforced_clickhouse_settings: current.enforced_clickhouse_settings
      }
    end
  end

  defp endpoint_query(%__MODULE__{} = state) do
    Endpoints.Cache.get_mapped_query_by_token(state.endpoint_query_token)
  end

  @spec schedule_refresh(integer() | nil) :: reference() | nil
  defp schedule_refresh(seconds) when is_pos_integer(seconds) do
    Process.send_after(self(), :refresh, seconds * 1_000)
  end

  defp schedule_refresh(_seconds), do: nil

  @spec schedule_shutdown(non_neg_integer()) :: reference()
  defp schedule_shutdown(seconds) do
    Process.send_after(self(), :shutdown, seconds * 1_000)
  end

  defp disable_cache?(query) do
    not is_pos_integer(query.cache_duration_seconds)
  end
end
