defmodule Logflare.Endpoints.Resolver do
  @moduledoc """
  Finds or spawns Endpoint.Cache processes across the cluster. Unique process for query plus query params.
  """
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.Endpoints.ResultsCache

  require Logger
  require OpenTelemetry.Tracer

  @doc """
  Lists caches across partitions for the selected endpoint version or all versions.
  """
  @spec list_caches(EndpointQuery.t(), :selected_version | :all_versions) :: [pid()]
  def list_caches(query, scope \\ :selected_version)

  def list_caches(%EndpointQuery{id: query_id}, :all_versions),
    do: members(:core, {ResultsCache, query_id, :all_versions})

  def list_caches(%EndpointQuery{} = query, :selected_version) do
    cache_key = ResultsCache.endpoint_cache_key(query)

    cache_key
    |> ResultsCache.version_cache_scopes()
    |> Enum.flat_map(&members(&1, cache_key))
  end

  @spec members(atom(), tuple()) :: [pid()]
  defp members(scope, cache_key) do
    scope
    |> :syn.members(cache_key)
    |> Enum.map(fn {pid, _} -> pid end)
  end

  @doc """
  Starts up or performs a lookup for an Endpoint.Cache process.
  Returns the resolved pid or an error after repeated registration races.
  """
  @spec resolve(EndpointQuery.t(), map(), keyword()) :: pid() | {:error, :cache_replaced}
  def resolve(%EndpointQuery{} = query, params, opts) do
    {route, opts} = Keyword.pop(opts, :result_cache_route)
    resolve(query, params, opts, route || ResultsCache.default_route(query, opts))
  end

  @spec resolve(EndpointQuery.t(), map(), keyword(), ResultsCache.route()) ::
          pid() | {:error, :cache_replaced}
  def resolve(%EndpointQuery{} = query, params, opts, route),
    do: resolve(query, params, opts, route, 3)

  @spec resolve(EndpointQuery.t(), map(), keyword(), ResultsCache.route(), non_neg_integer()) ::
          pid() | {:error, :cache_replaced}
  defp resolve(_query, _params, _opts, _route, 0), do: {:error, :cache_replaced}

  defp resolve(%EndpointQuery{id: id} = query, params, opts, route, attempts) do
    attributes = %{
      "endpoint.id" => id,
      "endpoint.token" => query.token,
      "endpoint.name" => query.name,
      "endpoint.user_id" => query.user_id
    }

    ResultsCache.name(query, params, route)
    |> GenServer.whereis()
    |> case do
      pid when is_pid(pid) ->
        OpenTelemetry.Tracer.add_event("logflare.endpoints.results_cache.found", attributes)
        pid

      nil ->
        OpenTelemetry.Tracer.with_span "logflare.endpoints.results_cache.create", %{
          attributes: attributes
        } do
          spec = {ResultsCache, {query, params, opts, route}}
          Logger.debug("Starting up Endpoint.Cache for Endpoint.Query id=#{id}", endpoint_id: id)

          via =
            {:via, PartitionSupervisor,
             {Logflare.Endpoints.ResultsCache.PartitionSupervisor,
              ResultsCache.cache_partition_key(query, params, route)}}

          case DynamicSupervisor.start_child(via, spec) do
            {:ok, pid} ->
              OpenTelemetry.Tracer.add_event(
                "logflare.endpoints.results_cache.created",
                attributes
              )

              pid

            :ignore ->
              resolve(query, params, opts, route, attempts - 1)

            {:error, {:already_started, nil}} ->
              resolve(query, params, opts, route, attempts - 1)

            {:error, {:already_started, pid}} when is_pid(pid) ->
              OpenTelemetry.Tracer.add_event(
                "logflare.endpoints.results_cache.already_existed",
                attributes
              )

              pid
          end
        end
    end
  end
end
