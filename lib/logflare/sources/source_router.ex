defmodule Logflare.Sources.SourceRouter do
  alias Logflare.Backends
  alias Logflare.Backends.Backend
  alias Logflare.Backends.SourceSup
  alias Logflare.LogEvent, as: LE
  alias Logflare.Rules.Rule
  alias Logflare.Sources
  alias Logflare.Sources.Source

  @default_router Logflare.Sources.SourceRouter.RulesTree

  @doc """
  An algorithm returning Rules that match provided LogEvent
  """
  @callback matching_rules(LE.t(), Source.t()) :: [Rule.t()] | {:error, :database_unavailable}

  @spec route_to_sinks_and_ingest(LE.t() | [LE.t()], Source.t(), module()) :: LE.t() | [LE.t()]
  def route_to_sinks_and_ingest(events, source, router \\ @default_router)

  def route_to_sinks_and_ingest(events, source, router) when is_list(events) do
    if Enum.any?(events, &routable?/1) do
      path = only_default_path(source)
      Enum.each(events, &route(&1, source, router, path, :direct))
    end

    events
  end

  def route_to_sinks_and_ingest(%LE{via_rule_id: id} = le, _source, _router) when id != nil,
    do: le

  def route_to_sinks_and_ingest(%LE{} = le, source, router) do
    route(le, source, router, only_default_path(source), :direct)
    le
  end

  @spec route_from_spool([LE.t()], Source.t()) :: :ok | {:error, :database_unavailable}
  def route_from_spool(events, source) do
    if Enum.any?(events, &routable?/1) do
      path = only_default_path(source)

      Enum.reduce_while(events, :ok, fn le, :ok ->
        route_step(route(le, source, @default_router, path, :spool), :spool)
      end)
    else
      :ok
    end
  end

  @spec routable?(LE.t()) :: boolean()
  defp routable?(%LE{via_rule_id: nil}), do: true
  defp routable?(%LE{}), do: false

  @spec only_default_path(Source.t()) :: [String.t()] | nil
  defp only_default_path(source),
    do: Sources.get_directive_path(source, Sources.only_default_backends_directive())

  @spec route(LE.t(), Source.t(), module(), [String.t()] | nil, :direct | :spool) ::
          :ok | {:error, :database_unavailable}
  defp route(%LE{via_rule_id: id}, _source, _router, _path, _mode) when id != nil, do: :ok

  defp route(%LE{} = le, source, router, path, mode) do
    only_default? = Sources.directive_set?(path, le)

    case router.matching_rules(le, source) do
      {:error, :database_unavailable} when mode == :direct ->
        raise DBConnection.ConnectionError, "database unavailable while reading routing rules"

      {:error, :database_unavailable} = error ->
        error

      rules ->
        Enum.reduce_while(rules, :ok, fn %Rule{} = rule, :ok ->
          result = do_routing(rule, le, source, only_default?, mode)
          maybe_emit_dropped(result, rule, source)
          route_step(result, mode)
        end)
    end
  end

  defp route_step({:error, :database_unavailable} = error, :spool), do: {:halt, error}
  defp route_step(_result, _mode), do: {:cont, :ok}

  @spec maybe_emit_dropped(term(), Rule.t(), Source.t()) :: :ok
  defp maybe_emit_dropped({:error, reason}, rule, source)
       when reason in [:source_unavailable, :source_not_found] do
    :telemetry.execute(
      [:logflare, :sources, :source_router, :dropped],
      %{count: 1},
      %{reason: reason, source_id: source.id, rule_id: rule.id}
    )
  end

  defp maybe_emit_dropped(_result, _rule, _source), do: :ok

  defp do_routing(%Rule{backend_id: backend_id} = rule, %LE{} = le, source, only_default?, mode)
       when backend_id != nil do
    with %Backend{} = backend <- Backends.Cache.get_backend(backend_id),
         :ok <- allow_backend(backend, only_default?),
         :ok <- maybe_start_rule_child(rule, mode) do
      ingest_route(mode, %{le | via_rule_id: rule.id}, source, backend)
    end
  end

  defp do_routing(%Rule{sink: sink} = rule, %LE{} = le, _source, _only_default?, mode)
       when sink != nil do
    case Sources.Cache.get_by(token: sink) do
      %Source{} = sink_source ->
        sink_source = Sources.refresh_source_metrics_for_ingest(sink_source)

        le = %{
          le
          | source_id: sink_source.id,
            source_uuid: sink_source.token,
            source_name: sink_source.name,
            via_rule_id: rule.id
        }

        ingest_route(mode, le, sink_source, nil)

      nil ->
        {:error, :sink_not_found}

      {:error, :database_unavailable} = error ->
        error
    end
  end

  defp do_routing(%Rule{sink: nil}, _le, _source, _only_default?, _mode), do: {:error, :no_sink}

  defp allow_backend(_backend, false), do: :ok
  defp allow_backend(%Backend{default_ingest?: true}, true), do: :ok
  defp allow_backend(_backend, true), do: {:error, :excluded_by_directive}

  defp maybe_start_rule_child(rule, mode) do
    result =
      if SourceSup.rule_child_started?(rule), do: :ok, else: SourceSup.start_rule_child(rule)

    case result do
      {:error, :database_unavailable} = error when mode == :spool -> error
      _result -> :ok
    end
  end

  defp ingest_route(:direct, le, source, nil), do: Backends.ingest_logs([le], source)
  defp ingest_route(:direct, le, source, backend), do: Backends.ingest_logs([le], source, backend)

  defp ingest_route(:spool, le, source, backend),
    do: Backends.ingest_spool_route(le, source, backend)
end
