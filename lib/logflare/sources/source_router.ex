defmodule Logflare.Sources.SourceRouter do
  alias Logflare.Backends
  alias Logflare.Backends.SourceSup
  alias Logflare.LogEvent, as: LE
  alias Logflare.Rules.Rule
  alias Logflare.Sources
  alias Logflare.Sources.Source

  @default_router Logflare.Sources.SourceRouter.RulesTree
  @exclude_backends_directive "__LF_EXCLUDE_BACKENDS"

  @doc """
  An algorithm returning Rules that match provided LogEvent
  """
  @callback matching_rules(LE.t(), Source.t()) :: [Rule.t()]

  @spec route_to_sinks_and_ingest(LE.t() | [LE.t()], Source.t(), module()) :: LE.t() | [LE.t()]
  def route_to_sinks_and_ingest(events, source, router \\ @default_router)

  def route_to_sinks_and_ingest(events, source, router) when is_list(events),
    do: route_list(Enum.any?(events, &routable?/1), events, source, router)

  def route_to_sinks_and_ingest(%LE{via_rule_id: id} = le, _source, _router) when id != nil,
    do: le

  def route_to_sinks_and_ingest(%LE{} = le, source, router) do
    route(le, source, router, exclude_path(source))
  end

  @spec routable?(LE.t()) :: boolean()
  defp routable?(%LE{via_rule_id: nil}), do: true
  defp routable?(%LE{}), do: false

  @spec route_list(boolean(), [LE.t()], Source.t(), module()) :: [LE.t()]
  defp route_list(false, events, _source, _router), do: events

  defp route_list(true, events, source, router) do
    exclude_path = exclude_path(source)
    Enum.map(events, &route(&1, source, router, exclude_path))
  end

  @spec exclude_path(Source.t()) :: [String.t()] | nil
  defp exclude_path(source), do: Sources.get_directive_path(source, @exclude_backends_directive)

  @spec route(LE.t(), Source.t(), module(), [String.t()] | nil) :: LE.t()
  defp route(%LE{via_rule_id: id} = le, _source, _router, _exclude_path) when id != nil, do: le

  defp route(%LE{via_rule_id: nil} = le, source, router, exclude_path) do
    exclude_backends? = Sources.directive_set?(exclude_path, le)

    for %Rule{} = rule <- router.matching_rules(le, source) do
      rule
      |> do_routing(le, source, exclude_backends?)
      |> maybe_emit_dropped(rule, source)
    end

    le
  end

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

  defp do_routing(%Rule{backend_id: backend_id}, %LE{}, _source, true) when backend_id != nil,
    do: {:error, :excluded_by_directive}

  defp do_routing(%Rule{backend_id: backend_id} = rule, %LE{} = le, source, _exclude_backends?)
       when backend_id != nil do
    # route to a backend
    backend = Backends.Cache.get_backend(backend_id)
    le = %{le | via_rule_id: rule.id}
    if SourceSup.rule_child_started?(rule) == false, do: SourceSup.start_rule_child(rule)

    # ingest to a specific backend
    Backends.ingest_logs([le], source, backend)
  end

  defp do_routing(%Rule{sink: sink} = rule, %LE{} = le, _source, _exclude_backends?)
       when sink != nil do
    Sources.Cache.get_by(token: rule.sink)
    |> Sources.refresh_source_metrics_for_ingest()
    |> case do
      %Source{} = sink_source ->
        le = %{le | source_id: sink_source.id, via_rule_id: rule.id}

        Backends.ingest_logs([le], sink_source)

      nil ->
        {:error, :sink_not_found}
    end
  end

  defp do_routing(%Rule{sink: nil}, _le, _source, _exclude_backends?) do
    {:error, :no_sink}
  end
end
