defmodule Logflare.Sources.SourceRouter do
  alias Logflare.Backends
  alias Logflare.Backends.SourceSup
  alias Logflare.LogEvent, as: LE
  alias Logflare.Rules.Rule
  alias Logflare.Sources
  alias Logflare.Sources.Source

  @default_router Logflare.Sources.SourceRouter.RulesTree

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
    route(le, source, router, only_default_path(source))
  end

  @spec routable?(LE.t()) :: boolean()
  defp routable?(%LE{via_rule_id: nil}), do: true
  defp routable?(%LE{}), do: false

  @spec route_list(boolean(), [LE.t()], Source.t(), module()) :: [LE.t()]
  defp route_list(false, events, _source, _router), do: events

  defp route_list(true, events, source, router) do
    only_default_path = only_default_path(source)
    Enum.map(events, &route(&1, source, router, only_default_path))
  end

  @spec only_default_path(Source.t()) :: [String.t()] | nil
  defp only_default_path(source),
    do: Sources.get_directive_path(source, Sources.only_default_backends_directive())

  @spec route(LE.t(), Source.t(), module(), [String.t()] | nil) :: LE.t()
  defp route(%LE{via_rule_id: id} = le, _source, _router, _only_default_path) when id != nil,
    do: le

  defp route(%LE{via_rule_id: nil} = le, source, router, only_default_path) do
    only_default? = Sources.directive_set?(only_default_path, le)

    for %Rule{} = rule <- router.matching_rules(le, source) do
      rule
      |> do_routing(le, source, only_default?)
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

  defp do_routing(%Rule{backend_id: backend_id} = rule, %LE{} = le, source, only_default?)
       when backend_id != nil do
    backend = Backends.Cache.get_backend(backend_id)

    if only_default? and not backend.default_ingest? do
      {:error, :excluded_by_directive}
    else
      le = %{le | via_rule_id: rule.id}
      if SourceSup.rule_child_started?(rule) == false, do: SourceSup.start_rule_child(rule)

      Backends.ingest_logs([le], source, backend)
    end
  end

  defp do_routing(%Rule{sink: sink} = rule, %LE{} = le, _source, _only_default?)
       when sink != nil do
    Sources.Cache.get_by(token: rule.sink)
    |> Sources.refresh_source_metrics_for_ingest()
    |> case do
      %Source{} = sink_source ->
        le = %{
          le
          | source_id: sink_source.id,
            source_uuid: sink_source.token,
            source_name: sink_source.name,
            via_rule_id: rule.id
        }

        Backends.ingest_logs([le], sink_source)

      nil ->
        {:error, :sink_not_found}
    end
  end

  defp do_routing(%Rule{sink: nil}, _le, _source, _only_default?) do
    {:error, :no_sink}
  end
end
