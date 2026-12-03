defmodule Logflare.Logs.DispatchTransforms do
  @moduledoc """
  Transforms applied to a source's events when they are dispatched, before routing, in one pass
  over the events: copy fields, key-value enrichment, enrichment rules, drop fields, validation,
  the drop LQL filter and the custom event message.
  """

  alias Logflare.EnrichmentRules
  alias Logflare.EnrichmentRules.Cache
  alias Logflare.LogEvent
  alias Logflare.Rules.Rule
  alias Logflare.Sources.Source
  alias Logflare.Sources.SourceRouter

  @doc """
  Applies the source's transforms to each event, and returns the events to dispatch, with their
  sizes cached, and the events that failed validation. Events matching the drop LQL filter are left
  out of both. Routed events
  only get the drop LQL filter and the custom event message, and enrichment rules are skipped when
  they cannot be loaded.
  """
  @spec apply_all([LogEvent.t()], Source.t()) :: {[LogEvent.t()], [LogEvent.t()]}
  def apply_all(events, %Source{} = source) do
    source = parse_transforms(source)
    compiled = compiled_rules(events, source)

    {kept, rejected, tally} =
      Enum.reduce(events, {[], [], %{}}, fn event, acc ->
        event |> apply_one(source, compiled) |> classify(acc)
      end)

    emit_telemetry(tally, source)
    {Enum.reverse(kept), Enum.reverse(rejected)}
  end

  @spec apply_one(LogEvent.t(), Source.t(), EnrichmentRules.compiled() | nil) :: LogEvent.t()
  defp apply_one(%LogEvent{via_rule_id: id} = event, source, _compiled) when id != nil do
    event
    |> mark_dropped_by_lql(source)
    |> LogEvent.apply_custom_event_message(source)
  end

  defp apply_one(%LogEvent{} = event, source, compiled) do
    event
    |> LogEvent.apply_copy_fields(source)
    |> LogEvent.apply_key_values(source)
    |> EnrichmentRules.apply_compiled(compiled)
    |> LogEvent.apply_drop_fields(source)
    |> LogEvent.validate(source)
    |> mark_dropped_by_lql(source)
    |> LogEvent.apply_custom_event_message(source)
  end

  @spec classify(LogEvent.t(), {[LogEvent.t()], [LogEvent.t()], map()}) ::
          {[LogEvent.t()], [LogEvent.t()], map()}
  defp classify(%LogEvent{drop: true}, {kept, rejected, tally}),
    do: {kept, rejected, bump(tally, :drop_lql)}

  defp classify(%LogEvent{valid: false} = event, {kept, rejected, tally}),
    do: {kept, [event | rejected], bump(tally, :rejected)}

  defp classify(%LogEvent{} = event, {kept, rejected, tally}),
    do: {[LogEvent.cache_sizes(event) | kept], rejected, tally}

  @spec bump(map(), atom()) :: map()
  defp bump(tally, reason), do: Map.update(tally, reason, 1, &(&1 + 1))

  @spec mark_dropped_by_lql(LogEvent.t(), Source.t()) :: LogEvent.t()
  defp mark_dropped_by_lql(%LogEvent{valid: false} = event, _source), do: event
  defp mark_dropped_by_lql(%LogEvent{} = event, %Source{drop_lql_string: nil}), do: event
  defp mark_dropped_by_lql(%LogEvent{} = event, %Source{drop_lql_string: ""}), do: event
  defp mark_dropped_by_lql(%LogEvent{} = event, %Source{drop_lql_filters: []}), do: event

  defp mark_dropped_by_lql(%LogEvent{} = event, %Source{drop_lql_filters: filters}) do
    if SourceRouter.Sequential.route_with_lql_rules?(event, %Rule{lql_filters: filters}),
      do: %{event | drop: true},
      else: event
  end

  @spec routed?(LogEvent.t()) :: boolean()
  defp routed?(%LogEvent{via_rule_id: id}), do: id != nil

  @spec compiled_rules([LogEvent.t()], Source.t()) :: EnrichmentRules.compiled() | nil
  defp compiled_rules(events, %Source{} = source) do
    if Enum.all?(events, &routed?/1),
      do: nil,
      else: load_compiled_rules(source, length(events))
  end

  @spec load_compiled_rules(Source.t(), non_neg_integer()) :: EnrichmentRules.compiled() | nil
  defp load_compiled_rules(%Source{id: source_id}, count) do
    case Cache.compiled_by_source_id(source_id) do
      %{} = compiled ->
        compiled

      nil ->
        nil

      {:error, _reason} ->
        :telemetry.execute([:logflare, :enrichment_rules, :unavailable], %{count: count}, %{})
        nil
    end
  end

  @spec emit_telemetry(map(), Source.t()) :: :ok
  defp emit_telemetry(tally, %Source{id: source_id, token: token}) do
    for {reason, count} <- tally do
      :telemetry.execute(
        [:logflare, :logs, :ingest_logs, reason],
        %{count: count},
        %{source_id: source_id, source_token: token}
      )
    end

    :ok
  end

  @spec parse_transforms(Source.t()) :: Source.t()
  defp parse_transforms(%Source{} = source) do
    source
    |> parse_copy_fields()
    |> parse_key_values()
    |> parse_drop_fields()
  end

  @spec parse_copy_fields(Source.t()) :: Source.t()
  defp parse_copy_fields(%Source{transform_copy_fields_parsed: nil} = source),
    do: Source.parse_copy_fields_config(source)

  defp parse_copy_fields(%Source{} = source), do: source

  @spec parse_key_values(Source.t()) :: Source.t()
  defp parse_key_values(%Source{transform_key_values_parsed: nil} = source),
    do: Source.parse_key_values_config(source)

  defp parse_key_values(%Source{} = source), do: source

  @spec parse_drop_fields(Source.t()) :: Source.t()
  defp parse_drop_fields(%Source{transform_drop_fields_parsed: nil} = source),
    do: Source.parse_drop_fields_config(source)

  defp parse_drop_fields(%Source{} = source), do: source
end
