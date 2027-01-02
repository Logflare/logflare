defmodule Logflare.Sources.SourceRouter do
  alias Logflare.Backends
  alias Logflare.Backends.Backend
  alias Logflare.Backends.SourceSup
  alias Logflare.LogEvent, as: LE
  alias Logflare.Rules
  alias Logflare.Rules.Rule
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.Sources.SourceRouter.RulesTree

  @typep result :: :ok | {:error, :source_unavailable | :database_unavailable}

  @callback matching_rules(LE.t(), Source.t()) :: [Rule.t()] | {:error, :database_unavailable}

  @doc "Routes best-effort and returns the original input."
  @spec route_to_sinks_and_ingest(LE.t() | [LE.t()], Source.t(), module()) :: LE.t() | [LE.t()]
  def route_to_sinks_and_ingest(events, source, router \\ RulesTree) do
    route(List.wrap(events), source, router)
    events
  end

  @doc """
  Routes in event order and reports transient failures to the caller. A missing
  or unavailable destination is retried on the next call, not for each match.
  Directives and validation errors apply only to the individual event.
  """
  @spec route([LE.t()], Source.t(), module()) :: result()
  def route(events, source, router \\ RulesTree) do
    if Enum.any?(events, &is_nil(&1.via_rule_id)) do
      route_batch(events, source, router)
    else
      :ok
    end
  end

  defp route_batch(events, source, RulesTree) do
    case Rules.Cache.rules_tree_by_source_id(source.id) do
      [] -> :ok
      {:error, :database_unavailable} = error -> error
      tree -> route_events(events, source, &RulesTree.matching_rules_from_tree(&1, tree))
    end
  end

  defp route_batch(events, source, router) do
    route_events(events, source, &router.matching_rules(&1, source))
  end

  defp route_events(events, source, match_rules) do
    path = Sources.get_directive_path(source, Sources.only_default_backends_directive())

    {result, _failures} =
      Enum.reduce(events, {:ok, %{}}, fn
        %LE{via_rule_id: nil} = le, batch -> route_event(le, source, match_rules, path, batch)
        %LE{}, batch -> batch
      end)

    result
  end

  defp route_event(le, source, match_rules, path, {_, failures} = batch) do
    case match_rules.(le) do
      [] ->
        batch

      {:error, :database_unavailable} = error ->
        {error, failures}

      rules ->
        only_default? = Sources.directive_set?(path, le)
        Enum.reduce(rules, batch, &route_rule(&1, le, source, only_default?, &2))
    end
  end

  defp route_rule({:error, :database_unavailable} = error, _, _, _, {_, failures}),
    do: {error, failures}

  defp route_rule(%Rule{} = rule, le, source, only_default?, {result, failures} = batch) do
    # Backend IDs are integers and sink tokens are UUID atoms. Different rules
    # can target the same destination.
    destination = rule.backend_id || rule.sink

    case failures do
      %{^destination => reason} ->
        report_drop(reason, rule, source)
        batch

      _ ->
        case deliver(rule, le, source, only_default?) do
          nil ->
            {result, Map.put(failures, destination, nil)}

          {:error, :partial_delivery} ->
            # The sink itself is healthy. Later events must still reach it.
            report_drop(:partial_delivery, rule, source)
            {{:error, :source_unavailable}, failures}

          {:error, reason} when not is_list(reason) ->
            report_drop(reason, rule, source)
            {delivery_result(reason, result), Map.put(failures, destination, reason)}

          _success_or_event_rejection ->
            batch
        end
    end
  end

  defp delivery_result(:source_not_found, result), do: result
  defp delivery_result(:invalid_backend_config, result), do: result
  defp delivery_result(:database_unavailable, _result), do: {:error, :database_unavailable}
  defp delivery_result(_reason, _result), do: {:error, :source_unavailable}

  defp report_drop(nil, _rule, _source), do: :ok

  defp report_drop(reason, rule, source) do
    :telemetry.execute(
      [:logflare, :sources, :source_router, :dropped],
      %{count: 1},
      %{reason: reason, source_id: source.id, rule_id: rule.id}
    )
  end

  defp deliver(%Rule{backend_id: id} = rule, le, source, only_default?) when id != nil do
    cached = Backends.Cache.get_backend(id)

    case deliver_backend(cached, rule, le, source, only_default?) do
      result when result in [nil, {:error, :invalid_backend_config}] ->
        deliver_backend(primary_backend(id), rule, le, source, only_default?)

      result ->
        result
    end
  end

  defp deliver(%Rule{sink: sink} = rule, le, source, _only_default?) when sink != nil do
    case Sources.Cache.get_by_token_or_primary(sink) do
      %Source{user_id: user_id, system_source: system_source} = target
      when user_id == source.user_id and system_source != true ->
        routed = %{
          le
          | source_id: target.id,
            source_uuid: target.token,
            source_name: target.name,
            via_rule_id: rule.id
        }

        Backends.ingest_logs([routed], Sources.refresh_source_metrics_for_ingest(target))

      %Source{} ->
        nil

      nil_or_error ->
        nil_or_error
    end
  end

  defp deliver(%Rule{}, _le, _source, _only_default?), do: :ok

  defp deliver_backend(backend, rule, le, source, only_default?) do
    with %Backend{} <- backend,
         true <- backend.enabled,
         true <- not only_default? or backend.default_ingest?,
         :ok <- ensure_rule_child(source, backend) do
      Backends.ingest_logs([%{le | via_rule_id: rule.id}], source, backend)
    end
  end

  defp primary_backend(id) do
    case Backends.read_backend_from_primary(id) do
      {:ok, %Backend{} = backend} ->
        Backends.Cache.update({:get_backend, [id]}, backend)
        backend

      {:ok, nil} ->
        nil

      {:error, _reason} ->
        {:error, :database_unavailable}
    end
  end

  defp ensure_rule_child(_source, %Backend{consolidated_ingest?: true}), do: :ok

  defp ensure_rule_child(source, backend) do
    if SourceSup.backend_child_started?(backend.id, source.id) do
      :ok
    else
      case SourceSup.start_rule_child(source, backend) do
        {:ok, _pid} -> :ok
        {:ok, _pid, _info} -> :ok
        {:error, {:already_started, _pid}} -> :ok
        {:error, :invalid_backend_config} = error -> error
        _other -> {:error, :source_unavailable}
      end
    end
  end
end
