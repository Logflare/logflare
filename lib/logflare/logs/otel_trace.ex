defmodule Logflare.Logs.OtelTrace do
  @moduledoc """
  Converts a list of Otel ResourceSpans to a list of Logflare events

  * One ResourceSpans can contain multiple ScopeSpans
  * One ScopeSpans can contain multiple Spans
  * One Span can contain multiple Events
  * A Log Event is created for each Span and each Event
  """

  alias Logflare.Logs.Otel

  alias Opentelemetry.Proto.Trace.V1.ResourceSpans
  alias Opentelemetry.Proto.Trace.V1.Span
  alias Opentelemetry.Proto.Trace.V1.Status
  @behaviour Logflare.Logs.Processor

  def handle_batch(resource_spans, _source) when is_list(resource_spans) do
    Enum.flat_map(resource_spans, &handle_resource_span/1)
  end

  defp handle_resource_span(%ResourceSpans{resource: resource, scope_spans: scope_spans}) do
    resource = Otel.handle_resource(resource)
    Enum.flat_map(scope_spans, &handle_scope_span(&1, resource))
  end

  defp handle_scope_span(%{scope: scope, spans: spans}, resource) do
    scope = Otel.handle_scope(scope)
    Enum.flat_map(spans, &handle_span(&1, resource, scope))
  end

  defp handle_span(span, resource, scope) do
    metadata = %{"type" => "span"}
    events = Enum.map(span.events, &handle_event(&1, span, resource, scope))

    le_span =
      %{
        "event_message" => span.name,
        "metadata" => metadata,
        "resource" => resource,
        "scope" => scope,
        "span_id" => Base.encode16(span.span_id, case: :lower),
        "parent_span_id" => Base.encode16(span.parent_span_id, case: :lower),
        "trace_id" => Base.encode16(span.trace_id, case: :lower),
        "kind" => span_kind(span.kind),
        "status" => span_status(span.status),
        "start_time" => span.start_time_unix_nano,
        "end_time" => span.end_time_unix_nano,
        "attributes" => Otel.handle_attributes(span.attributes),
        "timestamp" => span.start_time_unix_nano,
        "project" => Otel.resource_project(resource)
      }
      |> put_span_events(span.events)

    [le_span | events]
  end

  @spec put_span_events(map(), [Span.Event.t()]) :: map()
  defp put_span_events(le_span, []), do: le_span

  defp put_span_events(le_span, events) do
    Map.put(le_span, "events", Enum.map(events, &span_event/1))
  end

  @spec span_event(Span.Event.t()) :: map()
  defp span_event(event) do
    %{
      "time_unix_nano" => event.time_unix_nano,
      "name" => event.name,
      "attributes" => Otel.handle_attributes(event.attributes)
    }
  end

  defp handle_event(
         event,
         %{span_id: span_id, trace_id: trace_id, status: status},
         resource,
         scope
       ) do
    metadata = %{"type" => "event"}

    %{
      "event_message" => event.name,
      "metadata" => metadata,
      "resource" => resource,
      "scope" => scope,
      "parent_span_id" => Base.encode16(span_id, case: :lower),
      "trace_id" => Base.encode16(trace_id, case: :lower),
      "attributes" => Otel.handle_attributes(event.attributes),
      "timestamp" => event.time_unix_nano,
      "project" => Otel.resource_project(resource)
    }
    |> put_event_severity(status)
  end

  @spec put_event_severity(map(), Status.t() | nil) :: map()
  defp put_event_severity(le_event, %Status{code: :STATUS_CODE_ERROR}),
    do: Map.put(le_event, "severity_text", "ERROR")

  defp put_event_severity(le_event, _status), do: le_event

  @spec span_status(Status.t() | nil) :: %{String.t() => String.t()}
  defp span_status(%Status{code: code, message: message}),
    do: %{"code" => status_code(code), "message" => message}

  defp span_status(nil), do: %{"code" => "Unset", "message" => ""}

  @spec status_code(Status.StatusCode.t()) :: String.t()
  defp status_code(:STATUS_CODE_OK), do: "Ok"
  defp status_code(:STATUS_CODE_ERROR), do: "Error"
  defp status_code(_code), do: "Unset"

  @spec span_kind(Opentelemetry.Proto.Trace.V1.Span.SpanKind.t()) :: String.t()
  defp span_kind(:SPAN_KIND_INTERNAL), do: "Internal"
  defp span_kind(:SPAN_KIND_SERVER), do: "Server"
  defp span_kind(:SPAN_KIND_CLIENT), do: "Client"
  defp span_kind(:SPAN_KIND_PRODUCER), do: "Producer"
  defp span_kind(:SPAN_KIND_CONSUMER), do: "Consumer"
  defp span_kind(_kind), do: "Unspecified"
end
