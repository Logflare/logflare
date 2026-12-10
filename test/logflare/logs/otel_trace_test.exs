defmodule Logflare.Logs.OtelTraceTest do
  use Logflare.DataCase
  alias Logflare.Logs.OtelTrace
  alias Logflare.Mapper
  alias Logflare.Mapper.OtelDefaults
  alias Opentelemetry.Proto.Common.V1.AnyValue
  alias Opentelemetry.Proto.Common.V1.KeyValue
  alias Opentelemetry.Proto.Trace.V1.Span.Event
  alias Opentelemetry.Proto.Trace.V1.Status

  describe "handle_batch/1" do
    setup do
      user = build(:user)
      source = insert(:source, user: user)
      %{resource_spans: TestUtilsGrpc.random_resource_span(), source: source}
    end

    test "attributes", %{
      resource_spans: resource_spans,
      source: source
    } do
      [%{"attributes" => a} | _] = OtelTrace.handle_batch(resource_spans, source)
      assert a != %{}
      assert Enum.any?(Map.values(a), &is_list/1)
      assert Enum.any?(Map.values(a), &is_number/1)
      assert Enum.any?(Map.values(a), &is_binary/1)
      assert Enum.any?(Map.values(a), &is_boolean/1)
    end

    test "Creates params from a list with one Resource Span that contains an Event", %{
      resource_spans: resource_spans,
      source: source
    } do
      batch = OtelTrace.handle_batch(resource_spans, source)

      span =
        resource_spans
        |> hd()
        |> then(fn rs -> rs.scope_spans end)
        |> hd()
        |> then(fn ss -> ss.spans end)
        |> hd()

      le_span = Enum.find(batch, fn params -> params["metadata"]["type"] == "span" end)

      assert le_span["trace_id"] == Base.encode16(span.trace_id, case: :lower)
      assert le_span["span_id"] == Base.encode16(span.span_id, case: :lower)
      assert le_span["parent_span_id"] == Base.encode16(span.parent_span_id, case: :lower)
      assert le_span["event_message"] == span.name
      assert le_span["kind"] == "Server"

      assert le_span["timestamp"] == span.start_time_unix_nano
      assert le_span["start_time"] == span.start_time_unix_nano
      assert le_span["end_time"] == span.end_time_unix_nano

      event = hd(span.events)
      le_event = Enum.find(batch, fn params -> params["metadata"]["type"] == "event" end)

      assert le_event["event_message"] == event.name
      assert le_event["parent_span_id"] == Base.encode16(span.span_id, case: :lower)

      assert le_event["timestamp"] == event.time_unix_nano
    end

    test "span event rows join back to their span on lowercase hex IDs", %{
      resource_spans: resource_spans,
      source: source
    } do
      span_id = <<0xAB, 0xCD, 0xEF, 0x01, 0x23, 0x45, 0x67, 0x89>>

      trace_id =
        <<0xFE, 0xDC, 0xBA, 0x98, 0x76, 0x54, 0x32, 0x10, 0xAB, 0xCD, 0xEF, 0x01, 0x23, 0x45,
          0x67, 0x89>>

      event = %Event{name: "exception", time_unix_nano: 1_761_200_000_000_000_001}

      batch =
        resource_spans
        |> update_span(&%{&1 | span_id: span_id, trace_id: trace_id, events: [event]})
        |> OtelTrace.handle_batch(source)

      le_span = find_type(batch, "span")
      le_event = find_type(batch, "event")

      assert le_event["parent_span_id"] == "abcdef0123456789"
      assert le_event["parent_span_id"] == le_span["span_id"]
      assert le_event["trace_id"] == "fedcba9876543210abcdef0123456789"
      assert le_event["trace_id"] == le_span["trace_id"]
    end

    test "maps each OTEL span kind to its canonical low-cardinality value", %{source: source} do
      kinds = [
        {:SPAN_KIND_UNSPECIFIED, "Unspecified"},
        {:SPAN_KIND_INTERNAL, "Internal"},
        {:SPAN_KIND_SERVER, "Server"},
        {:SPAN_KIND_CLIENT, "Client"},
        {:SPAN_KIND_PRODUCER, "Producer"},
        {:SPAN_KIND_CONSUMER, "Consumer"}
      ]

      for {kind, expected} <- kinds do
        le_span =
          kind
          |> TestUtilsGrpc.resource_span_with_kind()
          |> OtelTrace.handle_batch(source)
          |> Enum.find(fn params -> params["metadata"]["type"] == "span" end)

        assert le_span["kind"] == expected
      end
    end

    test "maps span status code and message", %{
      resource_spans: resource_spans,
      source: source
    } do
      statuses = [
        {%Status{code: :STATUS_CODE_ERROR, message: "connection timeout"},
         %{"code" => "Error", "message" => "connection timeout"}},
        {%Status{code: :STATUS_CODE_OK, message: ""}, %{"code" => "Ok", "message" => ""}},
        {%Status{code: :STATUS_CODE_UNSET, message: ""}, %{"code" => "Unset", "message" => ""}},
        {nil, %{"code" => "Unset", "message" => ""}}
      ]

      for {status, expected} <- statuses do
        le_span =
          resource_spans
          |> update_span(&%{&1 | status: status})
          |> OtelTrace.handle_batch(source)
          |> find_type("span")

        assert le_span["status"] == expected
      end
    end

    test "nests span events on the span and keeps the separate event rows", %{
      resource_spans: resource_spans,
      source: source
    } do
      event = %Event{
        name: "exception",
        time_unix_nano: 1_761_200_000_000_000_001,
        attributes: [
          %KeyValue{
            key: "exception.message",
            value: %AnyValue{value: {:string_value, "Connection terminated"}}
          }
        ]
      }

      batch =
        resource_spans
        |> update_span(&%{&1 | events: [event]})
        |> OtelTrace.handle_batch(source)

      assert find_type(batch, "span")["events"] == [
               %{
                 "time_unix_nano" => 1_761_200_000_000_000_001,
                 "name" => "exception",
                 "attributes" => %{"exception.message" => "Connection terminated"}
               }
             ]

      le_event = find_type(batch, "event")
      assert le_event["event_message"] == "exception"
      assert le_event["timestamp"] == 1_761_200_000_000_000_001
      assert le_event["attributes"] == %{"exception.message" => "Connection terminated"}
    end

    test "omits events from spans without events", %{source: source} do
      le_span =
        :SPAN_KIND_SERVER
        |> TestUtilsGrpc.resource_span_with_kind()
        |> OtelTrace.handle_batch(source)
        |> find_type("span")

      refute Map.has_key?(le_span, "events")
    end

    test "span status and events fill the ClickHouse trace columns", %{
      resource_spans: resource_spans,
      source: source
    } do
      event = %Event{
        name: "exception",
        time_unix_nano: 1_761_200_000_000_000_001,
        attributes: [
          %KeyValue{key: "exception.message", value: %AnyValue{value: {:string_value, "timeout"}}}
        ]
      }

      status = %Status{code: :STATUS_CODE_ERROR, message: "connection timeout"}
      compiled = Mapper.compile!(OtelDefaults.for_type(:trace, :map))

      mapped =
        resource_spans
        |> update_span(&%{&1 | status: status, events: [event]})
        |> OtelTrace.handle_batch(source)
        |> find_type("span")
        |> Mapper.map(compiled)

      assert mapped["status_code"] == "Error"
      assert mapped["status_message"] == "connection timeout"
      assert mapped["events.name"] == ["exception"]
      assert mapped["events.timestamp"] == [1_761_200_000_000_000_001]
      assert mapped["events.attributes"] == [%{"exception.message" => "timeout"}]

      for key <- ["status.code", "status.message", "events"] do
        refute Map.has_key?(mapped["span_attributes"], key)
      end
    end

    test "span event rows on an Error span carry ERROR severity", %{
      resource_spans: resource_spans,
      source: source
    } do
      event = %Event{name: "mcp.error.cause", time_unix_nano: 1_761_200_000_000_000_001}
      status = %Status{code: :STATUS_CODE_ERROR, message: "upstream failed"}
      compiled = Mapper.compile!(OtelDefaults.for_type(:log, :map))

      batch =
        resource_spans
        |> update_span(&%{&1 | status: status, events: [event]})
        |> OtelTrace.handle_batch(source)

      le_event = find_type(batch, "event")
      assert le_event["severity_text"] == "ERROR"

      mapped = Mapper.map(le_event, compiled)
      assert mapped["severity_text"] == "ERROR"
      assert mapped["severity_number"] == 17

      refute Map.has_key?(find_type(batch, "span"), "severity_text")
    end

    test "span event rows on a non-Error span carry no severity", %{
      resource_spans: resource_spans,
      source: source
    } do
      event = %Event{name: "exception", time_unix_nano: 1_761_200_000_000_000_001}
      compiled = Mapper.compile!(OtelDefaults.for_type(:log, :map))

      statuses = [
        %Status{code: :STATUS_CODE_OK, message: ""},
        %Status{code: :STATUS_CODE_UNSET, message: ""},
        %Status{code: 7, message: ""},
        nil
      ]

      for status <- statuses do
        le_event =
          resource_spans
          |> update_span(&%{&1 | status: status, events: [event]})
          |> OtelTrace.handle_batch(source)
          |> find_type("event")

        refute Map.has_key?(le_event, "severity_text")

        mapped = Mapper.map(le_event, compiled)
        assert mapped["severity_text"] == "INFO"
        assert mapped["severity_number"] == 9
      end
    end

    test "json parsable log event body", %{
      resource_spans: resource_spans,
      source: source
    } do
      [params | _] = resource_spans |> OtelTrace.handle_batch(source)
      assert {:ok, _} = Jason.encode(params)
    end

    test "timestamps are unix nanoseconds", %{
      resource_spans: resource_spans,
      source: source
    } do
      [params | _] = OtelTrace.handle_batch(resource_spans, source)

      assert is_integer(params["timestamp"])
      assert is_integer(params["start_time"])
      assert is_integer(params["end_time"])
      assert Integer.digits(params["timestamp"]) |> length() == 19
      assert Integer.digits(params["start_time"]) |> length() == 19
      assert Integer.digits(params["end_time"]) |> length() == 19
    end

    test "flattens nested resources, scopes, and spans into a single list", %{
      resource_spans: resource_spans,
      source: source
    } do
      [base] = resource_spans
      [scope_spans] = base.scope_spans
      [span] = scope_spans.spans
      events_per_span = length(span.events)

      duped_scope = %{scope_spans | spans: [span, span]}
      duped_resource = %{base | scope_spans: [duped_scope, duped_scope]}
      nested = [duped_resource, duped_resource]

      batch = OtelTrace.handle_batch(nested, source)

      spans = Enum.filter(batch, fn p -> p["metadata"]["type"] == "span" end)
      events = Enum.filter(batch, fn p -> p["metadata"]["type"] == "event" end)

      assert length(spans) == 2 * 2 * 2
      assert length(events) == 2 * 2 * 2 * events_per_span
      assert length(batch) == length(spans) + length(events)
      refute Enum.any?(batch, &is_list/1)
    end

    test "correctly parses resource spans", %{
      source: source
    } do
      request = %Opentelemetry.Proto.Collector.Trace.V1.ExportTraceServiceRequest{
        resource_spans: [
          %Opentelemetry.Proto.Trace.V1.ResourceSpans{
            resource: %Opentelemetry.Proto.Resource.V1.Resource{
              attributes: [
                %Opentelemetry.Proto.Common.V1.KeyValue{
                  key: "cloud.provider",
                  value: %Opentelemetry.Proto.Common.V1.AnyValue{
                    value: {:string_value, "cloudflare"}
                  }
                },
                %Opentelemetry.Proto.Common.V1.KeyValue{
                  key: "cloud.region",
                  value: %Opentelemetry.Proto.Common.V1.AnyValue{
                    value: {:string_value, "earth"}
                  }
                },
                %Opentelemetry.Proto.Common.V1.KeyValue{
                  key: "service.namespace",
                  value: %Opentelemetry.Proto.Common.V1.AnyValue{
                    value: nil
                  }
                },
                %Opentelemetry.Proto.Common.V1.KeyValue{
                  key: "service.version",
                  value: %Opentelemetry.Proto.Common.V1.AnyValue{
                    value: nil
                  }
                }
              ],
              dropped_attributes_count: 0
            },
            scope_spans: [
              %Opentelemetry.Proto.Trace.V1.ScopeSpans{
                scope: %Opentelemetry.Proto.Common.V1.InstrumentationScope{
                  name: "@microlabs/otel-cf-workers",
                  version: "",
                  attributes: [],
                  dropped_attributes_count: 0,
                  __unknown_fields__: []
                },
                spans: [
                  %Opentelemetry.Proto.Trace.V1.Span{
                    trace_id:
                      <<227, 221, 157, 247, 77, 58, 239, 142, 56, 225, 253, 181, 247, 183, 189,
                        119, 143, 30, 227, 94, 253, 211, 135, 252>>,
                    span_id: <<119, 222, 252, 119, 183, 154, 233, 230, 184, 231, 189, 188>>,
                    trace_state: "",
                    parent_span_id: <<219, 158, 187, 245, 189, 26, 225, 205, 221, 223, 141, 245>>,
                    name: "fetch POST api.logflare.app",
                    kind: :SPAN_KIND_CLIENT,
                    start_time_unix_nano: 1_751_301_254_474_000_000,
                    end_time_unix_nano: 1_751_301_254_983_000_000,
                    attributes: [
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "http.request.method",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: {:string_value, "POST"}
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "network.protocol.name",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: {:string_value, "http"}
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "network.protocol.version",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: nil
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "http.request.body.size",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: nil
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "user_agent.original",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: nil
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "http.mime_type",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: {:string_value, "application/json; charset=utf-8"}
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "http.accepts",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: nil
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "http.response.status_code",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: {:int_value, 401}
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "http.response.body.size",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: nil
                        }
                      }
                    ],
                    dropped_attributes_count: 0,
                    events: [],
                    dropped_events_count: 0,
                    links: [],
                    dropped_links_count: 0,
                    status: %Opentelemetry.Proto.Trace.V1.Status{
                      message: "",
                      code: :STATUS_CODE_UNSET,
                      __unknown_fields__: []
                    },
                    flags: 0,
                    __unknown_fields__: []
                  },
                  %Opentelemetry.Proto.Trace.V1.Span{
                    trace_id:
                      <<227, 221, 157, 247, 77, 58, 239, 142, 56, 225, 253, 181, 247, 183, 189,
                        119, 143, 30, 227, 94, 253, 211, 135, 252>>,
                    span_id: <<219, 158, 187, 245, 189, 26, 225, 205, 221, 223, 141, 245>>,
                    trace_state: "",
                    parent_span_id: "",
                    name: "fetchHandler GET",
                    kind: :SPAN_KIND_SERVER,
                    start_time_unix_nano: 1_751_301_254_474_000_000,
                    end_time_unix_nano: 1_751_301_254_983_000_000,
                    attributes: [
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "faas.invocation_id",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: nil
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "http.request.body.size",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: nil
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "user_agent.original",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value:
                            {:string_value,
                             "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:139.0) Gecko/20100101 Firefox/139.0"}
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "http.accepts",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: {:string_value, "gzip, deflate, br, zstd"}
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "url.full",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: {:string_value, "http://localhost:8787/"}
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "server.address",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: {:string_value, "localhost:8787"}
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "http.response.status_code",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: {:int_value, 200}
                        }
                      },
                      %Opentelemetry.Proto.Common.V1.KeyValue{
                        key: "http.response.body.size",
                        value: %Opentelemetry.Proto.Common.V1.AnyValue{
                          value: nil
                        }
                      }
                    ],
                    dropped_attributes_count: 0,
                    events: [],
                    dropped_events_count: 0,
                    links: [],
                    dropped_links_count: 0,
                    status: %Opentelemetry.Proto.Trace.V1.Status{
                      message: "",
                      code: :STATUS_CODE_UNSET
                    },
                    flags: 0
                  }
                ],
                schema_url: ""
              }
            ],
            schema_url: ""
          }
        ]
      }

      converted =
        OtelTrace.handle_batch(request.resource_spans, source)

      span_kinds =
        converted
        |> Enum.filter(fn p -> p["metadata"]["type"] == "span" end)
        |> Enum.map(& &1["kind"])

      assert "Client" in span_kinds
      assert "Server" in span_kinds

      assert converted
             |> Iteraptor.each(
               fn
                 {k, %_{} = v} = self ->
                   raise "contains struct"

                 {[:values | _], v} = self ->
                   raise "contains atom"

                 {[:__unknown_fields__ | _], v} = self ->
                   raise "contains atom"

                 self ->
                   self
               end,
               structs: :keep,
               yield: :all,
               keys: :reverse
             )
    end
  end

  defp update_span([%{scope_spans: [%{spans: [span]} = scope_span]} = resource_span], fun) do
    [%{resource_span | scope_spans: [%{scope_span | spans: [fun.(span)]}]}]
  end

  defp find_type(batch, type), do: Enum.find(batch, &(&1["metadata"]["type"] == type))
end
