defmodule LogflareWeb.ProtobufParserTest do
  use LogflareWeb.ConnCase

  alias LogflareWeb.ProtobufParser
  alias Opentelemetry.Proto.Collector.Logs.V1.ExportLogsServiceRequest
  alias Opentelemetry.Proto.Collector.Metrics.V1.ExportMetricsServiceRequest
  alias Opentelemetry.Proto.Collector.Trace.V1.ExportTraceServiceRequest

  @trace_id "4bf92f3577b34da6a3ce929d0e0e4736"
  @span_id "00f067aa0ba902b7"
  @parent_span_id "b7ad6b7169203331"

  describe "decode/2 with OTLP/JSON" do
    test "reads hex-encoded span ids, as the OTLP/JSON spec sends them", %{conn: conn} do
      body =
        Jason.encode!(%{
          "resourceSpans" => [
            %{
              "scopeSpans" => [
                %{
                  "spans" => [
                    %{
                      "traceId" => @trace_id,
                      "spanId" => @span_id,
                      "parentSpanId" => @parent_span_id,
                      "name" => "checkout",
                      "links" => [%{"traceId" => @trace_id, "spanId" => @parent_span_id}]
                    }
                  ]
                }
              ]
            }
          ]
        })

      conn = assign(conn, :protobuf_schema, ExportTraceServiceRequest)

      assert {:ok, %ExportTraceServiceRequest{resource_spans: [resource_span]}, _conn} =
               ProtobufParser.decode({:ok, body, conn}, :json)

      [%{spans: [span]}] = resource_span.scope_spans
      assert Base.encode16(span.trace_id, case: :lower) == @trace_id
      assert Base.encode16(span.span_id, case: :lower) == @span_id
      assert Base.encode16(span.parent_span_id, case: :lower) == @parent_span_id
      assert [link] = span.links
      assert Base.encode16(link.trace_id, case: :lower) == @trace_id
      assert Base.encode16(link.span_id, case: :lower) == @parent_span_id
    end

    test "reads hex-encoded log record and exemplar ids", %{conn: conn} do
      logs_body =
        Jason.encode!(%{
          "resourceLogs" => [
            %{
              "scopeLogs" => [
                %{"logRecords" => [%{"traceId" => @trace_id, "spanId" => @span_id}]}
              ]
            }
          ]
        })

      conn = assign(conn, :protobuf_schema, ExportLogsServiceRequest)

      assert {:ok, %ExportLogsServiceRequest{resource_logs: [resource_log]}, _conn} =
               ProtobufParser.decode({:ok, logs_body, conn}, :json)

      [%{log_records: [log_record]}] = resource_log.scope_logs
      assert Base.encode16(log_record.trace_id, case: :lower) == @trace_id
      assert Base.encode16(log_record.span_id, case: :lower) == @span_id

      metrics_body =
        Jason.encode!(%{
          "resourceMetrics" => [
            %{
              "scopeMetrics" => [
                %{
                  "metrics" => [
                    %{
                      "name" => "orders.total",
                      "sum" => %{
                        "dataPoints" => [
                          %{
                            "asDouble" => 49.5,
                            "exemplars" => [%{"traceId" => @trace_id, "spanId" => @span_id}]
                          }
                        ]
                      }
                    }
                  ]
                }
              ]
            }
          ]
        })

      conn = assign(conn, :protobuf_schema, ExportMetricsServiceRequest)

      assert {:ok, %ExportMetricsServiceRequest{resource_metrics: [resource_metric]}, _conn} =
               ProtobufParser.decode({:ok, metrics_body, conn}, :json)

      [%{metrics: [metric]}] = resource_metric.scope_metrics
      {:sum, %{data_points: [%{exemplars: [exemplar]}]}} = metric.data
      assert Base.encode16(exemplar.trace_id, case: :lower) == @trace_id
      assert Base.encode16(exemplar.span_id, case: :lower) == @span_id
    end

    test "keeps reading base64-encoded ids", %{conn: conn} do
      trace_id = Base.decode16!(@trace_id, case: :lower)
      span_id = Base.decode16!(@span_id, case: :lower)

      body =
        Jason.encode!(%{
          "resourceSpans" => [
            %{
              "scopeSpans" => [
                %{
                  "spans" => [
                    %{
                      "traceId" => Base.encode64(trace_id),
                      "spanId" => Base.encode64(span_id)
                    }
                  ]
                }
              ]
            }
          ]
        })

      conn = assign(conn, :protobuf_schema, ExportTraceServiceRequest)

      assert {:ok, %ExportTraceServiceRequest{resource_spans: [resource_span]}, _conn} =
               ProtobufParser.decode({:ok, body, conn}, :json)

      [%{spans: [span]}] = resource_span.scope_spans
      assert span.trace_id == trace_id
      assert span.span_id == span_id
    end
  end
end
