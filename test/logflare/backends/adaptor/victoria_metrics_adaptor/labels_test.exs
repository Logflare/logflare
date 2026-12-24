defmodule Logflare.Backends.Adaptor.VictoriaMetricsAdaptor.LabelsTest do
  use ExUnit.Case, async: true

  import Logflare.Factory

  alias Logflare.Backends.Adaptor.VictoriaMetricsAdaptor.Labels
  alias Logflare.LogEvent

  setup do
    [source: build(:source, name: "myservice", token: Ecto.UUID.generate() |> String.to_atom())]
  end

  describe "for_event/2" do
    test "labels series with the source and the service resource attributes", %{source: source} do
      resource = %{
        "service.name" => "checkout",
        "service.namespace" => "shop",
        "service.instance.id" => "checkout-1",
        "host.name" => "node-1"
      }

      assert labels(source: source, resource: resource) == %{
               "source" => to_string(source.token),
               "source_name" => "myservice",
               "job" => "shop/checkout",
               "instance" => "checkout-1"
             }
    end

    test "uses service.name alone as job when there is no namespace", %{source: source} do
      labels = labels(source: source, resource: %{"service.name" => "checkout"})
      assert labels["job"] == "checkout"
      refute Map.has_key?(labels, "instance")
    end

    test "exports resource attributes promoted by the source's copy fields", %{source: source} do
      source = %{
        source
        | transform_copy_fields:
            "resource._k8s_pod_name:attributes.k8s_pod_name\n" <>
              "resource._k8s_pod_name:resource._service_instance_id"
      }

      labels =
        :metric_event
        |> build(source: source, resource: %{"k8s.pod.name" => "checkout-1"})
        |> LogEvent.apply_copy_fields(source)
        |> Labels.for_event(%{})
        |> Map.new()

      assert %{"k8s_pod_name" => "checkout-1", "instance" => "checkout-1"} = labels
    end

    test "static labels win over attributes", %{source: source} do
      attributes = %{"env" => "staging", "queue" => "default"}
      labels = labels([source: source, attributes: attributes], %{"env" => "prod"})
      assert %{"env" => "prod", "queue" => "default"} = labels
    end

    test "keeps attributes and static labels with reserved names as exported_", %{source: source} do
      attributes = %{"source" => "client", "exported_source" => "proxy", "source_name" => "up"}
      labels = labels([source: source, attributes: attributes], %{"job" => "static"})

      assert %{
               "source_name" => "myservice",
               "exported_source_name" => "up",
               "exported_source" => "proxy",
               "exported_exported_source" => "client",
               "exported_job" => "static"
             } = labels

      refute Map.has_key?(labels, "job")
    end
  end

  describe "normalize/1" do
    test "keeps non-empty UTF-8 strings, numbers and booleans" do
      assert Labels.normalize(%{
               "queue" => "défaut",
               "retry" => true,
               "ratio" => 1000.0,
               "http.route" => "/",
               "1st" => 1,
               "" => "x",
               "empty" => "",
               "raw" => <<255>>,
               "tags" => ["a"],
               "http" => %{"method" => "GET"}
             }) == %{
               "queue" => "défaut",
               "retry" => "true",
               "ratio" => "1000",
               "http_route" => "/",
               "_1st" => "1"
             }
    end

    test "gives no labels without a map" do
      assert Labels.normalize(nil) == %{}
    end
  end

  test "metric_name/1 converts names into Prometheus identifiers" do
    assert Labels.metric_name("http.server.duration") == "http_server_duration"
    assert Labels.metric_name("9lives.req/sec-é:x") == "_9lives_req_sec___:x"
  end

  test "format_float/1 uses plain decimals" do
    assert Enum.map([1.0e-9, 0.005, 2.5, 1000.0, 10], &Labels.format_float/1) ==
             ["0.000000001", "0.005", "2.5", "1000", "10"]
  end

  defp labels(attrs, static_labels \\ %{}) do
    :metric_event |> build(attrs) |> Labels.for_event(static_labels) |> Map.new()
  end
end
