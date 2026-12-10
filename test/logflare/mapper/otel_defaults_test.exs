defmodule Logflare.Mapper.OtelDefaultsTest do
  use ExUnit.Case, async: true

  alias Logflare.LogEvent.TypeDetection
  alias Logflare.Mapper
  alias Logflare.Mapper.MappingConfig.OutputFormat
  alias Logflare.Mapper.OtelDefaults

  setup_all do
    {:ok,
     log: compile_map_output(:log),
     metric: compile_map_output(:metric),
     trace: compile_map_output(:trace)}
  end

  describe "for_type/1" do
    test "returns a MappingConfig with the matching RowBinary output" do
      for event_type <- [:log, :metric, :trace] do
        assert %Mapper.MappingConfig{
                 output: %OutputFormat{
                   format: :ch_row_binary,
                   row_type: ^event_type
                 }
               } = OtelDefaults.for_type(event_type)
      end
    end

    test "raises for unknown log type" do
      assert_raise FunctionClauseError, fn ->
        apply(OtelDefaults, :for_type, [:unknown])
      end
    end
  end

  describe "for_type/2" do
    test "selects the output format over the same fields" do
      for event_type <- [:log, :metric, :trace] do
        base = OtelDefaults.for_type(event_type)

        assert %Mapper.MappingConfig{
                 fields: fields,
                 output: %OutputFormat{format: :ch_row_binary, row_type: ^event_type}
               } = OtelDefaults.for_type(event_type, :ch_row_binary)

        assert fields == base.fields

        assert %Mapper.MappingConfig{
                 fields: fields,
                 output: %OutputFormat{format: :ndjson, row_type: ^event_type}
               } = OtelDefaults.for_type(event_type, :ndjson)

        assert fields == Mapper.MappingConfig.with_timestamp_precision(base, 6).fields

        assert %Mapper.MappingConfig{output: nil} = OtelDefaults.for_type(event_type, :map)
      end
    end
  end

  describe "logs mapping" do
    test "resolves scalar fields from OTEL-style payload", %{log: compiled} do
      payload = %{
        "event_message" => "Something happened",
        "project" => "abcdefghijklmnopqrst",
        "trace_id" => "abc123",
        "span_id" => "def456",
        "metadata" => %{"level" => "error"},
        "timestamp" => 1_700_000_000_000_000
      }

      result = Mapper.map(payload, compiled)

      assert result["event_message"] == "Something happened"
      assert result["project"] == "abcdefghijklmnopqrst"
      assert result["trace_id"] == "abc123"
      assert result["span_id"] == "def456"
      assert result["severity_text"] == "ERROR"
      assert result["severity_number"] == 17
      assert result["timestamp"] == 1_700_000_000_000_000_000
    end

    test "resolves trace_id and span_id nested under metadata", %{log: compiled} do
      payload = %{
        "event_message" => "tenant initialized",
        "metadata" => %{
          "span_id" => "871fc6072c5b6002",
          "trace_id" => "01a242e4a2c47e0cb8f64e0b6a1a22a6"
        }
      }

      result = Mapper.map(payload, compiled)

      assert result["trace_id"] == payload["metadata"]["trace_id"]
      assert result["span_id"] == payload["metadata"]["span_id"]
    end

    test "prefers top-level and metadata.otel_* trace ids over metadata.trace_id", %{
      log: compiled
    } do
      metadata = %{"trace_id" => "meta-trace", "span_id" => "meta-span"}

      for {trace_key, span_key} <- [
            {"trace_id", "span_id"},
            {"traceId", "spanId"},
            {"otel_trace_id", "otel_span_id"}
          ] do
        top_level =
          Mapper.map(
            %{trace_key => "top-trace", span_key => "top-span", "metadata" => metadata},
            compiled
          )

        assert top_level["trace_id"] == "top-trace"
        assert top_level["span_id"] == "top-span"
      end

      otel =
        Mapper.map(
          %{
            "metadata" =>
              Map.merge(metadata, %{
                "otel_trace_id" => "otel-trace",
                "otel_span_id" => "otel-span"
              })
          },
          compiled
        )

      assert otel["trace_id"] == "otel-trace"
      assert otel["span_id"] == "otel-span"
    end

    test "applies defaults for missing fields", %{log: compiled} do
      result = Mapper.map(%{"event_message" => "hello"}, compiled)

      assert result["project"] == ""
      assert result["trace_id"] == ""
      assert result["trace_flags"] == 0
      assert result["severity_text"] == "INFO"
      assert result["severity_number"] == 9
      assert result["service_name"] == ""
    end

    test "produces log_attributes with exclude_keys and elevate_keys", %{log: compiled} do
      payload = %{
        "id" => "should-be-excluded",
        "event_message" => "also excluded",
        "timestamp" => 123,
        "project" => "proj",
        "metadata" => %{"level" => "info", "request_id" => "req-1"},
        "extra_field" => "kept"
      }

      result = Mapper.map(payload, compiled)
      log_attrs = result["log_attributes"]

      refute Map.has_key?(log_attrs, "id")
      refute Map.has_key?(log_attrs, "event_message")
      refute Map.has_key?(log_attrs, "timestamp")
      assert log_attrs["extra_field"] == "kept"
      assert log_attrs["project"] == "proj"
      assert log_attrs["level"] == "info"
      assert log_attrs["request_id"] == "req-1"
    end

    test "builds resource_attributes via pick entries", %{log: compiled} do
      payload = %{
        "event_message" => "test",
        "project" => "proj-123",
        "service_name" => "my-svc",
        "metadata" => %{"region" => "us-east-1"}
      }

      result = Mapper.map(payload, compiled)
      res_attrs = result["resource_attributes"]

      assert res_attrs["project"] == "proj-123"
      assert res_attrs["service_name"] == "my-svc"
      assert res_attrs["region"] == "us-east-1"
    end

    test "coalesces severity_text from different paths", %{log: compiled} do
      result1 = Mapper.map(%{"level" => "warn"}, compiled)
      assert result1["severity_text"] == "WARN"

      result2 = Mapper.map(%{"severityText" => "debug"}, compiled)
      assert result2["severity_text"] == "DEBUG"
    end

    test "resolves host from a resource-scoped key", %{log: compiled} do
      payload = %{"resource" => %{"host" => "ip-10-0-1-129.internal"}}

      assert Mapper.map(payload, compiled)["resource_attributes"]["host"] ==
               "ip-10-0-1-129.internal"
    end

    test "prefers metadata host over a resource-scoped host", %{log: compiled} do
      payload = %{
        "metadata" => %{"host" => "from-metadata"},
        "resource" => %{"host" => "from-resource"}
      }

      assert Mapper.map(payload, compiled)["resource_attributes"]["host"] == "from-metadata"
    end
  end

  describe "attribute maps elevate both metadata and attributes" do
    test "children of attributes land unprefixed", %{log: log, metric: metric, trace: trace} do
      payload = %{
        "attributes" => %{"_flow_name" => "branch-creation", "busy_ns" => 705_777_024_470},
        "metadata" => %{"type" => "span"},
        "timestamp" => 1_775_591_051_937_363
      }

      for {compiled, field} <- [
            {log, "log_attributes"},
            {metric, "attributes"},
            {trace, "span_attributes"}
          ] do
        attrs = Mapper.map(payload, compiled)[field]

        assert attrs["_flow_name"] == "branch-creation"
        assert attrs["busy_ns"] == "705777024470"
        assert attrs["type"] == "span"
        refute Map.has_key?(attrs, "attributes._flow_name")
        refute Map.has_key?(attrs, "attributes")
      end
    end

    test "metadata wins over attributes on a duplicate child key", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "attributes" => %{"shared" => "from-attributes", "only_attrs" => "a"},
        "metadata" => %{"shared" => "from-metadata", "only_meta" => "m"},
        "timestamp" => 1_775_591_051_937_363
      }

      for {compiled, field} <- [
            {log, "log_attributes"},
            {metric, "attributes"},
            {trace, "span_attributes"}
          ] do
        attrs = Mapper.map(payload, compiled)[field]

        assert attrs["shared"] == "from-metadata"
        assert attrs["only_attrs"] == "a"
        assert attrs["only_meta"] == "m"
      end
    end

    test "a metadata.source child is not shadowed by the root-level source token", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "source" => "9a1c7e40-3b62-4f18-8d5a-1c0b4e7f2a96",
        "event_message" => "worker ingress request",
        "metadata" => %{"source" => "worker_ingress_logs", "level" => "info"},
        "timestamp" => 1_775_591_051_937_363
      }

      for {compiled, field} <- [
            {log, "log_attributes"},
            {metric, "attributes"},
            {trace, "span_attributes"}
          ] do
        attrs = Mapper.map(payload, compiled)[field]

        assert attrs["source"] == "worker_ingress_logs", "#{field} lost metadata.source"
      end
    end

    test "a non-map attributes value is preserved as a literal key", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "attributes" => "not-a-map",
        "metadata" => %{"type" => "span"},
        "timestamp" => 1_775_591_051_937_363
      }

      for {compiled, field} <- [
            {log, "log_attributes"},
            {metric, "attributes"},
            {trace, "span_attributes"}
          ] do
        attrs = Mapper.map(payload, compiled)[field]

        assert attrs["attributes"] == "not-a-map"
        assert attrs["type"] == "span"
      end
    end
  end

  describe "attribute maps exclude envelopes that have their own columns" do
    setup do
      payload = %{
        "level" => "info",
        "resource" => %{"host" => "h1", "schema_url" => "https://otel.io/schemas/1.21.0"},
        "scope" => %{
          "name" => "svc",
          "version" => "1.2.3",
          "schema_url" => "https://otel.io/schemas/1.21.0",
          "attributes" => %{"library.language" => "rust"}
        },
        "timestamp" => 1_775_591_051_937_363
      }

      {:ok, payload: payload}
    end

    test "no attribute map carries resource.* keys", %{
      log: log,
      metric: metric,
      trace: trace,
      payload: payload
    } do
      for {compiled, field} <- [
            {log, "log_attributes"},
            {metric, "attributes"},
            {trace, "span_attributes"}
          ] do
        attrs = Mapper.map(payload, compiled)[field]

        assert Enum.filter(Map.keys(attrs), &String.starts_with?(&1, "resource")) == [],
               "#{field} still carries resource.* keys"
      end
    end

    test "resource data still reaches resource_attributes in full", %{
      log: log,
      metric: metric,
      trace: trace,
      payload: payload
    } do
      for compiled <- [log, metric, trace] do
        res_attrs = Mapper.map(payload, compiled)["resource_attributes"]

        assert res_attrs["host"] == "h1"
        assert res_attrs["schema_url"] == "https://otel.io/schemas/1.21.0"
      end
    end

    test "log and metric attribute maps drop scope.* since they have scope_attributes", %{
      log: log,
      metric: metric,
      payload: payload
    } do
      for {compiled, field} <- [{log, "log_attributes"}, {metric, "attributes"}] do
        result = Mapper.map(payload, compiled)

        assert Enum.filter(Map.keys(result[field]), &String.starts_with?(&1, "scope")) == [],
               "#{field} still carries scope.* keys"

        assert result["scope_attributes"] == %{"library.language" => "rust"}
        assert result["scope_schema_url"] == "https://otel.io/schemas/1.21.0"
        assert result["scope_name"] == "svc"
      end
    end

    test "trace span_attributes keeps scope.* because traces have no scope_attributes column",
         %{trace: compiled, payload: payload} do
      result = Mapper.map(payload, compiled)

      refute Map.has_key?(result, "scope_attributes")
      refute Map.has_key?(result, "scope_schema_url")

      # These would be lost entirely if `scope` were excluded here.
      assert result["span_attributes"]["scope.schema_url"] ==
               "https://otel.io/schemas/1.21.0"

      assert result["span_attributes"]["scope.attributes.library.language"] == "rust"
    end
  end

  describe "resource_attributes merges the raw resource map with pick entries" do
    test "keeps uncurated resource keys alongside curated ones", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "project" => "supadev",
        "resource" => %{
          "_flow_name" => "branch-creation",
          "_instance_color" => "green",
          "_project_region" => "eu-central-1",
          "_service_name" => "supadev",
          "_supadev_nix_hash" => "9f9ab3c7408383251aae7378698b31e6",
          "_telemetry_sdk_language" => "rust",
          "_telemetry_sdk_name" => "opentelemetry",
          "_telemetry_sdk_version" => "0.31.0",
          "environment" => "staging",
          "host" => "ip-10-0-1-129.eu-central-1.compute.internal"
        },
        "timestamp" => 1_775_591_051_937_363
      }

      for compiled <- [log, metric, trace] do
        res_attrs = Mapper.map(payload, compiled)["resource_attributes"]

        assert map_size(res_attrs) == 11

        for key <- ~w(
              _flow_name _instance_color _supadev_nix_hash
              _telemetry_sdk_language _telemetry_sdk_name _telemetry_sdk_version
            ) do
          assert Map.has_key?(res_attrs, key), "missing uncurated key #{key}"
        end

        refute Map.has_key?(res_attrs, "_project_region")
        refute Map.has_key?(res_attrs, "_service_name")

        assert res_attrs["project"] == "supadev"
        assert res_attrs["region"] == "eu-central-1"
        assert res_attrs["service_name"] == "supadev"
        assert res_attrs["environment"] == "staging"
        assert res_attrs["host"] == "ip-10-0-1-129.eu-central-1.compute.internal"
      end
    end

    test "pick entries win over a colliding raw resource key", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "metadata" => %{"environment" => "from-metadata"},
        "resource" => %{"environment" => "from-resource", "uncurated" => "kept"},
        "timestamp" => 1_775_591_051_937_363
      }

      for compiled <- [log, metric, trace] do
        res_attrs = Mapper.map(payload, compiled)["resource_attributes"]

        assert res_attrs["environment"] == "from-metadata"
        assert res_attrs["uncurated"] == "kept"
      end
    end

    test "still yields the pick map alone when resource is absent", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{"project" => "proj", "timestamp" => 1_775_591_051_937_363}

      for compiled <- [log, metric, trace] do
        assert Mapper.map(payload, compiled)["resource_attributes"] == %{"project" => "proj"}
      end
    end

    test "still yields the raw resource map alone when no pick entry resolves", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "resource" => %{"only_uncurated" => "v"},
        "timestamp" => 1_775_591_051_937_363
      }

      for compiled <- [log, metric, trace] do
        assert Mapper.map(payload, compiled)["resource_attributes"] == %{"only_uncurated" => "v"}
      end
    end

    test "drops the underscore-namespaced duplicates that have a curated alias", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "resource" => %{"_project_region" => "eu-central-1", "_service_name" => "supadev"},
        "timestamp" => 1_775_591_051_937_363
      }

      for compiled <- [log, metric, trace] do
        res_attrs = Mapper.map(payload, compiled)["resource_attributes"]

        assert res_attrs == %{"region" => "eu-central-1", "service_name" => "supadev"}
      end
    end

    test "a resource-scoped value is dropped when metadata wins its curated alias", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "metadata" => %{"region" => "us-east-1"},
        "resource" => %{"_project_region" => "eu-central-1"},
        "timestamp" => 1_775_591_051_937_363
      }

      for compiled <- [log, metric, trace] do
        res_attrs = Mapper.map(payload, compiled)["resource_attributes"]

        assert res_attrs == %{"region" => "us-east-1"}
      end
    end

    test "flattens nested resource values to dot keys", %{log: log, metric: metric, trace: trace} do
      payload = %{
        "project" => "proj",
        "resource" => %{"nested" => %{"deep" => true}, "port" => 8080},
        "timestamp" => 1_775_591_051_937_363
      }

      for compiled <- [log, metric, trace] do
        res_attrs = Mapper.map(payload, compiled)["resource_attributes"]

        assert res_attrs["nested.deep"] == "true"
        assert res_attrs["port"] == "8080"
        assert res_attrs["project"] == "proj"
      end
    end
  end

  describe "service_name resolution across all event types" do
    test "resolves an underscore-namespaced resource key", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{"resource" => %{"_service_name" => "supadev", "environment" => "staging"}}

      for compiled <- [log, metric, trace] do
        result = Mapper.map(payload, compiled)

        assert result["service_name"] == "supadev"
        assert result["resource_attributes"]["service_name"] == "supadev"
      end
    end

    test "prefers the OTEL-standard path over the underscore form", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "resource" => %{"service" => %{"name" => "standard"}, "_service_name" => "underscore"}
      }

      for compiled <- [log, metric, trace] do
        result = Mapper.map(payload, compiled)

        assert result["service_name"] == "standard"
        assert result["resource_attributes"]["service_name"] == "standard"
      end
    end

    test "prefers the underscore-namespaced resource key over a top-level service_name", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "service_name" => "top-level",
        "resource" => %{"_service_name" => "underscore"}
      }

      for compiled <- [log, metric, trace] do
        result = Mapper.map(payload, compiled)

        assert result["service_name"] == "underscore"
        assert result["resource_attributes"]["service_name"] == "underscore"
      end
    end

    test "resolves service_name nested under metadata", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{"metadata" => %{"service_name" => "auth"}}

      for compiled <- [log, metric, trace] do
        result = Mapper.map(payload, compiled)

        assert result["service_name"] == payload["metadata"]["service_name"]

        assert result["resource_attributes"]["service_name"] ==
                 payload["metadata"]["service_name"]
      end
    end

    test "prefers a top-level service_name over metadata.service_name", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{"service_name" => "top-level", "metadata" => %{"service_name" => "nested"}}

      for compiled <- [log, metric, trace] do
        result = Mapper.map(payload, compiled)

        assert result["service_name"] == "top-level"
        assert result["resource_attributes"]["service_name"] == "top-level"
      end
    end

    test "cluster and environment resolve from Kubernetes metadata keys", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "metadata" => %{"kubernetes_cluster_name" => "auth-amer-use1", "env" => "staging"}
      }

      for compiled <- [log, metric, trace] do
        res_attrs = Mapper.map(payload, compiled)["resource_attributes"]

        assert res_attrs["cluster"] == payload["metadata"]["kubernetes_cluster_name"]
        assert res_attrs["environment"] == payload["metadata"]["env"]
      end
    end

    test "kubernetes_cluster_name sits between metadata cluster keys and top-level keys", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      k8s = %{
        "cluster" => "clus-top",
        "metadata" => %{"kubernetes_cluster_name" => "auth-amer-use1"},
        "resource" => %{"cluster" => "clus-res"}
      }

      context = put_in(k8s, ["metadata", "context"], %{"cluster" => "clus-ctx"})

      for compiled <- [log, metric, trace] do
        assert Mapper.map(k8s, compiled)["resource_attributes"]["cluster"] == "auth-amer-use1"
        assert Mapper.map(context, compiled)["resource_attributes"]["cluster"] == "clus-ctx"
      end
    end

    test "environment prefers existing keys over metadata.env", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "metadata" => %{"env" => "staging"},
        "resource" => %{"environment" => "prod"}
      }

      for compiled <- [log, metric, trace] do
        assert Mapper.map(payload, compiled)["resource_attributes"]["environment"] == "prod"
      end
    end

    test "environment resolves from a resource-scoped key", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{"resource" => %{"environment" => "staging"}}

      for compiled <- [log, metric, trace] do
        assert Mapper.map(payload, compiled)["resource_attributes"]["environment"] == "staging"
      end
    end

    test "environment prefers metadata over a resource-scoped key", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "metadata" => %{"environment" => "prod"},
        "resource" => %{"environment" => "staging"}
      }

      for compiled <- [log, metric, trace] do
        assert Mapper.map(payload, compiled)["resource_attributes"]["environment"] == "prod"
      end
    end

    test "cluster and node resolve from top-level and resource-scoped keys", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      top_level = %{"cluster" => "clus-top", "node" => "node-top"}
      resource_scoped = %{"resource" => %{"cluster" => "clus-res", "node" => "node-res"}}
      metadata_context = %{"metadata" => %{"context" => %{"cluster" => "clus-ctx"}}}

      for compiled <- [log, metric, trace] do
        top = Mapper.map(top_level, compiled)["resource_attributes"]
        assert top["cluster"] == "clus-top"
        assert top["node"] == "node-top"

        res = Mapper.map(resource_scoped, compiled)["resource_attributes"]
        assert res["cluster"] == "clus-res"
        assert res["node"] == "node-res"

        ctx = Mapper.map(metadata_context, compiled)["resource_attributes"]
        assert ctx["cluster"] == "clus-ctx"
      end
    end

    test "cluster and node prefer metadata over top-level and resource keys", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "cluster" => "clus-top",
        "node" => "node-top",
        "metadata" => %{
          "cluster" => "clus-meta",
          "node" => "node-meta",
          "context" => %{"vm" => %{"node" => "node-vm"}}
        },
        "resource" => %{"cluster" => "clus-res", "node" => "node-res"}
      }

      for compiled <- [log, metric, trace] do
        res_attrs = Mapper.map(payload, compiled)["resource_attributes"]

        assert res_attrs["cluster"] == "clus-meta"
        assert res_attrs["node"] == "node-meta"
      end
    end

    test "region resolves a resource-scoped key", %{log: log, metric: metric, trace: trace} do
      payload = %{"resource" => %{"region" => "ap-southeast-2"}}

      for compiled <- [log, metric, trace] do
        assert Mapper.map(payload, compiled)["resource_attributes"]["region"] == "ap-southeast-2"
      end
    end

    test "region prefers the generic resource key over the underscore-namespaced form", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "resource" => %{"region" => "ap-southeast-2", "_project_region" => "eu-central-1"}
      }

      for compiled <- [log, metric, trace] do
        assert Mapper.map(payload, compiled)["resource_attributes"]["region"] == "ap-southeast-2"
      end
    end

    test "region resolves an underscore-namespaced resource key", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{"resource" => %{"_project_region" => "eu-central-1"}}

      for compiled <- [log, metric, trace] do
        assert Mapper.map(payload, compiled)["resource_attributes"]["region"] == "eu-central-1"
      end
    end

    test "region prefers metadata over the underscore-namespaced resource key", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "metadata" => %{"region" => "us-east-1"},
        "resource" => %{"_project_region" => "eu-central-1"}
      }

      for compiled <- [log, metric, trace] do
        assert Mapper.map(payload, compiled)["resource_attributes"]["region"] == "us-east-1"
      end
    end

    test "falls back to journald identifiers", %{log: log, metric: metric, trace: trace} do
      for compiled <- [log, metric, trace] do
        assert Mapper.map(%{"SYSLOG_IDENTIFIER" => "postgres"}, compiled)["service_name"] ==
                 "postgres"

        assert Mapper.map(%{"_SYSTEMD_UNIT" => "pgbouncer.service"}, compiled)["service_name"] ==
                 "pgbouncer.service"
      end
    end

    test "metadata.service_name wins over journald identifiers but not resource.name or metadata.context",
         %{
           log: log,
           metric: metric,
           trace: trace
         } do
      journald = %{
        "SYSLOG_IDENTIFIER" => "postgres",
        "_SYSTEMD_UNIT" => "pgbouncer.service",
        "metadata" => %{"service_name" => "auth"}
      }

      context =
        put_in(journald, ["metadata", "context"], %{"service" => "ctx-service"})

      resource_name = Map.put(journald, "resource", %{"name" => "res-name"})

      for compiled <- [log, metric, trace] do
        assert Mapper.map(journald, compiled)["service_name"] == "auth"
        assert Mapper.map(context, compiled)["service_name"] == "ctx-service"
        assert Mapper.map(resource_name, compiled)["service_name"] == "res-name"
      end
    end
  end

  describe "resource_attributes pick entries are consistent across event types" do
    test "every type resolves the shared curated keys", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{
        "app_id" => "app-1",
        "machine_id" => "mach-1",
        "organization_id" => "org-1",
        "organization_slug" => "acme",
        "project" => "proj-1",
        "metadata" => %{
          "cluster" => "clus-1",
          "context" => %{"host" => "host-1", "vm" => %{"node" => "node-1"}},
          "environment" => "staging",
          "instance_id" => "inst-1",
          "region" => "us-east-1",
          "vector_file" => "/var/log/app.log",
          "vector_host" => "collector-1"
        }
      }

      shared_keys = ~w(
        application_id cluster environment host instance_id machine_id node
        organization_id organization_slug project region vector_file vector_host
      )

      for compiled <- [log, metric, trace] do
        res_attrs = Mapper.map(payload, compiled)["resource_attributes"]

        for key <- shared_keys do
          assert Map.has_key?(res_attrs, key), "missing #{key} in #{inspect(res_attrs)}"
        end

        assert res_attrs["application_id"] == "app-1"
        assert res_attrs["cluster"] == "clus-1"
        assert res_attrs["environment"] == "staging"
        assert res_attrs["host"] == "host-1"
        assert res_attrs["instance_id"] == "inst-1"
        assert res_attrs["machine_id"] == "mach-1"
        assert res_attrs["node"] == "node-1"
        assert res_attrs["organization_id"] == "org-1"
        assert res_attrs["organization_slug"] == "acme"
        assert res_attrs["project"] == "proj-1"
        assert res_attrs["region"] == "us-east-1"
        assert res_attrs["vector_file"] == "/var/log/app.log"
        assert res_attrs["vector_host"] == "collector-1"
      end
    end

    test "log uses application_name while metric and trace use application", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{"app_name" => "supadev"}

      assert Mapper.map(payload, log)["resource_attributes"]["application_name"] == "supadev"

      for compiled <- [metric, trace] do
        assert Mapper.map(payload, compiled)["resource_attributes"]["application"] == "supadev"
      end
    end

    test "the field config is shared across types, differing only by the application key" do
      [log, metric, trace] =
        for event_type <- [:log, :metric, :trace] do
          Enum.find(
            OtelDefaults.for_type(event_type).fields,
            &(&1.name == "resource_attributes")
          )
        end

      assert metric == trace
      assert %{log | pick: nil} == %{metric | pick: nil}

      renamed =
        Enum.map(log.pick, fn
          %{key: "application_name"} = entry -> %{entry | key: "application"}
          entry -> entry
        end)

      assert renamed == metric.pick
    end

    test "project resolves from metadata.tenantId in every type", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      payload = %{"metadata" => %{"tenantId" => "tenant-1"}}

      for compiled <- [log, metric, trace] do
        result = Mapper.map(payload, compiled)

        assert result["project"] == "tenant-1"
        assert result["resource_attributes"]["project"] == "tenant-1"
      end
    end

    test "project resolves from metadata.project_ref, projectRef and tenant_id in every type", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      for compiled <- [log, metric, trace],
          {key, value} <- [
            {"project_ref", "ref-1"},
            {"projectRef", "ref-2"},
            {"tenant_id", "tenant-2"}
          ] do
        result = Mapper.map(%{"metadata" => %{key => value}}, compiled)

        assert result["project"] == value
        assert result["resource_attributes"]["project"] == value
      end
    end

    test "project prefers top-level and metadata.project over the metadata fallbacks", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      metadata = %{"project_ref" => "ref-1", "projectRef" => "ref-2", "tenant_id" => "tenant-2"}

      for compiled <- [log, metric, trace] do
        top_level = Mapper.map(%{"project" => "top", "metadata" => metadata}, compiled)
        assert top_level["project"] == "top"
        assert top_level["resource_attributes"]["project"] == "top"

        nested =
          Mapper.map(%{"metadata" => Map.put(metadata, "project", "nested")}, compiled)

        assert nested["project"] == "nested"
        assert nested["resource_attributes"]["project"] == "nested"
      end
    end

    test "project resolves the metadata fallbacks in order", %{
      log: log,
      metric: metric,
      trace: trace
    } do
      ordered = [
        {"project_ref", "ref-1"},
        {"projectRef", "ref-2"},
        {"tenant", "tenant-1"},
        {"tenantId", "tenant-2"},
        {"tenant_id", "tenant-3"}
      ]

      for compiled <- [log, metric, trace],
          {{_key, expected}, index} <- Enum.with_index(ordered) do
        metadata = ordered |> Enum.drop(index) |> Map.new()
        result = Mapper.map(%{"metadata" => metadata}, compiled)

        assert result["project"] == expected
        assert result["resource_attributes"]["project"] == expected
      end
    end
  end

  describe "metrics mapping" do
    test "resolves metric fields", %{metric: compiled} do
      payload = %{
        "metric_name" => "http_requests_total",
        "metric_description" => "Total HTTP requests",
        "metric_unit" => "1",
        "value" => 42.5,
        "count" => 100,
        "project" => "abcdefghijklmnopqrst",
        "timestamp" => 1_700_000_000_000_000
      }

      result = Mapper.map(payload, compiled)

      assert result["metric_name"] == "http_requests_total"
      assert result["metric_description"] == "Total HTTP requests"
      assert result["metric_unit"] == "1"
      assert result["value"] == 42.5
      assert result["count"] == 100
      assert result["project"] == "abcdefghijklmnopqrst"
    end

    test "infers metric_type from structural cues", %{metric: compiled} do
      result_gauge = Mapper.map(%{"gauge" => %{"value" => 1.0}}, compiled)
      assert result_gauge["metric_type"] == 1

      result_sum = Mapper.map(%{"sum" => %{"value" => 5.0}}, compiled)
      assert result_sum["metric_type"] == 2

      result_hist = Mapper.map(%{"histogram" => %{"count" => 10}}, compiled)
      assert result_hist["metric_type"] == 3

      result_exp =
        Mapper.map(%{"exponential_histogram" => %{"count" => 10}}, compiled)

      assert result_exp["metric_type"] == 4

      result_summary = Mapper.map(%{"summary" => %{"count" => 5}}, compiled)
      assert result_summary["metric_type"] == 5
    end

    test "defaults numeric fields to zero", %{metric: compiled} do
      result = Mapper.map(%{}, compiled)

      assert result["value"] == 0
      assert result["count"] == 0
      assert result["sum"] == 0
      assert result["min"] == 0
      assert result["max"] == 0
      assert result["scale"] == 0
      assert result["zero_count"] == 0
      assert result["flags"] == 0
    end

    test "resolves histogram bucket_counts and explicit_bounds", %{metric: compiled} do
      payload = %{
        "bucket_counts" => [1, 5, 10, 3, 0],
        "explicit_bounds" => [0.0, 5.0, 10.0, 25.0]
      }

      result = Mapper.map(payload, compiled)

      assert result["bucket_counts"] == [1, 5, 10, 3, 0]
      assert result["explicit_bounds"] == [0.0, 5.0, 10.0, 25.0]
    end

    test "resolves exponential histogram bucket counts from nested paths", %{metric: compiled} do
      payload = %{
        "exponential_histogram" => %{
          "positive" => %{"bucket_counts" => [2, 4, 8]},
          "negative" => %{"bucket_counts" => [1, 3, 5]}
        }
      }

      result = Mapper.map(payload, compiled)

      assert result["positive_bucket_counts"] == [2, 4, 8]
      assert result["negative_bucket_counts"] == [1, 3, 5]
    end

    test "resolves summary quantile fields", %{metric: compiled} do
      payload = %{
        "summary" => %{
          "quantile_values" => [1.5, 2.5, 9.9],
          "quantiles" => [0.5, 0.9, 0.99]
        }
      }

      result = Mapper.map(payload, compiled)

      assert result["quantile_values"] == [1.5, 2.5, 9.9]
      assert result["quantiles"] == [0.5, 0.9, 0.99]
    end

    test "decomposes exemplars into parallel arrays", %{metric: compiled} do
      payload = %{
        "exemplars" => [
          %{
            "filtered_attributes" => %{"key" => "val1"},
            "time_unix_nano" => 1_700_000_000_000_000_000,
            "value" => 42.5,
            "span_id" => "span-1",
            "trace_id" => "trace-1"
          },
          %{
            "filtered_attributes" => %{"key" => "val2"},
            "time_unix_nano" => 1_700_000_001_000_000_000,
            "value" => 99.0,
            "span_id" => "span-2",
            "trace_id" => "trace-2"
          }
        ]
      }

      result = Mapper.map(payload, compiled)

      assert result["exemplars.filtered_attributes"] == [
               %{"key" => "val1"},
               %{"key" => "val2"}
             ]

      assert result["exemplars.time_unix"] == [
               1_700_000_000_000_000_000,
               1_700_000_001_000_000_000
             ]

      assert result["exemplars.value"] == [42.5, 99.0]
      assert result["exemplars.span_id"] == ["span-1", "span-2"]
      assert result["exemplars.trace_id"] == ["trace-1", "trace-2"]
    end

    test "defaults array fields to empty lists when missing", %{metric: compiled} do
      result = Mapper.map(%{}, compiled)

      assert result["bucket_counts"] == []
      assert result["explicit_bounds"] == []
      assert result["positive_bucket_counts"] == []
      assert result["negative_bucket_counts"] == []
      assert result["quantile_values"] == []
      assert result["quantiles"] == []
      assert result["exemplars.filtered_attributes"] == []
      assert result["exemplars.time_unix"] == []
      assert result["exemplars.value"] == []
      assert result["exemplars.span_id"] == []
      assert result["exemplars.trace_id"] == []
    end
  end

  describe "traces mapping" do
    test "resolves trace fields from OTEL-style payload", %{trace: compiled} do
      payload = %{
        "trace_id" => "trace-abc",
        "span_id" => "span-def",
        "parent_span_id" => "span-parent",
        "span_name" => "GET /api/users",
        "span_kind" => "Server",
        "duration" => 1500,
        "status" => %{"code" => "OK", "message" => "success"},
        "project" => "abcdefghijklmnopqrst",
        "timestamp" => 1_700_000_000_000_000
      }

      result = Mapper.map(payload, compiled)

      assert result["trace_id"] == "trace-abc"
      assert result["span_id"] == "span-def"
      assert result["parent_span_id"] == "span-parent"
      assert result["span_name"] == "GET /api/users"
      assert result["span_kind"] == "Server"
      assert result["duration"] == 1500
      assert result["status_code"] == "OK"
      assert result["status_message"] == "success"
    end

    test "falls back to a plain status for status_code", %{trace: compiled} do
      assert Mapper.map(%{"status" => "error"}, compiled)["status_code"] == "error"
      assert Mapper.map(%{"status" => 500}, compiled)["status_code"] == "500"

      assert Mapper.map(%{"status" => "error", "status_code" => "ERROR"}, compiled)["status_code"] ==
               "ERROR"

      assert Mapper.map(%{"status" => %{"message" => "boom"}}, compiled)["status_code"] == ""
    end

    test "normalizes span_kind to canonical low-cardinality values", %{trace: compiled} do
      mappings = [
        # Title-case form emitted by OtelTrace passes through unchanged
        {"Unspecified", "Unspecified"},
        {"Internal", "Internal"},
        {"Server", "Server"},
        {"Client", "Client"},
        {"Producer", "Producer"},
        {"Consumer", "Consumer"},
        # raw-JSON SPAN_KIND_* aliases normalize to the Title-case form
        {"SPAN_KIND_SERVER", "Server"},
        {"SPAN_KIND_CLIENT", "Client"},
        # case-insensitive
        {"client", "Client"}
      ]

      for {raw, expected} <- mappings do
        payload = %{
          "event_message" => "fetch POST api.logflare.app",
          "kind" => raw,
          "trace_id" => "trace-abc"
        }

        result = Mapper.map(payload, compiled)

        assert result["span_kind"] == expected
        assert result["span_name"] == "fetch POST api.logflare.app"
      end
    end

    test "falls back to Unspecified for blank or unmapped span_kind values", %{trace: compiled} do
      # unmapped value
      assert Mapper.map(%{"kind" => "bogus_kind", "trace_id" => "t1"}, compiled)["span_kind"] ==
               "Unspecified"

      # blank value
      assert Mapper.map(%{"kind" => "", "trace_id" => "t1"}, compiled)["span_kind"] ==
               "Unspecified"

      # missing value
      assert Mapper.map(%{"trace_id" => "t1"}, compiled)["span_kind"] == "Unspecified"
    end

    test "coalesces camelCase trace field names", %{trace: compiled} do
      payload = %{
        "traceId" => "trace-1",
        "spanId" => "span-1",
        "parentSpanId" => "parent-1",
        "traceState" => "some-state"
      }

      result = Mapper.map(payload, compiled)

      assert result["trace_id"] == "trace-1"
      assert result["span_id"] == "span-1"
      assert result["parent_span_id"] == "parent-1"
      assert result["trace_state"] == "some-state"
    end

    test "falls back to trace_id and span_id nested under metadata", %{trace: compiled} do
      metadata = %{"trace_id" => "meta-trace", "span_id" => "meta-span"}

      nested = Mapper.map(%{"metadata" => metadata}, compiled)

      assert nested["trace_id"] == metadata["trace_id"]
      assert nested["span_id"] == metadata["span_id"]

      for {trace_key, span_key} <- [
            {"trace_id", "span_id"},
            {"traceId", "spanId"},
            {"otel_trace_id", "otel_span_id"}
          ] do
        top_level =
          Mapper.map(
            %{trace_key => "top-trace", span_key => "top-span", "metadata" => metadata},
            compiled
          )

        assert top_level["trace_id"] == "top-trace"
        assert top_level["span_id"] == "top-span"
      end
    end

    test "defaults string fields to empty string", %{trace: compiled} do
      result = Mapper.map(%{}, compiled)

      assert result["trace_id"] == ""
      assert result["span_id"] == ""
      assert result["parent_span_id"] == ""
      assert result["span_name"] == ""
      assert result["status_code"] == ""
      assert result["status_message"] == ""
      assert result["service_name"] == ""
    end

    test "produces span_attributes with exclude_keys and elevate_keys", %{trace: compiled} do
      payload = %{
        "id" => "should-be-excluded",
        "event_message" => "also excluded",
        "timestamp" => 123,
        "trace_id" => "t1",
        "metadata" => %{"request_id" => "req-1"},
        "http.method" => "GET"
      }

      result = Mapper.map(payload, compiled)
      span_attrs = result["span_attributes"]

      refute Map.has_key?(span_attrs, "id")
      refute Map.has_key?(span_attrs, "event_message")
      refute Map.has_key?(span_attrs, "timestamp")
      assert span_attrs["trace_id"] == "t1"
      assert span_attrs["http.method"] == "GET"
      assert span_attrs["request_id"] == "req-1"
    end

    test "decomposes span events into parallel arrays", %{trace: compiled} do
      payload = %{
        "events" => [
          %{
            "time_unix_nano" => 1_700_000_000_000_000_000,
            "name" => "exception",
            "attributes" => %{"exception.message" => "not found"}
          },
          %{
            "time_unix_nano" => 1_700_000_001_000_000_000,
            "name" => "log",
            "attributes" => %{"log.message" => "retrying"}
          }
        ]
      }

      result = Mapper.map(payload, compiled)

      assert result["events.timestamp"] == [
               1_700_000_000_000_000_000,
               1_700_000_001_000_000_000
             ]

      assert result["events.name"] == ["exception", "log"]

      assert result["events.attributes"] == [
               %{"exception.message" => "not found"},
               %{"log.message" => "retrying"}
             ]
    end

    test "decomposes span links into parallel arrays", %{trace: compiled} do
      payload = %{
        "links" => [
          %{
            "trace_id" => "linked-trace-1",
            "span_id" => "linked-span-1",
            "trace_state" => "state1",
            "attributes" => %{"link.type" => "parent"}
          },
          %{
            "trace_id" => "linked-trace-2",
            "span_id" => "linked-span-2",
            "trace_state" => "state2",
            "attributes" => %{"link.type" => "child"}
          }
        ]
      }

      result = Mapper.map(payload, compiled)

      assert result["links.trace_id"] == ["linked-trace-1", "linked-trace-2"]
      assert result["links.span_id"] == ["linked-span-1", "linked-span-2"]
      assert result["links.trace_state"] == ["state1", "state2"]

      assert result["links.attributes"] == [
               %{"link.type" => "parent"},
               %{"link.type" => "child"}
             ]
    end

    test "defaults trace array fields to empty lists when missing", %{trace: compiled} do
      result = Mapper.map(%{}, compiled)

      assert result["events.timestamp"] == []
      assert result["events.name"] == []
      assert result["events.attributes"] == []
      assert result["links.trace_id"] == []
      assert result["links.span_id"] == []
      assert result["links.trace_state"] == []
      assert result["links.attributes"] == []
    end
  end

  describe "flat_map attribute values are strings" do
    test "log attribute values are all strings", %{log: compiled} do
      payload = %{
        "event_message" => "Something happened",
        "project" => "abcdefghijklmnopqrst",
        "resource" => %{"service" => %{"name" => "my-svc"}},
        "scope" => %{"name" => "my-scope", "attributes" => %{"lib" => "otel"}},
        "metadata" => %{"level" => "error", "request_id" => "req-1"},
        "extra_field" => "kept",
        "timestamp" => 1_700_000_000_000_000
      }

      result = Mapper.map(payload, compiled)

      for {_k, v} <- result["resource_attributes"] do
        assert is_binary(v), "Expected string value, got: #{inspect(v)}"
      end

      for {_k, v} <- result["scope_attributes"] do
        assert is_binary(v), "Expected string value, got: #{inspect(v)}"
      end

      for {_k, v} <- result["log_attributes"] do
        assert is_binary(v), "Expected string value, got: #{inspect(v)}"
      end
    end

    test "metric attribute values are all strings", %{metric: compiled} do
      payload = %{
        "metric_name" => "http_requests_total",
        "value" => 42.5,
        "project" => "proj",
        "scope" => %{"name" => "my-scope", "attributes" => %{"lib" => "otel"}},
        "metadata" => %{"region" => "us-east-1"},
        "timestamp" => 1_700_000_000_000_000
      }

      result = Mapper.map(payload, compiled)

      for {_k, v} <- result["attributes"] do
        assert is_binary(v), "Expected string value, got: #{inspect(v)}"
      end

      for {_k, v} <- result["resource_attributes"] do
        assert is_binary(v), "Expected string value, got: #{inspect(v)}"
      end

      for {_k, v} <- result["scope_attributes"] do
        assert is_binary(v), "Expected string value, got: #{inspect(v)}"
      end
    end

    test "trace attribute values are all strings", %{trace: compiled} do
      payload = %{
        "trace_id" => "trace-abc",
        "span_id" => "span-def",
        "span_name" => "GET /api",
        "metadata" => %{"request_id" => "req-1"},
        "http.method" => "GET",
        "timestamp" => 1_700_000_000_000_000
      }

      result = Mapper.map(payload, compiled)

      for {_k, v} <- result["span_attributes"] do
        assert is_binary(v), "Expected string value, got: #{inspect(v)}"
      end
    end

    test "exemplars.filtered_attributes are flat maps with string values", %{metric: compiled} do
      payload = %{
        "exemplars" => [
          %{
            "filtered_attributes" => %{"key" => "val1", "nested" => %{"a" => 1}},
            "time_unix_nano" => 1_700_000_000_000_000_000,
            "value" => 42.5,
            "span_id" => "span-1",
            "trace_id" => "trace-1"
          }
        ]
      }

      result = Mapper.map(payload, compiled)

      [filtered_attrs] = result["exemplars.filtered_attributes"]
      assert is_map(filtered_attrs)
      assert filtered_attrs["key"] == "val1"
      assert filtered_attrs["nested.a"] == "1"
    end

    test "events.attributes are flat maps with string values", %{trace: compiled} do
      payload = %{
        "events" => [
          %{
            "time_unix_nano" => 1_700_000_000_000_000_000,
            "name" => "exception",
            "attributes" => %{"exception.message" => "not found", "nested" => %{"a" => 1}}
          }
        ]
      }

      result = Mapper.map(payload, compiled)

      [event_attrs] = result["events.attributes"]
      assert is_map(event_attrs)
      assert event_attrs["exception.message"] == "not found"
      assert event_attrs["nested.a"] == "1"
    end

    test "links.attributes are flat maps with string values", %{trace: compiled} do
      payload = %{
        "links" => [
          %{
            "trace_id" => "linked-trace-1",
            "span_id" => "linked-span-1",
            "trace_state" => "state1",
            "attributes" => %{"link.type" => "parent"}
          }
        ]
      }

      result = Mapper.map(payload, compiled)

      [link_attrs] = result["links.attributes"]
      assert is_map(link_attrs)
      assert link_attrs["link.type"] == "parent"
    end
  end

  @spec compile_map_output(TypeDetection.event_type()) :: reference()
  defp compile_map_output(event_type) do
    Mapper.compile!(OtelDefaults.for_type(event_type, :map))
  end
end
