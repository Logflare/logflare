defmodule Logflare.Backends.Adaptor.BrontoAdaptorTest do
  use Logflare.DataCase, async: false

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Adaptor.HttpBased
  alias Logflare.Backends.SourceSup
  alias Logflare.SystemMetrics.AllLogsLogged
  alias Logflare.Tesla.MockAdapter
  alias Opentelemetry.Proto.Collector.Logs.V1.ExportLogsServiceRequest
  alias Opentelemetry.Proto.Collector.Logs.V1.ExportLogsServiceResponse

  @subject Adaptor.BrontoAdaptor
  @tesla_adapter Tesla.Adapter.Finch

  @valid_config %{
    region: "US",
    api_key: "test-api-key",
    dataset: "my-dataset",
    collection: "my-collection"
  }
  @valid_config_input Map.new(@valid_config, fn {k, v} -> {Atom.to_string(k), v} end)

  defp backend_data(_ctx) do
    user = insert(:user)
    source = insert(:source, user: user)

    backend =
      insert(:backend,
        type: :bronto,
        sources: [source],
        config: @valid_config
      )

    [backend: backend, source: source]
  end

  setup do
    stub(Logflare.Google.BigQuery, :get_table, fn _ -> {:error, :not_found} end)
    start_supervised!(AllLogsLogged)
    insert(:plan)
    :ok
  end

  describe "config typecast and validation" do
    test "enforces required options" do
      changeset = Adaptor.cast_and_validate_config(@subject, %{})
      refute changeset.valid?
      assert errors_on(changeset).region == ["can't be blank"]
      assert errors_on(changeset).api_key == ["can't be blank"]
    end

    test "validates region" do
      changeset =
        Adaptor.cast_and_validate_config(@subject, %{
          @valid_config_input
          | "region" => "invalid-region"
        })

      refute changeset.valid?
      assert errors_on(changeset).region == ["is invalid"]
    end

    test "accepts valid config" do
      changeset = Adaptor.cast_and_validate_config(@subject, @valid_config_input)

      assert changeset.valid?
    end

    test "accepts config without dataset and collection" do
      changeset =
        Adaptor.cast_and_validate_config(@subject, %{"region" => "EU", "api_key" => "key"})

      assert changeset.valid?
    end
  end

  describe "client_opts/1" do
    test "uses the region endpoint" do
      for {region, url} <- [
            {"US", "https://ingestion.us.bronto.io/v1/logs"},
            {"EU", "https://ingestion.eu.bronto.io/v1/logs"}
          ] do
        backend = build(:backend, type: :bronto, config: %{@valid_config | region: region})
        assert @subject.client_opts(backend)[:url] == url
      end
    end

    test "includes service name and namespace headers when dataset and collection are set" do
      backend = build(:backend, type: :bronto, config: @valid_config)

      assert @subject.client_opts(backend)[:headers] == %{
               "x-bronto-api-key" => "test-api-key",
               "x-bronto-service-name" => "my-dataset",
               "x-bronto-service-namespace" => "my-collection"
             }
    end

    test "prefers the dataset over the backend name for the service name header" do
      backend = named_backend(@valid_config)

      assert @subject.client_opts(backend)[:headers]["x-bronto-service-name"] == "my-dataset"
    end

    test "falls back to the backend name when dataset is missing" do
      config = Map.drop(@valid_config, [:dataset, :collection])
      backend = named_backend(config)

      assert @subject.client_opts(backend)[:headers] == %{
               "x-bronto-api-key" => "test-api-key",
               "x-bronto-service-name" => "My Backend"
             }
    end

    test "falls back to the backend name when dataset is nil or blank" do
      for dataset <- [nil, ""] do
        backend = named_backend(%{@valid_config | dataset: dataset})

        assert @subject.client_opts(backend)[:headers]["x-bronto-service-name"] == "My Backend"
      end
    end

    test "omits the service namespace header when collection is nil or blank" do
      for collection <- [nil, ""] do
        backend =
          build(:backend, type: :bronto, config: %{@valid_config | collection: collection})

        refute Map.has_key?(@subject.client_opts(backend)[:headers], "x-bronto-service-namespace")
      end
    end
  end

  describe "test_connection/1" do
    setup :backend_data

    test "succeeds on 200 response", ctx do
      response_body =
        %ExportLogsServiceResponse{partial_success: nil}
        |> Protobuf.encode()

      mock_adapter(fn env ->
        assert env.method == :post
        assert env.url == "https://ingestion.us.bronto.io/v1/logs"
        assert Tesla.get_header(env, "x-bronto-api-key") == "test-api-key"

        {:ok,
         %Tesla.Env{
           status: 200,
           body: response_body,
           headers: [{"content-type", "application/x-protobuf"}]
         }}
      end)

      assert :ok = @subject.test_connection(ctx.backend)
    end

    test "succeeds on 200 response with an empty body and no content-type", ctx do
      mock_adapter(fn _env -> {:ok, %Tesla.Env{status: 200, body: ""}} end)

      assert :ok = @subject.test_connection(ctx.backend)
    end

    test "returns error on failure", ctx do
      error_responses = [
        {:ok, %Tesla.Env{status: 401, body: "forbidden"}},
        {:error, :nxdomain}
      ]

      for response <- error_responses do
        mock_adapter(fn _env -> response end)
        assert {:error, _reason} = @subject.test_connection(ctx.backend)
      end
    end
  end

  describe "logs ingestion" do
    setup :backend_data

    setup %{source: source} do
      start_supervised!({SourceSup, source})
      :ok
    end

    test "sends logs via REST API", %{source: source} do
      this = self()
      ref = make_ref()

      mock_adapter(fn env ->
        assert Tesla.build_url(env) == "https://ingestion.us.bronto.io/v1/logs"
        assert env.method == :post
        assert Tesla.get_header(env, "content-type") == "application/x-protobuf"
        assert Tesla.get_header(env, "x-bronto-api-key") == "test-api-key"
        assert Tesla.get_header(env, "x-bronto-service-name") == "my-dataset"
        assert Tesla.get_header(env, "x-bronto-service-namespace") == "my-collection"

        send(this, {ref, IO.iodata_to_binary(env.body)})
        {:ok, %Tesla.Env{status: 200, body: ""}}
      end)

      log_events = build_list(3, :log_event, source: source)

      assert {:ok, _} = Backends.ingest_logs(log_events, source)
      assert_receive {^ref, body}, 5000
      assert request = Protobuf.decode(body, ExportLogsServiceRequest)
      assert %{resource_logs: [%{scope_logs: [%{log_records: [_, _, _]}]}]} = request
    end
  end

  describe "sanitize_config_for_display/1" do
    test "masks the api key while preserving region, dataset and collection" do
      assert %{
               region: "US",
               api_key: "**********",
               dataset: "my-dataset",
               collection: "my-collection"
             } == @subject.sanitize_config_for_display(@valid_config)
    end
  end

  describe "redact_config/1" do
    test "redacts the api key" do
      redacted_config = @subject.redact_config(@valid_config)
      assert redacted_config.api_key == "REDACTED"
      assert redacted_config.dataset == "my-dataset"
    end
  end

  defp named_backend(config) do
    %{build(:backend, type: :bronto, config: config) | name: "My Backend"}
  end

  defp mock_adapter(calls_num \\ 1, function) do
    stub(@tesla_adapter)

    HttpBased.Client
    |> expect(:new, calls_num, fn opts ->
      HttpBased.Client
      |> Mimic.call_original(:new, [opts])
      |> MockAdapter.replace(function)
    end)
  end
end
