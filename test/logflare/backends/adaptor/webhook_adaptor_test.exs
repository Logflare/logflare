defmodule Logflare.Backends.Adaptor.WebhookAdaptorPipelineTelemetryTest do
  use ExUnit.Case, async: true

  import Mimic

  alias Logflare.Backends.Adaptor.WebhookAdaptor.Pipeline
  alias Logflare.Backends.Backend
  alias Logflare.Sources.Source
  alias Logflare.TestUtils

  setup :verify_on_exit!

  setup do
    source = %Source{id: 101, user_id: 201}
    backend = %Backend{id: 301, type: :datadog}
    [source: source, backend: backend]
  end

  test "uses the concrete backend type", %{source: source, backend: backend} do
    TestUtils.assert_broadway_telemetry_tags(%{backend_type: :datadog}, fn ->
      Pipeline.start_link(%{source: source, backend: backend, config: %{}})
    end)
  end

  test "falls back to webhook without a backend", %{source: source} do
    TestUtils.assert_broadway_telemetry_tags(%{backend_type: :webhook}, fn ->
      Pipeline.start_link(%{source: source, backend: nil, config: %{}})
    end)
  end
end

defmodule Logflare.Backends.WebhookAdaptorTest do
  @moduledoc false
  use Logflare.DataCase

  doctest Logflare.Backends.Adaptor.WebhookAdaptor.Pipeline

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Adaptor.WebhookAdaptor.Pipeline
  alias Logflare.Backends.Backend
  alias Logflare.Backends.SourceSup
  alias Logflare.SystemMetrics.AllLogsLogged
  alias Tesla.Middleware.JSON

  @subject Logflare.Backends.Adaptor.WebhookAdaptor
  @sensitive_header_names ~w(
    api-key
    apikey
    authorization
    cookie
    proxy-authorization
    webhook-secret
    x-access-token
    x-amz-security-token
    x-api-key
    x-api-token
    x-auth-token
    x-hub-signature
    x-hub-signature-256
    x-secret-key
    x-signature
    x-webhook-secret
  )

  setup do
    insert(:plan)
    start_supervised!(AllLogsLogged)
    :ok
  end

  describe "ingestion tests" do
    setup do
      user = insert(:user)
      source = insert(:source, user: user)

      backend =
        insert(:backend,
          type: :webhook,
          sources: [source],
          config: %{http: "http1", url: "https://example.com"}
        )

      start_supervised!({SourceSup, source})
      [source: source, backend: backend]
    end

    test "ingest through the full source supervision tree", %{source: source, backend: backend} do
      name = Backends.via_source(source, @subject.Pipeline, backend)
      assert [_producer] = Broadway.producer_names(name)

      this = self()
      ref = make_ref()
      TestUtils.attach_forwarder([:logflare, :backends, :pipeline, :handle_batch])

      @subject.Client
      |> expect(:send, fn req ->
        body = req[:body]
        assert is_list(body)
        send(this, ref)
        {:ok, %Tesla.Env{status: 204, body: ""}}
      end)

      le = build(:log_event, source: source)

      assert {:ok, _} = Backends.ingest_logs([le], source)
      assert_receive ^ref, 2000

      assert_receive {:telemetry_event, [:logflare, :backends, :pipeline, :handle_batch],
                      %{batch_size: 1}, %{backend_type: :webhook} = metadata}

      assert metadata == %{backend_type: :webhook}
    end

    test "retries a 503 with the same compressed payload before acknowledging", %{
      source: source,
      backend: backend
    } do
      stub(Logflare.Utils.SSRF, :safe_resolve, fn _host -> {:ok, {172, 32, 0, 1}} end)
      test_pid = self()

      Tesla.Adapter.Finch
      |> expect(:call, fn env, _opts ->
        send(test_pid, {:attempt, 1, env})
        {:ok, %Tesla.Env{status: 503, body: "unavailable"}}
      end)
      |> expect(:call, fn env, _opts ->
        send(test_pid, {:attempt, 2, env, self()})

        receive do
          :accept -> {:ok, %Tesla.Env{status: 204, body: ""}}
        after
          5_000 -> flunk("retry was not released")
        end
      end)

      event = build(:log_event, source: source, event_message: "retry me")
      started_at = System.monotonic_time(:millisecond)
      ref = Broadway.test_batch(Backends.via_source(source, Pipeline, backend), [event])

      assert_receive {:attempt, 1, first}, 2_000
      assert_receive {:attempt, 2, second, batcher}, 2_000
      assert System.monotonic_time(:millisecond) - started_at >= 350
      assert first.body == second.body
      assert first.headers == second.headers
      assert first.url == second.url
      assert {"content-encoding", "gzip"} in first.headers
      assert [body] = first.body |> :zlib.gunzip() |> Jason.decode!()
      assert body["event_message"] == "retry me"
      refute_receive {:ack, ^ref, _successful, _failed}, 50

      send(batcher, :accept)
      assert_receive {:ack, ^ref, [_message], []}, 2_000
    end

    test "fails the batch after exhausting retries without logging response secrets", %{
      source: source,
      backend: backend
    } do
      stub(Logflare.Utils.SSRF, :safe_resolve, fn _host -> {:ok, {172, 32, 0, 1}} end)
      test_pid = self()

      expect(Tesla.Adapter.Finch, :call, 4, fn _env, _opts ->
        send(test_pid, :attempt)
        {:ok, %Tesla.Env{status: 503, body: "receiver-secret-value"}}
      end)

      events = for _ <- 1..2, do: build(:log_event, source: source)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          ref = Broadway.test_batch(Backends.via_source(source, Pipeline, backend), events)
          assert_receive {:ack, ^ref, [], failed}, 6_000
          assert length(failed) == 2
          assert Enum.all?(failed, &(&1.status == {:failed, {:http, 503}}))
        end)

      for _ <- 1..4, do: assert_received(:attempt)
      refute_received :attempt
      assert log =~ "2 log events"
      assert log =~ "503"
      refute log =~ "receiver-secret-value"
      refute log =~ "https://example.com"
    end

    test "does not retry permanent HTTP errors or redirects", %{source: source, backend: backend} do
      stub(Logflare.Utils.SSRF, :safe_resolve, fn _host -> {:ok, {172, 32, 0, 1}} end)
      event = build(:log_event, source: source)

      for status <- [400, 401, 403, 302] do
        expect(Tesla.Adapter.Finch, :call, fn _env, _opts ->
          {:ok, %Tesla.Env{status: status, body: "rejected"}}
        end)

        ExUnit.CaptureLog.capture_log(fn ->
          ref = Broadway.test_batch(Backends.via_source(source, Pipeline, backend), [event])
          assert_receive {:ack, ^ref, [], [failed]}, 2_000
          assert failed.status == {:failed, {:http, status}}
        end)
      end
    end

    test "acknowledges a successful response even when its JSON body is malformed", %{
      source: source,
      backend: backend
    } do
      stub(Logflare.Utils.SSRF, :safe_resolve, fn _host -> {:ok, {172, 32, 0, 1}} end)

      expect(Tesla.Adapter.Finch, :call, fn _env, _opts ->
        {:ok,
         %Tesla.Env{
           status: 202,
           headers: [{"content-type", "application/json"}],
           body: "{malformed"
         }}
      end)

      event = build(:log_event, source: source)
      ref = Broadway.test_batch(Backends.via_source(source, Pipeline, backend), [event])
      assert_receive {:ack, ^ref, [_message], []}, 2_000
    end

    test "reports JSON encoding failure without retrying or sending a request", %{
      source: source,
      backend: backend
    } do
      reject(Tesla.Adapter.Finch, :call, 2)
      event = build(:log_event, source: source, invalid: <<0xFF>>)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          ref = Broadway.test_batch(Backends.via_source(source, Pipeline, backend), [event])
          assert_receive {:ack, ^ref, [], [failed]}, 2_000
          assert {:failed, {Tesla.Middleware.JSON, :encode, _reason}} = failed.status
        end)

      assert log =~ "Dropped 1 log events from webhook batch: JSON encoding failed"
    end

    test "logs the batch size when JSON encoding fails", %{source: source} do
      this = self()
      ref = make_ref()

      @subject.Client
      |> expect(:send, fn _req ->
        send(this, ref)
        {:error, {Tesla.Middleware.JSON, :encode, :invalid}}
      end)

      les = for _ <- 1..2, do: build(:log_event, source: source)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, _} = Backends.ingest_logs(les, source)
          assert_receive ^ref, 2000
          Process.sleep(100)
        end)

      assert log =~ "Dropped 2 log events from webhook batch: JSON encoding failed"
    end

    test "uses cache for config fetching", %{source: source} do
      Logflare.Repo.update_all(Backend,
        set: [config_encrypted: %{http: "http1", url: "https://other-email.com"}]
      )

      this = self()
      ref = make_ref()

      @subject.Client
      |> expect(:send, fn req ->
        assert req[:url] =~ "other-email"
        body = req[:body]
        assert is_list(body)
        send(this, ref)
        {:ok, %Tesla.Env{status: 204, body: ""}}
      end)

      le = build(:log_event, source: source)

      assert {:ok, _} = Backends.ingest_logs([le], source)
      assert_receive ^ref, 2000
    end
  end

  describe "ndjson ingestion" do
    setup do
      user = insert(:user)
      source = insert(:source, user: user)
      [source: source]
    end

    test "sends a newline-delimited binary body with the ndjson content-type", %{source: source} do
      insert(:backend,
        type: :webhook,
        sources: [source],
        config: %{http: "http1", url: "https://example.com", format: "ndjson"}
      )

      start_supervised!({SourceSup, source})

      this = self()
      ref = make_ref()

      @subject.Client
      |> expect(:send, fn req ->
        send(this, {ref, req[:body], req[:headers]})
        {:ok, %Tesla.Env{status: 204, body: ""}}
      end)

      les = for _ <- 1..2, do: build(:log_event, source: source)

      assert {:ok, _} = Backends.ingest_logs(les, source)
      assert_receive {^ref, body, headers}, 2000

      assert is_binary(body)

      decoded =
        body
        |> String.split("\n")
        |> Enum.map(&Jason.decode!/1)

      assert length(decoded) == 2
      assert Enum.all?(decoded, &is_map/1)
      assert headers["content-type"] == "application/x-ndjson"
    end

    test "skips the request when every event is dropped", %{source: source} do
      insert(:backend,
        type: :webhook,
        sources: [source],
        config: %{http: "http1", url: "https://example.com", format: "ndjson"}
      )

      start_supervised!({SourceSup, source})

      @subject.Client
      |> reject(:send, 1)

      les =
        for _ <- 1..2 do
          build(:log_event, source: source, unencodable: <<0xFF>>)
        end

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, _} = Backends.ingest_logs(les, source)
          Process.sleep(500)
        end)

      assert log =~ "Skipped webhook batch: all 2 log events were dropped"
    end

    test "keeps a user-configured content-type", %{source: source} do
      insert(:backend,
        type: :webhook,
        sources: [source],
        config: %{
          http: "http1",
          url: "https://example.com",
          format: "ndjson",
          headers: %{"content-type" => "text/plain"}
        }
      )

      start_supervised!({SourceSup, source})

      this = self()
      ref = make_ref()

      @subject.Client
      |> expect(:send, fn req ->
        send(this, {ref, req[:headers]})
        {:ok, %Tesla.Env{status: 204, body: ""}}
      end)

      le = build(:log_event, source: source)

      assert {:ok, _} = Backends.ingest_logs([le], source)
      assert_receive {^ref, headers}, 2000

      assert headers["content-type"] == "text/plain"
    end
  end

  describe "transform_config/1" do
    test "collapses a case-variant content-type header for the ndjson format" do
      backend =
        build(:backend,
          type: :webhook,
          config: %{
            url: "https://example.com",
            format: "ndjson",
            headers: %{"Content-Type" => "text/plain"}
          }
        )

      assert %{headers: headers} = @subject.transform_config(backend)
      assert headers == %{"content-type" => "text/plain"}
    end

    test "adds the ndjson content-type when the config has no headers" do
      backend =
        build(:backend,
          type: :webhook,
          config: %{url: "https://example.com", format: "ndjson"}
        )

      assert %{headers: headers} = @subject.transform_config(backend)
      assert headers == %{"content-type" => "application/x-ndjson"}
    end

    test "leaves a json format config untouched" do
      config = %{url: "https://example.com", format: "json", headers: %{"X-Api" => "abc"}}
      backend = build(:backend, type: :webhook, config: config)

      assert @subject.transform_config(backend) == config
    end
  end

  describe "test_connection/1" do
    setup do
      user = insert(:user)
      source = insert(:source, user: user)

      backend =
        insert(:backend,
          type: :webhook,
          sources: [source],
          config: %{http: "http1", url: "https://example.com", headers: %{"x-key" => "v"}}
        )

      [backend: backend]
    end

    test "succeeds on 2xx response", %{backend: backend} do
      @subject.Client
      |> expect(:send, fn req ->
        assert req[:url] == "https://example.com"
        assert req[:body] == []
        assert req[:headers] == %{"x-key" => "v"}
        {:ok, %Tesla.Env{status: 200, body: ""}}
      end)

      assert :ok = @subject.test_connection(backend)
    end

    test "sends an ndjson probe for an ndjson backend" do
      user = insert(:user)

      backend =
        insert(:backend,
          type: :webhook,
          user: user,
          config: %{http: "http1", url: "https://example.com", format: "ndjson"}
        )

      @subject.Client
      |> expect(:send, fn req ->
        assert req[:body] == ""
        assert req[:headers]["content-type"] == "application/x-ndjson"
        {:ok, %Tesla.Env{status: 200, body: ""}}
      end)

      assert :ok = @subject.test_connection(backend)
    end

    test "returns error on non-2xx response", %{backend: backend} do
      @subject.Client
      |> expect(:send, fn _req ->
        {:ok, %Tesla.Env{status: 401, body: %{"error" => "unauthorized"}}}
      end)

      assert {:error, :http_client_error} = @subject.test_connection(backend)
    end

    test "returns error on transport failure", %{backend: backend} do
      @subject.Client
      |> expect(:send, fn _req -> {:error, :nxdomain} end)

      assert {:error, :unknown_error} = @subject.test_connection(backend)
    end
  end

  describe "test_connection/2" do
    setup do
      user = insert(:user)
      source = insert(:source, user: user)

      backend =
        insert(:backend,
          type: :webhook,
          sources: [source],
          config: %{http: "http1", url: "https://example.com"}
        )

      [backend: backend]
    end

    test "forwards a custom probe body", %{backend: backend} do
      probe = %{streams: []}

      @subject.Client
      |> expect(:send, fn req ->
        assert req[:body] == probe
        {:ok, %Tesla.Env{status: 204, body: ""}}
      end)

      assert :ok = @subject.test_connection(backend, probe)
    end
  end

  test "cast_and_validate_config/1" do
    for valid <- [
          %{url: "http://example.com"},
          %{url: "https://example.com"}
        ] do
      assert %Ecto.Changeset{valid?: true} = Adaptor.cast_and_validate_config(@subject, valid),
             "valid: #{inspect(valid)}"
    end

    for invalid <- [
          %{},
          %{url: nil},
          %{url: "htp://invalid.com"}
        ] do
      assert %Ecto.Changeset{valid?: false} = Adaptor.cast_and_validate_config(@subject, invalid),
             "invalid: #{inspect(invalid)}"
    end
  end

  describe "cast_and_validate_config/1 SSRF protection" do
    @ssrf_error {"URL must not target private or reserved IP addresses", [validation: :ssrf]}

    test "rejects private/reserved IP addresses" do
      blocked = [
        # loopback
        "http://127.0.0.1/",
        "http://127.1.2.3/",
        # RFC1918
        "http://10.0.0.1/",
        "http://172.16.0.1/",
        "http://172.31.255.255/",
        "http://192.168.1.1/",
        # link-local / cloud metadata
        "http://169.254.169.254/latest/meta-data/",
        # all-zeros, CGNAT
        "http://0.0.0.0/",
        "http://100.64.0.1/",
        # private IPv6
        "http://[::1]/",
        "http://[fe80::1]/",
        "http://[fc00::1]/",
        "http://[fd00::1]/"
      ]

      for url <- blocked do
        cs = Adaptor.cast_and_validate_config(@subject, %{url: url})
        assert cs.errors[:url] == @ssrf_error, "expected SSRF block for #{url}"
      end
    end

    test "allows public IP addresses (172.16.0.0/12 boundary)" do
      for url <- ["http://172.15.0.1/", "http://172.32.0.1/"] do
        assert %Ecto.Changeset{valid?: true} =
                 Adaptor.cast_and_validate_config(@subject, %{url: url}),
               "expected valid for #{url}"
      end
    end

    test "rejects hostname resolving to loopback" do
      cs = Adaptor.cast_and_validate_config(@subject, %{url: "http://localhost/"})
      assert %Ecto.Changeset{valid?: false} = cs
      assert cs.errors[:url] != []
    end
  end

  describe "Client.send/1 retries" do
    test "retries server errors, rate limits, and transient transport failures" do
      responses = [
        {:ok, %Tesla.Env{status: 500}},
        {:ok, %Tesla.Env{status: 502}},
        {:ok, %Tesla.Env{status: 504}},
        {:ok, %Tesla.Env{status: 429}},
        {:error, :timeout},
        {:error, %Finch.Error{reason: :request_timeout}},
        {:error, %Finch.Error{reason: :read_only}},
        {:error, %Finch.Error{reason: :connection_closed}}
      ]

      for response <- responses do
        Tesla.Adapter.Finch
        |> expect(:call, fn _env, _opts -> response end)
        |> expect(:call, fn _env, _opts -> {:ok, %Tesla.Env{status: 204, body: ""}} end)

        assert {:ok, %Tesla.Env{status: 204}} =
                 @subject.Client.send(url: "https://172.32.0.1/", body: "payload", gzip: false)
      end
    end

    test "does not retry SSRF rejection" do
      reject(Tesla.Adapter.Finch, :call, 2)

      expect(Logflare.Utils.SSRF, :safe_resolve, fn "private.example.com" ->
        {:error, "private destination"}
      end)

      assert {:error, "private destination"} =
               @subject.Client.send(url: "https://private.example.com/", body: "payload")
    end
  end

  describe "Client.send/1 header handling" do
    # A literal public IP keeps SSRFProtection happy without a DNS lookup; the
    # Finch adapter is stubbed so we can inspect the fully-built request headers.
    @public_url "https://172.32.0.1/"

    defp capture_request_headers do
      this = self()
      ref = make_ref()

      Tesla.Adapter.Finch
      |> expect(:call, fn env, _opts ->
        send(this, {ref, env.headers})
        {:ok, %Tesla.Env{status: 200, body: ""}}
      end)

      ref
    end

    # Tesla.get_headers/2 matches header names case-sensitively, so it would not
    # see a user-supplied "Content-Type" alongside the middleware's lowercase
    # "content-type". Match case-insensitively to detect duplicates.
    defp header_values(headers, name) do
      for {key, value} <- headers, String.downcase(key) == name, do: value
    end

    test "does not emit a duplicate Content-Type when the user supplies one" do
      ref = capture_request_headers()

      @subject.Client.send(
        url: @public_url,
        body: [%{"message" => "hello"}],
        headers: %{"Content-Type" => "application/json"},
        http: "http1",
        gzip: false
      )

      assert_receive {^ref, headers}, 2000
      assert header_values(headers, "content-type") == ["application/json"]
    end

    test "drops a user content-type regardless of casing" do
      ref = capture_request_headers()

      @subject.Client.send(
        url: @public_url,
        body: [%{"message" => "hello"}],
        headers: %{"content-TYPE" => "text/plain"},
        http: "http1",
        gzip: false
      )

      assert_receive {^ref, headers}, 2000
      assert header_values(headers, "content-type") == ["application/json"]
    end

    test "still sets a single Content-Type when the user supplies none" do
      ref = capture_request_headers()

      @subject.Client.send(
        url: @public_url,
        body: [%{"message" => "hello"}],
        headers: %{"x-key" => "v"},
        http: "http1",
        gzip: false
      )

      assert_receive {^ref, headers}, 2000
      assert header_values(headers, "content-type") == ["application/json"]
      assert Tesla.get_header(%Tesla.Env{headers: headers}, "x-key") == "v"
    end

    test "preserves a user content-type for a binary body the JSON middleware skips" do
      ref = capture_request_headers()

      @subject.Client.send(
        url: @public_url,
        body: ~s({"index":{}}\n{"message":"hello"}\n),
        headers: %{"Content-Type" => "application/x-ndjson"},
        http: "http1",
        gzip: false
      )

      assert_receive {^ref, headers}, 2000
      assert header_values(headers, "content-type") == ["application/x-ndjson"]
    end

    test "does not emit a duplicate Content-Encoding when gzip is enabled" do
      ref = capture_request_headers()

      @subject.Client.send(
        url: @public_url,
        body: [%{"message" => "hello"}],
        headers: %{"Content-Encoding" => "identity"},
        http: "http1",
        gzip: true
      )

      assert_receive {^ref, headers}, 2000
      assert header_values(headers, "content-encoding") == ["gzip"]
    end
  end

  describe "json_encodable?/1 mirrors Tesla.Middleware.JSON" do
    # Client.reserved_header_names/1 predicts whether the JSON middleware will
    # encode the body (and thus own content-type) via a private json_encodable?/1
    # that mirrors Tesla.Middleware.JSON's own encodable? clauses. Tesla exposes no
    # public predicate, so this pins Tesla's actual encode/2 behavior: if an upgrade
    # changes which bodies get a content-type, this fails and we update the mirror,
    # rather than silently regressing the duplicate-header fix.
    test "encode/2 sets content-type for exactly the bodies the mirror treats as encodable" do
      cases = [
        {nil, false},
        {"already-a-binary", false},
        {%Tesla.Multipart{}, false},
        {[%{"message" => "hello"}], true},
        {%{"message" => "hello"}, true}
      ]

      for {body, expected_encodable} <- cases do
        {:ok, env} = JSON.encode(%Tesla.Env{body: body}, [])
        tesla_set_content_type? = Tesla.get_header(env, "content-type") != nil

        assert tesla_set_content_type? == expected_encodable,
               "Tesla content-type behavior for #{inspect(body)} diverged from json_encodable?/1"
      end
    end
  end

  describe "SSRF middleware integration" do
    test "Client.send/1 blocks private IPs at request time" do
      # Call Client.send/1 directly without mocking to verify SSRFProtection is
      # wired into the Tesla client stack. SSRFProtection runs before Finch, so
      # private IPs are rejected without making a real network connection.
      for url <- [
            "http://127.0.0.1/metrics",
            "http://169.254.169.254/latest/meta-data/",
            "http://10.0.0.1/",
            "http://192.168.1.1/"
          ] do
        assert {:error, _reason} =
                 @subject.Client.send(url: url, body: []),
               "expected SSRF block for #{url}"
      end
    end
  end

  test "cast_and_validate_config/1 for gzip" do
    assert %Ecto.Changeset{
             valid?: true,
             changes: %{
               gzip: true
             }
           } =
             Adaptor.cast_and_validate_config(@subject, %{url: "http://example.com", gzip: true})

    assert %Ecto.Changeset{
             valid?: true,
             changes: %{
               gzip: false
             }
           } =
             Adaptor.cast_and_validate_config(@subject, %{url: "http://example.com", gzip: false})
  end

  test "cast_and_validate_config/1 for http" do
    assert %Ecto.Changeset{
             valid?: true,
             changes: %{
               gzip: true,
               http: "http1"
             }
           } =
             Adaptor.cast_and_validate_config(@subject, %{
               url: "http://example.com",
               http: "http1"
             })

    assert %Ecto.Changeset{
             valid?: true,
             changes: %{
               gzip: true,
               http: "http2"
             }
           } =
             Adaptor.cast_and_validate_config(@subject, %{
               url: "http://example.com",
               http: "http2"
             })
  end

  test "cast_and_validate_config/1 for format" do
    assert %Ecto.Changeset{
             valid?: true,
             changes: %{
               format: "json"
             }
           } = Adaptor.cast_and_validate_config(@subject, %{url: "http://example.com"})

    assert %Ecto.Changeset{
             valid?: true,
             changes: %{
               format: "ndjson"
             }
           } =
             Adaptor.cast_and_validate_config(@subject, %{
               url: "http://example.com",
               format: "ndjson"
             })

    assert %Ecto.Changeset{valid?: false} =
             Adaptor.cast_and_validate_config(@subject, %{
               url: "http://example.com",
               format: "xml"
             })
  end

  describe "sanitize_config_for_display/1" do
    test "masks headers and strips url credentials" do
      config = %{
        url: "https://user:pass@example.com/hook",
        headers: %{"authorization" => "Bearer secret"},
        http: "http2",
        gzip: true
      }

      assert %{
               url: "https://REDACTED@example.com/hook",
               headers: "**********",
               http: "http2",
               gzip: true
             } == @subject.sanitize_config_for_display(config)
    end
  end

  describe "redact_config/1" do
    test "redacts every maintained sensitive header while preserving other headers" do
      sensitive_headers = Map.new(@sensitive_header_names, &{&1, "leaked-secret"})

      config = %{
        headers:
          Map.merge(sensitive_headers, %{
            "Content-Type" => "application/json",
            "X-Custom" => "visible-value"
          })
      }

      assert %{headers: redacted_headers} = @subject.redact_config(config)

      assert Map.take(redacted_headers, @sensitive_header_names) ==
               Map.new(@sensitive_header_names, &{&1, "REDACTED"})

      assert redacted_headers["Content-Type"] == "application/json"
      assert redacted_headers["X-Custom"] == "visible-value"
    end

    test "redacts sensitive headers case-insensitively" do
      config = %{headers: %{"Authorization" => "Basic dXNlcjpwYXNz", "X-API-KEY" => "secret"}}

      assert %{headers: %{"Authorization" => "REDACTED", "X-API-KEY" => "REDACTED"}} =
               @subject.redact_config(config)
    end

    test "redacts URL userinfo" do
      config = %{url: "https://user:leaked-secret@example.com/hooks"}

      assert %{url: "https://REDACTED@example.com/hooks"} = @subject.redact_config(config)
    end

    test "preserves a URL without userinfo" do
      config = %{url: "https://example.com/hooks"}
      assert %{url: "https://example.com/hooks", headers: %{}} = @subject.redact_config(config)
    end

    test "normalizes nil headers when serializing legacy config" do
      config = %{url: "https://example.com/hooks", headers: nil}
      assert %{url: "https://example.com/hooks", headers: %{}} = @subject.redact_config(config)
    end
  end

  describe "cast_config/2 header redaction round-trip" do
    @existing %{
      url: "https://example.com",
      headers: %{
        "Authorization" => "Bearer secret-token-123",
        "Content-Type" => "application/json"
      }
    }

    test "restores the stored secret when the REDACTED sentinel is submitted back" do
      params = %{
        url: "https://example.com",
        headers: %{"Authorization" => "REDACTED", "Content-Type" => "application/json"}
      }

      changeset = @subject.cast_config(params, @existing)

      # Restored headers equal the stored config, so Ecto records no change and the
      # stored casing passes through unnormalized (normalization acts on changes).
      assert Ecto.Changeset.get_field(changeset, :headers) == %{
               "Authorization" => "Bearer secret-token-123",
               "Content-Type" => "application/json"
             }
    end

    test "preserves the stored secret while adding a new header" do
      params = %{
        url: "https://example.com",
        headers: %{
          "Authorization" => "REDACTED",
          "Content-Type" => "application/json",
          "x-custom" => "new-value"
        }
      }

      changeset = @subject.cast_config(params, @existing)

      assert Ecto.Changeset.get_field(changeset, :headers) == %{
               "authorization" => "Bearer secret-token-123",
               "content-type" => "application/json",
               "x-custom" => "new-value"
             }
    end

    test "restores the stored secret when stored casing differs from the submitted key" do
      params = %{
        url: "https://example.com",
        headers: %{"authorization" => "REDACTED", "x-custom" => "v"}
      }

      changeset = @subject.cast_config(params, @existing)

      assert Ecto.Changeset.get_field(changeset, :headers) == %{
               "authorization" => "Bearer secret-token-123",
               "x-custom" => "v"
             }
    end

    test "applies a new Authorization value when the user changes it" do
      params = %{
        url: "https://example.com",
        headers: %{"Authorization" => "Bearer new-token-456"}
      }

      changeset = @subject.cast_config(params, @existing)

      assert Ecto.Changeset.get_field(changeset, :headers) == %{
               "authorization" => "Bearer new-token-456"
             }
    end

    test "clears headers when an empty map is submitted" do
      params = %{url: "https://example.com", headers: %{}}

      changeset = @subject.cast_config(params, @existing)

      assert Ecto.Changeset.get_field(changeset, :headers) == %{}
    end

    test "keeps existing headers when none are submitted" do
      params = %{url: "https://example.com"}

      changeset = @subject.cast_config(params, @existing)

      assert Ecto.Changeset.get_field(changeset, :headers) == @existing.headers
    end

    test "drops a sentinel with no stored value to restore" do
      params = %{
        url: "https://example.com",
        headers: %{"Authorization" => "REDACTED"}
      }

      changeset = @subject.cast_config(params, %{url: "https://example.com", headers: %{}})

      assert Ecto.Changeset.get_field(changeset, :headers) == %{}
    end
  end

  describe "cast_config/2 URL redaction round-trip" do
    test "restores stored URL credentials when the redacted URL is submitted unchanged" do
      existing = %{url: "https://user:leaked-secret@example.com/hooks"}
      params = %{url: "https://REDACTED@example.com/hooks"}

      changeset = @subject.cast_config(params, existing)

      assert Ecto.Changeset.get_field(changeset, :url) == existing.url
    end

    test "does not copy stored credentials when the destination changes" do
      existing = %{url: "https://user:leaked-secret@example.com/hooks"}
      params = %{url: "https://REDACTED@other.example.com/hooks"}

      changeset = @subject.cast_config(params, existing)

      assert Ecto.Changeset.get_field(changeset, :url) == params.url
    end
  end

  describe "cast_config/2 header key normalization" do
    test "downcases submitted header names" do
      params = %{
        url: "https://example.com",
        headers: %{"Content-Type" => "application/json", "X-Custom" => "v"}
      }

      changeset = @subject.cast_config(params, %{})

      assert Ecto.Changeset.get_field(changeset, :headers) == %{
               "content-type" => "application/json",
               "x-custom" => "v"
             }
    end

    test "collapses case-variant duplicates into a single entry" do
      params = %{
        url: "https://example.com",
        headers: %{"X-Foo" => "a", "x-foo" => "b"}
      }

      changeset = @subject.cast_config(params, %{})

      assert Ecto.Changeset.get_field(changeset, :headers) |> Map.keys() == ["x-foo"]
    end
  end

  describe "benchmark" do
    @describetag :benchmark

    setup do
      start_supervised!(BencheeAsync.Reporter)

      @subject.Client
      |> stub(:send, fn batch ->
        body = batch[:body]
        n = Enum.count(body)
        BencheeAsync.Reporter.record(n)
        # simulate latency
        :timer.sleep(100)
        {:ok, %Tesla.Env{status: 204, body: ""}}
      end)

      user = insert(:user)
      source = insert(:source, user_id: user.id)

      backend =
        insert(:backend, type: :webhook, sources: [source], config: %{url: "https://example.com"})

      start_supervised!({SourceSup, source})

      [backend: backend, source: source]
    end

    test "defaults", %{backend: backend, source: source} do
      le = build(:log_event, source: source)
      batch_1 = [le]

      batch_10 =
        for _i <- 1..10 do
          le
        end

      batch_100 =
        for _i <- 1..100 do
          le
        end

      batch_250 =
        for _i <- 1..250 do
          le
        end

      batch_500 =
        for _i <- 1..500 do
          le
        end

      BencheeAsync.run(
        %{
          "batch-1" => fn ->
            Backends.ingest_logs(batch_1, source, backend)
          end,
          "batch-10" => fn ->
            Backends.ingest_logs(batch_10, source, backend)
          end,
          "batch-100" => fn ->
            Backends.ingest_logs(batch_100, source, backend)
          end,
          "batch-250" => fn ->
            Backends.ingest_logs(batch_250, source, backend)
          end,
          "batch-500" => fn ->
            Backends.ingest_logs(batch_500, source, backend)
          end
        },
        time: 3,
        warmup: 1,
        print: [configuration: false],
        # use extended_statistics to view units of work done
        formatters: [{Benchee.Formatters.Console, extended_statistics: true}]
      )
    end
  end
end
