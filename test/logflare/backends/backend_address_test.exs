defmodule Logflare.Backends.BackendAddressTest do
  use Logflare.DataCase, async: false

  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ConnectionManager
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.Ingester
  alias Logflare.Backends.Adaptor.HttpBased.Client
  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Backends.Adaptor.SlackAdaptor
  alias Logflare.Backends.Adaptor.SyslogAdaptor
  alias Logflare.Backends.Adaptor.SyslogAdaptor.Socket
  alias Logflare.Sources.Source.WebhookNotificationServer
  alias Logflare.Utils.SSRF

  @address_error "URL must not target private or reserved IP addresses"

  setup do
    initial = Application.get_env(:logflare, :allow_private_backend_addresses)
    initial_single_tenant = Application.get_env(:logflare, :single_tenant)

    on_exit(fn ->
      Application.put_env(:logflare, :allow_private_backend_addresses, initial)
      Application.put_env(:logflare, :single_tenant, initial_single_tenant)
    end)

    insert(:plan)
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, port} = :inet.port(listener)

    %{listener: listener, port: port}
  end

  describe "public_addresses_only?/0" do
    test "is true when the setting is missing" do
      Application.delete_env(:logflare, :allow_private_backend_addresses)

      assert SSRF.public_addresses_only?()
    end

    test "is false in single-tenant mode" do
      Application.put_env(:logflare, :allow_private_backend_addresses, false)
      Application.put_env(:logflare, :single_tenant, true)

      refute SSRF.public_addresses_only?()
      assert SSRF.db_connection_opts({:ssl, true}) == []
    end
  end

  describe "with public addresses only" do
    setup do
      Application.put_env(:logflare, :allow_private_backend_addresses, false)
    end

    test "HTTP clients don't connect", %{listener: listener, port: port} do
      assert {:error, @address_error} = Tesla.get(Client.new(), "http://127.0.0.1:#{port}")
      assert_no_connection(listener)
    end

    test "syslog doesn't connect, with or without TLS", %{listener: listener, port: port} do
      for tls <- [false, true] do
        config = %{host: "127.0.0.1", port: port, tls: tls}
        assert {:error, @address_error} = Socket.connect(config, 500)
      end

      assert_no_connection(listener)
    end

    test "the syslog connection test returns an error", %{port: port} do
      for host <- ["127.0.0.1", "missing.invalid"] do
        backend = insert(:backend, type: :syslog, config: %{host: host, port: port})

        assert {:error, :unknown_error} = SyslogAdaptor.test_connection(backend)
      end
    end

    test "Postgres doesn't connect", %{listener: listener, port: port} do
      for query <- ["", "?hostname=127.0.0.1", "?endpoints=127.0.0.1"] do
        backend =
          insert(:backend,
            type: :postgres,
            config: %{url: "postgresql://user:pass@localhost:#{port}/db#{query}"}
          )

        start_repo(backend)
        assert_no_connection(listener)
      end
    end

    test "ClickHouse connection checks don't connect", %{listener: listener, port: port} do
      assert {:error, _reason} = ClickHouseAdaptor.test_connection(clickhouse_backend(port))
      assert_no_connection(listener)
    end

    test "ClickHouse query pools don't connect", %{listener: listener, port: port} do
      backend = clickhouse_backend(port)
      start_supervised!({ConnectionManager, backend})
      ConnectionManager.ensure_pool_started(backend)

      assert_no_connection(listener)
    end

    test "ClickHouse inserts don't connect", %{listener: listener, port: port} do
      backend = clickhouse_backend(port)

      assert {:error, @address_error} =
               Ingester.insert_compressed(backend, "logs", :log, :zlib.gzip(""))

      assert_no_connection(listener)
    end

    test "source notifications don't connect", %{listener: listener, port: port} do
      source = insert(:source, user: insert(:user), webhook_notification_url: url(port))

      for module <- [WebhookNotificationServer.Client, WebhookNotificationServer.DiscordClient] do
        assert {:error, @address_error} = module.post(module.new(), source, 1)
      end

      assert {:error, @address_error} = SlackAdaptor.Client.send(url(port), %{blocks: []})
      assert_no_connection(listener)
    end

    test "public hosts are still reachable" do
      stub(Finch, :request, fn request, _pool, _opts ->
        assert request.host == "1.1.1.1"
        {:ok, %Finch.Response{status: 200, body: "", headers: []}}
      end)

      backend = clickhouse_backend(8123, "http://1.1.1.1")

      assert :ok = Ingester.insert_compressed(backend, "logs", :log, :zlib.gzip(""))
    end
  end

  describe "with private addresses allowed" do
    setup do
      Application.put_env(:logflare, :allow_private_backend_addresses, true)
    end

    test "source notifications connect", %{listener: listener, port: port} do
      source = insert(:source, user: insert(:user), webhook_notification_url: url(port))

      for send_notification <- [
            fn -> post_notification(WebhookNotificationServer.Client, source) end,
            fn -> post_notification(WebhookNotificationServer.DiscordClient, source) end,
            fn -> SlackAdaptor.Client.send(url(port), %{blocks: []}) end
          ] do
        task = Task.async(send_notification)
        assert {:ok, socket} = :gen_tcp.accept(listener, 1_000)
        :ok = :gen_tcp.send(socket, "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")

        assert {:ok, %Tesla.Env{status: 200}} = Task.await(task)
      end
    end

    test "syslog connects", %{port: port} do
      assert {:ok, _socket} = Socket.connect(%{host: "localhost", port: port}, 500)
    end

    test "Postgres connects", %{listener: listener, port: port} do
      backend =
        insert(:backend,
          type: :postgres,
          config: %{url: "postgresql://user:pass@localhost:#{port}/db"}
        )

      start_repo(backend)
      assert {:ok, _socket} = :gen_tcp.accept(listener, 1_000)
    end

    test "ClickHouse query pools connect", %{listener: listener, port: port} do
      backend = clickhouse_backend(port)
      start_supervised!({ConnectionManager, backend})
      ConnectionManager.ensure_pool_started(backend)

      assert {:ok, _socket} = :gen_tcp.accept(listener, 1_000)
    end
  end

  defp url(port), do: "http://127.0.0.1:#{port}/hook"

  defp post_notification(module, source), do: module.post(module.new(), source, 1)

  defp clickhouse_backend(port, url \\ "http://127.0.0.1") do
    insert(:backend,
      type: :clickhouse,
      config: %{
        url: "#{url}:#{port}",
        port: port,
        database: "db",
        username: "user",
        password: "pass"
      }
    )
  end

  defp start_repo(backend) do
    # The repo waits for its first connection, and the listener never answers.
    pid = spawn(fn -> PostgresAdaptor.create_repo(backend) end)

    on_exit(fn -> Process.exit(pid, :kill) end)
  end

  defp assert_no_connection(listener) do
    assert {:error, :timeout} = :gen_tcp.accept(listener, 300)
  end
end
