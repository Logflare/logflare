defmodule Logflare.Backends.Adaptor.ClickHouseAdaptor.ConnectionLogFilterTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  alias Ch.RowBinary

  test "a failed ping is logged without the response text" do
    log =
      capture_log(
        [metadata: :all, format: {Logflare.TestUtils, :format_log_with_metadata}],
        fn ->
          start_pool(&Plug.Conn.send_resp(&1, 500, "text-from-the-response"))
          assert_receive :ping, 2_000
          Process.sleep(100)
        end
      )

    assert log =~ "Ch.Connection disconnected: unexpected response"
    refute log =~ "text-from-the-response"
  end

  test "a response that isn't valid text is left out too" do
    log =
      capture_log(fn ->
        start_pool(&Plug.Conn.send_resp(&1, 500, ["text-from-the-response", 255]))
        assert_receive :ping, 2_000
        Process.sleep(100)
      end)

    assert log =~ "Ch.Connection disconnected: unexpected response"
    refute log =~ "text-from-the-response"

    assert Enum.any?(
             :logger.get_primary_config().filters,
             &match?({:clickhouse_connection_errors, _filter}, &1)
           )
  end

  test "a closed connection keeps its message" do
    log =
      capture_log(fn ->
        start_pool(fn _conn -> Process.exit(self(), :kill) end)
        assert_receive :ping, 2_000
        Process.sleep(100)
      end)

    assert log =~ "Ch.Connection"
    assert log =~ "Mint.TransportError"
  end

  defp start_pool(ping) do
    test_pid = self()

    server =
      start_supervised!(
        {Bandit,
         plug: fn conn, _opts -> respond(conn, ping, test_pid) end,
         ip: :loopback,
         port: 0,
         startup_log: false}
      )

    {:ok, {_ip, port}} = ThousandIsland.listener_info(server)

    start_supervised!({Ch, scheme: "http", hostname: "localhost", port: port, pool_size: 1})
  end

  defp respond(%{request_path: "/ping"} = conn, ping, test_pid) do
    send(test_pid, :ping)
    ping.(conn)
  end

  defp respond(conn, _ping, _test_pid) do
    types = ["UInt8", "String"]

    body = [
      RowBinary.encode_names_and_types(["1", "version()"], types),
      RowBinary.encode_rows([[1, "26.6.8"]], types)
    ]

    conn
    |> Plug.Conn.put_resp_header("x-clickhouse-format", "RowBinaryWithNamesAndTypes")
    |> Plug.Conn.send_resp(200, body)
  end
end
