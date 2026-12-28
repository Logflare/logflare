defmodule Logflare.Networking.FinchHttpClientTest do
  @behaviour Plug

  use ExUnit.Case, async: false

  alias Logflare.Backends.Adaptor.S3Adaptor.HttpClient
  alias Logflare.Networking.FinchHttpClient

  describe "finch_opts/1" do
    test "keeps the options Finch accepts" do
      opts = [pool_timeout: 1, receive_timeout: 2, request_timeout: 3, pool_strategy: :random]

      assert FinchHttpClient.finch_opts(opts) == opts
    end

    test "renames recv_timeout to receive_timeout" do
      assert FinchHttpClient.finch_opts(recv_timeout: 5_000) == [receive_timeout: 5_000]
    end

    test "prefers an explicit receive_timeout over recv_timeout" do
      assert FinchHttpClient.finch_opts(recv_timeout: 1, receive_timeout: 2) ==
               [receive_timeout: 2]
    end

    test "drops options Finch rejects" do
      assert FinchHttpClient.finch_opts(follow_redirect: true, hackney: [pool: :x]) == []
    end

    test "returns an empty list for no options" do
      assert FinchHttpClient.finch_opts([]) == []
    end
  end

  describe "request/5" do
    setup do
      %{port: start_http_server()}
    end

    test "accepts the options ExAws passes for instance metadata and pod identity", %{port: port} do
      assert {:ok, %{status_code: 200, body: "ok"}} =
               HttpClient.request(:get, "http://127.0.0.1:#{port}/", "", [],
                 follow_redirect: false,
                 recv_timeout: 5_000
               )
    end

    test "accepts native Finch options", %{port: port} do
      assert {:ok, %{status_code: 200, body: "ok"}} =
               HttpClient.request(:get, "http://127.0.0.1:#{port}/", "", [],
                 pool_timeout: 5_000,
                 receive_timeout: 5_000
               )
    end

    test "accepts no options", %{port: port} do
      assert {:ok, %{status_code: 200}} =
               HttpClient.request(:get, "http://127.0.0.1:#{port}/", "", [], [])
    end
  end

  @impl Plug
  @spec init(term()) :: term()
  def init(opts), do: opts

  @impl Plug
  @spec call(Plug.Conn.t(), term()) :: Plug.Conn.t()
  def call(conn, _opts), do: Plug.Conn.send_resp(conn, 200, "ok")

  @spec start_http_server() :: pos_integer()
  defp start_http_server do
    ref = make_ref()

    start_supervised!(
      {Plug.Cowboy,
       scheme: :http, plug: __MODULE__, options: [ref: ref, ip: {127, 0, 0, 1}, port: 0]}
    )

    port = :ranch.get_port(ref)
    on_exit(fn -> Finch.stop_pool(Logflare.FinchS3, {:http, "127.0.0.1", port}) end)
    port
  end
end
