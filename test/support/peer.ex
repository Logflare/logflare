defmodule Logflare.TestUtils.Peer do
  @moduledoc """
  Starts an isolated Logflare test application with the current application's configuration.

  Pass a name in `peer_opts` from a distributed test to connect the peer node to
  the test runner. Unnamed peers use the standard I/O channel without distribution.
  """

  alias LogflareWeb.Endpoint

  @spec start!(map, keyword) :: pid
  def start!(peer_opts, logflare_opts \\ []) do
    defaults = %{
      connection: :standard_io,
      args: [~c"+S", ~c"2:2"],
      wait_boot: to_timeout(second: 60)
    }

    {:ok, peer, node} = :peer.start(Map.merge(defaults, peer_opts))

    ExUnit.Callbacks.on_exit(fn ->
      if Process.alive?(peer), do: :peer.stop(peer)
    end)

    connect(node)
    :ok = call(peer, :code, :add_paths, [:code.get_path()])
    {:ok, _apps} = call(peer, Application, :ensure_all_started, [:elixir])

    environment =
      for {app, _description, _version} <- Application.loaded_applications() do
        {app, Application.get_all_env(app)}
      end

    endpoint_opts = Application.fetch_env!(:logflare, Endpoint) |> Keyword.put(:server, false)

    logflare_opts =
      Keyword.merge([{Endpoint, endpoint_opts}, {:enable_cainophile, false}], logflare_opts)

    environment =
      environment
      |> Keyword.update!(:logflare, &Keyword.merge(&1, logflare_opts))
      |> Keyword.update!(:logger, &Keyword.put(&1, :default_handler, filters: [], level: :error))

    :ok = call(peer, Application, :put_all_env, [environment, [persistent: true]])

    {:ok, _apps} =
      :peer.call(peer, Application, :ensure_all_started, [:logflare], to_timeout(second: 60))

    peer
  end

  @spec call(pid, module, atom, list) :: term
  def call(peer, module, function, args) do
    :peer.call(peer, module, function, args, to_timeout(second: 40))
  end

  @spec connect(node) :: :ok
  defp connect(:nonode@nohost), do: :ok

  defp connect(node) do
    true = Node.connect(node)
    :ok
  end
end
