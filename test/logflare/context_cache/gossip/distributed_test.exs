defmodule Logflare.ContextCache.Gossip.DistributedTest do
  use Logflare.DataCase, async: false
  import Logflare.Factory

  alias Ecto.Adapters.SQL.Sandbox, as: EctoSandbox
  alias Logflare.ContextCache
  alias Logflare.TestUtils.Peer
  alias Logflare.Users

  @moduletag :cluster

  setup_all do
    if not Node.alive?() do
      case :net_kernel.start(:"test@127.0.0.1", %{}) do
        {:ok, _pid} ->
          on_exit(fn -> :ok = :net_kernel.stop() end)

        {:error, reason} ->
          raise """
          =============================================
          Failed to start distributed Erlang for tests.

          Please make sure `epmd` is running:

              epmd -daemon

          =============================================
          Underlying error: #{inspect(reason)}
          """
      end
    end

    original_context_cache_gossip = Application.get_env(:logflare, :context_cache_gossip)

    Application.put_env(
      :logflare,
      :context_cache_gossip,
      _guaranteed_hit = %{enabled: true, ratio: 1.0, max_nodes: 5}
    )

    on_exit(fn ->
      Application.put_env(:logflare, :context_cache_gossip, original_context_cache_gossip)
    end)

    :ok
  end

  setup do
    telemetry_ref =
      :telemetry_test.attach_event_handlers(self(), [
        [:logflare, :context_cache_gossip, :receive, :stop]
      ])

    on_exit(fn -> :telemetry.detach(telemetry_ref) end)

    peer =
      Peer.start!(%{
        name: :gossip_peer,
        host: ~c"127.0.0.1",
        env: [{~c"ERL_AFLAGS", ~c"-setcookie #{:erlang.get_cookie()}"}]
      })

    {:ok, peer: peer, telemetry_ref: telemetry_ref}
  end

  test "cache miss on peer gossips to local node", %{peer: peer, telemetry_ref: telemetry_ref} do
    user = unboxed_insert_then_delete_on_exit(:user)

    # trigger cache miss on the peer
    :peer.call(peer, Users.Cache, :get_by, [[email: user.email]])

    # wait for the local telemetry event indicating gossip was received
    assert_receive {[:logflare, :context_cache_gossip, :receive, :stop], ^telemetry_ref,
                    _measurements, %{cache: Users.Cache, action: :cached}},
                   to_timeout(second: 10)

    assert {:cached, %{} = cached} =
             Cachex.get!(Users.Cache, {:get_by, [[email: user.email]]})

    assert cached.id == user.id
  end

  test "local node drops peer gossip if record is tombstoned", %{
    peer: peer,
    telemetry_ref: telemetry_ref
  } do
    user = unboxed_insert_then_delete_on_exit(:user)

    # write tombstone LOCALLY
    ContextCache.Gossip.record_tombstones([{Users, user.id}])

    # trigger cache miss ON THE PEER
    :peer.call(peer, Users.Cache, :get_by, [[email: user.email]])

    # wait for the local telemetry event
    assert_receive {[:logflare, :context_cache_gossip, :receive, :stop], ^telemetry_ref,
                    _measurements, %{cache: Users.Cache, action: :dropped_stale}},
                   to_timeout(second: 10)

    refute Cachex.get!(Users.Cache, {:get_by, [[email: user.email]]})
  end

  defp unboxed_insert_then_delete_on_exit(kind, options \\ []) do
    record =
      EctoSandbox.unboxed_run(Logflare.Repo, fn ->
        insert(kind, options)
      end)

    on_exit(fn ->
      EctoSandbox.unboxed_run(Logflare.Repo, fn ->
        Logflare.Repo.delete(record)
      end)
    end)

    record
  end
end
