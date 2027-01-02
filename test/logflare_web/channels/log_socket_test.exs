defmodule LogflareWeb.LogSocketTest do
  use LogflareWeb.ChannelCase

  alias Logflare.Auth
  alias Logflare.Backends
  alias Logflare.OauthAccessTokens.OauthAccessToken
  alias Logflare.RecordUsages.Cache
  alias Logflare.Repo
  alias Logflare.Sources
  alias Logflare.User
  alias Logflare.Users
  alias LogflareWeb.LogChannel
  alias LogflareWeb.LogSocket

  setup do
    insert(:plan)
    :ok
  end

  test "usage buffer outages do not change socket authentication" do
    user = insert(:user)
    token = insert(:access_token, resource_owner: user)
    assert :ok = Supervisor.terminate_child(Logflare.ContextCache.Supervisor, Cache)

    on_exit(fn ->
      {:ok, _} = Supervisor.restart_child(Logflare.ContextCache.Supervisor, Cache)
    end)

    for params <- [%{"access_token" => token.token}, %{"api_key" => user.api_key}] do
      assert {:ok, socket} = Phoenix.ChannelTest.connect(LogSocket, params)
      assert socket.assigns.user.id == user.id
    end

    assert :error = Phoenix.ChannelTest.connect(LogSocket, %{"access_token" => "invalid"})
    assert :error = Phoenix.ChannelTest.connect(LogSocket, %{"api_key" => "invalid"})
  end

  describe "access token authentication" do
    test "access token owner can connect and ingest into their own source" do
      user = insert(:user)
      source = insert(:source, user: user)
      token = insert(:access_token, resource_owner: user)
      before_connect = System.system_time(:second)

      {:ok, socket} = Phoenix.ChannelTest.connect(LogSocket, %{"access_token" => token.token})

      timestamp = Cache.snapshot() |> Map.new() |> Map.fetch!({OauthAccessToken, token.id})
      assert timestamp >= before_connect
      assert timestamp <= System.system_time(:second)

      {:ok, _, socket} = subscribe_and_join(socket, LogChannel, "logs:#{source.token}")

      stub(Backends, :start_for_ingest, fn _source -> :ok end)

      Backends
      |> expect(:ingest_client_logs, fn batch, ingest_source ->
        assert [%{"message" => "access-token-log"}] = batch
        assert ingest_source.id == source.id
        {:ok, 1}
      end)

      Phoenix.ChannelTest.push(socket, "batch", %{"batch" => [%{"message" => "access-token-log"}]})

      Phoenix.ChannelTest.assert_push("batch", %{message: "Handled batch"})

      leave(socket)
    end

    test "replies with an error when the SourceSup does not start in time" do
      user = insert(:user)
      source = insert(:source, user: user)
      token = insert(:access_token, resource_owner: user)

      {:ok, socket} = Phoenix.ChannelTest.connect(LogSocket, %{"access_token" => token.token})
      {:ok, _, socket} = subscribe_and_join(socket, LogChannel, "logs:#{source.token}")

      stub(Backends, :start_for_ingest, fn _source -> {:error, :source_unavailable} end)
      reject(Backends, :ingest_client_logs, 2)

      Phoenix.ChannelTest.push(socket, "batch", %{"batch" => [%{"message" => "early-log"}]})

      Phoenix.ChannelTest.assert_push(
        "batch",
        %{message: "Batch error", errors: ["Source is unavailable. Send the batch again."]},
        1_000
      )

      leave(socket)
    end

    test "replies with an error when the source was deleted after the join" do
      user = insert(:user)
      source = insert(:source, user: user)
      token = insert(:access_token, resource_owner: user)

      {:ok, socket} = Phoenix.ChannelTest.connect(LogSocket, %{"access_token" => token.token})
      {:ok, _, socket} = subscribe_and_join(socket, LogChannel, "logs:#{source.token}")

      stub(Backends, :start_for_ingest, fn _source -> {:error, :source_not_found} end)
      reject(Backends, :ingest_client_logs, 2)

      Phoenix.ChannelTest.push(socket, "batch", %{"batch" => [%{"message" => "late-log"}]})

      Phoenix.ChannelTest.assert_push(
        "batch",
        %{message: "Batch error", errors: ["Source not found."]},
        1_000
      )

      leave(socket)
    end

    test "access token cannot connect with an unknown token" do
      assert :error =
               Phoenix.ChannelTest.connect(LogSocket, %{"access_token" => "not-a-real-token"})
    end

    test "access token owner cannot ingest into another user's source" do
      victim = insert(:user)
      attacker = insert(:user)
      victim_source = insert(:source, user: victim)
      token = insert(:access_token, resource_owner: attacker)

      {:ok, socket} = Phoenix.ChannelTest.connect(LogSocket, %{"access_token" => token.token})

      Backends
      |> reject(:ingest_client_logs, 2)

      assert {:error, %{reason: "Not authorized!"}} =
               subscribe_and_join(socket, LogChannel, "logs:#{victim_source.token}")
    end
  end

  describe "same rules as HTTP ingest" do
    setup do
      user = insert(:user)
      [user: user, source: insert(:source, user: user)]
    end

    test "a token joins the sources that its scopes cover", %{user: user, source: source} do
      other = insert(:source, user: user)

      for scopes <- ["", "public", "ingest", "private", "ingest:source:#{source.id}"] do
        assert {:ok, _, _socket} = join_with_scopes(user, source, scopes)
      end

      for scopes <- ["query", "ingest:source:#{other.id}"] do
        assert {:error, %{reason: "Not authorized!"}} = join_with_scopes(user, source, scopes)
      end
    end

    test "system sources, unknown sources and malformed topics are refused", %{user: user} do
      system_source =
        insert(:source, user: user, system_source: true, system_source_type: :metrics)

      {:ok, socket} = Phoenix.ChannelTest.connect(LogSocket, %{"api_key" => user.api_key})

      for topic <- [system_source.token, Ecto.UUID.generate(), "not-a-uuid"] do
        assert {:error, %{reason: "Not authorized!"}} =
                 subscribe_and_join(socket, LogChannel, "logs:#{topic}")
      end
    end

    test "a batch after the credential changed closes the channel", %{user: user, source: source} do
      Process.flag(:trap_exit, true)
      reject(Backends, :ingest_client_logs, 2)
      token = insert(:access_token, resource_owner: user)

      changes = [
        {%{"access_token" => token.token}, fn -> Auth.revoke_access_token(token) end},
        {%{"api_key" => user.api_key},
         fn -> Users.update_user_all_fields(user, %{api_key: "changed-key"}) end}
      ]

      for {params, change} <- changes do
        {:ok, socket} = Phoenix.ChannelTest.connect(LogSocket, params)
        {:ok, _, socket} = subscribe_and_join(socket, LogChannel, "logs:#{source.token}")
        ref = Process.monitor(socket.channel_pid)

        change.()
        Cachex.clear(Auth.Cache)
        Cachex.clear(Users.Cache)

        Phoenix.ChannelTest.push(socket, "batch", %{"batch" => [%{"message" => "late"}]})
        assert_push("batch", %{message: "Batch error", errors: ["Not authorized!"]}, 1_000)
        assert_receive {:DOWN, ^ref, :process, _pid, {:shutdown, :unauthorized}}, 1_000
      end
    end

    test "batches over the rate limit are refused and later ones are accepted", %{
      user: user,
      source: source
    } do
      {:ok, _, socket} = join_with_scopes(user, source, "ingest")
      stub(Backends, :start_for_ingest, fn _source -> :ok end)
      expect(Backends, :ingest_client_logs, fn _batch, _source -> {:ok, 1} end)

      expect(Users.API, :verify_api_rates_quotas, fn action ->
        assert action.source.id == source.id
        {:error, %{message: "Source rate is over the API quota.", metrics: %{}}}
      end)

      batch = %{"batch" => [%{"message" => "one"}]}
      Phoenix.ChannelTest.push(socket, "batch", batch)
      assert_push("batch", %{errors: ["Source rate is over the API quota."]}, 1_000)

      expect(Users.API, :verify_api_rates_quotas, fn _action -> {:ok, %{metrics: %{}}} end)
      Phoenix.ChannelTest.push(socket, "batch", batch)
      assert_push("batch", %{message: "Handled batch"}, 1_000)
    end

    test "a batch uses the current source settings", %{user: user, source: source} do
      {:ok, _, socket} = join_with_scopes(user, source, "ingest")
      stub(Backends, :start_for_ingest, fn _source -> :ok end)
      expect(Backends, :ingest_client_logs, fn _batch, _source -> {:ok, 1} end)

      quota = source.api_quota + 100
      source |> Ecto.Changeset.change(api_quota: quota) |> Repo.update!()
      Cachex.clear(Sources.Cache)

      expect(Users.API, :verify_api_rates_quotas, fn action ->
        assert action.source.api_quota == quota
        {:ok, %{metrics: %{}}}
      end)

      Phoenix.ChannelTest.push(socket, "batch", %{"batch" => [%{"message" => "one"}]})
      assert_push("batch", %{message: "Handled batch"}, 1_000)
    end

    test "batches are refused while the buffer is full", %{user: user, source: source} do
      {:ok, _, socket} = join_with_scopes(user, source, "ingest")
      reject(Backends, :ingest_client_logs, 2)
      stub(Backends, :cached_local_pending_buffer_full?, fn _source -> true end)

      Phoenix.ChannelTest.push(socket, "batch", %{"batch" => [%{"message" => "one"}]})
      assert_push("batch", %{errors: ["Buffer is full. Send the batch again later."]}, 1_000)
    end

    test "the credential is not part of the printed socket", %{user: user} do
      token = insert(:access_token, resource_owner: user)
      {:ok, socket} = Phoenix.ChannelTest.connect(LogSocket, %{"access_token" => token.token})
      refute inspect(socket.assigns, limit: :infinity) =~ token.token
    end

    defp join_with_scopes(user, source, scopes) do
      token = insert(:access_token, resource_owner: user, scopes: scopes)
      {:ok, socket} = Phoenix.ChannelTest.connect(LogSocket, %{"access_token" => token.token})
      subscribe_and_join(socket, LogChannel, "logs:#{source.token}")
    end
  end

  describe "log socket authorization" do
    test "owner can ingest into their own source using legacy api key" do
      user = insert(:user)
      source = insert(:source, user: user)
      before_connect = System.system_time(:second)

      {:ok, socket} = Phoenix.ChannelTest.connect(LogSocket, %{"api_key" => user.api_key})

      timestamp = Cache.snapshot() |> Map.new() |> Map.fetch!({User, user.id})
      assert timestamp >= before_connect
      assert timestamp <= System.system_time(:second)

      {:ok, _, socket} = subscribe_and_join(socket, LogChannel, "logs:#{source.token}")

      stub(Backends, :start_for_ingest, fn _source -> :ok end)

      Backends
      |> expect(:ingest_client_logs, fn batch, ingest_source ->
        assert [%{"message" => "owned-log"}] = batch
        assert ingest_source.id == source.id
        {:ok, 1}
      end)

      Phoenix.ChannelTest.push(socket, "batch", %{"batch" => [%{"message" => "owned-log"}]})
      Phoenix.ChannelTest.assert_push("batch", %{message: "Handled batch"})

      leave(socket)
    end

    test "invalid legacy API keys do not record usage" do
      snapshot = Cache.snapshot()
      assert :error = Phoenix.ChannelTest.connect(LogSocket, %{"api_key" => "invalid-key"})
      assert Cache.snapshot() == snapshot
    end

    test "legacy log socket api key cannot ingest into another user's source" do
      victim = insert(:user)
      attacker = insert(:user)
      victim_source = insert(:source, user: victim)

      {:ok, socket} =
        Phoenix.ChannelTest.connect(LogSocket, %{"api_key" => attacker.api_key})

      Backends
      |> reject(:ingest_client_logs, 2)

      assert {:error, %{reason: "Not authorized!"}} =
               subscribe_and_join(socket, LogChannel, "logs:#{victim_source.token}")
    end

    test "admin cannot ingest into any source" do
      admin = insert(:user, admin: true)
      other = insert(:user)
      other_source = insert(:source, user: other)

      {:ok, socket} = Phoenix.ChannelTest.connect(LogSocket, %{"api_key" => admin.api_key})

      Backends
      |> reject(:ingest_client_logs, 2)

      assert {:error, %{reason: "Not authorized!"}} =
               subscribe_and_join(socket, LogChannel, "logs:#{other_source.token}")
    end
  end
end
