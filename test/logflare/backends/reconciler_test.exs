defmodule Logflare.Backends.ReconcilerTest do
  use Logflare.DataCase

  import ExUnit.CaptureLog

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Backend
  alias Logflare.Backends.Reconciler
  alias Logflare.Backends.SourceRegistry
  alias Logflare.Backends.SourceSup

  setup do
    insert(:plan)
    [user: insert(:user)]
  end

  test "backend saved without a multicast or WAL event", %{user: user} do
    source = insert(:source, user: user)
    :ok = Backends.start_source_sup(source)
    on_exit(fn -> Backends.stop_source_sup(source) end)

    backend =
      insert(:backend,
        user: user,
        sources: [source],
        type: :webhook,
        config: %{url: "http://test.com"}
      )

    start_reconciler!()
    :ok = Reconciler.reconcile()

    backend
    |> Backend.changeset(%{config: %{url: "http://other.com"}})
    |> Repo.update!()

    assert :ok = Reconciler.reconcile()

    assert %Backend{config: %{url: "http://other.com"}} = webhook_child_backend(source)
  end

  test "backend already applied on this node", %{user: user} do
    test_pid = self()
    %{id: backend_id} = insert(:backend, user: user)

    stub(Adaptor, :on_backend_config_changed, fn %Backend{id: id} ->
      send(test_pid, {:config_changed, id})
      :ok
    end)

    start_reconciler!()

    for _run <- 1..2 do
      assert :ok = Reconciler.reconcile()
      assert_received {:config_changed, ^backend_id}
    end
  end

  test "backend saved before the window", %{user: user} do
    test_pid = self()
    saved_at = NaiveDateTime.add(NaiveDateTime.utc_now(:second), -10, :minute)
    insert(:backend, user: user, updated_at: saved_at)
    stub_apply(test_pid)
    start_reconciler!()

    assert :ok = Reconciler.reconcile()

    refute_received {:applied, _backend_id}
  end

  test "more backends saved within the window than max_backends", %{user: user} do
    test_pid = self()
    now = NaiveDateTime.utc_now(:second)

    %{id: older_id} =
      insert(:backend, user: user, updated_at: NaiveDateTime.add(now, -1, :minute))

    %{id: newer_id} = insert(:backend, user: user, updated_at: now)
    stub_apply(test_pid)
    start_reconciler!(max_backends: 1)

    assert :ok = Reconciler.reconcile()

    assert_received {:applied, ^newer_id}
    refute_received {:applied, ^older_id}
  end

  test "backend whose apply exits", %{user: user} do
    test_pid = self()
    now = NaiveDateTime.utc_now(:second)
    %{id: exiting_id} = insert(:backend, user: user, updated_at: now)
    %{id: other_id} = insert(:backend, user: user, updated_at: NaiveDateTime.add(now, -1))

    stub_apply(test_pid, fn
      ^exiting_id -> exit(:boom)
      _id -> :ok
    end)

    start_reconciler!()

    log =
      capture_log([metadata: [:backend_id]], fn ->
        assert :ok = Reconciler.reconcile()
      end)

    assert_received {:applied, ^other_id}
    assert log =~ "Applying saved backend exited"
    assert log =~ "backend_id=#{exiting_id}"
  end

  test "primary database unavailable for the listing", %{user: user} do
    test_pid = self()
    insert(:backend, user: user)

    stub(Backends, :list_saved_backend_ids_from_primary, fn _since, _limit ->
      {:error, :database_unavailable}
    end)

    stub_apply(test_pid)
    start_reconciler!()

    log = capture_log(fn -> assert :ok = Reconciler.reconcile() end)

    assert log =~ "Listing saved backends failed"
    refute_received {:applied, _backend_id}
  end

  defp stub_apply(test_pid, before_apply \\ fn _id -> :ok end) do
    stub(Backends, :apply_saved_backend_local, fn id ->
      before_apply.(id)
      send(test_pid, {:applied, id})
      :ok
    end)
  end

  defp start_reconciler!(opts \\ []) do
    start_supervised!({Reconciler, Keyword.merge([interval_ms: :timer.hours(1)], opts)})
  end

  defp webhook_child_backend(source) do
    [{source_sup, _}] = Registry.lookup(SourceRegistry, {source.id, SourceSup})

    [child_id] =
      for {{Adaptor.WebhookAdaptor, _, _} = child_id, _pid, _type, _mods} <-
            Supervisor.which_children(source_sup),
          do: child_id

    {:ok, %{start: {_mod, _fun, [{_source, backend}]}}} =
      :supervisor.get_childspec(source_sup, child_id)

    backend
  end
end
