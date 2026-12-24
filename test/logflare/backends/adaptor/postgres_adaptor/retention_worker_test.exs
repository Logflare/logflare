defmodule Logflare.Backends.Adaptor.PostgresAdaptor.RetentionWorkerTest do
  use Logflare.DataCase, async: false
  use Oban.Testing, repo: Logflare.Repo

  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Backends.Adaptor.PostgresAdaptor.RetentionWorker
  alias Logflare.SingleTenant
  alias Logflare.Sources

  describe "single-tenant Postgres backend" do
    TestUtils.setup_single_tenant(backend_type: :postgres, seed_user: true)

    setup do
      source = insert(:source, user: SingleTenant.get_default_user())
      backend = SingleTenant.get_default_backend()
      :ok = PostgresAdaptor.create_events_table({source, backend})

      on_exit(fn -> PostgresAdaptor.destroy_instance({source, backend}) end)

      %{source: source, backend: backend}
    end

    test "deletes events older than the source's retention and keeps the others", %{
      source: source,
      backend: backend
    } do
      %{retention_days: days} = Sources.put_retention_days(source)
      expired = insert_event(source, backend, days * 24 + 1)
      kept = insert_event(source, backend, days * 24 - 1)

      assert :ok = perform_job(RetentionWorker, %{})

      assert event_ids(source, backend) == [kept]
      refute expired in event_ids(source, backend)
    end

    test "uses the TTL set on the source", %{backend: backend} do
      source = insert(:source, user: SingleTenant.get_default_user(), bigquery_table_ttl: 1)
      :ok = PostgresAdaptor.create_events_table({source, backend})
      on_exit(fn -> PostgresAdaptor.destroy_instance({source, backend}) end)

      _expired = insert_event(source, backend, 25)
      kept = insert_event(source, backend, 23)

      assert :ok = perform_job(RetentionWorker, %{})

      assert event_ids(source, backend) == [kept]
    end

    test "skips sources that have no events table yet", %{source: source, backend: backend} do
      insert(:source, user: SingleTenant.get_default_user())
      kept = insert_event(source, backend, 1)

      assert :ok = perform_job(RetentionWorker, %{})

      assert event_ids(source, backend) == [kept]
    end
  end

  describe "outside single-tenant mode" do
    setup do
      repo_config = Application.get_env(:logflare, Logflare.Repo)

      url =
        "postgresql://#{repo_config[:username]}:#{repo_config[:password]}@#{repo_config[:hostname]}/#{repo_config[:database]}"

      user = insert(:user)
      source = insert(:source, user: user)

      backend =
        insert(:backend, type: :postgres, config: %{url: url}, sources: [source], user: user)

      :ok = PostgresAdaptor.create_events_table({source, backend})
      on_exit(fn -> PostgresAdaptor.destroy_instance({source, backend}) end)

      %{source: source, backend: backend}
    end

    test "leaves Postgres backends added by users alone", %{source: source, backend: backend} do
      old = insert_event(source, backend, 24 * 90)

      assert :ok = perform_job(RetentionWorker, %{})

      assert event_ids(source, backend) == [old]
    end

    test "delete_log_events_before/4 deletes in batches until nothing older is left", %{
      source: source,
      backend: backend
    } do
      for _ <- 1..5, do: insert_event(source, backend, 48)
      kept = insert_event(source, backend, 1)
      cutoff = NaiveDateTime.add(NaiveDateTime.utc_now(), -1, :day)

      assert {:ok, 5} = PostgresAdaptor.delete_log_events_before(source, backend, cutoff, 2)

      assert event_ids(source, backend) == [kept]
    end
  end

  defp insert_event(source, backend, hours_ago) do
    timestamp =
      DateTime.utc_now()
      |> DateTime.add(-hours_ago, :hour)
      |> DateTime.to_unix(:microsecond)

    log_event = build(:log_event, source: source, timestamp: timestamp)
    {:ok, 1} = PostgresAdaptor.insert_log_event(source, backend, log_event)
    log_event.body["id"]
  end

  defp event_ids(source, backend) do
    repo = PostgresAdaptor.create_repo(backend)

    from(e in PostgresAdaptor.table_name(source), select: e.id, order_by: e.timestamp)
    |> repo.all()
  end
end
