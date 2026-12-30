defmodule LogflareWeb.Plugs.BufferLimiterTest do
  @moduledoc false
  use LogflareWeb.ConnCase
  alias Logflare.Backends
  alias Logflare.Backends.IngestEventQueue
  alias Logflare.ContextCache
  alias Logflare.SystemCache
  alias LogflareWeb.Plugs.BufferLimiter

  setup do
    insert(:plan)
    conn = build_conn(:post, "/api/logs", %{"message" => "some text"})
    source = insert(:source, user: insert(:user))
    table_key = {source.id, nil, self()}
    IngestEventQueue.upsert_tid(table_key)
    {:ok, conn: conn, source: source, table_key: table_key}
  end

  defp fill_queue(table_key, source) do
    events =
      build_queue_saturation_events(Backends.max_buffer_queue_len() + 500, source: source)

    IngestEventQueue.add_to_table(table_key, events)
  end

  defp fill_consolidated_queue(backend, source, count) do
    table_key = {:consolidated, backend.id, self()}
    IngestEventQueue.upsert_tid(table_key)
    IngestEventQueue.add_to_table(table_key, build_queue_saturation_events(count, source: source))
    Backends.cache_local_buffer_lens(:consolidated, backend.id)
  end

  test "OPTIONS preflight passes when no source was identified" do
    conn = build_conn(:options, "/api/logs") |> BufferLimiter.call(%{})

    refute conn.halted
  end

  test "OPTIONS preflight is still limited when a source was identified", %{source: source} do
    SystemCache
    |> stub(:memory_utilization, fn -> 0.85 end)

    conn =
      build_conn(:options, "/api/logs")
      |> assign(:source, source)
      |> BufferLimiter.call(%{})

    assert conn.halted
    assert conn.status == 429
  end

  test "returns 429 when memory utilization is at or over 85%", %{conn: conn, source: source} do
    SystemCache
    |> stub(:memory_utilization, fn -> 0.85 end)

    conn =
      conn
      |> assign(:source, source)
      |> BufferLimiter.call(%{})

    assert conn.halted
    assert json_response(conn, 429) == %{"error" => "Buffer Full: Too Many Requests"}
    assert get_resp_header(conn, "retry-after") == ["3"]
  end

  test "allows request when memory utilization is below 80%", %{conn: conn, source: source} do
    SystemCache
    |> stub(:memory_utilization, fn -> 0.79 end)

    conn =
      conn
      |> assign(:source, source)
      |> BufferLimiter.call(%{})

    refute conn.halted
  end

  test "if buffer is full of pending, return 429", %{
    conn: conn,
    source: source,
    table_key: table_key
  } do
    fill_queue(table_key, source)

    # get and cache the value
    Backends.cache_local_buffer_lens(source.id, nil)

    conn =
      conn
      |> assign(:source, source)
      |> BufferLimiter.call(%{})

    assert conn.halted
    assert json_response(conn, 429) == %{"error" => "Buffer Full: Too Many Requests"}
    assert get_resp_header(conn, "retry-after") == ["3"]
  end

  test "bug: buffer limiting is based on all queues", %{
    conn: conn,
    source: source,
    table_key: table_key
  } do
    other_table_key = {source.id, nil, self()}
    IngestEventQueue.upsert_tid(other_table_key)

    events =
      build_queue_saturation_events(round(Backends.max_buffer_queue_len() / 2), source: source)

    IngestEventQueue.add_to_table(table_key, events)
    IngestEventQueue.add_to_table(other_table_key, events)

    # get and cache the value
    Backends.cache_local_buffer_lens(source.id, nil)

    conn =
      conn
      |> assign(:source, source)
      |> BufferLimiter.call(%{})

    assert conn.halted == false

    events =
      build_queue_saturation_events(
        round(Backends.max_buffer_queue_len() / 2) + 500,
        source: source
      )

    IngestEventQueue.add_to_table(table_key, events)
    IngestEventQueue.add_to_table(other_table_key, events)

    # get and cache the value
    Backends.cache_local_buffer_lens(source.id, nil)

    conn =
      conn
      |> recycle()
      |> assign(:source, source)
      |> BufferLimiter.call(%{})

    assert conn.halted
    assert json_response(conn, 429)
  end

  test "200 if most events are ingested", %{conn: conn, source: source, table_key: table_key} do
    count = Backends.max_buffer_queue_len() - 500

    IngestEventQueue.add_to_table(
      table_key,
      build_queue_saturation_events(count, source: source)
    )

    IngestEventQueue.pop_pending(table_key, count)

    # get and cache the value
    Backends.cache_local_buffer_lens(source.id, nil)

    conn =
      conn
      |> assign(:source, source)
      |> BufferLimiter.call(%{})

    assert conn.halted == false
  end

  test "200 for uninitialized table", %{conn: conn} do
    source = insert(:source, user: insert(:user))

    conn =
      conn
      |> assign(:source, source)
      |> BufferLimiter.call(%{})

    assert conn.halted == false
  end

  test "if buffer not full, passthrough", %{conn: conn} do
    source = insert(:source, user: insert(:user))

    conn =
      conn
      |> assign(:source, source)
      |> BufferLimiter.call(%{})

    assert conn.halted == false
  end

  test "emits buffer_full telemetry only when buffer is full", %{
    conn: conn,
    source: source,
    table_key: table_key
  } do
    TestUtils.attach_forwarder([:logflare, :ingest, :requests, :buffer_full])

    Backends.cache_local_buffer_lens(source.id, nil)

    conn
    |> assign(:source, source)
    |> BufferLimiter.call(%{})

    refute_receive {:telemetry_event, [:logflare, :ingest, :requests, :buffer_full], _, _}

    fill_queue(table_key, source)

    Backends.cache_local_buffer_lens(source.id, nil)

    conn
    |> assign(:source, source)
    |> BufferLimiter.call(%{})

    source_id = source.id
    source_token = source.token

    assert_receive {:telemetry_event, [:logflare, :ingest, :requests, :buffer_full], %{count: 1},
                    %{source_id: ^source_id, source_token: ^source_token}}
  end

  describe "single-tenant ClickHouse system default" do
    TestUtils.setup_single_tenant(backend_type: :clickhouse)

    test "uses the consolidated default cache", %{
      conn: conn,
      source: source
    } do
      stub(IngestEventQueue, :max_consolidated_queue_size, fn -> 50 end)
      backend = Backends.get_default_backend(%Logflare.User{id: source.user_id})

      over_limit = Backends.max_buffer_queue_len() + 1

      Logflare.PubSubRates.Cache.cache_buffers(source.id, nil, %{
        Node.self() => %{len: over_limit, queues: [{{source.id, nil, self()}, over_limit}]}
      })

      conn = conn |> assign(:source, source) |> BufferLimiter.call(%{})
      refute conn.halted

      assert Backends.system_default_ingest_queue_key(source) == {:consolidated, backend.id}

      Logflare.PubSubRates.Cache.cache_buffers(:consolidated, backend.id, %{
        Node.self() => %{
          len: 99,
          queues: [
            {{:consolidated, backend.id, self()}, 50},
            {{:consolidated, backend.id, nil}, 49}
          ]
        }
      })

      conn = conn |> recycle() |> assign(:source, source) |> BufferLimiter.call(%{})
      refute conn.halted

      Logflare.PubSubRates.Cache.cache_buffers(:consolidated, backend.id, %{
        Node.self() => %{
          len: 101,
          queues: [
            {{:consolidated, backend.id, self()}, 50},
            {{:consolidated, backend.id, nil}, 51}
          ]
        }
      })

      conn = conn |> recycle() |> assign(:source, source) |> BufferLimiter.call(%{})

      assert conn.halted
      assert json_response(conn, 429)
    end
  end

  describe "default ingest feature" do
    setup do
      user = insert(:user)
      source = insert(:source, user: user, default_ingest_backend_enabled?: true)

      backend1 =
        insert(:backend,
          user: user,
          type: :bigquery,
          config: %{project_id: "test", dataset_id: "test"},
          default_ingest?: true
        )

      backend2 =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "http://test.com"},
          default_ingest?: false
        )

      {:ok, _} = Backends.update_source_backends(source, [backend1, backend2])

      Backends.Cache.get_backend(backend1.id)
      Backends.Cache.get_backend(backend2.id)

      conn = build_conn(:post, "/api/logs", %{"message" => "some text"})

      {:ok, conn: conn, source: source, backend1: backend1, backend2: backend2}
    end

    test "returns 429 only when default ingest backend is full", %{
      conn: conn,
      source: source,
      backend1: backend1,
      backend2: backend2
    } do
      table_key_webhook = {source.id, backend2.id, self()}
      IngestEventQueue.upsert_tid(table_key_webhook)

      fill_queue(table_key_webhook, source)

      table_key_bigquery = {source.id, backend1.id, self()}
      IngestEventQueue.upsert_tid(table_key_bigquery)

      for _ <- 1..100 do
        le = build(:log_event, source: source)
        IngestEventQueue.add_to_table(table_key_bigquery, [le])
      end

      Backends.cache_local_buffer_lens(source.id, nil)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      assert conn.halted == false
    end

    test "ignores a full backend queue when default_ingest? is nil", %{
      conn: conn,
      source: source,
      backend2: backend
    } do
      backend
      |> Ecto.Changeset.change(default_ingest?: nil)
      |> Logflare.Repo.update!()

      Backends.clear_list_backends_cache(source.id)
      table_key = {source.id, backend.id, self()}
      IngestEventQueue.upsert_tid(table_key)
      fill_queue(table_key, source)
      Backends.cache_local_buffer_lens(source.id, backend.id)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      refute conn.halted
    end

    test "returns 429 when default ingest backend is full", %{
      conn: conn,
      source: source
    } do
      table_key = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(table_key)

      # Fill up the default ingest backend
      fill_queue(table_key, source)

      Backends.cache_local_buffer_lens(source.id, nil)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      assert conn.halted
      assert json_response(conn, 429)
    end

    test "falls back to regular buffer check when default_ingest_backend_enabled? is false", %{
      conn: conn
    } do
      source = insert(:source, user: insert(:user), default_ingest_backend_enabled?: false)

      table_key = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(table_key)

      fill_queue(table_key, source)

      Backends.cache_local_buffer_lens(source.id, nil)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      assert conn.halted
      assert json_response(conn, 429)
    end

    test "returns 429 when system default queue is full even if user defaults are not", %{
      conn: conn,
      source: source,
      backend1: backend1
    } do
      system_queue_key = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(system_queue_key)

      fill_queue(system_queue_key, source)

      user_queue_key = {source.id, backend1.id, self()}
      IngestEventQueue.upsert_tid(user_queue_key)

      for _ <- 1..100 do
        le = build(:log_event, source: source)
        IngestEventQueue.add_to_table(user_queue_key, [le])
      end

      Backends.cache_local_buffer_lens(source.id, nil)
      Backends.cache_local_buffer_lens(source.id, backend1.id)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      assert conn.halted
      assert json_response(conn, 429)
    end

    test "returns 429 when user's backend default ingest queue is full even if system queue is not",
         %{
           conn: conn,
           source: source,
           backend1: backend1
         } do
      system_queue_key = {source.id, nil, spawn(fn -> :ok end)}
      IngestEventQueue.upsert_tid(system_queue_key)

      for _ <- 1..100 do
        le = build(:log_event, source: source)
        IngestEventQueue.add_to_table(system_queue_key, [le])
      end

      user_queue_key = {source.id, backend1.id, spawn(fn -> :ok end)}
      IngestEventQueue.upsert_tid(user_queue_key)

      fill_queue(user_queue_key, source)

      Backends.cache_local_buffer_lens(source.id, nil)
      Backends.cache_local_buffer_lens(source.id, backend1.id)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      assert conn.halted
      assert json_response(conn, 429)
    end

    test "ignores a full default ingest backend after it is disabled", %{
      conn: conn,
      source: source,
      backend1: backend
    } do
      user_queue_key = {source.id, backend.id, self()}
      IngestEventQueue.upsert_tid(user_queue_key)
      fill_queue(user_queue_key, source)
      Backends.cache_local_buffer_lens(source.id, backend.id)

      limited_conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      assert limited_conn.halted

      backend
      |> Ecto.Changeset.change(enabled: false)
      |> Logflare.Repo.update!()

      Backends.clear_list_backends_cache(source.id)

      conn =
        conn
        |> recycle()
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      refute conn.halted
    end

    test "allows request when both system and default ingest buffers have space", %{
      conn: conn,
      source: source,
      backend1: backend1
    } do
      system_queue_key = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(system_queue_key)

      for _ <- 1..100 do
        le = build(:log_event, source: source)
        IngestEventQueue.add_to_table(system_queue_key, [le])
      end

      user_queue_key = {source.id, backend1.id, self()}
      IngestEventQueue.upsert_tid(user_queue_key)

      for _ <- 1..100 do
        le = build(:log_event, source: source)
        IngestEventQueue.add_to_table(user_queue_key, [le])
      end

      Backends.cache_local_buffer_lens(source.id, nil)
      Backends.cache_local_buffer_lens(source.id, backend1.id)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      refute conn.halted
    end

    test "ignores unlinked backend buffers even if backend has default ingest enabled", %{
      conn: conn
    } do
      user = insert(:user)
      source = insert(:source, user: user, default_ingest_backend_enabled?: true)

      unlinked_backend =
        insert(:backend,
          user: user,
          type: :bigquery,
          config: %{project_id: "test", dataset_id: "test"},
          default_ingest?: true
        )

      unlinked_queue_key = {source.id, unlinked_backend.id, self()}
      IngestEventQueue.upsert_tid(unlinked_queue_key)

      fill_queue(unlinked_queue_key, source)

      Backends.cache_local_buffer_lens(source.id, unlinked_backend.id)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      assert conn.halted == false
    end

    test "returns 429 when system buffer is full, even if source has default ingest disabled", %{
      conn: conn
    } do
      user = insert(:user)
      source = insert(:source, user: user, default_ingest_backend_enabled?: false)

      backend =
        insert(:backend,
          user: user,
          type: :bigquery,
          config: %{project_id: "test", dataset_id: "test"},
          default_ingest?: true
        )

      {:ok, _} = Backends.update_source_backends(source, [backend])

      backend_queue_key = {source.id, backend.id, self()}
      IngestEventQueue.upsert_tid(backend_queue_key)

      fill_queue(backend_queue_key, source)

      Backends.cache_local_buffer_lens(source.id, backend.id)

      other_queue_key = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(other_queue_key)

      fill_queue(other_queue_key, source)

      Backends.cache_local_buffer_lens(source.id, nil)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      assert conn.halted
      assert json_response(conn, 429)
    end

    test "ignores backend buffers when source has default ingest disabled", %{
      conn: conn
    } do
      user = insert(:user)
      source = insert(:source, user: user, default_ingest_backend_enabled?: false)

      backend =
        insert(:backend,
          user: user,
          type: :bigquery,
          config: %{project_id: "test", dataset_id: "test"},
          default_ingest?: true
        )

      {:ok, _} = Backends.update_source_backends(source, [backend])

      backend_queue_key = {source.id, backend.id, self()}
      IngestEventQueue.upsert_tid(backend_queue_key)

      fill_queue(backend_queue_key, source)

      Backends.cache_local_buffer_lens(source.id, backend.id)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      refute conn.halted
    end

    test "returns 429 when user-configured ClickHouse default backend is full but system default is not",
         %{conn: conn} do
      stub(IngestEventQueue, :max_consolidated_queue_size, fn -> 50 end)
      user = insert(:user)
      source = insert(:source, user: user, default_ingest_backend_enabled?: true)

      clickhouse_backend =
        insert(:backend,
          user: user,
          type: :clickhouse,
          config: %{
            url: "http://localhost:8123",
            username: "default",
            password: "",
            database: "test_db"
          },
          default_ingest?: true
        )

      {:ok, _} = Backends.update_source_backends(source, [clickhouse_backend])

      # Keep system default queue under the limit
      system_queue_key = {source.id, nil, self()}
      IngestEventQueue.upsert_tid(system_queue_key)

      for _ <- 1..100 do
        le = build(:log_event, source: source)
        IngestEventQueue.add_to_table(system_queue_key, [le])
      end

      fill_consolidated_queue(clickhouse_backend, source, 51)

      Backends.cache_local_buffer_lens(source.id, nil)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      assert conn.halted
      assert json_response(conn, 429)
    end
  end

  describe "account default ingest backend" do
    setup do
      user = insert(:user)

      backend =
        insert(:backend,
          user: user,
          type: :clickhouse,
          config: %{url: "http://localhost:8123", database: "test_db"},
          default_ingest?: true
        )

      conn = build_conn(:post, "/api/logs", %{"message" => "some text"})

      {:ok, conn: conn, user: user, backend: backend}
    end

    test "returns 429 for an opted-in unlinked source when the default's consolidated queue is full",
         %{conn: conn, user: user, backend: backend} do
      stub(IngestEventQueue, :max_consolidated_queue_size, fn -> 50 end)
      source = insert(:source, user: user, default_ingest_backend_enabled?: true)

      fill_consolidated_queue(backend, source, 51)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      assert conn.halted
      assert json_response(conn, 429)
    end

    test "allows an opted-in unlinked source when the default's consolidated queue is below the limit",
         %{conn: conn, user: user, backend: backend} do
      stub(IngestEventQueue, :max_consolidated_queue_size, fn -> 50 end)
      source = insert(:source, user: user, default_ingest_backend_enabled?: true)

      fill_consolidated_queue(backend, source, 49)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      refute conn.halted
    end

    test "ignores a full unlinked default's consolidated queue while the backend is disabled",
         %{conn: conn, user: user, backend: backend} do
      stub(IngestEventQueue, :max_consolidated_queue_size, fn -> 50 end)
      source = insert(:source, user: user, default_ingest_backend_enabled?: true)

      fill_consolidated_queue(backend, source, 51)

      limited_conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      assert limited_conn.halted

      backend = backend |> Ecto.Changeset.change(enabled: false) |> Logflare.Repo.update!()
      assert {:ok, _} = ContextCache.bust_keys([{Backends, backend.id}])

      allowed_conn =
        conn
        |> recycle()
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      refute allowed_conn.halted

      backend |> Ecto.Changeset.change(enabled: true) |> Logflare.Repo.update!()
      assert {:ok, _} = ContextCache.bust_keys([{Backends, backend.id}])

      limited_conn =
        conn
        |> recycle()
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      assert limited_conn.halted
      assert json_response(limited_conn, 429)
    end

    test "checks the default's consolidated queue against the consolidated limit, not the per-source one",
         %{conn: conn, user: user, backend: backend} do
      source = insert(:source, user: user, default_ingest_backend_enabled?: true)

      fill_consolidated_queue(backend, source, Backends.max_buffer_queue_len() + 500)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      refute conn.halted
    end

    test "does not gate an opted-out source on the default's consolidated queue",
         %{conn: conn, user: user, backend: backend} do
      stub(IngestEventQueue, :max_consolidated_queue_size, fn -> 50 end)
      source = insert(:source, user: user, default_ingest_backend_enabled?: false)

      fill_consolidated_queue(backend, source, 51)

      conn =
        conn
        |> assign(:source, source)
        |> BufferLimiter.call(%{})

      refute conn.halted
    end
  end
end
