defmodule Logflare.KeyValues.CacheWarmerTest do
  @moduledoc false
  use Logflare.DataCase, async: false

  import Cachex.Spec, only: [entry: 1]
  import ExUnit.CaptureLog

  alias Logflare.ContextCache.Tombstones
  alias Logflare.KeyValues
  alias Logflare.KeyValues.Cache
  alias Logflare.KeyValues.CacheWarmer
  alias Logflare.KeyValues.KeyFilter
  alias Logflare.KeyValues.KeyValue

  @pt_key {CacheWarmer, :initialized}
  @pt_warmed_at {CacheWarmer, :warmed_at}
  @pt_filter_built_at {CacheWarmer, :filter_built_at}
  @pt_recent_since {CacheWarmer, :recent_since}
  @pt_ready_timeout_reported {CacheWarmer, :ready_timeout_reported}

  setup do
    for key <- [
          @pt_key,
          @pt_warmed_at,
          @pt_filter_built_at,
          @pt_recent_since,
          @pt_ready_timeout_reported
        ] do
      :persistent_term.erase(key)
    end

    Process.delete({CacheWarmer, :filter_retry_task})
    KeyFilter.clear()
    on_exit(&KeyFilter.clear/0)
    user = insert(:user)
    [user: user]
  end

  describe "initial warm (top-N by recency)" do
    test "populates cache with all key_values", %{user: user} do
      kv1 = insert(:key_value, user: user, key: "k1", value: %{"v" => "1"})
      kv2 = insert(:key_value, user: user, key: "k2", value: %{"v" => "2"})

      CacheWarmer.execute(nil)

      assert {:cached, kv1.value} == Cachex.get!(Cache, {:lookup, [user.id, "k1", nil]})
      assert {:cached, kv2.value} == Cachex.get!(Cache, {:lookup, [user.id, "k2", nil]})
    end

    for {context, keys, limit, warmed} <- [
          {"usage rows beyond warm_limit", [{"a", used: 1}, {"b", used: 2}, {"unused", []}], 1,
           ["a"]},
          {"usage rows below warm_limit",
           [{"old_unused", []}, {"used", used: 5}, {"new_unused", []}], 2,
           ["used", "new_unused"]},
          {"empty usage table", [{"old", []}, {"new", []}], 1, ["new"]},
          {"unused key updated after a newer insert",
           [{"updated", updated: 1}, {"newer", updated: 5}], 1, ["updated"]}
        ] do
      test context, %{user: user} do
        insert_keys(user, unquote(keys))

        assert {:ok, :ok} = CacheWarmer.warm_top_n(unquote(limit))

        assert cached_keys(user, unquote(keys)) == unquote(warmed)
      end
    end

    test "marks itself as initialized after first run" do
      refute :persistent_term.get(@pt_key, false)

      CacheWarmer.execute(nil)

      assert :persistent_term.get(@pt_key, false)
    end

    test "if cache warmer fails, does not mark itself as initialized" do
      stub(Logflare.KeyValues.CacheWarmer, :warm_top_n, fn ->
        raise RuntimeError, "test"
      end)

      assert :persistent_term.get(@pt_key, false) == false

      log =
        capture_log([level: :error], fn ->
          CacheWarmer.execute(nil)
        end)

      assert log =~ "Error performing full KeyValues.Cache warming"
      assert log =~ "RuntimeError"
      assert log =~ "test"
      assert :persistent_term.get(@pt_key, false) == false
    end

    test "a failed first warm is retried in the background", %{user: user} do
      kv = insert(:key_value, user: user, key: "k1", value: %{"v" => "1"})
      {:ok, attempts} = Agent.start_link(fn -> 0 end)

      stub(CacheWarmer, :warm_top_n, fn ->
        if Agent.get_and_update(attempts, &{&1, &1 + 1}) == 0,
          do: raise(RuntimeError, "boom"),
          else: call_original(CacheWarmer, :warm_top_n, [])
      end)

      capture_log([level: :error], fn -> CacheWarmer.execute(nil) end)

      refute :persistent_term.get(@pt_key, false)
      ref = Process.monitor(Process.get({CacheWarmer, :warm_retry_task}))

      assert_receive {:DOWN, ^ref, :process, _pid, :normal}, 2_000
      assert :persistent_term.get(@pt_key, false)
      assert {:cached, kv.value} == Cachex.get!(Cache, {:lookup, [user.id, "k1", nil]})
      assert Agent.get(attempts, & &1) == 2
    end

    test "a scheduled run leaves the first warm to a running retry" do
      test_pid = self()
      retry = spawn(fn -> Process.sleep(:infinity) end)
      Process.put({CacheWarmer, :warm_retry_task}, retry)
      stub(CacheWarmer, :warm_top_n, fn -> send(test_pid, :warm_started) end)

      CacheWarmer.execute(nil)

      refute_received :warm_started
      Process.exit(retry, :kill)
    end

    test "returns :ignore", %{user: user} do
      insert(:key_value, user: user, key: "k1", value: %{"v" => "1"})

      assert :ignore = CacheWarmer.execute(nil)
    end
  end

  describe "warm of a key-value changed within the tombstone ttl" do
    for {context, initialized?} <- [{"initial warm", false}, {"subsequent warm", true}] do
      test context, %{user: user} do
        insert(:key_value, user: user, key: "changed", value: %{"v" => "1"})
        insert(:key_value, user: user, key: "unchanged", value: %{"v" => "2"})
        Tombstones.record([{KeyValues, [user_id: user.id, key: "changed"]}])
        if unquote(initialized?), do: :persistent_term.put(@pt_key, true)

        CacheWarmer.execute(nil)

        assert {:ok, ttl} = Cachex.ttl(Cache, {:lookup, [user.id, "changed", nil]})
        assert ttl <= Application.fetch_env!(:logflare, Cache)[:provisional_ttl]

        assert {:cached, %{"v" => "2"}} =
                 Cachex.get!(Cache, {:lookup, [user.id, "unchanged", nil]})
      end
    end
  end

  describe "ready?/0" do
    setup do
      put_ready_timeout(to_timeout(day: 365))
    end

    test "is false until the first run has built the filter and warmed the cache" do
      refute CacheWarmer.ready?()

      CacheWarmer.execute(nil)

      assert CacheWarmer.ready?()
    end

    test "stays false after a failed filter build, until the background retry succeeds" do
      {:ok, attempts} = Agent.start_link(fn -> 0 end)

      stub(CacheWarmer, :rebuild_filter, fn ->
        if Agent.get_and_update(attempts, &{&1, &1 + 1}) == 0,
          do: raise(RuntimeError, "boom"),
          else: call_original(CacheWarmer, :rebuild_filter, [])
      end)

      capture_log(fn -> CacheWarmer.execute(nil) end)

      ref = Process.monitor(Process.get({CacheWarmer, :filter_retry_task}))
      assert :persistent_term.get(@pt_key, false)
      refute CacheWarmer.ready?()

      assert_receive {:DOWN, ^ref, :process, _pid, :normal}, 2_000
      assert CacheWarmer.ready?()
    end

    test "after a failed warm, is false until its retry succeeds" do
      {:ok, attempts} = Agent.start_link(fn -> 0 end)

      stub(CacheWarmer, :warm_top_n, fn ->
        if Agent.get_and_update(attempts, &{&1, &1 + 1}) == 0,
          do: raise(RuntimeError, "boom"),
          else: call_original(CacheWarmer, :warm_top_n, [])
      end)

      capture_log(fn -> CacheWarmer.execute(nil) end)

      ref = Process.monitor(Process.get({CacheWarmer, :warm_retry_task}))
      assert KeyFilter.built?()
      refute CacheWarmer.ready?()

      assert_receive {:DOWN, ^ref, :process, _pid, :normal}, 2_000
      assert CacheWarmer.ready?()
    end

    test "after a failed warm, is true once the timeout passes" do
      stub(CacheWarmer, :warm_top_n, fn -> raise RuntimeError, "boom" end)

      capture_log(fn -> CacheWarmer.execute(nil) end)

      assert KeyFilter.built?()
      refute CacheWarmer.ready?()

      put_ready_timeout(0)
      log = capture_log([level: :error], fn -> assert CacheWarmer.ready?() end)

      assert log =~ "filter built: true, warmed: false"
    end

    test "after the timeout, is true without a filter or a warm, and reports it once" do
      put_ready_timeout(0)

      log = capture_log([level: :error], fn -> assert CacheWarmer.ready?() end)

      assert log =~ "KeyValues cache was not ready"
      assert log =~ "filter built: false, warmed: false"

      log = capture_log([level: :error], fn -> assert CacheWarmer.ready?() end)

      refute log =~ "KeyValues cache was not ready"
    end

    test "once ready, keys missing from the cache are read from the database", %{user: user} do
      kv = insert(:key_value, user: user, key: "k1", value: %{"v" => "1"})
      CacheWarmer.execute(nil)

      Cachex.clear!(Cache)

      assert CacheWarmer.ready?()
      assert Cache.lookup(user.id, "k1") == kv.value
    end
  end

  describe "filter and sweep" do
    test "the filter holds every key, including keys beyond the warm limit", %{user: user} do
      insert_keys(user, [{"a", used: 1}, {"b", []}])

      assert {:ok, 2} = CacheWarmer.rebuild_filter()
      assert {:ok, :ok} = CacheWarmer.warm_top_n(1)

      assert cached_keys(user, [{"a", []}, {"b", []}]) == ["a"]
      assert KeyFilter.maybe_exists?(user.id, "a")
      assert KeyFilter.maybe_exists?(user.id, "b")
      refute KeyFilter.maybe_exists?(user.id, "missing")
    end

    test "the filter rebuild pages through more keys than one page", %{user: user} do
      now = DateTime.utc_now()

      rows =
        for i <- 1..10_001 do
          %{user_id: user.id, key: "k#{i}", value: %{}, inserted_at: now, updated_at: now}
        end

      for chunk <- Enum.chunk_every(rows, 5_000), do: Repo.insert_all(KeyValue, chunk)

      assert {:ok, 10_001} = CacheWarmer.rebuild_filter()

      for %{key: key} <- rows do
        assert KeyFilter.maybe_exists?(user.id, key)
      end
    end

    test "sweep deletes cached lookups for keys missing from the filter only", %{user: user} do
      insert(:key_value, user: user, key: "kept")
      CacheWarmer.rebuild_filter()
      Cachex.put!(Cache, {:lookup, [user.id, "kept", nil]}, {:cached, %{}})
      Cachex.put!(Cache, {:lookup, [user.id, "kept", "a"]}, {:cached, 1})
      Cachex.put!(Cache, {:lookup, [user.id, "gone", nil]}, {:cached, %{}})
      Cachex.put!(Cache, {:lookup, [user.id, "gone", "a"]}, {:cached, 1})
      Cachex.put!(Cache, {:count, user.id}, {:cached, 1})

      assert CacheWarmer.sweep() >= 2

      assert {:cached, %{}} == Cachex.get!(Cache, {:lookup, [user.id, "kept", nil]})
      assert {:cached, 1} == Cachex.get!(Cache, {:lookup, [user.id, "kept", "a"]})
      assert Cachex.get!(Cache, {:lookup, [user.id, "gone", nil]}) == nil
      assert Cachex.get!(Cache, {:lookup, [user.id, "gone", "a"]}) == nil
      assert {:cached, 1} == Cachex.get!(Cache, {:count, user.id})
    end

    test "the filter is rebuilt every 12 hours without rewriting cached values", %{user: user} do
      CacheWarmer.execute(nil)
      kv = insert(:key_value, user: user, key: "late", updated_at: minutes_ago(120))
      Cachex.put!(Cache, {:lookup, [user.id, "gone", nil]}, {:cached, %{}})

      CacheWarmer.execute(nil)
      refute KeyFilter.maybe_exists?(user.id, "late")

      :persistent_term.put(@pt_filter_built_at, DateTime.add(DateTime.utc_now(), -13, :hour))
      reject(&CacheWarmer.warm_top_n/0)
      CacheWarmer.execute(nil)

      assert KeyFilter.maybe_exists?(user.id, "late")
      assert Cachex.get!(Cache, {:lookup, [user.id, "late", nil]}) == nil
      assert Cachex.get!(Cache, {:lookup, [user.id, "gone", nil]}) == nil
      assert KeyValues.Cache.lookup(user.id, "late") == kv.value
    end

    test "a failed filter build is retried in the background without warming values",
         %{user: user} do
      insert(:key_value, user: user, key: "k1")
      {:ok, attempts} = Agent.start_link(fn -> 0 end)

      stub(CacheWarmer, :rebuild_filter, fn ->
        if Agent.get_and_update(attempts, &{&1, &1 + 1}) == 0,
          do: raise(RuntimeError, "boom"),
          else: call_original(CacheWarmer, :rebuild_filter, [])
      end)

      log = capture_log([level: :error], fn -> CacheWarmer.execute(nil) end)

      assert log =~ "Error rebuilding the KeyValues filter"
      assert KeyFilter.info() == nil
      assert :persistent_term.get(@pt_key, false)

      reject(&CacheWarmer.warm_recent/0)
      reject(&CacheWarmer.warm_top_n/0)
      ref = Process.monitor(Process.get({CacheWarmer, :filter_retry_task}))

      assert_receive {:DOWN, ^ref, :process, _pid, :normal}, 2_000
      assert KeyFilter.maybe_exists?(user.id, "k1")
      assert Agent.get(attempts, & &1) == 2
      refute_received {:cachex_warmer, _}
    end

    test "a scheduled run leaves the filter to a running retry" do
      mark_warmed()
      :persistent_term.erase(@pt_filter_built_at)
      retry = spawn(fn -> Process.sleep(:infinity) end)
      Process.put({CacheWarmer, :filter_retry_task}, retry)
      reject(&CacheWarmer.rebuild_filter/0)

      CacheWarmer.execute(nil)

      Process.exit(retry, :kill)
    end

    test "a failed rebuild keeps the previous filter", %{user: user} do
      insert(:key_value, user: user, key: "k1")
      CacheWarmer.execute(nil)
      :persistent_term.put(@pt_filter_built_at, DateTime.add(DateTime.utc_now(), -13, :hour))
      stub(KeyFilter, :rebuild, fn _count, _fun -> raise RuntimeError, "boom" end)

      capture_log([level: :error], fn -> CacheWarmer.execute(nil) end)

      assert KeyFilter.maybe_exists?(user.id, "k1")
    end

    test "the rebuild adds recently changed keys from the primary", %{user: user} do
      insert(:key_value, user: user, key: "lagging")

      Repo
      |> expect(:all, fn _query -> [] end)
      |> expect(:all, &call_original(Repo, :all, [&1]))
      |> expect(:with_primary, &call_original(Repo, :with_primary, [&1]))

      assert {:ok, 0} = CacheWarmer.rebuild_filter()

      assert KeyFilter.maybe_exists?(user.id, "lagging")
    end
  end

  describe "TTL of warmed entries" do
    test "the initial warm writes entries with a jittered TTL", %{user: user} do
      insert(:key_value, user: user, key: "k1")

      assert {:ok, :ok} = CacheWarmer.warm_top_n(10)

      assert_jittered_ttl({:lookup, [user.id, "k1", nil]})
    end

    test "a recent warm writes entries with a jittered TTL", %{user: user} do
      insert(:key_value, user: user, key: "k1")

      CacheWarmer.warm_recent()

      assert_jittered_ttl({:lookup, [user.id, "k1", nil]})
    end

    test "a recent warm gives each 500-entry chunk its own TTL", %{user: user} do
      now = DateTime.utc_now()

      rows =
        for i <- 1..1000 do
          %{user_id: user.id, key: "k#{i}", value: %{"v" => i}, inserted_at: now, updated_at: now}
        end

      Repo.insert_all(KeyValue, rows)
      first_ttl = to_timeout(day: 1, hour: 1)
      second_ttl = to_timeout(day: 1, hour: 2)

      Cache
      |> expect(:lookup_ttl, fn -> first_ttl end)
      |> expect(:lookup_ttl, fn -> second_ttl end)

      CacheWarmer.warm_recent()

      ttls =
        for i <- 1..1000 do
          cache_key = {:lookup, [user.id, "k#{i}", nil]}
          {:ok, entry(expiration: ttl)} = Cachex.inspect(Cache, {:entry, cache_key})
          ttl
        end

      assert Enum.frequencies(ttls) == %{first_ttl => 500, second_ttl => 500}
    end
  end

  describe "subsequent warm (recent records only)" do
    test "a database error is logged and the next run warms the records it missed",
         %{user: user} do
      mark_warmed()
      :persistent_term.put(@pt_recent_since, minutes_ago(10))
      KeyFilter.rebuild(0, fn _filter -> :ok end)
      insert(:key_value, user: user, key: "missed", updated_at: minutes_ago(8))

      stub(Repo, :all, fn query -> call_original(Repo, :all, [query]) end)

      expect(Repo, :all, fn _query ->
        raise DBConnection.ConnectionError, "connection not available"
      end)

      log = capture_log(fn -> assert CacheWarmer.execute(nil) == :ignore end)

      assert log =~ "Error warming recent KeyValues: connection not available"
      refute KeyFilter.maybe_exists?(user.id, "missed")

      assert CacheWarmer.execute(nil) == :ignore

      assert KeyFilter.maybe_exists?(user.id, "missed")
      assert {:cached, _value} = Cachex.get!(Cache, {:lookup, [user.id, "missed", nil]})
    end

    test "caches only recently inserted records", %{user: user} do
      old_time = DateTime.add(DateTime.utc_now(), -2, :hour)

      Repo.insert!(%Logflare.KeyValues.KeyValue{
        user_id: user.id,
        key: "old_key",
        value: %{"v" => "old"},
        inserted_at: old_time,
        updated_at: old_time
      })

      insert(:key_value, user: user, key: "new_key", value: %{"v" => "new"})

      mark_warmed()
      KeyFilter.rebuild(0, fn _filter -> :ok end)

      CacheWarmer.execute(nil)

      assert {:cached, %{"v" => "new"}} ==
               Cachex.get!(Cache, {:lookup, [user.id, "new_key", nil]})

      assert is_nil(Cachex.get!(Cache, {:lookup, [user.id, "old_key", nil]}))
      assert KeyFilter.maybe_exists?(user.id, "new_key")
      refute KeyFilter.maybe_exists?(user.id, "old_key")
    end

    test "no-ops when no recent records exist" do
      mark_warmed()

      assert :ignore = CacheWarmer.execute(nil)
    end

    test "a delayed run picks up changes since the previous run started", %{user: user} do
      mark_warmed()
      :persistent_term.put(@pt_recent_since, minutes_ago(180))
      KeyFilter.rebuild(0, fn _filter -> :ok end)

      insert(:key_value,
        user: user,
        key: "gap",
        value: %{"v" => "1"},
        updated_at: minutes_ago(120)
      )

      before_run = DateTime.utc_now()

      CacheWarmer.execute(nil)

      assert KeyFilter.maybe_exists?(user.id, "gap")
      assert {:cached, %{"v" => "1"}} == Cachex.get!(Cache, {:lookup, [user.id, "gap", nil]})
      assert DateTime.compare(:persistent_term.get(@pt_recent_since), before_run) != :lt
    end

    test "each run looks back to the previous run's start less a replica lag margin",
         %{user: user} do
      mark_warmed()
      :persistent_term.put(@pt_recent_since, minutes_ago(10))
      KeyFilter.rebuild(0, fn _filter -> :ok end)
      insert(:key_value, user: user, key: "lagged", updated_at: minutes_ago(14))
      insert(:key_value, user: user, key: "older", updated_at: minutes_ago(16))

      CacheWarmer.execute(nil)

      assert KeyFilter.maybe_exists?(user.id, "lagged")
      refute KeyFilter.maybe_exists?(user.id, "older")
    end
  end

  defp assert_jittered_ttl(cache_key) do
    {:ok, entry(expiration: ttl)} = Cachex.inspect(Cache, {:entry, cache_key})
    assert ttl > to_timeout(day: 1) and ttl <= to_timeout(day: 1, hour: 12)
  end

  defp insert_keys(user, keys) do
    for {key, opts} <- keys do
      updated_at = minutes_ago(Keyword.get(opts, :updated, 0))
      kv = insert(:key_value, user: user, key: key, updated_at: updated_at)

      if used = opts[:used] do
        insert(:key_value_usage, key_value: kv, last_used_at: minutes_ago(used))
      end
    end
  end

  defp put_ready_timeout(timeout) do
    original = Application.get_env(:logflare, CacheWarmer, [])
    on_exit(fn -> Application.put_env(:logflare, CacheWarmer, original) end)
    Application.put_env(:logflare, CacheWarmer, Keyword.put(original, :ready_timeout, timeout))
  end

  defp mark_warmed do
    :persistent_term.put(@pt_key, true)
    :persistent_term.put(@pt_warmed_at, DateTime.utc_now())
    :persistent_term.put(@pt_filter_built_at, DateTime.utc_now())
  end

  defp minutes_ago(minutes), do: DateTime.add(DateTime.utc_now(), -minutes, :minute)

  defp cached_keys(user, keys) do
    for {key, _} <- keys, Cachex.get!(Cache, {:lookup, [user.id, key, nil]}), do: key
  end
end
