defmodule Logflare.KeyValues.CacheTest do
  @moduledoc false
  use Logflare.DataCase, async: false

  alias Logflare.ContextCache
  alias Logflare.KeyValues
  alias Logflare.KeyValues.CacheWarmer
  alias Logflare.KeyValues.KeyFilter
  alias Logflare.KeyValues.KeyValueUsage

  setup do
    :persistent_term.erase({CacheWarmer, :initialized})
    :persistent_term.erase({CacheWarmer, :warmed_at})
    :persistent_term.erase({CacheWarmer, :filter_built_at})
    :persistent_term.erase({CacheWarmer, :recent_since})
    KeyFilter.rebuild(0, fn _filter -> :ok end)
    on_exit(&KeyFilter.clear/0)
    user = insert(:user)
    [user: user]
  end

  test "lookup/2 fetches and caches a key in the filter", %{user: user} do
    value = %{"org_id" => "org_abc"}
    insert(:key_value, user: user, key: "proj1", value: value)
    KeyFilter.add(user.id, "proj1")

    assert ^value = KeyValues.Cache.lookup(user.id, "proj1")
    cache_key = {:lookup, [user.id, "proj1"]}
    assert {:cached, ^value} = Cachex.get!(KeyValues.Cache, cache_key)

    reject(&KeyValues.lookup/2)
    assert ^value = KeyValues.Cache.lookup(user.id, "proj1", nil)
  end

  test "lookup/3 caches whole values for prepared accessors", %{user: user} do
    value = %{"org" => %{"id" => "abc", "name" => "Acme"}}
    insert(:key_value, user: user, key: "proj1", value: value)
    KeyFilter.add(user.id, "proj1")

    assert "abc" = KeyValues.Cache.lookup(user.id, "proj1", KeyValues.prepare_accessor("org.id"))
    assert {:cached, ^value} = Cachex.get!(KeyValues.Cache, {:lookup, [user.id, "proj1"]})
    assert Cachex.get!(KeyValues.Cache, {:lookup, [user.id, "proj1", "org.id"]}) == nil

    reject(&KeyValues.lookup/2)
    reject(&KeyValues.lookup/3)

    assert "Acme" =
             KeyValues.Cache.lookup(user.id, "proj1", KeyValues.prepare_accessor("$.org.name"))

    assert KeyValues.Cache.lookup(user.id, "proj1") == value
    assert Cachex.get!(KeyValues.Cache, {:lookup, [user.id, "proj1", "$.org.name"]}) == nil
  end

  test "a key missing from the filter returns nil without a query or a cache entry",
       %{user: user} do
    insert(:key_value, user: user, key: "proj1", value: %{"org" => "a"})
    reject(&KeyValues.lookup/2)
    reject(&KeyValues.lookup/3)

    assert KeyValues.Cache.lookup(user.id, "proj1") == nil
    assert KeyValues.Cache.lookup(user.id, "proj1", KeyValues.prepare_accessor("org")) == nil
    assert Cachex.get!(KeyValues.Cache, {:lookup, [user.id, "proj1"]}) == nil
    assert Cachex.get!(KeyValues.Cache, {:lookup, [user.id, "proj1", "org"]}) == nil
  end

  test "every key reads as absent before the filter is built", %{user: user} do
    insert(:key_value, user: user, key: "proj1", value: %{"org" => "a"})
    KeyFilter.clear()
    reject(&KeyValues.lookup/2)

    assert KeyValues.Cache.lookup(user.id, "proj1") == nil
  end

  test "a key in the filter without a row caches nil", %{user: user} do
    KeyFilter.add(user.id, "gone")

    assert KeyValues.Cache.lookup(user.id, "gone") == nil
    assert {:cached, nil} = Cachex.get!(KeyValues.Cache, {:lookup, [user.id, "gone"]})
  end

  test "emits a db_lookup event only when a miss queries the database", %{user: user} do
    insert(:key_value, user: user, key: "proj1", value: %{"org" => %{"id" => "abc"}})
    KeyFilter.add(user.id, "proj1")
    handler_id = "kv-db-lookup-#{inspect(make_ref())}"

    :telemetry.attach(
      handler_id,
      [:logflare, :key_values, :cache, :db_lookup],
      fn _event, measurements, _meta, pid -> send(pid, {:db_lookup, measurements}) end,
      self()
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    assert KeyValues.Cache.lookup(user.id, "absent") == nil
    refute_received {:db_lookup, _}

    assert %{"org" => %{"id" => "abc"}} = KeyValues.Cache.lookup(user.id, "proj1")
    assert_received {:db_lookup, %{count: 1}}

    assert %{"org" => %{"id" => "abc"}} = KeyValues.Cache.lookup(user.id, "proj1")
    assert "abc" = KeyValues.Cache.lookup(user.id, "proj1", KeyValues.prepare_accessor("org.id"))
    refute_received {:db_lookup, _}
  end

  test "lookup/3 rejects unprepared accessors", %{user: user} do
    value = %{"org" => %{"id" => "abc"}}
    insert(:key_value, user: user, key: "proj1", value: value)
    KeyFilter.add(user.id, "proj1")
    assert KeyValues.Cache.lookup(user.id, "proj1") == value

    for key <- ["proj1", "missing"], path <- ["org.id", "$.org.id", {nil, []}] do
      assert_raise ArgumentError, fn -> KeyValues.Cache.lookup(user.id, key, path) end
    end
  end

  test "lookup/3 on a warmed entry", %{user: user} do
    value = %{"org" => %{"id" => "abc", "name" => "Acme"}}
    insert(:key_value, user: user, key: "proj1", value: value)
    KeyValues.CacheWarmer.warm_recent()
    reject(&KeyValues.lookup/2)
    reject(&KeyValues.lookup/3)

    for {accessor_path, expected} <- [
          {"org.id", "abc"},
          {"$.org.name", "Acme"},
          {"org.missing", nil},
          {"$.[", nil}
        ] do
      prepared = KeyValues.prepare_accessor(accessor_path)
      assert KeyValues.Cache.lookup(user.id, "proj1", prepared) == expected
      assert Cachex.get!(KeyValues.Cache, {:lookup, [user.id, "proj1", accessor_path]}) == nil
    end
  end

  test "a WAL insert adds the key to the filter", %{user: user} do
    insert(:key_value, user: user, key: "new", value: %{"org" => "a"})
    assert KeyValues.Cache.lookup(user.id, "new") == nil

    assert {:ok, _} =
             ContextCache.bust_keys([{KeyValues, user_id: user.id, key: "new", exists: true}])

    assert KeyFilter.maybe_exists?(user.id, "new")
    assert KeyValues.Cache.lookup(user.id, "new") == %{"org" => "a"}
  end

  test "a WAL delete does not add the key to the filter", %{user: user} do
    assert {:ok, _} = ContextCache.bust_keys([{KeyValues, user_id: user.id, key: "gone"}])

    refute KeyFilter.maybe_exists?(user.id, "gone")
  end

  test "busting a cached whole value refreshes every accessor", %{user: user} do
    kv =
      insert(:key_value,
        user: user,
        key: "proj1",
        value: %{"org" => %{"id" => "abc", "name" => "Acme"}}
      )

    KeyFilter.add(user.id, "proj1")

    id = KeyValues.prepare_accessor("org.id")
    name = KeyValues.prepare_accessor("$.org.name")

    assert "abc" = KeyValues.Cache.lookup(user.id, "proj1", id)
    assert "Acme" = KeyValues.Cache.lookup(user.id, "proj1", name)
    assert KeyValues.Cache.lookup(user.id, "proj1") == kv.value

    new_value = %{"org" => %{"id" => "xyz", "name" => "Updated"}}
    kv |> Ecto.Changeset.change(value: new_value) |> Repo.update!()
    assert {:ok, 1} = ContextCache.bust_keys([{KeyValues, user_id: user.id, key: "proj1"}])

    assert "xyz" = KeyValues.Cache.lookup(user.id, "proj1", id)
    assert "Updated" = KeyValues.Cache.lookup(user.id, "proj1", name)
    assert ^new_value = KeyValues.Cache.lookup(user.id, "proj1")
  end

  test "busting a key that is not cached", %{user: user} do
    assert {:ok, 0} = ContextCache.bust_keys([{KeyValues, user_id: user.id, key: "nonexistent"}])
  end

  describe "WAL changes" do
    setup %{user: user} do
      kv = insert(:key_value, user: user, key: "proj", value: %{"org" => "a"})
      CacheWarmer.execute(nil)
      assert "a" = KeyValues.Cache.lookup(user.id, "proj", KeyValues.prepare_accessor("org"))
      [kv: kv]
    end

    test "an insert makes the key visible", %{user: user} do
      insert(:key_value, user: user, key: "new", value: %{"org" => "b"})
      assert KeyValues.Cache.lookup(user.id, "new") == nil

      wal_bust(user.id, "new", exists: true)

      assert KeyValues.Cache.lookup(user.id, "new", KeyValues.prepare_accessor("org")) == "b"
    end

    test "an update replaces the cached value", %{user: user, kv: kv} do
      update_value(kv, %{"org" => "b"})

      wal_bust(user.id, "proj", exists: true)

      assert KeyValues.Cache.lookup(user.id, "proj", KeyValues.prepare_accessor("org")) == "b"
      assert KeyValues.Cache.lookup(user.id, "proj") == %{"org" => "b"}
    end

    test "a delete makes the key read as absent", %{user: user, kv: kv} do
      Repo.delete!(kv)

      wal_bust(user.id, "proj", [])

      assert KeyValues.Cache.lookup(user.id, "proj", KeyValues.prepare_accessor("org")) == nil
      assert KeyValues.Cache.lookup(user.id, "proj") == nil
    end

    test "a missed insert reads as absent until the hourly warm", %{user: user} do
      insert(:key_value, user: user, key: "new", value: %{"org" => "b"})
      assert KeyValues.Cache.lookup(user.id, "new") == nil

      hourly_warm()

      assert KeyValues.Cache.lookup(user.id, "new", KeyValues.prepare_accessor("org")) == "b"
    end

    test "a missed insert is visible after a full re-warm", %{user: user} do
      insert(:key_value, user: user, key: "new", value: %{"org" => "b"})

      full_rewarm()

      assert KeyFilter.maybe_exists?(user.id, "new")
      assert KeyValues.Cache.lookup(user.id, "new", KeyValues.prepare_accessor("org")) == "b"
    end

    test "a missed update serves the old value until the hourly warm", %{user: user, kv: kv} do
      update_value(kv, %{"org" => "b"})
      assert KeyValues.Cache.lookup(user.id, "proj") == %{"org" => "a"}

      hourly_warm()

      assert KeyValues.Cache.lookup(user.id, "proj") == %{"org" => "b"}
    end

    test "a missed delete serves the old value until a full re-warm", %{user: user, kv: kv} do
      Repo.delete!(kv)
      hourly_warm()
      assert KeyValues.Cache.lookup(user.id, "proj") == %{"org" => "a"}
      assert KeyValues.Cache.lookup(user.id, "proj", KeyValues.prepare_accessor("org")) == "a"

      full_rewarm()
      reject(&KeyValues.lookup/2)
      reject(&KeyValues.lookup/3)

      refute KeyFilter.maybe_exists?(user.id, "proj")
      assert KeyValues.Cache.lookup(user.id, "proj") == nil
      assert KeyValues.Cache.lookup(user.id, "proj", KeyValues.prepare_accessor("org")) == nil
    end

    test "a missed delete is dropped once its value expires", %{user: user, kv: kv} do
      Repo.delete!(kv)

      Cachex.expire!(KeyValues.Cache, {:lookup, [user.id, "proj"]}, 1)
      Process.sleep(5)

      assert KeyValues.Cache.lookup(user.id, "proj") == nil
      assert KeyValues.Cache.lookup(user.id, "proj", KeyValues.prepare_accessor("org")) == nil
    end
  end

  describe "touch_recent_usages/1" do
    setup %{user: user} do
      kv1 = insert(:key_value, user: user, key: "k1")
      kv2 = insert(:key_value, user: user, key: "k2")
      [kv1: kv1, kv2: kv2]
    end

    test "whole-value lookup", %{user: user, kv1: %{id: kv1_id}} do
      KeyFilter.add(user.id, "k1")
      KeyValues.Cache.lookup(user.id, "k1")

      assert {:ok, 1} = KeyValues.Cache.touch_recent_usages(DateTime.utc_now())
      assert [%KeyValueUsage{key_value_id: ^kv1_id}] = Repo.all(KeyValueUsage)
    end

    test "count key", %{user: user} do
      {:ok, true} = Cachex.put(KeyValues.Cache, {:count, user.id}, {:cached, 5})

      assert {:ok, 0} = KeyValues.Cache.touch_recent_usages(DateTime.utc_now())
      assert [] = Repo.all(KeyValueUsage)
    end

    test "outside window", %{user: user} do
      {:ok, true} = Cachex.put(KeyValues.Cache, {:lookup, [user.id, "k1"]}, {:cached, "v"})

      # Passing a future `now` makes cutoff = future - 20min, which is after the
      # entry's modified time (≈ real now), so the entry falls outside the window.
      future = DateTime.add(DateTime.utc_now(), 25, :minute)
      assert {:ok, 0} = KeyValues.Cache.touch_recent_usages(future)
      assert [] = Repo.all(KeyValueUsage)
    end

    test "entries written by the initial warm", %{user: user, kv1: %{id: kv1_id, key: key}} do
      CacheWarmer.execute(nil)
      assert {:ok, 0} = KeyValues.Cache.touch_recent_usages(DateTime.utc_now())

      Process.sleep(2)
      {:ok, true} = Cachex.put(KeyValues.Cache, {:lookup, [user.id, key]}, {:cached, "v"})

      assert {:ok, 1} = KeyValues.Cache.touch_recent_usages(DateTime.utc_now())
      assert [%KeyValueUsage{key_value_id: ^kv1_id}] = Repo.all(KeyValueUsage)
    end

    test "multiple users", %{user: user, kv1: kv1, kv2: kv2} do
      other = insert(:user)
      kv_other = insert(:key_value, user: other, key: "k3")

      for {uid, key} <- [{user.id, "k1"}, {user.id, "k2"}, {other.id, "k3"}] do
        {:ok, true} = Cachex.put(KeyValues.Cache, {:lookup, [uid, key]}, {:cached, "v"})
      end

      assert {:ok, 3} = KeyValues.Cache.touch_recent_usages(DateTime.utc_now())

      ids = Repo.all(KeyValueUsage) |> MapSet.new(& &1.key_value_id)
      assert ids == MapSet.new([kv1.id, kv2.id, kv_other.id])
    end
  end

  describe "count/1" do
    test "caches the count for a user", %{user: user} do
      insert(:key_value, user: user, key: "k1")
      insert(:key_value, user: user, key: "k2")

      assert KeyValues.Cache.count(user.id) == 2
      # Second call hits cache
      assert KeyValues.Cache.count(user.id) == 2
    end

    test "busting a cached count", %{user: user} do
      insert(:key_value, user: user, key: "k1")

      # populate cache
      assert 1 = KeyValues.Cache.count(user.id)

      # bust clears it
      ContextCache.bust_keys([{KeyValues, user_id: user.id, key: "k1"}])

      cache_key = {:count, user.id}
      assert is_nil(Cachex.get!(KeyValues.Cache, cache_key))
    end
  end

  defp wal_bust(user_id, key, opts) do
    assert {:ok, _} = ContextCache.bust_keys([{KeyValues, [user_id: user_id, key: key] ++ opts}])
  end

  defp update_value(kv, value) do
    kv |> Ecto.Changeset.change(value: value) |> Repo.update!()
  end

  defp hourly_warm do
    :persistent_term.put({CacheWarmer, :initialized}, true)
    :persistent_term.put({CacheWarmer, :filter_built_at}, DateTime.utc_now())
    CacheWarmer.execute(nil)
  end

  defp full_rewarm do
    built_at = DateTime.add(DateTime.utc_now(), -13, :hour)
    :persistent_term.put({CacheWarmer, :filter_built_at}, built_at)
    CacheWarmer.execute(nil)
    refute :persistent_term.get({CacheWarmer, :filter_built_at}) == built_at
  end
end
