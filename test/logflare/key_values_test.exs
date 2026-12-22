defmodule Logflare.KeyValuesTest do
  @moduledoc false
  use Logflare.DataCase

  alias Logflare.KeyValues
  alias Logflare.KeyValues.KeyValueUsage

  setup do
    user = insert(:user)
    [user: user]
  end

  test "CRUD operations", %{user: user} do
    value = %{"org_id" => "abc", "name" => "Acme"}

    # create
    assert {:ok, kv} = KeyValues.create_key_value(%{user_id: user.id, key: "k1", value: value})
    assert kv.key == "k1"
    assert kv.value == value

    # read
    assert {:ok, ^kv} = KeyValues.fetch_key_value_by(id: kv.id, user_id: user.id)
    assert {:error, :not_found} = KeyValues.fetch_key_value_by(id: 0, user_id: user.id)

    # update
    new_value = %{"org_id" => "xyz", "name" => "Updated"}
    assert {:ok, updated} = KeyValues.update_key_value(kv, %{value: new_value})
    assert updated.value == new_value

    # list
    assert [_] = KeyValues.list_key_values(user_id: user.id)

    # delete
    assert {:ok, _} = KeyValues.delete_key_value(kv)
    assert {:error, :not_found} = KeyValues.fetch_key_value_by(id: kv.id, user_id: user.id)
  end

  test "rejects empty map value", %{user: user} do
    assert {:error, changeset} =
             KeyValues.create_key_value(%{user_id: user.id, key: "k", value: %{}})

    assert %{value: ["must not be empty"]} = errors_on(changeset)
  end

  test "unique constraint on user_id + key", %{user: user} do
    assert {:ok, _} =
             KeyValues.create_key_value(%{user_id: user.id, key: "dup", value: %{"v" => "1"}})

    assert {:error, %Ecto.Changeset{}} =
             KeyValues.create_key_value(%{user_id: user.id, key: "dup", value: %{"v" => "2"}})
  end

  test "lookup/2 returns map or nil", %{user: user} do
    value = %{"org_id" => "org_abc", "name" => "Acme"}
    insert(:key_value, user: user, key: "proj1", value: value)

    assert ^value = KeyValues.lookup(user.id, "proj1")
    assert nil == KeyValues.lookup(user.id, "nonexistent")
  end

  test "bulk_upsert_key_values/2 inserts and upserts", %{user: user} do
    entries = [%{key: "a", value: %{"n" => "1"}}, %{key: "b", value: %{"n" => "2"}}]
    assert {2, _} = KeyValues.bulk_upsert_key_values(user.id, entries)

    # upsert overwrites
    updated = %{"n" => "updated"}
    assert {1, _} = KeyValues.bulk_upsert_key_values(user.id, [%{key: "a", value: updated}])

    for kv <- Logflare.Repo.all(KeyValues.KeyValue) do
      assert kv.updated_at
      assert kv.inserted_at
    end

    assert ^updated = KeyValues.lookup(user.id, "a")
  end

  test "bulk_upsert_key_values/2 upsert will update the updated_at timestamp", %{user: user} do
    entries = [%{key: "a", value: %{"n" => "1"}}]
    assert {1, _} = KeyValues.bulk_upsert_key_values(user.id, entries)

    assert [%{updated_at: updated_at, inserted_at: inserted_at}] =
             Logflare.Repo.all(KeyValues.KeyValue)

    :timer.sleep(50)

    assert {1, _} =
             KeyValues.bulk_upsert_key_values(user.id, [
               %{"key" => "a", "value" => %{"n" => "updated"}}
             ])

    assert [upserted] = Logflare.Repo.all(KeyValues.KeyValue)
    assert DateTime.after?(upserted.updated_at, updated_at)
    assert upserted.inserted_at == inserted_at
  end

  test "bulk_upsert_key_values/2 with unchanged values", %{user: user} do
    entries = [%{key: "a", value: %{"n" => "1"}}, %{key: "b", value: %{"n" => "2"}}]
    assert {2, _} = KeyValues.bulk_upsert_key_values(user.id, entries)
    before = Logflare.Repo.all(KeyValues.KeyValue)

    resent = [%{key: "a", value: %{"n" => "1"}}, %{key: "b", value: %{"n" => "changed"}}]
    assert {1, _} = KeyValues.bulk_upsert_key_values(user.id, resent)

    assert %{updated_at: unchanged_at} = Enum.find(before, &(&1.key == "a"))
    assert %{updated_at: ^unchanged_at} = Logflare.Repo.get_by!(KeyValues.KeyValue, key: "a")
    assert %{"n" => "changed"} = KeyValues.lookup(user.id, "b")
  end

  test "prune_usages/1", %{user: user} do
    insert(:key_value, user: user, key: "stale")
    %{id: fresh_id} = insert(:key_value, user: user, key: "fresh")
    KeyValues.bump_usages([{user.id, "stale"}], DateTime.add(DateTime.utc_now(), -31, :day))
    KeyValues.bump_usages([{user.id, "fresh"}], DateTime.add(DateTime.utc_now(), -1, :day))

    assert {1, _} = KeyValues.prune_usages(DateTime.utc_now())
    assert [%KeyValueUsage{key_value_id: ^fresh_id}] = Repo.all(KeyValueUsage)
  end

  describe "bump_usages/2" do
    alias Logflare.KeyValues.KeyValueUsage

    test "same user keys", %{user: user} do
      kv1 = insert(:key_value, user: user, key: "k1")
      kv2 = insert(:key_value, user: user, key: "k2")
      now = DateTime.utc_now()

      assert :ok = KeyValues.bump_usages([{user.id, "k1"}, {user.id, "k2"}], now)

      usages = Repo.all(KeyValueUsage)
      assert MapSet.new(usages, & &1.key_value_id) == MapSet.new([kv1.id, kv2.id])
    end

    test "multiple users keys", %{user: user} do
      other = insert(:user)
      kv1 = insert(:key_value, user: user, key: "shared")
      kv2 = insert(:key_value, user: other, key: "shared")

      assert :ok =
               KeyValues.bump_usages(
                 [{user.id, "shared"}, {other.id, "shared"}],
                 DateTime.utc_now()
               )

      values = for %{key_value_id: id} <- Repo.all(KeyValueUsage), into: MapSet.new(), do: id

      assert values == MapSet.new([kv1.id, kv2.id])
    end

    test "ignores no matching key_value", %{user: user} do
      assert :ok = KeyValues.bump_usages([{user.id, "missing"}], DateTime.utc_now())
      assert [] = Repo.all(KeyValueUsage)
    end

    test "upserts last_used_at on repeat", %{user: user} do
      kv = insert(:key_value, user: user, key: "k1")
      first = DateTime.utc_now()

      assert :ok = KeyValues.bump_usages([{user.id, "k1"}], first)

      later = DateTime.add(first, 1, :minute)
      assert :ok = KeyValues.bump_usages([{user.id, "k1"}], later)

      assert [%KeyValueUsage{key_value_id: kv_id, last_used_at: last_used_at}] =
               Repo.all(KeyValueUsage)

      assert kv_id == kv.id
      assert DateTime.compare(last_used_at, first) == :gt
    end
  end

  test "count_key_values/1", %{user: user} do
    assert 0 = KeyValues.count_key_values(user.id)
    insert(:key_value, user: user, key: "k1")
    assert 1 = KeyValues.count_key_values(user.id)
  end

  test "list_key_values/1 filters by key", %{user: user} do
    insert(:key_value, user: user, key: "k1", value: %{"v" => "1"})
    insert(:key_value, user: user, key: "k2", value: %{"v" => "2"})

    assert [%{key: "k1"}] = KeyValues.list_key_values(user_id: user.id, key: "k1")
  end

  test "bulk_delete_by_keys/2", %{user: user} do
    insert(:key_value, user: user, key: "k1", value: %{"v" => "1"})
    insert(:key_value, user: user, key: "k2", value: %{"v" => "2"})
    insert(:key_value, user: user, key: "k3", value: %{"v" => "3"})

    assert {2, _} = KeyValues.bulk_delete_by_keys(user.id, ["k1", "k2"])
    assert [%{key: "k3"}] = KeyValues.list_key_values(user_id: user.id)
  end

  test "bulk_upsert_key_values/2 emits inserted, updated and unchanged counts", %{user: user} do
    attach_events([[:logflare, :key_values, :upsert]])

    KeyValues.bulk_upsert_key_values(user.id, [
      %{key: "a", value: %{"v" => "1"}},
      %{key: "b", value: %{"v" => "1"}}
    ])

    assert_received {:telemetry, [:logflare, :key_values, :upsert],
                     %{inserted: 2, updated: 0, unchanged: 0}}

    assert {2, nil} =
             KeyValues.bulk_upsert_key_values(user.id, [
               %{key: "a", value: %{"v" => "2"}},
               %{key: "b", value: %{"v" => "1"}},
               %{key: "c", value: %{"v" => "1"}}
             ])

    assert_received {:telemetry, [:logflare, :key_values, :upsert],
                     %{inserted: 1, updated: 1, unchanged: 1}}
  end

  test "bulk deletes emit the deleted count", %{user: user} do
    attach_events([[:logflare, :key_values, :delete]])
    insert(:key_value, user: user, key: "k1", value: %{"org" => "shared"})
    insert(:key_value, user: user, key: "k2", value: %{"org" => "shared"})
    insert(:key_value, user: user, key: "k3", value: %{"org" => "other"})

    KeyValues.bulk_delete_by_keys(user.id, ["k3", "missing"])
    assert_received {:telemetry, [:logflare, :key_values, :delete], %{count: 1}}

    KeyValues.bulk_delete_by_values(user.id, "org", ["shared"])
    assert_received {:telemetry, [:logflare, :key_values, :delete], %{count: 2}}
  end

  describe "list_key_values_query/1" do
    test "returns a query scoped to user", %{user: user} do
      for i <- 1..3, do: insert(:key_value, user: user, key: "k#{i}")

      results =
        KeyValues.list_key_values_query(user_id: user.id)
        |> Logflare.Repo.all()

      assert length(results) == 3
    end

    test "filters by key", %{user: user} do
      insert(:key_value, user: user, key: "match")
      insert(:key_value, user: user, key: "other")

      results =
        KeyValues.list_key_values_query(user_id: user.id, key: "match")
        |> Logflare.Repo.all()

      assert length(results) == 1
      assert hd(results).key == "match"
    end
  end

  describe "bulk_delete_by_values/3" do
    test "deletes by accessor path (dot syntax)", %{user: user} do
      insert(:key_value, user: user, key: "k1", value: %{"org" => "shared"})
      insert(:key_value, user: user, key: "k2", value: %{"org" => "shared"})
      insert(:key_value, user: user, key: "k3", value: %{"org" => "other"})

      assert {2, _} = KeyValues.bulk_delete_by_values(user.id, "org", ["shared"])
      assert [%{key: "k3"}] = KeyValues.list_key_values(user_id: user.id)
    end

    test "deletes by accessor path (nested dot syntax)", %{user: user} do
      insert(:key_value, user: user, key: "k1", value: %{"org" => %{"id" => "abc"}})
      insert(:key_value, user: user, key: "k2", value: %{"org" => %{"id" => "abc"}})
      insert(:key_value, user: user, key: "k3", value: %{"org" => %{"id" => "xyz"}})

      assert {2, _} = KeyValues.bulk_delete_by_values(user.id, "org.id", ["abc"])
      assert [%{key: "k3"}] = KeyValues.list_key_values(user_id: user.id)
    end

    test "deletes by accessor path (jsonpath)", %{user: user} do
      insert(:key_value, user: user, key: "k1", value: %{"org" => %{"id" => "abc"}})
      insert(:key_value, user: user, key: "k2", value: %{"org" => %{"id" => "xyz"}})

      assert {1, _} = KeyValues.bulk_delete_by_values(user.id, "$.org.id", ["abc"])
      assert [%{key: "k2"}] = KeyValues.list_key_values(user_id: user.id)
    end
  end

  defp attach_events(events) do
    handler_id = "kv-write-#{inspect(make_ref())}"
    test_pid = self()

    :telemetry.attach_many(
      handler_id,
      events,
      fn event, measurements, _meta, pid ->
        if self() == pid, do: send(pid, {:telemetry, event, measurements})
      end,
      test_pid
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)
  end
end
