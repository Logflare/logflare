defmodule Logflare.Utils.DebuggingTest do
  use Logflare.DataCase

  alias Logflare.Utils.Debugging

  describe "single-tenant ClickHouse" do
    TestUtils.setup_single_tenant(backend_type: :clickhouse)

    test "queue diagnostics find the shared queue when the source no longer exists" do
      source = insert(:source, user: insert(:user))
      key = {:consolidated, 0, self()}
      assert {:ok, _tid} = IngestEventQueue.upsert_tid(key)
      Repo.delete!(source)

      assert Debugging.list_counts_callback(source.id) == {Node.self(), [{key, 0}]}
      assert Debugging.list_pending_counts_callback(source.id) == {Node.self(), [{key, 0}]}
    end
  end

  test "queue diagnostics find the per-source queue when the source no longer exists" do
    source = insert(:source, user: insert(:user))
    source_id = source.id
    key = {source_id, nil, self()}
    assert {:ok, _tid} = IngestEventQueue.upsert_tid(key)
    Repo.delete!(source)

    assert Debugging.list_counts_callback(source_id) == {Node.self(), [{key, 0}]}
    assert Debugging.list_pending_counts_callback(source_id) == {Node.self(), [{key, 0}]}
  end
end
