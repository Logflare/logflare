defmodule Logflare.Utils.DebuggingTest do
  use Logflare.DataCase

  alias Logflare.Utils.Debugging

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
