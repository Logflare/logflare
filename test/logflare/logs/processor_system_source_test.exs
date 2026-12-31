defmodule Logflare.Logs.ProcessorSystemSourceTest do
  use Logflare.DataCase

  alias Logflare.Backends
  alias Logflare.Logs.Processor
  alias Logflare.Logs.Raw
  alias Logflare.SystemMetrics.AllLogsLogged

  setup do
    start_supervised!(AllLogsLogged)
    insert(:plan)
    user = insert(:user)
    source = insert(:source, user: user)

    system_source =
      insert(:source, user: user, system_source: true, system_source_type: :metrics)

    [source: source, system_source: system_source, events: [%{"message" => "one"}]]
  end

  test "system sources take events through the system functions only", context do
    %{system_source: system_source, events: events} = context

    assert {:error, :source_not_found} = Processor.ingest(events, Raw, system_source)
    assert {:error, :source_not_found} = Backends.ingest_client_logs(events, system_source)
    assert {:ok, 1} = Processor.ingest_system(events, Raw, system_source)
  end

  test "other sources take client events", %{source: source, events: events} do
    assert {:ok, 1} = Processor.ingest(events, Raw, source)
  end
end
