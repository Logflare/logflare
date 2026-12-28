defmodule Logflare.Logs.RejectedLogEventsTest do
  use Logflare.DataCase

  alias Logflare.LogEvent
  alias Logflare.Logs.RejectedLogEvents

  setup do
    insert(:plan)
    user = insert(:user)
    source = insert(:source, user: user)
    on_exit(fn -> RejectedLogEvents.delete_by_source(source) end)

    [source: source]
  end

  describe "ingest/1" do
    test "records the event against its source and counts it", %{source: source} do
      event = rejected_event(source.id)

      assert :ok = RejectedLogEvents.ingest(event)

      assert [%LogEvent{id: id, valid: false}] = RejectedLogEvents.get_by_source(source)
      assert id == event.id
      assert RejectedLogEvents.count(source) == 1
    end

    test "skips an event whose source cannot be resolved", %{source: source} do
      assert :ok = RejectedLogEvents.ingest(rejected_event(999_999_999))
      assert :ok = RejectedLogEvents.ingest(rejected_event(nil))

      assert RejectedLogEvents.get_by_source(source) == []
    end
  end

  defp rejected_event(source_id) do
    %LogEvent{
      id: Ecto.UUID.generate(),
      source_id: source_id,
      body: %{"event_message" => "rejected"},
      valid: false,
      pipeline_error: %LogEvent.PipelineError{
        stage: "validators",
        type: "validate",
        message: "schema mismatch"
      }
    }
  end
end
