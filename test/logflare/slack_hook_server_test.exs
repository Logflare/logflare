defmodule Logflare.SlackHookServerTest do
  @moduledoc false
  use Logflare.DataCase

  import ExUnit.CaptureLog

  alias Logflare.Sources.Source.SlackHookServer
  alias Logflare.Backends.Adaptor.SlackAdaptor
  alias Logflare.Backends.IngestEventQueue
  alias Logflare.Sources.Counters

  setup do
    insert(:plan)
    user = insert(:user)

    source =
      insert(:source,
        user_id: user.id,
        slack_hook_url: "https://hooks.example.com/services/test",
        notifications_every: 100
      )

    IngestEventQueue.upsert_tid({source.id, nil, nil})

    [source: source, user: user]
  end

  test "test_post/1 logs the response of a failed request", %{source: source} do
    url = source.slack_hook_url
    event = build(:log_event, source: source, event_message: "hello world")
    IngestEventQueue.add_to_table({source.id, nil, nil}, [event])

    expect(SlackAdaptor.Client, :send, fn ^url, _payload ->
      {:ok, %Tesla.Env{status: 404, body: "channel_not_found", url: url}}
    end)

    log =
      capture_log(
        [metadata: :all, format: {Logflare.TestUtils, :format_log_with_metadata}],
        fn -> assert {:error, _} = SlackHookServer.test_post(source) end
      )

    assert log =~ "channel_not_found"
    assert log =~ "404"
    refute log =~ url
    refute log =~ "hello world"
    assert log =~ "events: 1"
  end

  describe "GenServer" do
    test "send only recent events", %{source: source} do
      pid = self()
      ref = make_ref()

      IngestEventQueue.add_to_table({source.id, nil}, [
        build(:log_event,
          message: "old event",
          timestamp: DateTime.utc_now() |> DateTime.add(-6, :day) |> DateTime.to_string()
        ),
        build(:log_event, message: "new event"),
        build(:log_event,
          message: "old event",
          timestamp: DateTime.utc_now() |> DateTime.add(-5, :day) |> DateTime.to_string()
        )
      ])

      SlackAdaptor.Client
      |> expect(:send, 1, fn _url, payload ->
        send(pid, {ref, payload})
        {:ok, %Tesla.Env{}}
      end)

      start_supervised!({SlackHookServer, source: source})

      Counters.increment(source.token)
      Counters.increment(source.token)

      assert_receive {^ref, %{blocks: [_section, rtf]}}, 2_000
      assert inspect(rtf) =~ "new event"
      refute inspect(rtf) =~ "old event"
    end
  end
end
