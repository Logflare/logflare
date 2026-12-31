defmodule Logflare.Sources.Source.WebhookNotificationServer.ClientTest do
  use Logflare.DataCase, async: false

  import ExUnit.CaptureLog
  import Mimic

  alias Logflare.Sources.Source.WebhookNotificationServer.Client

  setup :set_mimic_global

  test "logs the response of a failed request" do
    insert(:plan)
    url = "https://example.com/hooks/test"
    source = insert(:source, user: insert(:user), webhook_notification_url: url)

    stub(Tesla, :post, fn _client, ^url, _payload ->
      {:ok, %Tesla.Env{status: 404, body: "unknown webhook", url: url}}
    end)

    event = build(:log_event, source: source, event_message: "hello world")

    log =
      capture_log(
        [metadata: :all, format: {Logflare.TestUtils, :format_log_with_metadata}],
        fn -> assert {:error, _} = Client.post(Client.new(), source, 1, [event]) end
      )

    assert log =~ "unknown webhook"
    assert log =~ "404"
    refute log =~ url
    refute log =~ "hello world"
    assert log =~ "source_id: #{source.id}"
  end
end
