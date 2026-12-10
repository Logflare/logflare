defmodule Logflare.Backends.Adaptor.SyslogAdaptor.PipelineTest do
  use Logflare.DataCase, async: false

  alias Logflare.Backends.Adaptor.SyslogAdaptor.Pipeline
  alias Logflare.TestUtils

  setup do
    insert(:plan)
    user = insert(:user)
    source = insert(:source, user: user)

    backend =
      insert(:backend,
        type: :syslog,
        sources: [source],
        config: %{host: "localhost", port: 6514},
        user: user
      )

    [source: source, backend: backend]
  end

  test "ack emits the acked count for the backend", %{source: source, backend: backend} do
    TestUtils.attach_forwarder([:logflare, :backends, :ingest, :ack])

    message =
      Pipeline.transform(build(:log_event, source: source),
        source_id: source.id,
        backend_id: backend.id
      )

    {acknowledger, ack_ref, _ack_data} = message.acknowledger

    assert :ok = acknowledger.ack(ack_ref, [message], [message])

    source_id = source.id
    backend_id = backend.id

    assert_receive {:telemetry_event, [:logflare, :backends, :ingest, :ack], %{count: 1},
                    %{"source_id" => ^source_id, "backend_id" => ^backend_id}}
  end
end
