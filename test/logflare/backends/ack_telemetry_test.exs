defmodule Logflare.Backends.AckTelemetryTest do
  use Logflare.DataCase, async: false

  alias Logflare.Backends.AckTelemetry
  alias Logflare.TestUtils

  @event [:logflare, :backends, :ingest, :ack]

  setup do
    insert(:plan)
    user = insert(:user)
    source = insert(:source, user: user)

    backend =
      insert(:backend,
        user: user,
        type: :webhook,
        config: %{url: "http://localhost:9999"},
        metadata: %{"type" => "log-drain", "region" => "us-west"}
      )

    TestUtils.attach_forwarder(@event)

    [user: user, source: source, backend: backend]
  end

  test "emits the acked count tagged with source and prefixed backend metadata", %{
    user: user,
    source: source,
    backend: backend
  } do
    assert :ok = AckTelemetry.execute(source.id, backend.id, 3)

    assert_receive {:telemetry_event, @event, %{count: 3}, metadata}

    assert metadata == %{
             "source_id" => source.id,
             "source_uuid" => Atom.to_string(source.token),
             "backend_id" => backend.id,
             "backend_uuid" => backend.token,
             "user_id" => user.id,
             "system_source" => false,
             "backend.type" => "log-drain",
             "backend.region" => "us-west"
           }
  end

  test "omits backend tags without a backend", %{user: user, source: source} do
    assert :ok = AckTelemetry.execute(source.id, nil, 2)

    assert_receive {:telemetry_event, @event, %{count: 2}, metadata}

    assert metadata == %{
             "source_id" => source.id,
             "source_uuid" => Atom.to_string(source.token),
             "user_id" => user.id,
             "system_source" => false
           }
  end

  test "tags the backend owner without a source", %{user: user, backend: backend} do
    assert :ok = AckTelemetry.execute(nil, backend.id, 1)

    assert_receive {:telemetry_event, @event, %{count: 1}, metadata}
    assert %{"backend_id" => backend_id, "user_id" => user_id} = metadata
    assert backend_id == backend.id
    assert user_id == user.id
    refute Map.has_key?(metadata, "source_id")
  end

  test "does not emit when nothing was acked", %{source: source, backend: backend} do
    assert :ok = AckTelemetry.execute(source.id, backend.id, 0)

    refute_receive {:telemetry_event, @event, _measurements, _metadata}
  end
end
