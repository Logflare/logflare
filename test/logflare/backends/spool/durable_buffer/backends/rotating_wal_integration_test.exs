defmodule Logflare.Backends.Spool.DurableBuffer.Backends.RotatingWalIntegrationTest do
  @moduledoc """
  End-to-end proof that the two-tier commit split actually holds when a
  real `DurableBuffer` instance is wired to `RotatingWal`, wrapping a real
  `Cloud` backend: `DurableBuffer.append/3` (the fast tier — local fsync)
  must return long before the slow tier (the inner backend's
  upload+notify) settles, even though that upload was triggered by this
  exact append rotating the local file.
  """

  use ExUnit.Case, async: false

  import Mimic

  alias Logflare.Backends.Spool.DurableBuffer.Backends.Cloud
  alias Logflare.Backends.Spool.DurableBuffer.Backends.RotatingWal
  alias Logflare.Backends.Spool.Health
  alias Logflare.Backends.Spool.Queue.PubSub, as: QueueMod
  alias Logflare.Backends.Spool.Storage.GCS, as: StorageMod
  alias Logflare.Test.FakeDurableBufferBackend, as: FakeInnerBackend

  setup :set_mimic_global

  # RotatingWal.commit/4 and Cloud.commit/4 report to the real, global
  # :disk/:upload Health scopes on every call — reset both so a failure
  # here can't leak into another test file's own Health assertions.
  setup do
    on_exit(fn ->
      Health.report_recovery!(:disk)
      Health.report_recovery!(:upload)
    end)
  end

  defp wal_dir! do
    dir =
      Path.join(
        System.tmp_dir!(),
        "rotating_wal_integration_test_#{System.unique_integer([:positive])}"
      )

    on_exit(fn -> File.rm_rf!(dir) end)
    dir
  end

  test "append/3 returns fast even though it triggers a rotation whose upload is slow" do
    test_pid = self()

    # The upload parks until the test releases it, so "append returned while
    # the upload was still in flight" holds by construction, not by timing.
    stub(StorageMod, :put, fn _b, _k, body, _opts ->
      send(test_pid, {:put_started, self()})

      receive do
        :release_upload -> :ok
      end

      send(test_pid, {:put, body})
      {:ok, %{}}
    end)

    stub(QueueMod, :publish, fn ref, body ->
      send(test_pid, {:publish, ref, body})
      :ok
    end)

    name = :"rotating_wal_integration_#{System.unique_integer([:positive])}"

    backend =
      {
        RotatingWal,
        # Small enough that a single append already crosses it, forcing a
        # rotation (and thus the slow inner commit) on the very first call.
        wal_dir: wal_dir!(),
        max_batch_bytes: 4,
        worker_count: 1,
        inner_backend:
          {Cloud,
           bucket: "test-bucket",
           storage_mod: StorageMod,
           queue_mod: QueueMod,
           queue_ref: "projects/p/topics/t",
           compress: false}
      }

    start_supervised!({DurableBuffer, name: name, backend: backend, partitions: 1})

    # Prefixed with a 4-byte event-count header (see Encoder), matching
    # what the real write path hands to DurableBuffer.append/3.
    payload = <<1::32-big, "hello, rotating wal"::binary>>

    append_task = Task.async(fn -> DurableBuffer.append(name, :some_key, payload) end)

    # append/3 only waits on the LOCAL fsync, so it must complete while the
    # upload is still parked. If it waited on the upload this would time out.
    assert {:ok, {:ok, _offset}} = Task.yield(append_task, 5_000) || Task.shutdown(append_task)

    assert_receive {:put_started, upload_pid}, 5_000
    refute_received {:put, _body}
    send(upload_pid, :release_upload)

    assert_receive {:put, body}, 5_000
    assert {[^payload], _valid, ""} = DurableBuffer.WAL.decode_all(body)

    assert_receive {:publish, "projects/p/topics/t", notify_body}, 5_000
    assert %{"event_count" => 1} = Jason.decode!(notify_body)
  end

  test "a tail below max_batch_bytes still ships once traffic stops (draining)" do
    test_pid = self()

    stub(StorageMod, :put, fn _b, _k, body, _opts ->
      send(test_pid, {:put, body})
      {:ok, %{}}
    end)

    stub(QueueMod, :publish, fn ref, body ->
      send(test_pid, {:publish, ref, body})
      :ok
    end)

    name = :"rotating_wal_drain_#{System.unique_integer([:positive])}"

    backend =
      {
        RotatingWal,
        # Large enough that the append below never crosses it on its own —
        # only the idle-flush tick can rotate this tail.
        wal_dir: wal_dir!(),
        max_batch_bytes: 1_000_000,
        max_rotation_interval_ms: 20,
        worker_count: 1,
        inner_backend:
          {Cloud,
           bucket: "test-bucket",
           storage_mod: StorageMod,
           queue_mod: QueueMod,
           queue_ref: "projects/p/topics/t",
           compress: false}
      }

    start_supervised!({DurableBuffer, name: name, backend: backend, partitions: 1})

    payload = <<1::32-big, "hello, draining"::binary>>
    assert {:ok, _offset} = DurableBuffer.append(name, :some_key, payload)

    # No further traffic after this — simulates the last append before a
    # drain. Without the idle-flush tick, this tail would sit in the local
    # WAL file forever.
    assert_receive {:put, body}, 5_000
    assert {[^payload], _valid, ""} = DurableBuffer.WAL.decode_all(body)
    assert_receive {:publish, "projects/p/topics/t", _notify_body}, 5_000
  end

  test "a tail left behind by a killed committer ships after restart without new traffic" do
    name = :"rotating_wal_crash_#{System.unique_integer([:positive])}"
    interval_ms = 300

    backend =
      {RotatingWal,
       wal_dir: wal_dir!(),
       max_batch_bytes: 1_000_000,
       max_rotation_interval_ms: interval_ms,
       worker_count: 1,
       inner_backend: {FakeInnerBackend, test_pid: self()}}

    start_supervised!({DurableBuffer, name: name, backend: backend, partitions: 1})

    payload = <<1::32-big, "crashed tail"::binary>>
    assert {:ok, _offset} = DurableBuffer.append(name, :some_key, payload)

    partition = GenServer.whereis(DurableBuffer.partition_name(name, 0))
    ref = Process.monitor(partition)
    Process.exit(:sys.get_state(partition).committer, :kill)
    assert_receive {:DOWN, ^ref, :process, _, _}
    refute_received {:committed, _, _, _}

    assert_receive {:committed, 0, body, _size}, interval_ms * 5
    assert {[^payload], _valid, ""} = DurableBuffer.WAL.decode_all(body)
  end

  test "a tail left behind by a killed committer ships on the next clean shutdown" do
    name = :"rotating_wal_crash_close_#{System.unique_integer([:positive])}"

    backend =
      {RotatingWal,
       wal_dir: wal_dir!(),
       max_batch_bytes: 1_000_000,
       max_rotation_interval_ms: 60_000,
       worker_count: 1,
       inner_backend: {FakeInnerBackend, test_pid: self()}}

    start_supervised!(
      Supervisor.child_spec({DurableBuffer, name: name, backend: backend, partitions: 1},
        id: :buffer
      )
    )

    payload = <<1::32-big, "crashed tail"::binary>>
    assert {:ok, _offset} = DurableBuffer.append(name, :some_key, payload)

    partition = GenServer.whereis(DurableBuffer.partition_name(name, 0))
    ref = Process.monitor(partition)
    Process.exit(:sys.get_state(partition).committer, :kill)
    assert_receive {:DOWN, ^ref, :process, _, _}

    wait_for_restart(name, partition)
    stop_supervised!(:buffer)

    assert_receive {:committed, 0, body, _size}
    assert {[^payload], _valid, ""} = DurableBuffer.WAL.decode_all(body)
  end

  defp wait_for_restart(name, old_partition) do
    case GenServer.whereis(DurableBuffer.partition_name(name, 0)) do
      pid when is_pid(pid) and pid != old_partition ->
        :sys.get_state(pid)

      _ ->
        Process.sleep(10)
        wait_for_restart(name, old_partition)
    end
  end
end
