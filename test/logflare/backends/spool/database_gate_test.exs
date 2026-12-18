defmodule Logflare.Backends.Spool.DatabaseGateTest do
  use ExUnit.Case, async: false

  import Mimic

  alias Logflare.Backends.Spool.DatabaseGate
  alias Logflare.Repo
  alias Logflare.TestUtils

  setup :set_mimic_global

  test "fails closed when the gate is missing" do
    refute DatabaseGate.ready?()
    assert :ok = DatabaseGate.report_unavailable()
  end

  test "a successful probe cannot clear an outage reported after that probe started" do
    test_pid = self()

    stub(Repo, :metadata_pools_available?, fn _timeout ->
      send(test_pid, {:probe_started, self()})

      receive do
        :return_success -> true
      end
    end)

    start_supervised!(DatabaseGate)
    assert_receive {:probe_started, first_probe}, 1_000
    refute DatabaseGate.ready?()

    assert :ok = DatabaseGate.report_unavailable()
    assert DatabaseGate.status() == :unavailable
    send(first_probe, :return_success)

    assert_receive {:probe_started, second_probe}, 2_000
    refute DatabaseGate.ready?()
    send(second_probe, :return_success)
    TestUtils.retry_assert(fn -> assert DatabaseGate.ready?() end)
  end
end
