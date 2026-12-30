defmodule Logflare.Sources.Source.TextNotificationServerTest do
  @moduledoc false
  use Logflare.DataCase

  alias Logflare.Sources.Counters
  alias Logflare.Sources.Source.TextNotificationServer

  setup do
    u1 = insert(:user)
    s1 = insert(:source, user_id: u1.id, notifications_every: 1_000)
    plan = insert(:plan, name: "metered")
    {:ok, source: s1, user: u1, plan: plan}
  end

  describe "GenServer" do
    test "start_link/1", %{source: source, plan: plan} do
      start_supervised!({TextNotificationServer, plan: plan, source: source})
    end

    test "init/1", %{source: source, plan: plan} do
      TextNotificationServer.init(source: source, plan: plan)
      assert_receive :check_rate, 1_100
    end
  end

  test "texts the owner and the selected members of the source's team", %{plan: plan} do
    insert(:plan, name: "Free")
    pid = self()
    stub(ExTwilio.Message, :create, fn opts -> send(pid, {:sent, opts[:to]}) end)

    user = insert(:user, phone: "+15550000001")
    member = insert(:team_user, team: insert(:team, user: user), phone: "+15550000002")
    other = insert(:team_user, phone: "+15550000003")

    source =
      insert(:source,
        user: user,
        notifications_every: 60_000,
        notifications: %{
          user_text_notifications: true,
          team_user_ids_for_sms: ["#{member.id}", "#{other.id}"]
        }
      )

    {:ok, state} = TextNotificationServer.init(source: source, plan: plan)
    Counters.increment(source.token, 1)
    assert {:noreply, _state} = TextNotificationServer.handle_info(:check_rate, state)

    assert_received {:sent, "+15550000001"}
    assert_received {:sent, "+15550000002"}
    refute_received {:sent, _to}
  end

  test "no message sent if on free plan" do
    ExTwilio.Message
    |> stub()

    user = insert(:user)
    plan = insert(:plan, name: "Free")

    source =
      insert(:source,
        user: user,
        notifications_every: 1_000,
        notifications: %{user_text_notifications: true}
      )

    pid =
      start_supervised!(
        {TextNotificationServer,
         [
           plan: plan,
           source: source
         ]}
      )

    send(pid, :check_rate)
  end
end
