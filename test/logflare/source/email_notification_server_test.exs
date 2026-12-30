defmodule Logflare.Sources.Source.EmailNotificationServerTest do
  @moduledoc false
  use Logflare.DataCase

  alias Logflare.Sources.Counters
  alias Logflare.Sources.Source.EmailNotificationServer

  setup do
    u1 = insert(:user)
    s1 = insert(:source, user_id: u1.id, notifications_every: 1000)
    [source: s1, user: u1]
  end

  describe "GenServer" do
    test "start_link/1", %{source: source} do
      {:ok, _pid} = EmailNotificationServer.start_link(source: source)
    end

    test "init/1", %{source: source} do
      EmailNotificationServer.init(source: source)
      TestUtils.retry_assert(fn -> assert_receive :check_rate end)
    end
  end

  test "emails the selected members of the source's team once", %{user: user} do
    insert(:plan, name: "Free")
    pid = self()
    stub(Logflare.Mailer, :deliver, fn email -> send(pid, {:sent, email.to}) end)

    member =
      insert(:team_user, team: insert(:team, user: user), email_preferred: "member@example.com")

    other = insert(:team_user, email_preferred: "other@example.com")

    source =
      insert(:source,
        user: user,
        notifications_every: 60_000,
        notifications: %{
          team_user_ids_for_email: [
            "#{other.id}",
            "#{member.id}",
            "#{member.id}",
            "99999999999999999999"
          ]
        }
      )

    {:ok, state} = EmailNotificationServer.init(source: source)
    Counters.increment(source.token, 1)
    assert {:noreply, _state} = EmailNotificationServer.handle_info(:check_rate, state)

    assert_received {:sent, [{_name, "member@example.com"}]}
    refute_received {:sent, _to}
  end
end
