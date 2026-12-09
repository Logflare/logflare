defmodule Logflare.TeamMembersTest do
  use Logflare.DataCase, async: true
  use Mimic

  import ExUnit.CaptureLog

  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Repo
  alias Logflare.TeamMembers
  alias Logflare.TeamMembers.TeamInvite
  alias Logflare.TeamUsers
  alias Logflare.TeamUsers.TeamUser
  alias Logflare.Teams

  setup do
    insert(:plan)
    stub(BigQueryAdaptor, :update_iam_policy, fn -> :ok end)
    stub(BigQueryAdaptor, :patch_dataset_access, fn _user -> {:ok, :patch_attempted} end)

    owner = insert(:user)
    team = insert(:team, user: owner)

    {:ok, owner: owner, team: team}
  end

  describe "list_members/1" do
    test "lists active and pending members sorted by email", %{team: team} do
      insert(:team_user, team: team, email: "b@example.com", name: "Bee")
      {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})
      insert(:team_user, team: insert(:team), email: "c@example.com")

      assert [
               %{email: "a@example.com", name: nil, status: :pending},
               %{email: "b@example.com", name: "Bee", status: :active}
             ] = TeamMembers.list_members(team)
    end

    test "shows an email once when it is both active and pending", %{team: team} do
      insert(:team_user, team: team, email: "a@example.com")
      Repo.insert!(%TeamInvite{team_id: team.id, email: "a@example.com"})

      assert [%{email: "a@example.com", status: :active}] = TeamMembers.list_members(team)
    end

    test "compares emails case-insensitively", %{team: team} do
      insert(:team_user, team: team, email: "Ann@x.com", name: "Ann")
      insert(:team_user, team: team, email: "ann@X.com", name: "Ann 2")
      Repo.insert!(%TeamInvite{team_id: team.id, email: "ann@x.com"})

      assert [%{email: "ann@x.com", name: "Ann", status: :active}] =
               TeamMembers.list_members(team)
    end

    test "shows an invite older than 30 days as expired", %{team: team} do
      Repo.insert!(%TeamInvite{team_id: team.id, email: "old@x.com", inserted_at: days_ago(31)})
      Repo.insert!(%TeamInvite{team_id: team.id, email: "new@x.com", inserted_at: days_ago(29)})

      assert [
               %{email: "new@x.com", status: :pending},
               %{email: "old@x.com", status: :expired}
             ] = TeamMembers.list_members(team)
    end
  end

  describe "add_member/2" do
    test "adds a pending member with a normalized email", %{team: team} do
      assert {:ok, :created, %{email: "new@example.com", status: :pending}} =
               TeamMembers.add_member(team, %{"email" => "  New@Example.com "})

      assert [%TeamInvite{email: "new@example.com"}] = Repo.all(TeamInvite)
    end

    test "returns the existing pending member", %{team: team} do
      {:ok, :created, member} = TeamMembers.add_member(team, %{"email" => "a@example.com"})

      assert {:ok, :exists, ^member} = TeamMembers.add_member(team, %{"email" => "A@example.com"})
      assert Repo.aggregate(TeamInvite, :count) == 1
    end

    test "returns the existing active member", %{team: team} do
      insert(:team_user, team: team, email: "a@example.com", name: "Ann")

      assert {:ok, :exists, %{email: "a@example.com", name: "Ann", status: :active}} =
               TeamMembers.add_member(team, %{"email" => "a@example.com"})

      assert Repo.aggregate(TeamInvite, :count) == 0
    end

    test "rejects an invalid email", %{team: team} do
      for email <- [
            "",
            "no-at-sign",
            "a@b",
            "a b@example.com",
            String.duplicate("a", 250) <> "@x.io"
          ] do
        assert {:error, %Ecto.Changeset{errors: errors}} =
                 TeamMembers.add_member(team, %{"email" => email})

        assert Keyword.has_key?(errors, :email)
      end

      assert {:error, %Ecto.Changeset{}} = TeamMembers.add_member(team, %{})
    end

    test "rejects an unknown field", %{team: team} do
      assert {:error, %Ecto.Changeset{} = changeset} =
               TeamMembers.add_member(team, %{"email" => "a@example.com", "role" => "admin"})

      assert errors_on(changeset) == %{fields: ["unknown field: role"]}
    end

    test "rejects the owner email", %{team: team, owner: owner} do
      assert {:error, %Ecto.Changeset{} = changeset} =
               TeamMembers.add_member(team, %{"email" => String.upcase(owner.email)})

      assert errors_on(changeset) == %{email: ["is the account owner"]}
    end

    test "returns the active member for an email of another case", %{team: team} do
      insert(:team_user, team: team, email: "Ann@x.com", name: "Ann")

      assert {:ok, :exists, %{email: "ann@x.com", status: :active}} =
               TeamMembers.add_member(team, %{"email" => "ann@x.com"})

      assert Repo.aggregate(TeamInvite, :count) == 0
    end

    test "renews an expired invite", %{team: team} do
      Repo.insert!(%TeamInvite{team_id: team.id, email: "old@x.com", inserted_at: days_ago(31)})

      assert {:ok, :created, %{email: "old@x.com", status: :pending}} =
               TeamMembers.add_member(team, %{"email" => "old@x.com"})

      assert [%TeamInvite{} = invite] = Repo.all(TeamInvite)
      refute TeamInvite.expired?(invite)
    end

    test "an expired invite does not hold a slot", %{team: team} do
      for email <- ["old1@x.com", "old2@x.com"] do
        Repo.insert!(%TeamInvite{team_id: team.id, email: email, inserted_at: days_ago(31)})
      end

      assert {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})
    end

    test "takes the team row lock before it counts and inserts", %{team: team} do
      handler_id = {__MODULE__, make_ref()}
      pid = self()

      :telemetry.attach(
        handler_id,
        [:logflare, :repo, :query],
        fn _event, _measurements, %{query: query}, _config -> send(pid, {:query, query}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler_id) end)

      {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})

      queries = collect_queries()
      lock_index = Enum.find_index(queries, &(&1 =~ ~r/FROM "teams".* FOR UPDATE/s))
      insert_index = Enum.find_index(queries, &(&1 =~ ~s(INSERT INTO "team_invites")))

      assert lock_index
      assert insert_index
      assert lock_index < insert_index
    end

    test "concurrent adds of the same email all succeed with one invite", %{team: team} do
      results =
        1..5
        |> Task.async_stream(fn _n ->
          TeamMembers.add_member(team, %{"email" => "same@x.com"})
        end)
        |> Enum.map(fn {:ok, result} -> result end)

      assert Enum.count(results, &match?({:ok, :created, _}, &1)) == 1
      assert Enum.count(results, &match?({:ok, :exists, _}, &1)) == 4
      assert Repo.aggregate(TeamInvite, :count) == 1
    end

    test "rejects a member over the plan limit", %{team: team} do
      insert(:team_user, team: team)
      {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})

      assert {:error, %Ecto.Changeset{} = changeset} =
               TeamMembers.add_member(team, %{"email" => "b@example.com"})

      assert errors_on(changeset) == %{email: ["cannot be added: the team is full"]}
    end
  end

  describe "remove_member/2" do
    test "removes an active member and updates BigQuery access", %{team: team, owner: owner} do
      team_user = insert(:team_user, team: team)
      owner_id = owner.id

      expect(BigQueryAdaptor, :update_iam_policy, fn -> :ok end)
      expect(BigQueryAdaptor, :patch_dataset_access, fn %{id: ^owner_id} -> {:ok, :patched} end)

      assert :ok = TeamMembers.remove_member(team, String.upcase(team_user.email))
      refute Repo.get(TeamUser, team_user.id)
    end

    test "removes a pending member", %{team: team} do
      {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})
      reject(BigQueryAdaptor, :update_iam_policy, 0)

      assert :ok = TeamMembers.remove_member(team, "a@example.com")
      assert TeamMembers.list_members(team) == []
    end

    test "returns not found for an unknown email or another team's member", %{team: team} do
      other = insert(:team_user, team: insert(:team))

      assert {:error, :not_found} = TeamMembers.remove_member(team, "nobody@example.com")
      assert {:error, :not_found} = TeamMembers.remove_member(team, other.email)
      assert Repo.get(TeamUser, other.id)
    end

    test "never removes the owner", %{team: team, owner: owner} do
      assert {:error, %Ecto.Changeset{} = changeset} =
               TeamMembers.remove_member(team, owner.email)

      assert errors_on(changeset) == %{email: ["is the account owner and cannot be removed"]}
      assert Repo.reload(owner)
    end
  end

  describe "member?/2" do
    test "matches an active member by provider and provider uid", %{team: team} do
      insert(:team_user,
        team: team,
        email: "a@example.com",
        provider: "google",
        provider_uid: "a"
      )

      assert TeamMembers.member?(team, google("other@example.com", "a"))
      refute TeamMembers.member?(team, google("b@example.com", "b"))
      refute TeamMembers.member?(insert(:team), google("a@example.com", "a"))
      refute TeamMembers.member?(team, %{email: "a@example.com"})
    end

    test "does not match a provider uid of another provider", %{team: team} do
      insert(:team_user,
        team: team,
        email: "a@example.com",
        provider: "google",
        provider_uid: "a"
      )

      refute TeamMembers.member?(team, %{
               email: "other@example.com",
               provider: "github",
               provider_uid: "a",
               email_verified: true
             })
    end

    test "matches an email of any case only when the provider verified it", %{team: team} do
      insert(:team_user,
        team: team,
        email: "a@example.com",
        provider: "google",
        provider_uid: "a"
      )

      assert TeamMembers.member?(
               team,
               Map.put(google("A@example.com", "x"), :email_verified, true)
             )

      refute TeamMembers.member?(
               team,
               Map.put(google("a@example.com", "x"), :email_verified, false)
             )

      refute TeamMembers.member?(team, google("a@example.com", "x"))
    end

    test "ignores a pending member", %{team: team} do
      {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})

      refute TeamMembers.member?(
               team,
               Map.put(google("a@example.com", "a"), :email_verified, true)
             )
    end
  end

  describe "claim_invites/1" do
    test "turns a pending member into an active member for a verified email", %{team: team} do
      {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})

      assert [%TeamUser{email: "a@example.com", provider_uid: "uid-1"}] =
               TeamMembers.claim_invites(auth_params("A@example.com", true))

      assert [%{email: "a@example.com", status: :active}] = TeamMembers.list_members(team)
      assert Repo.aggregate(TeamInvite, :count) == 0
    end

    test "does not claim for an unverified email", %{team: team} do
      {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})

      assert [] = TeamMembers.claim_invites(auth_params("a@example.com", false))

      assert [] =
               TeamMembers.claim_invites(
                 Map.delete(auth_params("a@example.com", true), :email_verified)
               )

      assert [%{status: :pending}] = TeamMembers.list_members(team)
    end

    test "a claim adds no member when its invite is gone once the claim holds the team lock", %{
      team: team
    } do
      {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})

      stub(Teams, :lock_team, fn locked -> Mimic.call_original(Teams, :lock_team, [locked]) end)

      expect(Teams, :lock_team, fn locked ->
        :ok = TeamMembers.remove_member(team, "a@example.com")
        Mimic.call_original(Teams, :lock_team, [locked])
      end)

      assert [] = TeamMembers.claim_invites(auth_params("a@example.com", true))
      assert Repo.aggregate(TeamUser, :count) == 0
    end

    test "does not claim for a different email", %{team: team} do
      {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})

      assert [] = TeamMembers.claim_invites(auth_params("b@example.com", true))
      assert [%{status: :pending}] = TeamMembers.list_members(team)
    end

    test "does not claim an expired invite", %{team: team} do
      Repo.insert!(%TeamInvite{
        team_id: team.id,
        email: "a@example.com",
        inserted_at: days_ago(31)
      })

      assert [] = TeamMembers.claim_invites(auth_params("a@example.com", true))
      refute Repo.get_by(TeamUser, team_id: team.id)
    end

    test "updates an active member of another email case and removes the invite", %{
      team: team
    } do
      team_user =
        insert(:team_user,
          team: team,
          email: "A@example.com",
          provider: "github",
          provider_uid: "g"
        )

      Repo.insert!(%TeamInvite{team_id: team.id, email: "a@example.com"})

      assert [%TeamUser{id: id}] = TeamMembers.claim_invites(auth_params("a@example.com", true))
      assert id == team_user.id
      assert Repo.aggregate(TeamUser, :count) == 1
      assert Repo.aggregate(TeamInvite, :count) == 0
    end

    test "a claim does not fail for the slot that its invite holds", %{team: team} do
      {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})
      insert(:team_user, team: team)

      assert {:error, :limit_reached} =
               TeamUsers.insert_or_update_team_user(team, google("link@example.com", "link"))

      assert [%TeamUser{email: "a@example.com"}] =
               TeamMembers.claim_invites(auth_params("a@example.com", true))
    end

    test "logs a failed claim", %{team: team} do
      {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})
      insert(:team_user, team: team)
      insert(:team_user, team: team)

      log =
        capture_log(fn ->
          assert [] = TeamMembers.claim_invites(auth_params("a@example.com", true))
        end)

      assert log =~ "pending team member claim failed"

      assert [%{status: :pending}] =
               Enum.filter(TeamMembers.list_members(team), &(&1.email == "a@example.com"))
    end

    test "drops the invite when the email now owns the team", %{team: team} do
      Repo.insert!(%TeamInvite{team_id: team.id, email: "a@example.com"})
      Repo.update!(Ecto.Changeset.change(team.user, email: "a@example.com"))

      assert [] = TeamMembers.claim_invites(auth_params("a@example.com", true))
      assert Repo.aggregate(TeamInvite, :count) == 0
      assert Repo.aggregate(TeamUser, :count) == 0
    end
  end

  defp google(email, provider_uid) do
    %{email: email, provider: "google", provider_uid: provider_uid}
  end

  defp days_ago(days) do
    NaiveDateTime.utc_now() |> NaiveDateTime.add(-days, :day) |> NaiveDateTime.truncate(:second)
  end

  defp collect_queries(acc \\ []) do
    receive do
      {:query, query} -> collect_queries([query | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  defp auth_params(email, email_verified) do
    %{
      email: email,
      email_preferred: email,
      provider: "google",
      provider_uid: "uid-1",
      token: "oauth-token",
      name: "Ann",
      email_verified: email_verified
    }
  end
end
