defmodule Logflare.TeamMembersTest do
  use Logflare.DataCase, async: true
  use Mimic

  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Repo
  alias Logflare.TeamMembers
  alias Logflare.TeamMembers.TeamInvite
  alias Logflare.TeamUsers.TeamUser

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
    test "matches an active member by provider uid or email", %{team: team} do
      insert(:team_user, team: team, email: "a@example.com", provider_uid: "uid-a")

      assert TeamMembers.member?(team, %{email: "other@example.com", provider_uid: "uid-a"})
      assert TeamMembers.member?(team, %{email: "A@example.com", provider_uid: "uid-x"})
      refute TeamMembers.member?(team, %{email: "b@example.com", provider_uid: "uid-b"})
      refute TeamMembers.member?(insert(:team), %{email: "a@example.com", provider_uid: "uid-a"})
      refute TeamMembers.member?(team, %{email: "a@example.com"})
    end

    test "ignores a pending member", %{team: team} do
      {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})

      refute TeamMembers.member?(team, %{email: "a@example.com", provider_uid: "uid-a"})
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

    test "does not claim for a different email", %{team: team} do
      {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "a@example.com"})

      assert [] = TeamMembers.claim_invites(auth_params("b@example.com", true))
      assert [%{status: :pending}] = TeamMembers.list_members(team)
    end

    test "drops the invite when the email now owns the team", %{team: team} do
      Repo.insert!(%TeamInvite{team_id: team.id, email: "a@example.com"})
      Repo.update!(Ecto.Changeset.change(team.user, email: "a@example.com"))

      assert [] = TeamMembers.claim_invites(auth_params("a@example.com", true))
      assert Repo.aggregate(TeamInvite, :count) == 0
      assert Repo.aggregate(TeamUser, :count) == 0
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
