defmodule Logflare.AdminTest do
  use Logflare.DataCase, async: true

  alias Ecto.Adapters.SQL.Sandbox
  alias Logflare.Admin
  alias Logflare.Repo
  alias Logflare.Test.LogEventCapture

  setup do
    insert(:plan)
    :ok
  end

  test "grant_admin/2 sets admin flag on a regular user and is idempotent" do
    granter = insert(:user, admin: true)
    user = insert(:user, admin: false)

    assert {:ok, updated} = Admin.grant_admin(granter, user)
    assert updated.admin == true

    already_admin = insert(:user, admin: true)
    assert {:ok, still_admin} = Admin.grant_admin(granter, already_admin)
    assert still_admin.admin == true
  end

  test "grant_admin/2 and revoke_admin/2 act on the target's current row, not a stale struct" do
    granter = insert(:user, admin: true)
    to_grant = insert(:user, admin: false)
    to_revoke = insert(:user, admin: true)

    assert {:ok, %{admin: true}} = Admin.grant_admin(granter, %{to_grant | admin: true})
    assert {:ok, %{admin: false}} = Admin.revoke_admin(granter, %{to_revoke | admin: false})
    assert Admin.admin?(to_grant.email)
    refute Admin.admin?(to_revoke.email)
  end

  test "grant_admin/2 and revoke_admin/2 audit only real changes" do
    LogEventCapture.attach()
    granter = insert(:user, admin: true)
    %{id: admin_id} = already_admin = insert(:user, admin: true)
    %{id: user_id} = not_admin = insert(:user, admin: false)

    assert {:ok, %{admin: true}} = Admin.grant_admin(granter, already_admin)
    assert {:ok, %{admin: false}} = Admin.revoke_admin(granter, not_admin)

    refute_receive {:log_event, %{meta: %{audit: %{target_user_id: ^admin_id}}}}
    refute_receive {:log_event, %{meta: %{audit: %{target_user_id: ^user_id}}}}

    assert {:ok, %{admin: true}} = Admin.grant_admin(granter, not_admin)
    assert_receive {:log_event, %{meta: %{audit: %{target_user_id: ^user_id}}}}
  end

  test "grant_admin/2 and revoke_admin/2 return not_found for a missing granter or target" do
    admin = insert(:user, admin: true)

    for fun <- [&Admin.grant_admin/2, &Admin.revoke_admin/2] do
      assert {:error, :not_found} = fun.(nil, admin)
      assert {:error, :not_found} = fun.(admin, nil)
    end
  end

  test "grant_admin/2 and revoke_admin/2 reject non-admin and stale granters" do
    stale = insert(:user, admin: true)
    Repo.update!(Ecto.Changeset.change(stale, admin: false))
    admin = insert(:user, admin: true)
    insert(:user, admin: true)
    target = insert(:user, admin: false)

    for granter <- [insert(:user, admin: false), stale] do
      assert {:error, :unauthorized} = Admin.grant_admin(granter, target)
      assert {:error, :unauthorized} = Admin.revoke_admin(granter, admin)
    end

    refute Admin.admin?(target.email)
    assert Admin.admin?(admin.email)
  end

  test "revoke_admin/2 removes admin flag from an admin user" do
    granter = insert(:user, admin: true)
    target = insert(:user, admin: true)

    assert {:ok, updated} = Admin.revoke_admin(granter, target)
    refute updated.admin
    refute Admin.admin?(target.email)
  end

  test "revoke_admin/2 prevents revoking the last admin" do
    granter = insert(:user, admin: true)
    target = insert(:user, admin: true)
    Repo.update!(Ecto.Changeset.change(granter, admin: false))

    assert {:error, :last_admin} = Admin.revoke_admin(granter, target)
    assert Admin.admin?(target.email)
  end

  test "revoke_admin/2 lets only one of two admins revoking each other succeed" do
    admin = insert(:user, admin: true)
    other_admin = insert(:user, admin: true)
    parent = self()

    results =
      [{admin, other_admin}, {other_admin, admin}]
      |> Enum.map(fn {granter, target} ->
        Task.async(fn ->
          Sandbox.allow(Repo, parent, self())
          Admin.revoke_admin(granter, target)
        end)
      end)
      |> Enum.map(&Task.await/1)

    assert Enum.count(results, &match?({:ok, _}, &1)) == 1
    assert Enum.count(results, &match?({:error, :last_admin}, &1)) == 1
  end

  test "revoke_admin/2 prevents an admin from revoking their own privileges" do
    admin = insert(:user, admin: true)
    assert {:error, :self_revocation} = Admin.revoke_admin(admin, admin)
    assert Admin.admin?(admin.email)
  end

  test "admin?/1" do
    user = insert(:user, admin: true)
    home_team = insert(:team, user: user)
    other_user = insert(:user)
    team_user = insert(:team_user, email: "some@other_email.com", team: home_team)
    other_team_user = insert(:team_user)
    admin_in_other_team = insert(:user, admin: true)
    insert(:team_user, email: admin_in_other_team.email, team: insert(:team))

    assert Admin.admin?(user.email)
    refute Admin.admin?(team_user.email)
    assert Admin.admin?(admin_in_other_team.email)

    refute Admin.admin?("invalid@email.com")
    refute Admin.admin?(other_user.email)
    refute Admin.admin?(other_team_user.email)
  end
end
