defmodule LogflareWeb.Api.TeamMemberControllerTest do
  use LogflareWeb.ConnCase
  use Mimic

  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Repo
  alias Logflare.TeamMembers.TeamInvite
  alias Logflare.TeamUsers.TeamUser

  @member_keys ["email", "inserted_at", "name", "status", "updated_at"]

  setup do
    insert(:plan)
    stub(BigQueryAdaptor, :update_iam_policy, fn -> :ok end)
    stub(BigQueryAdaptor, :patch_dataset_access, fn _user -> {:ok, :patch_attempted} end)

    owner = insert(:user)
    team = insert(:team, user: owner)
    team_user = insert(:team_user, team: team, email: "active@example.com", name: "Active")

    {:ok, owner: owner, team: team, team_user: team_user}
  end

  describe "GET /api/teams/:token/members" do
    test "lists active and pending members without secrets", %{
      conn: conn,
      owner: owner,
      team: team
    } do
      Repo.insert!(%TeamInvite{team_id: team.id, email: "pending@example.com"})

      members =
        conn
        |> add_access_token(owner, "private")
        |> get(~p"/api/teams/#{team.token}/members")
        |> json_response(200)

      assert [
               %{"email" => "active@example.com", "name" => "Active", "status" => "active"},
               %{"email" => "pending@example.com", "name" => nil, "status" => "pending"}
             ] = members

      for member <- members do
        assert member |> Map.keys() |> Enum.sort() == @member_keys
      end
    end

    test "returns not found for another account's team", %{conn: conn, team: team} do
      assert %{"error" => "Not Found"} =
               conn
               |> add_access_token(insert(:user), "private")
               |> get(~p"/api/teams/#{team.token}/members")
               |> json_response(404)
    end

    test "returns not found for a team user token", %{
      conn: conn,
      owner: owner,
      team_user: team_user
    } do
      conn
      |> add_access_token(owner, "private")
      |> get(~p"/api/teams/#{team_user.token}/members")
      |> json_response(404)
    end

    test "requires a private scope", %{conn: conn, owner: owner, team: team} do
      conn
      |> add_access_token(owner, "public")
      |> get(~p"/api/teams/#{team.token}/members")
      |> json_response(401)
    end
  end

  describe "POST /api/teams/:token/members" do
    setup %{conn: conn, owner: owner} do
      {:ok, conn: add_access_token(conn, owner, "private")}
    end

    test "adds a pending member", %{conn: conn, team: team} do
      member =
        conn
        |> post(~p"/api/teams/#{team.token}/members", %{email: "New@Example.com"})
        |> json_response(201)

      assert %{"email" => "new@example.com", "name" => nil, "status" => "pending"} = member
      assert member |> Map.keys() |> Enum.sort() == @member_keys
      assert [%TeamInvite{email: "new@example.com"}] = Repo.all(TeamInvite)
    end

    test "returns the existing member and adds no duplicate", %{conn: conn, team: team} do
      assert %{"email" => "active@example.com", "status" => "active"} =
               conn
               |> post(~p"/api/teams/#{team.token}/members", %{email: "active@example.com"})
               |> json_response(200)

      post(conn, ~p"/api/teams/#{team.token}/members", %{email: "pending@example.com"})

      assert %{"email" => "pending@example.com", "status" => "pending"} =
               conn
               |> post(~p"/api/teams/#{team.token}/members", %{email: "pending@example.com"})
               |> json_response(200)

      assert Repo.aggregate(TeamInvite, :count) == 1
      assert Repo.aggregate(TeamUser, :count) == 1
    end

    test "lists an expired member, and a new add renews it with 201", %{
      conn: conn,
      owner: owner,
      team: team
    } do
      inserted_at =
        NaiveDateTime.utc_now() |> NaiveDateTime.add(-31, :day) |> NaiveDateTime.truncate(:second)

      Repo.insert!(%TeamInvite{
        team_id: team.id,
        email: "old@example.com",
        inserted_at: inserted_at
      })

      conn = add_access_token(conn, owner, "private")

      assert %{"status" => "expired"} =
               conn
               |> get(~p"/api/teams/#{team.token}/members")
               |> json_response(200)
               |> Enum.find(&(&1["email"] == "old@example.com"))

      assert %{"email" => "old@example.com", "status" => "pending"} =
               conn
               |> recycle()
               |> add_access_token(owner, "private")
               |> post(~p"/api/teams/#{team.token}/members", %{email: "old@example.com"})
               |> json_response(201)
    end

    test "rejects an invalid email", %{conn: conn, team: team} do
      assert %{"errors" => %{"email" => [_]}} =
               conn
               |> post(~p"/api/teams/#{team.token}/members", %{email: "not-an-email"})
               |> json_response(422)

      assert %{"errors" => %{"email" => ["can't be blank"]}} =
               conn
               |> post(~p"/api/teams/#{team.token}/members", %{})
               |> json_response(422)
    end

    test "rejects an unknown field", %{conn: conn, team: team} do
      assert %{"errors" => %{"fields" => ["unknown field: role"]}} =
               conn
               |> post(~p"/api/teams/#{team.token}/members", %{
                 email: "new@example.com",
                 role: "admin"
               })
               |> json_response(422)

      assert Repo.aggregate(TeamInvite, :count) == 0
    end

    test "rejects the owner email", %{conn: conn, team: team, owner: owner} do
      assert %{"errors" => %{"email" => ["is the account owner"]}} =
               conn
               |> post(~p"/api/teams/#{team.token}/members", %{email: owner.email})
               |> json_response(422)
    end

    test "cannot add a member to another account's team", %{conn: conn} do
      other_team = insert(:team, user: insert(:user))

      conn
      |> post(~p"/api/teams/#{other_team.token}/members", %{email: "new@example.com"})
      |> json_response(404)

      assert Repo.aggregate(TeamInvite, :count) == 0
    end
  end

  describe "DELETE /api/teams/:token/members/:email" do
    test "removes an active member, who then loses access", %{
      conn: conn,
      owner: owner,
      team: team,
      team_user: team_user
    } do
      member_conn = Plug.Test.init_test_session(build_conn(), %{current_email: team_user.email})

      assert member_conn |> get(~p"/profile/edit?t=#{team.id}") |> html_response(200)

      expect(BigQueryAdaptor, :update_iam_policy, fn -> :ok end)

      assert conn
             |> add_access_token(owner, "private")
             |> delete(~p"/api/teams/#{team.token}/members/#{team_user.email}")
             |> response(204)

      refute Repo.get(TeamUser, team_user.id)
      assert member_conn |> get(~p"/profile/edit?t=#{team.id}") |> html_response(403)
    end

    test "removes a pending member", %{conn: conn, owner: owner, team: team} do
      Repo.insert!(%TeamInvite{team_id: team.id, email: "pending@example.com"})

      assert conn
             |> add_access_token(owner, "private")
             |> delete(~p"/api/teams/#{team.token}/members/pending@example.com")
             |> response(204)

      assert Repo.aggregate(TeamInvite, :count) == 0
    end

    test "returns not found for an unknown email", %{conn: conn, owner: owner, team: team} do
      conn
      |> add_access_token(owner, "private")
      |> delete(~p"/api/teams/#{team.token}/members/nobody@example.com")
      |> json_response(404)
    end

    test "never removes the owner", %{conn: conn, owner: owner, team: team} do
      assert %{"errors" => %{"email" => ["is the account owner and cannot be removed"]}} =
               conn
               |> add_access_token(owner, "private")
               |> delete(~p"/api/teams/#{team.token}/members/#{owner.email}")
               |> json_response(422)

      assert Repo.reload(owner)
    end

    test "cannot remove a member of another account's team", %{
      conn: conn,
      team: team,
      team_user: team_user
    } do
      conn
      |> add_access_token(insert(:user), "private")
      |> delete(~p"/api/teams/#{team.token}/members/#{team_user.email}")
      |> json_response(404)

      assert Repo.get(TeamUser, team_user.id)
    end
  end
end
