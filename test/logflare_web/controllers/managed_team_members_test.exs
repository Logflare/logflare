defmodule LogflareWeb.ManagedTeamMembersTest do
  use LogflareWeb.ConnCase
  use Mimic

  alias Logflare.Auth
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Repo
  alias Logflare.TeamMembers
  alias Logflare.TeamUsers.TeamUser
  alias Logflare.User
  alias LogflareWeb.Auth.OauthController

  @managed [managed_by: "logflare-iac", managed_by_url: "https://github.com/acme/infra"]

  setup do
    insert(:plan)
    stub(BigQueryAdaptor, :update_iam_policy, fn -> :ok end)
    stub(BigQueryAdaptor, :update_iam_policy, fn _user -> :ok end)
    stub(BigQueryAdaptor, :patch_dataset_access, fn _user -> {:ok, :patch_attempted} end)

    owner = insert(:user, @managed)
    team = insert(:team, user: owner)
    member = insert(:team_user, team: team, email: "member@example.com")

    {:ok, owner: %{owner | team: team}, team: team, member: member}
  end

  describe "GET /account/edit" do
    test "hides the invite link and the member delete buttons while managed", %{
      conn: conn,
      owner: owner,
      member: member
    } do
      html = conn |> login_user(owner) |> get(~p"/account/edit") |> html_response(200)
      doc = Floki.parse_document!(html)

      assert html =~ "Add and remove team members in code"

      assert [_] =
               Floki.find(
                 doc,
                 "#managed-team-members-notice a[href='https://github.com/acme/infra']"
               )

      assert [] = Floki.find(doc, "#copy-path")
      refute html =~ "invite_token="
      assert [] = Floki.find(doc, "#team-members a[href='/profile/#{member.id}']")
    end

    test "shows the invite link and the member delete buttons when not managed", %{
      conn: conn,
      owner: owner,
      member: member
    } do
      owner = unlock(owner)

      html = conn |> login_user(owner) |> get(~p"/account/edit") |> html_response(200)
      doc = Floki.parse_document!(html)

      assert [] = Floki.find(doc, "#managed-team-members-notice")
      assert [_] = Floki.find(doc, "#copy-path")
      assert [_] = Floki.find(doc, "#team-members a[href='/profile/#{member.id}']")
    end
  end

  describe "DELETE /profile/:id" do
    test "is refused while managed", %{conn: conn, owner: owner, member: member} do
      reject(BigQueryAdaptor, :update_iam_policy, 0)

      conn = conn |> login_user(owner) |> delete(~p"/profile/#{member.id}")

      assert redirected_to(conn, 302) == ~p"/account/edit"

      assert conn.assigns.flash
             |> Phoenix.Flash.get(:error)
             |> Phoenix.HTML.safe_to_string() =~ "Add and remove team members in code"

      assert Repo.get(TeamUser, member.id)
    end

    test "is refused from a page loaded before the lock", %{
      conn: conn,
      owner: owner,
      member: member
    } do
      unlocked = unlock(owner)

      assert conn
             |> login_user(unlocked)
             |> get(~p"/account/edit")
             |> html_response(200) =~ "/profile/#{member.id}"

      Repo.update!(Ecto.Changeset.change(unlocked, @managed))

      conn = build_conn() |> login_user(unlocked) |> delete(~p"/profile/#{member.id}")

      assert redirected_to(conn, 302) == ~p"/account/edit"
      assert Repo.get(TeamUser, member.id)
    end

    test "works when not managed", %{conn: conn, owner: owner, member: member} do
      conn = conn |> login_user(unlock(owner)) |> delete(~p"/profile/#{member.id}")

      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Member profile deleted!"
      refute Repo.get(TeamUser, member.id)
    end
  end

  describe "PUT /account/edit/owner" do
    test "is refused while managed, and the page hides the form", %{
      conn: conn,
      owner: owner,
      member: member
    } do
      html = conn |> login_user(owner) |> get(~p"/account/edit") |> html_response(200)
      doc = Floki.parse_document!(html)

      assert [_] =
               Floki.find(doc, "#managed-owner-notice a[href='https://github.com/acme/infra']")

      assert [] = Floki.find(doc, "form[action='/account/edit/owner']")
      refute html =~ "change the account owner here"

      conn =
        build_conn()
        |> login_user(owner)
        |> put(~p"/account/edit/owner", %{"user" => %{"team_user_id" => member.id}})

      assert redirected_to(conn, 302) == ~p"/account/edit"

      assert conn.assigns.flash
             |> Phoenix.Flash.get(:error)
             |> Phoenix.HTML.safe_to_string() =~ "This account is managed by logflare-iac."

      assert Repo.get(TeamUser, member.id)
      assert Repo.get!(User, owner.id).email == owner.email
    end

    test "is allowed when not managed", %{conn: conn, owner: owner, member: member} do
      owner = unlock(owner)

      html = conn |> login_user(owner) |> get(~p"/account/edit") |> html_response(200)
      doc = Floki.parse_document!(html)

      assert [] = Floki.find(doc, "#managed-owner-notice")
      assert [_] = Floki.find(doc, "form[action='/account/edit/owner']")

      conn =
        build_conn()
        |> login_user(owner)
        |> put(~p"/account/edit/owner", %{"user" => %{"team_user_id" => member.id}})

      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Owner successfully changed!"
      refute Repo.get(TeamUser, member.id)
    end
  end

  test "a member can still leave the team while managed", %{
    conn: conn,
    owner: owner,
    team: team,
    member: member
  } do
    conn = conn |> login_user(owner, member) |> delete(~p"/profile?t=#{team.id}")

    assert redirected_to(conn, 302) =~ ~p"/auth/login"
    refute Repo.get(TeamUser, member.id)
  end

  describe "invite link sign-in" do
    test "cannot add a new member while managed", %{conn: conn, team: team} do
      conn = invite_signin(conn, team, "newcomer@example.com")

      assert redirected_to(conn, 302) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :error) =~ "logflare-iac manages the members"
      refute get_session(conn, :invite_token)
      refute get_session(conn, :current_email)
      refute Repo.get_by(TeamUser, email: "newcomer@example.com")
      refute Repo.get_by(User, email: "newcomer@example.com")
    end

    test "still signs in an existing member while managed", %{conn: conn, team: team} do
      conn = invite_signin(conn, team, "member@example.com")

      assert redirected_to(conn, 302) == ~p"/dashboard"
      assert get_session(conn, :current_email) == "member@example.com"
    end

    test "still signs in the owner while managed", %{conn: conn, team: team, owner: owner} do
      conn = invite_signin(conn, team, owner.email)

      assert Phoenix.Flash.get(conn.assigns.flash, :error) =~ "already the owner"
      assert get_session(conn, :current_email) == owner.email
    end

    test "does not sign in a member by an unverified email while managed", %{team: team} do
      conn = google_invite_signin(team, "Member@example.com", false)

      assert redirected_to(conn, 302) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :error) =~ "logflare-iac manages the members"
      refute get_session(conn, :current_email)
      assert Repo.aggregate(TeamUser, :count) == 1
    end

    test "signs in a member by a verified email of another case while managed", %{team: team} do
      conn = google_invite_signin(team, "Member@example.com", true)

      assert redirected_to(conn, 302) == ~p"/dashboard"
      assert get_session(conn, :current_email) == "member@example.com"
      assert Repo.aggregate(TeamUser, :count) == 1
    end

    test "adds a new member when not managed", %{conn: conn, team: team, owner: owner} do
      unlock(owner)

      conn = invite_signin(conn, team, "newcomer@example.com")

      assert redirected_to(conn, 302) == ~p"/dashboard"
      assert Repo.get_by(TeamUser, team_id: team.id, email: "newcomer@example.com")
    end
  end

  test "a pending member added through the API joins while managed", %{conn: conn, team: team} do
    {:ok, :created, _} = TeamMembers.add_member(team, %{"email" => "pending@example.com"})

    conn = get(conn, "/auth/email/callback/#{Auth.gen_email_token("pending@example.com")}")

    assert redirected_to(conn, 302) == ~p"/dashboard"
    assert Repo.get_by(TeamUser, team_id: team.id, email: "pending@example.com")
  end

  test "the members API still works while managed", %{conn: conn, owner: owner, team: team} do
    conn = add_access_token(conn, owner, "private")

    conn
    |> post(~p"/api/teams/#{team.token}/members", %{email: "new@example.com"})
    |> json_response(201)

    assert conn
           |> delete(~p"/api/teams/#{team.token}/members/member@example.com")
           |> response(204)
  end

  defp invite_signin(conn, team, email) do
    conn
    |> init_test_session(%{invite_token: Auth.gen_email_token(team.id)})
    |> get("/auth/email/callback/#{Auth.gen_email_token(email)}")
  end

  defp google_invite_signin(team, email, email_verified) do
    auth = %Ueberauth.Auth{
      uid: "google-uid-#{System.unique_integer([:positive])}",
      provider: :google,
      info: %Ueberauth.Auth.Info{email: email, name: "Member"},
      credentials: %Ueberauth.Auth.Credentials{token: "test-token"},
      extra: %Ueberauth.Auth.Extra{raw_info: %{user: %{"email_verified" => email_verified}}}
    }

    build_conn()
    |> Map.put(:secret_key_base, LogflareWeb.Endpoint.config(:secret_key_base))
    |> init_test_session(%{invite_token: Auth.gen_email_token(team.id)})
    |> assign(:flash, %{})
    |> assign(:ueberauth_auth, auth)
    |> OauthController.callback(%{"provider" => "google"})
  end

  defp unlock(owner) do
    Repo.update!(Ecto.Changeset.change(owner, managed_by: nil, managed_by_url: nil))
  end
end
