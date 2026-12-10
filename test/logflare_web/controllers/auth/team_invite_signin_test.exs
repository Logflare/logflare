defmodule LogflareWeb.Auth.TeamInviteSigninTest do
  use LogflareWeb.ConnCase
  use Mimic

  alias Logflare.Auth
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Repo
  alias Logflare.TeamMembers
  alias Logflare.TeamMembers.TeamInvite
  alias Logflare.TeamUsers.TeamUser
  alias Logflare.User
  alias LogflareWeb.Auth.OauthController

  @email "invitee@example.com"

  setup do
    insert(:plan)
    stub(BigQueryAdaptor, :update_iam_policy, fn -> :ok end)
    stub(BigQueryAdaptor, :update_iam_policy, fn _user -> :ok end)
    stub(BigQueryAdaptor, :patch_dataset_access, fn _user -> {:ok, :patch_attempted} end)

    team = insert(:team, user: insert(:user))
    {:ok, :created, _member} = TeamMembers.add_member(team, %{"email" => @email})

    {:ok, team: team}
  end

  describe "a pending member added through the API" do
    test "joins on an email link sign-in", %{conn: conn, team: team} do
      conn = get(conn, "/auth/email/callback/#{Auth.gen_email_token(@email)}")

      assert redirected_to(conn, 302) == ~p"/dashboard"
      assert get_session(conn, :current_email) == @email
      assert %TeamUser{provider: "email"} = Repo.get_by(TeamUser, team_id: team.id, email: @email)
      refute Repo.get_by(User, email: @email)
      assert Repo.aggregate(TeamInvite, :count) == 0
    end

    test "joins on a Google sign-in with a verified email", %{conn: conn, team: team} do
      conn = oauth_callback(conn, :google, @email, %{"email_verified" => true})

      assert redirected_to(conn, 302) == ~p"/dashboard"

      assert %TeamUser{provider: "google"} =
               Repo.get_by(TeamUser, team_id: team.id, email: @email)

      assert Repo.aggregate(TeamInvite, :count) == 0
    end

    test "joins on a GitHub sign-in with a verified email", %{conn: conn, team: team} do
      emails = [%{"email" => @email, "primary" => true, "verified" => true}]
      oauth_callback(conn, :github, @email, %{"emails" => emails})

      assert %TeamUser{provider: "github"} =
               Repo.get_by(TeamUser, team_id: team.id, email: @email)
    end

    test "does not join on a sign-in with an unverified email", %{conn: conn, team: team} do
      oauth_callback(conn, :google, @email, %{"email_verified" => false})

      emails = [%{"email" => @email, "primary" => true, "verified" => false}]
      oauth_callback(build_conn(), :github, @email, %{"emails" => emails})

      refute Repo.get_by(TeamUser, team_id: team.id)
      assert [%{status: :pending}] = TeamMembers.list_members(team)
    end

    test "does not join on a sign-in with a different email", %{conn: conn, team: team} do
      get(conn, "/auth/email/callback/#{Auth.gen_email_token("other@example.com")}")
      oauth_callback(build_conn(), :google, "other@example.com", %{"email_verified" => true})

      refute Repo.get_by(TeamUser, team_id: team.id)
      assert [%{email: @email, status: :pending}] = TeamMembers.list_members(team)
    end
  end

  defp oauth_callback(conn, provider, email, raw_user) do
    auth = %Ueberauth.Auth{
      uid: "#{provider}-uid-#{System.unique_integer([:positive])}",
      provider: provider,
      info: %Ueberauth.Auth.Info{email: email, name: "Invitee"},
      credentials: %Ueberauth.Auth.Credentials{token: "test-token"},
      extra: %Ueberauth.Auth.Extra{raw_info: %{user: raw_user}}
    }

    conn
    |> Map.put(:secret_key_base, LogflareWeb.Endpoint.config(:secret_key_base))
    |> Plug.Test.init_test_session(%{})
    |> assign(:flash, %{})
    |> assign(:ueberauth_auth, auth)
    |> OauthController.callback(%{"provider" => Atom.to_string(provider)})
  end
end
