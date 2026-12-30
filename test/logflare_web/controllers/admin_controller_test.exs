defmodule LogflareWeb.AdminControllerTest do
  @moduledoc false
  use LogflareWeb.ConnCase

  import ExUnit.CaptureLog

  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Google.BigQuery
  alias Logflare.Repo
  alias Logflare.Test.LogEventCapture

  setup do
    prior = Application.get_env(:logflare, :node_shutdown_code)
    Application.delete_env(:logflare, :node_shutdown_code)
    on_exit(fn -> Application.put_env(:logflare, :node_shutdown_code, prior) end)
    :ok
  end

  describe "shutdown_node/2" do
    setup do
      insert(:plan)
      stub(Logflare.Admin, :shutdown, fn -> :ok end)
      :ok
    end

    test "returns 401 when shutdown code is not configured", %{conn: conn} do
      conn =
        conn
        |> put_req_header("lf-shutdown-code", "anything")
        |> put(~p"/admin/shutdown")

      assert json_response(conn, 401)
    end

    test "returns 401 when shutdown code env is empty string", %{conn: conn} do
      Application.put_env(:logflare, :node_shutdown_code, "")

      conn =
        conn
        |> put_req_header("lf-shutdown-code", "")
        |> put(~p"/admin/shutdown")

      assert json_response(conn, 401)
    end

    test "returns 401 when header is absent", %{conn: conn} do
      Application.put_env(:logflare, :node_shutdown_code, "secret")

      conn = put(conn, ~p"/admin/shutdown")

      assert json_response(conn, 401)
    end

    test "returns 401 when provided code does not match", %{conn: conn} do
      Application.put_env(:logflare, :node_shutdown_code, "correct-secret")

      conn =
        conn
        |> put_req_header("lf-shutdown-code", "wrong-secret")
        |> put(~p"/admin/shutdown")

      assert json_response(conn, 401)
    end

    test "returns 401 when env is unset and no header sent", %{conn: conn} do
      conn = put(conn, ~p"/admin/shutdown")

      assert json_response(conn, 401)
    end

    test "shuts down node when secret matches header", %{conn: conn} do
      Application.put_env(:logflare, :node_shutdown_code, "correct-secret")

      log =
        capture_log(fn ->
          conn =
            conn
            |> put_req_header("lf-shutdown-code", "correct-secret")
            |> put(~p"/admin/shutdown")

          assert json_response(conn, 200)
        end)

      assert log =~ "Node shutdown initialized"
    end
  end

  describe "Admin controller" do
    setup do
      insert(:plan)
      {:ok, admin: insert(:user, admin: true), user: insert(:user)}
    end

    test "halts and returns 401 for non-admin user", %{conn: conn, user: user} do
      conn =
        conn
        |> login_user(user)
        |> get("/admin/dashboard")

      assert conn.halted == true
      assert conn.status == 403
    end

    test "renders dashboard for admin", %{
      conn: conn,
      admin: admin
    } do
      conn =
        conn
        |> login_user(admin)
        |> get("/admin/dashboard")

      assert conn.halted == false
      assert html_response(conn, 200) =~ "~/admin"
    end

    test "lists accounts for admin", %{conn: conn, admin: admin, user: user} do
      conn =
        conn
        |> login_user(admin)
        |> get(~p"/admin/accounts")

      assert html = html_response(conn, 200)
      assert html =~ admin.email
      assert html =~ user.email
    end

    test "accounts page hides revoke for the session admin under another team context", %{
      conn: conn,
      admin: admin
    } do
      other_admin = insert(:user, admin: true)
      team = insert(:team, user: insert(:user, admin: false))
      insert(:team_user, email: admin.email, team: team, valid_google_account: true)

      html =
        conn
        |> login_user(admin)
        |> Plug.Test.init_test_session(%{last_switched_team_id: team.id})
        |> get(~p"/admin/accounts")
        |> html_response(200)

      assert html =~ ~p"/admin/accounts/#{other_admin.id}/revoke_admin"
      refute html =~ ~p"/admin/accounts/#{admin.id}/revoke_admin"
    end

    test "lists accounts matching an email search for admin", %{
      conn: conn,
      admin: admin,
      user: user
    } do
      conn =
        conn
        |> login_user(admin)
        |> get(~p"/admin/accounts", %{"email" => user.email})

      assert html = html_response(conn, 200)
      assert html =~ user.email
      refute html =~ admin.email
    end

    test "live dashboard connected mount rechecks admin after revocation", %{
      conn: conn,
      admin: admin
    } do
      conn = conn |> login_user(admin) |> get(~p"/admin/livedashboard/home")
      assert html_response(conn, 200)

      Repo.update!(Ecto.Changeset.change(admin, admin: false))

      assert {:error, {:redirect, %{to: "/dashboard"}}} = live(conn)
    end

    test "become_account audit log uses session admin identity, not SetTeamContext user", %{
      conn: conn,
      admin: admin
    } do
      non_admin_owner = insert(:user, admin: false)
      team = insert(:team, user: non_admin_owner)
      insert(:team_user, email: admin.email, team: team, valid_google_account: true)

      stub(BigQueryAdaptor, :update_iam_policy, fn _user -> :ok end)
      target = insert(:user, provider_uid: "google-audit-test")

      LogEventCapture.attach()

      conn
      |> login_user(admin)
      |> Plug.Test.init_test_session(%{last_switched_team_id: team.id})
      |> post(~p"/admin/accounts/#{target.id}/become")

      target_id = target.id
      assert_receive {:log_event, %{meta: %{audit: %{target_user_id: ^target_id} = audit}}}
      assert audit.admin_user_id == admin.id
      assert audit.admin_email == admin.email
    end

    test "become functionality lets an admin turn into a google user", %{conn: conn, admin: admin} do
      # Avoid real Google IAM updates during impersonation.
      stub(BigQueryAdaptor, :update_iam_policy, fn _user -> :ok end)

      user = insert(:user, provider_uid: "google", team: insert(:team))

      conn =
        conn
        |> login_user(admin)
        |> post(~p"/admin/accounts/#{user.id}/become")
        |> follow_redirect()

      assert redir_path = redirected_to(conn)
      assert ~p"/dashboard?t=#{user.team.id}" == redir_path
      conn = get(recycle(conn), redir_path)
      assert html = html_response(conn, 200)
      assert html =~ user.email
      assert html =~ user.name
    end

    test "bug: become account when cookies are set due to being team_user of a team", %{
      conn: conn,
      admin: admin
    } do
      # Avoid real Google IAM updates during impersonation.
      stub(BigQueryAdaptor, :update_iam_policy, fn _user -> :ok end)

      user = insert(:user, provider_uid: "google-123")
      user_team = insert(:team, user: user)

      # admin has home team and is  team user
      admin_team = insert(:team, user: admin)

      attrs =
        Map.take(admin, [
          :email,
          :email_preferred,
          :name,
          :phone,
          :image,
          :provider,
          :provider_uid,
          :token
        ])
        |> Map.to_list()

      insert(:team_user, attrs ++ [team: admin_team, valid_google_account: true])

      conn =
        conn
        |> login_user(admin)
        |> put_resp_cookie("_logflare_user_id", inspect(admin.id), max_age: 2_592_000)
        |> put_resp_cookie("_logflare_team_user_id", inspect(user_team.id), max_age: 2_592_000)
        |> post(~p"/admin/accounts/#{user.id}/become")
        |> follow_redirect()

      assert redir_path = redirected_to(conn)
      assert ~p"/dashboard?t=#{user_team.id}" == redir_path
      conn = get(recycle(conn), redir_path)
      assert html = html_response(conn, 200)
      assert html =~ user.email
      assert html =~ user.name
      assert html =~ user_team.name
      refute html =~ admin.name
      refute html =~ admin_team.name
    end

    test "grant_admin identifies granter by session email, not team context user", %{
      conn: conn,
      admin: admin
    } do
      non_admin_owner = insert(:user, admin: false)
      team = insert(:team, user: non_admin_owner)
      insert(:team_user, email: admin.email, team: team, valid_google_account: true)

      target = insert(:user, admin: false)

      conn =
        conn
        |> login_user(admin)
        |> Plug.Test.init_test_session(%{last_switched_team_id: team.id})
        |> post(~p"/admin/accounts/#{target.id}/grant_admin")

      assert redirected_to(conn) == ~p"/admin/accounts"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Admin access granted!"
      assert Logflare.Users.get(target.id).admin == true
    end

    test "revoke_admin identifies granter by session email, not team context user", %{
      conn: conn,
      admin: admin
    } do
      non_admin_owner = insert(:user, admin: false)
      team = insert(:team, user: non_admin_owner)
      insert(:team_user, email: admin.email, team: team, valid_google_account: true)

      target = insert(:user, admin: true)

      conn =
        conn
        |> login_user(admin)
        |> Plug.Test.init_test_session(%{last_switched_team_id: team.id})
        |> post(~p"/admin/accounts/#{target.id}/revoke_admin")

      assert redirected_to(conn) == ~p"/admin/accounts"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Admin access revoked."
      refute Logflare.Users.get(target.id).admin
    end

    test "become_account redirects with error flash for a non-existent user ID", %{
      conn: conn,
      admin: admin
    } do
      conn =
        conn
        |> login_user(admin)
        |> post(~p"/admin/accounts/0/become")

      assert redirected_to(conn) == ~p"/admin/accounts"
      assert Phoenix.Flash.get(conn.assigns.flash, :error) == "Account not found."
    end

    test "admin cannot revoke their own admin access", %{conn: conn, admin: admin} do
      conn =
        conn
        |> login_user(admin)
        |> post(~p"/admin/accounts/#{admin.id}/revoke_admin")

      assert redirected_to(conn) == ~p"/admin/accounts"

      assert Phoenix.Flash.get(conn.assigns.flash, :error) ==
               "Cannot revoke your own admin access."

      assert Logflare.Users.get(admin.id).admin
    end

    for action <- ~w(grant_admin revoke_admin) do
      test "#{action} redirects with error flash for a non-existent target user ID", %{
        conn: conn,
        admin: admin
      } do
        conn = conn |> login_user(admin) |> post("/admin/accounts/0/#{unquote(action)}")

        assert redirected_to(conn) == ~p"/admin/accounts"
        assert Phoenix.Flash.get(conn.assigns.flash, :error) == "Account not found."
      end

      test "non-admin cannot #{action} (403)", %{conn: conn, user: user} do
        target = insert(:user, admin: true)
        conn = conn |> login_user(user) |> post("/admin/accounts/#{target.id}/#{unquote(action)}")

        assert conn.status == 403
        assert Logflare.Users.get(target.id).admin
      end
    end

    test "admin can delete an account", %{conn: conn, admin: admin} do
      # Avoid real Google dataset and IAM cleanup during account deletion.
      stub(BigQuery, :delete_dataset, fn _user -> {:ok, nil} end)
      stub(BigQueryAdaptor, :update_iam_policy, fn -> :ok end)

      target = insert(:user)

      conn =
        conn
        |> login_user(admin)
        |> delete(~p"/admin/accounts/#{target.id}")

      assert redirected_to(conn) == ~p"/admin/accounts"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Account deleted!"
      refute Logflare.Users.get(target.id)
    end

    test "non-admin user cannot delete an account (403)", %{conn: conn, user: user} do
      target = insert(:user)

      conn =
        conn
        |> login_user(user)
        |> delete(~p"/admin/accounts/#{target.id}")

      assert conn.halted == true
      assert conn.status == 403
      assert Logflare.Users.get(target.id)
    end

    test "bug: become account clears last_switched_team_id from session", %{
      conn: conn,
      admin: admin
    } do
      # Avoid real Google IAM updates during impersonation.
      stub(BigQueryAdaptor, :update_iam_policy, fn _user -> :ok end)

      user = insert(:user, provider_uid: "google-456")
      user_team = insert(:team, user: user)

      # admin has their own team
      admin_team = insert(:team, user: admin)

      conn =
        conn
        |> login_user(admin)
        |> Plug.Test.init_test_session(%{last_switched_team_id: admin_team.id})
        |> post(~p"/admin/accounts/#{user.id}/become")

      assert redir_path = redirected_to(conn)
      assert ~p"/dashboard" == redir_path
      refute get_session(conn, :last_switched_team_id)

      conn =
        conn
        |> recycle()
        |> get(redir_path)
        |> follow_redirect()

      assert html = conn |> html_response(200)
      assert html =~ user.email
      assert html =~ user.name
      assert html =~ user_team.name
      refute html =~ admin_team.name
    end
  end

  defp follow_redirect(conn) do
    conn
    |> recycle()
    |> get(redirected_to(conn))
  end
end
