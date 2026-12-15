defmodule LogflareWeb.AdminControllerTest do
  @moduledoc false
  use LogflareWeb.ConnCase

  import ExUnit.CaptureLog

  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Google.BigQuery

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

    test "become functionality lets an admin turn into a google user", %{conn: conn, admin: admin} do
      # Avoid real Google IAM updates during impersonation.
      stub(BigQueryAdaptor, :update_iam_policy, fn _user -> :ok end)

      user = insert(:user, provider_uid: "google", team: insert(:team))

      conn =
        conn
        |> login_user(admin)
        |> get(~p"/admin/accounts/#{user.id}/become")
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
        |> get(~p"/admin/accounts/#{user.id}/become")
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
        |> get(~p"/admin/accounts/#{user.id}/become")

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

    test "accounts page flags admins and offers the matching action", %{
      conn: conn,
      admin: admin,
      user: user
    } do
      html =
        conn
        |> login_user(admin)
        |> get(~p"/admin/accounts")
        |> html_response(200)

      assert html =~ "make admin"
      assert html =~ "revoke admin"
      assert html =~ ~s(badge-warning)
      assert html =~ ~p"/admin/accounts/#{user.id}/admin?admin=true"
    end

    test "set_admin promotes and demotes another account", %{
      conn: conn,
      admin: admin,
      user: user
    } do
      conn = login_user(conn, admin)

      conn = put(conn, ~p"/admin/accounts/#{user.id}/admin", %{"admin" => "true"})
      assert redirected_to(conn) == ~p"/admin/accounts"
      assert Logflare.Users.get(user.id).admin

      conn = put(recycle(conn), ~p"/admin/accounts/#{user.id}/admin", %{"admin" => "false"})
      assert redirected_to(conn) == ~p"/admin/accounts"
      refute Logflare.Users.get(user.id).admin
    end

    test "set_admin refuses to change the current admin's own status", %{
      conn: conn,
      admin: admin
    } do
      conn =
        conn
        |> login_user(admin)
        |> put(~p"/admin/accounts/#{admin.id}/admin", %{"admin" => "false"})

      assert redirected_to(conn) == ~p"/admin/accounts"
      assert Logflare.Users.get(admin.id).admin
    end

    test "set_admin is rejected for non-admins", %{conn: conn, user: user} do
      other = insert(:user)

      conn =
        conn
        |> login_user(user)
        |> put(~p"/admin/accounts/#{other.id}/admin", %{"admin" => "true"})

      assert conn.status == 403
      refute Logflare.Users.get(other.id).admin
    end
  end

  defp follow_redirect(conn) do
    conn
    |> recycle()
    |> get(redirected_to(conn))
  end
end
