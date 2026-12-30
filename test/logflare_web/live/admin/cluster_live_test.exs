defmodule LogflareWeb.Admin.ClusterLiveTest do
  use LogflareWeb.ConnCase

  setup do
    insert(:plan)

    :ok
  end

  describe "when logged in as admin" do
    setup %{conn: conn} do
      admin = insert(:user, admin: true)
      {:ok, conn: login_user(conn, admin), user: admin}
    end

    test "successfully renders the current node", %{conn: conn} do
      assert {:ok, _view, html} =
               conn
               |> live(~p"/admin/cluster")

      assert html =~ "Updates every 2 seconds."
      assert html =~ "#{Node.self()}"
    end

    test "can shutdown current node", %{conn: conn} do
      expect(Logflare.Admin, :shutdown, fn node ->
        assert node == Node.self()
        {:ok, nil}
      end)

      assert {:ok, view, html} =
               conn
               |> live(~p"/admin/cluster")

      assert html =~ "Updates every 2 seconds."
      assert html =~ "#{Node.self()}"

      view
      |> element("#shutdown-self")
      |> render_click()
    end

    test "a revoked admin's open view cannot shut down a node", %{conn: conn, user: admin} do
      reject(Logflare.Admin, :shutdown, 1)

      assert {:ok, view, _html} = live(conn, ~p"/admin/cluster")

      Logflare.Repo.update!(Ecto.Changeset.change(admin, admin: false))

      assert {:error, {:redirect, %{to: "/dashboard"}}} =
               render_click(view, "shutdown", %{"node" => to_string(Node.self())})
    end

    test "shutdown task messages are correctly handled", %{conn: conn} do
      node_name = :node@example

      expect(Logflare.Admin, :shutdown, fn node ->
        assert node == node_name

        Task.async(fn ->
          Process.sleep(100)
        end)

        {:ok, nil}
      end)

      assert {:ok, view, _html} =
               conn
               |> live(~p"/admin/cluster")

      assert render_click(view, "shutdown", %{"node" => to_string(node_name)}) =~
               "Node shutdown initiated for #{node_name}"

      Process.sleep(200)

      assert render(view) =~ "Node shutdown initiated for #{node_name}"
    end
  end

  test "returns 403 when user is not admin", %{conn: conn} do
    assert conn
           |> login_user(insert(:user, admin: false))
           |> get(~p"/admin/cluster")
           |> html_response(403) =~ "Forbidden"
  end

  test "redirects to login when not logged in", %{conn: conn} do
    assert conn
           |> get(~p"/admin/cluster")
           |> redirected_to() == ~p"/auth/login"
  end

  describe "as a non-admin" do
    setup do
      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([])}
      end)

      user = insert(:user, admin: false)
      %{user: user, source: insert(:source, user: user), conn: login_user(build_conn(), user)}
    end

    test "live navigation redirects", %{
      conn: conn,
      source: source
    } do
      {:ok, view, _html} =
        live(conn, ~p"/sources/#{source.id}/event?#{%{uuid: Ecto.UUID.generate()}}")

      assert {:error, {:redirect, %{to: _}}} = live_redirect(view, to: ~p"/admin/cluster")
    end

    test "mounting the page redirects to the dashboard", %{
      conn: conn,
      user: user
    } do
      assert {:error, {:redirect, %{to: "/dashboard"}}} =
               live_isolated(conn, LogflareWeb.Admin.ClusterLive,
                 session: %{"current_email" => user.email}
               )
    end
  end
end
