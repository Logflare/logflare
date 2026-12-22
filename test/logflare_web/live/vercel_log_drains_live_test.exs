defmodule LogflareWeb.VercelLogDrainsLiveTest do
  use LogflareWeb.ConnCase

  alias Logflare.Repo
  alias Logflare.Vercel
  alias Logflare.Vercel.Auth

  setup %{conn: conn} do
    insert(:plan)
    user = insert(:user)
    second_account = insert(:user)

    first_auth =
      user
      |> create_vercel_auth("icfg_first")
      |> Ecto.Changeset.change(inserted_at: ~N[2020-01-01 00:00:00])
      |> Repo.update!()

    second_auth = create_vercel_auth(user, "icfg_second")
    second_account_auth = create_vercel_auth(second_account, "icfg_second_account")

    test_pid = self()

    stub(Vercel.Client, :new, fn %Auth{} = auth ->
      send(test_pid, {:vercel_client_for, auth.installation_id})
      Tesla.client([])
    end)

    stub(Vercel.Client, :get_user, fn _client ->
      {:ok, %Tesla.Env{status: 200, body: %{}}}
    end)

    stub(Vercel.Client, :list_log_drains, fn _client ->
      {:ok, %Tesla.Env{status: 200, body: []}}
    end)

    stub(Vercel.Client, :list_projects, fn _client ->
      {:ok, %Tesla.Env{status: 200, body: %{"projects" => []}}}
    end)

    stub(Vercel.Client, :delete_configuration, fn _client, installation_id ->
      send(test_pid, {:vercel_configuration_deleted, installation_id})
      {:ok, %Tesla.Env{status: 204}}
    end)

    {:ok,
     conn: login_user(conn, user),
     first_auth: first_auth,
     second_auth: second_auth,
     second_account_auth: second_account_auth}
  end

  describe "delete_auth" do
    test "removes the current user's integration", %{conn: conn, first_auth: first_auth} do
      {:ok, view, _html} = live(conn, ~p"/integrations/vercel/edit")

      assert render_click(view, "delete_auth", %{"id" => to_string(first_auth.id)}) =~
               "Integration deleted!"

      assert_received {:vercel_configuration_deleted, "icfg_first"}
      refute Repo.get(Auth, first_auth.id)
    end

    test "leaves integrations outside the current user's list untouched", %{
      conn: conn,
      second_account_auth: second_account_auth
    } do
      {:ok, view, _html} = live(conn, ~p"/integrations/vercel/edit")

      assert render_click(view, "delete_auth", %{"id" => to_string(second_account_auth.id)}) =~
               "Integration not found!"

      refute_received {:vercel_configuration_deleted, "icfg_second_account"}
      assert Repo.get(Auth, second_account_auth.id)
    end

    test "shows the not-found message for a malformed id", %{conn: conn} do
      {:ok, view, _html} = live(conn, ~p"/integrations/vercel/edit")

      assert render_click(view, "delete_auth", %{"id" => "not-an-id"}) =~
               "Integration not found!"
    end

    test "keeps the integration and shows the error when the Vercel request fails", %{
      conn: conn,
      first_auth: first_auth
    } do
      stub(Vercel.Client, :delete_configuration, fn _client, _installation_id ->
        {:error, :timeout}
      end)

      {:ok, view, _html} = live(conn, ~p"/integrations/vercel/edit")

      {html, log} =
        ExUnit.CaptureLog.with_log(
          [format: "$message $metadata", metadata: [:error_string]],
          fn ->
            render_click(view, "delete_auth", %{"id" => to_string(first_auth.id)})
          end
        )

      assert html =~ "Something went wrong"
      assert log =~ "Unknown Vercel API error."
      assert log =~ "error_string=:timeout"
      assert Repo.get(Auth, first_auth.id)
    end
  end

  describe "select_auth" do
    test "switches between the current user's integrations", %{
      conn: conn,
      first_auth: first_auth
    } do
      {:ok, view, _html} = live(conn, ~p"/integrations/vercel/edit")
      render(view)
      flush_vercel_clients()

      render_change(view, "select_auth", %{
        "fields" => %{"installation" => to_string(first_auth.id)}
      })

      render(view)

      assert_received {:vercel_client_for, "icfg_first"}

      assert has_element?(
               view,
               ~s(#vercel-select-auth option[selected][value="#{first_auth.id}"])
             )
    end

    test "only loads integrations from the current user's list", %{
      conn: conn,
      second_account_auth: second_account_auth
    } do
      {:ok, view, _html} = live(conn, ~p"/integrations/vercel/edit")

      render_change(view, "select_auth", %{
        "fields" => %{"installation" => to_string(second_account_auth.id)}
      })

      render(view)

      refute_received {:vercel_client_for, "icfg_second_account"}
    end
  end

  describe "configurationId param" do
    test "opens the current user's integration", %{conn: conn, first_auth: first_auth} do
      {:ok, view, _html} = live(conn, ~p"/integrations/vercel/edit?configurationId=icfg_first")

      render(view)

      assert_received {:vercel_client_for, "icfg_first"}

      assert has_element?(
               view,
               ~s(#vercel-select-auth option[selected][value="#{first_auth.id}"])
             )
    end

    test "opens the default integration for a non-string configurationId", %{
      conn: conn,
      second_auth: second_auth
    } do
      {:ok, view, _html} = live(conn, "/integrations/vercel/edit?configurationId[]=icfg_first")

      render(view)

      assert has_element?(
               view,
               ~s(#vercel-select-auth option[selected][value="#{second_auth.id}"])
             )
    end

    test "shows the not-found message for a configurationId with a NUL byte", %{conn: conn} do
      {:ok, view, _html} = live(conn, "/integrations/vercel/edit?configurationId=icfg_first%00")

      render(view)

      assert render(view) =~ "not found in your Logflare account"
    end

    test "shows the not-found message for installations outside the current user's list", %{
      conn: conn
    } do
      {:ok, view, _html} =
        live(conn, ~p"/integrations/vercel/edit?configurationId=icfg_second_account")

      render(view)

      assert render(view) =~ "not found in your Logflare account"
      refute_received {:vercel_client_for, "icfg_second_account"}
    end
  end

  defp create_vercel_auth(user, installation_id) do
    {:ok, auth} =
      Vercel.create_auth(user, %{
        access_token: "token_#{installation_id}",
        installation_id: installation_id,
        token_type: "Bearer",
        vercel_user_id: "vercel_user_#{installation_id}"
      })

    auth
  end

  defp flush_vercel_clients do
    receive do
      {:vercel_client_for, _installation_id} -> flush_vercel_clients()
    after
      0 -> :ok
    end
  end
end
