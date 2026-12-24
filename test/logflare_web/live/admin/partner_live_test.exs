defmodule LogflareWeb.Admin.PartnerLiveTest do
  use LogflareWeb.ConnCase, async: true

  setup %{conn: conn} do
    user = insert(:user, admin: true)
    insert(:plan)
    conn = login_user(conn, user)
    {:ok, conn: conn}
  end

  test "view with no partners renders", %{conn: conn} do
    {:ok, _view, html} = live(conn, "/admin/partner")

    assert html =~ "No partners created yet"
  end

  test "view with partners renders", %{conn: conn} do
    partners = insert_list(5, :partner)
    {:ok, _view, html} = live(conn, "/admin/partner")

    refute html =~ "No partners created yet"

    Enum.each(partners, fn %{name: name, token: token} ->
      assert html =~ name
      assert html =~ token
    end)
  end

  test "creates new partner on form submit", %{conn: conn} do
    {:ok, view, _html} = live(conn, "/admin/partner")

    name = TestUtils.random_string()

    html =
      view
      |> form("#create-partner", %{"partner" => %{"name" => name}})
      |> render_submit()

    assert html =~ name
  end

  test "deletes partner on delete button click", %{conn: conn} do
    [%{token: token, name: name} = partner | _others] = insert_list(5, :partner)
    user = insert(:user, partner: partner)

    {:ok, view, html} = live(conn, "/admin/partner")

    assert html =~ name

    html =
      view
      |> element("#delete-#{token}")
      |> render_click()

    refute html =~ name
    refute Logflare.Repo.get(Logflare.User, user.id)
  end

  test "creates token on create token button click", %{conn: conn} do
    %{token: token} = partner = insert(:partner)
    description = "My Token for partner #{partner.name}"

    {:ok, view, _html} = live(conn, "/admin/partner")

    _html =
      view
      |> form("#generate-#{token}", %{"description" => description})
      |> render_submit()

    [%{token: access_token}] = Logflare.Auth.list_valid_access_tokens(partner)

    assert has_element?(view, "#created_token", access_token)
    assert has_element?(view, "#description", description)

    _html =
      view
      |> element("#dismiss-created-token")
      |> render_click()

    refute has_element?(view, "#created_token", access_token)
    refute has_element?(view, "#description", description)
  end

  test "created token disappears on refresh", %{conn: conn} do
    %{token: token} = partner = insert(:partner)

    {:ok, view, _html} = live(conn, "/admin/partner")

    _html =
      view
      |> form("#generate-#{token}")
      |> render_submit()

    [%{token: access_token}] = Logflare.Auth.list_valid_access_tokens(partner)

    assert has_element?(view, "#created_token", access_token)

    {:ok, view, _html} = live(conn, "/admin/partner")

    refute has_element?(view, "#created_token", access_token)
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

      assert {:error, {:redirect, %{to: _}}} = live_redirect(view, to: ~p"/admin/partner")
    end

    test "mounting the page redirects to the dashboard", %{
      conn: conn,
      user: user
    } do
      assert {:error, {:redirect, %{to: "/dashboard"}}} =
               live_isolated(conn, LogflareWeb.Admin.PartnerLive,
                 session: %{"current_email" => user.email}
               )
    end
  end
end
