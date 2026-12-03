defmodule LogflareWeb.UserControllerTest do
  use LogflareWeb.ConnCase

  import ExUnit.CaptureLog

  alias Logflare.Repo
  alias Logflare.Users

  setup do
    insert(:plan)
    :ok
  end

  describe "UserController update" do
    setup do
      u1 = insert(:user, bigquery_dataset_id: "test_dataset_id_1", billing_enabled: true)
      u2 = insert(:user, bigquery_dataset_id: "test_dataset_id_2")
      t1 = insert(:team, user: u1)
      t2 = insert(:team, user: u2)
      u1 = %{u1 | team: t1}
      u2 = %{u2 | team: t2}

      {:ok, users: [u1, u2]}
    end

    test "of restricted fields fails", %{
      conn: conn,
      users: [u1 | _]
    } do
      nope_token = TestUtils.random_string()
      nope_api_quota = 1337
      nope_user_id = 1

      reject(Users.Cache, :get_by, 1)

      conn =
        conn
        |> login_user(u1)
        |> put(
          ~p"/account/edit",
          %{
            "user" => %{
              "name" => u1.name,
              "token" => nope_token,
              "api_quota" => nope_api_quota,
              "id" => nope_user_id
            }
          }
        )

      s1_new = Users.get_by(id: u1.id)

      refute conn.assigns[:changeset]
      refute s1_new.token == nope_token
      refute s1_new.api_quota == nope_api_quota
      refute s1_new.id == nope_user_id
      assert redirected_to(conn, 302) =~ ~p"/account/edit"
    end

    test "of identity and plan fields changes nothing", %{conn: conn, users: [u1 | _]} do
      insert(:plan, name: "Enterprise")

      conn =
        conn
        |> login_user(u1)
        |> put(~p"/account/edit", %{
          "user" => %{
            "email" => TestUtils.gen_email(),
            "provider" => "github",
            "provider_uid" => "crafted-uid",
            "valid_google_account" => "false",
            "partner_upgraded" => "true",
            "name" => "Renamed"
          }
        })

      assert redirected_to(conn, 302) =~ ~p"/account/edit"

      stored = Repo.get!(Logflare.User, u1.id)
      assert stored.name == "Renamed"
      assert stored.email == u1.email
      assert stored.provider == u1.provider
      assert stored.provider_uid == u1.provider_uid
      assert stored.valid_google_account == u1.valid_google_account
      assert stored.partner_upgraded == false
      refute Logflare.Billing.get_plan_by_user(stored).name == "Enterprise"
    end

    test "of allowed fields succeeds", %{
      conn: conn,
      users: [u1 | _]
    } do
      new = %{
        email_preferred: TestUtils.gen_email(),
        name: TestUtils.random_string(),
        image: "https://#{TestUtils.random_string()}.com",
        email_me_product: true,
        phone: "(555) 12345",
        system_monitoring: true
      }

      reject(Users.Cache, :get_by, 1)

      conn =
        conn
        |> login_user(u1)
        |> put(~p"/account/edit", %{"user" => new})

      comparable_keys = Map.keys(new) -- [:email_preferred]

      s1_new = Users.get_by(id: u1.id)

      refute conn.assigns[:changeset]
      assert s1_new.email_preferred == String.downcase(new.email_preferred)

      assert s1_new |> Map.from_struct() |> Map.take(comparable_keys) ==
               Map.take(new, comparable_keys)

      assert html_response(conn, 302) =~ ~p"/account/edit"

      conn =
        conn
        |> recycle()
        |> login_user(s1_new)
        |> get(~p"/account/edit")

      assert conn.assigns.user.system_monitoring
    end

    test "of the managed service accounts flag updates the IAM policy", %{
      conn: conn,
      users: [u1 | _]
    } do
      u1_id = u1.id

      expect(Logflare.Backends.Adaptor.BigQueryAdaptor, :update_iam_policy, fn updated ->
        assert %{id: ^u1_id, bigquery_enable_managed_service_accounts: true} = updated
        :ok
      end)

      conn
      |> login_user(u1)
      |> put(~p"/account/edit", %{
        "user" => %{"bigquery_enable_managed_service_accounts" => "true"}
      })
      |> redirected_to(302)
    end

    test "of the name does not update the IAM policy", %{conn: conn, users: [u1 | _]} do
      u1 =
        Repo.update!(Ecto.Changeset.change(u1, bigquery_enable_managed_service_accounts: true))

      reject(Logflare.Backends.Adaptor.BigQueryAdaptor, :update_iam_policy, 1)

      conn
      |> login_user(u1)
      |> put(~p"/account/edit", %{"user" => %{"name" => "Renamed"}})
      |> redirected_to(302)

      assert Repo.get!(Logflare.User, u1.id).name == "Renamed"
    end

    test "of bigquery_project_id resets all user tables if premium user", %{
      conn: conn,
      users: [u1 | _]
    } do
      pid = self()
      u1_id = u1.id
      bq_project_id = "logflare-byob-for-test"
      insert(:plan, name: "Lifetime")
      insert(:billing_account, user: u1, lifetime_plan: true)

      expect(Logflare.Google.BigQuery, :create_dataset, fn user_id,
                                                           _dataset_id,
                                                           _location,
                                                           project_id ->
        send(pid, {{:user_id, :project_id}, {user_id, project_id}})
        {:ok, []}
      end)

      expect(Logflare.Sources.Source.Supervisor, :reset_all_user_sources, fn user ->
        send(pid, {:user_id, user.id})
        :ok
      end)

      conn =
        conn
        |> login_user(u1)
        |> put(
          ~p"/account/edit",
          %{
            "user" => %{
              "bigquery_project_id" => bq_project_id
            }
          }
        )

      TestUtils.retry_assert(fn ->
        assert_received {{:user_id, :project_id}, {^u1_id, ^bq_project_id}}
      end)

      TestUtils.retry_assert(fn ->
        assert_received {:user_id, ^u1_id}
      end)

      refute conn.assigns[:changeset]
      assert redirected_to(conn, 302) =~ ~p"/account/edit"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Account updated!"
    end
  end

  describe "UserController delete" do
    setup %{conn: conn} do
      user = insert(:user)
      [conn: login_user(conn, user), user: user]
    end

    test "succeeds", %{conn: conn} do
      expect(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_set_iam_policy,
        fn _, _project_number, [body: _body] ->
          {:ok, ""}
        end
      )

      conn = delete(conn, ~p"/account")
      assert redirected_to(conn, 302) =~ ~p"/auth/login?user_deleted=true"
    end
  end

  describe "UserController change_owner" do
    test "owner cannot transfer ownership to team member from another team", %{conn: conn} do
      owner_a = insert(:user)
      _team_a = insert(:team, user: owner_a)

      owner_b = insert(:user)
      team_b = insert(:team, user: owner_b)
      victim_team_user = insert(:team_user, team: team_b, email: "victim@example.com")

      conn =
        conn
        |> login_user(owner_a)
        |> put(~p"/account/edit/owner", %{"user" => %{"team_user_id" => victim_team_user.id}})

      assert redirected_to(conn, 302) =~ "/account/edit"

      assert Phoenix.Flash.get(conn.assigns.flash, :error) ==
               "Not authorized to transfer ownership to this team member"

      assert Logflare.TeamUsers.get_team_user!(victim_team_user.id)
    end

    test "owner can transfer ownership to their own team member", %{conn: conn} do
      owner = insert(:user)
      team = insert(:team, user: owner)
      team_user = insert(:team_user, team: team, email: "member@example.com")

      conn =
        conn
        |> login_user(owner)
        |> put(~p"/account/edit/owner", %{"user" => %{"team_user_id" => team_user.id}})

      assert redirected_to(conn, 302) =~ "/account/edit"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Owner successfully changed!"
      refute Logflare.TeamUsers.get_team_user(team_user.id)
    end
  end

  describe "audit logging" do
    setup do
      u1 = insert(:user, bigquery_dataset_id: "test_dataset_id_1", billing_enabled: true)
      t1 = insert(:team, user: u1)
      u1 = %{u1 | team: t1}

      {:ok, user: u1}
    end

    test "logs when user account is updated", %{conn: conn, user: user} do
      reject(Users.Cache, :get_by, 1)

      log =
        capture_log([level: :info], fn ->
          conn
          |> login_user(user)
          |> put(~p"/account/edit", %{"user" => %{"name" => "New Name"}})
        end)

      assert log =~ "user audit: user account updated"
    end

    test "logs BigQuery settings changes with before/after values", %{conn: conn, user: user} do
      insert(:plan, name: "Lifetime")
      insert(:billing_account, user: user, lifetime_plan: true)

      expect(Logflare.Google.BigQuery, :create_dataset, fn _user_id,
                                                           _dataset_id,
                                                           _location,
                                                           _project_id ->
        {:ok, []}
      end)

      expect(Logflare.Sources.Source.Supervisor, :reset_all_user_sources, fn _user ->
        :ok
      end)

      log =
        capture_log([level: :info], fn ->
          conn
          |> login_user(user)
          |> put(~p"/account/edit", %{
            "user" => %{"bigquery_project_id" => "new-bq-project"}
          })
        end)

      assert log =~ "user audit: BigQuery backend settings changed"
    end

    test "logs when BigQuery update is blocked for free plan", %{conn: conn, user: user} do
      reject(Users.Cache, :get_by, 1)

      log =
        capture_log([level: :warning], fn ->
          conn
          |> login_user(user)
          |> put(~p"/account/edit", %{
            "user" => %{"bigquery_project_id" => "blocked-project"}
          })
        end)

      assert log =~ "user audit: BigQuery backend update blocked for free plan"
    end

    test "logs when user account is deleted", %{conn: conn, user: user} do
      expect(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_set_iam_policy,
        fn _, _project_number, [body: _body] ->
          {:ok, ""}
        end
      )

      log =
        capture_log([level: :info], fn ->
          conn
          |> login_user(user)
          |> delete(~p"/account")
        end)

      assert log =~ "user audit: user account deletion requested"
      assert log =~ "user audit: user account deleted"
    end

    test "logs when API key is reset", %{conn: conn, user: user} do
      reject(Users.Cache, :get_by, 1)

      log =
        capture_log([level: :info], fn ->
          conn
          |> login_user(user)
          |> get(~p"/account/edit/api-key")
        end)

      assert log =~ "user audit: API key reset"
    end

    test "logs unauthorized ownership transfer attempt", %{conn: conn, user: user} do
      other_owner = insert(:user)
      other_team = insert(:team, user: other_owner)
      other_team_user = insert(:team_user, team: other_team, email: "other@example.com")

      log =
        capture_log([level: :warning], fn ->
          conn
          |> login_user(user)
          |> put(~p"/account/edit/owner", %{
            "user" => %{"team_user_id" => other_team_user.id}
          })
        end)

      assert log =~ "user audit: unauthorized ownership transfer attempt"
    end

    test "logs successful ownership transfer", %{conn: conn, user: user} do
      team_user = insert(:team_user, team: user.team, email: "member@example.com")

      log =
        capture_log([level: :info], fn ->
          conn
          |> login_user(user)
          |> put(~p"/account/edit/owner", %{
            "user" => %{"team_user_id" => team_user.id}
          })
        end)

      assert log =~ "user audit: account ownership transferred"
    end
  end

  describe "partner-provisioned user" do
    setup %{conn: conn} do
      user = insert(:user)
      insert(:partner, users: [user])
      [conn: login_user(conn, user)]
    end

    test "bug: should be able to delete a partner-provisioned account", %{conn: conn} do
      expect(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_set_iam_policy,
        fn _, _project_number, [body: _body] ->
          {:ok, ""}
        end
      )

      conn = delete(conn, ~p"/account")
      assert redirected_to(conn, 302) =~ ~p"/auth/login"
    end
  end

  describe "managed account" do
    setup %{conn: conn} do
      user =
        insert(:user,
          managed_by: "logflare-iac",
          managed_by_url: "https://github.com/acme/infra",
          name: "Acme",
          phone: "1"
        )

      team = insert(:team, user: user, name: "Team A")
      user = %{user | team: team}

      [conn: login_user(conn, user), user: user, team: team]
    end

    test "the account page shows the notice, Unlock and read-only settings", %{conn: conn} do
      html = conn |> get(~p"/account/edit") |> html_response(200)
      doc = Floki.parse_document!(html)

      assert html =~ "This account is managed by logflare-iac."

      assert [_] =
               Floki.find(doc, "#managed-account-notice a[href='https://github.com/acme/infra']")

      assert [_] = Floki.find(doc, "#managed-unlock")
      assert [_] = Floki.find(doc, "#user_name[disabled]")
      assert [_] = Floki.find(doc, "#user_email_preferred[disabled]")
      assert [_] = Floki.find(doc, "#user_team_name[disabled]")
      assert [_] = Floki.find(doc, "fieldset[disabled] #user_system_monitoring")
      assert [_ | _] = Floki.find(doc, "fieldset[disabled] #user_bigquery_project_id")
      assert [] = Floki.find(doc, "#user_phone[disabled]")
      assert [] = Floki.find(doc, "#user_company[disabled]")
      refute html =~ "Delete now"
      refute html =~ "Update team"
    end

    test "an unmanaged account page has no notice and no read-only settings", %{
      conn: conn,
      user: user
    } do
      Repo.update!(Ecto.Changeset.change(user, managed_by: nil, managed_by_url: nil))

      html = conn |> get(~p"/account/edit") |> html_response(200)
      doc = Floki.parse_document!(html)

      assert [] = Floki.find(doc, "#managed-account-notice")
      assert [] = Floki.find(doc, "#user_name[disabled]")
      assert html =~ "Delete now"
    end

    test "an update of an account setting is refused", %{conn: conn, user: user} do
      for params <- [
            %{"name" => "Changed", "phone" => "2"},
            %{"system_monitoring" => "true"},
            %{"bigquery_dataset_location" => "EU"}
          ] do
        conn =
          conn |> recycle() |> login_user(user) |> put(~p"/account/edit", %{"user" => params})

        assert redirected_to(conn, 302) == ~p"/account/edit"

        assert conn.assigns.flash
               |> Phoenix.Flash.get(:error)
               |> Phoenix.HTML.safe_to_string() =~ "This account is managed by logflare-iac."
      end

      for params <- [
            %{"email" => "attacker@example.com"},
            %{"provider" => "github", "provider_uid" => "999"},
            %{"partner_upgraded" => "true"}
          ] do
        conn
        |> recycle()
        |> login_user(user)
        |> put(~p"/account/edit", %{"user" => params})
        |> redirected_to(302)
      end

      assert %{name: "Acme", phone: "1", system_monitoring: false, partner_upgraded: false} =
               stored = Users.get(user.id)

      assert stored.email == user.email
      assert stored.provider_uid == user.provider_uid
    end

    test "a page loaded before the lock cannot save a setting", %{conn: conn, user: user} do
      user = Repo.update!(Ecto.Changeset.change(user, managed_by: nil))
      refute conn |> get(~p"/account/edit") |> html_response(200) =~ "managed-account-notice"

      Repo.update!(Ecto.Changeset.change(user, managed_by: "logflare-iac"))

      conn =
        conn
        |> recycle()
        |> login_user(user)
        |> put(~p"/account/edit", %{"user" => %{"name" => "Changed"}})

      assert redirected_to(conn, 302) == ~p"/account/edit"
      assert Users.get(user.id).name == "Acme"
    end

    test "personal fields stay editable", %{conn: conn, user: user} do
      conn =
        put(conn, ~p"/account/edit", %{
          "user" => %{"name" => "Acme", "phone" => "2", "company" => "Acme Inc"}
        })

      assert redirected_to(conn, 302) == ~p"/account/edit"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Account updated!"
      assert %{phone: "2", company: "Acme Inc"} = Users.get(user.id)
    end

    test "the team name edit is refused", %{conn: conn, team: team} do
      conn =
        put(conn, ~p"/account/edit", %{
          "user" => %{"team" => %{"id" => team.id, "name" => "Team B"}}
        })

      assert redirected_to(conn, 302) == ~p"/account/edit"
      assert Repo.get!(Logflare.Teams.Team, team.id).name == "Team A"
    end

    test "the account cannot be deleted", %{conn: conn, user: user} do
      conn = delete(conn, ~p"/account")

      assert redirected_to(conn, 302) == ~p"/account/edit"
      assert Users.get(user.id)
    end

    test "the owner can unlock, then create a source", %{conn: conn, user: user} do
      conn = post(conn, ~p"/account/unlock")

      assert redirected_to(conn, 302) == ~p"/account/edit"
      assert %{managed_by: nil, managed_by_url: nil} = Users.get(user.id)

      conn = conn |> recycle() |> login_user(user) |> get(~p"/sources/new")
      assert html_response(conn, 200) =~ "~/logs/new"
    end

    test "a team member cannot unlock", %{user: user, team: team} do
      team_user = insert(:team_user, team: team)

      conn =
        build_conn()
        |> login_user(user, team_user)
        |> post(~p"/account/unlock?t=#{team.id}")

      assert redirected_to(conn, 302) == ~p"/dashboard"
      assert Users.get(user.id).managed_by == "logflare-iac"
    end
  end
end
