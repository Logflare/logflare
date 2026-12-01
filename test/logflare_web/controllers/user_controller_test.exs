defmodule LogflareWeb.UserControllerTest do
  use LogflareWeb.ConnCase

  import ExUnit.CaptureLog

  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Google.BigQuery
  alias Logflare.Google.BigQuery.AccessCheck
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

    test "of allowed fields succeeds", %{
      conn: conn,
      users: [u1 | _]
    } do
      new_email = TestUtils.gen_email()

      new = %{
        email: new_email,
        provider: TestUtils.random_string(),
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

      comparable_keys = Map.keys(new) -- [:email, :email_preferred]

      s1_new = Users.get_by(id: u1.id)

      refute conn.assigns[:changeset]
      assert s1_new.email == String.downcase(new.email)
      assert s1_new.email_preferred == String.downcase(new.email_preferred)

      assert s1_new |> Map.from_struct() |> Map.take(comparable_keys) ==
               Map.take(new, comparable_keys)

      assert html_response(conn, 302) =~ ~p"/account/edit"

      conn =
        conn
        |> recycle()
        |> Plug.Test.init_test_session(%{current_email: String.downcase(new_email)})
        |> get(~p"/account/edit")

      assert conn.assigns.user.email == String.downcase(new_email)

      assert conn.assigns.user.system_monitoring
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
                                                           project_id,
                                                           _opts ->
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
                                                           _project_id,
                                                           _opts ->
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

  describe "BYOB access opt-out" do
    setup do
      original_pool_size =
        Application.get_env(:logflare, :bigquery_backend_adaptor)[
          :managed_service_account_pool_size
        ]

      Application.put_env(:logflare, :bigquery_backend_adaptor,
        managed_service_account_pool_size: 2
      )

      on_exit(fn ->
        Application.put_env(:logflare, :bigquery_backend_adaptor,
          managed_service_account_pool_size: original_pool_size
        )
      end)

      insert(:plan, name: "Lifetime")

      user =
        insert(:user,
          bigquery_project_id: "customer-project",
          bigquery_dataset_id: "customer_dataset"
        )

      insert(:billing_account, user: user, lifetime_plan: true)
      team = insert(:team, user: user)

      {:ok, user: %{user | team: team}, team: team}
    end

    test "edit shows the opt-out checkbox for a BYOB account", %{conn: conn, user: user} do
      html =
        conn
        |> login_user(user)
        |> get(~p"/account/edit")
        |> html_response(200)

      assert html =~ "Do not let Logflare change access in my Google Cloud project"
      assert html =~ "data-manage-access-toggle"

      assert html =~
               ~s(id="managed-service-accounts-enable" data-manage-access-show="managed" class="")

      assert html =~
               ~s(id="managed-service-account-selection" data-manage-access-show="opted-out" class="d-none")
    end

    test "edit shows the opt-out checkbox in the setup form before a project is connected", %{
      conn: conn
    } do
      user = insert(:user)
      insert(:team, user: user)

      html =
        conn
        |> login_user(user)
        |> get(~p"/account/edit")
        |> html_response(200)

      assert html =~ "Do not let Logflare change access in my Google Cloud project"
      assert html =~ "Enable managed service accounts"
      refute html =~ "Reset BigQuery settings"
    end

    test "edit keeps the opt-out ticked after an auto-disconnect", %{conn: conn} do
      user = insert(:user, bigquery_manage_access: false)
      insert(:team, user: user)

      html =
        conn
        |> login_user(user)
        |> get(~p"/account/edit")
        |> html_response(200)

      assert html =~ ~r/<input[^>]*checked[^>]*id="user_bigquery_manage_access"/

      assert html =~
               ~s(id="managed-service-accounts-enable" data-manage-access-show="managed" class="d-none")
    end

    test "edit lists each pool account and its role for an opted-out account", %{
      conn: conn,
      user: user
    } do
      [email_0, email_1] = BigQueryAdaptor.managed_service_account_emails()

      {:ok, user} =
        user
        |> Ecto.Changeset.change(
          bigquery_manage_access: false,
          bigquery_managed_service_accounts: [email_1]
        )
        |> Logflare.Repo.update()

      html =
        conn
        |> login_user(user)
        |> get(~p"/account/edit")
        |> html_response(200)

      assert html =~
               ~s(id="managed-service-account-selection" data-manage-access-show="opted-out" class="")

      assert html =~
               ~s(id="managed-service-accounts-enable" data-manage-access-show="managed" class="d-none")

      assert html =~ email_0
      assert html =~ email_1
      assert html =~ "roles/bigquery.admin"
      assert html =~ ~s(value="#{email_1}" checked)
      refute html =~ ~s(value="#{email_0}" checked)
    end

    test "the owner opts out after the access check passes", %{conn: conn, user: user} do
      [_email_0, email_1] = BigQueryAdaptor.managed_service_account_emails()
      expect(AccessCheck, :check, fn _user -> :ok end)
      expect(BigQueryAdaptor, :update_iam_policy, fn %{bigquery_manage_access: false} -> :ok end)

      log =
        capture_log([level: :info], fn ->
          conn =
            conn
            |> login_user(user)
            |> put(~p"/account/edit", %{
              "user" => %{
                "bigquery_manage_access" => "false",
                "bigquery_managed_service_accounts" => ["", email_1]
              }
            })

          assert redirected_to(conn, 302) =~ ~p"/account/edit"
        end)

      assert log =~ "user audit: BigQuery backend settings changed"

      updated = Users.get(user.id)
      assert updated.bigquery_manage_access == false
      assert updated.bigquery_managed_service_accounts == [email_1]
    end

    test "a failed access check refuses the save and names the account", %{
      conn: conn,
      user: user
    } do
      reject(BigQueryAdaptor, :update_iam_policy, 1)

      expect(AccessCheck, :check, fn _user ->
        {:error, [{"logflare-managed-1@example.com", "cannot read the dataset (Denied)"}]}
      end)

      conn =
        conn
        |> login_user(user)
        |> put(~p"/account/edit", %{"user" => %{"bigquery_manage_access" => "false"}})

      html = html_response(conn, 406)

      assert html =~ ~s(<div id="access-check-error" class="text-danger small">)
      assert html =~ "Logflare cannot use your dataset with these service accounts."

      assert html =~
               "<li><code>logflare-managed-1@example.com</code>: cannot read the dataset (Denied)</li>"

      refute html =~ ~s(<span class="help-block">Logflare cannot use your dataset)

      [_before, after_help] =
        String.split(html, "Existing datasets keep their current access.", parts: 2)

      assert after_help =~ "access-check-error"

      assert Users.get(user.id).bigquery_manage_access == true
    end

    test "a missing dataset refuses the save with a clear message", %{conn: conn, user: user} do
      expect(AccessCheck, :check, fn _user ->
        {:error, {:dataset_not_found, "customer_dataset"}}
      end)

      conn =
        conn
        |> login_user(user)
        |> put(~p"/account/edit", %{"user" => %{"bigquery_manage_access" => "false"}})

      assert html_response(conn, 406) =~
               "The dataset customer_dataset does not exist yet. Create it in BigQuery, or keep Logflare&#39;s access management on until the dataset exists."
    end

    test "opting back in patches the dataset access at once", %{conn: conn, user: user} do
      {:ok, user} =
        user
        |> Ecto.Changeset.change(bigquery_manage_access: false)
        |> Logflare.Repo.update()

      reject(&AccessCheck.check/1)
      expect(BigQueryAdaptor, :update_iam_policy, fn %{bigquery_manage_access: true} -> :ok end)

      expect(BigQueryAdaptor, :patch_dataset_access, fn %{bigquery_manage_access: true} ->
        {:ok, :patch_attempted}
      end)

      conn =
        conn
        |> login_user(user)
        |> put(~p"/account/edit", %{"user" => %{"bigquery_manage_access" => "true"}})

      assert redirected_to(conn, 302) =~ ~p"/account/edit"
      flash = Phoenix.Flash.get(conn.assigns.flash, :info)
      assert flash =~ "Logflare manages access in your Google Cloud project again."
      assert flash =~ "Enable managed service accounts"
      assert Users.get(user.id).bigquery_manage_access == true
    end

    test "a save that keeps the opt-out does not patch the dataset access", %{
      conn: conn,
      user: user
    } do
      {:ok, user} =
        user
        |> Ecto.Changeset.change(bigquery_manage_access: false)
        |> Logflare.Repo.update()

      reject(&BigQueryAdaptor.patch_dataset_access/1)

      conn =
        conn
        |> login_user(user)
        |> put(~p"/account/edit", %{"user" => %{"bigquery_processed_bytes_limit" => "5000"}})

      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Account updated!"
    end

    test "reconnecting an opted-out account creates the dataset without access changes and rebuilds the IAM policy",
         %{
           conn: conn,
           user: user
         } do
      {:ok, user} =
        user
        |> Ecto.Changeset.change(bigquery_manage_access: false, bigquery_project_id: nil)
        |> Logflare.Repo.update()

      pid = self()

      expect(Logflare.Google.BigQuery, :create_dataset, fn _user_id,
                                                           _dataset_id,
                                                           _location,
                                                           project_id,
                                                           opts ->
        send(pid, {:create_dataset, project_id, opts})
        {:ok, []}
      end)

      expect(AccessCheck, :check, fn _user -> :ok end)
      expect(Logflare.Sources.Source.Supervisor, :reset_all_user_sources, fn _user -> :ok end)
      reject(&BigQueryAdaptor.patch_dataset_access/1)

      expect(BigQueryAdaptor, :update_iam_policy, fn %{
                                                       bigquery_manage_access: false,
                                                       bigquery_project_id: "customer-project-2"
                                                     } ->
        :ok
      end)

      conn =
        conn
        |> login_user(user)
        |> put(~p"/account/edit", %{"user" => %{"bigquery_project_id" => "customer-project-2"}})

      assert redirected_to(conn, 302) =~ ~p"/account/edit"
      assert_received {:create_dataset, "customer-project-2", [manage_access: false]}

      updated = Users.get(user.id)
      assert updated.bigquery_project_id == "customer-project-2"
      assert updated.bigquery_manage_access == false
    end

    test "a reset keeps the stored opt-out and the selection", %{conn: conn, user: user} do
      [_email_0, email_1] = BigQueryAdaptor.managed_service_account_emails()

      {:ok, user} =
        user
        |> Ecto.Changeset.change(
          bigquery_manage_access: false,
          bigquery_managed_service_accounts: [email_1]
        )
        |> Logflare.Repo.update()

      reject(&AccessCheck.check/1)
      reject(&BigQuery.create_dataset/5)
      reject(&BigQueryAdaptor.patch_dataset_access/1)
      expect(Logflare.Sources.Source.Supervisor, :reset_all_user_sources, fn _user -> :ok end)

      expect(BigQueryAdaptor, :update_iam_policy, fn %{
                                                       bigquery_manage_access: false,
                                                       bigquery_project_id: nil
                                                     } ->
        :ok
      end)

      html =
        conn
        |> login_user(user)
        |> get(~p"/account/edit")
        |> html_response(200)

      [before_reset, _after_reset] = String.split(html, "Reset BigQuery settings", parts: 2)
      reset_form = before_reset |> String.split("<form") |> List.last()
      assert reset_form =~ "user[bigquery_project_id]"
      refute reset_form =~ "bigquery_manage_access"

      conn =
        conn
        |> login_user(user)
        |> put(~p"/account/edit", %{
          "user" => %{
            "bigquery_project_id" => "",
            "bigquery_dataset_id" => "",
            "bigquery_dataset_location" => "",
            "bigquery_reservation_search" => "",
            "bigquery_reservation_alerts" => "",
            "bigquery_processed_bytes_limit" => "10000000000",
            "bigquery_enable_managed_service_accounts" => "false",
            "bigquery_additional_projects" => ""
          }
        })

      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Account updated!"

      updated = Logflare.Repo.get(Logflare.User, user.id)
      assert updated.bigquery_project_id == nil
      assert updated.bigquery_manage_access == false
      assert updated.bigquery_managed_service_accounts == [email_1]
    end

    test "opting in without a project does not patch the dataset access", %{
      conn: conn,
      user: user
    } do
      {:ok, user} =
        user
        |> Ecto.Changeset.change(bigquery_manage_access: false, bigquery_project_id: nil)
        |> Logflare.Repo.update()

      reject(&AccessCheck.check/1)
      reject(&BigQueryAdaptor.patch_dataset_access/1)
      expect(BigQueryAdaptor, :update_iam_policy, fn %{bigquery_manage_access: true} -> :ok end)

      conn =
        conn
        |> login_user(user)
        |> put(~p"/account/edit", %{"user" => %{"bigquery_manage_access" => "true"}})

      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Account updated!"
      assert Users.get(user.id).bigquery_manage_access == true
    end

    test "a team member cannot change the opt-out", %{conn: conn, user: user, team: team} do
      team_user = insert(:team_user, team: team)
      reject(&AccessCheck.check/1)

      conn =
        conn
        |> login_user(user, team_user)
        |> put(~p"/account/edit", %{"user" => %{"bigquery_manage_access" => "false"}})

      assert redirected_to(conn, 302) =~ ~p"/dashboard"
      assert Users.get(user.id).bigquery_manage_access == true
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
end
