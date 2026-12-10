defmodule LogflareWeb.Api.AccountControllerTest do
  use LogflareWeb.ConnCase

  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Google.BigQuery
  alias Logflare.Google.BigQuery.GCPConfig
  alias Logflare.Repo
  alias Logflare.Sources.Source.Supervisor
  alias Logflare.User

  @url "https://github.com/acme/logflare-infra"

  setup do
    insert(:plan, name: "Free")
    user = insert(:user)
    insert(:team, user: user)
    [user: user]
  end

  test "returns the authenticated account", %{conn: conn, user: user} do
    response =
      conn
      |> add_access_token(user, "private")
      |> get(~p"/api/account")
      |> json_response(200)

    assert response["token"] == user.token
    assert Map.has_key?(response, "managed_by")
    assert Map.has_key?(response, "managed_by_url")
  end

  describe "PUT /api/account" do
    test "sets and clears managed_by and managed_by_url", %{conn: conn, user: user} do
      response =
        conn
        |> add_access_token(user, "private")
        |> put(~p"/api/account", %{managed_by: "logflare-iac", managed_by_url: @url})
        |> json_response(200)

      assert %{"managed_by" => "logflare-iac", "managed_by_url" => @url} = response

      assert %{managed_by: "logflare-iac", managed_by_url: @url} = Repo.get!(User, user.id)

      response =
        conn
        |> recycle()
        |> add_access_token(user, "private")
        |> get(~p"/api/account")
        |> json_response(200)

      assert %{"managed_by" => "logflare-iac", "managed_by_url" => @url} = response

      conn
      |> recycle()
      |> add_access_token(user, "private")
      |> put(~p"/api/account", %{managed_by: nil, managed_by_url: nil})
      |> json_response(200)

      assert %{managed_by: nil, managed_by_url: nil} = Repo.get!(User, user.id)
    end

    test "updates the account settings while the account is managed", %{conn: conn, user: user} do
      put_paid_plan(user)
      Repo.update!(Ecto.Changeset.change(user, managed_by: "logflare-iac"))

      response =
        conn
        |> add_access_token(user, "private")
        |> put(~p"/api/account", %{
          name: "Acme",
          email_preferred: "Ops@Acme.test",
          email_me_product: true,
          bigquery_dataset_location: "EU",
          bigquery_processed_bytes_limit: 5_000_000_000
        })
        |> json_response(200)

      assert response["name"] == "Acme"
      assert response["managed_by"] == "logflare-iac"

      assert %{
               name: "Acme",
               email_preferred: "ops@acme.test",
               email_me_product: true,
               bigquery_dataset_location: "EU",
               bigquery_processed_bytes_limit: 5_000_000_000,
               managed_by: "logflare-iac"
             } = Repo.get!(User, user.id)
    end

    test "PATCH returns 204", %{conn: conn, user: user} do
      conn
      |> add_access_token(user, "private")
      |> patch(~p"/api/account", %{name: "Patched"})
      |> response(204)

      assert Repo.get!(User, user.id).name == "Patched"
    end

    test "returns 422 for an excluded or unknown field and changes nothing", %{
      conn: conn,
      user: user
    } do
      for {field, value} <- [
            {"api_key", "nope"},
            {"email", "other@example.com"},
            {"token", "nope"},
            {"phone", "123"},
            {"unknown", "x"}
          ] do
        response =
          conn
          |> recycle()
          |> add_access_token(user, "private")
          |> put(~p"/api/account", %{field => value, "name" => "Changed"})
          |> json_response(422)

        assert response["errors"] == %{field => ["is not allowed"]}
      end

      stored = Repo.get!(User, user.id)
      assert stored.name == user.name
      assert stored.api_key == user.api_key
      assert stored.email == user.email
    end

    test "returns 422 for an empty or a bad lock field", %{conn: conn, user: user} do
      for params <- [
            %{managed_by: ""},
            %{managed_by: "logflare-iac", managed_by_url: ""},
            %{managed_by: "has space"},
            %{managed_by: "logflare-iac", managed_by_url: "ftp://example.com"}
          ] do
        conn
        |> recycle()
        |> add_access_token(user, "private")
        |> put(~p"/api/account", params)
        |> json_response(422)
      end

      assert %{managed_by: nil, managed_by_url: nil} = Repo.get!(User, user.id)
    end

    test "returns 422 for managed_by_url without managed_by", %{conn: conn, user: user} do
      response =
        conn
        |> add_access_token(user, "private")
        |> put(~p"/api/account", %{managed_by_url: @url})
        |> json_response(422)

      assert %{"managed_by" => [_ | _]} = response["errors"]
      assert %{managed_by: nil, managed_by_url: nil} = Repo.get!(User, user.id)
    end

    test "accepts an http managed_by_url", %{conn: conn, user: user} do
      assert %{"managed_by_url" => "http://git.internal/infra"} =
               conn
               |> add_access_token(user, "private")
               |> put(~p"/api/account", %{
                 managed_by: "logflare-iac",
                 managed_by_url: "http://git.internal/infra"
               })
               |> json_response(200)
    end

    test "a BigQuery project change creates the dataset and resets the sources", %{
      conn: conn,
      user: user
    } do
      put_paid_plan(user)
      pid = self()
      user_id = user.id

      expect(BigQuery, :create_dataset, fn ^user_id, _dataset_id, _location, project_id ->
        send(pid, {:create_dataset, project_id})
        {:ok, []}
      end)

      expect(Supervisor, :reset_all_user_sources, fn %User{id: ^user_id} ->
        send(pid, :reset_all_user_sources)
        :ok
      end)

      conn
      |> add_access_token(user, "private")
      |> put(~p"/api/account", %{bigquery_project_id: "acme-byob"})
      |> json_response(200)

      assert_received {:create_dataset, "acme-byob"}
      assert_received :reset_all_user_sources
      assert Repo.get!(User, user.id).bigquery_project_id == "acme-byob"
    end

    test "an unrelated change does not reset the sources", %{conn: conn, user: user} do
      reject(Supervisor, :reset_all_user_sources, 1)
      reject(BigQuery, :create_dataset, 4)

      conn
      |> add_access_token(user, "private")
      |> put(~p"/api/account", %{managed_by: "logflare-iac", name: "Acme"})
      |> json_response(200)
    end

    test "a free plan cannot set a BigQuery project", %{conn: conn, user: user} do
      reject(BigQuery, :create_dataset, 4)

      response =
        conn
        |> add_access_token(user, "private")
        |> put(~p"/api/account", %{bigquery_project_id: "acme-byob"})
        |> json_response(422)

      assert response["errors"] == %{"bigquery_project_id" => ["requires a paid plan"]}
      assert Repo.get!(User, user.id).bigquery_project_id == nil
    end

    test "a free plan cannot change any BigQuery setting", %{conn: conn, user: user} do
      reject(BigQuery, :create_dataset, 4)
      reject(BigQueryAdaptor, :update_iam_policy, 1)
      stored = Repo.get!(User, user.id)

      for {field, value} <- [
            {"bigquery_project_id", "acme-byob"},
            {"bigquery_dataset_location", "EU"},
            {"bigquery_dataset_id", "acme_dataset"},
            {"bigquery_reservation_alerts", "reservation-a"},
            {"bigquery_reservation_search", "reservation-b"},
            {"bigquery_processed_bytes_limit", 5_000_000_000},
            {"bigquery_enable_managed_service_accounts", true},
            {"bigquery_additional_projects", "proj-a"}
          ] do
        response =
          conn
          |> recycle()
          |> add_access_token(user, "private")
          |> put(~p"/api/account", %{field => value, "name" => "Changed"})
          |> json_response(422)

        assert response["errors"] == %{field => ["requires a paid plan"]}
      end

      assert Repo.get!(User, user.id) == stored
    end

    test "a free plan can send its unchanged BigQuery settings", %{conn: conn, user: user} do
      conn
      |> add_access_token(user, "private")
      |> put(~p"/api/account", %{
        bigquery_project_id: nil,
        bigquery_dataset_id: nil,
        bigquery_enable_managed_service_accounts: false,
        name: "Acme"
      })
      |> json_response(200)

      assert Repo.get!(User, user.id).name == "Acme"
    end

    test "returns 422 for a null boolean and saves nothing", %{conn: conn, user: user} do
      put_paid_plan(user)

      for field <- [
            "email_me_product",
            "system_monitoring",
            "bigquery_enable_managed_service_accounts"
          ] do
        response =
          conn
          |> recycle()
          |> add_access_token(user, "private")
          |> put(~p"/api/account", %{field => nil, "name" => "Changed"})
          |> json_response(422)

        assert response["errors"] == %{field => ["can't be null"]}
      end

      assert Repo.get!(User, user.id).name == user.name
    end

    test "GET then PUT of the writable fields changes nothing and resets no source", %{
      conn: conn,
      user: user
    } do
      reject(Supervisor, :reset_all_user_sources, 1)
      reject(BigQuery, :create_dataset, 4)
      reject(BigQueryAdaptor, :update_iam_policy, 1)
      stored = Repo.get!(User, user.id)

      body =
        conn
        |> add_access_token(user, "private")
        |> get(~p"/api/account")
        |> json_response(200)

      refute body["bigquery_project_id"] == GCPConfig.default_project_id()
      assert body["bigquery_project_id"] == nil
      assert body["bigquery_dataset_id"] == nil

      settings = Map.take(body, Enum.map(User.account_settings_fields(), &Atom.to_string/1))

      response =
        conn
        |> recycle()
        |> add_access_token(user, "private")
        |> put(~p"/api/account", settings)
        |> json_response(200)

      assert response["bigquery_project_id"] == nil
      assert Repo.get!(User, user.id) == stored
    end

    test "PUT of the full GET body returns 422 for the read-only fields", %{
      conn: conn,
      user: user
    } do
      stored = Repo.get!(User, user.id)

      body =
        conn
        |> add_access_token(user, "private")
        |> get(~p"/api/account")
        |> json_response(200)

      errors =
        conn
        |> recycle()
        |> add_access_token(user, "private")
        |> put(~p"/api/account", body)
        |> json_response(422)
        |> Map.fetch!("errors")

      assert errors["token"] == ["is not allowed"]
      refute Map.has_key?(errors, "name")
      assert Repo.get!(User, user.id) == stored
    end

    test "null for bigquery_processed_bytes_limit resets it to the default", %{
      conn: conn,
      user: user
    } do
      put_paid_plan(user)

      Repo.update!(
        Ecto.Changeset.change(user,
          bigquery_project_id: "acme-byob",
          bigquery_processed_bytes_limit: 5
        )
      )

      response =
        conn
        |> add_access_token(user, "private")
        |> put(~p"/api/account", %{bigquery_processed_bytes_limit: nil})
        |> json_response(200)

      assert response["bigquery_processed_bytes_limit"] == 10_000_000_000
      assert Repo.get!(User, user.id).bigquery_processed_bytes_limit == 10_000_000_000
    end

    test "a PUT of the internal default project and dataset is no change", %{
      conn: conn,
      user: user
    } do
      reject(Supervisor, :reset_all_user_sources, 1)
      reject(BigQuery, :create_dataset, 4)
      stored = Repo.get!(User, user.id)

      conn
      |> add_access_token(user, "private")
      |> put(~p"/api/account", %{
        bigquery_project_id: GCPConfig.default_project_id(),
        bigquery_dataset_id: User.generate_bq_dataset_id(user)
      })
      |> json_response(200)

      assert Repo.get!(User, user.id) == stored
    end

    test "a change of name or managed_by does not update the IAM policy", %{
      conn: conn,
      user: user
    } do
      put_paid_plan(user)

      Repo.update!(
        Ecto.Changeset.change(user,
          bigquery_project_id: "acme-byob",
          bigquery_enable_managed_service_accounts: true
        )
      )

      reject(BigQueryAdaptor, :update_iam_policy, 1)

      conn
      |> add_access_token(user, "private")
      |> patch(~p"/api/account", %{name: "Acme", managed_by: "logflare-iac"})
      |> response(204)

      assert %{name: "Acme", managed_by: "logflare-iac"} = Repo.get!(User, user.id)
    end

    test "a change of the additional projects updates the IAM policy", %{
      conn: conn,
      user: user
    } do
      put_paid_plan(user)
      user_id = user.id

      expect(BigQueryAdaptor, :update_iam_policy, fn %User{id: ^user_id} = updated ->
        assert updated.bigquery_additional_projects == "proj-a"
        :ok
      end)

      conn
      |> add_access_token(user, "private")
      |> patch(~p"/api/account", %{bigquery_additional_projects: "proj-a"})
      |> response(204)
    end

    test "sets the team name", %{conn: conn, user: user} do
      conn
      |> add_access_token(user, "private")
      |> put(~p"/api/account", %{team: %{name: "Platform"}})
      |> json_response(200)

      assert Repo.get_by!(Logflare.Teams.Team, user_id: user.id).name == "Platform"
    end

    test "returns 422 for an unknown team field, an empty team name or a non-object team", %{
      conn: conn,
      user: user
    } do
      team = Repo.get_by!(Logflare.Teams.Team, user_id: user.id)

      response =
        conn
        |> add_access_token(user, "private")
        |> put(~p"/api/account", %{team: %{name: "Platform", token: "nope"}})
        |> json_response(422)

      assert response["errors"] == %{"team" => %{"token" => ["is not allowed"]}}

      response =
        conn
        |> recycle()
        |> add_access_token(user, "private")
        |> put(~p"/api/account", %{team: %{name: ""}})
        |> json_response(422)

      assert %{"team" => %{"name" => [_ | _]}} = response["errors"]

      for value <- [nil, "Platform"] do
        response =
          conn
          |> recycle()
          |> add_access_token(user, "private")
          |> put(~p"/api/account", %{team: value})
          |> json_response(422)

        assert response["errors"] == %{"team" => ["must be an object"]}
      end

      assert Repo.reload!(team) == team
    end

    test "requires a private access token", %{conn: conn, user: user} do
      conn
      |> add_access_token(user, "ingest")
      |> put(~p"/api/account", %{managed_by: "logflare-iac"})
      |> json_response(401)

      assert Repo.get!(User, user.id).managed_by == nil
    end
  end

  defp put_paid_plan(user) do
    insert(:plan, name: "Lifetime")
    insert(:billing_account, user: user, lifetime_plan: true)
  end
end
