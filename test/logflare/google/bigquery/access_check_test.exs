defmodule Logflare.Google.BigQuery.AccessCheckTest do
  use Logflare.DataCase

  alias GoogleApi.BigQuery.V2.Api.Datasets
  alias GoogleApi.BigQuery.V2.Api.Tables
  alias GoogleApi.BigQuery.V2.Model.Dataset
  alias GoogleApi.BigQuery.V2.Model.DatasetAccess
  alias GoogleApi.BigQuery.V2.Model.TableList
  alias GoogleApi.BigQuery.V2.Model.TableListTables
  alias GoogleApi.BigQuery.V2.Model.TableReference
  alias GoogleApi.BigQuery.V2.Model.TestIamPermissionsResponse
  alias GoogleApi.CloudResourceManager.V1.Api.Projects
  alias GoogleApi.CloudResourceManager.V1.Model
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Google.BigQuery.AccessCheck
  alias Logflare.Google.BigQuery.GCPConfig

  @table_permissions [
    "bigquery.tables.get",
    "bigquery.tables.getData",
    "bigquery.tables.update",
    "bigquery.tables.updateData"
  ]
  @project_permissions ["bigquery.jobs.create", "bigquery.tables.create"]
  @tables_prefix "projects/customer-project/datasets/customer_dataset/tables/"
  @dataset_grant_hint "the account needs the role directly: a grant on the project, or a WRITER or OWNER entry on the dataset for the service account itself. A dataset entry for a Google group, a domain, projectWriters, or projectOwners does not count"
  @dataset_grant_reason "does not have bigquery.tables.create on the dataset customer_dataset (#{@dataset_grant_hint})"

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

    stub(Goth, :fetch, fn
      {Logflare.GothQuery, index, _partition} ->
        {:ok, %Goth.Token{token: "managed-#{index}"}}

      {Logflare.Goth, _partition} ->
        {:ok, %Goth.Token{token: "main"}}
    end)

    [managed_0, managed_1] = BigQueryAdaptor.managed_service_account_emails()

    user =
      insert(:user,
        bigquery_project_id: "customer-project",
        bigquery_dataset_id: "customer_dataset",
        bigquery_manage_access: false,
        bigquery_managed_service_accounts: [managed_1]
      )

    source = insert(:source, user: user)
    source_table = BigQueryAdaptor.format_table_name(source.token)

    {:ok, user: user, managed_0: managed_0, managed_1: managed_1, source_table: source_table}
  end

  describe "accounts/1" do
    test "returns the main account and the selected managed accounts", %{
      user: user,
      managed_1: managed_1
    } do
      assert AccessCheck.accounts(user) == [
               {GCPConfig.service_account(), :default},
               {managed_1, {:managed_service_account, 1}}
             ]
    end

    test "ignores selected accounts that are not in the pool", %{user: user} do
      user = %{user | bigquery_managed_service_accounts: ["gone@example.iam.gserviceaccount.com"]}

      assert AccessCheck.accounts(user) == [{GCPConfig.service_account(), :default}]
    end
  end

  describe "check/1" do
    test "returns :ok when each account can use the dataset", %{
      user: user,
      source_table: source_table
    } do
      stub_access(self(), tables: [table(source_table)])

      assert :ok = AccessCheck.check(user)

      assert_received {:datasets_get, "main", "customer-project", "customer_dataset"}
      assert_received {:datasets_get, "managed-1", "customer-project", "customer_dataset"}
      assert_received {:project_permissions, "main", "customer-project"}
      assert_received {:project_permissions, "managed-1", "customer-project"}

      resource = @tables_prefix <> source_table
      assert_received {:table_permissions, "main", ^resource}
      assert_received {:table_permissions, "managed-1", ^resource}
    end

    test "uses the generated dataset id when the user has no dataset id", %{user: user} do
      stub_access(self())
      dataset_id = "#{user.id}" <> GCPConfig.dataset_id_append()

      assert :ok = AccessCheck.check(%{user | bigquery_dataset_id: nil})

      assert_received {:datasets_get, "main", "customer-project", ^dataset_id}
    end

    test "returns a dataset error when the dataset does not exist", %{user: user} do
      stub(Datasets, :bigquery_datasets_get, fn _conn, _project, _dataset ->
        {:error, %Tesla.Env{status: 404, body: ~s({"error":{"message":"Not found"}})}}
      end)

      reject(&Tables.bigquery_tables_list/4)
      reject(&Projects.cloudresourcemanager_projects_test_iam_permissions/3)

      assert {:error, {:dataset_not_found, "customer_dataset"}} = AccessCheck.check(user)
    end

    test "names the main account when it cannot read the dataset", %{user: user} do
      stub_access(self())

      stub(Datasets, :bigquery_datasets_get, fn conn, _project, _dataset ->
        if token(conn) == "main" do
          {:error, %Tesla.Env{status: 403, body: ~s({"error":{"message":"Access Denied"}})}}
        else
          {:ok, %Dataset{}}
        end
      end)

      service_account = GCPConfig.service_account()

      assert {:error, [{^service_account, reason}]} = AccessCheck.check(user)
      assert reason =~ "cannot read the dataset"
      assert reason =~ "Access Denied"
    end

    test "names each account that misses bigquery.jobs.create on the project", %{
      user: user,
      managed_1: managed_1
    } do
      stub_access(self(),
        project_permissions: fn
          "main" -> @project_permissions
          "managed-1" -> ["bigquery.tables.create"]
        end
      )

      assert {:error,
              [{^managed_1, "does not have bigquery.jobs.create on the project customer-project"}]} =
               AccessCheck.check(user)
    end

    test "names the account when it cannot test the project permissions", %{user: user} do
      stub_access(self())

      stub(Projects, :cloudresourcemanager_projects_test_iam_permissions, fn _conn,
                                                                             _project,
                                                                             _opts ->
        {:error, %Tesla.Env{status: 403, body: ~s({"error":{"message":"API disabled"}})}}
      end)

      service_account = GCPConfig.service_account()

      assert {:error,
              [{^service_account, "cannot test the project permissions (API disabled)"} | _]} =
               AccessCheck.check(user)
    end

    test "names each account that misses bigquery.tables.create on the dataset", %{
      user: user,
      managed_1: managed_1
    } do
      stub_access(self(), project_permissions: fn _token -> ["bigquery.jobs.create"] end)
      service_account = GCPConfig.service_account()

      assert {:error,
              [
                {^service_account, @dataset_grant_reason},
                {^managed_1, @dataset_grant_reason}
              ]} = AccessCheck.check(user)
    end

    test "says that the dataset grant must name the account directly", %{user: user} do
      access = [
        %DatasetAccess{role: "WRITER", groupByEmail: "admins@example.com"},
        %DatasetAccess{role: "WRITER", domain: "example.com"},
        %DatasetAccess{role: "OWNER", specialGroup: "projectOwners"}
      ]

      stub_access(self(),
        dataset: %Dataset{access: access},
        project_permissions: fn _token -> ["bigquery.jobs.create"] end
      )

      service_account = GCPConfig.service_account()

      assert {:error, [{^service_account, reason} | _managed]} = AccessCheck.check(user)

      assert reason ==
               "does not have bigquery.tables.create on the dataset customer_dataset " <>
                 "(the account needs the role directly: a grant on the project, or a WRITER or " <>
                 "OWNER entry on the dataset for the service account itself. A dataset entry " <>
                 "for a Google group, a domain, projectWriters, or projectOwners does not count)"
    end

    test "accepts a dataset writer entry in place of bigquery.tables.create on the project", %{
      user: user,
      managed_1: managed_1
    } do
      access = [
        %DatasetAccess{role: "OWNER", userByEmail: GCPConfig.service_account()},
        %DatasetAccess{role: "WRITER", iamMember: "serviceAccount:" <> managed_1}
      ]

      stub_access(self(),
        dataset: %Dataset{access: access},
        project_permissions: fn _token -> ["bigquery.jobs.create"] end
      )

      assert :ok = AccessCheck.check(user)
    end

    test "does not accept a dataset reader entry for bigquery.tables.create", %{
      user: user,
      managed_1: managed_1
    } do
      access = [
        %DatasetAccess{role: "OWNER", userByEmail: GCPConfig.service_account()},
        %DatasetAccess{role: "READER", userByEmail: managed_1}
      ]

      stub_access(self(),
        dataset: %Dataset{access: access},
        project_permissions: fn _token -> ["bigquery.jobs.create"] end
      )

      assert {:error,
              [
                {^managed_1, @dataset_grant_reason}
              ]} = AccessCheck.check(user)
    end

    test "names all missing permissions of an account in one reason", %{
      user: user,
      source_table: source_table
    } do
      stub_access(self(),
        tables: [table(source_table)],
        project_permissions: fn _token -> [] end,
        table_permissions: fn _token -> ["bigquery.tables.get", "bigquery.tables.getData"] end
      )

      service_account = GCPConfig.service_account()

      assert {:error, [{^service_account, reason} | _managed]} = AccessCheck.check(user)

      assert reason ==
               "does not have bigquery.jobs.create on the project customer-project; " <>
                 "bigquery.tables.create on the dataset customer_dataset (" <>
                 @dataset_grant_hint <>
                 "); bigquery.tables.update, bigquery.tables.updateData on the table #{source_table}"
    end

    test "names each managed account that misses a table permission", %{
      user: user,
      managed_0: managed_0,
      managed_1: managed_1,
      source_table: source_table
    } do
      user = %{user | bigquery_managed_service_accounts: [managed_0, managed_1]}

      stub_access(self(),
        tables: [table(source_table)],
        table_permissions: fn
          "main" -> @table_permissions
          "managed-0" -> List.delete(@table_permissions, "bigquery.tables.updateData")
          "managed-1" -> []
        end
      )

      assert {:error, failures} = AccessCheck.check(user)

      assert [
               {managed_0,
                "does not have bigquery.tables.updateData on the table #{source_table}"},
               {managed_1,
                "does not have bigquery.tables.get, bigquery.tables.getData, bigquery.tables.update, bigquery.tables.updateData on the table #{source_table}"}
             ] == failures
    end

    test "tests a source table and skips views and tables of other sources", %{
      user: user,
      source_table: source_table
    } do
      stub_access(self(),
        tables: [
          table("customer_table"),
          table(source_table, "VIEW"),
          table("other_source_table"),
          table(source_table)
        ]
      )

      assert :ok = AccessCheck.check(user)

      resource = @tables_prefix <> source_table
      assert_received {:table_permissions, "main", ^resource}
      refute_received {:table_permissions, _token, @tables_prefix <> "customer_table"}
      refute_received {:table_permissions, _token, @tables_prefix <> "other_source_table"}
    end

    test "skips the table permission test when the dataset has no source table", %{user: user} do
      stub_access(self(), tables: [table("customer_table"), table("customer_view", "VIEW")])
      reject(&Tables.bigquery_tables_test_iam_permissions/3)

      assert :ok = AccessCheck.check(user)
    end

    test "reads the next pages of tables to find a source table", %{
      user: user,
      source_table: source_table
    } do
      pid = self()
      stub_access(pid)

      stub(Tables, :bigquery_tables_list, fn _conn, project, dataset_id, opts ->
        send(pid, {:tables_list, opts})

        page =
          case opts[:pageToken] do
            nil -> %TableList{tables: [table("customer_table")], nextPageToken: "page-2"}
            "page-2" -> %TableList{tables: [table("other_table")], nextPageToken: "page-3"}
            "page-3" -> %TableList{tables: [table(source_table)], nextPageToken: "page-4"}
          end

        {:ok, %{page | tables: Enum.map(page.tables, &with_reference(&1, project, dataset_id))}}
      end)

      assert :ok = AccessCheck.check(user)

      resource = @tables_prefix <> source_table
      assert_received {:table_permissions, "main", ^resource}
      assert_received {:tables_list, [maxResults: 1000]}
      assert_received {:tables_list, [maxResults: 1000, pageToken: "page-2"]}
      assert_received {:tables_list, [maxResults: 1000, pageToken: "page-3"]}
      refute_received {:tables_list, [maxResults: 1000, pageToken: "page-4"]}
    end

    test "reads only the first page of tables when the user has no sources", %{user: user} do
      pid = self()
      stub_access(pid)
      Repo.delete_all(Logflare.Sources.Source)

      stub(Tables, :bigquery_tables_list, fn _conn, _project, _dataset_id, opts ->
        send(pid, {:tables_list, opts})
        {:ok, %TableList{tables: [table("customer_table")], nextPageToken: "page-2"}}
      end)

      reject(&Tables.bigquery_tables_test_iam_permissions/3)

      assert :ok = AccessCheck.check(user)
      refute_received {:tables_list, [maxResults: 1000, pageToken: "page-2"]}
    end

    test "returns a clear error when Logflare has no service account", %{user: user} do
      google_config = Application.get_env(:logflare, Logflare.Google)

      Application.put_env(
        :logflare,
        Logflare.Google,
        Keyword.delete(google_config, :service_account)
      )

      on_exit(fn -> Application.put_env(:logflare, Logflare.Google, google_config) end)
      reject(&Datasets.bigquery_datasets_get/3)

      assert {:error, :no_service_account} = AccessCheck.check(user)
    end

    test "skips the table permission test when the dataset has no tables", %{user: user} do
      stub_access(self(), tables: nil)
      reject(&Tables.bigquery_tables_test_iam_permissions/3)

      assert :ok = AccessCheck.check(user)
    end

    test "names the account when it cannot list the tables", %{user: user, managed_1: managed_1} do
      stub_access(self())

      stub(Tables, :bigquery_tables_list, fn conn, _project, _dataset, _opts ->
        if token(conn) == "managed-1" do
          {:error, %Tesla.Env{status: 403, body: ~s({"error":{"message":"No list"}})}}
        else
          {:ok, %TableList{tables: []}}
        end
      end)

      assert {:error, [{^managed_1, "cannot list the tables (No list)"}]} =
               AccessCheck.check(user)
    end
  end

  describe "describe_error/1" do
    test "returns a lead sentence and each failing account" do
      failures = [{"a@example.com", "cannot read the dataset (Access Denied)"}]

      assert {lead, ^failures} = AccessCheck.describe_error(failures)
      assert lead =~ "Grant the access in Google Cloud IAM"
    end

    test "returns a lead sentence and no accounts for a missing dataset" do
      assert {lead, []} = AccessCheck.describe_error({:dataset_not_found, "new_dataset"})

      assert lead ==
               "The dataset new_dataset does not exist yet. Create it in BigQuery, or keep Logflare's access management on until the dataset exists."
    end
  end

  describe "describe_error/1 for a missing service account" do
    test "says that Logflare has no service account" do
      assert {"Logflare has no service account configured. Contact support.", []} =
               AccessCheck.describe_error(:no_service_account)
    end
  end

  describe "format_error/1" do
    test "names each failing account and its reason" do
      message =
        AccessCheck.format_error([
          {"a@example.com", "cannot read the dataset (Access Denied)"},
          {"b@example.com", "does not have bigquery.tables.getData on the table t"}
        ])

      assert message =~ "Grant the access in Google Cloud IAM"
      assert message =~ "a@example.com: cannot read the dataset (Access Denied)."
      assert message =~ "b@example.com: does not have bigquery.tables.getData on the table t."
    end

    test "returns the lead sentence for a missing dataset" do
      assert AccessCheck.format_error({:dataset_not_found, "new_dataset"}) =~
               "The dataset new_dataset does not exist yet."
    end
  end

  defp stub_access(pid, opts \\ []) do
    dataset = Keyword.get(opts, :dataset, %Dataset{})
    tables = Keyword.get(opts, :tables, [])

    project_permissions =
      Keyword.get(opts, :project_permissions, fn _ -> @project_permissions end)

    table_permissions = Keyword.get(opts, :table_permissions, fn _ -> @table_permissions end)

    stub(Datasets, :bigquery_datasets_get, fn conn, project, dataset_id ->
      send(pid, {:datasets_get, token(conn), project, dataset_id})
      {:ok, dataset}
    end)

    stub(Tables, :bigquery_tables_list, fn _conn, project, dataset_id, [maxResults: 1000] ->
      listed = tables && Enum.map(tables, &with_reference(&1, project, dataset_id))
      {:ok, %TableList{tables: listed}}
    end)

    stub(Projects, :cloudresourcemanager_projects_test_iam_permissions, fn conn,
                                                                           project,
                                                                           [body: body] ->
      assert body.permissions == @project_permissions
      send(pid, {:project_permissions, token(conn), project})
      {:ok, %Model.TestIamPermissionsResponse{permissions: project_permissions.(token(conn))}}
    end)

    stub(Tables, :bigquery_tables_test_iam_permissions, fn conn, resource, [body: body] ->
      assert body.permissions == @table_permissions
      send(pid, {:table_permissions, token(conn), resource})
      {:ok, %TestIamPermissionsResponse{permissions: table_permissions.(token(conn))}}
    end)
  end

  defp table(table_id, type \\ "TABLE") do
    %TableListTables{type: type, tableReference: %TableReference{tableId: table_id}}
  end

  defp with_reference(%TableListTables{tableReference: ref} = table, project, dataset_id) do
    %{table | tableReference: %{ref | projectId: project, datasetId: dataset_id}}
  end

  defp token(%Tesla.Client{pre: pre}) do
    Enum.find_value(pre, fn
      {Tesla.Middleware.Headers, :call, [[{"authorization", "Bearer " <> token}]]} -> token
      _middleware -> nil
    end)
  end
end
