defmodule Logflare.Google.BigQuery.AccessCheckTest do
  use Logflare.DataCase

  alias GoogleApi.BigQuery.V2.Api.Datasets
  alias GoogleApi.BigQuery.V2.Api.Tables
  alias GoogleApi.BigQuery.V2.Model.Dataset
  alias GoogleApi.BigQuery.V2.Model.TableList
  alias GoogleApi.BigQuery.V2.Model.TableListTables
  alias GoogleApi.BigQuery.V2.Model.TableReference
  alias GoogleApi.BigQuery.V2.Model.TestIamPermissionsResponse
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Google.BigQuery.AccessCheck
  alias Logflare.Google.BigQuery.GCPConfig

  @permissions ["bigquery.tables.getData", "bigquery.tables.updateData"]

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
      build(:user,
        id: 123,
        bigquery_project_id: "customer-project",
        bigquery_dataset_id: "customer_dataset",
        bigquery_manage_access: false,
        bigquery_managed_service_accounts: [managed_1]
      )

    {:ok, user: user, managed_0: managed_0, managed_1: managed_1}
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
    test "returns :ok when each account can use the dataset", %{user: user} do
      pid = self()
      stub_dataset_access(pid, fn _token -> @permissions end)

      assert :ok = AccessCheck.check(user)

      assert_received {:datasets_get, "main", "customer-project", "customer_dataset"}
      assert_received {:datasets_get, "managed-1", "customer-project", "customer_dataset"}

      assert_received {:test_permissions, "main",
                       "projects/customer-project/datasets/customer_dataset/tables/source_table"}
    end

    test "uses the generated dataset id when the user has no dataset id", %{user: user} do
      pid = self()
      stub_dataset_access(pid, fn _token -> @permissions end)
      dataset_id = "123" <> GCPConfig.dataset_id_append()

      assert :ok = AccessCheck.check(%{user | bigquery_dataset_id: nil})

      assert_received {:datasets_get, "main", "customer-project", ^dataset_id}
    end

    test "skips the table permission test when the dataset has no tables", %{user: user} do
      stub(Datasets, :bigquery_datasets_get, fn _conn, _project, _dataset -> {:ok, %Dataset{}} end)

      stub(Tables, :bigquery_tables_list, fn _conn, _project, _dataset, [maxResults: 1] ->
        {:ok, %TableList{tables: nil}}
      end)

      reject(&Tables.bigquery_tables_test_iam_permissions/3)

      assert :ok = AccessCheck.check(user)
    end

    test "names the main account when it cannot read the dataset", %{user: user} do
      stub(Datasets, :bigquery_datasets_get, fn conn, _project, _dataset ->
        if token(conn) == "main" do
          {:error, %Tesla.Env{status: 403, body: ~s({"error":{"message":"Access Denied"}})}}
        else
          {:ok, %Dataset{}}
        end
      end)

      stub(Tables, :bigquery_tables_list, fn _conn, _project, _dataset, _opts ->
        {:ok, %TableList{tables: []}}
      end)

      service_account = GCPConfig.service_account()

      assert {:error, [{^service_account, reason}]} = AccessCheck.check(user)
      assert reason =~ "cannot read the dataset"
      assert reason =~ "Access Denied"
    end

    test "names each managed account that misses a table permission", %{
      user: user,
      managed_0: managed_0,
      managed_1: managed_1
    } do
      user = %{user | bigquery_managed_service_accounts: [managed_0, managed_1]}

      stub_dataset_access(self(), fn
        "main" -> @permissions
        "managed-0" -> ["bigquery.tables.getData"]
        "managed-1" -> []
      end)

      assert {:error, failures} = AccessCheck.check(user)

      assert [
               {^managed_0, "does not have bigquery.tables.updateData on the tables"},
               {^managed_1,
                "does not have bigquery.tables.getData, bigquery.tables.updateData on the tables"}
             ] = failures
    end

    test "names the account when it cannot list the tables", %{user: user, managed_1: managed_1} do
      stub(Datasets, :bigquery_datasets_get, fn _conn, _project, _dataset -> {:ok, %Dataset{}} end)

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

  describe "format_failures/1" do
    test "names each failing account and its reason" do
      message =
        AccessCheck.format_failures([
          {"a@example.com", "cannot read the dataset (Access Denied)"},
          {"b@example.com", "does not have bigquery.tables.getData on the tables"}
        ])

      assert message =~ "Grant the access in Google Cloud IAM"
      assert message =~ "a@example.com: cannot read the dataset (Access Denied)."
      assert message =~ "b@example.com: does not have bigquery.tables.getData on the tables."
    end
  end

  defp stub_dataset_access(pid, granted_fun) do
    stub(Datasets, :bigquery_datasets_get, fn conn, project, dataset ->
      send(pid, {:datasets_get, token(conn), project, dataset})
      {:ok, %Dataset{}}
    end)

    stub(Tables, :bigquery_tables_list, fn _conn, project, dataset, [maxResults: 1] ->
      {:ok,
       %TableList{
         tables: [
           %TableListTables{
             tableReference: %TableReference{
               projectId: project,
               datasetId: dataset,
               tableId: "source_table"
             }
           }
         ]
       }}
    end)

    stub(Tables, :bigquery_tables_test_iam_permissions, fn conn, resource, [body: body] ->
      assert body.permissions == @permissions
      send(pid, {:test_permissions, token(conn), resource})
      {:ok, %TestIamPermissionsResponse{permissions: granted_fun.(token(conn))}}
    end)
  end

  defp token(%Tesla.Client{pre: pre}) do
    Enum.find_value(pre, fn
      {Tesla.Middleware.Headers, :call, [[{"authorization", "Bearer " <> token}]]} -> token
      _middleware -> nil
    end)
  end
end
