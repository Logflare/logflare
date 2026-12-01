defmodule Logflare.Google.BigQuery.DatasetAccessTest do
  use Logflare.DataCase

  alias GoogleApi.BigQuery.V2.Api.Datasets
  alias GoogleApi.BigQuery.V2.Model.Dataset
  alias Logflare.Google.BigQuery
  alias Logflare.Google.BigQuery.GCPConfig

  setup do
    insert(:plan)
    stub(Goth, :fetch, fn _name -> {:ok, %Goth.Token{token: "auth-token"}} end)
    :ok
  end

  describe "patch_dataset_access/1" do
    test "patches nothing for an opted-out BYOB account" do
      user =
        insert(:user,
          bigquery_project_id: "customer-project",
          bigquery_dataset_id: "customer_dataset",
          bigquery_manage_access: false
        )

      insert(:source, user: user)

      reject(&Datasets.bigquery_datasets_patch/4)

      assert {:ok, :skipped} = BigQuery.patch_dataset_access(user)
    end

    test "patches the dataset access for a BYOB account that did not opt out" do
      pid = self()

      user =
        insert(:user,
          bigquery_project_id: "customer-project",
          bigquery_dataset_id: "customer_dataset"
        )

      insert(:source, user: user)

      expect(Datasets, :bigquery_datasets_patch, fn _conn,
                                                    "customer-project",
                                                    "customer_dataset",
                                                    _opts ->
        send(pid, :patched)
        {:ok, %Dataset{}}
      end)

      assert {:ok, :patch_attempted} = BigQuery.patch_dataset_access(user)
      assert_receive :patched, 2_000
    end
  end

  describe "create_dataset/5" do
    setup do
      pid = self()

      stub(Datasets, :bigquery_datasets_insert, fn _conn, project_id, [body: body] ->
        send(pid, {:insert, project_id, body})
        {:ok, body}
      end)

      :ok
    end

    test "sends no access list for an opted-out BYOB account" do
      user =
        insert(:user,
          bigquery_project_id: "customer-project",
          bigquery_manage_access: false
        )

      assert {:ok, _dataset} =
               BigQuery.create_dataset(user.id, "customer_dataset", "US", "customer-project")

      assert_received {:insert, "customer-project", %Dataset{access: nil}}
    end

    test "uses the manage_access option instead of the stored value" do
      user = insert(:user, bigquery_project_id: "customer-project")

      assert {:ok, _dataset} =
               BigQuery.create_dataset(user.id, "customer_dataset", "US", "customer-project",
                 manage_access: false
               )

      assert_received {:insert, "customer-project", %Dataset{access: nil}}
    end

    test "sends the Logflare access list when Logflare manages access" do
      user = insert(:user, bigquery_project_id: "customer-project")

      assert {:ok, _dataset} =
               BigQuery.create_dataset(user.id, "customer_dataset", "US", "customer-project")

      assert_received {:insert, "customer-project", %Dataset{access: access}}

      assert Enum.any?(
               access,
               &(&1.role == "OWNER" and &1.userByEmail == GCPConfig.service_account())
             )

      assert Enum.any?(access, &(&1.role == "READER" and &1.userByEmail == user.email))
    end

    test "sends the Logflare access list for Logflare's own project, even with the opt-out set" do
      user = insert(:user, bigquery_manage_access: false)
      project_id = GCPConfig.default_project_id()

      assert {:ok, _dataset} = BigQuery.create_dataset(user.id, "dataset", "US", project_id)

      assert_received {:insert, ^project_id, %Dataset{access: [_ | _]}}
    end
  end
end
