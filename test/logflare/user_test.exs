defmodule Logflare.UserTest do
  use Logflare.DataCase

  alias GoogleApi.BigQuery.V2.Api.Datasets
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Google.BigQuery
  alias Logflare.Google.BigQuery.AccessCheck
  alias Logflare.User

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

    insert(:plan)

    user =
      insert(:user,
        bigquery_project_id: "customer-project",
        bigquery_dataset_id: "customer_dataset",
        bigquery_enable_managed_service_accounts: true
      )

    [email_0, email_1] = BigQueryAdaptor.managed_service_account_emails()

    {:ok, user: user, email_0: email_0, email_1: email_1}
  end

  describe "validate_bigquery_manage_access/1" do
    test "refuses the opt-out for an account without its own BigQuery project" do
      user = insert(:user)
      reject(&AccessCheck.check/1)

      changeset = User.user_allowed_changeset(user, %{"bigquery_manage_access" => "false"})

      refute changeset.valid?

      assert {"can be turned off only for your own BigQuery project", _opts} =
               changeset.errors[:bigquery_manage_access]
    end

    test "runs the access check when a BYOB account opts out", %{user: user} do
      pid = self()

      expect(AccessCheck, :check, fn %User{} = checked ->
        send(pid, {:checked, checked})
        :ok
      end)

      changeset = User.user_allowed_changeset(user, %{"bigquery_manage_access" => "false"})

      assert changeset.valid?
      assert changeset.changes.bigquery_manage_access == false
      assert changeset.changes.bigquery_enable_managed_service_accounts == false

      assert_received {:checked,
                       %User{
                         bigquery_project_id: "customer-project",
                         bigquery_manage_access: false
                       }}
    end

    test "refuses the save and names each failing account", %{user: user, email_1: email_1} do
      expect(AccessCheck, :check, fn _user ->
        {:error,
         [
           {"logflare@example.iam.gserviceaccount.com", "cannot read the dataset (Denied)"},
           {email_1, "does not have bigquery.tables.getData on the tables"}
         ]}
      end)

      changeset =
        User.user_allowed_changeset(user, %{
          "bigquery_manage_access" => "false",
          "bigquery_managed_service_accounts" => ["", email_1]
        })

      refute changeset.valid?
      {message, _opts} = changeset.errors[:bigquery_manage_access]
      assert message =~ "logflare@example.iam.gserviceaccount.com: cannot read the dataset"
      assert message =~ "#{email_1}: does not have bigquery.tables.getData"
    end

    test "stores the selection without blanks and duplicates", %{
      user: user,
      email_0: email_0,
      email_1: email_1
    } do
      expect(AccessCheck, :check, fn _user -> :ok end)

      changeset =
        User.user_allowed_changeset(user, %{
          "bigquery_manage_access" => "false",
          "bigquery_managed_service_accounts" => ["", email_1, email_0, email_1]
        })

      assert changeset.valid?
      assert changeset.changes.bigquery_managed_service_accounts == [email_1, email_0]
    end

    test "refuses a selection that is not in the pool", %{user: user} do
      reject(&AccessCheck.check/1)

      changeset =
        User.user_allowed_changeset(user, %{
          "bigquery_manage_access" => "false",
          "bigquery_managed_service_accounts" => ["intruder@example.iam.gserviceaccount.com"]
        })

      refute changeset.valid?

      assert {"must be managed service accounts in the Logflare pool", _opts} =
               changeset.errors[:bigquery_managed_service_accounts]
    end

    test "clears the selection when the account opts back in", %{user: user, email_0: email_0} do
      user = opted_out(user, [email_0])
      reject(&AccessCheck.check/1)

      changeset = User.user_allowed_changeset(user, %{"bigquery_manage_access" => "true"})

      assert changeset.valid?
      assert changeset.changes.bigquery_manage_access == true
      assert changeset.changes.bigquery_managed_service_accounts == []
    end

    test "keeps the stored opt-out and the selection when the project is removed", %{
      user: user,
      email_0: email_0
    } do
      user = opted_out(user, [email_0])
      reject(&AccessCheck.check/1)

      changeset = User.user_allowed_changeset(user, %{"bigquery_project_id" => nil})

      assert changeset.valid?
      assert changeset.changes.bigquery_project_id == nil
      refute Map.has_key?(changeset.changes, :bigquery_manage_access)
      refute Map.has_key?(changeset.changes, :bigquery_managed_service_accounts)
    end

    test "lets a disconnected account opt back in", %{user: user, email_0: email_0} do
      user = %{opted_out(user, [email_0]) | bigquery_project_id: nil}
      reject(&AccessCheck.check/1)

      changeset = User.user_allowed_changeset(user, %{"bigquery_manage_access" => "true"})

      assert changeset.valid?
      assert changeset.changes.bigquery_manage_access == true
      assert changeset.changes.bigquery_managed_service_accounts == []
    end

    test "accepts the opt-out together with a new project", %{user: user} do
      user = %{user | bigquery_project_id: nil}
      stub_dataset_insert(self())
      expect(AccessCheck, :check, fn %User{bigquery_project_id: "customer-project-2"} -> :ok end)

      changeset =
        User.user_allowed_changeset(user, %{
          "bigquery_project_id" => "customer-project-2",
          "bigquery_manage_access" => "false"
        })

      assert changeset.valid?
      assert changeset.changes.bigquery_manage_access == false
      assert_received {:dataset_insert, "customer-project-2", nil}
    end

    test "creates the dataset without an access list when an opted-out account reconnects", %{
      user: user,
      email_0: email_0
    } do
      user = %{opted_out(user, [email_0]) | bigquery_project_id: nil}
      stub_dataset_insert(self())
      expect(AccessCheck, :check, fn %User{bigquery_project_id: "customer-project-2"} -> :ok end)
      reject(&BigQuery.patch_dataset_access/1)

      changeset =
        User.user_allowed_changeset(user, %{"bigquery_project_id" => "customer-project-2"})

      assert changeset.valid?
      refute Map.has_key?(changeset.changes, :bigquery_manage_access)
      assert_received {:dataset_insert, "customer-project-2", nil}
    end

    test "runs the access check before it creates the dataset and creates none on a refusal", %{
      user: user,
      email_0: email_0
    } do
      user = %{opted_out(user, [email_0]) | bigquery_project_id: nil}

      expect(AccessCheck, :check, fn %User{bigquery_project_id: "customer-project-2"} ->
        {:error, [{"logflare@example.iam.gserviceaccount.com", "cannot read the dataset"}]}
      end)

      reject(&BigQuery.create_dataset/5)

      changeset =
        User.user_allowed_changeset(user, %{"bigquery_project_id" => "customer-project-2"})

      refute changeset.valid?
      assert {_message, opts} = changeset.errors[:bigquery_manage_access]
      assert opts[:access_check]
    end

    test "creates no dataset when another validation fails", %{user: user} do
      user = %{user | bigquery_project_id: nil}
      reject(&BigQuery.create_dataset/5)

      changeset =
        User.user_allowed_changeset(user, %{
          "bigquery_project_id" => "customer-project-2",
          "bigquery_dataset_location" => "nowhere"
        })

      refute changeset.valid?
      assert changeset.errors[:bigquery_dataset_location]
    end

    test "adds the access check error with its failures", %{user: user} do
      failures = [
        {"logflare@example.iam.gserviceaccount.com", "cannot read the dataset (Denied)"}
      ]

      expect(AccessCheck, :check, fn _user -> {:error, failures} end)

      changeset = User.user_allowed_changeset(user, %{"bigquery_manage_access" => "false"})

      assert {_message, opts} = changeset.errors[:bigquery_manage_access]
      assert opts[:access_check] == failures
    end

    test "adds the missing dataset error", %{user: user} do
      expect(AccessCheck, :check, fn _user ->
        {:error, {:dataset_not_found, "customer_dataset"}}
      end)

      changeset = User.user_allowed_changeset(user, %{"bigquery_manage_access" => "false"})

      refute changeset.valid?
      {message, _opts} = changeset.errors[:bigquery_manage_access]
      assert message =~ "The dataset customer_dataset does not exist yet."
    end

    test "does not run the access check when no access field changes", %{
      user: user,
      email_0: email_0
    } do
      user = opted_out(user, [email_0])
      reject(&AccessCheck.check/1)

      changeset = User.user_allowed_changeset(user, %{"name" => "New Name"})

      assert changeset.valid?
    end

    test "runs the access check when an opted-out account changes its selection", %{
      user: user,
      email_0: email_0,
      email_1: email_1
    } do
      user = opted_out(user, [email_0])
      expect(AccessCheck, :check, fn _user -> :ok end)

      changeset =
        User.user_allowed_changeset(user, %{
          "bigquery_managed_service_accounts" => [email_0, email_1]
        })

      assert changeset.valid?
    end

    test "requires a value for the opt-out", %{user: user} do
      changeset = User.user_allowed_changeset(user, %{"bigquery_manage_access" => nil})

      refute changeset.valid?
      assert {"can't be blank", _opts} = changeset.errors[:bigquery_manage_access]
    end
  end

  defp stub_dataset_insert(pid) do
    stub(Goth, :fetch, fn _name -> {:ok, %Goth.Token{token: "main"}} end)

    stub(Datasets, :bigquery_datasets_insert, fn _conn, project_id, [body: body] ->
      send(pid, {:dataset_insert, project_id, body.access})
      {:ok, body}
    end)
  end

  defp opted_out(%User{} = user, selection) do
    %{
      user
      | bigquery_manage_access: false,
        bigquery_enable_managed_service_accounts: false,
        bigquery_managed_service_accounts: selection
    }
  end
end
