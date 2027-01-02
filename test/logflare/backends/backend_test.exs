defmodule Logflare.Backends.BackendTest do
  use Logflare.DataCase
  alias GoogleApi.BigQuery.V2.Api.Datasets
  alias GoogleApi.BigQuery.V2.Model.Dataset
  alias Logflare.Backends
  alias Logflare.Backends.Backend
  alias Logflare.User

  describe "changeset/2 for a BigQuery dataset" do
    setup do
      stub(Goth, :fetch, fn _mod -> {:ok, %Goth.Token{token: "token"}} end)
      [user: insert(:user)]
    end

    test "the shared project takes the account's own dataset", %{user: user} do
      reject(&Datasets.bigquery_datasets_get/3)
      other = insert(:user)
      project_id = User.bq_project_id()

      assert dataset_errors(user, project_id, User.generate_bq_dataset_id(user)) == nil

      for dataset_id <- [User.generate_bq_dataset_id(other), "custom"] do
        assert dataset_errors(user, project_id, dataset_id) == [
                 "can only be customized with your own BigQuery project"
               ]
      end
    end

    test "other projects take a dataset with the account's label", %{user: user} do
      other = insert(:user)

      for {response, valid?} <- [
            {{:ok, %Dataset{labels: %{"logflare_account" => "#{user.id}"}}}, true},
            {{:ok, %Dataset{labels: %{"logflare_account" => "#{other.id}"}}}, false},
            {{:ok, %Dataset{labels: nil}}, false},
            {{:error, %Tesla.Env{status: 404}}, false}
          ] do
        expect(Datasets, :bigquery_datasets_get, fn _conn, "own-project", "own_dataset" ->
          response
        end)

        errors = dataset_errors(user, "own-project", "own_dataset")
        assert is_nil(errors) == valid?
        assert valid? or hd(errors) =~ "logflare_account=#{user.id}"
      end
    end

    test "an unchanged dataset is not checked again", %{user: user} do
      reject(&Datasets.bigquery_datasets_get/3)
      config = %{project_id: "own-project", dataset_id: "own_dataset"}
      backend = insert(:backend, type: :bigquery, user: user, config: config)

      assert {:ok, %{name: "renamed"}} =
               Backends.update_backend(Backends.get_backend(backend.id), %{
                 name: "renamed",
                 config: config
               })
    end

    test "a type change to BigQuery is checked", %{user: user} do
      backend =
        insert(:backend, type: :webhook, user: user, config: %{url: "https://example.com"})

      changeset =
        Backend.changeset(backend, %{
          "type" => "bigquery",
          "config" => %{"project_id" => User.bq_project_id(), "dataset_id" => "custom"}
        })

      assert errors_on(changeset)[:"config.dataset_id"]
    end

    defp dataset_errors(user, project_id, dataset_id) do
      user
      |> Ecto.build_assoc(:backends)
      |> Backend.changeset(%{
        name: "BigQuery",
        type: :bigquery,
        config: %{project_id: project_id, dataset_id: dataset_id}
      })
      |> errors_on()
      |> Map.get(:"config.dataset_id")
    end
  end

  describe "changeset/2" do
    setup do
      user = insert(:user)

      stub(Logflare.Google.BigQuery, :account_dataset?, fn _user_id, _project, _dataset ->
        true
      end)

      {:ok, user: user}
    end

    test "defaults `enabled` to true and casts updates", %{user: user} do
      attrs = %{
        name: "Test Webhook Backend",
        type: :webhook,
        config: %{url: "https://example.com/webhook"}
      }

      changeset = Backend.changeset(Ecto.build_assoc(user, :backends), attrs)
      assert changeset.valid?
      assert get_field(changeset, :enabled) == true

      backend =
        insert(:backend,
          user: user,
          type: :webhook,
          config: %{url: "https://example.com/webhook"}
        )

      changeset = Backend.changeset(backend, %{enabled: false})
      assert changeset.valid?
      assert get_change(changeset, :enabled) == false

      # Reject explicit nil so the persisted routing state is always boolean.
      changeset = Backend.changeset(backend, %{enabled: nil})
      refute changeset.valid?
      assert errors_on(changeset).enabled == ["can't be blank"]
    end

    test "rejects `default_ingest?` for BigQuery backend without a consolidated pipeline", %{
      user: user
    } do
      attrs = %{
        name: "Test BigQuery Backend",
        type: :bigquery,
        config: %{project_id: "test-project", dataset_id: "test_dataset"},
        default_ingest?: true
      }

      changeset = Backend.changeset(Ecto.build_assoc(user, :backends), attrs)
      refute changeset.valid?

      assert errors_on(changeset)[:default_ingest?] == [
               "Backend type bigquery does not support default ingest"
             ]
    end

    test "validates `default_ingest?` for ClickHouse backend", %{user: user} do
      attrs = %{
        name: "Test ClickHouse Backend",
        type: :clickhouse,
        config: %{url: "http://localhost:8123", database: "default", port: 8123},
        default_ingest?: true
      }

      changeset = Backend.changeset(Ecto.build_assoc(user, :backends), attrs)
      assert changeset.valid?
      assert get_change(changeset, :default_ingest?) == true
    end

    test "rejects `default_ingest?` for Postgres backend without a consolidated pipeline", %{
      user: user
    } do
      attrs = %{
        name: "Test Postgres Backend",
        type: :postgres,
        config: %{url: "postgres://localhost/test"},
        default_ingest?: true
      }

      changeset = Backend.changeset(Ecto.build_assoc(user, :backends), attrs)
      refute changeset.valid?

      assert errors_on(changeset)[:default_ingest?] == [
               "Backend type postgres does not support default ingest"
             ]
    end

    test "rejects `default_ingest?` for S3 backend without a consolidated pipeline", %{user: user} do
      attrs = %{
        name: "Test S3 Backend",
        type: :s3,
        config: %{
          access_key_id: "test-key",
          secret_access_key: "test-secret",
          s3_bucket: "test-bucket",
          storage_region: "us-east-1"
        },
        default_ingest?: true
      }

      changeset = Backend.changeset(Ecto.build_assoc(user, :backends), attrs)
      refute changeset.valid?

      assert errors_on(changeset)[:default_ingest?] == [
               "Backend type s3 does not support default ingest"
             ]
    end

    test "rejects `default_ingest?` for webhook backend", %{user: user} do
      attrs = %{
        name: "Test Webhook Backend",
        type: :webhook,
        config: %{url: "https://example.com/webhook"},
        default_ingest?: true
      }

      changeset = Backend.changeset(Ecto.build_assoc(user, :backends), attrs)
      refute changeset.valid?

      assert errors_on(changeset)[:default_ingest?] == [
               "Backend type webhook does not support default ingest"
             ]
    end

    test "rejects `default_ingest?` for datadog backend", %{user: user} do
      attrs = %{
        name: "Test Datadog Backend",
        type: :datadog,
        config: %{api_key: "test-api-key", url: "https://api.datadoghq.com"},
        default_ingest?: true
      }

      changeset = Backend.changeset(Ecto.build_assoc(user, :backends), attrs)
      refute changeset.valid?

      assert errors_on(changeset)[:default_ingest?] == [
               "Backend type datadog does not support default ingest"
             ]
    end

    test "allows `default_ingest?` false for any backend type", %{user: user} do
      attrs = %{
        name: "Test Webhook Backend",
        type: :webhook,
        config: %{url: "https://example.com/webhook"},
        default_ingest?: false
      }

      changeset = Backend.changeset(Ecto.build_assoc(user, :backends), attrs)
      assert changeset.valid?
      assert get_field(changeset, :default_ingest?) == false
    end

    test "defaults `default_ingest?` to false when not provided", %{user: user} do
      attrs = %{
        name: "Test BigQuery Backend",
        type: :bigquery,
        config: %{project_id: "test-project", dataset_id: "test_dataset"}
      }

      changeset = Backend.changeset(Ecto.build_assoc(user, :backends), attrs)
      assert changeset.valid?
      assert get_change(changeset, :default_ingest?) == nil
      assert get_field(changeset, :default_ingest?) == false
    end

    test "validates `default_ingest?` only when changing to true", %{user: user} do
      backend =
        insert(:backend, type: :webhook, user: user, config: %{url: "https://example.com"})

      attrs = %{name: "Updated Name"}
      changeset = Backend.changeset(backend, attrs)
      assert changeset.valid?

      attrs = %{default_ingest?: true}
      changeset = Backend.changeset(backend, attrs)
      refute changeset.valid?

      assert errors_on(changeset)[:default_ingest?] == [
               "Backend type webhook does not support default ingest"
             ]
    end
  end
end
