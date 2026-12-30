defmodule Logflare.UsersTest do
  use Logflare.DataCase, async: false
  use ExUnitProperties

  alias GoogleApi.BigQuery.V2.Api.Datasets
  alias GoogleApi.BigQuery.V2.Model.Dataset
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Google.BigQuery
  alias Logflare.Mailer
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.User
  alias Logflare.Users

  setup do
    insert(:plan)
    user = insert(:user)
    source = insert(:source, user_id: user.id)
    source = Sources.get_by(token: source.token)
    user = Users.preload_defaults(user)

    {:ok, user: user, source: source}
  end

  describe "Users.list_ingesting_users/1" do
    test "lists ingesting users based on source activity" do
      assert [] = Users.list_ingesting_users(limit: 500)
      user = insert(:user)
      insert(:source, user: user, log_events_updated_at: NaiveDateTime.utc_now())
      assert [_] = Users.list_ingesting_users(limit: 500)
    end

    test "deduplicates users and orders by latest source before applying the limit" do
      now = NaiveDateTime.utc_now()
      older_user = insert(:user)
      newest_user = insert(:user)

      insert(:source, user: newest_user, log_events_updated_at: now)

      insert(:source,
        user: newest_user,
        log_events_updated_at: NaiveDateTime.shift(now, hour: -2)
      )

      insert(:source,
        user: older_user,
        log_events_updated_at: NaiveDateTime.shift(now, hour: -1)
      )

      newest_user_id = newest_user.id
      older_user_id = older_user.id

      assert [%{id: ^newest_user_id}, %{id: ^older_user_id}] =
               Users.list_ingesting_users(limit: 2)
    end

    test "breaks ingesting user activity ties by id" do
      active_at = NaiveDateTime.utc_now()
      first_user = insert(:user)
      second_user = insert(:user)
      insert(:source, user: first_user, log_events_updated_at: active_at)
      insert(:source, user: second_user, log_events_updated_at: active_at)
      first_user_id = first_user.id

      assert [%{id: ^first_user_id}] = Users.list_ingesting_users(limit: 1)
    end
  end

  describe "Users.list_users/1" do
    test "lists all users created by a partner" do
      partner_other = insert(:partner)
      insert_list(3, :user, partner: partner_other)
      partner = insert(:partner)
      user = insert(:user, partner: partner)

      assert [user_result] = Users.list_users(partner_id: partner.id)
      assert user_result.id == user.id
    end

    test "list_users/1" do
      insert(:user)
      insert(:user, metadata: %{"a" => "123"})
      assert [_] = Users.list_users(metadata: %{"a" => "123"})
    end
  end

  test "delete_user/1" do
    user = insert(:user)
    alert = insert(:alert, user: user)
    source = insert(:source, user: user)
    endpoint = insert(:endpoint, user: user)

    TestUtils.expect_set_iam_policy()

    assert {:ok, _} = Users.delete_user(user)

    refute Repo.reload(alert)
    refute Repo.reload(source)
    refute Repo.reload(endpoint)
    refute Repo.reload(user)
  end

  describe "delete_user/1 with a backend attached to a source" do
    setup :attached_backend

    setup do
      TestUtils.stub_set_iam_policy()

      :ok
    end

    test "deletes the backend and its source link", %{
      user: user,
      source: source,
      backend: backend
    } do
      expect(Adaptor, :on_backend_deleted, fn %{id: id} ->
        assert id == backend.id
        :ok
      end)

      assert {:ok, _} = Users.delete_user(user)

      refute Repo.reload(backend)
      refute Repo.reload(source)
      refute Repo.reload(user)
      assert source_backend_links(backend.id) == 0
    end

    test "stops the consolidated pipeline of deleted backends", %{user: user} do
      pid = start_clickhouse_pipeline(user)
      ref = Process.monitor(pid)
      stub(Adaptor, :on_backend_deleted, fn _ -> :ok end)

      assert {:ok, _} = Users.delete_user(user)

      assert_receive {:DOWN, ^ref, :process, ^pid, _reason}
    end

    test "keeps the backend when the user cannot be deleted", %{
      user: user,
      source: source,
      backend: backend
    } do
      changeset = Ecto.Changeset.change(user)

      pid = start_clickhouse_pipeline(user)

      stub(Logflare.Repo, :delete, fn %User{} -> {:error, changeset} end)
      reject(&BigQueryAdaptor.update_iam_policy/0)
      reject(&Adaptor.on_backend_deleted/1)

      assert {:error, ^changeset} = Users.delete_user(user)

      assert Repo.reload(backend)
      assert Repo.reload(user)
      assert Process.alive?(pid)

      assert %Source{backends: [%{id: backend_id}]} =
               source |> Repo.reload() |> Repo.preload(:backends)

      assert backend_id == backend.id
      assert source_backend_links(backend.id) == 1
    end
  end

  test "delete_user/1 deletes an account with every kind of resource" do
    user = insert(:user)
    team = insert(:team, user: user)
    team_user = insert(:team_user, team: team)
    [source, sink] = insert_pair(:source, user: user)
    backend = insert(:backend, user: user, sources: [source])
    endpoint = insert(:endpoint, user: user, backend: backend)

    resources = [
      team,
      team_user,
      source,
      sink,
      backend,
      endpoint,
      insert(:rule, source: source, sink: sink.token),
      insert(:rule, source: source, backend: backend),
      insert(:alert, user: user, backends: [backend]),
      insert(:key_value_usage, key_value: build(:key_value, user: user)),
      insert(:saved_search, source: source),
      insert(:billing_account, user: user)
    ]

    TestUtils.stub_set_iam_policy()

    assert {:ok, _} = Users.delete_user(user)

    refute Repo.reload(user)
    for resource <- resources, do: refute(Repo.reload(resource), inspect(resource.__struct__))
  end

  test "users_count/0 returns user count" do
    assert Users.count_users() == 1
    insert(:user)
    assert Users.count_users() == 2
  end

  # Characters illegal in a BigQuery dataset identifier: SQL delimiters,
  # identifier-quoting characters, whitespace, and shell metacharacters.
  @injection_chars ~c";`.'\" -/\\#!@$%^&*()+={}[]|<>?,~"

  defp attached_backend(_context) do
    user = insert(:user)
    source = insert(:source, user: user)
    backend = insert(:backend, user: user, sources: [source])

    %{user: user, source: source, backend: backend}
  end

  defp start_clickhouse_pipeline(user) do
    attrs = %{
      type: :clickhouse,
      name: "Test ClickHouse",
      config: %{
        url: "http://localhost",
        port: 8123,
        database: "test_db",
        username: "user",
        password: "pass"
      }
    }

    {:ok, clickhouse} = Backends.create_backend(user, attrs)
    {_, pid} = List.keyfind(Backends.ConsolidatedSup.list_pipelines(), clickhouse.id, 0)
    pid
  end

  defp source_backend_links(backend_id) do
    %{rows: [[count]]} =
      Repo.query!("SELECT count(*) FROM sources_backends WHERE backend_id = $1", [backend_id])

    count
  end

  defp dataset_id_with_injection do
    gen all prefix <- string(:alphanumeric, min_length: 1),
            bad_char <- member_of(@injection_chars),
            suffix <- string(:alphanumeric) do
      prefix <> <<bad_char>> <> suffix
    end
  end

  describe "validate_bq_dataset_id/1" do
    test "accepts valid BigQuery dataset identifiers" do
      user = insert(:user)

      for valid <- ["my_dataset", "MyDataset1", "ALLCAPS", "abc123", "a_b_c"] do
        changeset = User.changeset(user, %{bigquery_dataset_id: valid})
        refute Keyword.has_key?(changeset.errors, :bigquery_dataset_id)
      end
    end

    property "rejects dataset IDs containing any injection character" do
      user = insert(:user)

      check all bad <- dataset_id_with_injection() do
        changeset = User.changeset(user, %{bigquery_dataset_id: bad})
        assert Keyword.has_key?(changeset.errors, :bigquery_dataset_id)
      end
    end
  end

  describe "user_changeset" do
    test "adds api_key to changeset changes if data does not have it" do
      params = %{
        "email" => TestUtils.gen_email(),
        "provider_uid" => TestUtils.gen_uuid(),
        "provider" => "email",
        "token" => TestUtils.gen_uuid()
      }

      result = Users.user_changeset(%User{}, params)
      assert result.changes.api_key
    end

    test "does not add api_key to changeset changes if data has it" do
      user = insert(:user)
      result = Users.user_changeset(user, %{name: TestUtils.random_string()})
      refute Map.has_key?(result.changes, :api_key)
    end
  end

  describe "get_by/1" do
    test "get user by id", %{user: u1} do
      assert %User{} = fetched = Users.get_by(id: u1.id)
      assert fetched.bigquery_dataset_id
      assert fetched.bigquery_project_id
    end

    test "get user by api_key", %{user: right_user} do
      left_user = Users.get_by(api_key: right_user.api_key)
      assert left_user.id == right_user.id
      assert Users.get_by(api_key: "nil") == nil
    end
  end

  describe "update_user_allowed/2" do
    test "changes user information", %{user: u1} do
      user = Users.get_by(api_key: u1.api_key)
      email = TestUtils.random_string()

      {:ok, user} = Users.update_user_allowed(user, %{"email_preferred" => email})
      assert Users.get_by(api_key: u1.api_key).email_preferred == String.downcase(email)

      {:ok, _user} = Users.update_user_allowed(user, %{"email_preferred" => nil})
      assert Users.get_by(api_key: u1.api_key).email_preferred == nil
    end

    test "validates against the stored settings when given an older copy of the user" do
      user = insert(:user, bigquery_project_id: "my-own-project")

      expect(BigQuery, :create_dataset, 1, fn _user_id, "custom_dataset", _location, _project ->
        {:ok, %{}}
      end)

      {:ok, _user} = Users.update_user_allowed(user, %{"bigquery_dataset_id" => "custom_dataset"})
      {:ok, _user} = Users.update_user_allowed(user, %{"bigquery_project_id" => nil})

      stored = Repo.reload!(user)
      assert stored.bigquery_project_id == nil
      assert stored.bigquery_dataset_id == nil
    end

    test "keeps the caller's loaded associations on the returned user" do
      user = :user |> insert() |> Repo.preload(:team)

      {:ok, updated} = Users.update_user_allowed(user, %{"email_preferred" => "pref@example.com"})

      assert Ecto.assoc_loaded?(updated.team)
      assert updated.email_preferred == "pref@example.com"
    end

    test "can create system sources and update cache info", %{user: user} do
      {:ok, user} = Users.update_user_allowed(user, %{"system_monitoring" => true})

      system_sources = Sources.list_system_sources_by_user(user)

      assert Enum.any?(system_sources, &(&1.system_source_type == :metrics))
      assert Enum.any?(system_sources, &(&1.system_source_type == :logs))
      refute Enum.any?(system_sources, &(&1.system_source_type == :traces))

      assert Users.Cache.get(user.id).system_monitoring

      Users.update_user_allowed(user, %{"system_monitoring" => false})

      refute Users.Cache.get(user.id).system_monitoring
    end

    test "turning system monitoring off with a system source of another type", %{user: user} do
      {:ok, user} = Users.update_user_allowed(user, %{"system_monitoring" => true})
      insert(:source, user: user, system_source: true, system_source_type: :traces)
      test_pid = self()

      stub(Source.Supervisor, :stop_source, fn token ->
        send(test_pid, {:stop_source, token})
        {:ok, token}
      end)

      {:ok, _user} = Users.update_user_allowed(user, %{"system_monitoring" => false})

      for %Source{token: token} <- Sources.list_monitoring_sources_by_user(user.id) do
        assert_received {:stop_source, ^token}
      end

      refute_received {:stop_source, _token}
    end
  end

  describe "insert_user/1" do
    test "inserts new user" do
      params = %{"email" => TestUtils.random_string(), "provider" => "email"}
      assert {:ok, _user} = Users.insert_user(params)
    end

    test "inserts new user and generates provider_uid and token automatically" do
      params = %{"email" => TestUtils.random_string(), "provider" => "email"}

      assert {:ok, user} = Users.insert_user(params)
      assert user.provider_uid
      assert user.token
    end

    test "insert_user/1 with metadata" do
      assert {:ok, user} =
               Users.insert_user(%{
                 "email" => TestUtils.random_string(),
                 "provider" => "email",
                 "metadata" => %{"some" => "value"}
               })

      assert user.metadata["some"] == "value"
    end
  end

  describe "create_user/1 with %TeamUser{}" do
    test "creates a User with copied identity fields, fresh credentials, and an empty home team" do
      expect_post_insert_user_side_effects()
      team_user = insert(:team_user)

      assert {:ok, user} = Users.create_user(team_user)
      assert user.email == String.downcase(team_user.email)
      assert user.provider == team_user.provider
      assert user.provider_uid == team_user.provider_uid
      assert user.name == team_user.name
      assert user.image == team_user.image

      assert user.api_key
      assert user.token
      assert user.token != team_user.token

      user = Logflare.Repo.preload(user, :team)
      assert user.team
      assert is_binary(user.team.name) and user.team.name != ""
    end

    test "returns {:error, changeset} when a User with the same email already exists" do
      team_user = insert(:team_user)
      insert(:user, email: team_user.email)

      assert {:error, %Ecto.Changeset{}} = Users.create_user(team_user)
    end

    test "rejects a team user whose email domain is not allowed for signups" do
      put_signup_allowed_domains(["supabase.com"])
      team_user = insert(:team_user, email: "member@example.com")

      assert {:error, :signup_domain_not_allowed} = Users.create_user(team_user)
      refute Users.get_by(email: "member@example.com")
    end
  end

  describe "get_by_email/1" do
    test "ignores upper and lower case", %{user: %{id: user_id} = user} do
      assert %User{id: ^user_id} = Users.get_by_email(String.upcase(user.email))
      assert %User{id: ^user_id} = Users.get_by_email(String.downcase(user.email))
    end

    test "returns nil for an unknown or missing email" do
      assert Users.get_by_email("unknown@example.com") == nil
      assert Users.get_by_email(nil) == nil
    end
  end

  describe "insert_or_update_user/1" do
    test "finds an existing user when the case of the email differs", %{user: user} do
      params = %{
        provider: "github",
        email: String.upcase(user.email),
        provider_uid: Ecto.UUID.generate(),
        token: user.token
      }

      assert {:ok_found_user, updated} = Users.insert_or_update_user(params)
      assert updated.id == user.id
    end

    test "if user exists with provider_uid, updates it", %{user: u1} do
      name = TestUtils.random_string()

      params = %{
        name: name,
        provider: u1.provider,
        email: u1.email,
        provider_uid: u1.provider_uid,
        token: u1.token
      }

      {:ok_found_user, user} = Users.insert_or_update_user(params)
      assert user.name == name
      assert user.id == u1.id
    end

    test "if provider_uid does not exist but user exists, search by email and update", %{user: u1} do
      name = TestUtils.random_string()

      params = %{
        name: name,
        provider: "email",
        email: u1.email,
        provider_uid: Ecto.UUID.generate(),
        token: u1.token
      }

      {:ok_found_user, user} = Users.insert_or_update_user(params)
      assert user.name == name
      assert user.id == u1.id
    end

    test "if no user exists with given email or provider_uid creates a new one with given params" do
      expect_post_insert_user_side_effects()

      params = %{
        name: TestUtils.random_string(),
        provider: "email",
        email: TestUtils.random_string(),
        provider_uid: Ecto.UUID.generate(),
        token: Ecto.UUID.generate()
      }

      assert {:ok, _user} = Users.insert_or_update_user(params)
    end

    test "rejects a new user whose email domain is not allowed for signups" do
      put_signup_allowed_domains(["supabase.com"])

      params = %{
        name: TestUtils.random_string(),
        provider: "email",
        email: "new@example.com",
        provider_uid: Ecto.UUID.generate(),
        token: Ecto.UUID.generate()
      }

      assert {:error, :signup_domain_not_allowed} = Users.insert_or_update_user(params)
      refute Users.get_by(email: "new@example.com")
    end

    test "creates a new user whose email domain is allowed for signups" do
      expect_post_insert_user_side_effects()
      put_signup_allowed_domains(["supabase.com"])

      params = %{
        name: TestUtils.random_string(),
        provider: "email",
        email: "new@supabase.com",
        provider_uid: Ecto.UUID.generate(),
        token: Ecto.UUID.generate()
      }

      assert {:ok, %{email: "new@supabase.com"}} = Users.insert_or_update_user(params)
    end

    test "lets an existing user sign in from a domain that is not allowed for signups" do
      put_signup_allowed_domains(["supabase.com"])
      user = insert(:user, email: "existing@example.com", provider_uid: Ecto.UUID.generate())

      params = %{
        name: TestUtils.random_string(),
        provider: "email",
        email: user.email,
        provider_uid: user.provider_uid,
        token: Ecto.UUID.generate()
      }

      assert {:ok_found_user, _user} = Users.insert_or_update_user(params)
    end

    test "rejects an identity from another provider with a colliding provider_uid" do
      put_signup_allowed_domains(["supabase.com"])

      user =
        insert(:user, email: "existing@example.com", provider: "google", provider_uid: "1234567")

      params = %{
        name: TestUtils.random_string(),
        provider: "github",
        email: "outsider@example.com",
        provider_uid: "1234567",
        token: Ecto.UUID.generate()
      }

      assert {:error, :signup_domain_not_allowed} = Users.insert_or_update_user(params)

      assert %{email: "existing@example.com", provider: "google"} =
               Users.get_by(id: user.id)
    end

    test "if there are missing params, returns the error changeset" do
      params = %{
        name: TestUtils.random_string(),
        provider: "email",
        token: Ecto.UUID.generate()
      }

      assert {:error, "Missing email or provider_uid"} = Users.insert_or_update_user(params)
    end
  end

  describe "User.parse_bigquery_additional_projects/1" do
    test "returns empty list for nil" do
      user = %User{bigquery_additional_projects: nil}
      assert [] = User.parse_bigquery_additional_projects(user)
    end

    test "parses comma-separated project IDs" do
      user = %User{bigquery_additional_projects: "proj-a,proj-b,proj-c"}
      assert ["proj-a", "proj-b", "proj-c"] = User.parse_bigquery_additional_projects(user)
    end

    test "trims whitespace around project IDs" do
      user = %User{bigquery_additional_projects: " proj-a , proj-b "}
      assert ["proj-a", "proj-b"] = User.parse_bigquery_additional_projects(user)
    end

    test "filters empty entries from extra commas or whitespace" do
      user = %User{bigquery_additional_projects: "proj-a,,  ,proj-b"}
      assert ["proj-a", "proj-b"] = User.parse_bigquery_additional_projects(user)
    end
  end

  describe "User.user_allowed_changeset/2 bigquery_project_id" do
    test "refuses the shared Logflare project without creating a dataset", %{user: user} do
      reject(BigQuery, :create_dataset, 4)

      changeset = User.user_allowed_changeset(user, %{bigquery_project_id: User.bq_project_id()})

      assert {"must be a Google Cloud project you own", _} =
               changeset.errors[:bigquery_project_id]

      changeset =
        User.user_allowed_changeset(user, %{
          bigquery_project_id: "my-own-project",
          bigquery_dataset_id: "not-a-dataset-id"
        })

      assert {"must contain only letters, numbers, and underscores", _} =
               changeset.errors[:bigquery_dataset_id]
    end

    test "refuses the shared Logflare project named by its project number" do
      user = insert(:user)
      project_number = Application.get_env(:logflare, Logflare.Google)[:project_number]
      reject(BigQuery, :create_dataset, 4)

      changeset = User.user_allowed_changeset(user, %{bigquery_project_id: project_number})

      assert {"must be a Google Cloud project you own", _} =
               changeset.errors[:bigquery_project_id]
    end

    test "refuses the shared Logflare project ID written with different case or spacing" do
      user = insert(:user)
      reject(BigQuery, :create_dataset, 4)

      variant = " " <> String.upcase(User.bq_project_id()) <> " "
      changeset = User.user_allowed_changeset(user, %{bigquery_project_id: variant})

      assert {"must be a Google Cloud project you own", _} =
               changeset.errors[:bigquery_project_id]
    end

    test "creates the dataset in another project", %{user: user} do
      expect(BigQuery, :create_dataset, 1, fn _user_id, _dataset_id, _location, project_id ->
        assert project_id == "my-own-project"
        {:ok, %{}}
      end)

      changeset = User.user_allowed_changeset(user, %{bigquery_project_id: "my-own-project"})
      refute Keyword.has_key?(changeset.errors, :bigquery_project_id)
    end

    test "accepts an existing dataset labeled for the account", %{user: user} do
      stub_existing_dataset(%{"logflare_account" => Integer.to_string(user.id)})

      changeset =
        User.user_allowed_changeset(user, %{
          bigquery_project_id: "my-own-project",
          bigquery_dataset_id: "existing_dataset"
        })

      assert changeset.valid?
    end

    test "refuses an existing dataset labeled for another account", %{user: user} do
      stub_existing_dataset(%{"logflare_account" => Integer.to_string(user.id + 1)})

      changeset =
        User.user_allowed_changeset(user, %{
          bigquery_project_id: "my-own-project",
          bigquery_dataset_id: "existing_dataset"
        })

      assert {message, _} = changeset.errors[:bigquery_dataset_id]
      assert message =~ "add the label logflare_account=#{user.id}"
    end

    test "refuses an existing dataset without an account label", %{user: user} do
      stub_existing_dataset(nil)

      changeset =
        User.user_allowed_changeset(user, %{
          bigquery_project_id: "my-own-project",
          bigquery_dataset_id: "existing_dataset"
        })

      assert {message, _} = changeset.errors[:bigquery_dataset_id]
      assert message =~ "add the label logflare_account=#{user.id}"
    end

    test "uses the stored dataset name when only the project changes" do
      user =
        insert(:user, bigquery_project_id: "first-project", bigquery_dataset_id: "my_dataset")

      expect(BigQuery, :create_dataset, 1, fn _user_id, dataset_id, _location, project_id ->
        assert {dataset_id, project_id} == {"my_dataset", "second-project"}
        {:ok, %{}}
      end)

      changeset = User.user_allowed_changeset(user, %{bigquery_project_id: "second-project"})

      assert changeset.valid?
    end

    test "checks a new dataset name in the account's current project" do
      user = insert(:user, bigquery_project_id: "my-own-project", bigquery_dataset_id: "first")

      expect(BigQuery, :create_dataset, 1, fn _user_id, dataset_id, _location, project_id ->
        assert {dataset_id, project_id} == {"second", "my-own-project"}
        {:ok, %{}}
      end)

      changeset = User.user_allowed_changeset(user, %{bigquery_dataset_id: "second"})

      assert changeset.valid?
    end

    test "keeps the stored dataset location when only the dataset name changes" do
      user =
        insert(:user,
          bigquery_project_id: "my-own-project",
          bigquery_dataset_id: "first",
          bigquery_dataset_location: "EU"
        )

      expect(BigQuery, :create_dataset, 1, fn _user_id, "second", location, _project_id ->
        assert location == "EU"
        {:ok, %{}}
      end)

      changeset = User.user_allowed_changeset(user, %{bigquery_dataset_id: "second"})

      assert changeset.valid?
    end

    test "keeps the stored dataset location when only the project changes" do
      user =
        insert(:user,
          bigquery_project_id: "first-project",
          bigquery_dataset_id: "my_dataset",
          bigquery_dataset_location: "EU"
        )

      expect(BigQuery, :create_dataset, 1, fn _user_id, _dataset_id, location, "second-project" ->
        assert location == "EU"
        {:ok, %{}}
      end)

      changeset = User.user_allowed_changeset(user, %{bigquery_project_id: "second-project"})

      assert changeset.valid?
    end

    test "uses a newly submitted dataset location" do
      user = insert(:user, bigquery_project_id: "my-own-project", bigquery_dataset_location: "EU")

      expect(BigQuery, :create_dataset, 1, fn _user_id, "second", location, _project_id ->
        assert location == "US"
        {:ok, %{}}
      end)

      changeset =
        User.user_allowed_changeset(user, %{
          bigquery_dataset_id: "second",
          bigquery_dataset_location: "US"
        })

      assert changeset.valid?
    end

    test "leaves BigQuery alone when other settings change" do
      user = insert(:user, bigquery_project_id: "my-own-project", bigquery_dataset_id: "first")
      reject(BigQuery, :create_dataset, 4)

      changeset = User.user_allowed_changeset(user, %{name: "New name"})

      assert changeset.valid?
    end
  end

  defp stub_existing_dataset(labels) do
    expect(BigQuery, :create_dataset, 1, fn _user_id, _dataset_id, _location, _project_id ->
      {:error, %Tesla.Env{status: 409}}
    end)

    expect(Datasets, :bigquery_datasets_get, 1, fn _conn, "my-own-project", "existing_dataset" ->
      {:ok, %Dataset{labels: labels}}
    end)
  end

  describe "User.user_allowed_changeset/2 bigquery_dataset_id" do
    test "rejects a custom dataset name on the shared project" do
      user = insert(:user)

      changeset =
        User.user_allowed_changeset(user, %{bigquery_dataset_id: "custom_dataset"})

      refute changeset.valid?

      assert {"can only be customized with your own BigQuery project", _} =
               changeset.errors[:bigquery_dataset_id]
    end

    test "accepts the account's own generated dataset name on the shared project" do
      user = insert(:user)

      changeset =
        User.user_allowed_changeset(user, %{
          bigquery_dataset_id: User.generate_bq_dataset_id(user.id)
        })

      refute Keyword.has_key?(changeset.errors, :bigquery_dataset_id)
    end

    test "clears a stored custom dataset name when the account's own project is removed" do
      user =
        insert(:user,
          bigquery_project_id: "my-own-project",
          bigquery_dataset_id: "custom_dataset"
        )

      reject(BigQuery, :create_dataset, 4)

      changeset = User.user_allowed_changeset(user, %{bigquery_project_id: nil})

      assert changeset.valid?
      assert Ecto.Changeset.fetch_change(changeset, :bigquery_dataset_id) == {:ok, nil}
    end

    test "keeps the account's own generated dataset name when its own project is removed" do
      user = insert(:user, bigquery_project_id: "my-own-project")

      user = %{user | bigquery_dataset_id: User.generate_bq_dataset_id(user.id)}

      reject(BigQuery, :create_dataset, 4)

      changeset = User.user_allowed_changeset(user, %{bigquery_project_id: nil})

      assert changeset.valid?
      assert Ecto.Changeset.fetch_change(changeset, :bigquery_dataset_id) == :error
    end

    test "accepts a custom dataset name when the account has its own project" do
      user = insert(:user)

      expect(BigQuery, :create_dataset, 1, fn _user_id, _dataset_id, _location, _project_id ->
        {:ok, %{}}
      end)

      changeset =
        User.user_allowed_changeset(user, %{
          bigquery_project_id: "my-own-project",
          bigquery_dataset_id: "my_custom_dataset"
        })

      refute Keyword.has_key?(changeset.errors, :bigquery_dataset_id)
    end
  end

  describe "User.user_allowed_changeset/2 bigquery_additional_projects" do
    test "accepts bigquery_additional_projects", %{user: user} do
      changeset =
        User.user_allowed_changeset(user, %{bigquery_additional_projects: "proj-a, proj-b"})

      assert changeset.changes[:bigquery_additional_projects] == "proj-a, proj-b"
    end

    test "clears bigquery_additional_projects when set to nil from non-nil value", %{user: user} do
      user = %{user | bigquery_additional_projects: "proj-a"}
      changeset = User.user_allowed_changeset(user, %{bigquery_additional_projects: nil})
      assert changeset.changes[:bigquery_additional_projects] == nil
    end
  end

  defp expect_post_insert_user_side_effects do
    expect(Mailer, :deliver, fn _email -> {:ok, %{}} end)
    expect(BigQueryAdaptor, :update_iam_policy, fn _user -> :ok end)
    expect(BigQueryAdaptor, :patch_dataset_access, fn _user -> {:ok, :patch_attempted} end)

    :ok
  end

  defp put_signup_allowed_domains(domains) do
    previous = Application.fetch_env!(:logflare, :signup_allowed_domains)
    Application.put_env(:logflare, :signup_allowed_domains, domains)
    on_exit(fn -> Application.put_env(:logflare, :signup_allowed_domains, previous) end)
  end
end
