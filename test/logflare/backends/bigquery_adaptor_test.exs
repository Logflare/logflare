defmodule Logflare.Backends.BigQueryAdaptorTest do
  alias Explorer.DataFrame
  use Logflare.DataCase
  use ExUnitProperties

  alias Google.Cloud.Bigquery.Storage.V1.AppendRowsRequest.ArrowData
  alias Google.Cloud.Bigquery.Storage.V1.ArrowRecordBatch
  alias Google.Cloud.Bigquery.Storage.V1.ArrowSchema
  alias Logflare.Backends
  alias Logflare.Backends.SourceSup
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Google.BigQuery.GCPConfig
  alias Logflare.SystemMetrics.AllLogsLogged
  alias GoogleApi.CloudResourceManager.V1.Model

  setup do
    start_supervised!(AllLogsLogged)
    insert(:plan)
    :ok
  end

  describe "default bigquery backend" do
    test "can ingest into source without creating a BQ backend" do
      user = insert(:user)
      source = insert(:source, user: user)
      start_supervised!({SourceSup, source})
      log_event = build(:log_event, source: source)
      pid = self()

      Logflare.Google.BigQuery
      |> expect(:stream_batch!, fn _, _ ->
        send(pid, :streamed)
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      assert {:ok, 1} = Backends.ingest_logs([log_event], source)

      TestUtils.retry_assert(fn ->
        assert_receive :streamed, 2500
      end)

      assert_buffers_empty(source.id)
    end

    test "does not use LF managed BQ if legacy user BQ config is set" do
      user = insert(:user, bigquery_project_id: "some-project", bigquery_dataset_id: "some-id")
      source = insert(:source, user: user)
      start_supervised!({SourceSup, source})
      log_event = build(:log_event, source: source)

      pid = self()

      Logflare.Google.BigQuery
      |> stub(:stream_batch!, fn arg, _ ->
        if arg.source_id == source.id do
          assert arg.bigquery_project_id == "some-project"
          assert arg.bigquery_dataset_id == "some-id"
          send(pid, :ok)
        end

        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      assert {:ok, 1} = Backends.ingest_logs([log_event], source)

      TestUtils.retry_assert(fn ->
        assert_receive :ok, 2500
      end)

      assert_buffers_empty(source.id)
    end

    test "can query with parameters" do
      user = insert(:user)
      backend = Backends.get_default_backend(user)

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _connection, _project_id, opts ->
        assert opts[:body].parameterMode == "NAMED"
        value = opts[:body].queryParameters |> hd() |> get_in([:parameterValue, :value])

        {:ok, TestUtils.gen_bq_response([%{"test" => value}])}
      end)

      assert {:ok, %QueryResult{rows: [%{"test" => "input_data"}]}} =
               BigQueryAdaptor.execute_query(
                 backend,
                 {"SELECT @test", ["test"], %{"test" => "input_data"}},
                 []
               )
    end

    test "can query with no parameters" do
      user = insert(:user)
      backend = Backends.get_default_backend(user)

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _connection, _project_id, opts ->
        assert opts[:body].parameterMode == "NAMED"
        assert opts[:body].queryParameters |> length() == 0

        {:ok, TestUtils.gen_bq_response([%{"test" => "1"}])}
      end)

      assert {:ok, %QueryResult{rows: [%{"test" => "1"}]}} =
               BigQueryAdaptor.execute_query(backend, "SELECT 1", [])
    end
  end

  describe "custom bigquery backend" do
    setup do
      config = %{
        project_id: "some-project",
        dataset_id: "some-dataset"
      }

      source = insert(:source, user: insert(:user))

      backend =
        insert(:backend,
          type: :bigquery,
          sources: [source],
          config: config
        )

      start_supervised!({SourceSup, source})

      {:ok, source: source, backend: backend}
    end

    test "plain ingest", %{source: source, backend: backend} do
      log_event = build(:log_event, source: source)
      pid = self()
      project_id = backend.config.project_id
      source_id = source.id

      Logflare.Google.BigQuery
      |> stub(:stream_batch!, fn context, _ ->
        send(pid, {:streamed, context.source_id, context.bigquery_project_id})
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      assert {:ok, _} = Backends.ingest_logs([log_event], source)

      assert_receive {:streamed, ^source_id, ^project_id}, to_timeout(second: 5)
      assert_buffers_empty(source.id, backend.id)
    end

    test "update table", %{source: source} do
      log_event = build(:log_event, source: source, test: "data")
      pid = self()

      Logflare.Google.BigQuery
      |> stub(:stream_batch!, fn _, _ ->
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      GoogleApi.BigQuery.V2.Api.Tables
      |> stub(:bigquery_tables_patch, fn _conn,
                                         _project_id,
                                         _dataset_id,
                                         _table_name,
                                         [body: _body] ->
        send(pid, :patched)
        {:ok, %{}}
      end)

      Logflare.Mailer
      |> stub(:deliver, fn _ -> :ok end)

      assert {:ok, _} = Backends.ingest_logs([log_event], source)

      # Allow for the 1 second producer poll, 1.5 second batch timeout, and CI scheduling delays.
      assert_receive :patched, to_timeout(second: 5)
      assert_buffers_empty(source.id)
    end

    test "bug: invalid json encode update table", %{
      source: source,
      backend: backend
    } do
      source_id = source.id
      backend_id = backend.id
      log_event = build(:log_event, source: source, test: <<97, 98, 99, 222, 126, 199, 31, 89>>)
      pid = self()
      ref = make_ref()

      Logflare.Google.BigQuery
      |> stub(:stream_batch!, fn _, _ ->
        send(pid, ref)
        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      GoogleApi.BigQuery.V2.Api.Tables
      |> stub(:bigquery_tables_patch, fn _conn,
                                         _project_id,
                                         _dataset_id,
                                         _table_name,
                                         [body: _body] ->
        {:ok, %{}}
      end)

      Logflare.Mailer
      |> stub(:deliver, fn _ -> :ok end)

      assert {:ok, _} = Backends.ingest_logs([log_event], source)

      assert {:ok, %{len: 1}} = Backends.cache_local_buffer_lens(source_id, nil)
      assert {:ok, %{len: 1}} = Backends.cache_local_buffer_lens(source_id, backend_id)

      TestUtils.retry_assert(fn ->
        assert_receive ^ref
      end)

      assert_buffers_empty(source_id, backend_id)
    end
  end

  describe "default bigquery backend - storage write api" do
    test "can ingest into source without creating a BQ backend" do
      # The client call precedes batch completion; subscribe to its final acknowledgement.
      telemetry_event = [:logflare, :backends, :pipeline, :ack]
      telemetry_ref = :telemetry_test.attach_event_handlers(self(), [telemetry_event])
      on_exit(fn -> :telemetry.detach(telemetry_ref) end)

      user = insert(:user)
      source = insert(:source, user: user, bq_storage_write_api: true)
      start_supervised!({SourceSup, source})
      log_event = build(:log_event, source: source)
      pid = self()

      Logflare.Backends.Adaptor.BigQueryAdaptor.GoogleApiClient
      |> expect(:append_rows, fn arrow_data, _context, _table_id ->
        # Forward the payload unchanged so assertions inspect what ingestion actually produced.
        send(pid, {:streamed, arrow_data})
        :ok
      end)

      assert {:ok, 1} = Backends.ingest_logs([log_event], source)

      # Check the Arrow payload shape and require non-empty schema and record-batch bytes.
      assert_receive {:streamed, {:arrow, [%ArrowData{} = arrow_data]}}, to_timeout(second: 5)
      assert %ArrowSchema{serialized_schema: schema} = arrow_data.writer_schema
      assert %ArrowRecordBatch{serialized_record_batch: batch} = arrow_data.rows
      assert byte_size(schema) > 0
      assert byte_size(batch) > 0

      # Wait for successful completion before test cleanup removes mocks and fixtures.
      assert_receive {^telemetry_event, ^telemetry_ref, %{successful: 1, failed: 0}, %{}},
                     to_timeout(second: 5)

      assert_buffers_empty(source.id)
    end

    test "can ingest logs with different schemas" do
      user = insert(:user)
      source = insert(:source, user: user, bq_storage_write_api: true)
      start_supervised!({SourceSup, source})
      log_event = build(:log_event, source: source)

      log_event_body_updated =
        Map.put(log_event.body, "new_field", %{"new" => "value"})

      log_event = Map.put(log_event, :body, log_event_body_updated)

      log_event_2 = build(:log_event, source: source)

      pid = self()

      Google.Cloud.Bigquery.Storage.V1.BigQueryWrite.Stub
      |> stub(:append_rows, fn _channel ->
        {:ok, %GRPC.Client.Stream{}}
      end)

      Logflare.Networking.GrpcPool
      |> stub(:get_channel, fn _name ->
        {:ok, %GRPC.Channel{}}
      end)

      GRPC.Stub
      |> stub(:send_request, fn stream, _request ->
        {:ok, stream}
      end)
      |> stub(:end_stream, fn stream ->
        {:ok, stream}
      end)
      |> stub(:recv, fn _stream ->
        send(pid, :streamed)

        {:ok, []}
      end)

      assert {:ok, 2} = Backends.ingest_logs([log_event, log_event_2], source)

      TestUtils.retry_assert(fn ->
        assert_receive :streamed, 2500
      end)
    end

    test "does not use LF managed BQ if legacy user BQ config is set" do
      user = insert(:user, bigquery_project_id: "some-project", bigquery_dataset_id: "some-id")
      source = insert(:source, user: user)
      start_supervised!({SourceSup, source})
      log_event = build(:log_event, source: source)

      pid = self()

      Logflare.Google.BigQuery
      |> stub(:stream_batch!, fn arg, _ ->
        if arg.source_id == source.id do
          assert arg.bigquery_project_id == "some-project"
          assert arg.bigquery_dataset_id == "some-id"
          send(pid, :ok)
        end

        {:ok, %GoogleApi.BigQuery.V2.Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      assert {:ok, 1} = Backends.ingest_logs([log_event], source)

      TestUtils.retry_assert(fn ->
        assert_receive :ok, 2500
      end)

      assert_buffers_empty(source.id)
    end
  end

  defp assert_buffers_empty(source_id, backend_id \\ nil) do
    TestUtils.retry_assert(fn ->
      assert {:ok, %{len: 0}} = Backends.cache_local_buffer_lens(source_id)

      if backend_id do
        assert {:ok, %{len: 0}} = Backends.cache_local_buffer_lens(source_id, backend_id)
      end
    end)
  end

  describe "bq storage api benchmark" do
    @describetag :benchmark

    setup do
      start_supervised!(BencheeAsync.Reporter)

      Google.Cloud.Bigquery.Storage.V1.BigQueryWrite.Stub
      |> stub(:append_rows, fn _channel ->
        {:ok, %GRPC.Client.Stream{}}
      end)

      GRPC.Stub
      |> stub(:connect, fn _url, _keywords ->
        {:ok, %GRPC.Channel{}}
      end)
      |> stub(:send_request, fn stream, _request ->
        BencheeAsync.Reporter.record()
        {:ok, stream}
      end)
      |> stub(:end_stream, fn stream ->
        {:ok, stream}
      end)
      |> stub(:recv, fn _stream ->
        {:ok, []}
      end)

      user = insert(:user)
      source = insert(:source, user: user, bq_storage_write_api: true)

      start_supervised!({SourceSup, source})

      [source: source]
    end

    test "ipc encoding", %{source: source} do
      batch_1 = [build(:log_event, source: source)]

      Benchee.run(
        %{
          "arrow-rs" => fn ->
            {_, _} =
              batch_1
              |> Enum.map(&BigQueryAdaptor.log_event_to_df_struct(&1))
              |> BigQueryAdaptor.normalize_df_struct_fields()
              |> Jason.encode!()
              |> String.slice(1..-2//1)
              |> String.replace("},{", "}\n{")
              |> BigQueryAdaptor.ArrowIPC.get_ipc_bytes()
          end,
          "Explorer" => fn ->
            df =
              batch_1
              |> Enum.map(&BigQueryAdaptor.log_event_to_df_struct(&1))
              |> BigQueryAdaptor.normalize_df_struct_fields()
              |> DataFrame.new()

            {:ok, _arrow_schema} = DataFrame.dump_ipc_schema(df)
            {:ok, _batch_msgs} = DataFrame.dump_ipc_record_batch(df)
          end
        },
        formatters: [{Benchee.Formatters.Console, extended_statistics: true}],
        profile_after: :tprof
      )
    end

    test "defaults", %{source: source} do
      # NOTE: It's important for us to create unique records
      # if we use the same message it get's serialized into a single msg
      # making this benchmark useless
      batch_1 = [build(:log_event, source: source)]

      batch_10 =
        for _i <- 1..10 do
          build(:log_event, source: source)
        end

      batch_100 =
        for _i <- 1..100 do
          build(:log_event, source: source)
        end

      batch_250 =
        for _i <- 1..250 do
          build(:log_event, source: source)
        end

      batch_500 =
        for _i <- 1..500 do
          build(:log_event, source: source)
        end

      BencheeAsync.run(
        %{
          "batch-1" => fn ->
            Backends.ingest_logs(batch_1, source)
          end,
          "batch-10" => fn ->
            Backends.ingest_logs(batch_10, source)
          end,
          "batch-100" => fn ->
            Backends.ingest_logs(batch_100, source)
          end,
          "batch-250" => fn ->
            Backends.ingest_logs(batch_250, source)
          end,
          "batch-500" => fn ->
            Backends.ingest_logs(batch_500, source)
          end
        },
        time: 3,
        warmup: 1,
        formatters: [{Benchee.Formatters.Console, extended_statistics: true}]
      )
    end
  end

  describe "goth_child_spec/2 impersonation" do
    setup do
      key = :public_key.generate_key({:rsa, 2048, 65_537})
      pem = :public_key.pem_encode([:public_key.pem_entry_encode(:RSAPrivateKey, key)])

      json =
        Jason.encode!(%{
          "private_key" => pem,
          "client_email" => "caller@p.iam.gserviceaccount.com",
          "token_uri" => "https://oauth2.googleapis.com/token"
        })

      %{json: json}
    end

    defp fake_http_client(test_pid) do
      fn opts ->
        send(test_pid, {:http_request, opts})

        body =
          if String.contains?(opts[:url], "generateAccessToken") do
            Jason.encode!(%{
              "accessToken" => "impersonated_token",
              "expireTime" => DateTime.to_iso8601(DateTime.add(DateTime.utc_now(), 3600))
            })
          else
            Jason.encode!(%{
              "access_token" => "caller_token",
              "expires_in" => 3600,
              "token_type" => "Bearer"
            })
          end

        {:ok, %{status: 200, headers: [], body: body}}
      end
    end

    test "impersonate_service_account exchanges the caller token for an impersonated token", %{
      json: json
    } do
      target = "managed@p.iam.gserviceaccount.com"
      {Goth, opts} = BigQueryAdaptor.goth_child_spec(json, target)

      assert {:ok, token} =
               Goth.Token.fetch(%{
                 source: Keyword.fetch!(opts, :source),
                 http_client: {fake_http_client(self()), []}
               })

      assert token.token == "impersonated_token"
      assert_receive {:http_request, oauth}
      assert oauth[:url] =~ "/oauth2/"
      assert_receive {:http_request, iam}

      assert iam[:url] ==
               "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/#{target}:generateAccessToken"

      assert {"authorization", "Bearer caller_token"} in Enum.map(iam[:headers], fn {k, v} ->
               {String.downcase(k), v}
             end)
    end

    test "without an impersonation target only the caller token is fetched", %{json: json} do
      {Goth, opts} = BigQueryAdaptor.goth_child_spec(json)

      assert {:ok, token} =
               Goth.Token.fetch(%{
                 source: Keyword.fetch!(opts, :source),
                 http_client: {fake_http_client(self()), []}
               })

      assert token.token == "caller_token"
      assert_receive {:http_request, _}
      refute_receive {:http_request, _}
    end
  end

  describe "managed service accounts" do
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

      :ok
    end

    test "create_managed_service_accounts/0" do
      ref = self()
      # Mock IAM API calls for listing existing service accounts
      expect(GoogleApi.IAM.V1.Api.Projects, :iam_projects_service_accounts_list, fn
        _conn, "projects/" <> _project_id, _opts ->
          {:ok, %{accounts: [], nextPageToken: nil}}
      end)

      # Mock IAM API calls for creating new service accounts
      expect(GoogleApi.IAM.V1.Api.Projects, :iam_projects_service_accounts_create, 2, fn
        _conn, "projects/" <> project_id, opts ->
          # Assert the body has the correct account ID
          assert %{accountId: account_id} = opts[:body]
          assert account_id =~ ~r/logflare-managed-\d+/
          send(ref, {:created, account_id})

          {:ok,
           %GoogleApi.IAM.V1.Model.ServiceAccount{
             email: "#{account_id}@#{project_id}.iam.gserviceaccount.com"
           }}
      end)

      assert {:ok, [_, _]} = BigQueryAdaptor.create_managed_service_accounts()

      assert_receive {:created, "logflare-managed-0"}, 1000
      assert_receive {:created, "logflare-managed-1"}, 1000
    end

    test "update_iam_policy/0" do
      pid = self()
      # Mock IAM API calls for listing existing service accounts
      expect(GoogleApi.IAM.V1.Api.Projects, :iam_projects_service_accounts_list, fn
        _conn, "projects/" <> _project_id, _opts ->
          {:ok,
           %{
             accounts: [
               %GoogleApi.IAM.V1.Model.ServiceAccount{
                 email: "logflare-managed-0@some-project.iam.gserviceaccount.com",
                 name:
                   "projects/some-project/serviceAccounts/logflare-managed-0@some-project.iam.gserviceaccount.com"
               }
             ],
             nextPageToken: nil
           }}
      end)

      expect(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_set_iam_policy,
        fn _conn, _project_number, [body: body] ->
          send(pid, body.policy.bindings)
          {:ok, ""}
        end
      )

      BigQueryAdaptor.update_iam_policy()

      assert_received [_ | _] = bindings

      assert Enum.any?(bindings, fn binding ->
               Enum.any?(binding.members, fn member ->
                 member =~ "logflare-managed-"
               end)
             end)
    end

    test "managed_service_account_indexes/0 lists each pool index" do
      assert BigQueryAdaptor.managed_service_account_indexes() == [0, 1]
    end

    test "managed_service_account_emails/0 lists each pool account email in index order" do
      project_id = GCPConfig.default_project_id()

      assert BigQueryAdaptor.managed_service_account_emails() == [
               "logflare-managed-0@#{project_id}.iam.gserviceaccount.com",
               "logflare-managed-1@#{project_id}.iam.gserviceaccount.com"
             ]
    end

    test "selected_managed_service_accounts/1 ignores accounts that are not in the pool" do
      [_email_0, email_1] = BigQueryAdaptor.managed_service_account_emails()

      user =
        build(:user,
          bigquery_managed_service_accounts: [
            email_1,
            "logflare-managed-9@other-project.iam.gserviceaccount.com"
          ]
        )

      assert BigQueryAdaptor.selected_managed_service_accounts(user) == [{email_1, 1}]
    end

    test "update_iam_policy/1 does not change the IAM policy of an opted-out BYOB project" do
      pid = self()

      user =
        insert(:user,
          bigquery_project_id: "customer-project",
          bigquery_additional_projects: "extra-project",
          bigquery_enable_managed_service_accounts: true,
          bigquery_manage_access: false
        )

      stub(GoogleApi.IAM.V1.Api.Projects, :iam_projects_service_accounts_list, fn
        _conn, "projects/" <> _project_id, _opts -> {:ok, %{accounts: [], nextPageToken: nil}}
      end)

      reject(
        &GoogleApi.CloudResourceManager.V1.Api.Projects.cloudresourcemanager_projects_get_iam_policy/3
      )

      expect(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_set_iam_policy,
        fn _conn, project_number, [body: _body] ->
          send(pid, {:set_policy, project_number})
          {:ok, ""}
        end
      )

      BigQueryAdaptor.update_iam_policy(user)

      project_number = Application.get_env(:logflare, Logflare.Google)[:project_number]
      assert_received {:set_policy, ^project_number}
      refute_received {:set_policy, _project}
    end

    test "update_iam_policy/1 appends managed service accounts when Logflare manages access" do
      pid = self()

      user =
        insert(:user,
          bigquery_project_id: "customer-project",
          bigquery_enable_managed_service_accounts: true
        )

      stub(GoogleApi.IAM.V1.Api.Projects, :iam_projects_service_accounts_list, fn
        _conn, "projects/" <> _project_id, _opts -> {:ok, %{accounts: [], nextPageToken: nil}}
      end)

      stub(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_get_iam_policy,
        fn _conn, _project_id, [body: _body] -> {:ok, %Model.Policy{bindings: []}} end
      )

      stub(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_set_iam_policy,
        fn _conn, project_id, [body: body] ->
          send(pid, {:set_policy, project_id})
          {:ok, body.policy}
        end
      )

      BigQueryAdaptor.update_iam_policy(user)

      assert_received {:set_policy, "customer-project"}
    end

    test "get_conn/1 routes an opted-out account only through its selected accounts" do
      pid = self()
      [_email_0, email_1] = BigQueryAdaptor.managed_service_account_emails()

      stub(Goth, :fetch, fn name ->
        send(pid, name)
        {:ok, %Goth.Token{token: "auth-token"}}
      end)

      user =
        insert(:user,
          bigquery_project_id: "customer-project",
          bigquery_enable_managed_service_accounts: true,
          bigquery_manage_access: false,
          bigquery_managed_service_accounts: [email_1]
        )

      for _i <- 1..10 do
        Task.async(fn -> BigQueryAdaptor.get_conn({:query, user}) end)
        |> Task.await()
      end

      for _i <- 1..10 do
        assert_receive {Logflare.GothQuery, 1, _partition}
      end

      refute_received {Logflare.GothQuery, 0, _partition}
    end

    test "get_conn/1 uses the main account for an opted-out account with no selection" do
      pid = self()

      stub(Goth, :fetch, fn name ->
        send(pid, name)
        {:ok, %Goth.Token{token: "auth-token"}}
      end)

      user =
        insert(:user,
          bigquery_project_id: "customer-project",
          bigquery_enable_managed_service_accounts: true,
          bigquery_manage_access: false,
          bigquery_managed_service_accounts: [
            "logflare-managed-9@other-project.iam.gserviceaccount.com"
          ]
        )

      BigQueryAdaptor.get_conn({:query, user})
      assert_receive {Logflare.Goth, _partition}
    end

    test "get_conn/1 acts as the managed service account at a pool index" do
      pid = self()

      stub(Goth, :fetch, fn name ->
        send(pid, name)
        {:ok, %Goth.Token{token: "auth-token"}}
      end)

      BigQueryAdaptor.get_conn({:managed_service_account, 1})
      assert_receive {Logflare.GothQuery, 1, _partition}
    end
  end

  describe "managed service accounts is disabled" do
    setup do
      original_pool_size =
        Application.get_env(:logflare, :bigquery_backend_adaptor)[
          :managed_service_account_pool_size
        ]

      Application.put_env(:logflare, :bigquery_backend_adaptor,
        managed_service_account_pool_size: 0
      )

      on_exit(fn ->
        Application.put_env(:logflare, :bigquery_backend_adaptor,
          managed_service_account_pool_size: original_pool_size
        )
      end)

      :ok
    end

    test "create_managed_service_accounts/0 should not provision service accounts" do
      reject(&GoogleApi.IAM.V1.Api.Projects.iam_projects_service_accounts_list/3)
      reject(&GoogleApi.IAM.V1.Api.Projects.iam_projects_service_accounts_create/3)

      assert {:ok, []} = BigQueryAdaptor.create_managed_service_accounts()
      assert BigQueryAdaptor.managed_service_accounts_enabled?() == false
    end

    test "update_iam_policy/0 should not update iam policy with service accounts" do
      pid = self()
      reject(&GoogleApi.IAM.V1.Api.Projects.iam_projects_service_accounts_list/3)
      reject(&GoogleApi.IAM.V1.Api.Projects.iam_projects_service_accounts_create/3)

      expect(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_set_iam_policy,
        fn _conn, _project_number, [body: body] ->
          send(pid, body.policy.bindings)
          {:ok, ""}
        end
      )

      BigQueryAdaptor.update_iam_policy()

      assert_received [_ | _] = bindings

      refute Enum.any?(bindings, fn binding ->
               Enum.any?(binding.members, fn member ->
                 member =~ "logflare-managed-"
               end)
             end)
    end
  end

  test "fetch iam policy for a given user" do
    user = insert(:user, bigquery_project_id: "my-project")

    expect(
      GoogleApi.CloudResourceManager.V1.Api.Projects,
      :cloudresourcemanager_projects_get_iam_policy,
      fn _, _project_id, [body: _body] ->
        policy = %Model.Policy{
          bindings: [
            %Model.Binding{members: ["user:original@user.com"], role: "roles/bigquery.jobUser"}
          ]
        }

        {:ok, policy}
      end
    )

    assert {:ok, policy} = BigQueryAdaptor.get_iam_policy(user)
    assert policy.bindings |> length() > 0
  end

  describe "fetch and update iam policy" do
    setup do
      original_pool_size =
        Application.get_env(:logflare, :bigquery_backend_adaptor)[
          :managed_service_account_pool_size
        ]

      Application.put_env(:logflare, :bigquery_backend_adaptor,
        managed_service_account_pool_size: 5
      )

      on_exit(fn ->
        Application.put_env(:logflare, :bigquery_backend_adaptor,
          managed_service_account_pool_size: original_pool_size
        )
      end)

      :ok
    end

    test "append_managed_sa_to_iam_policy/1 should update iam policy if it is missing managed service accounts" do
      user =
        insert(:user,
          bigquery_enable_managed_service_accounts: true,
          bigquery_project_id: "my-project"
        )

      expect(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_get_iam_policy,
        fn _, _project_id, [body: _body] ->
          policy = %Model.Policy{
            bindings: [
              %Model.Binding{members: ["user:original@user.com"], role: "roles/bigquery.jobUser"}
            ]
          }

          {:ok, policy}
        end
      )

      expect(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_set_iam_policy,
        fn _, _project_id, [body: body] ->
          {:ok, body.policy}
        end
      )

      expect(GoogleApi.IAM.V1.Api.Projects, :iam_projects_service_accounts_list, fn
        _conn, "projects/" <> _project_id, _opts ->
          {:ok,
           %{
             accounts: [
               %GoogleApi.IAM.V1.Model.ServiceAccount{
                 email: "logflare-managed-0@some-project.iam.gserviceaccount.com",
                 name:
                   "projects/some-project/serviceAccounts/logflare-managed-0@some-project.iam.gserviceaccount.com"
               }
             ],
             nextPageToken: nil
           }}
      end)

      assert {:ok, %Model.Policy{bindings: bindings}} =
               BigQueryAdaptor.append_managed_sa_to_iam_policy(user)

      members = Enum.flat_map(bindings, & &1.members)

      assert Enum.any?(members, fn member ->
               String.contains?(member, "user:original@user.com")
             end)

      assert Enum.any?(members, fn member ->
               String.contains?(member, "logflare-managed-")
             end)
    end

    test "append_managed_sa_to_iam_policy/1 should not update iam policy if it is missing managed service accounts" do
      user =
        insert(:user,
          bigquery_enable_managed_service_accounts: false,
          bigquery_project_id: "my-project"
        )

      reject(
        &GoogleApi.CloudResourceManager.V1.Api.Projects.cloudresourcemanager_projects_get_iam_policy/3
      )

      reject(
        &GoogleApi.CloudResourceManager.V1.Api.Projects.cloudresourcemanager_projects_set_iam_policy/3
      )

      assert {:error, :managed_service_accounts_disabled} =
               BigQueryAdaptor.append_managed_sa_to_iam_policy(user)
    end

    test "append_managed_sa_to_iam_policy/1 should not update iam policy if user does not have a project id" do
      user =
        insert(:user, bigquery_enable_managed_service_accounts: true, bigquery_project_id: nil)

      reject(
        &GoogleApi.CloudResourceManager.V1.Api.Projects.cloudresourcemanager_projects_get_iam_policy/3
      )

      reject(
        &GoogleApi.CloudResourceManager.V1.Api.Projects.cloudresourcemanager_projects_set_iam_policy/3
      )

      assert {:error, :no_project_id} = BigQueryAdaptor.append_managed_sa_to_iam_policy(user)
    end

    test "byob user should have managed service accounts appended to policy" do
      user =
        insert(:user,
          bigquery_project_id: "my-project",
          bigquery_enable_managed_service_accounts: true
        )

      pid = self()

      expect(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_set_iam_policy,
        fn _, _project_number, [body: body] ->
          send(pid, body.policy.bindings)
          {:ok, ""}
        end
      )

      expect(GoogleApi.IAM.V1.Api.Projects, :iam_projects_service_accounts_list, fn
        _conn, "projects/" <> _project_id, _opts ->
          {:ok,
           %{
             accounts: [
               %GoogleApi.IAM.V1.Model.ServiceAccount{
                 email: "logflare-managed-0@some-project.iam.gserviceaccount.com",
                 name:
                   "projects/some-project/serviceAccounts/logflare-managed-0@some-project.iam.gserviceaccount.com"
               }
             ],
             nextPageToken: nil
           }}
      end)

      policy = %Model.Policy{
        bindings: [
          %Model.Binding{members: ["user:some@user.com"], role: "roles/bigquery.jobUser"}
        ]
      }

      assert {:ok, _policy} =
               BigQueryAdaptor.append_managed_service_accounts(user.bigquery_project_id, policy)

      assert_received [_ | _] = bindings

      members = Enum.flat_map(bindings, & &1.members)

      assert Enum.any?(members, fn member ->
               String.contains?(member, "user:some@user.com")
             end)

      assert Enum.any?(members, fn member ->
               String.contains?(member, "logflare-managed-")
             end)
    end

    test "append_managed_sa_to_all_iam_projects/1 appends managed SAs to primary and additional projects" do
      user =
        insert(:user,
          bigquery_project_id: "primary-project",
          bigquery_enable_managed_service_accounts: true,
          bigquery_additional_projects: "extra-project-1, extra-project-2"
        )

      pid = self()

      # Expect get_iam_policy called 3 times (primary + 2 additional)
      stub(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_get_iam_policy,
        fn _, project_id, [body: _body] ->
          send(pid, {:get_policy, project_id})

          {:ok,
           %Model.Policy{
             bindings: [
               %Model.Binding{members: ["user:original@user.com"], role: "roles/bigquery.jobUser"}
             ]
           }}
        end
      )

      stub(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_set_iam_policy,
        fn _, project_id, [body: body] ->
          send(pid, {:set_policy, project_id})
          {:ok, body.policy}
        end
      )

      stub(GoogleApi.IAM.V1.Api.Projects, :iam_projects_service_accounts_list, fn
        _conn, "projects/" <> _project_id, _opts ->
          {:ok,
           %{
             accounts: [
               %GoogleApi.IAM.V1.Model.ServiceAccount{
                 email: "logflare-managed-0@some-project.iam.gserviceaccount.com",
                 name:
                   "projects/some-project/serviceAccounts/logflare-managed-0@some-project.iam.gserviceaccount.com"
               }
             ],
             nextPageToken: nil
           }}
      end)

      result = BigQueryAdaptor.append_managed_sa_to_all_iam_projects(user)

      assert {:ok, _} = result.primary

      additional_project_ids =
        result.additional |> Enum.map(fn {project_id, _} -> project_id end)

      assert "extra-project-1" in additional_project_ids
      assert "extra-project-2" in additional_project_ids

      assert Enum.all?(result.additional, fn {_, res} -> match?({:ok, _}, res) end)

      # verify set_iam_policy was called for all three projects
      assert_receive {:set_policy, "primary-project"}
      assert_receive {:set_policy, "extra-project-1"}
      assert_receive {:set_policy, "extra-project-2"}
    end

    test "append_managed_sa_to_all_iam_projects/1 with nil additional_projects only calls primary" do
      user =
        insert(:user,
          bigquery_project_id: "primary-project",
          bigquery_enable_managed_service_accounts: true,
          bigquery_additional_projects: nil
        )

      pid = self()

      stub(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_get_iam_policy,
        fn _, _project_id, [body: _body] ->
          {:ok,
           %Model.Policy{
             bindings: []
           }}
        end
      )

      stub(
        GoogleApi.CloudResourceManager.V1.Api.Projects,
        :cloudresourcemanager_projects_set_iam_policy,
        fn _, project_id, [body: body] ->
          send(pid, {:set_policy, project_id})
          {:ok, body.policy}
        end
      )

      stub(GoogleApi.IAM.V1.Api.Projects, :iam_projects_service_accounts_list, fn
        _conn, "projects/" <> _project_id, _opts ->
          {:ok,
           %{
             accounts: [
               %GoogleApi.IAM.V1.Model.ServiceAccount{
                 email: "logflare-managed-0@some-project.iam.gserviceaccount.com",
                 name:
                   "projects/some-project/serviceAccounts/logflare-managed-0@some-project.iam.gserviceaccount.com"
               }
             ],
             nextPageToken: nil
           }}
      end)

      result = BigQueryAdaptor.append_managed_sa_to_all_iam_projects(user)

      assert {:ok, _} = result.primary
      assert [] = result.additional

      assert_receive {:set_policy, "primary-project"}
      refute_receive {:set_policy, _}
    end

    test "append_managed_sa_to_all_iam_projects/1 skips additional projects when managed SAs disabled" do
      user =
        insert(:user,
          bigquery_project_id: "primary-project",
          bigquery_enable_managed_service_accounts: false,
          bigquery_additional_projects: "extra-project-1"
        )

      reject(
        &GoogleApi.CloudResourceManager.V1.Api.Projects.cloudresourcemanager_projects_get_iam_policy/3
      )

      reject(
        &GoogleApi.CloudResourceManager.V1.Api.Projects.cloudresourcemanager_projects_set_iam_policy/3
      )

      result = BigQueryAdaptor.append_managed_sa_to_all_iam_projects(user)

      assert {:error, :managed_service_accounts_disabled} = result.primary

      assert [{"extra-project-1", {:error, :managed_service_accounts_disabled}}] =
               result.additional
    end

    test "gen_utils get_conn/1 when managed sa pool is enabled and user has managed sa enabled" do
      pid = self()

      stub(Goth, :fetch, fn mod ->
        send(pid, mod)
        {:ok, %Goth.Token{token: "auth-token"}}
      end)

      user = insert(:user, bigquery_enable_managed_service_accounts: true)
      BigQueryAdaptor.get_conn({:query, user})
      assert_receive {Logflare.GothQuery, _, _}
    end

    test "gen_utils get_conn/1 when managed sa pool is enabled and user has managed sa disabled" do
      pid = self()

      stub(Goth, :fetch, fn mod ->
        send(pid, mod)
        {:ok, %Goth.Token{token: "auth-token"}}
      end)

      user =
        insert(:user,
          bigquery_project_id: "my-project",
          bigquery_enable_managed_service_accounts: false
        )

      BigQueryAdaptor.get_conn({:query, user})
      assert_receive {Logflare.Goth, _}
    end
  end

  test "gen_utils get_conn/1 when managed sa pool is disable and user has managed sa enabled" do
    pid = self()

    stub(Goth, :fetch, fn mod ->
      send(pid, mod)
      {:ok, %Goth.Token{token: "auth-token"}}
    end)

    user = insert(:user, bigquery_enable_managed_service_accounts: true)
    BigQueryAdaptor.get_conn({:query, user})
    assert_receive {Logflare.Goth, _}
  end

  test "gen_utils get_conn/1 when managed sa pool is disabled  and user has managed sa disabled" do
    pid = self()

    stub(Goth, :fetch, fn mod ->
      send(pid, mod)
      {:ok, %Goth.Token{token: "auth-token"}}
    end)

    user = insert(:user, bigquery_enable_managed_service_accounts: false)
    BigQueryAdaptor.get_conn({:query, user})
    assert_receive {Logflare.Goth, _}
  end
end
