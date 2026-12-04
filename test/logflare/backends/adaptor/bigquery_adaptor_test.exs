defmodule Logflare.Backends.Adaptor.BigQueryAdaptorTest do
  use Logflare.DataCase
  use ExUnitProperties

  import Ecto.Query

  alias Google.Cloud.Bigquery.Storage.V1.AppendRowsRequest.ArrowData
  alias Google.Cloud.Bigquery.Storage.V1.AppendRowsResponse
  alias Google.Cloud.Bigquery.Storage.V1.AppendRowsResponse.AppendResult
  alias Google.Cloud.Bigquery.Storage.V1.RowError
  alias Google.Rpc.Status, as: RpcStatus
  alias GoogleApi.BigQuery.V2.Api.Datasets, as: BqDatasets
  alias GoogleApi.BigQuery.V2.Api.Jobs, as: BqJobs
  alias GoogleApi.BigQuery.V2.Api.Tabledata, as: BqTabledata
  alias GoogleApi.BigQuery.V2.Api.Tables, as: BqTables
  alias GoogleApi.BigQuery.V2.Model
  alias Logflare.Backends.Backend
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Backends.Adaptor.BigQueryAdaptor.GoogleApiClient
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Backends.QueryError
  alias Logflare.Google

  # Characters illegal in a BigQuery dataset identifier: SQL delimiters,
  # identifier-quoting characters, whitespace, and shell metacharacters.
  @injection_chars ~c";`.'\" -/\\#!@$%^&*()+={}[]|<>?,~"

  defp dataset_id_with_injection do
    gen all prefix <- string(:alphanumeric, min_length: 1),
            bad_char <- member_of(@injection_chars),
            suffix <- string(:alphanumeric) do
      prefix <> <<bad_char>> <> suffix
    end
  end

  describe "validate_config/1" do
    test "accepts valid dataset_id and project_id" do
      changeset =
        BigQueryAdaptor.cast_config(%{dataset_id: "my_dataset_1", project_id: "my-project-id"})

      assert BigQueryAdaptor.validate_config(changeset).valid?
    end

    property "rejects dataset_id containing any injection character" do
      check all bad <- dataset_id_with_injection() do
        changeset = BigQueryAdaptor.cast_config(%{dataset_id: bad, project_id: "my-project-id"})
        validated = BigQueryAdaptor.validate_config(changeset)
        refute validated.valid?
        assert Keyword.has_key?(validated.errors, :dataset_id)
      end
    end

    test "rejects project_id with injection characters" do
      for bad <- [
            "evil;drop",
            "evil`proj",
            "UPPERCASE_proj",
            "ab",
            "a" <> String.duplicate("b", 30)
          ] do
        changeset = BigQueryAdaptor.cast_config(%{dataset_id: "valid_dataset", project_id: bad})
        validated = BigQueryAdaptor.validate_config(changeset)
        refute validated.valid?
        assert Keyword.has_key?(validated.errors, :project_id)
      end
    end

    test "allows nil dataset_id and project_id" do
      changeset = BigQueryAdaptor.cast_config(%{})
      assert BigQueryAdaptor.validate_config(changeset).valid?
    end
  end

  describe "test_connection/1" do
    setup tags do
      insert(:plan)
      user = insert(:user)

      source =
        insert(:source,
          user: user,
          bq_storage_write_api: Map.get(tags, :storage_write_api, false)
        )

      backend =
        insert(:backend,
          type: :bigquery,
          user: user,
          sources: [source],
          config: %{project_id: "test-project", dataset_id: "test_dataset"}
        )

      [backend: Backends.get_backend(backend.id), source: source, user: user]
    end

    test "writes one labeled event to the attached source table through REST", %{
      backend: backend,
      source: source
    } do
      Mimic.reject(BqTables, :bigquery_tables_get, 4)
      Mimic.reject(Google.BigQuery, :create_table, 4)
      Mimic.reject(Google.BigQuery, :create_connection_test_table, 4)
      Mimic.reject(GoogleApiClient, :append_rows_no_retry, 3)

      BqTabledata
      |> expect(:bigquery_tabledata_insert_all, fn _conn,
                                                   project_id,
                                                   dataset_id,
                                                   table_name,
                                                   opts ->
        assert project_id == "test-project"
        assert dataset_id == "test_dataset"
        assert table_name == BigQueryAdaptor.format_table_name(source.token)

        assert %Model.TableDataInsertAllRequest{
                 ignoreUnknownValues: true,
                 skipInvalidRows: true,
                 rows: [%Model.TableDataInsertAllRequestRows{} = row]
               } = opts[:body]

        assert row.insertId == row.json["id"]
        assert is_binary(row.insertId)
        assert %DateTime{} = row.json["timestamp"]

        assert row.json["event_message"] ==
                 "Logflare BigQuery connection test. No action required."

        {:ok, %Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      assert :ok = BigQueryAdaptor.test_connection(backend)
    end

    @tag storage_write_api: true
    test "uses the selected source's gRPC transport and checks acceptance", %{
      backend: backend,
      source: source
    } do
      Mimic.reject(Google.BigQuery, :stream_batch!, 2)
      Mimic.reject(Google.BigQuery, :create_connection_test_table, 4)

      accepted = {:ok, %AppendRowsResponse{response: {:append_result, %AppendResult{}}}}
      row_rejected = {:ok, %AppendRowsResponse{row_errors: [%RowError{message: "bad row"}]}}
      request_rejected = {:ok, %AppendRowsResponse{response: {:error, %RpcStatus{}}}}
      table = BigQueryAdaptor.format_table_name(source.token)

      for {result, expected} <- [
            {{:ok, [accepted]}, :ok},
            {{:ok, [row_rejected]}, {:error, :insert_error}},
            {{:ok, [request_rejected]}, {:error, :insert_error}},
            {{:ok, []}, {:error, :unknown_error}},
            {{:ok, [accepted, accepted]}, {:error, :unknown_error}},
            {{:ok, [{:ok, %AppendRowsResponse{}}]}, {:error, :unknown_error}},
            {{:ok, [{:error, "stream unavailable"}]}, {:error, :connection_error}},
            {{:error, :not_connected}, {:error, :connection_error}}
          ] do
        expect(GoogleApiClient, :append_rows_no_retry, fn
          {:arrow, [%ArrowData{rows: rows, writer_schema: schema}]}, context, ^table ->
            assert context == [project_id: "test-project", dataset_id: "test_dataset"]
            assert byte_size(rows.serialized_record_batch) > 0
            assert byte_size(schema.serialized_schema) > 0
            result
        end)

        assert BigQueryAdaptor.test_connection(backend) == expected
      end
    end

    @tag storage_write_api: true
    test "requires one Arrow batch before opening the gRPC stream", %{backend: backend} do
      Mimic.reject(Google.BigQuery, :stream_batch!, 2)
      Mimic.reject(GoogleApiClient, :append_rows_no_retry, 3)

      for rows <- [[], [%ArrowData{}, %ArrowData{}]] do
        expect(GoogleApiClient, :encode_arrow_data, fn _ -> rows end)
        assert {:error, :unknown_error} = BigQueryAdaptor.test_connection(backend)
      end
    end

    @tag storage_write_api: true
    test "times out a stalled gRPC append and terminates its linked response process", %{
      backend: backend
    } do
      test_pid = self()

      Mimic.reject(Google.BigQuery, :stream_batch!, 2)

      expect(GoogleApiClient, :append_rows_no_retry, fn _arrow, _context, _table ->
        {:ok, response_pid} = Task.start_link(fn -> Process.sleep(:infinity) end)
        send(test_pid, {:response_pid, response_pid})
        {:ok, Stream.map([:stalled], fn _ -> Process.sleep(:infinity) end)}
      end)

      assert {:error, :connection_error} = BigQueryAdaptor.test_connection(backend)
      assert_received {:response_pid, response_pid}
      monitor = Process.monitor(response_pid)
      assert_receive {:DOWN, ^monitor, :process, ^response_pid, _reason}, 1_000
    end

    test "uses a rule source when no source is attached directly", %{user: user} do
      source = insert(:source, user: user)

      backend =
        insert(:backend,
          type: :bigquery,
          user: user,
          config: %{project_id: "rule-project", dataset_id: "rule_dataset"}
        )

      insert(:rule, backend: backend, source: source)

      Mimic.reject(Google.BigQuery, :create_connection_test_table, 4)

      Google.BigQuery
      |> expect(:stream_batch!, fn context, [_row] ->
        assert context == %{
                 bigquery_project_id: "rule-project",
                 bigquery_dataset_id: "rule_dataset",
                 source_token: source.token
               }

        {:ok, %Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      assert :ok = BigQueryAdaptor.test_connection(Backends.get_backend(backend.id))
    end

    test "prefers a direct source over an older rule source", %{user: user} do
      rule_source = insert(:source, user: user)
      direct_source = insert(:source, user: user)

      backend =
        insert(:backend,
          type: :bigquery,
          user: user,
          sources: [direct_source],
          config: %{project_id: "test-project", dataset_id: "test_dataset"}
        )

      insert(:rule, backend: backend, source: rule_source)

      Google.BigQuery
      |> expect(:stream_batch!, fn %{source_token: source_token}, [_row] ->
        assert source_token == direct_source.token
        {:ok, %Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      assert rule_source.id < direct_source.id
      assert :ok = BigQueryAdaptor.test_connection(Backends.get_backend(backend.id))
    end

    test "selects the oldest directly attached source deterministically", %{user: user} do
      first_source = insert(:source, user: user)
      second_source = insert(:source, user: user)

      backend =
        insert(:backend,
          type: :bigquery,
          user: user,
          sources: [second_source, first_source],
          config: %{project_id: "test-project", dataset_id: "test_dataset"}
        )

      Google.BigQuery
      |> expect(:stream_batch!, fn %{source_token: source_token}, [_row] ->
        assert source_token == first_source.token
        {:ok, %Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      assert first_source.id < second_source.id
      assert :ok = BigQueryAdaptor.test_connection(Backends.get_backend(backend.id))
    end

    test "writes to a new expiring table on each attempt without an eligible source", %{
      user: user
    } do
      backend =
        insert(:backend,
          type: :bigquery,
          user: user,
          config: %{project_id: "test-project", dataset_id: "test_dataset"}
        )

      Mimic.reject(GoogleApiClient, :append_rows_no_retry, 3)

      expect(BqDatasets, :bigquery_datasets_get, 2, fn _conn,
                                                       "test-project",
                                                       "test_dataset",
                                                       opts ->
        assert opts[:fields] == "labels"
        {:ok, %Model.Dataset{labels: %{"logflare_account" => Integer.to_string(user.id)}}}
      end)

      backend = Backends.get_backend(backend.id)

      table_ids =
        for {insert_errors, expected} <- [
              {[], :ok},
              {[%{index: 0}], {:error, :insert_error}}
            ] do
          expect(BqTables, :bigquery_tables_insert, fn _conn, project_id, dataset_id, opts ->
            assert project_id == "test-project"
            assert dataset_id == "test_dataset"

            assert %Model.Table{
                     expirationTime: expiration,
                     schema: %Model.TableSchema{fields: fields},
                     tableReference: %Model.TableReference{
                       projectId: ^project_id,
                       datasetId: ^dataset_id,
                       tableId: table_id
                     }
                   } = table = opts[:body]

            assert table_id =~ ~r/\Alogflare_connection_test_[a-z0-9_]+\z/
            assert {expires_at, ""} = Integer.parse(expiration)
            now = System.system_time(:millisecond)
            assert expires_at in (now + to_timeout(minute: 59))..(now + to_timeout(hour: 1))
            assert Enum.sort(Enum.map(fields, & &1.name)) == ["event_message", "id", "timestamp"]

            send(self(), {:created_table, table_id})
            {:ok, table}
          end)

          expect(BqTabledata, :bigquery_tabledata_insert_all, fn _conn,
                                                                 "test-project",
                                                                 "test_dataset",
                                                                 table_id,
                                                                 opts ->
            assert_received {:created_table, ^table_id}
            assert [row] = opts[:body].rows

            assert row.json["event_message"] ==
                     "Logflare BigQuery connection test. No action required."

            assert row.insertId == row.json["id"]
            send(self(), {:wrote_to_table, table_id})
            {:ok, %Model.TableDataInsertAllResponse{insertErrors: insert_errors}}
          end)

          assert BigQueryAdaptor.test_connection(backend) == expected
          assert_received {:wrote_to_table, table_id}
          table_id
        end

      assert [first, second] = table_ids
      assert first != second
    end

    test "does not write when creating the temporary table fails", %{user: user} do
      backend =
        insert(:backend,
          type: :bigquery,
          user: user,
          config: %{project_id: "test-project", dataset_id: "test_dataset"}
        )

      expect(BqDatasets, :bigquery_datasets_get, fn _conn,
                                                    "test-project",
                                                    "test_dataset",
                                                    _opts ->
        {:ok, %Model.Dataset{labels: %{"logflare_account" => Integer.to_string(user.id)}}}
      end)

      expect(BqTables, :bigquery_tables_insert, fn _conn, "test-project", "test_dataset", _opts ->
        {:error, %Tesla.Env{status: 403, body: %{"error" => "forbidden"}}}
      end)

      Mimic.reject(BqTabledata, :bigquery_tabledata_insert_all, 5)

      assert {:error, :table_creation_error} =
               BigQueryAdaptor.test_connection(Backends.get_backend(backend.id))
    end

    test "does not create or write a temporary table without matching dataset ownership", %{
      user: user
    } do
      other_user = insert(:user)

      backend =
        insert(:backend,
          type: :bigquery,
          user: user,
          config: %{project_id: "test-project", dataset_id: "test_dataset"}
        )

      backend = Backends.get_backend(backend.id)

      Mimic.reject(BqTables, :bigquery_tables_insert, 4)
      Mimic.reject(BqTabledata, :bigquery_tabledata_insert_all, 5)

      for dataset <- [
            %Model.Dataset{},
            %Model.Dataset{labels: %{}},
            %Model.Dataset{labels: %{"logflare_account" => Integer.to_string(other_user.id)}},
            %{}
          ] do
        expect(BqDatasets, :bigquery_datasets_get, fn _conn,
                                                      "test-project",
                                                      "test_dataset",
                                                      _opts ->
          {:ok, dataset}
        end)

        assert {:error, :dataset_not_owned} = BigQueryAdaptor.test_connection(backend)
      end
    end

    test "retries when the newly created table is not visible to REST yet", %{user: user} do
      backend =
        insert(:backend,
          type: :bigquery,
          user: user,
          config: %{project_id: "test-project", dataset_id: "test_dataset"}
        )

      expect(Google.BigQuery, :create_connection_test_table, fn user_id, _, _, table_id ->
        assert user_id == user.id
        send(self(), {:created_table, table_id})
        {:ok, %Model.Table{}}
      end)

      expect(Google.BigQuery, :stream_batch!, fn %{table_id: table_id}, [row] ->
        assert_received {:created_table, ^table_id}
        send(self(), {:first_write, table_id, row})
        {:error, %Tesla.Env{status: 404}}
      end)

      expect(Google.BigQuery, :stream_batch!, fn %{table_id: table_id}, [row] ->
        assert_received {:first_write, ^table_id, ^row}
        {:ok, %Model.TableDataInsertAllResponse{insertErrors: []}}
      end)

      assert :ok = BigQueryAdaptor.test_connection(Backends.get_backend(backend.id))
    end

    test "ignores source associations owned by another user", %{user: user} do
      other_user = insert(:user)
      direct_source = insert(:source, user: other_user)
      rule_source = insert(:source, user: other_user)

      backend =
        insert(:backend,
          type: :bigquery,
          user: user,
          sources: [direct_source],
          config: %{project_id: "test-project", dataset_id: "test_dataset"}
        )

      insert(:rule, backend: backend, source: rule_source)

      expect(Google.BigQuery, :create_connection_test_table, fn user_id,
                                                                "test-project",
                                                                "test_dataset",
                                                                table_id ->
        assert user_id == user.id
        assert table_id =~ "logflare_connection_test_"
        send(self(), {:created_table, table_id})
        {:ok, %Model.Table{}}
      end)

      expect(Google.BigQuery, :stream_batch!, fn
        %{
          bigquery_project_id: "test-project",
          bigquery_dataset_id: "test_dataset",
          table_id: table_id
        },
        [_row] ->
          assert_received {:created_table, ^table_id}
          {:ok, %Model.TableDataInsertAllResponse{insertErrors: nil}}
      end)

      assert :ok = BigQueryAdaptor.test_connection(Backends.get_backend(backend.id))
    end

    test "normalizes REST insert responses to atom reasons", %{backend: backend} do
      responses = [
        {{:ok, %Model.TableDataInsertAllResponse{insertErrors: []}}, :ok},
        {{:ok, %Model.TableDataInsertAllResponse{insertErrors: [%{index: 0}]}}, :insert_error},
        {{:error, %Tesla.Env{status: 404, body: %{"error" => "not found"}}}, :http_client_error},
        {{:error, %Tesla.Env{status: 403, body: %{"error" => "forbidden"}}}, :http_client_error},
        {{:error, %Tesla.Env{status: 503, body: %{"error" => "unavailable"}}},
         :http_server_error},
        {{:error, :timeout}, :connection_error},
        {{:error, :unexpected}, :unknown_error},
        {:ok, :unknown_error},
        {{:ok, :unexpected}, :unknown_error}
      ]

      for {response, expected_reason} <- responses do
        Google.BigQuery
        |> expect(:stream_batch!, fn _context, [_row] -> response end)

        expected = if expected_reason == :ok, do: :ok, else: {:error, expected_reason}
        assert BigQueryAdaptor.test_connection(backend) == expected
      end
    end

    test "rejects incomplete configuration without making a request", %{backend: backend} do
      Mimic.reject(BqTables, :bigquery_tables_get, 4)
      Mimic.reject(Google.BigQuery, :create_table, 4)
      Mimic.reject(Google.BigQuery, :create_connection_test_table, 4)
      Mimic.reject(Google.BigQuery, :stream_batch!, 2)

      for {config, reason} <- [
            {nil, :invalid_config},
            {%{}, :invalid_project_id},
            {%{project_id: "", dataset_id: "test_dataset"}, :invalid_project_id},
            {%{project_id: 123, dataset_id: "test_dataset"}, :invalid_project_id},
            {%{project_id: "test-project"}, :invalid_dataset_id},
            {%{project_id: "test-project", dataset_id: nil}, :invalid_dataset_id},
            {%{project_id: "test-project", dataset_id: ""}, :invalid_dataset_id}
          ] do
        assert {:error, ^reason} = BigQueryAdaptor.test_connection(%{backend | config: config})
      end

      assert {:error, :invalid_config} = BigQueryAdaptor.test_connection(%{backend | id: nil})

      assert {:error, :invalid_config} =
               BigQueryAdaptor.test_connection(%{backend | user_id: nil})
    end

    test "logs the HTTP status without logging the provider response body", %{backend: backend} do
      expect(Google.BigQuery, :stream_batch!, fn _context, [_row] ->
        {:error, %Tesla.Env{status: 403, body: %{"error" => "private provider message"}}}
      end)

      log =
        ExUnit.CaptureLog.capture_log(
          [format: "$metadata$message", metadata: [:http_status, :error_string]],
          fn -> assert {:error, :http_client_error} = BigQueryAdaptor.test_connection(backend) end
        )

      assert log =~ "http_status=403"
      refute log =~ "private provider message"
    end
  end

  describe "ecto_to_sql/2" do
    test "converts Ecto query to BigQuery SQL format" do
      query =
        from("test_table")
        |> select([t], %{id: t.id, value: t.value})
        |> where([t], t.id > ^1)

      {:ok, {sql, params}} = BigQueryAdaptor.ecto_to_sql(query, [])

      assert is_binary(sql)
      assert is_list(params)

      # Should convert PostgreSQL quoted identifiers to BigQuery format
      refute sql =~ ~r/"[\w\.]+"/

      # Should convert PostgreSQL parameters ($1) to BigQuery question marks (?)
      assert sql =~ "?"
      refute sql =~ "$1"

      # Should contain basic query structure
      assert sql =~ "SELECT"
      assert sql =~ "FROM test_table"
      assert sql =~ "WHERE"
      assert sql =~ "t0.id >"

      # Parameters should be in BigQuery format
      assert length(params) == 1
      [param | _] = params
      assert %GoogleApi.BigQuery.V2.Model.QueryParameter{} = param
      assert is_binary(param.parameterType.type)
      assert param.parameterValue.value == 1
    end

    test "converts complex query with joins and aggregates" do
      query =
        from(t in "test_table", as: :base)
        |> join(:left, [base: t], f in fragment("UNNEST(?)", t.metadata), as: :metadata, on: true)
        |> select([base: t, metadata: f], %{
          timestamp: t.timestamp,
          count: count(f.level)
        })
        |> where([base: t], t.timestamp > ^DateTime.utc_now())
        |> group_by([base: t], t.timestamp)

      {:ok, {sql, params}} = BigQueryAdaptor.ecto_to_sql(query, [])

      assert is_binary(sql)
      assert is_list(params)

      # Should handle complex SQL structures
      assert sql =~ "UNNEST"
      assert sql =~ "count"
      assert sql =~ "GROUP BY"
      assert sql =~ "LEFT"

      # Should convert datetime parameter
      assert length(params) == 1
      [param | _] = params
      assert %GoogleApi.BigQuery.V2.Model.QueryParameter{} = param
      assert param.parameterType.type == "STRING"
      assert is_binary(param.parameterValue.value)
    end

    test "handles query with no parameters" do
      query =
        from("test_table")
        |> select([t], %{id: t.id, value: t.value})
        |> where([t], t.id > 0)

      {:ok, {sql, params}} = BigQueryAdaptor.ecto_to_sql(query, [])

      assert is_binary(sql)
      assert params == []
      assert sql =~ "WHERE (t0.id > 0)"
    end

    test "handles query conversion errors gracefully" do
      # Create an invalid query that should fail conversion
      invalid_query = %Ecto.Query{from: nil}

      assert {:error, _reason} = BigQueryAdaptor.ecto_to_sql(invalid_query, [])
    end

    test "converts subqueries correctly" do
      query = from("some-table") |> select([:id])
      {:ok, {sql, _params}} = BigQueryAdaptor.ecto_to_sql(query, [])
      assert sql == "SELECT s0.id FROM some-table AS s0", "table is unquoted"

      subquery1 = from(t in "some-table", select: %{id: t.id, name: t.name})
      subquery2 = from(s in subquery(subquery1), select: %{count: fragment("COUNT(*)")})

      query =
        from(main in "some-table",
          join: sub in subquery(subquery2),
          on: true,
          select: [main.id, sub.count]
        )

      {:ok, {sql, _params}} = BigQueryAdaptor.ecto_to_sql(query, [])

      expected_sql =
        "SELECT s0.id, s1.count FROM some-table AS s0 INNER JOIN (SELECT COUNT(*) AS count FROM (SELECT sss0.id AS id, sss0.name AS name FROM some-table AS sss0) AS ss0) AS s1 ON TRUE"

      assert sql == expected_sql
    end
  end

  describe "execute_query/3 with Ecto queries" do
    setup do
      insert(:plan, name: "Free", type: "standard")
      user = insert(:user, bigquery_dataset_id: "test_dataset")

      stub(BqJobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([%{"event_message" => "test message", "value" => "123"}])}
      end)

      [user: user]
    end

    test "execute_query handles Ecto queries with project/dataset/user_id identifier", %{
      user: user
    } do
      query =
        from("test_table")
        |> select([t], %{id: t.id, value: t.value})
        |> where([t], t.id > ^1)

      result =
        BigQueryAdaptor.execute_query(
          {user.bigquery_project_id || "test-project", user.bigquery_dataset_id, user.id},
          query,
          []
        )

      assert {:ok,
              %QueryResult{
                rows: [%{"event_message" => "test message", "value" => "123"}],
                total_rows: 1
              }} =
               result
    end

    test "execute_query handles Ecto queries with Backend struct identifier", %{user: user} do
      backend = %Backend{
        user_id: user.id,
        config: %{project_id: "test-project", dataset_id: "test-dataset"}
      }

      query = from("test_table") |> select([t], t.value)
      result = BigQueryAdaptor.execute_query(backend, query, [])

      assert {:ok,
              %QueryResult{
                rows: [%{"event_message" => "test message", "value" => "123"}],
                total_rows: 1
              }} =
               result
    end

    test "execute_query translates errors to QueryError", %{user: user} do
      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:error,
         TestUtils.gen_bq_error("Unrecognized name: notthere at [1:8]",
           reason: "invalidQuery"
         )}
      end)

      project_id = user.bigquery_project_id || "test-project"

      assert {:error,
              %QueryError{
                kind: :invalid_query,
                backend: Logflare.Backends.Adaptor.BigQueryAdaptor,
                description: nil,
                raw_error: %{
                  "message" => "Unrecognized name: notthere at [1:8]",
                  "reason" => "invalidQuery"
                }
              }} =
               BigQueryAdaptor.execute_query(
                 {project_id, user.bigquery_dataset_id, user.id},
                 {"select notthere", []},
                 []
               )
    end

    test "execute_query normalizes bytes billed limit errors", %{user: user} do
      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:error,
         TestUtils.gen_bq_error(
           "Query exceeded limit for bytes billed: 2000000000. 20004857600 or higher required.",
           reason: "billingTierLimitExceeded"
         )}
      end)

      assert {:error,
              %QueryError{
                kind: :backend_error,
                backend: Logflare.Backends.Adaptor.BigQueryAdaptor,
                description: nil,
                raw_error: %{
                  "message" =>
                    "Query exceeded limit for bytes billed: 2000000000. 20004857600 or higher required.",
                  "reason" => "billingTierLimitExceeded"
                }
              }} =
               BigQueryAdaptor.execute_query(
                 {user.bigquery_project_id || "test-project", user.bigquery_dataset_id, user.id},
                 {"select count(*) from logs", []},
                 []
               )
    end

    test "execute_query normalizes transport timeout errors", %{user: user} do
      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:error, :timeout}
      end)

      assert {:error,
              %QueryError{
                kind: :connection_error,
                backend: Logflare.Backends.Adaptor.BigQueryAdaptor,
                description: nil,
                raw_error: :timeout
              }} =
               BigQueryAdaptor.execute_query(
                 {user.bigquery_project_id || "test-project", user.bigquery_dataset_id, user.id},
                 {"select count(*) from logs", []},
                 []
               )
    end

    test "execute_query normalizes job timeout errors", %{user: user} do
      message = "Job execution was cancelled: Job timed out"

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:error,
         TestUtils.gen_bq_error(message,
           code: 499,
           status: "CANCELLED",
           errors: [%{"domain" => "global", "message" => message, "reason" => "stopped"}]
         )}
      end)

      assert {:error,
              %QueryError{
                kind: :timeout,
                backend: Logflare.Backends.Adaptor.BigQueryAdaptor,
                description: nil,
                raw_error: %{"message" => ^message, "status" => "CANCELLED"}
              }} =
               BigQueryAdaptor.execute_query(
                 {user.bigquery_project_id || "test-project", user.bigquery_dataset_id, user.id},
                 {"select count(*) from logs", []},
                 query_type: :search
               )
    end

    test "execute_query only treats job timeouts as timeouts for searches", %{user: user} do
      message = "Job execution was cancelled: Job timed out"

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:error,
         TestUtils.gen_bq_error(message,
           code: 499,
           status: "CANCELLED",
           errors: [%{"domain" => "global", "message" => message, "reason" => "stopped"}]
         )}
      end)

      for query_opts <- [[query_type: :endpoint], [query_type: :alert], []] do
        assert {:error, %QueryError{kind: :backend_error}} =
                 BigQueryAdaptor.execute_query(
                   {user.bigquery_project_id || "test-project", user.bigquery_dataset_id,
                    user.id},
                   {"select count(*) from logs", []},
                   query_opts
                 )
      end
    end

    test "execute_query normalizes timeout reason errors", %{user: user} do
      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:error, TestUtils.gen_bq_error("Operation timeout exceeded", reason: "timeout")}
      end)

      assert {:error, %QueryError{kind: :timeout}} =
               BigQueryAdaptor.execute_query(
                 {user.bigquery_project_id || "test-project", user.bigquery_dataset_id, user.id},
                 {"select count(*) from logs", []},
                 query_type: :search
               )
    end

    test "execute_query does not treat cancelled jobs as timeouts", %{user: user} do
      message = "Job execution was cancelled: User requested cancellation"

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:error,
         TestUtils.gen_bq_error(message,
           code: 499,
           status: "CANCELLED",
           errors: [%{"domain" => "global", "message" => message, "reason" => "stopped"}]
         )}
      end)

      assert {:error, %QueryError{kind: :backend_error}} =
               BigQueryAdaptor.execute_query(
                 {user.bigquery_project_id || "test-project", user.bigquery_dataset_id, user.id},
                 {"select count(*) from logs", []},
                 query_type: :search
               )
    end

    test "execute_query maps non-invalid BigQuery reasons as backend errors", %{user: user} do
      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:error, TestUtils.gen_bq_error("backend unavailable", reason: "backendError")}
      end)

      assert {:error,
              %QueryError{
                kind: :backend_error,
                backend: Logflare.Backends.Adaptor.BigQueryAdaptor,
                description: nil,
                raw_error: %{
                  "message" => "backend unavailable",
                  "reason" => "backendError"
                }
              }} =
               BigQueryAdaptor.execute_query(
                 {user.bigquery_project_id || "test-project", user.bigquery_dataset_id, user.id},
                 {"select count(*) from logs", []},
                 []
               )
    end
  end

  describe "build_base_query_opts reservation" do
    setup do
      insert(:plan, name: "Free", type: "standard")
      pid = self()

      user =
        insert(:user,
          bigquery_dataset_id: "test_dataset",
          bigquery_reservation_search: "projects/p/locations/l/reservations/search"
        )

      stub(BqJobs, :bigquery_jobs_query, fn _conn, _proj_id, opts ->
        send(pid, {:reservation, opts[:body].reservation})
        {:ok, TestUtils.gen_bq_response()}
      end)

      [user: user]
    end

    test "explicit :reservation in opts overrides query_type-based reservation", %{user: user} do
      override = "projects/p/locations/l/reservations/override"

      BigQueryAdaptor.execute_query(
        {user.bigquery_project_id || "test-project", user.bigquery_dataset_id, user.id},
        {"select 1", []},
        query_type: :search,
        reservation: override
      )

      assert_received {:reservation, ^override}
    end

    test "falls back to query_type-based reservation when :reservation is nil", %{user: user} do
      BigQueryAdaptor.execute_query(
        {user.bigquery_project_id || "test-project", user.bigquery_dataset_id, user.id},
        {"select 1", []},
        query_type: :search
      )

      assert_received {:reservation, "projects/p/locations/l/reservations/search"}
    end

    test "reservation is nil when query_type is not :search or :alerts and no override", %{
      user: user
    } do
      BigQueryAdaptor.execute_query(
        {user.bigquery_project_id || "test-project", user.bigquery_dataset_id, user.id},
        {"select 1", []},
        []
      )

      assert_received {:reservation, nil}
    end
  end

  describe "search query timeouts" do
    setup do
      insert(:plan, name: "Free", type: "standard")
      pid = self()

      stub(BqJobs, :bigquery_jobs_query, fn _conn, _proj_id, opts ->
        send(pid, {:timeouts, opts[:body].jobTimeoutMs, opts[:body].timeoutMs})
        {:ok, TestUtils.gen_bq_response()}
      end)

      :ok
    end

    test "uses a 60s timeout for :search queries with a custom reservation" do
      user =
        insert(:user,
          bigquery_dataset_id: "test_dataset",
          bigquery_reservation_search: "projects/p/locations/l/reservations/search"
        )

      BigQueryAdaptor.execute_query(
        {"test-project", user.bigquery_dataset_id, user.id},
        {"select 1", []},
        query_type: :search
      )

      assert_received {:timeouts, 60_000, 60_000}
    end

    test "uses a 60s timeout for :search queries" do
      user = insert(:user, bigquery_dataset_id: "test_dataset")

      BigQueryAdaptor.execute_query(
        {"test-project", user.bigquery_dataset_id, user.id},
        {"select 1", []},
        query_type: :search
      )

      assert_received {:timeouts, 60_000, 60_000}
    end

    test "keeps the default timeout for non-seareh queries" do
      user_with_reservation =
        insert(:user,
          bigquery_dataset_id: "test_dataset",
          bigquery_reservation_alerts: "projects/p/locations/l/reservations/alerts"
        )

      BigQueryAdaptor.execute_query(
        {"test-project", user_with_reservation.bigquery_dataset_id, user_with_reservation.id},
        {"select 1", []},
        query_type: :alerts
      )

      assert_received {:timeouts, 25_000, 25_000}
    end

    test "uses a 60s timeout for :search queries with an explicit reservation override" do
      user = insert(:user, bigquery_dataset_id: "test_dataset")

      BigQueryAdaptor.execute_query(
        {"test-project", user.bigquery_dataset_id, user.id},
        {"select 1", []},
        query_type: :search,
        reservation: "projects/p/locations/l/reservations/override"
      )

      assert_received {:timeouts, 60_000, 60_000}
    end

    test "uses a 60s timeout for :endpoint queries with a custom reservation" do
      user = insert(:user, bigquery_dataset_id: "test_dataset")

      BigQueryAdaptor.execute_query(
        {"test-project", user.bigquery_dataset_id, user.id},
        {"select 1", []},
        query_type: :endpoint,
        reservation: "projects/p/locations/l/reservations/endpoint"
      )

      assert_received {:timeouts, 60_000, 60_000}
    end

    test "keeps the default timeout for :endpoint queries without a reservation" do
      user = insert(:user, bigquery_dataset_id: "test_dataset")

      BigQueryAdaptor.execute_query(
        {"test-project", user.bigquery_dataset_id, user.id},
        {"select 1", []},
        query_type: :endpoint
      )

      assert_received {:timeouts, 25_000, 25_000}
    end
  end

  describe "sanitize_config_for_display/1" do
    test "preserves project_id and dataset_id" do
      config = %{project_id: "my-project", dataset_id: "my_dataset"}

      assert config == BigQueryAdaptor.sanitize_config_for_display(config)
    end
  end
end
