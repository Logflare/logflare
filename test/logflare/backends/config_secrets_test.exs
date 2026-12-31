defmodule Logflare.Backends.ConfigSecretsTest do
  use Logflare.DataCase, async: false

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Backend

  @message "must be entered again when the destination changes"

  # These send data to a host that Logflare builds, or never send the secret itself.
  @fixed_destinations ~w(bigquery datadog google_secops incidentio last9 s3 sentry syslog)a

  @backends [
    {:axiom, %{domain: "api.axiom.co", api_token: "stored", dataset_name: "d"},
     %{domain: "example.com"}, %{api_token: "new"}},
    {:clickhouse,
     %{url: "https://example.com", username: "u", password: "stored", database: "d", port: 8123},
     %{url: "https://example.org"}, %{password: "new"}},
    {:elastic, %{url: "https://example.com", username: "u", password: "stored"},
     %{url: "https://example.org"}, %{password: "new"}},
    {:elastic,
     %{
       transport: "otlp",
       endpoint: "https://example.com",
       headers: %{"authorization" => "stored"}
     }, %{endpoint: "https://example.org"}, %{headers: %{"Authorization" => "new"}}},
    {:loki, %{url: "https://example.com", username: "u", password: "stored"},
     %{url: "https://example.org"}, %{password: "new"}},
    {:loki, %{url: "https://example.com", headers: %{"authorization" => "stored"}},
     %{url: "https://example.org"}, %{headers: %{"authorization" => "new"}}},
    {:otlp, %{endpoint: "https://example.com", headers: %{"authorization" => "stored"}},
     %{endpoint: "https://example.org"}, %{headers: %{"authorization" => "new"}}},
    {:postgres,
     %{hostname: "example.com", username: "u", password: "stored", database: "d", port: 5432},
     %{hostname: "example.org"}, %{password: "new"}},
    {:signoz, %{endpoint: "https://example.com", ingestion_key: "stored"},
     %{endpoint: "https://example.org"}, %{ingestion_key: "new"}},
    {:splunk, %{url: "https://example.com", token: "stored"}, %{url: "https://example.org"},
     %{token: "new"}},
    {:webhook, %{url: "https://example.com", headers: %{"authorization" => "stored"}},
     %{url: "https://example.org"}, %{headers: %{"authorization" => "new"}}}
  ]

  setup do
    insert(:plan)
    stub(Logflare.Utils.SSRF, :safe_resolve, fn _host -> {:ok, {93, 184, 216, 34}} end)

    [user: insert(:user)]
  end

  test "every type says where it sends its secrets" do
    for {type, adaptor} <- Backend.adaptor_mapping() do
      Code.ensure_loaded!(adaptor)

      assert function_exported?(adaptor, :destination_fields, 0) != type in @fixed_destinations,
             "add destination_fields/0 to #{inspect(adaptor)}"
    end
  end

  for {{type, config, destination, secret}, index} <- Enum.with_index(@backends) do
    describe "#{type} backend #{index}" do
      setup %{user: user} do
        [
          backend:
            insert(:backend,
              user: user,
              type: unquote(type),
              config: unquote(Macro.escape(config))
            )
        ]
      end

      test "a new destination needs the secret", %{backend: backend} do
        destination = unquote(Macro.escape(destination))
        secret = unquote(Macro.escape(secret))
        stored = Backends.get_backend(backend.id).config

        assert {:error, changeset} = Backends.update_backend(backend, %{config: destination})

        assert Enum.any?(changeset.errors, fn {_field, {message, _opts}} ->
                 message == @message
               end)

        redacted = backend |> Jason.encode!() |> Jason.decode!() |> Map.fetch!("config")
        config = Map.merge(redacted, Logflare.Utils.stringify_keys(destination))
        assert {:error, _changeset} = Backends.update_backend(backend, %{config: config})

        assert Backends.get_backend(backend.id).config == stored

        assert {:ok, updated} =
                 Backends.update_backend(backend, %{config: Map.merge(destination, secret)})

        assert inspect(updated.config) =~ "new"
        refute inspect(updated.config) =~ "stored"
      end

      test "the stored secret can be entered with a new destination", %{backend: backend} do
        config =
          Map.merge(unquote(Macro.escape(config)), unquote(Macro.escape(destination)))

        assert {:ok, updated} = Backends.update_backend(backend, %{config: config})
        assert inspect(updated.config) =~ "stored"
      end

      test "redacted values keep the stored secret", %{backend: backend} do
        config = backend |> Jason.encode!() |> Jason.decode!() |> Map.fetch!("config")
        refute inspect(config) =~ "stored"

        assert {:ok, updated} =
                 Backends.update_backend(backend, %{"name" => "renamed", "config" => config})

        assert updated.name == "renamed"
        assert inspect(updated.config) =~ "stored"
        refute inspect(updated.config) =~ "REDACTED"
      end

      test "other changes keep the stored secret", %{backend: backend} do
        assert {:ok, updated} = Backends.update_backend(backend, %{description: "changed"})
        assert inspect(updated.config) =~ "stored"
      end
    end
  end

  test "each ClickHouse address is a destination", %{user: user} do
    backend =
      insert(:backend,
        user: user,
        type: :clickhouse,
        config: %{
          url: "https://example.com",
          username: "u",
          password: "stored",
          query_user: "q",
          query_password: "stored too",
          database: "d",
          port: 8123,
          read_only_urls: %{"a" => "https://a.example.com", "b" => "https://b.example.com"},
          default_read_cluster: "a"
        }
      )

    for config <- [
          %{port: 9000},
          %{read_only_urls: %{"a" => "https://a.example.org"}},
          %{async_insert_cluster_url: "https://example.org"}
        ] do
      assert {:error, changeset} = Backends.update_backend(backend, %{config: config})

      assert Keyword.keys(changeset.errors) |> Enum.sort() == [
               :"config.password",
               :"config.query_password"
             ]
    end

    for config <- [
          %{port: "8123", batch_size: 1_000},
          %{read_only_urls: %{"a" => "https://a.example.com"}},
          %{async_insert_cluster_url: "https://example.com"}
        ] do
      assert {:ok, updated} = Backends.update_backend(backend, %{config: config})
      assert updated.config.password == "stored"
    end
  end

  test "a ClickHouse address can change with settings that have their own editor", %{user: user} do
    config = %{
      url: "https://example.com",
      username: "u",
      password: "stored",
      database: "d",
      port: 8123,
      query_class_settings: %{"logs" => %{"max_threads" => 2}},
      read_cluster_overrides: []
    }

    backend = insert(:backend, user: user, type: :clickhouse, config: config)

    assert {:error, changeset} =
             Backends.update_backend(backend, %{config: %{url: "https://example.org"}})

    assert Keyword.keys(changeset.errors) == [:"config.password"]

    assert {:ok, updated} =
             Backends.update_backend(backend, %{
               config: %{url: "https://example.org", password: "new"}
             })

    assert %{url: "https://example.org", password: "new", read_cluster_overrides: []} =
             updated.config

    assert updated.config.query_class_settings == config.query_class_settings
  end

  test "an edited URL needs its password again", %{user: user} do
    for {type, field, url, redacted, entered} <- [
          {:postgres, :url, "postgresql://u:stored@example.com:5432/a",
           "postgresql://u:REDACTED@example.com:5432/b", "postgresql://u:new@example.com:5432/b"},
          {:postgres, :url, "postgresql://u:stored@example.com:5432/a",
           "postgresql://u:REDACTED@example.org:5432/a", "postgresql://u:new@example.org:5432/a"},
          {:sentry, :dsn, "https://key:stored@example.com/1",
           "https://key:REDACTED@example.com/2", "https://key:new@example.com/2"},
          {:webhook, :url, "https://u:stored@example.com/a", "https://REDACTED@example.com/b",
           "https://u:new@example.com/b"}
        ] do
      backend = insert(:backend, user: user, type: type, config: %{field => url})

      for params <- [%{field => redacted}, %{to_string(field) => redacted}] do
        assert {:error, changeset} = Backends.update_backend(backend, %{config: params})

        assert errors_on(changeset)[:"config.#{field}"] == [
                 "has a redacted value. Enter the real one."
               ]
      end

      assert Backends.get_backend(backend.id).config[field] == url

      assert {:ok, updated} = Backends.update_backend(backend, %{config: %{field => entered}})
      assert updated.config[field] == entered
    end
  end

  test "a URL can hold the same word outside of its password", %{user: user} do
    backend =
      insert(:backend, user: user, type: :webhook, config: %{url: "https://example.com/a"})

    url = "https://example.com/REDACTED"
    assert {:ok, updated} = Backends.update_backend(backend, %{config: %{url: url}})
    assert updated.config.url == url
  end

  test "a new type starts without the stored config", %{user: user} do
    backend =
      insert(:backend,
        user: user,
        type: :loki,
        config: %{
          url: "https://example.com",
          username: "u",
          password: "stored",
          headers: %{"authorization" => "stored"}
        }
      )

    assert {:error, changeset} = Backends.update_backend(backend, %{type: :webhook})
    assert Keyword.has_key?(changeset.errors, :"config.url")

    assert {:ok, updated} =
             Backends.update_backend(backend, %{
               type: :webhook,
               config: %{url: "https://example.org"}
             })

    refute inspect(updated.config) =~ "stored"
  end

  test "a sensitive header only moves to a name that is redacted", %{user: user} do
    backend =
      insert(:backend,
        user: user,
        type: :otlp,
        config: %{endpoint: "https://example.com", headers: %{"authorization" => "stored"}}
      )

    for {name, value} <- [{"x-other", "REDACTED"}, {"x-api-key", "stored"}] do
      assert {:ok, updated} =
               Backends.update_backend(backend, %{
                 config: %{
                   headers: %{name => "REDACTED"},
                   renamed_headers: %{name => "authorization"}
                 }
               })

      assert updated.config.headers == %{name => value}
      refute Map.has_key?(updated.config, :renamed_headers)
      Logflare.Repo.update!(Ecto.Changeset.change(updated, config_encrypted: backend.config))
    end
  end

  test "Loki headers are redacted" do
    config = %{url: "https://example.com", headers: %{"authorization" => "stored", "x-a" => "b"}}

    assert Adaptor.LokiAdaptor.redact_config(config).headers == %{
             "authorization" => "REDACTED",
             "x-a" => "b"
           }
  end
end
