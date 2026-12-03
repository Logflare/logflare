defmodule Logflare.ManagedByTest do
  use Logflare.DataCase, async: true

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.ManagedBy
  alias Logflare.Sources.Source

  doctest Logflare.ManagedBy

  @changesets [
    {"alert", &AlertQuery.changeset/2,
     %AlertQuery{name: "a", query: "select 1", cron: "0 0 1 * *", language: :bq_sql}},
    {"endpoint", &EndpointQuery.changeset/2,
     %EndpointQuery{name: "e", query: "select 1", language: :bq_sql}},
    {"source", &Source.update_by_user_changeset/2, %Source{name: "s"}}
  ]

  for {label, changeset_fun, struct} <- @changesets do
    @changeset_fun changeset_fun
    @struct struct

    describe "#{label} changeset" do
      test "casts managed_by" do
        changeset = @changeset_fun.(@struct, %{"managed_by" => "logflare-iac"})

        assert changeset.valid?
        assert Ecto.Changeset.get_change(changeset, :managed_by) == "logflare-iac"
      end

      test "clears managed_by and managed_by_url with nil" do
        managed = %{
          @struct
          | managed_by: "logflare-iac",
            managed_by_url: "https://github.com/acme/infra"
        }

        changeset =
          @changeset_fun.(managed, %{"managed_by" => nil, "managed_by_url" => nil})

        assert changeset.valid?
        assert Ecto.Changeset.fetch_field!(changeset, :managed_by) == nil
        assert Ecto.Changeset.fetch_field!(changeset, :managed_by_url) == nil
      end

      test "rejects an empty string and keeps the stored value" do
        managed = %{
          @struct
          | managed_by: "logflare-iac",
            managed_by_url: "https://github.com/acme/infra"
        }

        for field <- [:managed_by, :managed_by_url] do
          changeset = @changeset_fun.(managed, %{Atom.to_string(field) => ""})

          refute changeset.valid?
          assert Keyword.has_key?(changeset.errors, field)
        end
      end

      test "casts an https managed_by_url" do
        changeset =
          @changeset_fun.(@struct, %{
            "managed_by_url" => "https://github.com/acme/infra/tree/main"
          })

        assert changeset.valid?

        assert Ecto.Changeset.get_change(changeset, :managed_by_url) ==
                 "https://github.com/acme/infra/tree/main"
      end

      test "rejects a managed_by_url that is not an absolute https URL or is too long" do
        too_long = "https://example.com/" <> String.duplicate("a", 2029)

        for value <- [
              "http://github.com/acme/infra",
              "javascript:alert(1)",
              "ftp://example.com",
              "github.com/acme/infra",
              "/acme/infra",
              "https://",
              "https://exa mple.com",
              too_long
            ] do
          changeset = @changeset_fun.(@struct, %{"managed_by_url" => value})

          refute changeset.valid?, value
          assert Keyword.has_key?(changeset.errors, :managed_by_url)
        end
      end

      test "rejects a value that is too long or has a bad charset" do
        for value <- [String.duplicate("a", 65), "-leading-dash", "has space", "tool/name"] do
          changeset = @changeset_fun.(@struct, %{"managed_by" => value})

          refute changeset.valid?
          assert Keyword.has_key?(changeset.errors, :managed_by)
        end
      end

      test "accepts letters, digits, dots, underscores and dashes" do
        changeset = @changeset_fun.(@struct, %{"managed_by" => "Logflare_IaC-2.0"})

        assert changeset.valid?
      end
    end
  end

  describe "notice/1" do
    test "has no link when managed_by_url is nil" do
      html = Phoenix.HTML.safe_to_string(ManagedBy.notice(%Source{managed_by: "logflare-iac"}))

      assert html == "Managed by logflare-iac. Change it in code, not here."
      refute html =~ "<a"
    end

    test "links to managed_by_url in a new tab" do
      html =
        %AlertQuery{managed_by: "logflare-iac", managed_by_url: "https://github.com/acme/infra"}
        |> ManagedBy.notice()
        |> Phoenix.HTML.safe_to_string()

      assert [link] = html |> Floki.parse_fragment!() |> Floki.find("a")
      assert Floki.attribute(link, "href") == ["https://github.com/acme/infra"]
      assert Floki.attribute(link, "target") == ["_blank"]
      assert Floki.attribute(link, "rel") == ["noopener noreferrer"]
    end

    test "escapes HTML in the URL and the tool name" do
      html =
        %{
          managed_by: "<b>tool</b>",
          managed_by_url: ~s{https://example.com/"><script>alert(1)</script>}
        }
        |> ManagedBy.notice()
        |> Phoenix.HTML.safe_to_string()

      refute html =~ "<script>"
      refute html =~ "<b>"
      assert html =~ "&lt;script&gt;"
      assert html =~ ~s(href="https://example.com/&quot;&gt;&lt;script&gt;)
      assert [_link] = html |> Floki.parse_fragment!() |> Floki.find("a")
    end
  end

  describe "in_use_notice/2" do
    test "links each resource that has a managed_by_url" do
      html =
        [{:alert, "prod.errors", "https://github.com/acme/infra"}, {:source, "logs", nil}]
        |> ManagedBy.in_use_notice("source")
        |> Phoenix.HTML.safe_to_string()

      assert html =~ "Managed resources use this source: alert &quot;prod.errors&quot; ("
      assert html =~ ~s(<a href="https://github.com/acme/infra")
      assert html =~ "source &quot;logs&quot;. Change them in code before you delete the source."
    end
  end

  describe "unlock/1" do
    test "clears both fields in the database, also from a stale struct" do
      user = insert(:user)

      alert =
        insert(:alert,
          user: user,
          managed_by: "logflare-iac",
          managed_by_url: "https://github.com/acme/infra"
        )

      stale = %{alert | managed_by: nil, managed_by_url: nil}

      assert {:ok, _alert} = ManagedBy.unlock(stale)

      assert %{managed_by: nil, managed_by_url: nil} = Repo.get!(AlertQuery, alert.id)
      assert ManagedBy.check_unmanaged(alert) == :ok
    end
  end

  describe "managed?/1" do
    test "is false for nil and for a resource without the field" do
      refute ManagedBy.managed?(nil)
      refute ManagedBy.managed?(%{})
    end
  end

  describe "check_unmanaged/1" do
    setup do
      [user: insert(:user)]
    end

    test "returns :ok for nil and for an unsaved resource" do
      assert ManagedBy.check_unmanaged(nil) == :ok
      assert ManagedBy.check_unmanaged(%AlertQuery{managed_by: "logflare-iac"}) == :ok
    end

    test "reads the stored value, not the value in memory", %{user: user} do
      alert = insert(:alert, user: user)
      assert ManagedBy.check_unmanaged(alert) == :ok

      Repo.update!(
        Ecto.Changeset.change(alert,
          managed_by: "logflare-iac",
          managed_by_url: "https://github.com/acme/infra"
        )
      )

      assert ManagedBy.check_unmanaged(alert) ==
               {:error,
                {:managed,
                 %{managed_by: "logflare-iac", managed_by_url: "https://github.com/acme/infra"}}}
    end

    test "works for endpoints and sources", %{user: user} do
      endpoint = insert(:endpoint, user: user, managed_by: "logflare-iac")
      source = insert(:source, user: user, managed_by: "logflare-iac")

      lock = %{managed_by: "logflare-iac", managed_by_url: nil}

      assert ManagedBy.check_unmanaged(endpoint) == {:error, {:managed, lock}}
      assert ManagedBy.check_unmanaged(source) == {:error, {:managed, lock}}
      assert ManagedBy.check_unmanaged(insert(:source, user: user)) == :ok
    end
  end

  describe "managed_users_of_backend/1" do
    setup do
      user = insert(:user)
      [user: user, backend: insert(:backend, user: user)]
    end

    test "lists managed alerts, endpoints and sources with a rule", %{
      user: user,
      backend: backend
    } do
      insert(:alert,
        user: user,
        name: "prod.errors",
        managed_by: "logflare-iac",
        managed_by_url: "https://github.com/acme/infra",
        backends: [backend]
      )

      insert(:endpoint,
        user: user,
        name: "logs.all",
        managed_by: "logflare-iac",
        backend: backend
      )

      source = insert(:source, user: user, name: "prod.logs", managed_by: "logflare-iac")
      insert(:rule, source: source, backend: backend)
      insert(:rule, source: source, backend: backend, lql_string: "other")

      assert ManagedBy.managed_users_of_backend(backend.id) == [
               {:alert, "prod.errors", "https://github.com/acme/infra"},
               {:endpoint, "logs.all", nil},
               {:source, "prod.logs", nil}
             ]
    end

    test "leaves out unmanaged resources and other backends", %{user: user, backend: backend} do
      other = insert(:backend, user: user)
      insert(:alert, user: user, backends: [backend])
      insert(:endpoint, user: user, backend: backend)
      insert(:rule, source: insert(:source, user: user), backend: backend)
      insert(:alert, user: user, managed_by: "logflare-iac", backends: [other])
      insert(:endpoint, user: user, managed_by: "logflare-iac", backend: other)

      insert(:rule,
        source: insert(:source, user: user, managed_by: "logflare-iac"),
        backend: other
      )

      assert ManagedBy.managed_users_of_backend(backend.id) == []
    end
  end

  describe "managed_sources_routing_to/1" do
    test "lists other managed sources with a rule into the source" do
      user = insert(:user)
      sink = insert(:source, user: user)

      managed =
        insert(:source,
          user: user,
          name: "prod.logs",
          managed_by: "logflare-iac",
          managed_by_url: "https://github.com/acme/infra"
        )

      insert(:rule, source: managed, sink: sink.token, lql_string: "a")
      insert(:rule, source: managed, sink: sink.token, lql_string: "b")
      insert(:rule, source: insert(:source, user: user), sink: sink.token, lql_string: "c")
      insert(:rule, source: insert(:source, user: user, managed_by: "x"), lql_string: "d")

      assert ManagedBy.managed_sources_routing_to(sink) == [
               {:source, "prod.logs", "https://github.com/acme/infra"}
             ]

      assert ManagedBy.managed_sources_routing_to(managed) == []
    end
  end
end
