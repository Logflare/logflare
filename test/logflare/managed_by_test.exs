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

      test "clears managed_by with nil or an empty string" do
        managed = %{@struct | managed_by: "logflare-iac"}

        for value <- [nil, ""] do
          changeset = @changeset_fun.(managed, %{"managed_by" => value})

          assert changeset.valid?
          assert Ecto.Changeset.fetch_field!(changeset, :managed_by) == nil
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

      Repo.update!(Ecto.Changeset.change(alert, managed_by: "logflare-iac"))

      assert ManagedBy.check_unmanaged(alert) == {:error, {:managed, "logflare-iac"}}
    end

    test "works for endpoints and sources", %{user: user} do
      endpoint = insert(:endpoint, user: user, managed_by: "logflare-iac")
      source = insert(:source, user: user, managed_by: "logflare-iac")

      assert ManagedBy.check_unmanaged(endpoint) == {:error, {:managed, "logflare-iac"}}
      assert ManagedBy.check_unmanaged(source) == {:error, {:managed, "logflare-iac"}}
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
               {:alert, "prod.errors"},
               {:endpoint, "logs.all"},
               {:source, "prod.logs"}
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
end
