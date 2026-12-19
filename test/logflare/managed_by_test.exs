defmodule Logflare.ManagedByTest do
  use Logflare.DataCase, async: true

  alias Logflare.Alerting.AlertQuery
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.ManagedBy
  alias Logflare.Sources.Source
  alias Logflare.User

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

      test "casts an http or https managed_by_url" do
        for url <- ["https://github.com/acme/infra/tree/main", "http://git.internal:8080/infra"] do
          changeset =
            @changeset_fun.(@struct, %{"managed_by" => "logflare-iac", "managed_by_url" => url})

          assert changeset.valid?, url
          assert Ecto.Changeset.get_change(changeset, :managed_by_url) == url
        end
      end

      test "requires managed_by when managed_by_url is set" do
        changeset =
          @changeset_fun.(@struct, %{"managed_by_url" => "https://github.com/acme/infra"})

        refute changeset.valid?

        assert {"is required when managed_by_url is set", _} =
                 changeset.errors[:managed_by]
      end

      test "rejects a cleared managed_by while managed_by_url stays" do
        managed = %{
          @struct
          | managed_by: "logflare-iac",
            managed_by_url: "https://github.com/acme/infra"
        }

        refute @changeset_fun.(managed, %{"managed_by" => nil}).valid?
        assert @changeset_fun.(%{managed | managed_by_url: nil}, %{"managed_by" => nil}).valid?
      end

      test "rejects a managed_by_url that is not an absolute http or https URL or is too long" do
        too_long = "https://example.com/" <> String.duplicate("a", 2029)

        for value <- [
              "javascript:alert(1)",
              "ftp://example.com",
              "http://",
              "github.com/acme/infra",
              "/acme/infra",
              "https://",
              "https://exa mple.com",
              too_long
            ] do
          changeset =
            @changeset_fun.(@struct, %{"managed_by" => "logflare-iac", "managed_by_url" => value})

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

  describe "managed_dependents_of_backend/1" do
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

      assert ManagedBy.managed_dependents_of_backend(backend) ==
               {[
                  {:alert, "prod.errors", "https://github.com/acme/infra"},
                  {:endpoint, "logs.all", nil},
                  {:source, "prod.logs", nil}
                ], 3}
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

      assert ManagedBy.managed_dependents_of_backend(backend) == {[], 0}
    end

    test "leaves out managed dependents in another account", %{backend: backend} do
      other_user = insert(:user)
      insert(:alert, user: other_user, managed_by: "logflare-iac", backends: [backend])
      insert(:endpoint, user: other_user, managed_by: "logflare-iac", backend: backend)

      insert(:rule,
        source: insert(:source, user: other_user, managed_by: "logflare-iac"),
        backend: backend
      )

      assert ManagedBy.managed_dependents_of_backend(backend) == {[], 0}
    end

    test "lists the first 5 dependents by type and name and counts all", %{
      user: user,
      backend: backend
    } do
      for name <- ["e", "d", "c", "b", "a"] do
        insert(:endpoint, user: user, name: name, managed_by: "logflare-iac", backend: backend)
      end

      insert(:alert, user: user, name: "z", managed_by: "logflare-iac", backends: [backend])

      insert(:rule,
        source: insert(:source, user: user, name: "s", managed_by: "logflare-iac"),
        backend: backend
      )

      assert ManagedBy.managed_dependents_of_backend(backend) ==
               {[
                  {:alert, "z", nil},
                  {:endpoint, "a", nil},
                  {:endpoint, "b", nil},
                  {:endpoint, "c", nil},
                  {:endpoint, "d", nil}
                ], 7}
    end
  end

  describe "managed_dependents_of_source/1" do
    setup do
      user = insert(:user)
      [user: user, sink: insert(:source, user: user)]
    end

    test "lists other managed sources with a rule into the source", %{user: user, sink: sink} do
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

      assert ManagedBy.managed_dependents_of_source(sink) ==
               {[{:source, "prod.logs", "https://github.com/acme/infra"}], 1}

      assert ManagedBy.managed_dependents_of_source(managed) == {[], 0}
    end

    test "leaves out managed sources in another account", %{sink: sink} do
      other = insert(:source, user: insert(:user), managed_by: "logflare-iac")
      insert(:rule, source: other, sink: sink.token, lql_string: "a")

      assert ManagedBy.managed_dependents_of_source(sink) == {[], 0}
    end

    test "lists the first 5 sources by name and counts all", %{user: user, sink: sink} do
      for name <- ["g", "f", "e", "d", "c", "b", "a"] do
        source = insert(:source, user: user, name: name, managed_by: "logflare-iac")
        insert(:rule, source: source, sink: sink.token, lql_string: name)
      end

      assert {dependents, 7} = ManagedBy.managed_dependents_of_source(sink)
      assert Enum.map(dependents, &elem(&1, 1)) == ["a", "b", "c", "d", "e"]
    end
  end

  describe "guard_loaded/2" do
    test "checks the row only with guard_managed: true" do
      lock = %{managed_by: "logflare-iac", managed_by_url: nil}

      assert ManagedBy.guard_loaded(lock, []) == :ok
      assert ManagedBy.guard_loaded(lock, guard_managed: true) == {:error, {:managed, lock}}
      assert ManagedBy.guard_loaded(%{managed_by: nil}, guard_managed: true) == :ok
    end
  end

  describe "account lock" do
    setup do
      account = insert(:user, managed_by: "logflare-iac", name: "Acme", phone: "1")
      insert(:team, user: account, name: "Team A")
      [account: account]
    end

    test "check_account_unmanaged/1 reads the account from the primary" do
      account = insert(:user)

      assert ManagedBy.check_account_unmanaged(account) == :ok

      Repo.update!(Ecto.Changeset.change(account, managed_by: "logflare-iac"))

      assert ManagedBy.check_account_unmanaged(account) ==
               {:error, {:managed_account, %{managed_by: "logflare-iac", managed_by_url: nil}}}
    end

    test "check_writable/2 checks the account for a new resource, the resource otherwise", %{
      account: account
    } do
      unmanaged = insert(:alert, user: account)
      managed = insert(:alert, user: account, managed_by: "other-tool")

      assert {:error, {:managed_account, _lock}} = ManagedBy.check_writable(nil, account)

      assert {:error, {:managed_account, _lock}} =
               ManagedBy.check_writable(%AlertQuery{}, account)

      assert ManagedBy.check_writable(unmanaged, account) == :ok

      assert {:error, {:managed, %{managed_by: "other-tool"}}} =
               ManagedBy.check_writable(managed, account)
    end

    test "check_account_settings/2 refuses changes to account settings and the team name", %{
      account: account
    } do
      for params <- [
            %{"name" => "Other"},
            %{"email_me_product" => "true"},
            %{"system_monitoring" => "true"},
            %{"bigquery_dataset_location" => "EU"},
            %{"bigquery_processed_bytes_limit" => "not a number"},
            %{"team" => %{"name" => "Team B"}}
          ] do
        assert {:error, {:managed_account, %{managed_by: "logflare-iac"}}} =
                 ManagedBy.check_account_settings(account, params),
               inspect(params)
      end
    end

    test "check_account_settings/2 allows other fields and unchanged settings", %{
      account: account
    } do
      for params <- [
            %{"phone" => "2", "company" => "Acme Inc"},
            %{"name" => "Acme", "phone" => "3"},
            %{"team" => %{"name" => "Team A"}},
            %{}
          ] do
        assert ManagedBy.check_account_settings(account, params) == :ok, inspect(params)
      end
    end

    test "check_account_settings/2 allows every change while the account is not managed" do
      account = insert(:user)
      insert(:team, user: account)

      assert ManagedBy.check_account_settings(account, %{"name" => "Other"}) == :ok
    end

    test "unlock/1 clears the account fields", %{account: account} do
      assert {:ok, _account} = ManagedBy.unlock(account)
      assert %{managed_by: nil, managed_by_url: nil} = Repo.get!(User, account.id)
    end
  end

  describe "account changeset" do
    test "api_changeset/2 casts account settings and the lock fields" do
      changeset =
        User.api_changeset(insert(:user), %{
          "name" => "Acme",
          "system_monitoring" => true,
          "managed_by" => "logflare-iac",
          "managed_by_url" => "https://github.com/acme/infra",
          "email" => "other@example.com",
          "api_key" => "nope"
        })

      assert changeset.valid?

      assert changeset.changes == %{
               name: "Acme",
               system_monitoring: true,
               managed_by: "logflare-iac",
               managed_by_url: "https://github.com/acme/infra"
             }
    end

    test "api_changeset/2 rejects an empty managed_by" do
      changeset = User.api_changeset(insert(:user), %{"managed_by" => ""})

      refute changeset.valid?
      assert changeset.errors[:managed_by]
    end

    test "api_changeset/2 needs managed_by for managed_by_url and accepts http" do
      account = insert(:user)

      changeset = User.api_changeset(account, %{"managed_by_url" => "https://github.com/acme"})

      refute changeset.valid?
      assert {"is required when managed_by_url is set", _} = changeset.errors[:managed_by]

      assert User.api_changeset(account, %{
               "managed_by" => "logflare-iac",
               "managed_by_url" => "http://git.internal/infra"
             }).valid?
    end

    test "user_allowed_changeset/2 cannot set the lock fields" do
      changeset =
        User.user_allowed_changeset(insert(:user), %{"managed_by" => "x", "name" => "Acme"})

      refute Map.has_key?(changeset.changes, :managed_by)
    end
  end
end
