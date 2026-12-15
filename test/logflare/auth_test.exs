defmodule Logflare.AuthTest do
  use Logflare.DataCase

  alias Logflare.Auth
  alias Logflare.Factory
  alias Logflare.OauthAccessTokens.OauthAccessToken
  alias Logflare.Repo
  alias Logflare.User

  setup do
    user = Factory.insert(:user)
    [user: user, team: Factory.insert(:team, user: user)]
  end

  describe "consume_email_token/2" do
    test "accepts a token once" do
      token = Auth.gen_email_token("once@logflare.app")

      assert {:ok, "once@logflare.app"} = Auth.consume_email_token(token, 60)
      assert {:error, :used} = Auth.consume_email_token(token, 60)
    end
  end

  describe "api access tokens" do
    test "can create api key", %{user: user, team: team} do
      assert {:ok, %OauthAccessToken{}} = Auth.create_access_token(user)
      assert {:ok, %OauthAccessToken{}} = Auth.create_access_token(team)

      {:ok, %OauthAccessToken{description: "some test"}} =
        Auth.create_access_token(user, %{description: "some test"})

      assert Auth.list_valid_access_tokens(user) |> length() == 3
    end

    test "new tokens have unknown usage and ignore caller-supplied usage", context do
      for owner <- [context.user, context.team] do
        assert {:ok, token} =
                 Auth.create_access_token(owner, %{
                   last_used_at: ~U[2000-01-01 00:00:00.000000Z]
                 })

        token = Repo.reload!(token)
        refute Ecto.assoc_loaded?(token.usage)
        assert Repo.preload(token, :usage).usage == nil
      end
    end

    test "user token attrs rejects partner scope via changeset error", %{user: user} do
      assert_scope_error(Auth.create_access_token(user, %{"scopes" => "partner"}))
      assert_scope_error(Auth.create_access_token(user, %{scopes: "partner"}))
      assert_scope_error(Auth.create_access_token(user, %{scopes: "ingest partner"}))
      assert_scope_error(Auth.create_access_token(user, %{scopes: "partner ingest"}))
    end

    test "create_access_token/2 ignores caller-supplied :token for users", %{user: user} do
      attacker = "attacker-chosen-#{Logflare.TestUtils.random_string(12)}"

      {:ok, token_atom} = Auth.create_access_token(user, %{token: attacker})
      assert token_atom.token != attacker

      {:ok, token_string} = Auth.create_access_token(user, %{"token" => attacker})
      assert token_string.token != attacker
    end

    test "create_access_token_with_token/2 honors caller-supplied :token", %{user: user} do
      explicit = "server-controlled-#{Logflare.TestUtils.random_string(12)}"

      {:ok, token} =
        Auth.create_access_token_with_token(user, %{token: explicit, scopes: "public"})

      assert token.token == explicit
      assert token.scopes == "public"
    end

    test "user token attrs rejects unrecognized scopes via changeset error", %{user: user} do
      assert_scope_error(Auth.create_access_token(user, %{scopes: "ingest admin"}))
      assert_scope_error(Auth.create_access_token(user, %{scopes: "ingest:source:not-a-number"}))
      assert_scope_error(Auth.create_access_token(user, %{scopes: "ingest  partner"}))
    end

    test "team-owned token forwards attrs to the underlying user", %{team: team} do
      {:ok, token} = Auth.create_access_token(team, %{scopes: "private"})
      assert token.scopes == "private"
      assert {:ok, _, _} = Auth.verify_access_token(token, ~w(private))
    end

    test "get_access_token/2 retrieves a user token", %{user: user} do
      assert {:ok, %OauthAccessToken{token: token_str}} = Auth.create_access_token(user)
      assert %OauthAccessToken{token: ^token_str} = Auth.get_access_token(user, token_str)
    end

    test "user token lookups exclude legacy partner-scoped tokens", %{user: user} do
      {:ok, %OauthAccessToken{token: user_token}} = Auth.create_access_token(user)
      partner_token = insert(:access_token, resource_owner: user, scopes: "partner")

      assert %OauthAccessToken{token: ^user_token} = Auth.get_valid_access_token(user, user_token)
      refute Auth.get_valid_access_token(user, partner_token.token)
      refute Auth.get_valid_access_token(user, "missing")
      assert [%OauthAccessToken{token: ^user_token}] = Auth.list_valid_access_tokens(user)
    end

    test "can revoke access tokens", %{user: user} do
      key = access_token_fixture(user)
      :ok = Auth.revoke_access_token(key)
    end

    test "verify access tokens", %{user: user} do
      key = access_token_fixture(user)
      assert {:ok, key, %User{}} = Auth.verify_access_token(key)
      assert {:ok, _token, _user} = Auth.verify_access_token(key.token)
    end
  end

  test "verify_access_token/2 ingest scope", %{user: user} do
    # no scope set on token, defaults to ingest to any sources
    {:ok, key} = Auth.create_access_token(user)
    assert {:ok, _, _} = Auth.verify_access_token(key.token, ~w(ingest))
    assert {:ok, _, _} = Auth.verify_access_token(key.token, "ingest")
    assert {:ok, _, _} = Auth.verify_access_token(key.token)
    assert {:ok, _, _} = Auth.verify_access_token(key.token, ~w(ingest source:2))

    # scope is set
    {:ok, key} = Auth.create_access_token(user, %{scopes: "ingest"})
    assert {:ok, _, _} = Auth.verify_access_token(key.token, ~w(ingest))
    assert {:ok, _, _} = Auth.verify_access_token(key.token, "ingest")
    assert {:ok, _, _} = Auth.verify_access_token(key.token)

    # scope to a specific resource
    # source and collection are resource aliases. i.e. they refer to the same resource.
    for name <- ["source", "collection"] do
      {:ok, key} =
        Auth.create_access_token(user, %{scopes: "ingest:#{name}:3 ingest:#{name}:1"})

      assert {:ok, _, _} = Auth.verify_access_token(key.token, ~w(ingest:#{name}:1))
      assert {:ok, _, _} = Auth.verify_access_token(key.token, ~w(ingest:#{name}:3))
    end
  end

  test "verify_access_token/2 query scope", %{user: user} do
    # no scope set on token
    {:ok, key} = Auth.create_access_token(user)
    assert {:error, _} = Auth.verify_access_token(key.token, ~w(query))

    # scope is set on token
    {:ok, key} = Auth.create_access_token(user, %{scopes: "query"})
    assert {:error, _} = Auth.verify_access_token(key.token, ~w(ingest))
    assert {:ok, _, _} = Auth.verify_access_token(key.token, ~w(query))
    assert {:ok, _, _} = Auth.verify_access_token(key.token)

    # scope to a specific resource
    {:ok, key} = Auth.create_access_token(user, %{scopes: "query:endpoint:3 query:endpoint:1"})
    assert {:ok, _, _} = Auth.verify_access_token(key.token, ~w(query:endpoint:1))
    assert {:ok, _, _} = Auth.verify_access_token(key.token, ~w(query:endpoint:3))
  end

  test "check_scopes/2 private scope ", %{user: user} do
    {:ok, key} = Auth.create_access_token(user, %{scopes: "private"})
    assert :ok = Auth.check_scopes(key, ~w(query))
    assert :ok = Auth.check_scopes(key, ~w(ingest))
    assert :ok = Auth.check_scopes(key, ~w(ingest:endpoint:3))
    assert :ok = Auth.check_scopes(key, ~w(ingest:source:3))
  end

  test "check_scopes/2 default empty scopes", %{user: user} do
    # empty scopes means ingest into any source, the legacy behaviour
    {:ok, key} = Auth.create_access_token(user, %{scopes: ""})
    assert :ok = Auth.check_scopes(key, ~w(ingest))
    assert :ok = Auth.check_scopes(key, ~w(ingest:source:1))
  end

  test "check_scopes/2 deprecated public scope", %{user: user} do
    # empty scopes means ingest into any source, the legacy behaviour
    {:ok, key} = Auth.create_access_token(user, %{scopes: "public"})
    assert :ok = Auth.check_scopes(key, ~w(ingest))
    assert :ok = Auth.check_scopes(key, ~w(ingest:source:1))
    assert {:error, :unauthorized} = Auth.check_scopes(key, ~w(query))
    assert {:error, :unauthorized} = Auth.check_scopes(key, ~w(private))
  end

  test "check_scopes/2 matches all required scopes ", %{user: user} do
    # should only allow ingest into source 1
    {:ok, key} = Auth.create_access_token(user, %{scopes: "ingest:source:1 ingest:source:4"})
    assert {:error, _} = Auth.check_scopes(key, ~w(ingest))
    assert {:error, _} = Auth.check_scopes(key, ~w(ingest:source:3))
    assert {:error, _} = Auth.check_scopes(key, ~w(query))
    assert {:error, _} = Auth.check_scopes(key, ~w(query:source:4))
    assert {:error, _} = Auth.check_scopes(key, ~w(query:source:1))

    assert :ok = Auth.check_scopes(key, ~w(ingest:source:1))
    assert :ok = Auth.check_scopes(key, ~w(ingest:source:4))
    assert :ok = Auth.check_scopes(key, ~w(ingest:source:4 ingest:source:1))
  end

  test "verify_access_token/2 private scope", %{user: user} do
    # no scope set
    {:ok, key} = Auth.create_access_token(user)
    assert {:error, _} = Auth.verify_access_token(key.token, ~w(private))

    # public scope set
    {:ok, key} = Auth.create_access_token(user, %{scopes: "public"})
    assert {:error, _} = Auth.verify_access_token(key.token, ~w(private))

    # scope is set
    {:ok, key} = Auth.create_access_token(user, %{scopes: "private"})
    assert {:ok, _, _} = Auth.verify_access_token(key.token, ~w(public))
    assert {:ok, _, _} = Auth.verify_access_token(key.token, ~w(private))
  end

  test "verify_access_token/2 rejects partner-scoped tokens on scope-less routes", %{user: user} do
    token = insert(:access_token, resource_owner: user, scopes: "partner")

    assert {:error, :unauthorized} = Auth.verify_access_token(token.token)
  end

  defp access_token_fixture(user_or_team) do
    {:ok, key} = Auth.create_access_token(user_or_team)
    key
  end

  defp assert_scope_error(result) do
    assert {:error, %Ecto.Changeset{errors: errors}} = result
    assert Keyword.has_key?(errors, :scopes)
  end
end
