defmodule Logflare.AuthTest do
  use Logflare.DataCase

  alias Logflare.Auth
  alias Logflare.Factory
  alias Logflare.OauthAccessTokens.OauthAccessToken
  alias Logflare.OauthAccessTokens.PartnerOauthAccessToken
  alias Logflare.Partners.Partner
  alias Logflare.Repo
  alias Logflare.User

  setup do
    user = Factory.insert(:user)
    [user: user, team: Factory.insert(:team, user: user), partner: Factory.insert(:partner)]
  end

  describe "consume_email_token/2" do
    test "accepts a token once" do
      token = Auth.gen_email_token("once@logflare.app")

      assert {:ok, "once@logflare.app"} = Auth.consume_email_token(token, 60)
      assert {:error, :used} = Auth.consume_email_token(token, 60)
    end

    test "equivalent encodings of a token have the same hash" do
      token = Auth.gen_email_token("once@logflare.app")
      [protected, payload, signature] = String.split(token, ".")
      bytes = Base.url_decode64!(signature, padding: false)
      prefix = binary_part(signature, 0, byte_size(signature) - 1)

      spellings =
        for char <- Enum.concat([?A..?Z, ?a..?z, ?0..?9, ~c"-_"]),
            spelling = prefix <> <<char>>,
            {:ok, ^bytes} <- [Base.url_decode64(spelling, padding: false)],
            suffix <- ["", "="],
            do: "#{protected}.#{payload}.#{spelling}#{suffix}"

      assert length(spellings) > 1
      assert {:ok, "once@logflare.app"} = Auth.consume_email_token(token, 60)

      for spelling <- spellings do
        assert {:error, :used} = Auth.consume_email_token(spelling, 60)
      end
    end
  end

  describe "invite tokens" do
    test "are separate from sign-in tokens", %{team: team} do
      invite = Auth.gen_invite_token(team.id)

      assert {:ok, team.id} == Auth.verify_invite_token(invite)
      assert {:error, :invalid} = Auth.consume_email_token(invite, 60)

      assert {:error, :invalid} =
               Auth.verify_invite_token(Auth.gen_email_token("once@logflare.app"))
    end
  end

  describe "api access tokens" do
    test "can create api key", %{user: user, team: team, partner: partner} do
      assert {:ok, %OauthAccessToken{}} = Auth.create_access_token(user)
      assert {:ok, %OauthAccessToken{}} = Auth.create_access_token(team)
      assert {:ok, %PartnerOauthAccessToken{scopes: scopes}} = Auth.create_access_token(partner)
      assert scopes =~ "partner"

      {:ok, %OauthAccessToken{description: "some test"}} =
        Auth.create_access_token(user, %{description: "some test"})

      assert {:ok, %PartnerOauthAccessToken{}} =
               Auth.create_access_token(partner, %{description: "some test"})

      assert Auth.list_valid_access_tokens(user) |> length() == 3
      assert Auth.list_valid_access_tokens(partner) |> length() == 2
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

    test "create_access_token/2 ignores caller-supplied :token for partners", %{partner: partner} do
      attacker = "attacker-chosen-#{Logflare.TestUtils.random_string(12)}"

      {:ok, token_atom} = Auth.create_access_token(partner, %{token: attacker})
      assert token_atom.token != attacker

      {:ok, token_string} = Auth.create_access_token(partner, %{"token" => attacker})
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

    test "scoped ids are the user's own sources and endpoints", %{user: user} do
      source = insert(:source, user: user)
      endpoint = insert(:endpoint, user: user)
      other_source = insert(:source, user: insert(:user))
      other_endpoint = insert(:endpoint, user: insert(:user))

      scopes =
        "ingest:source:#{source.id} ingest:collection:#{source.id} query:endpoint:#{endpoint.id}"

      assert {:ok, %{scopes: ^scopes}} = Auth.create_access_token(user, %{scopes: scopes})

      for scope <- [
            "ingest:source:#{other_source.id}",
            "ingest:collection:#{other_source.id}",
            "query:endpoint:#{other_endpoint.id}",
            "ingest:source:#{source.id} ingest:source:#{other_source.id}",
            "ingest:source:#{other_source.id + 1_000}",
            "ingest:source:0",
            "query:endpoint:99999999999999999999"
          ] do
        assert_scope_error(Auth.create_access_token(user, %{scopes: scope}))
      end
    end

    test "partner token always receives partner scope regardless of attrs", %{partner: partner} do
      {:ok, token} = Auth.create_access_token(partner, %{})
      assert token.scopes == "partner"

      {:ok, token} = Auth.create_access_token(partner, %{scopes: "ingest"})
      assert token.scopes == "partner"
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

    test "get_access_token/2 retrieves a partner token", %{partner: partner} do
      assert {:ok, %PartnerOauthAccessToken{token: token_str}} = Auth.create_access_token(partner)

      assert %PartnerOauthAccessToken{token: ^token_str} =
               Auth.get_access_token(partner, token_str)
    end

    test "get_valid_access_token/2 retrieves non-revoked tokens for user and partner", %{
      user: user,
      partner: partner
    } do
      {:ok, %OauthAccessToken{token: user_token}} = Auth.create_access_token(user)
      {:ok, %PartnerOauthAccessToken{token: partner_token}} = Auth.create_access_token(partner)

      assert %OauthAccessToken{token: ^user_token} = Auth.get_valid_access_token(user, user_token)
      assert %{token: ^partner_token} = Auth.get_valid_access_token(partner, partner_token)
      refute Auth.get_valid_access_token(user, "missing")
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
      [first, second] =
        for %{id: id} <- insert_pair(:source, user: user), do: "ingest:#{name}:#{id}"

      {:ok, key} = Auth.create_access_token(user, %{scopes: "#{first} #{second}"})

      assert {:ok, _, _} = Auth.verify_access_token(key.token, [first])
      assert {:ok, _, _} = Auth.verify_access_token(key.token, [second])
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
    [first, second] =
      for %{id: id} <- insert_pair(:endpoint, user: user), do: "query:endpoint:#{id}"

    {:ok, key} = Auth.create_access_token(user, %{scopes: "#{first} #{second}"})
    assert {:ok, _, _} = Auth.verify_access_token(key.token, [first])
    assert {:ok, _, _} = Auth.verify_access_token(key.token, [second])
  end

  test "check_scopes/2 private scope ", %{user: user} do
    {:ok, key} = Auth.create_access_token(user, %{scopes: "private"})
    assert :ok = Auth.check_scopes(key, ~w(query))
    assert :ok = Auth.check_scopes(key, ~w(ingest))
    assert :ok = Auth.check_scopes(key, ~w(ingest:endpoint:3))
    assert :ok = Auth.check_scopes(key, ~w(ingest:source:3))
  end

  test "check_scopes/2 partner scope", %{user: user, partner: partner} do
    partner_key = access_token_fixture(partner)
    assert :ok = Auth.check_scopes(partner_key, ~w(partner))

    for scopes <- [[], ~w(ingest), ~w(query), ~w(private)] do
      assert {:error, :unauthorized} = Auth.check_scopes(partner_key, scopes)
    end

    for scopes <- ["", "public", "private", "ingest query"] do
      {:ok, key} = Auth.create_access_token(user, %{scopes: scopes})
      assert {:error, :unauthorized} = Auth.check_scopes(key, ~w(partner))
    end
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
    key = insert(:access_token, resource_owner: user, scopes: "ingest:source:1 ingest:source:4")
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

  test "verify_access_token/2 partner scope", %{partner: partner} do
    key = access_token_fixture(partner)
    assert {:ok, key, %Partner{}} = Auth.verify_access_token(key, ~w(partner))
    assert {:ok, _token, %Partner{}} = Auth.verify_access_token(key.token, ~w(partner))

    # If scope is missing, should be unauthorized
    assert {:error, :unauthorized} = Auth.verify_access_token(key)
  end

  defp access_token_fixture(user_or_team_or_partner) do
    {:ok, key} = Auth.create_access_token(user_or_team_or_partner)
    key
  end

  defp assert_scope_error(result) do
    assert {:error, %Ecto.Changeset{errors: errors}} = result
    assert Keyword.has_key?(errors, :scopes)
  end
end
