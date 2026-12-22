defmodule Logflare.VercelTest do
  use Logflare.DataCase

  alias Logflare.Vercel

  describe "vercel_auths" do
    alias Logflare.Vercel.Auth

    @valid_attrs %{
      access_token: "some access_token",
      installation_id: "some installation_id",
      team_id: "some team_id",
      token_type: "some token_type",
      vercel_user_id: "some vercel_user_id"
    }
    @update_attrs %{
      access_token: "some updated access_token",
      installation_id: "some updated installation_id",
      team_id: "some updated team_id",
      token_type: "some updated token_type",
      vercel_user_id: "some updated vercel_user_id"
    }
    @invalid_attrs %{
      access_token: nil,
      installation_id: nil,
      team_id: nil,
      token_type: nil,
      vercel_user_id: nil
    }

    def auth_fixture(attrs \\ %{}) do
      user = insert(:user)

      {:ok, auth} =
        attrs
        |> Enum.into(@valid_attrs)
        |> then(&Vercel.create_auth(user, &1))

      auth
    end

    test "list_vercel_auths/0 returns all vercel_auths" do
      auth = auth_fixture()
      assert Vercel.list_vercel_auths() == [auth]
    end

    test "get_auth_by/1 returns the auth matching the given fields" do
      auth = auth_fixture()
      assert Vercel.get_auth_by(installation_id: auth.installation_id) == auth
    end

    test "get_user_auth/2 returns the user's auth by id" do
      user = insert(:user)
      {:ok, auth} = Vercel.create_auth(user, @valid_attrs)

      assert Vercel.get_user_auth(user, auth.id) == auth
      assert Vercel.get_user_auth(user, to_string(auth.id)) == auth
    end

    test "get_user_auth/2 returns nil for ids outside the user's auths" do
      user = insert(:user)
      auth = auth_fixture()

      assert Vercel.get_user_auth(user, auth.id) == nil
    end

    test "get_user_auth/2 returns nil for malformed ids" do
      user = insert(:user)

      assert Vercel.get_user_auth(user, "not-an-id") == nil
      assert Vercel.get_user_auth(user, nil) == nil
      assert Vercel.get_user_auth(user, "") == nil
      assert Vercel.get_user_auth(user, "9223372036854775808") == nil
    end

    test "get_user_auth_by_installation/2 returns the user's auth by installation id" do
      user = insert(:user)
      {:ok, auth} = Vercel.create_auth(user, @valid_attrs)

      assert Vercel.get_user_auth_by_installation(user, auth.installation_id) == auth
    end

    test "get_user_auth_by_installation/2 returns nil for installation ids outside the user's auths" do
      user = insert(:user)
      auth = auth_fixture()

      assert Vercel.get_user_auth_by_installation(user, auth.installation_id) == nil
    end

    test "get_user_auth_by_installation/2 returns nil for malformed installation ids" do
      user = insert(:user)

      assert Vercel.get_user_auth_by_installation(user, nil) == nil
      assert Vercel.get_user_auth_by_installation(user, "") == nil
      assert Vercel.get_user_auth_by_installation(user, ["icfg"]) == nil
      assert Vercel.get_user_auth_by_installation(user, "icfg" <> <<0>>) == nil
    end

    test "create_auth/2 with valid data creates a auth" do
      user = insert(:user)
      assert {:ok, %Auth{} = auth} = Vercel.create_auth(user, @valid_attrs)
      assert auth.access_token == "some access_token"
      assert auth.installation_id == "some installation_id"
      assert auth.team_id == "some team_id"
      assert auth.token_type == "some token_type"
      assert auth.vercel_user_id == "some vercel_user_id"
    end

    test "create_auth/2 with invalid data returns error changeset" do
      user = insert(:user)
      assert {:error, %Ecto.Changeset{}} = Vercel.create_auth(user, @invalid_attrs)
    end

    test "update_auth/2 with valid data updates the auth" do
      auth = auth_fixture()
      assert {:ok, %Auth{} = auth} = Vercel.update_auth(auth, @update_attrs)
      assert auth.access_token == "some updated access_token"
      assert auth.installation_id == "some updated installation_id"
      assert auth.team_id == "some updated team_id"
      assert auth.token_type == "some updated token_type"
      assert auth.vercel_user_id == "some updated vercel_user_id"
    end

    test "update_auth/2 with invalid data returns error changeset" do
      auth = auth_fixture()
      assert {:error, %Ecto.Changeset{}} = Vercel.update_auth(auth, @invalid_attrs)
      assert auth == Vercel.get_auth_by(id: auth.id)
    end

    test "change_auth/1 returns a auth changeset" do
      auth = auth_fixture()
      assert %Ecto.Changeset{} = Vercel.change_auth(auth)
    end

    for status <- [204, 403] do
      test "delete_auth/1 deletes the auth when Vercel responds #{status}" do
        auth = auth_fixture()
        stub(Tesla, :delete, fn _client, _url -> {:ok, %Tesla.Env{status: unquote(status)}} end)

        assert {:ok, %Auth{}} = Vercel.delete_auth(auth)
        assert Vercel.get_auth_by(id: auth.id) == nil
      end
    end

    test "delete_auth/1 keeps the auth when Vercel returns another status" do
      auth = auth_fixture()
      stub(Tesla, :delete, fn _client, _url -> {:ok, %Tesla.Env{status: 500}} end)

      assert {:error, :vercel_api_error} = Vercel.delete_auth(auth)
      assert Vercel.get_auth_by(id: auth.id) == auth
    end

    test "delete_auth/1 keeps the auth and returns the error when the Vercel request fails" do
      auth = auth_fixture()
      stub(Tesla, :delete, fn _client, _url -> {:error, :timeout} end)

      assert {:error, :timeout} = Vercel.delete_auth(auth)
      assert Vercel.get_auth_by(id: auth.id) == auth
    end
  end
end
