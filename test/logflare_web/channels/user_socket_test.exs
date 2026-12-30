defmodule LogflareWeb.UserSocketTest do
  use LogflareWeb.ChannelCase

  alias Logflare.Auth
  alias Logflare.Repo
  alias Logflare.Sources.Source.ChannelTopics
  alias LogflareWeb.SourceChannel
  alias LogflareWeb.UserSocket

  setup do
    insert(:plan)
    :ok
  end

  describe "SourceChannelpublic_token authorization" do
    test "a signed public token can subscribe to its own source channel" do
      user = insert(:user)

      source =
        insert(:source, user: user, public_token: Logflare.TestUtils.random_string())

      signed = Auth.gen_public_source_token(source.public_token)

      {:ok, socket} =
        Phoenix.ChannelTest.connect(UserSocket, %{
          "token" => "undefined",
          "public_token" => signed
        })

      assert {:ok, _, socket} =
               subscribe_and_join(socket, SourceChannel, "source:#{source.token}")

      ChannelTopics.broadcast_new(build(:log_event, source: source, message: "own-public-msg"))

      event = "source:#{source.token}:new"
      assert_push(^event, %{body: %{"event_message" => "own-public-msg"}})

      leave(socket)
    end

    test "a signed public token cannot subscribe to a different source channel" do
      public_user = insert(:user)
      victim_user = insert(:user)

      public_source =
        insert(:source, user: public_user, public_token: Logflare.TestUtils.random_string())

      victim_source = insert(:source, user: victim_user)

      signed_public_token = Auth.gen_public_source_token(public_source.public_token)

      {:ok, socket} =
        Phoenix.ChannelTest.connect(UserSocket, %{
          "token" => "undefined",
          "public_token" => signed_public_token
        })

      assert {:error, %{reason: "Not authorized!"}} =
               subscribe_and_join(socket, SourceChannel, "source:#{victim_source.token}")
    end

    test "a signed public token is refused for a token that is not a UUID" do
      source =
        insert(:source, user: insert(:user), public_token: Logflare.TestUtils.random_string())

      socket = connect_public_socket(source)

      assert {:error, %{reason: "Not authorized!"}} =
               subscribe_and_join(socket, SourceChannel, "source:not-a-uuid")
    end

    test "a signed public token is refused for its own source token in uppercase" do
      source =
        insert(:source,
          user: insert(:user),
          token: "c0ffee00-abcd-4ef0-9abc-def012345678",
          public_token: Logflare.TestUtils.random_string()
        )

      socket = connect_public_socket(source)
      token = source.token |> to_string() |> String.upcase()
      refute token == to_string(source.token)

      assert {:error, %{reason: "Not authorized!"}} =
               subscribe_and_join(socket, SourceChannel, "source:#{token}")
    end

    test "a signed empty public token cannot subscribe to a source with an empty public token" do
      source = insert(:source, user: insert(:user), public_token: "")
      socket = connect_public_socket(source)

      assert {:error, %{reason: "Not authorized!"}} =
               subscribe_and_join(socket, SourceChannel, "source:#{source.token}")
    end
  end

  describe "SourceChannel user token authorization" do
    setup context do
      user = insert(:user)
      source = insert(:source, Keyword.merge([user: user], Map.get(context, :source_attrs, [])))

      {:ok, socket} =
        Phoenix.ChannelTest.connect(UserSocket, %{
          "token" => Auth.gen_user_socket_token(user.id),
          "public_token" => "undefined"
        })

      [socket: socket, source: source]
    end

    test "a user can join their own source channel", %{socket: socket, source: source} do
      assert {:ok, _, socket} =
               subscribe_and_join(socket, SourceChannel, "source:#{source.token}")

      leave(socket)
    end

    test "a user cannot join another user's source channel", %{socket: socket} do
      other_source = insert(:source, user: insert(:user))

      assert {:error, %{reason: "Not authorized!"}} =
               subscribe_and_join(socket, SourceChannel, "source:#{other_source.token}")
    end

    test "an unknown source token is refused without creating an atom", %{socket: socket} do
      token = Ecto.UUID.generate()
      assert_raise ArgumentError, fn -> String.to_existing_atom(token) end

      assert {:error, %{reason: "Not authorized!"}} =
               subscribe_and_join(socket, SourceChannel, "source:#{token}")

      assert_raise ArgumentError, fn -> String.to_existing_atom(token) end
    end

    @tag source_attrs: [token: "c0ffee00-abcd-4ef0-9abc-def012345678"]
    test "a user's own source token in uppercase is refused", %{socket: socket, source: source} do
      token = source.token |> to_string() |> String.upcase()
      refute token == to_string(source.token)

      assert {:error, %{reason: "Not authorized!"}} =
               subscribe_and_join(socket, SourceChannel, "source:#{token}")
    end

    test "a token that is not a UUID is refused", %{socket: socket} do
      token = "not-a-uuid-#{System.unique_integer([:positive])}"

      assert {:error, %{reason: "Not authorized!"}} =
               subscribe_and_join(socket, SourceChannel, "source:#{token}")
    end
  end

  describe "SourceChannel admin authorization" do
    setup do
      [admin: insert(:user, admin: true), foreign: insert(:source, user: insert(:user))]
    end

    test "an admin token joins any source channel until admin is revoked", %{
      admin: admin,
      foreign: foreign
    } do
      socket = connect_user_socket(Auth.gen_user_socket_token(admin.id, true))

      assert {:ok, _, _} = subscribe_and_join(socket, SourceChannel, "source:#{foreign.token}")

      Repo.update!(Ecto.Changeset.change(admin, admin: false))

      assert {:error, %{reason: "Not authorized!"}} =
               subscribe_and_join(socket, SourceChannel, "source:#{foreign.token}")
    end

    test "a legacy token without the admin claim cannot use admin access", %{
      admin: admin,
      foreign: foreign
    } do
      own = insert(:source, user: admin)
      legacy = Phoenix.Token.sign(LogflareWeb.Endpoint, "logflare user socket auth", admin.id)
      socket = connect_user_socket(legacy)

      assert {:ok, _, _} = subscribe_and_join(socket, SourceChannel, "source:#{own.token}")

      assert {:error, %{reason: "Not authorized!"}} =
               subscribe_and_join(socket, SourceChannel, "source:#{foreign.token}")
    end
  end

  defp connect_user_socket(token) do
    {:ok, socket} =
      Phoenix.ChannelTest.connect(UserSocket, %{"token" => token, "public_token" => "undefined"})

    socket
  end

  describe "user token salt namespacing" do
    test "a signed invite token cannot be replayed as a user socket token" do
      victim_user = insert(:user)

      invite_owner = insert(:user)
      invite_team = insert(:team, id: victim_user.id, user: invite_owner)
      signed_invite_token = Auth.gen_invite_token(invite_team.id)

      assert :error =
               Phoenix.ChannelTest.connect(UserSocket, %{
                 "token" => signed_invite_token,
                 "public_token" => "undefined"
               })
    end

    test "a public source token cannot be replayed as a user socket token" do
      victim_user = insert(:user)
      _victim_source = insert(:source, user: victim_user)

      # Sign the victim's id under the public-source salt - should NOT verify as a user token.
      forged = Auth.gen_public_source_token(victim_user.id)

      assert :error =
               Phoenix.ChannelTest.connect(UserSocket, %{
                 "token" => forged,
                 "public_token" => "undefined"
               })
    end

    test "a legitimately signed user socket token connects" do
      user = insert(:user)
      token = Auth.gen_user_socket_token(user.id)

      assert {:ok, _socket} =
               Phoenix.ChannelTest.connect(UserSocket, %{
                 "token" => token,
                 "public_token" => "undefined"
               })
    end
  end

  test "both undefined should fail" do
    assert :error =
             Phoenix.ChannelTest.connect(UserSocket, %{
               "token" => "undefined",
               "public_token" => "undefined"
             })
  end

  defp connect_public_socket(source) do
    {:ok, socket} =
      Phoenix.ChannelTest.connect(UserSocket, %{
        "token" => "undefined",
        "public_token" => Auth.gen_public_source_token(source.public_token)
      })

    socket
  end
end
