defmodule LogflareWeb.Auth.UnsubscribeControllerTest do
  use LogflareWeb.ConnCase, async: true

  alias Logflare.AccountEmail
  alias Logflare.Auth
  alias Logflare.Sources

  setup do
    insert(:plan)
    user = insert(:user)
    source = insert(:source, user: user)

    {:ok, user: user, source: source}
  end

  describe "links in emails" do
    setup %{user: user} do
      team = insert(:team, user: user)
      team_user = insert(:team_user, team: team)
      other_team_user = insert(:team_user, team: team)
      ids = [to_string(team_user.id), to_string(other_team_user.id)]

      notifications = %{
        user_email_notifications: true,
        user_schema_update_notifications: true,
        team_user_ids_for_email: ids,
        team_user_ids_for_schema_updates: ids,
        other_email_notifications: "one@example.com, two@example.com"
      }

      [source, other_source] =
        for _ <- 1..2 do
          {:ok, source} =
            Sources.update_source(insert(:source, user: user), %{notifications: notifications})

          source
        end

      schema = TestUtils.default_bq_schema()
      other_id = [to_string(other_team_user.id)]

      emails = [
        {AccountEmail.source_notification(user, 1, source), %{user_email_notifications: false}},
        {AccountEmail.source_notification(team_user, 1, source),
         %{team_user_ids_for_email: other_id}},
        {AccountEmail.source_notification_for_others("one@example.com", 1, source),
         %{other_email_notifications: "two@example.com"}},
        {AccountEmail.schema_updated(user, source, schema, schema),
         %{user_schema_update_notifications: false}},
        {AccountEmail.schema_updated(team_user, source, schema, schema),
         %{team_user_ids_for_schema_updates: other_id}}
      ]

      %{emails: emails, source: source, other_source: other_source, notifications: notifications}
    end

    test "turn off one notification for the recipient", %{
      conn: conn,
      emails: emails,
      source: source,
      notifications: notifications
    } do
      for {email, change} <- emails do
        Sources.update_source(Sources.get(source.id), %{notifications: notifications})

        conn = get(conn, unsubscribe_path(email))

        assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Unsubscribed!"

        assert source.id |> Sources.get() |> notification_settings() ==
                 Map.merge(notifications, change)
      end
    end

    test "work only for their own source", %{
      conn: conn,
      emails: emails,
      source: source,
      other_source: other_source,
      notifications: notifications
    } do
      for {email, _change} <- emails do
        path =
          email
          |> unsubscribe_path()
          |> String.replace("/sources/#{source.id}/", "/sources/#{other_source.id}/")

        conn = get(conn, path)

        assert Phoenix.Flash.get(conn.assigns.flash, :error) == "Bad link!"
        assert other_source.id |> Sources.get() |> notification_settings() == notifications
      end
    end

    test "are separate from sign-in links", %{conn: conn, emails: emails} do
      for {email, _change} <- emails do
        token = email |> unsubscribe_path() |> URI.parse() |> Map.get(:path) |> Path.basename()
        conn = post(conn, ~p"/auth/login/email/verify", %{token: token})

        assert redirected_to(conn) == ~p"/auth/login"
        refute get_session(conn, :current_email)
      end
    end

    test "need an unsubscribe token", %{
      conn: conn,
      source: source,
      user: user,
      notifications: notifications
    } do
      for token <- [Auth.gen_email_token(user.email), Auth.gen_invite_token(user.id)],
          path <- [
            ~p"/sources/#{source.id}/unsubscribe/#{token}",
            ~p"/sources/#{source.id}/unsubscribe/#{token}?type=user",
            ~p"/sources/#{source.id}/unsubscribe/stranger/#{token}",
            ~p"/sources/#{source.id}/unsubscribe/team-member/#{token}"
          ] do
        conn = get(conn, path)

        assert Phoenix.Flash.get(conn.assigns.flash, :error) == "Bad link!"
        assert source.id |> Sources.get() |> notification_settings() == notifications
      end
    end

    test "show an error when the source is gone", %{
      conn: conn,
      emails: [{email, _change} | _],
      source: source
    } do
      Logflare.Repo.delete!(source)
      conn = get(conn, unsubscribe_path(email))

      assert Phoenix.Flash.get(conn.assigns.flash, :error) == "Bad link!"
    end

    defp unsubscribe_path(email) do
      [url] = Regex.run(~r{https?://\S+/unsubscribe/\S+}, email.text_body)
      uri = URI.parse(url)
      if uri.query, do: "#{uri.path}?#{uri.query}", else: uri.path
    end

    defp notification_settings(source) do
      Map.take(source.notifications, [
        :user_email_notifications,
        :user_schema_update_notifications,
        :team_user_ids_for_email,
        :team_user_ids_for_schema_updates,
        :other_email_notifications
      ])
    end
  end

  describe "unsubscribe/2" do
    test "unsubscribes team user from schema updates with valid token", %{
      conn: conn,
      source: source
    } do
      team_user = insert(:team_user, email: "teamuser@example.com")

      {:ok, source} =
        Sources.update_source(source, %{
          notifications: %{
            team_user_ids_for_schema_updates: [to_string(team_user.id)]
          }
        })

      token =
        Auth.gen_unsubscribe_token(%{
          type: :team_user_schema,
          source_id: source.id,
          recipient: team_user.id
        })

      conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/#{token}?type=team_user")

      assert redirected_to(conn) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Unsubscribed!"

      assert updated_source = Sources.get(source.id)
      assert updated_source.notifications.team_user_ids_for_schema_updates == []
    end

    test "unsubscribes user from schema update notifications with valid token", %{
      conn: conn,
      source: source,
      user: user
    } do
      {:ok, source} =
        Sources.update_source(source, %{
          notifications: %{
            user_schema_update_notifications: true
          }
        })

      token =
        Auth.gen_unsubscribe_token(%{
          type: :user_schema,
          source_id: source.id,
          recipient: user.id
        })

      conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/#{token}?type=user")

      assert redirected_to(conn) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Unsubscribed!"

      assert updated_source = Sources.get(source.id)
      assert updated_source.notifications.user_schema_update_notifications == false
    end

    test "unsubscribes user from emails notifications with valid token", %{
      conn: conn,
      source: source,
      user: user
    } do
      {:ok, source} =
        Sources.update_source(source, %{
          notifications: %{
            user_schema_update_notifications: true
          }
        })

      token =
        Auth.gen_unsubscribe_token(%{type: :user_email, source_id: source.id, recipient: user.id})

      conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/#{token}")

      assert redirected_to(conn) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Unsubscribed!"

      assert updated_source = Sources.get(source.id)
      assert updated_source.notifications.user_email_notifications == false
    end

    test "returns error for expired token", %{conn: conn, source: source} do
      invalid_token = "expired_token"

      pid = self()

      Phoenix.Token
      |> expect(:verify, fn _, _, token, _ ->
        send(pid, {:verified_token, token})
        {:error, :expired}
      end)

      conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/#{invalid_token}")

      TestUtils.retry_assert(fn ->
        assert_received {:verified_token, ^invalid_token}
      end)

      assert redirected_to(conn) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :error) == "That link is expired!"
    end

    test "returns error for invalid token", %{conn: conn, source: source} do
      invalid_token = "invalid_token_123"

      conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/#{invalid_token}")

      assert redirected_to(conn) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :error) == "Bad link!"
    end

    for type <- ["user", "team_user"] do
      test "returns error for expired token for #{type}", %{conn: conn, source: source} do
        type = unquote(type)
        invalid_token = "expired_token"

        pid = self()

        Phoenix.Token
        |> expect(:verify, fn _, _, token, _ ->
          send(pid, {:verified_token, token})
          {:error, :expired}
        end)

        conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/#{invalid_token}?type=#{type}")

        TestUtils.retry_assert(fn ->
          assert_received {:verified_token, ^invalid_token}
        end)

        assert redirected_to(conn) == ~p"/auth/login"
        assert Phoenix.Flash.get(conn.assigns.flash, :error) == "That link is expired!"
      end

      test "returns error for invalid token for #{type}", %{conn: conn, source: source} do
        type = unquote(type)
        invalid_token = "invalid_token_123"

        conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/#{invalid_token}?type=#{type}")

        assert redirected_to(conn) == ~p"/auth/login"
        assert Phoenix.Flash.get(conn.assigns.flash, :error) == "Bad link!"
      end
    end
  end

  describe "unsubscribe_stranger/2" do
    test "unsubscribes stranger email from notifications with valid token", %{
      conn: conn,
      source: source
    } do
      stranger_email = "stranger@example.com"

      {:ok, source} =
        Sources.update_source(source, %{
          notifications: %{
            other_email_notifications:
              "stranger@example.com, another@example.com, another_one@example.com"
          }
        })

      token =
        Auth.gen_unsubscribe_token(%{
          type: :other_email,
          source_id: source.id,
          recipient: stranger_email
        })

      conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/stranger/#{token}")

      assert redirected_to(conn) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Unsubscribed!"

      assert updated_source = Sources.get(source.id)

      assert updated_source.notifications.other_email_notifications ==
               "another@example.com, another_one@example.com"
    end

    test "handles nil other_email_notifications", %{conn: conn, source: source} do
      stranger_email = "stranger@example.com"

      {:ok, source} =
        Sources.update_source(source, %{
          notifications: %{
            other_email_notifications: nil
          }
        })

      token =
        Auth.gen_unsubscribe_token(%{
          type: :other_email,
          source_id: source.id,
          recipient: stranger_email
        })

      conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/stranger/#{token}")

      assert redirected_to(conn) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Unsubscribed!"

      assert updated_source = Sources.get(source.id)
      assert updated_source.notifications.other_email_notifications == nil
    end

    test "returns error for expired token", %{conn: conn, source: source} do
      invalid_token = "expired_token"

      pid = self()

      Phoenix.Token
      |> expect(:verify, fn _, _, token, _ ->
        send(pid, {:verified_token, token})
        {:error, :expired}
      end)

      conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/stranger/#{invalid_token}")

      TestUtils.retry_assert(fn ->
        assert_received {:verified_token, ^invalid_token}
      end)

      assert redirected_to(conn) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :error) == "That link is expired!"
    end

    test "returns error for invalid token", %{conn: conn, source: source} do
      invalid_token = "invalid_token_123"

      conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/stranger/#{invalid_token}")

      assert redirected_to(conn) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :error) == "Bad link!"
    end
  end

  describe "unsubscribe_team_user/2" do
    setup do
      team_user = insert(:team_user, email: "teamuser@example.com")

      %{team_user: team_user}
    end

    test "unsubscribes team user from email notifications with valid token", %{
      conn: conn,
      source: source,
      team_user: team_user
    } do
      {:ok, source} =
        Sources.update_source(source, %{
          notifications: %{
            team_user_ids_for_email: [to_string(team_user.id)]
          }
        })

      token =
        Auth.gen_unsubscribe_token(%{
          type: :team_user_email,
          source_id: source.id,
          recipient: team_user.id
        })

      conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/team-member/#{token}")

      assert redirected_to(conn) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Unsubscribed!"

      assert updated_source = Sources.get(source.id)
      assert updated_source.notifications.team_user_ids_for_email == []
    end

    test "removes only matching team user from notifications list", %{
      conn: conn,
      source: source,
      team_user: team_user
    } do
      other_team_user = insert(:team_user, email: "other@example.com")

      {:ok, source} =
        Sources.update_source(source, %{
          notifications: %{
            team_user_ids_for_email: [to_string(team_user.id), to_string(other_team_user.id)]
          }
        })

      token =
        Auth.gen_unsubscribe_token(%{
          type: :team_user_email,
          source_id: source.id,
          recipient: team_user.id
        })

      conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/team-member/#{token}")

      assert redirected_to(conn) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :info) == "Unsubscribed!"

      assert updated_source = Sources.get(source.id)

      assert updated_source.notifications.team_user_ids_for_email == [
               to_string(other_team_user.id)
             ]
    end

    test "returns error for expired token", %{conn: conn, source: source} do
      invalid_token = "expired_token"

      pid = self()

      Phoenix.Token
      |> expect(:verify, fn _, _, token, _ ->
        send(pid, {:verified_token, token})
        {:error, :expired}
      end)

      conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/team-member/#{invalid_token}")

      TestUtils.retry_assert(fn ->
        assert_received {:verified_token, ^invalid_token}
      end)

      assert redirected_to(conn) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :error) == "That link is expired!"
    end

    test "returns error for invalid token", %{conn: conn, source: source} do
      invalid_token = "invalid_token_123"

      conn = get(conn, ~p"/sources/#{source.id}/unsubscribe/team-member/#{invalid_token}")

      assert redirected_to(conn) == ~p"/auth/login"
      assert Phoenix.Flash.get(conn.assigns.flash, :error) == "Bad link!"
    end
  end
end
