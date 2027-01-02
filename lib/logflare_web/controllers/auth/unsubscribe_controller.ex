defmodule LogflareWeb.Auth.UnsubscribeController do
  use LogflareWeb, :controller

  alias Logflare.Auth
  alias Logflare.Sources
  alias Logflare.Sources.Source

  def unsubscribe(conn, params), do: apply_token(conn, params)
  def unsubscribe_stranger(conn, params), do: apply_token(conn, params)
  def unsubscribe_team_user(conn, params), do: apply_token(conn, params)

  # These links don't need a sign-in, so the token says what to change and for whom.
  defp apply_token(conn, %{"id" => source_id, "token" => token}) do
    with {:ok, %{source_id: id} = claims} <- Auth.verify_unsubscribe_token(token),
         true <- to_string(id) == source_id,
         %Source{} = source <- Sources.get(id) do
      changeset =
        Source.update_by_user_changeset(source, %{
          notifications: notification_changes(source.notifications, claims)
        })

      update_source(conn, changeset)
    else
      {:error, :expired} -> error_and_redirect(conn, "That link is expired!")
      _invalid -> error_and_redirect(conn, "Bad link!")
    end
  end

  @spec notification_changes(struct(), Auth.unsubscribe_claims()) :: map()
  defp notification_changes(_notifications, %{type: :user_email}),
    do: %{user_email_notifications: false}

  defp notification_changes(_notifications, %{type: :user_schema}),
    do: %{user_schema_update_notifications: false}

  defp notification_changes(notifications, %{type: :team_user_email, recipient: id}),
    do: %{team_user_ids_for_email: remove_id(notifications.team_user_ids_for_email, id)}

  defp notification_changes(notifications, %{type: :team_user_schema, recipient: id}) do
    %{
      team_user_ids_for_schema_updates:
        remove_id(notifications.team_user_ids_for_schema_updates, id)
    }
  end

  defp notification_changes(notifications, %{type: :other_email, recipient: email}) do
    %{other_email_notifications: filter_email(email, notifications.other_email_notifications)}
  end

  defp remove_id(ids, id), do: Enum.reject(ids, &(&1 == to_string(id)))

  defp update_source(conn, changeset) do
    case Sources.update_source(changeset) do
      {:ok, _source} ->
        conn
        |> put_flash(:info, "Unsubscribed!")
        |> redirect(to: ~p"/auth/login")

      {:error, _changeset} ->
        error_and_redirect(
          conn,
          "Something went wrong! Please contact support if this continues."
        )
    end
  end

  defp error_and_redirect(conn, message) do
    conn
    |> put_flash(:error, message)
    |> redirect(to: ~p"/auth/login")
  end

  defp filter_email(_email, other_emails) when is_nil(other_emails), do: nil

  defp filter_email(email, other_emails) when is_binary(other_emails) do
    String.split(other_emails, ",")
    |> Enum.map(fn e -> String.trim(e) end)
    |> Enum.filter(fn e -> e != email end)
    |> Enum.join(", ")
  end
end
