defmodule LogflareWeb.UserController do
  use LogflareWeb, :controller
  use OpenApiSpex.ControllerSpecs

  use PhoenixHTMLHelpers

  require Logger

  plug LogflareWeb.Plugs.AuthMustBeOwner

  plug :refuse_managed_settings when action in [:update]
  plug :refuse_managed_account when action in [:delete, :change_owner]

  alias Logflare.Billing.Stripe
  alias Logflare.Google.BigQuery.GCPConfig
  alias Logflare.ManagedBy
  alias Logflare.TeamUsers
  alias Logflare.User
  alias Logflare.Users
  alias LogflareWeb.ManagedByHelpers
  alias LogflareWeb.OpenApi.NoContent
  alias LogflareWeb.OpenApi.One
  alias LogflareWeb.OpenApi.Unauthorized
  alias LogflareWeb.OpenApi.UnprocessableEntity
  alias LogflareWeb.OpenApiSchemas.AccountParams
  alias LogflareWeb.OpenApiSchemas.User, as: UserSchema

  action_fallback(LogflareWeb.Api.FallbackController)

  tags(["management"])

  operation(:api_show,
    summary: "Fetch account",
    responses: %{200 => One.response(UserSchema)}
  )

  operation(:api_update,
    summary: "Update account",
    description: """
    Sets the account settings, the team name (`"team": {"name": "..."}`), `managed_by` and
    `managed_by_url`. Send only these writable fields: any other field, such as a read-only
    field of the `GET` response, returns a 422. The writable fields of a `GET` response, sent
    back unchanged, change nothing.

    `null` for a BigQuery setting means the Logflare default. `null` for
    `bigquery_processed_bytes_limit` resets it to the default. A boolean setting cannot be
    `null`. A Free plan cannot change a `bigquery_*` setting. `PATCH` returns 204, `PUT` returns
    the account.
    """,
    request_body: AccountParams.params(),
    responses: %{
      200 => One.response(UserSchema),
      204 => NoContent.response(),
      401 => Unauthorized.response(),
      422 => UnprocessableEntity.response()
    }
  )

  operation(:new_api_key, false)
  operation(:edit, false)
  operation(:update, false)
  operation(:unlock, false)
  operation(:change_owner, false)
  operation(:delete, false)

  @spec api_show(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def api_show(%{assigns: %{user: %User{id: id}}} = conn, _params) do
    json(conn, Users.get_api_view(id))
  end

  @spec api_update(Plug.Conn.t(), map()) :: Plug.Conn.t() | {:error, Ecto.Changeset.t()}
  def api_update(%{body_params: params} = conn, _params) do
    case unknown_fields(params) do
      errors when map_size(errors) == 0 ->
        update_account_by_api(conn, params)

      errors ->
        conn
        |> put_status(422)
        |> json(%{errors: errors})
    end
  end

  @spec update_account_by_api(Plug.Conn.t(), map()) ::
          Plug.Conn.t() | {:error, Ecto.Changeset.t()}
  defp update_account_by_api(%{assigns: %{user: user}} = conn, params) do
    with {:ok, _updated} <- Users.update_account_by_api(user, params) do
      Logger.info("user audit: user account updated through the API",
        action: "user.api_update",
        user_id: user.id,
        user_email: user.email,
        params: inspect(params)
      )

      case conn.method do
        "PATCH" -> send_resp(conn, 204, "")
        "PUT" -> json(conn, Users.get_api_view(user.id))
      end
    end
  end

  @spec unknown_fields(map()) :: map()
  defp unknown_fields(params) do
    params
    |> Map.keys()
    |> Kernel.--(api_fields())
    |> Map.new(&{&1, ["is not allowed"]})
    |> put_unknown_team_fields(params)
  end

  @spec put_unknown_team_fields(map(), map()) :: map()
  defp put_unknown_team_fields(errors, %{"team" => team_params}) when is_map(team_params) do
    case Map.keys(team_params) -- ["name"] do
      [] -> errors
      unknown -> Map.put(errors, "team", Map.new(unknown, &{&1, ["is not allowed"]}))
    end
  end

  defp put_unknown_team_fields(errors, %{"team" => _team_params}),
    do: Map.put(errors, "team", ["must be an object"])

  defp put_unknown_team_fields(errors, _params), do: errors

  @spec api_fields() :: [String.t()]
  defp api_fields do
    Enum.map(
      User.account_settings_fields() ++ [:managed_by, :managed_by_url, :team],
      &Atom.to_string/1
    )
  end

  def edit(%{assigns: %{user: user}} = conn, _params) do
    changeset = User.user_allowed_changeset(user, %{})

    render(conn, "edit.html",
      changeset: changeset,
      user: user,
      service_account: GCPConfig.service_account() || ""
    )
  end

  def update(%{assigns: %{plan: %{name: "Free"}, user: user}} = conn, %{
        "user" => %{"bigquery_project_id" => _id}
      }) do
    Logger.warning("user audit: BigQuery backend update blocked for free plan",
      action: "user.bq_update_blocked",
      user_id: user.id,
      user_email: user.email
    )

    message = [
      "Please ",
      PhoenixHTMLHelpers.Link.link("upgrade to a paid plan",
        to: ~p"/billing/edit"
      ),
      " to setup your own BigQuery backend."
    ]

    conn
    |> put_flash(:error, message)
    |> redirect(to: ~p"/account/edit")
  end

  def update(%{assigns: %{user: user}} = conn, %{"user" => params}) do
    case Users.update_account(user, params) do
      {:ok, _updated_user} ->
        Logger.info("user audit: user account updated",
          action: "user.update",
          user_id: user.id,
          user_email: user.email,
          params: inspect(params)
        )

        conn
        |> put_flash(:info, "Account updated!")
        |> redirect(to: ~p"/account/edit")

      {:error, changeset} ->
        Logger.warning("user audit: user account update failed",
          action: "user.update_failed",
          user_id: user.id,
          user_email: user.email,
          params: inspect(params),
          errors: inspect(changeset.errors)
        )

        conn
        |> put_flash(:error, "Something went wrong! See below for errors.")
        |> put_status(406)
        |> render("edit.html",
          changeset: changeset,
          user: conn.assigns.user,
          service_account: GCPConfig.service_account() || ""
        )
    end
  end

  def delete(
        %{assigns: %{user: %User{billing_account: %{stripe_customer: stripe_customer}} = user}} =
          conn,
        _params
      ) do
    Logger.info("user audit: user account deletion requested",
      action: "user.delete",
      user_id: user.id,
      user_email: user.email,
      has_stripe_customer: true
    )

    with {:ok, _user} <- Users.delete_user(user),
         {:ok, _response} <- Stripe.delete_customer(stripe_customer) do
      Logger.info("user audit: user account deleted",
        action: "user.deleted",
        user_id: user.id,
        user_email: user.email
      )

      conn
      |> configure_session(drop: true)
      |> redirect(to: ~p"/auth/login?#{%{user_deleted: true}}")
    else
      _err ->
        Logger.error("user audit: user account deletion failed",
          action: "user.delete_failed",
          user_id: user.id,
          user_email: user.email
        )

        conn
        |> put_flash(
          :error,
          "Something went wrong! Please try again and contact support if this continues."
        )
        |> render("edit.html")
    end
  end

  def delete(%{assigns: %{user: user}} = conn, _params) do
    Logger.info("user audit: user account deletion requested",
      action: "user.delete",
      user_id: user.id,
      user_email: user.email,
      has_stripe_customer: false
    )

    case Users.delete_user(user) do
      {:ok, _user} ->
        Logger.info("user audit: user account deleted",
          action: "user.deleted",
          user_id: user.id,
          user_email: user.email
        )

        conn
        |> configure_session(drop: true)
        |> redirect(to: ~p"/auth/login?#{%{user_deleted: true}}")

      _err ->
        Logger.error("user audit: user account deletion failed",
          action: "user.delete_failed",
          user_id: user.id,
          user_email: user.email
        )

        conn
        |> put_flash(
          :error,
          "Something went wrong! Please try again and contact support if this continues."
        )
        |> render("edit.html")
    end
  end

  def new_api_key(conn, _params) do
    case conn.params["undo"] do
      "true" ->
        %{assigns: %{user: user}} = conn
        new_api_key = user.old_api_key
        old_api_key = user.api_key
        auth_params = %{api_key: new_api_key, old_api_key: old_api_key}

        Users.update_user_all_fields(user, auth_params)

        Logger.info("user audit: API key restored",
          action: "user.api_key_restored",
          user_id: user.id,
          user_email: user.email
        )

        conn
        |> put_flash(:info, "API key restored!")
        |> redirect(to: ~p"/dashboard")

      nil ->
        %{assigns: %{user: user}} = conn
        new_api_key = :crypto.strong_rand_bytes(12) |> Base.url_encode64() |> binary_part(0, 12)
        old_api_key = user.api_key
        auth_params = %{api_key: new_api_key, old_api_key: old_api_key}

        Users.update_user_all_fields(user, auth_params)

        Logger.info("user audit: API key reset",
          action: "user.api_key_reset",
          user_id: user.id,
          user_email: user.email
        )

        conn
        |> put_flash(:info, [
          "API key reset! ",
          link("Undo?", to: Routes.user_path(conn, :new_api_key, undo: true))
        ])
        |> redirect(to: ~p"/dashboard")
    end
  end

  def change_owner(%{assigns: %{user: _user}} = conn, %{"user" => %{"team_user_id" => ""}}) do
    conn
    |> put_flash(:error, "Please select a team member!")
    |> redirect(to: Routes.user_path(conn, :edit) <> "#change-account-owner")
  end

  def change_owner(%{assigns: %{user: user}} = conn, %{"user" => %{"team_user_id" => id}}) do
    team_user = TeamUsers.get_team_user(id)
    user = Users.preload_team(user)

    if is_nil(team_user) or team_user.team_id != user.team.id do
      Logger.warning("user audit: unauthorized ownership transfer attempt",
        action: "user.change_owner_unauthorized",
        user_id: user.id,
        user_email: user.email,
        target_team_user_id: id
      )

      conn
      |> put_flash(:error, "Not authorized to transfer ownership to this team member")
      |> redirect(to: Routes.user_path(conn, :edit) <> "#change-account-owner")
    else
      with {:ok, new_owner} <- Users.change_owner(team_user, user),
           {:ok, _resp} <- TeamUsers.delete_team_user(team_user) do
        maybe_update_stripe_customer(user.billing_account, new_owner)

        Logger.info("user audit: account ownership transferred",
          action: "user.change_owner",
          user_id: user.id,
          user_email: user.email,
          new_owner_id: new_owner.id,
          new_owner_email: new_owner.email,
          team_user_id: id
        )

        conn
        |> put_flash(:info, "Owner successfully changed!")
        |> redirect(to: Routes.user_path(conn, :edit) <> "#team-members")
      else
        {:error, changeset} ->
          Logger.error("user audit: ownership transfer failed",
            action: "user.change_owner_failed",
            user_id: user.id,
            user_email: user.email,
            target_team_user_id: id,
            errors: inspect(changeset.errors)
          )

          change_owner_error_response(conn, changeset)

        _err ->
          Logger.error("user audit: ownership transfer failed",
            action: "user.change_owner_failed",
            user_id: user.id,
            user_email: user.email,
            target_team_user_id: id
          )

          conn
          |> put_flash(:error, "Something went wrong. Please contact support if this continues.")
          |> redirect(to: Routes.user_path(conn, :edit) <> "#change-account-owner")
      end
    end
  end

  defp maybe_update_stripe_customer(nil, _new_owner), do: :ok

  defp maybe_update_stripe_customer(billing_account, new_owner) do
    Stripe.update_customer(billing_account.stripe_customer, %{email: new_owner.email})
  end

  defp change_owner_error_response(conn, changeset) do
    case List.first(changeset.errors) do
      {:email, {"has already been taken", _data}} ->
        conn
        |> put_flash(
          :error,
          "This email address is associated with a Logflare account already. Login with this user and delete the `Account` then try again."
        )
        |> redirect(to: Routes.user_path(conn, :edit) <> "#change-account-owner")

      _ ->
        conn
        |> put_flash(
          :error,
          "Something went wrong. Please contact support if this continues."
        )
        |> redirect(to: Routes.user_path(conn, :edit) <> "#change-account-owner")
    end
  end

  @spec unlock(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def unlock(%{assigns: %{user: user}} = conn, _params) do
    case ManagedBy.unlock(user) do
      {:ok, _user} ->
        Logger.info("user audit: account unlocked",
          action: "user.unlock",
          user_id: user.id,
          user_email: user.email
        )

        conn
        |> put_flash(:info, "Account unlocked. You can change it here now.")
        |> redirect(to: ~p"/account/edit")

      {:error, _changeset} ->
        conn
        |> put_flash(:error, "Could not unlock the account.")
        |> redirect(to: ~p"/account/edit")
    end
  end

  @spec refuse_managed_settings(Plug.Conn.t(), term()) :: Plug.Conn.t()
  defp refuse_managed_settings(
         %{assigns: %{user: user}, params: %{"user" => params}} = conn,
         _opts
       )
       when is_map(params) do
    user
    |> ManagedBy.check_account_settings(params)
    |> refuse_when_managed(conn)
  end

  defp refuse_managed_settings(conn, _opts), do: conn

  @spec refuse_managed_account(Plug.Conn.t(), term()) :: Plug.Conn.t()
  defp refuse_managed_account(%{assigns: %{user: user}} = conn, _opts) do
    user
    |> ManagedBy.check_account_unmanaged()
    |> refuse_when_managed(conn)
  end

  @spec refuse_when_managed(:ok | {:error, {:managed_account, ManagedBy.lock()}}, Plug.Conn.t()) ::
          Plug.Conn.t()
  defp refuse_when_managed(:ok, conn), do: conn

  defp refuse_when_managed({:error, {:managed_account, lock}}, conn) do
    conn
    |> ManagedByHelpers.put_managed_account_flash(lock)
    |> redirect(to: ~p"/account/edit")
    |> halt()
  end
end
