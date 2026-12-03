defmodule LogflareWeb.AuthController do
  use LogflareWeb, :controller

  alias Logflare.Auth
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.ManagedBy
  alias Logflare.TeamMembers
  alias Logflare.TeamUsers
  alias Logflare.Teams
  alias Logflare.Users
  alias Logflare.Vercel
  alias LogflareWeb.ErrorView

  require Logger

  def logout(conn, _params) do
    conn
    |> configure_session(drop: true)
    |> put_resp_cookie("_logflare_last_provider", "", max_age: 0)
    |> put_resp_cookie("_logflare_team_user_id", "", max_age: 0)
    |> put_resp_cookie("_logflare_user_id", "", max_age: 0)
    |> redirect(to: Routes.auth_path(conn, :login))
  end

  def login(conn, _params) do
    last_provider = conn.cookies["_logflare_last_provider"]

    user = %{provider: last_provider}

    conn
    |> maybe_flash_invite_message()
    |> maybe_flash_account_deleted()
    |> render("login.html", last_login: user)
  end

  def check_invite_token_and_signin(conn, auth_params) do
    TeamMembers.claim_invites(auth_params)

    case get_session(conn, :invite_token) do
      nil ->
        signin(conn, auth_params)

      invite_token ->
        case Auth.verify_email_token(invite_token) do
          {:ok, invited_by_team_id} ->
            invited_signin(conn, auth_params, invited_by_team_id)

          {:error, :expired} ->
            conn
            |> put_flash(:error, "That invite link is expired!")
            |> put_session(:invite_token, nil)
            |> redirect(to: Routes.auth_path(conn, :login))

          {:error, _reason} ->
            conn
            |> put_flash(
              :error,
              "There is an issue with this invite link. Get a new invite link and try again!"
            )
            |> put_session(:invite_token, nil)
            |> redirect(to: Routes.auth_path(conn, :login))
        end
    end
  end

  def invited_signin(conn, auth_params, invited_by_team_id) do
    team = Teams.get_team!(invited_by_team_id) |> Teams.preload_user()
    invited_by_user = team.user
    invitee_exists_as_owner? = invited_by_user.email == auth_params.email

    if invitee_exists_as_owner? do
      conn
      |> put_flash(:error, "You are already the owner for this account!")
      |> put_session(:invite_token, nil)
      |> signin(auth_params)
    else
      signin_unmanaged_invitee(conn, auth_params, team)
    end
  end

  defp signin_unmanaged_invitee(conn, auth_params, team) do
    case ManagedBy.check_account_unmanaged(team.user) do
      :ok ->
        signin_invitee(conn, auth_params, team)

      {:error, {:managed_account, lock}} ->
        signin_managed_invitee(conn, auth_params, team, lock)
    end
  end

  defp signin_managed_invitee(conn, auth_params, team, %{managed_by: managed_by}) do
    if TeamMembers.member?(team, auth_params) do
      signin_invitee(conn, auth_params, team)
    else
      conn
      |> put_flash(
        :error,
        "This invite link does not work. #{managed_by} manages the members of this team. Ask the account owner to add your email."
      )
      |> put_session(:invite_token, nil)
      |> redirect(to: Routes.auth_path(conn, :login))
    end
  end

  def signin_invitee(conn, auth_params, team) do
    case TeamUsers.insert_or_update_team_user(team, auth_params) do
      {:ok, team_user} ->
        BigQueryAdaptor.update_iam_policy()
        BigQueryAdaptor.patch_dataset_access(team.user)

        conn
        |> put_flash(:info, "Welcome to Logflare!")
        |> put_session(:current_email, team_user.email)
        |> put_session(:invite_token, nil)
        |> redirect(to: ~p"/dashboard")

      {:error, :limit_reached} ->
        conn
        |> put_flash(
          :error,
          "Team member limit reached. Please contact the account owner for support."
        )
        |> put_session(:invite_token, nil)
        |> redirect(to: Routes.auth_path(conn, :login))

      {:error, _changeset} ->
        conn
        |> put_flash(
          :error,
          "There was an issue siging into this team. If this continues please contact support."
        )
        |> put_session(:invite_token, nil)
        |> redirect(to: Routes.auth_path(conn, :login))
    end
  end

  def single_tenant_signin(conn, _) do
    if Logflare.SingleTenant.single_tenant?() do
      user = Logflare.SingleTenant.get_default_user()
      redirect = get_session(conn, :redirect_to, ~p"/dashboard")

      conn
      |> delete_session(:redirect_to)
      |> put_user_session(user)
      |> redirect(to: redirect)
    else
      conn
      |> put_status(:not_found)
      |> put_view(ErrorView)
      |> render("404.html")
      |> halt()
    end
  end

  def create_and_sign_in(%{assigns: %{team_user: team_user}} = conn, _params) do
    {:ok, user} =
      team_user
      |> Map.take([:email, :email_preferred, :provider, :image, :name, :provider_uid, :token])
      |> Users.insert_user()

    auth_params =
      Map.take(user, [:email, :email_preferred, :provider, :image, :name, :provider_uid, :token])

    signin(conn, auth_params)
  end

  defp signin(conn, auth_params) do
    team_users = TeamUsers.list_team_users_by_and_preload(email: auth_params.email)
    user = Users.get_by(email: auth_params.email)
    handle_sign_in(team_users, user, conn, auth_params)
  end

  # Handles team user sign in
  defp handle_sign_in([team_user | _], nil, conn, auth_params) do
    user = Users.get(team_user.team.user_id)

    case TeamUsers.insert_or_update_team_user(team_user.team, auth_params) do
      {:ok, team_user} ->
        BigQueryAdaptor.update_iam_policy()
        BigQueryAdaptor.patch_dataset_access(user)

        conn
        |> put_flash(:info, "Welcome back!")
        |> put_session(:current_email, team_user.email)
        |> redirect(to: ~p"/dashboard")

      {:error, _} ->
        conn
        |> put_flash(
          :error,
          "There was an error signing in. Please contact support if this continues."
        )
        |> redirect(to: Routes.auth_path(conn, :login))
    end
  end

  # Handles individual sign in
  defp handle_sign_in(_, _, conn, auth_params) do
    case Users.insert_or_update_user(auth_params) do
      {:ok, user} ->
        conn
        |> put_flash(:info, "Thanks for signing up! Now create a source!")
        |> put_user_session(user)
        |> redirect(to: Routes.source_path(conn, :new, signup: true))

      {:ok_found_user, user} ->
        BigQueryAdaptor.update_iam_policy(user)
        BigQueryAdaptor.patch_dataset_access(user)

        conn = put_user_session(conn, user)
        oauth_params = get_session(conn, :oauth_params)
        vercel_setup_params = get_session(conn, :vercel_setup)

        cond do
          oauth_params ->
            redirect_for_oauth(conn, user)

          vercel_setup_params ->
            redirect_for_vercel(conn, user)

          true ->
            conn
            |> put_flash(:info, "Welcome back!")
            |> redirect(to: ~p"/dashboard")
        end

      {:error, reason} ->
        Logger.error("Unhandled sign in error", error_string: inspect(reason))

        message = "Error signing in. Please contact support to resolve this issue."

        conn
        |> put_flash(:error, message)
        |> redirect(to: Routes.auth_path(conn, :login))
    end
  end

  def redirect_for_vercel(conn, user) do
    vercel_setup_params = get_session(conn, :vercel_setup)
    auth_params = vercel_setup_params["auth_params"]
    install_id = auth_params["installation_id"]

    {:ok, _auth} = Vercel.find_by_or_create_auth([installation_id: install_id], user, auth_params)

    conn
    |> put_session(:vercel_setup, nil)
    |> redirect(external: vercel_setup_params["next"])
  end

  def redirect_for_oauth(conn, user) do
    oauth_params =
      conn
      |> get_session(:oauth_params)
      |> Map.take(~w(client_id redirect_uri response_type scope state))

    conn
    |> put_session(:user_id, user.id)
    |> put_session(:oauth_params, nil)
    |> redirect(to: Routes.oauth_authorization_path(conn, :new, oauth_params))
  end

  defp maybe_flash_account_deleted(conn) do
    cond do
      conn.params["user_deleted"] ->
        put_flash(conn, :info, "Your account has been deleted!")

      conn.params["team_user_deleted"] ->
        put_flash(conn, :info, "Your member profile has been deleted!")

      true ->
        conn
    end
  end

  defp maybe_flash_invite_message(conn) do
    cond do
      invite_token = conn.params["invite_token"] ->
        conn
        |> put_session(:invite_token, invite_token)
        |> put_flash(:info, "You've been invited to sign into Logflare!")

      get_session(conn, :invite_token) ->
        conn
        |> put_flash(:info, "You've been invited to sign into Logflare!")

      true ->
        conn
    end
  end

  defp put_user_session(conn, user) do
    conn =
      if get_session(conn, :current_email) == user.email do
        conn
      else
        delete_session(conn, :last_switched_team_id)
      end

    put_session(conn, :current_email, user.email)
  end
end
