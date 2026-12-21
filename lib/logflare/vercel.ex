defmodule Logflare.Vercel do
  @moduledoc false

  import Logflare.Utils.Guards, only: [is_db_id: 1, is_non_empty_binary: 1]

  alias Logflare.Repo
  alias Logflare.User
  alias Logflare.Vercel.Auth
  alias __MODULE__

  def find_by_or_create_auth(kv, user, attrs \\ %{}) do
    case get_auth_by(kv) do
      nil -> create_auth(user, attrs)
      auth -> {:ok, auth}
    end
  end

  @doc """
  Returns the list of vercel_auths.

  ## Examples

      iex> list_vercel_auths()
      [%Auth{}, ...]

  """
  def list_vercel_auths do
    Repo.all(Auth)
  end

  def get_auth_by(kv), do: Repo.get_by(Auth, kv)

  @doc """
  Gets one of the given user's auths by id. Returns `nil` when the id is malformed or not in the user's auths.
  """
  @spec get_user_auth(User.t(), term()) :: Auth.t() | nil
  def get_user_auth(%User{id: user_id}, auth_id) do
    case Ecto.Type.cast(:id, auth_id) do
      {:ok, id} when is_db_id(id) -> Repo.get_by(Auth, id: id, user_id: user_id)
      _ -> nil
    end
  end

  @doc """
  Gets one of the given user's auths by Vercel installation id. Returns `nil` when the installation id is malformed or not in the user's auths.
  """
  @spec get_user_auth_by_installation(User.t(), term()) :: Auth.t() | nil
  def get_user_auth_by_installation(%User{id: user_id}, installation_id)
      when is_non_empty_binary(installation_id) do
    case :binary.match(installation_id, <<0>>) do
      :nomatch -> Repo.get_by(Auth, installation_id: installation_id, user_id: user_id)
      _ -> nil
    end
  end

  def get_user_auth_by_installation(%User{}, _installation_id), do: nil

  @doc """
  Creates a auth.

  ## Examples

      iex> create_auth(%{field: value})
      {:ok, %Auth{}}

      iex> create_auth(%{field: bad_value})
      {:error, %Ecto.Changeset{}}

  """
  def create_auth(user, attrs \\ %{}) do
    user
    |> Ecto.build_assoc(:vercel_auths)
    |> Auth.changeset(attrs)
    |> Repo.insert()
  end

  @doc """
  Updates a auth.

  ## Examples

      iex> update_auth(auth, %{field: new_value})
      {:ok, %Auth{}}

      iex> update_auth(auth, %{field: bad_value})
      {:error, %Ecto.Changeset{}}

  """
  def update_auth(%Auth{} = auth, attrs) do
    auth
    |> Auth.changeset(attrs)
    |> Repo.update()
  end

  @doc """
  Removes the integration configuration on Vercel, then deletes the auth.

  The auth is kept when Vercel returns an unexpected status or the request fails.

  ## Examples

      iex> delete_auth(auth)
      {:ok, %Auth{}}

      iex> delete_auth(auth)
      {:error, :vercel_api_error}

  """
  @spec delete_auth(Auth.t()) :: {:ok, Auth.t()} | {:error, term()}
  def delete_auth(%Auth{} = auth) do
    resp =
      auth
      |> Vercel.Client.new()
      |> Vercel.Client.delete_configuration(auth.installation_id)

    case resp do
      {:ok, %Tesla.Env{status: status}} when status in [204, 403] -> Repo.delete(auth)
      {:ok, %Tesla.Env{}} -> {:error, :vercel_api_error}
      {:error, _reason} = error -> error
    end
  end

  @doc """
  Returns an `%Ecto.Changeset{}` for tracking auth changes.

  ## Examples

      iex> change_auth(auth)
      %Ecto.Changeset{data: %Auth{}}

  """
  def change_auth(%Auth{} = auth, attrs \\ %{}) do
    Auth.changeset(auth, attrs)
  end
end
