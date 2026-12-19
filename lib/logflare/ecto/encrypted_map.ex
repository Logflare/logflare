defmodule Logflare.Ecto.EncryptedMap do
  @moduledoc """
  An Ecto type that stores a map as encrypted JSON in a binary column.
  """

  use Ecto.Type

  alias Logflare.Vault

  @type t :: map()

  @impl Ecto.Type
  def type, do: :binary

  @impl Ecto.Type
  def cast(value) when is_map(value), do: {:ok, value}
  def cast(_value), do: :error

  @impl Ecto.Type
  def dump(value) when is_map(value) do
    with {:ok, json} <- Jason.encode(value), do: {:ok, Vault.encrypt(json)}
  end

  def dump(_value), do: :error

  @impl Ecto.Type
  def load(value) when is_binary(value) do
    with {:ok, json} <- Vault.decrypt(value),
         {:ok, map} <- Jason.decode(json) do
      {:ok, map}
    else
      _ -> :error
    end
  end

  def load(_value), do: :error

  @impl Ecto.Type
  def embed_as(_format), do: :dump
end
