defmodule Ecto.UUID.Atom do
  @moduledoc """
  UUID Atom type for Ecto.

  Values loaded from the database are atoms. Casting accepts only the 36-character UUID text form
  and returns its atom when that atom already exists, and the lowercase UUID string otherwise, so
  client-supplied UUIDs never create atoms. Both forms dump to the same database value.
  """

  @behaviour Ecto.Type

  import Logflare.Utils.Guards, only: [is_atom_value: 1]

  @type t :: atom() | String.t()

  defguardp is_atom_or_binary(value) when is_atom_value(value) or is_binary(value)

  @impl Ecto.Type
  def type, do: :string

  @impl Ecto.Type
  @spec cast(term()) :: {:ok, t()} | :error
  def cast(value) when is_atom(value), do: {:ok, value}

  def cast(<<_::288>> = value) do
    with {:ok, uuid} <- Ecto.UUID.cast(value) do
      {:ok, existing_atom_or_string(uuid)}
    end
  end

  def cast(_), do: :error

  @impl Ecto.Type
  def autogenerate, do: String.to_atom(Ecto.UUID.generate())

  @impl Ecto.Type
  def load(value) do
    with {:ok, value} <- Ecto.UUID.load(value) do
      {:ok, String.to_atom(value)}
    end
  end

  @impl Ecto.Type
  @spec dump(term()) :: {:ok, binary()} | :error
  def dump(value) when is_atom(value) do
    value
    |> Atom.to_string()
    |> Ecto.UUID.dump()
  end

  def dump(value) when is_binary(value), do: Ecto.UUID.dump(value)

  def dump(_), do: :error

  @impl Ecto.Type
  def embed_as(_) do
    :self
  end

  @impl Ecto.Type
  @spec equal?(term(), term()) :: boolean()
  def equal?(term1, term2) when is_atom(term1) and is_atom(term2) do
    term1 === term2
  end

  def equal?(term1, term2) when is_atom_or_binary(term1) and is_atom_or_binary(term2) do
    to_string(term1) == to_string(term2)
  end

  def equal?(_term1, _term2), do: false

  @spec existing_atom_or_string(String.t()) :: t()
  defp existing_atom_or_string(uuid) do
    String.to_existing_atom(uuid)
  rescue
    ArgumentError -> uuid
  end
end
