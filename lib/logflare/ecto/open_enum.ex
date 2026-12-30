defmodule Logflare.Ecto.OpenEnum do
  @moduledoc """
  `Ecto.Enum` that loads a stored value outside `:values` as `{:unknown, value}` instead of
  failing the whole query. "Open" as in protobuf's open enums, which keep unrecognized values.

  Takes the same options as `Ecto.Enum`:

      field :kind, Logflare.Ecto.OpenEnum, values: [:a, :b]

  Use it for a column that a newer release may fill with values an older release doesn't know,
  so the older release can still load those rows during a rolling deploy or after a rollback.
  Cast accepts only `:values`. Dump also accepts a loaded `{:unknown, value}` and writes `value`
  back unchanged. The `Ecto.Enum` reflection functions, such as `Ecto.Enum.values/2`, don't
  accept fields of this type.
  """

  use Ecto.ParameterizedType

  @type t :: atom() | {:unknown, String.t() | integer()}

  @impl Ecto.ParameterizedType
  defdelegate init(opts), to: Ecto.Enum

  @impl Ecto.ParameterizedType
  defdelegate type(params), to: Ecto.Enum

  @impl Ecto.ParameterizedType
  defdelegate cast(data, params), to: Ecto.Enum

  @impl Ecto.ParameterizedType
  def load(data, loader, params) do
    case Ecto.Enum.load(data, loader, params) do
      :error -> {:ok, {:unknown, data}}
      loaded -> loaded
    end
  end

  @impl Ecto.ParameterizedType
  def dump({:unknown, data}, _dumper, _params), do: {:ok, data}
  def dump(data, dumper, params), do: Ecto.Enum.dump(data, dumper, params)

  @impl Ecto.ParameterizedType
  defdelegate equal?(a, b, params), to: Ecto.Enum

  @impl Ecto.ParameterizedType
  defdelegate embed_as(format, params), to: Ecto.Enum

  @impl Ecto.ParameterizedType
  def format(params) do
    params
    |> Ecto.Enum.format()
    |> String.replace_prefix("#Ecto.Enum", "#" <> inspect(__MODULE__))
  end
end
