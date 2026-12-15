defmodule Logflare.Utils.NumberFormat do
  @moduledoc """
  Number formatting helpers.
  """

  @doc """
  Groups the digits of a whole number in thousands, separated by commas.
  Floats are rounded to the nearest whole number first.

  ### Example
    iex> delimit(12345678)
    "12,345,678"
  """
  @spec delimit(integer() | float() | nil) :: String.t() | nil
  def delimit(nil), do: nil
  def delimit(number) when is_float(number), do: number |> round() |> delimit()
  def delimit(number) when is_integer(number) and number < 0, do: "-" <> delimit(-number)

  def delimit(number) when is_integer(number) do
    number
    |> Integer.to_string()
    |> String.reverse()
    |> String.replace(~r/(\d{3})(?=\d)/, "\\1,")
    |> String.reverse()
  end
end
