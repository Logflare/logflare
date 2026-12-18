defmodule Logflare.Ecto.OpenEnumTest do
  use ExUnit.Case, async: true

  alias Logflare.Ecto.OpenEnum

  @type_spec Ecto.ParameterizedType.init(OpenEnum, values: [:known, :other])

  test "load" do
    assert {:ok, :known} = Ecto.Type.load(@type_spec, "known")
    assert {:ok, {:unknown, "retired"}} = Ecto.Type.load(@type_spec, "retired")
    assert {:ok, nil} = Ecto.Type.load(@type_spec, nil)
  end

  test "dump" do
    assert {:ok, "known"} = Ecto.Type.dump(@type_spec, :known)
    assert {:ok, "retired"} = Ecto.Type.dump(@type_spec, {:unknown, "retired"})
    assert :error = Ecto.Type.dump(@type_spec, :retired)
    assert :error = Ecto.Type.dump(@type_spec, "known")
  end

  test "cast" do
    assert {:ok, :known} = Ecto.Type.cast(@type_spec, :known)
    assert {:ok, :known} = Ecto.Type.cast(@type_spec, "known")
    assert {:error, _} = Ecto.Type.cast(@type_spec, "retired")
    assert {:error, _} = Ecto.Type.cast(@type_spec, {:unknown, "retired"})
  end

  test "format" do
    assert Ecto.Type.format(@type_spec) ==
             "#Logflare.Ecto.OpenEnum<values: [:known, :other]>"
  end
end
