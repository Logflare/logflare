defmodule Ecto.UUID.AtomTest do
  use ExUnit.Case, async: true

  defp refute_atom_exists(string) do
    assert_raise ArgumentError, fn -> String.to_existing_atom(string) end
  end

  describe "cast/1" do
    test "returns an atom as is" do
      assert Ecto.UUID.Atom.cast(:some_atom) == {:ok, :some_atom}
    end

    test "returns the existing atom for a UUID string that has one" do
      uuid = Ecto.UUID.generate()
      atom = String.to_atom(uuid)

      assert Ecto.UUID.Atom.cast(uuid) == {:ok, atom}
    end

    test "returns a UUID string without an atom as a string and creates no atom" do
      uuid = Ecto.UUID.generate()

      assert Ecto.UUID.Atom.cast(uuid) == {:ok, uuid}
      refute_atom_exists(uuid)
    end

    test "lowercases an uppercase UUID string" do
      uuid = Ecto.UUID.generate()
      upcased = String.upcase(uuid)

      assert Ecto.UUID.Atom.cast(upcased) == {:ok, uuid}
      refute_atom_exists(upcased)
      refute_atom_exists(uuid)
    end

    test "returns the existing atom for an uppercase UUID string whose lowercase form has one" do
      uuid = Ecto.UUID.generate()
      atom = String.to_atom(uuid)

      assert Ecto.UUID.Atom.cast(String.upcase(uuid)) == {:ok, atom}
    end

    test "rejects strings that are not UUIDs and creates no atom" do
      value = "not-a-uuid-#{System.unique_integer([:positive])}"

      assert Ecto.UUID.Atom.cast(value) == :error
      assert Ecto.UUID.Atom.cast("") == :error
      refute_atom_exists(value)
    end

    test "rejects a raw 16-byte binary" do
      assert Ecto.UUID.Atom.cast("abcdefghijklmnop") == :error
      assert Ecto.UUID.Atom.cast(Ecto.UUID.bingenerate()) == :error
    end

    test "rejects a 36-byte string that is not a UUID" do
      assert Ecto.UUID.Atom.cast(String.duplicate("z", 36)) == :error
    end

    test "rejects other terms" do
      assert Ecto.UUID.Atom.cast(123) == :error
      assert Ecto.UUID.Atom.cast(%{}) == :error
      assert Ecto.UUID.Atom.cast([]) == :error
    end
  end

  describe "dump/1" do
    test "dumps a UUID atom and its string to the same binary" do
      uuid = Ecto.UUID.generate()
      {:ok, binary} = Ecto.UUID.dump(uuid)

      assert Ecto.UUID.Atom.dump(uuid) == {:ok, binary}
      assert Ecto.UUID.Atom.dump(String.to_atom(uuid)) == {:ok, binary}
    end

    test "rejects values that are not UUIDs" do
      assert Ecto.UUID.Atom.dump("not-a-uuid") == :error
      assert Ecto.UUID.Atom.dump(:"not-a-uuid") == :error
      assert Ecto.UUID.Atom.dump(123) == :error
    end
  end

  describe "load/1" do
    test "loads a stored UUID as an atom" do
      uuid = Ecto.UUID.generate()
      {:ok, binary} = Ecto.UUID.dump(uuid)

      assert Ecto.UUID.Atom.load(binary) == {:ok, String.to_atom(uuid)}
    end
  end

  describe "equal?/2" do
    test "compares atoms" do
      uuid = Ecto.UUID.generate()
      atom = String.to_atom(uuid)

      assert Ecto.UUID.Atom.equal?(atom, atom)
      refute Ecto.UUID.Atom.equal?(atom, String.to_atom(Ecto.UUID.generate()))
    end

    test "compares a UUID atom with a UUID string" do
      uuid = Ecto.UUID.generate()
      atom = String.to_atom(uuid)

      assert Ecto.UUID.Atom.equal?(atom, uuid)
      assert Ecto.UUID.Atom.equal?(uuid, atom)
      refute Ecto.UUID.Atom.equal?(atom, Ecto.UUID.generate())
    end

    test "compares UUID strings" do
      uuid = Ecto.UUID.generate()

      assert Ecto.UUID.Atom.equal?(uuid, uuid)
      refute Ecto.UUID.Atom.equal?(uuid, Ecto.UUID.generate())
    end

    test "treats nil as different from a UUID" do
      uuid = Ecto.UUID.generate()

      assert Ecto.UUID.Atom.equal?(nil, nil)
      refute Ecto.UUID.Atom.equal?(nil, uuid)
      refute Ecto.UUID.Atom.equal?(String.to_atom(uuid), nil)
    end

    test "does not treat nil or booleans as equal to their string forms" do
      refute Ecto.UUID.Atom.equal?(nil, "")
      refute Ecto.UUID.Atom.equal?("", nil)
      refute Ecto.UUID.Atom.equal?(true, "true")
      refute Ecto.UUID.Atom.equal?("false", false)
    end
  end

  test "cast -> dump -> load returns the source atom for an unseen UUID string" do
    uuid = Ecto.UUID.generate()

    assert {:ok, ^uuid} = Ecto.UUID.Atom.cast(uuid)
    assert {:ok, binary} = Ecto.UUID.Atom.dump(uuid)
    assert {:ok, atom} = Ecto.UUID.Atom.load(binary)
    assert Atom.to_string(atom) == uuid
  end
end
