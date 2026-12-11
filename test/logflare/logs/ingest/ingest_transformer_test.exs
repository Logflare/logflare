defmodule Logflare.Logs.IngestTransformerTest do
  @moduledoc false
  use ExUnit.Case
  use ExUnitProperties

  import Logflare.Logs.IngestTransformers

  alias Logflare.Logs.Ingest.MetadataCleaner

  describe "BQ spec transformations" do
    test "transformations order is correct" do
      log_params = %{"metadata" => %{"level1" => %{"level2" => %{"status-code" => 200}}}}

      assert transform(log_params, :to_bigquery_column_spec) == %{
               "metadata" => %{"level1" => %{"level2" => %{"_status_code" => 200}}}
             }
    end

    @batch [
      %{
        "metadata" => %{
          "level-1-dashed-key" => "value",
          "level1" => %{
            "level2" => %{
              "dashed-key" => "value"
            }
          }
        }
      },
      %{
        "metadata" => %{
          "level1" => [
            %{
              "level2" => %{
                "dashed-key-more-dashes" => "value"
              }
            }
          ]
        }
      },
      %{
        "metadata" => %{
          "level1" => [
            %{
              "level2" => %{
                "dashed-key-more-dashes" => "value"
              }
            }
          ]
        }
      }
    ]
    test "dashes to underscores" do
      assert Enum.map(@batch, &transform(&1, [:dashes_to_underscores])) == [
               %{
                 "metadata" => %{
                   "level1" => %{"level2" => %{"_dashed_key" => "value"}},
                   "_level_1_dashed_key" => "value"
                 }
               },
               %{
                 "metadata" => %{
                   "level1" => [%{"level2" => %{"_dashed_key_more_dashes" => "value"}}]
                 }
               },
               %{
                 "metadata" => %{
                   "level1" => [%{"level2" => %{"_dashed_key_more_dashes" => "value"}}]
                 }
               }
             ]
    end

    @batch [
      %{
        "metadata" => %{
          "1level_key" => %{
            "2level_key" => %{
              "3level_key" => "value"
            }
          }
        }
      },
      %{
        "metadata" => %{
          "1level_key" => [
            %{
              "2level_key" => %{
                "3level_key" => "value"
              }
            }
          ]
        }
      },
      %{
        "metadata" => %{
          "1level" => [
            %{
              "2level" => %{
                "311level_key" => "value",
                "312level_key" => "value"
              }
            }
          ]
        }
      }
    ]
    test "alter leading numbers" do
      assert Enum.map(@batch, &transform(&1, [:alter_leading_numbers])) == [
               %{
                 "metadata" => %{
                   "_1level_key" => %{"_2level_key" => %{"_3level_key" => "value"}}
                 }
               },
               %{
                 "metadata" => %{
                   "_1level_key" => [%{"_2level_key" => %{"_3level_key" => "value"}}]
                 }
               },
               %{
                 "metadata" => %{
                   "_1level" => [
                     %{"_2level" => %{"_311level_key" => "value", "_312level_key" => "value"}}
                   ]
                 }
               }
             ]
    end

    @batch [
      %{
        "metadata" => %{
          "level_1_key_!@#$%%^&*(" => %{
            "level_2_key+{}:\"<>?\"" => %{"threelevel_key" => "value"}
          }
        }
      },
      %{
        "metadata" => %{
          "1level_key" => [
            %{
              "2level_key" => %{
                "3level_key ,.~" => "value"
              }
            }
          ]
        }
      },
      %{
        "metadata" => %{
          "1level" => [
            %{
              "2level" => %{
                "3!!level_key" => "value"
              }
            }
          ]
        }
      }
    ]
    test "alphanumeric only" do
      assert Enum.map(@batch, &transform(&1, [:alphanumeric_only])) == [
               %{
                 "metadata" => %{
                   "_level_1_key___________" => %{
                     "_level_2_key_________" => %{"threelevel_key" => "value"}
                   }
                 }
               },
               %{
                 "metadata" => %{
                   "1level_key" => [%{"2level_key" => %{"_3level_key____" => "value"}}]
                 }
               },
               %{"metadata" => %{"1level" => [%{"2level" => %{"_3__level_key" => "value"}}]}}
             ]
    end

    @batch [
      %{
        "metadata" => %{
          "level_1_key_" => %{
            "_FILE_level_2_key_FILE_" => %{"threelevel_key" => "value"}
          }
        }
      },
      %{
        "metadata" => %{
          "_PARTITION_1level_key" => [
            %{"_FILE_2level_key_PARTITION_" => %{"3level_key" => "value"}}
          ]
        }
      },
      %{
        "metadata" => %{
          "_TABLE_1level" => [
            %{"2level" => %{"3level_key" => "value"}}
          ]
        }
      }
    ]
    test "strip bq prefixes" do
      assert Enum.map(@batch, &transform(&1, [:strip_bq_prefixes])) == [
               %{
                 "metadata" => %{
                   "level_1_key_" => %{
                     "__FILE_level_2_key_FILE_" => %{"threelevel_key" => "value"}
                   }
                 }
               },
               %{
                 "metadata" => %{
                   "__PARTITION_1level_key" => [
                     %{"__FILE_2level_key_PARTITION_" => %{"3level_key" => "value"}}
                   ]
                 }
               },
               %{"metadata" => %{"__TABLE_1level" => [%{"2level" => %{"3level_key" => "value"}}]}}
             ]
    end

    @batch [
      %{
        "metadata" => %{
          "123456789" => %{
            "12345678901234" => %{"12345" => "value"}
          }
        }
      },
      %{
        "metadata" => %{
          "123456789" => %{
            "12345678901234" => %{"12345" => "value"}
          }
        }
      },
      %{
        "metadata" => %{
          "123456789" => [
            %{
              "12345678901234" => %{"12345" => "value"}
            }
          ]
        }
      }
    ]

    test "max length" do
      assert Enum.map(@batch, &transform(&1, [{:field_length, max: 5}])) == [
               %{"_metad" => %{"_12345" => %{"_12345" => %{"12345" => "value"}}}},
               %{"_metad" => %{"_12345" => %{"_12345" => %{"12345" => "value"}}}},
               %{"_metad" => %{"_12345" => [%{"_12345" => %{"12345" => "value"}}]}}
             ]
    end
  end

  describe ":to_bigquery_column_spec fused pipeline" do
    test "already-valid keys pass through unchanged" do
      log = %{"safe_key" => %{"already_underscored" => "v"}}
      assert transform(log, :to_bigquery_column_spec) == log
    end

    test "non-binary keys are returned as-is" do
      log = %{:atom_key => "v", 42 => "v"}
      assert transform(log, :to_bigquery_column_spec) == log
    end

    test "empty-string keys pass through" do
      assert transform(%{"" => "v"}, :to_bigquery_column_spec) == %{"" => "v"}
    end

    test "escapes every BigQuery-reserved prefix by prepending one underscore" do
      log = %{
        "_TABLE_x" => 1,
        "_FILE_x" => 1,
        "_PARTITIONx" => 1,
        "_PARTITION_x" => 1,
        "_ROW_TIMESTAMPx" => 1,
        "__ROOT__x" => 1,
        "_COLIDENTIFIERx" => 1,
        "_CHANGE_SEQUENCE_NUMBERx" => 1,
        "_CHANGE_TYPEx" => 1,
        "_CHANGE_TIMESTAMPx" => 1
      }

      assert transform(log, :to_bigquery_column_spec) == %{
               "__TABLE_x" => 1,
               "__FILE_x" => 1,
               "__PARTITIONx" => 1,
               "__PARTITION_x" => 1,
               "__ROW_TIMESTAMPx" => 1,
               "___ROOT__x" => 1,
               "__COLIDENTIFIERx" => 1,
               "__CHANGE_SEQUENCE_NUMBERx" => 1,
               "__CHANGE_TYPEx" => 1,
               "__CHANGE_TIMESTAMPx" => 1
             }
    end

    test "only treats reserved prefix when it appears at the start of the key" do
      assert transform(%{"x_TABLE_y" => 1}, :to_bigquery_column_spec) == %{"x_TABLE_y" => 1}
    end

    test "reserved prefix with empty suffix still gets prepended" do
      assert transform(%{"_TABLE_" => 1}, :to_bigquery_column_spec) == %{"__TABLE_" => 1}
    end

    test "leading digit gets a prepended underscore" do
      log = %{"1foo" => 1, "9bar" => 1}
      assert transform(log, :to_bigquery_column_spec) == %{"_1foo" => 1, "_9bar" => 1}
    end

    test "dashes are replaced with underscores and a leading underscore is prepended" do
      log = %{"a-b" => 1, "a-b-c" => 1, "--" => 1}

      assert transform(log, :to_bigquery_column_spec) == %{
               "_a_b" => 1,
               "_a_b_c" => 1,
               "___" => 1
             }
    end

    test "non-alphanumeric bytes are replaced and a leading underscore is prepended" do
      log = %{"foo!" => 1, "a b" => 1, "x.y" => 1}
      assert transform(log, :to_bigquery_column_spec) == %{"_foo_" => 1, "_a_b" => 1, "_x_y" => 1}
    end

    test "multibyte UTF-8 codepoints each collapse to a single underscore" do
      # BigQuery standard column names are ASCII [A-Za-z0-9_] and must be valid
      # UTF-8. "é" is one codepoint outside that set, so it becomes "_"; the
      # non-alnum match then prepends a single leading underscore.
      assert transform(%{"é" => 1}, :to_bigquery_column_spec) == %{"__" => 1}
    end

    test "non-ASCII keys produce valid UTF-8, encodable column names" do
      for key <- ["é", "日本語", "🚀", "ßðemoji😀", "naïve-café"] do
        [transformed] = transform(%{key => 1}, :to_bigquery_column_spec) |> Map.keys()
        assert String.valid?(transformed), "#{inspect(transformed)} is not valid UTF-8"
        assert {:ok, _} = Jason.encode(%{transformed => 1})
        assert transformed =~ ~r/\A[A-Za-z0-9_]*\z/
      end
    end

    test "invalid-UTF-8 keys do not crash and still produce valid column names" do
      # Production keys arrive as valid UTF-8 (JSON/protobuf), but the walk must
      # not crash on a stray byte; the fallback clause replaces it with "_".
      for key <- [<<0xC3>>, <<0xFF, 0xFE>>, <<"ok", 0xFF, "x">>] do
        [transformed] = transform(%{key => 1}, :to_bigquery_column_spec) |> Map.keys()
        assert String.valid?(transformed), "#{inspect(transformed)} is not valid UTF-8"
        assert {:ok, _} = Jason.encode(%{transformed => 1})
        assert transformed =~ ~r/\A[A-Za-z0-9_]*\z/
      end
    end

    test "dash prepend suppresses the leading-digit prepend" do
      assert transform(%{"1-key" => 1}, :to_bigquery_column_spec) == %{"_1_key" => 1}
    end

    test "bq prefix prepend suppresses the leading-digit prepend" do
      assert transform(%{"_TABLE_1foo" => 1}, :to_bigquery_column_spec) == %{"__TABLE_1foo" => 1}
    end

    test "bq prefix + dash both prepend (two leading underscores)" do
      assert transform(%{"_TABLE_-foo" => 1}, :to_bigquery_column_spec) ==
               %{"___TABLE__foo" => 1}
    end

    test "leading digit + non-alnum both prepend (two leading underscores)" do
      assert transform(%{"1key!" => 1}, :to_bigquery_column_spec) == %{"__1key_" => 1}
    end

    test "dash + non-alnum both prepend (two leading underscores)" do
      assert transform(%{"a-b!" => 1}, :to_bigquery_column_spec) == %{"__a_b_" => 1}
    end

    test "dash + non-alnum + leading-digit-suppressed (still two leading underscores)" do
      assert transform(%{"1-key!" => 1}, :to_bigquery_column_spec) == %{"__1_key_" => 1}
    end

    test "reserved prefix + non-alnum both prepend (two leading underscores)" do
      assert transform(%{"_TABLE_a!" => 1}, :to_bigquery_column_spec) == %{"___TABLE_a_" => 1}
    end

    test "leading digit followed by multibyte: digit-prepend + codepoint collapse" do
      # "é" collapses to "_" (non-alnum prepend), and the leading "1" triggers
      # the digit prepend, so two leading underscores stack: "1é" -> "__1_".
      assert transform(%{"1é" => 1}, :to_bigquery_column_spec) == %{"__1_" => 1}
    end

    test "keys at the 128-byte limit pass through untouched" do
      key = String.duplicate("a", 128)
      assert transform(%{key => 1}, :to_bigquery_column_spec) == %{key => 1}
    end

    test "keys over 128 bytes are truncated and prefixed with underscore" do
      key = String.duplicate("a", 129)
      expected = "_" <> String.duplicate("a", 128)
      assert transform(%{key => 1}, :to_bigquery_column_spec) == %{expected => 1}
    end

    test "prefix-induced length growth triggers truncation, dropping the last byte" do
      base = "_TABLE_" <> String.duplicate("a", 121)
      assert byte_size(base) == 128
      expected = "_" <> "__TABLE_" <> String.duplicate("a", 120)
      assert byte_size(expected) == 129
      assert transform(%{base => 1}, :to_bigquery_column_spec) == %{expected => 1}
    end

    test "transformation is idempotent (re-transforming a generated name is a no-op)" do
      # Schema column names must stay stable across re-ingest: a name already
      # produced by the rule must transform to itself.
      for key <- ["user-é", "_TABLE_x", "1é", "日本", "a.b!", "9bad", <<0xC3>>] do
        [once] = transform(%{key => 1}, :to_bigquery_column_spec) |> Map.keys()
        [twice] = transform(%{once => 1}, :to_bigquery_column_spec) |> Map.keys()
        assert once == twice, "#{inspect(key)} -> #{inspect(once)} -> #{inspect(twice)}"
      end
    end
  end

  describe ":clean_to_bigquery_column_spec fused pipeline" do
    test "preserves clean nested payload values" do
      input = %{
        "safe" => %{"nested" => 1, "values" => [true, 2, "three"]},
        "items" => [%{"id" => 1}, %{"id" => 2}],
        :non_binary_key => "kept"
      }

      assert transform(input, :clean_to_bigquery_column_spec) == input
    end

    test "cleans sparse map changes without altering unaffected values" do
      input = %{
        "safe" => %{"kept" => 1, "removed" => nil},
        "bad-key" => %{"nested" => true},
        "items" => [nil, %{"kept" => 2, "removed" => ""}, false]
      }

      assert transform(input, :clean_to_bigquery_column_spec) == %{
               "safe" => %{"kept" => 1},
               "_bad_key" => %{"nested" => true},
               "items" => [%{"kept" => 2}, false]
             }
    end

    test "removes large maps containing only empty values" do
      input = Map.new(1..16, &{"empty_#{&1}", nil})
      assert {%{}, 0} = transform_with_byte_size(input)
    end

    test "normalizes every key in large unsafe-key maps" do
      input = Map.new(1..16, &{"field-#{&1}", &1})

      expected =
        input
        |> MetadataCleaner.deep_reject_nil_and_empty()
        |> transform(:to_bigquery_column_spec)

      assert transform(input, :clean_to_bigquery_column_spec) == expected
    end

    test "retains sequential struct-cleaning behavior" do
      input = %{"date" => ~D[2026-09-13]}

      expected =
        input
        |> MetadataCleaner.deep_reject_nil_and_empty()
        |> transform(:to_bigquery_column_spec)

      assert transform(input, :clean_to_bigquery_column_spec) == expected
    end

    test "propagates changes through deeply nested maps and lists" do
      for depth <- [1, 8, 64, 512], list? <- [false, true] do
        wrap = fn child -> if list?, do: %{"nested" => [child]}, else: %{"nested" => child} end

        input =
          Enum.reduce(1..depth, %{"keep" => false, "drop" => nil}, fn _, acc -> wrap.(acc) end)

        expected = Enum.reduce(1..depth, %{"keep" => false}, fn _, acc -> wrap.(acc) end)

        assert {^expected, 1} = transform_with_byte_size(input)
      end
    end

    test "nested renames do linear work in both sparse and dense maps" do
      for rename_count <- [2, 7] do
        fields = Map.new(1..rename_count, &{"field.#{&1}", true})
        normalized = Map.new(1..rename_count, &{"_field_#{&1}", true})

        reductions =
          for depth <- [6, 12] do
            input =
              Enum.reduce(1..depth, %{"leaf" => true}, fn _, acc -> Map.put(fields, "a", acc) end)

            expected =
              Enum.reduce(1..depth, %{"leaf" => true}, fn _, acc ->
                Map.put(normalized, "a", acc)
              end)

            {:reductions, before_count} = Process.info(self(), :reductions)
            actual = transform_with_byte_size(input)
            {:reductions, after_count} = Process.info(self(), :reductions)

            assert actual === {expected, 1 + depth * rename_count}
            after_count - before_count
          end

        assert [shallow, deep] = reductions
        assert deep < 4 * shallow
      end
    end

    test "shares unchanged maps and subtrees when a sibling changes" do
      shared = Map.new(1..64, &{"field_#{&1}", &1})
      input = %{"shared" => shared, "items" => [%{"id" => 1}, false]}

      expected_bytes = Logflare.LogEvent.body_byte_size(input)
      assert {result, ^expected_bytes} = transform_with_byte_size(input)
      assert :erts_debug.same(input, result)

      assert {cleaned, ^expected_bytes} = transform_with_byte_size(Map.put(input, "drop", nil))
      assert cleaned === input
      assert :erts_debug.same(shared, cleaned["shared"])
    end

    test "propagates list removals, key renames and struct rebuilds" do
      inputs = [
        %{"items" => [%{"id" => 1}, nil, false]},
        %{"items" => [%{"id" => 1}, %{"drop" => nil}, false]},
        %{"items" => [%{"id" => 1}, %{"bad-key" => 2}]},
        %{"items" => [%{"id" => 1}, ~D[2026-10-09]]},
        %{"items" => [[nil, []], [false, %{"bad-key" => 2}]]}
      ]

      for input <- inputs do
        expected =
          input
          |> MetadataCleaner.deep_reject_nil_and_empty()
          |> transform(:to_bigquery_column_spec)

        assert transform(input, :clean_to_bigquery_column_spec) === expected
      end
    end

    test "retains sequential behavior at map-size and mutation-density boundaries" do
      for size <- [1, 4, 8, 15, 16, 17, 31, 32, 33, 64] do
        clean = Map.new(1..size, &{"field_#{&1}", &1})

        inputs = [
          clean,
          Map.new(1..size, &{"field_#{&1}", nil}),
          Map.new(1..size, &{"field-#{&1}", &1}),
          Map.new(1..size, &{"field_#{&1}", if(rem(&1, 2) == 0, do: nil, else: &1)}),
          Map.merge(clean, %{"a!b" => 1, "a?b" => 2, "_a_b" => nil}),
          Map.merge(clean, %{"bad-key" => 1, "_bad_key" => 2}),
          Map.merge(clean, %{1 => false, 1.0 => true, :atom => [nil, 0]})
        ]

        for input <- inputs do
          expected =
            input
            |> MetadataCleaner.deep_reject_nil_and_empty()
            |> transform(:to_bigquery_column_spec)

          expected_bytes = Logflare.LogEvent.body_byte_size(expected)
          assert {^expected, ^expected_bytes} = transform_with_byte_size(input)
        end
      end
    end

    property "matches sequential cleaning and key normalization" do
      check all(input <- log_params_generator()) do
        assert transform(input, :clean_to_bigquery_column_spec) ==
                 input
                 |> MetadataCleaner.deep_reject_nil_and_empty()
                 |> transform(:to_bigquery_column_spec)
      end
    end

    property "counts exactly the retained values during transformation" do
      check all(input <- log_params_generator()) do
        {body, bytes} = transform_with_byte_size(input)
        assert body == transform(input, :clean_to_bigquery_column_spec)
        assert bytes == Logflare.LogEvent.body_byte_size(body)
      end
    end

    test "counts nested arrays and removes empty values without counting keys" do
      input = %{
        "ignored-long-key" => nil,
        "nested" => [%{"bad-key" => "hé", "empty" => []}, [1, -12, true, false, nil]]
      }

      assert {%{"nested" => [%{"_bad_key" => "hé"}, [1, -12, true, false]]}, 9} =
               transform_with_byte_size(input)
    end

    test "counts the surviving values after normalized keys collide" do
      collision = %{"a!b" => "short", "a?b" => "a much longer value"}
      dense = Map.merge(collision, Map.new(1..8, &{"field.#{&1}", &1}))

      for input <- [collision, dense] do
        expected = transform(input, :to_bigquery_column_spec)
        assert {^expected, bytes} = transform_with_byte_size(input)
        assert bytes == Logflare.LogEvent.body_byte_size(expected)
      end
    end

    test "preserves sequential behavior when cleaned keys collide" do
      input =
        1..33
        |> Map.new(&{"empty#{&1}", nil})
        |> Map.merge(%{"a!b" => 1, "a?b" => 2})

      expected =
        input
        |> MetadataCleaner.deep_reject_nil_and_empty()
        |> transform(:to_bigquery_column_spec)

      assert transform(input, :clean_to_bigquery_column_spec) == expected
    end
  end

  defp log_params_generator do
    key =
      StreamData.map(StreamData.integer(0..1_000_000), fn n ->
        case rem(n, 6) do
          0 -> "safe_#{n}"
          1 -> "bad!#{n}"
          2 -> "bad?#{n}"
          3 -> "dashed-#{n}"
          4 -> "_TABLE_#{n}"
          5 -> "日本#{n}"
        end
      end)

    scalar =
      StreamData.one_of([
        StreamData.constant(nil),
        StreamData.constant(""),
        StreamData.constant({}),
        StreamData.boolean(),
        StreamData.integer(),
        StreamData.string(:printable, max_length: 32)
      ])

    value =
      StreamData.tree(scalar, fn child ->
        StreamData.one_of([
          StreamData.list_of(child, max_length: 5),
          StreamData.map_of(key, child, max_length: 5)
        ])
      end)

    StreamData.map_of(key, value, max_length: 12)
  end
end
