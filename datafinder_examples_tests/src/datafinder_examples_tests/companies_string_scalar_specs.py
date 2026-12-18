"""
Test specifications for string scalar functions using companies_mapping.md.

Uses a different dataset from companies_specs.py — names with whitespace variations
to exercise trimming, case conversion, and other string transforms.

    companies — id INT, name VARCHAR, category VARCHAR
        1 "  Acme Corp  " / 2 "beta corp" / 3 "Hello World": the values of the first specs
        4 "x" (a name of one character), with category "Ab"
        5 no name and no category (missing, which is not the empty string)
        6 "ab" (shorter than most of what is asked of it), with category "é"
        7 "au café" (a character of two bytes), with category "ñ"
        8 "O'Brien Ltd", with category "it's" (a single quote, which a string literal writes doubled, or after a backslash on Spark)
        9 "50% off" and 10 "500 off", 11 "a_b" and 12 "axb", 13 "wow!" and 14 "wow", 15 "plain": each name with a wildcard of LIKE in it (%, _) or the
          escape character (!) beside one that a wildcard would also match (15 has none of them)
        16 "back\\slash%" and 17 "backslash": a backslash, which a pattern may take for its escape on some databases, and the name that it would match if it did;
          18 "trailing!": the escape character with nothing after it
    Oracle reads the empty string as a missing value, so a spec whose result has the empty string in it has the reason in its skip. The empty string
    is a constant here and not a row: the engines do not read an empty string of a CSV the same way (DuckDB reads it as missing).
"""

from datafinder import constant, when

from datafinder_examples_tests.spec import FinderSpec, TestExpectation

COMPANIES_MAPPING = "companies_mapping.md"

COMPANIES_STRING_SCALAR_SPECS = FinderSpec(
    finder_name="CompanyFinder",
    mapping_file=COMPANIES_MAPPING,
    expectations=[
        TestExpectation(
            name="upper",
            query=lambda f: f.find_all([f.name().upper()], f.id_().eq(2)),
        ),
        TestExpectation(
            name="lower",
            query=lambda f: f.find_all([f.name().lower()], f.id_().eq(3)),
        ),
        TestExpectation(
            name="strip",
            query=lambda f: f.find_all([f.name().strip()], f.id_().eq(1)),
        ),
        TestExpectation(
            name="lstrip",
            query=lambda f: f.find_all([f.name().lstrip()], f.id_().eq(1)),
        ),
        TestExpectation(
            name="rstrip",
            query=lambda f: f.find_all([f.name().rstrip()], f.id_().eq(1)),
        ),
        TestExpectation(
            name="length",
            query=lambda f: f.find_all([f.name().length()], f.id_().eq(2)),
        ),
        TestExpectation(
            name="reverse",
            query=lambda f: f.find_all([f.name().reverse()], f.id_().eq(2)),
        ),
        TestExpectation(
            name="left_four",
            query=lambda f: f.find_all([f.name().left(4)], f.id_().eq(2)),
        ),
        TestExpectation(
            name="right_four",
            query=lambda f: f.find_all([f.name().right(4)], f.id_().eq(2)),
        ),
        TestExpectation(
            name="repeat_twice",
            query=lambda f: f.find_all([f.category().repeat(2)], f.id_().eq(1)),
        ),
        TestExpectation(
            name="replace",
            query=lambda f: f.find_all([f.name().replace("corp", "inc")], f.id_().eq(2)),
        ),
        TestExpectation(
            name="substring_from_six",
            query=lambda f: f.find_all([f.name().substring(6)], f.id_().eq(3)),
        ),
        TestExpectation(
            name="substring_zero_five",
            query=lambda f: f.find_all([f.name().substring(0, 5)], f.id_().eq(3)),
        ),
        TestExpectation(
            # each argument stays with its own function when another wraps it: LEFT(LOWER(name), 4) and UPPER(SUBSTRING(name, 2, 3))
            name="an_argument_is_kept_at_each_step_of_a_chain",
            query=lambda f: f.find_all([f.id_(), f.name().lower().left(4).alias("lower_then_left"), f.name().substring(1, 3).upper().alias("substring_then_upper")],
                                       f.id_().is_in([2, 3])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="expression_is_in",
            query=lambda f: f.find_all([f.id_()], f.name().substring(0, 4).is_in(["beta", "Hell"])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="expression_is_not_in",
            query=lambda f: f.find_all([f.id_()], f.name().substring(0, 4).is_not_in(["beta", "Hell"])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="slice_stop_only",
            query=lambda f: f.find_all([f.name()[:4]], f.id_().eq(2)),
        ),
        TestExpectation(
            name="slice_negative_start",
            query=lambda f: f.find_all([f.name()[-4:]], f.id_().eq(2)),
        ),
        TestExpectation(
            name="slice_reverse",
            query=lambda f: f.find_all([f.name()[::-1]], f.id_().eq(2)),
        ),
        TestExpectation(
            name="mul_operator",
            query=lambda f: f.find_all([f.name() * 2], f.id_().eq(2)),
        ),
        # --- the edges: a value shorter than what is asked of it, a missing one, the empty string and a character of more than one byte ---
        TestExpectation(
            # 6 is shorter than 4 and is all of itself, 5 is missing, 7 has an é of two bytes in what is taken
            name="right_of_a_long_a_short_a_missing_and_a_non_ascii_name",
            query=lambda f: f.find_all([f.id_(), f.name().right(4)], f.id_().is_in([2, 3, 5, 6, 7])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="the_first_characters_and_a_slice_of_a_long_a_short_a_missing_and_a_non_ascii_name",
            query=lambda f: f.find_all([f.id_(), f.name().left(4).alias("left"), f.name()[1:].alias("from_one"), f.name()[1:4].alias("one_to_four")],
                                       f.id_().is_in([2, 3, 5, 6, 7])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="repeat_three_times_over_every_category",
            query=lambda f: f.find_all([f.id_(), f.category().repeat(3)]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="repeat_once_is_the_value",
            query=lambda f: f.find_all([f.id_(), f.category().repeat(1)], f.id_().is_in([3, 5, 6])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # no characters: asked for none, repeated none times or a negative number of times, and a slice that starts past the end
            name="a_result_of_no_characters_is_the_empty_string",
            query=lambda f: f.find_all([f.id_(), f.name().right(0).alias("right_of_zero"), f.name().right(4).alias("right_of_a_short_name"),
                                        f.category().repeat(0).alias("repeat_zero_times"), f.category().repeat(-1).alias("repeat_a_negative_number_of_times"),
                                        f.name()[5:].alias("slice_past_the_end")], f.id_().is_in([4, 6])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="length_of_a_non_ascii_name_counts_characters",
            query=lambda f: f.find_all([f.id_(), f.name().length()], f.id_().is_in([6, 7])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="reverse_of_a_non_ascii_name_keeps_its_characters_whole",
            query=lambda f: f.find_all([f.id_(), f.name().reverse()], f.id_().is_in([6, 7])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="upper_and_lower_of_non_ascii_letters",
            query=lambda f: f.find_all([f.id_(), f.name().upper().alias("upper_name"), f.category().upper().alias("upper_category"),
                                        constant("ÀÉÎ Ñ").lower().alias("lower")], f.id_().eq(7)),
        ),
        TestExpectation(
            # SQL trims the spaces and no other character, where Python's strip takes a tab and a new line too: the tabs stay, and the spaces round them go
            name="strip_removes_spaces_and_not_a_tab",
            query=lambda f: f.find_all([f.id_(), constant("  \t x \t  ").strip().alias("strip"), constant("  \t x \t  ").lstrip().alias("lstrip"),
                                        constant("  \t x \t  ").rstrip().alias("rstrip")], f.id_().eq(1)),
        ),
        TestExpectation(
            name="the_empty_string_and_a_value_of_spaces_give_the_empty_string",
            query=lambda f: f.find_all([f.id_(), constant("   ").strip().alias("strip"), constant("   ").lstrip().alias("lstrip"),
                                        constant("   ").rstrip().alias("rstrip"), constant("").strip().alias("strip_the_empty_string"),
                                        constant("").right(4).alias("right_of_the_empty_string"), constant("").repeat(3).alias("repeat_the_empty_string")],
                                       f.id_().eq(1)),
        ),
        TestExpectation(
            name="lstrip_and_rstrip_of_a_missing_name_and_one_with_no_spaces",
            query=lambda f: f.find_all([f.id_(), f.name().lstrip().alias("lstrip"), f.name().rstrip().alias("rstrip")], f.id_().is_in([2, 5, 7])).order_by(f.id_().ascending()),
        ),
        # --- a single quote in a value: the literal is written so that the quote is part of the text and nothing it is next to is SQL ---
        TestExpectation(
            name="a_name_with_a_quote_is_equal_to_the_text_with_the_quote",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().eq("O'Brien Ltd")),
        ),
        TestExpectation(
            # the value of an injection is text that is looked for, and no row is called that
            name="a_value_that_looks_like_an_injection_matches_no_row",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().eq("x' OR '1'='1")),
        ),
        TestExpectation(
            name="contains_starts_with_and_ends_with_of_text_with_a_quote",
            query=lambda f: f.find_all([f.id_(), f.name().contains("'Br").alias("contains"), f.name().starts_with("O'").alias("starts_with"),
                                        f.category().ends_with("t's").alias("ends_with")], f.id_().is_in([4, 8])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="is_in_a_list_with_a_quote",
            query=lambda f: f.find_all([f.id_()], f.name().is_in(["O'Brien Ltd", "x"]).and_(f.category().is_in(["it's", "Ab"]))).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="replace_a_quote_with_two_quotes_and_with_nothing",
            query=lambda f: f.find_all([f.id_(), f.name().replace("'", "''").alias("doubled"), f.name().replace("'", "").alias("removed"),
                                        f.name().replace("x", "it's").alias("with_a_quote")], f.id_().is_in([4, 8])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_text_with_a_quote_is_a_value_of_a_condition",
            query=lambda f: f.find_all([f.id_(), when(f.category().eq("it's")).then("it's").otherwise("don't").alias("which")],
                                       f.id_().is_in([4, 8])).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="join_with_a_separator_that_has_quotes",
            query=lambda f: f.find_all([f.name().join("', '", order_by=[f.id_().ascending()]).alias("names")], f.id_().is_in([4, 8])),
        ),
        # --- LIKE: a % or an _ in what is looked for is that character, and ! (the escape character) is itself, in a contains, a starts_with and an ends_with ---
        TestExpectation(
            name="contains_a_percent_matches_the_percent_and_not_a_wildcard",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().contains("50%")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="starts_with_a_percent_matches_the_percent_and_not_a_wildcard",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().starts_with("50%")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="ends_with_a_percent_matches_the_percent_and_not_a_wildcard",
            query=lambda f: f.find_all([f.id_(), f.name()], f.category().eq("Percent").and_(f.name().ends_with("0%"))).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="contains_an_underscore_matches_the_underscore_and_not_a_wildcard",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().contains("a_b")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="starts_with_and_ends_with_an_underscore",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().starts_with("a_").or_(f.name().ends_with("_b"))).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="contains_the_escape_character_matches_the_character",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().contains("w!")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="starts_with_and_ends_with_the_escape_character",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().ends_with("ow!").or_(f.name().starts_with("!"))).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a missing name (id 5) is left out of a NOT LIKE, as it is out of a LIKE
            name="not_contains_a_percent_leaves_out_only_the_names_with_a_percent",
            query=lambda f: f.find_all([f.id_()], ~f.name().contains("50%")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="not_contains_an_underscore_and_not_ends_with_the_escape_character",
            query=lambda f: f.find_all([f.id_()], (~f.name().contains("a_b")).and_(~f.name().ends_with("!"))).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a missing name (id 5) is left out of a NOT LIKE, so the OR is true only for the rows that the equality or the negated pattern gives
            name="an_equality_or_a_negated_pattern",
            query=lambda f: f.find_all([f.id_()], (f.name() == "ab") | ~f.name().contains("b")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a missing category (id 5) is filled with a text that has a quote in it, which is written doubled
            name="a_missing_category_is_filled_with_a_text_with_a_quote",
            query=lambda f: f.find_all([f.id_(), f.category().fill_null("it's").alias("category_or_default")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # several cases, the first of them a column: ids 1 and 2 take their category, 3 and 4 are mid, and the rest are high
            name="several_cases_with_a_column_as_the_first_value",
            query=lambda f: f.find_all(
                [f.id_(), when(f.id_() < 3).then(f.category()).when(f.id_() < 5).then("mid").otherwise("high").alias("size")]
            ).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # no otherwise: the value is missing where no case holds
            name="a_case_with_no_otherwise_is_missing_where_none_holds",
            query=lambda f: f.find_all([f.id_(), when(f.id_() > 13).then(1).alias("big")]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # one group fails each condition: the sum (ids 1 to 4 are under 5), the category (Percent) and the max (Bang and Plain); the group of no category passes
            # the not equal, as a missing value is not equal to a value
            name="having_accumulates_over_calls",
            query=lambda f: f.find_all([f.category(), f.id_().sum().alias("total")])
                .group_by(f.category())
                .having(f.id_().sum() > 4, f.category() != "Percent")
                .having(f.id_().max() < 13)
                .order_by(f.id_().sum().ascending()),
        ),
        TestExpectation(
            # a quote in a text constant is doubled, with a name of its own and with the name a constant has (see the SQL)
            name="a_quote_in_a_text_constant",
            query=lambda f: f.find_all([f.id_(), constant("it's").alias("quoted"), constant("'").alias("a_quote"), constant("it's")], f.id_() < 3).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # an alias names a column of the result and does not rename the column: the same attribute is also shown under its own name
            name="an_alias_does_not_rename_the_column_shown_beside_it",
            query=lambda f: f.find_all([f.id_().alias("key"), f.id_()], f.id_() < 3).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a column beside an arithmetic of aggregates is grouped by: Percent (9, 10) has 19 / 2, Underscore (11, 12) 23 / 2
            name="a_column_beside_an_arithmetic_of_aggregates_is_grouped",
            query=lambda f: f.find_all([f.category(), (f.id_().sum() / f.id_().count()).alias("mean")], f.id_().is_in([9, 10, 11, 12]))
                             .order_by(f.category().ascending()),
        ),
        TestExpectation(
            # the length of a text against a number column as it stands, not a function of it: 13 > 1, 9 > 2, 11 > 3, 11 > 8; "au café" is 7 characters (8 bytes), so it is not greater than 7
            name="the_length_of_a_text_is_compared_with_a_number_column",
            query=lambda f: f.find_all([f.id_()], f.name().length() > f.id_()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the length of a text against the absolute value of a number column: 13 > 1, 9 > 2, 11 > 3, 11 > 8, and a missing name is not greater
            name="the_length_of_a_text_is_compared_with_a_function_of_a_number_column",
            query=lambda f: f.find_all([f.id_()], f.name().length() > f.id_().abs()).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a quote in the value compared with the result of a function of the column
            name="a_function_of_a_column_is_compared_with_a_value_with_a_quote",
            query=lambda f: f.find_all([f.id_()], f.name().upper().eq("O'BRIEN LTD")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a concatenation on each side of another is one flat concatenation (see the SQL); a missing name or category (id 5 has neither) makes the whole missing
            name="a_concatenation_of_two_concatenations_is_flat_and_missing_if_a_part_is",
            query=lambda f: f.find_all([f.id_(), ((f.name() + "-") + (f.category() + "-")).alias("nested")], f.id_() > 1).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a quote in a part is doubled in the literal
            name="a_concatenation_with_a_quote_in_a_part",
            query=lambda f: f.find_all([f.id_(), (f.name() + "it's").alias("with_a_quote")], f.id_() > 1).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # 16 "back\slash%" has a backslash, which is no escape of a pattern here (the escape is !) and is not written as one; 17 "backslash" is what the
            # pattern would match if the backslash were taken for an escape and dropped
            name="contains_a_backslash_matches_the_backslash",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().contains("\\slash")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="starts_with_a_backslash_after_a_word",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().starts_with("back\\")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a percent after a backslash is still the percent and not a wildcard: 17 "backslash" has no percent
            name="ends_with_a_percent_after_a_backslash",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().ends_with("\\slash%")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # 18 "trailing!" ends in the escape character with nothing after it, which a pattern writes doubled
            name="contains_an_escape_character_with_nothing_after_it",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().contains("trailing!")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="ends_with_an_escape_character_with_nothing_after_it",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().ends_with("ng!")).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a value with nothing in it that a pattern reads has no ESCAPE clause (see the SQL)
            name="contains_a_plain_value_has_no_escape_clause",
            query=lambda f: f.find_all([f.id_(), f.name()], f.name().contains("lai")).order_by(f.id_().ascending()),
        ),
    ],
)
