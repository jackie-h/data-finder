"""
Test specifications for the functions of a constant (companies_mapping.md).

A constant has the functions of its type, as a column of that type has, and a function of a constant is a column of its
own: ``constant("Hello").length()``. Each query reads the first company, so the one row has the values of the constants
and the expected values are those Python gives for the same function.

    companies — id INT, name VARCHAR, category VARCHAR
"""
import datetime
import decimal


from datafinder import constant
from datafinder_examples_tests.spec import FinderSpec, TestExpectation

COMPANIES_MAPPING = "companies_mapping.md"

_D = datetime.date(2024, 1, 31)
_DT = datetime.datetime(2016, 8, 10, 8, 55, 30)
_THE_FIRST = lambda f: f.id_().eq(1)  # noqa: E731  # one row, so each constant is read once


# A difference counts the boundaries crossed: a year, a month and a day are a change of year, month and date, and an hour, a minute and
# a second a change of hour, minute and second, so a day ends at midnight and not 24 hours after it began.
_DATE_PAIRS = [
    (datetime.date(2023, 12, 31), datetime.date(2024, 1, 1)), (datetime.date(2024, 2, 29), datetime.date(2025, 2, 28)),
    (datetime.date(2024, 3, 31), datetime.date(2024, 4, 1)), (datetime.date(2025, 1, 6), datetime.date(2025, 1, 5)),
    (datetime.date(2024, 6, 15), datetime.date(2024, 6, 15)),
    (datetime.date(2024, 3, 4), datetime.date(2024, 3, 10)), (datetime.date(2024, 3, 11), datetime.date(2024, 3, 10)),
    (datetime.date(2024, 3, 4), datetime.date(2024, 3, 31)), (datetime.date(2024, 3, 31), datetime.date(2024, 3, 4)),
]
_DATETIME_PAIRS = [
    (datetime.datetime(2024, 3, 10, 8, 59, 59), datetime.datetime(2024, 3, 10, 9, 0, 0)),
    (datetime.datetime(2024, 3, 10, 8, 0, 0), datetime.datetime(2024, 3, 10, 8, 59, 59)),
    (datetime.datetime(2023, 12, 31, 23, 59, 59), datetime.datetime(2024, 1, 1, 0, 0, 0)),
    (datetime.datetime(2024, 3, 10, 9, 1, 0), datetime.datetime(2024, 3, 10, 8, 59, 0)),
    (datetime.datetime(2024, 3, 10, 23, 59, 59), datetime.datetime(2024, 3, 11, 0, 0, 0)),
]


_DATE_DIFFERENCE_EXPECTATIONS = [
    TestExpectation(
        name=f"date_difference_counts_the_boundaries_crossed_{a}_to_{b}",
        query=lambda f, a=a, b=b: f.find_all([
            constant(a).diff_years(b).alias("years"), constant(a).diff_months(b).alias("months"), constant(a).diff_weeks(b).alias("weeks"),
            constant(a).diff_days(b).alias("days"),
        ], _THE_FIRST(f)),
    )
    for a, b in _DATE_PAIRS
] + [
    TestExpectation(
        name=f"datetime_difference_counts_the_boundaries_crossed_{a:%H%M%S}_to_{b:%d_%H%M%S}",
        query=lambda f, a=a, b=b: f.find_all([
            constant(a).diff_hours(b).alias("hours"), constant(a).diff_minutes(b).alias("minutes"), constant(a).diff_seconds(b).alias("seconds"),
            constant(a).diff_days(b).alias("days"), constant(a).diff_weeks(b).alias("weeks"),
        ], _THE_FIRST(f)),
    )
    for a, b in _DATETIME_PAIRS
]

COMPANIES_CONSTANT_SPECS = FinderSpec(
    finder_name="CompanyFinder",
    mapping_file=COMPANIES_MAPPING,
    expectations=[
        # a constant with no alias is a column named Constant, and a whole number is an integer unless it is written as a double
        TestExpectation(name="a_bare_double_constant", query=lambda f: f.find_all([constant(1.5)], _THE_FIRST(f))),
        TestExpectation(name="a_whole_number_written_as_a_double_constant", query=lambda f: f.find_all([constant(5.0)], _THE_FIRST(f))),
        TestExpectation(name="a_bare_integer_constant", query=lambda f: f.find_all([constant(5)], _THE_FIRST(f))),
        # a fraction of a second is written as the seconds and its fraction: five microseconds, and a second and a half taken away
        # a length of time that is itself negative (-1.5 seconds) is added, and taken away: the sign is before the seconds, and the fraction has six digits
        TestExpectation(
            name="a_negative_interval_added_to_and_taken_from_a_datetime_constant",
            query=lambda f: f.find_all([
                (constant(_DT) + datetime.timedelta(microseconds=-1500000)).alias("plus"),
                (constant(_DT) - datetime.timedelta(microseconds=-1500000)).alias("minus"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="a_few_microseconds_added_to_and_taken_from_a_datetime_constant",
            query=lambda f: f.find_all([
                (constant(_DT) + datetime.timedelta(microseconds=5)).alias("plus"),
                (constant(_DT) - datetime.timedelta(seconds=1, microseconds=500000)).alias("minus"),
                (constant(_DT) + datetime.timedelta(weeks=2)).alias("two_weeks"),
            ], _THE_FIRST(f)),
        ),
        # --- text ---
        TestExpectation(
            name="text_constant_case_and_trimming",
            query=lambda f: f.find_all([
                constant("Hello").upper().alias("upper"), constant("Hello").lower().alias("lower"),
                constant("  hi  ").strip().alias("strip"), constant("  hi  ").lstrip().alias("lstrip"),
                constant("  hi  ").rstrip().alias("rstrip"), constant("abc").reverse().alias("reverse"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="text_constant_length_and_pieces",
            query=lambda f: f.find_all([
                constant("Hello").length().alias("length"), constant("Hello").left(2).alias("left"),
                constant("Hello").right(2).alias("right"), constant("ab").repeat(2).alias("repeat"),
                (constant("ab") * 3).alias("times"), constant("Hello").replace("l", "L").alias("replace"),
                constant("Hello").substring(1, 3).alias("substring"), constant("Hello")[1:3].alias("slice"),
                constant("Hello")[::-1].alias("backwards"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="text_constant_joins_with_text",
            query=lambda f: f.find_all([
                (constant("a") + "b").alias("after"), ("z" + constant("a")).alias("before"),
                (constant("a") + f.name()).alias("column"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="functions_of_a_text_constant_chain",
            query=lambda f: f.find_all([
                constant(" Hello ").strip().upper().alias("two"), constant("Hello").upper().length().alias("then_length"),
                constant("Hello").reverse().left(2).alias("three"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="text_constant_default_column_name_is_the_function_and_the_value",
            query=lambda f: f.find_all([constant("Hello").length(), constant("Hello").upper()], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="text_constant_pattern_test_that_holds_keeps_the_rows",
            query=lambda f: f.find_all([f.id_()], constant("Hello").starts_with("He").and_(_THE_FIRST(f))),
        ),
        TestExpectation(
            name="text_constant_pattern_test_that_fails_keeps_none",
            query=lambda f: f.find_all([f.id_()], constant("Hello").ends_with("x")),
        ),
        TestExpectation(
            name="text_constant_contains_and_matches",
            query=lambda f: f.find_all([f.id_()], constant("Hello").contains("ell").and_(
                constant("Hello").regex_search("^H.*o$")).and_(_THE_FIRST(f))),
        ),
        TestExpectation(
            name="a_text_constant_function_compares_with_a_column_function",
            query=lambda f: f.find_all([f.id_()], constant("Acme Corp").upper().eq(f.name().upper()).and_(_THE_FIRST(f))),
        ),
        # --- whole numbers ---
        TestExpectation(
            name="integer_constant_functions",
            query=lambda f: f.find_all([
                constant(-3).abs().alias("abs"), constant(7).mod(3).alias("mod"), (constant(2) ** 3).alias("power"),
                constant(7).round().alias("round"), constant(16).sqrt().alias("sqrt"),
                constant(0).exp().alias("exp"), constant(1).log().alias("log"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="integer_constant_function_is_an_integer_in_arithmetic",
            query=lambda f: f.find_all([(constant(-3).abs() + f.id_()).alias("sum"), (constant(2) ** 3 * 2).alias("scaled")],
                                       _THE_FIRST(f)),
        ),
        # --- a rounding up or down of a negative number, and a rounding of one halfway between two numbers: where SQL rounds away from zero and Python to the even number ---
        TestExpectation(
            name="ceil_and_floor_of_a_negative_number",
            query=lambda f: f.find_all([
                constant(-1.2).ceil().alias("ceil"), constant(-1.2).floor().alias("floor"), constant(-0.5).ceil().alias("ceil_to_zero"),
                constant(1.0).ceil().alias("ceil_of_a_whole_number"), constant(-3.0).floor().alias("floor_of_a_whole_number"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="round_of_a_value_halfway_rounds_to_the_even_number",
            query=lambda f: f.find_all([
                constant(0.5).round().alias("half"), constant(1.5).round().alias("one_and_a_half"), constant(2.5).round().alias("two_and_a_half"),
                constant(-2.5).round().alias("negative_two_and_a_half"), constant(2.4).round().alias("below_half"), constant(2.6).round().alias("above_half"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="round_of_a_decimal_halfway_rounds_to_the_even_number",
            query=lambda f: f.find_all([
                constant(decimal.Decimal("0.5")).round().alias("half"), constant(decimal.Decimal("2.5")).round().alias("two_and_a_half"),
                constant(decimal.Decimal("-2.5")).round().alias("negative_two_and_a_half"), constant(decimal.Decimal("1.25")).round(1).alias("to_a_place"),
                constant(decimal.Decimal("1.35")).round(1).alias("to_a_place_up"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="float_constant_functions",
            query=lambda f: f.find_all([
                constant(1.2).ceil().alias("ceil"), constant(1.8).floor().alias("floor"), constant(2.25).sqrt().alias("sqrt"),
                constant(-1.5).abs().alias("abs"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="float_constant_trigonometry",
            query=lambda f: f.find_all([
                constant(0.5).sin().alias("sin"), constant(0.5).cos().alias("cos"), constant(0.5).tan().alias("tan"),
                constant(0.5).asin().alias("asin"), constant(0.5).acos().alias("acos"), constant(0.5).atan().alias("atan"),
                constant(1.0).atan2(2).alias("atan2"), constant(0.5).exp().alias("exp"), constant(0.5).log().alias("log"),
            ], _THE_FIRST(f)),
        ),
        # --- decimals ---
        TestExpectation(
            name="decimal_constant_functions",
            query=lambda f: f.find_all([
                constant(decimal.Decimal("-1.5")).abs().alias("abs"),
                constant(decimal.Decimal("1.2345")).round(2).alias("round"),
            ], _THE_FIRST(f)),
        ),
        # --- dates ---
        TestExpectation(
            name="date_constant_parts",
            # SQL numbers the days of the week from Sunday, 0
            query=lambda f: f.find_all([
                constant(_D).year().alias("year"), constant(_D).month().alias("month"), constant(_D).day().alias("day"),
                constant(_D).quarter().alias("quarter"), constant(_D).week_of_year().alias("week"),
                constant(_D).day_of_week().alias("day_of_week"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="date_constant_moved",
            # a date moved by a number of days, months or years is read as a timestamp at midnight, as for a date column
            query=lambda f: f.find_all([
                constant(_D).add_days(1).alias("add_days"), constant(_D).add_months(1).alias("add_months"),
                constant(_D).add_years(1).alias("add_years"), constant(_D).subtract_days(31).alias("subtract_days"),
                constant(_D).subtract_months(1).alias("subtract_months"), constant(_D).subtract_years(1).alias("subtract_years"),
                (constant(_D) + datetime.timedelta(days=2)).alias("plus"), (constant(_D) - datetime.timedelta(days=2)).alias("minus"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="date_constant_first_day_of_a_period",
            query=lambda f: f.find_all([
                constant(_D).first_day_of_week().alias("week"), constant(_D).first_day_of_month().alias("month"),
                constant(_D).first_day_of_quarter().alias("quarter"), constant(_D).first_day_of_year().alias("year"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="date_constant_difference",
            query=lambda f: f.find_all([
                constant(_D).diff_days(datetime.date(2024, 2, 10)).alias("days"),
                constant(_D).diff_months(datetime.date(2024, 4, 30)).alias("months"),
                constant(_D).diff_years(datetime.date(2026, 1, 31)).alias("years"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="date_constant_part_compares_with_a_number",
            query=lambda f: f.find_all([f.id_()], (constant(_D).year() == 2024).and_(_THE_FIRST(f))),
        ),
        # --- datetimes ---
        TestExpectation(
            name="datetime_constant_parts",
            query=lambda f: f.find_all([
                constant(_DT).year().alias("year"), constant(_DT).month().alias("month"), constant(_DT).day().alias("day"),
                constant(_DT).hour().alias("hour"), constant(_DT).minute().alias("minute"), constant(_DT).second().alias("second"),
                constant(_DT).quarter().alias("quarter"), constant(_DT).week_of_year().alias("week"),
                constant(_DT).day_of_week().alias("day_of_week"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="datetime_constant_moved",
            query=lambda f: f.find_all([
                constant(_DT).add_hours(2).alias("add_hours"), constant(_DT).add_minutes(5).alias("add_minutes"),
                constant(_DT).add_seconds(40).alias("add_seconds"), constant(_DT).add_days(1).alias("add_days"),
                constant(_DT).subtract_hours(1).alias("subtract_hours"), constant(_DT).subtract_minutes(5).alias("subtract_minutes"),
                (constant(_DT) + datetime.timedelta(hours=3)).alias("plus"),
                (constant(_DT) - datetime.timedelta(minutes=30)).alias("minus"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="datetime_constant_difference",
            query=lambda f: f.find_all([
                constant(_DT).diff_hours(datetime.datetime(2016, 8, 10, 12, 0, 0)).alias("hours"),
                constant(_DT).diff_minutes(datetime.datetime(2016, 8, 10, 9, 55, 30)).alias("minutes"),
                constant(_DT).diff_seconds(datetime.datetime(2016, 8, 10, 8, 56, 0)).alias("seconds"),
                constant(_DT).diff_days(datetime.datetime(2016, 8, 12, 8, 55, 30)).alias("days"),
            ], _THE_FIRST(f)),
        ),
        *_DATE_DIFFERENCE_EXPECTATIONS,
        TestExpectation(
            name="a_regular_expression_matches_anywhere_in_the_text",
            query=lambda f: f.find_all([f.id_()], constant("Customer X Complaints").regex_search("X.*Compl").and_(_THE_FIRST(f))),
        ),
        TestExpectation(
            name="a_regular_expression_that_is_anchored_matches_only_there",
            query=lambda f: f.find_all([f.id_()], (~constant("abc").regex_search("^b")).and_(constant("abc").regex_search("b")).and_(_THE_FIRST(f))),
        ),
        TestExpectation(
            # a full match is of the whole text: the pattern that finds a part of it is not one until it takes the rest in
            name="a_full_match_is_of_the_whole_text_and_not_of_a_part",
            query=lambda f: f.find_all([f.id_()], (~constant("Customer X Complaints").regex_fullmatch("X.*Compl"))
                                       .and_(constant("Customer X Complaints").regex_fullmatch(".*X.*Compl.*")).and_(_THE_FIRST(f))),
        ),
        TestExpectation(
            # a boolean has all and any, as a condition has, and no sum or average: each of the two values for each
            name="the_all_and_any_of_a_boolean_constant",
            query=lambda f: f.find_all([
                constant(True).all().alias("true_all"),
                constant(True).any().alias("true_any"),
                constant(False).all().alias("false_all"),
                constant(False).any().alias("false_any"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            # a string has a minimum and a maximum, of its own type, and no sum or average (a database takes none of text): a quote in the text, and the
            # result of a function
            name="the_minimum_and_maximum_of_a_string_constant",
            query=lambda f: f.find_all([
                constant("O'Brien").min().alias("string_min"),
                constant("O'Brien").max().alias("string_max"),
                constant("abc").upper().min().alias("function_min"),
                constant("abc").upper().max().alias("function_max"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            # a date and a datetime have a minimum and a maximum, of their own type, and no sum or average (a database takes none of a date): a leap day, and a
            # time before 1970
            name="the_minimum_and_maximum_of_a_date_and_a_datetime_constant",
            query=lambda f: f.find_all([
                constant(datetime.date(2024, 2, 29)).min().alias("date_min"),
                constant(datetime.date(2024, 2, 29)).max().alias("date_max"),
                constant(datetime.datetime(1969, 12, 31, 23, 59, 59, 250000)).min().alias("datetime_min"),
                constant(datetime.datetime(1969, 12, 31, 23, 59, 59, 250000)).max().alias("datetime_max"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            # the largest and the smallest microsecond, one with leading zeros, and a time before 1970 (a count of microseconds since then is negative)
            name="the_microsecond_of_a_datetime_constant",
            query=lambda f: f.find_all([
                constant(datetime.datetime(2024, 2, 29, 10, 0, 0, 123456)).microsecond().alias("some"),
                constant(datetime.datetime(2024, 12, 31, 23, 59, 59, 999999)).microsecond().alias("largest"),
                constant(datetime.datetime(2024, 1, 1, 0, 0, 0, 1)).microsecond().alias("smallest"),
                constant(datetime.datetime(2024, 1, 1, 0, 0, 5, 20)).microsecond().alias("leading_zeros"),
                constant(datetime.datetime(1969, 12, 31, 23, 59, 59, 250000)).microsecond().alias("before_1970"),
            ], _THE_FIRST(f)),
        ),
        TestExpectation(
            name="a_function_of_a_datetime_constant_is_ordered_like_a_date",
            query=lambda f: f.find_all([f.id_()], (constant(_DT).add_days(1) > _DT).and_(_THE_FIRST(f))),
        ),
        # a % or _ in what is looked for is that character and not a wildcard, and so is the escape character: each holds for the text that has it and
        # fails for the text that a wildcard would also match
        TestExpectation(
            name="a_percent_in_a_pattern_is_a_percent_and_not_a_wildcard",
            query=lambda f: f.find_all([f.id_()], constant("50% off").contains("50%").and_(~constant("50 percent").contains("50%")).and_(_THE_FIRST(f))),
        ),
        TestExpectation(
            name="an_underscore_in_a_pattern_is_an_underscore_and_not_a_wildcard",
            query=lambda f: f.find_all([f.id_()], constant("a_c").starts_with("a_").and_(~constant("abc").starts_with("a_")).and_(_THE_FIRST(f))),
        ),
        TestExpectation(
            name="the_escape_character_in_a_pattern_is_itself",
            query=lambda f: f.find_all([f.id_()], constant("wow!").ends_with("w!").and_(~constant("wow").ends_with("w!")).and_(_THE_FIRST(f))),
        ),
        TestExpectation(
            name="not_over_a_pattern_with_a_percent_in_it",
            # 100% sure does not start with 1%: unescaped, 1%% would match it
            query=lambda f: f.find_all([f.id_()], (~constant("100% sure").starts_with("1%")).and_(_THE_FIRST(f))),
        ),
    ],
)
