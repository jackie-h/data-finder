package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/companies/companies_constant: do not edit.
public class CompaniesCompaniesConstantTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("companies");
    }

    @Test
    public void t_a_bare_double_constant() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_bare_double_constant.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[Constant: x|1.5])\n}\n", "companies/companies_constant/a_bare_double_constant"), false);
    }

    @Test
    public void t_a_bare_integer_constant() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_bare_integer_constant.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[Constant: x|5])\n}\n", "companies/companies_constant/a_bare_integer_constant"), false);
    }

    @Test
    public void t_a_few_microseconds_added_to_and_taken_from_a_datetime_constant() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_few_microseconds_added_to_and_taken_from_a_datetime_constant.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[plus: x|%2016-08-10T08:55:30->adjust(5, DurationUnit.MICROSECONDS), minus: x|%2016-08-10T08:55:30->adjust((-1500000), DurationUnit.MICROSECONDS), two_weeks: x|%2016-08-10T08:55:30->adjust(1209600000000, DurationUnit.MICROSECONDS)])\n}\n", "companies/companies_constant/a_few_microseconds_added_to_and_taken_from_a_datetime_constant"), false);
    }

    @Test
    public void t_a_function_of_a_datetime_constant_is_ordered_like_a_date() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_function_of_a_datetime_constant_is_ordered_like_a_date.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|((%2016-08-10T08:55:30->adjust(1, DurationUnit.DAYS) > %2016-08-10T08:55:30) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/a_function_of_a_datetime_constant_is_ordered_like_a_date"), false);
    }

    @Test
    public void t_a_negative_interval_added_to_and_taken_from_a_datetime_constant() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_negative_interval_added_to_and_taken_from_a_datetime_constant.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[plus: x|%2016-08-10T08:55:30->adjust((-1500000), DurationUnit.MICROSECONDS), minus: x|%2016-08-10T08:55:30->adjust(1500000, DurationUnit.MICROSECONDS)])\n}\n", "companies/companies_constant/a_negative_interval_added_to_and_taken_from_a_datetime_constant"), false);
    }

    @Test
    public void t_a_percent_in_a_pattern_is_a_percent_and_not_a_wildcard() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_percent_in_a_pattern_is_a_percent_and_not_a_wildcard.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(('50% off'->contains('50%') && !('50 percent'->contains('50%'))) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/a_percent_in_a_pattern_is_a_percent_and_not_a_wildcard"), false);
    }

    @Test
    public void t_a_regular_expression_matches_anywhere_in_the_text() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_regular_expression_matches_anywhere_in_the_text.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|('Customer X Complaints'->matches('X.*Compl') && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/a_regular_expression_matches_anywhere_in_the_text"), false);
    }

    @Test
    public void t_a_regular_expression_that_is_anchored_matches_only_there() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_regular_expression_that_is_anchored_matches_only_there.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|((!('abc'->matches('^b')) && 'abc'->matches('b')) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/a_regular_expression_that_is_anchored_matches_only_there"), false);
    }

    @Test
    public void t_a_text_constant_function_compares_with_a_column_function() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_text_constant_function_compares_with_a_column_function.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(('Acme Corp'->toUpper() == $x.name->toUpper()) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/a_text_constant_function_compares_with_a_column_function"), false);
    }

    @Test
    public void t_a_whole_number_written_as_a_double_constant() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_whole_number_written_as_a_double_constant.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[Constant: x|5.0])\n}\n", "companies/companies_constant/a_whole_number_written_as_a_double_constant"), false);
    }

    @Test
    public void t_an_underscore_in_a_pattern_is_an_underscore_and_not_a_wildcard() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/an_underscore_in_a_pattern_is_an_underscore_and_not_a_wildcard.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(('a_c'->startsWith('a_') && !('abc'->startsWith('a_'))) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/an_underscore_in_a_pattern_is_an_underscore_and_not_a_wildcard"), false);
    }

    @Test
    public void t_ceil_and_floor_of_a_negative_number() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/ceil_and_floor_of_a_negative_number.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[ceil: x|(-1.2)->ceiling(), floor: x|(-1.2)->floor(), ceil_to_zero: x|(-0.5)->ceiling(), ceil_of_a_whole_number: x|1.0->ceiling(), floor_of_a_whole_number: x|(-3.0)->floor()])\n}\n", "companies/companies_constant/ceil_and_floor_of_a_negative_number"), false);
    }

    @Test
    public void t_date_constant_difference() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_constant_difference.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[days: x|dateDiff(%2024-01-31, %2024-02-10, DurationUnit.DAYS), months: x|dateDiff(%2024-01-31, %2024-04-30, DurationUnit.MONTHS), years: x|dateDiff(%2024-01-31, %2026-01-31, DurationUnit.YEARS)])\n}\n", "companies/companies_constant/date_constant_difference"), false);
    }

    @Test
    public void t_date_constant_first_day_of_a_period() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_constant_first_day_of_a_period.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[week: x|%2024-01-31->firstDayOfWeek(), month: x|%2024-01-31->firstDayOfMonth(), quarter: x|%2024-01-31->firstDayOfQuarter(), year: x|%2024-01-31->firstDayOfYear()])\n}\n", "companies/companies_constant/date_constant_first_day_of_a_period"), false);
    }

    @Test
    public void t_date_constant_moved() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_constant_moved.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[add_days: x|%2024-01-31->adjust(1, DurationUnit.DAYS), add_months: x|%2024-01-31->adjust(1, DurationUnit.MONTHS), add_years: x|%2024-01-31->adjust(1, DurationUnit.YEARS), subtract_days: x|%2024-01-31->adjust(-31, DurationUnit.DAYS), subtract_months: x|%2024-01-31->adjust(-1, DurationUnit.MONTHS), subtract_years: x|%2024-01-31->adjust(-1, DurationUnit.YEARS), plus: x|%2024-01-31->adjust(172800000000, DurationUnit.MICROSECONDS), minus: x|%2024-01-31->adjust((-172800000000), DurationUnit.MICROSECONDS)])\n}\n", "companies/companies_constant/date_constant_moved"), false);
    }

    @Test
    public void t_date_constant_part_compares_with_a_number() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_constant_part_compares_with_a_number.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|((%2024-01-31->year() == 2024) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/date_constant_part_compares_with_a_number"), false);
    }

    @Test
    public void t_date_constant_parts() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_constant_parts.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[year: x|%2024-01-31->year(), month: x|%2024-01-31->month(), day: x|%2024-01-31->dayOfMonth(), quarter: x|%2024-01-31->quarter(), week: x|%2024-01-31->weekOfYear(), day_of_week: x|%2024-01-31->dayOfWeekNumber()])\n}\n", "companies/companies_constant/date_constant_parts"), false);
    }

    @Test
    public void t_date_difference_counts_the_boundaries_crossed_2023_12_31_to_2024_01_01() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_difference_counts_the_boundaries_crossed_2023-12-31_to_2024-01-01.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[years: x|dateDiff(%2023-12-31, %2024-01-01, DurationUnit.YEARS), months: x|dateDiff(%2023-12-31, %2024-01-01, DurationUnit.MONTHS), weeks: x|dateDiff(%2023-12-31, %2024-01-01, DurationUnit.WEEKS), days: x|dateDiff(%2023-12-31, %2024-01-01, DurationUnit.DAYS)])\n}\n", "companies/companies_constant/date_difference_counts_the_boundaries_crossed_2023-12-31_to_2024-01-01"), false);
    }

    @Test
    public void t_date_difference_counts_the_boundaries_crossed_2024_02_29_to_2025_02_28() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_difference_counts_the_boundaries_crossed_2024-02-29_to_2025-02-28.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[years: x|dateDiff(%2024-02-29, %2025-02-28, DurationUnit.YEARS), months: x|dateDiff(%2024-02-29, %2025-02-28, DurationUnit.MONTHS), weeks: x|dateDiff(%2024-02-29, %2025-02-28, DurationUnit.WEEKS), days: x|dateDiff(%2024-02-29, %2025-02-28, DurationUnit.DAYS)])\n}\n", "companies/companies_constant/date_difference_counts_the_boundaries_crossed_2024-02-29_to_2025-02-28"), false);
    }

    @Test
    public void t_date_difference_counts_the_boundaries_crossed_2024_03_04_to_2024_03_10() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-04_to_2024-03-10.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[years: x|dateDiff(%2024-03-04, %2024-03-10, DurationUnit.YEARS), months: x|dateDiff(%2024-03-04, %2024-03-10, DurationUnit.MONTHS), weeks: x|dateDiff(%2024-03-04, %2024-03-10, DurationUnit.WEEKS), days: x|dateDiff(%2024-03-04, %2024-03-10, DurationUnit.DAYS)])\n}\n", "companies/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-04_to_2024-03-10"), false);
    }

    @Test
    public void t_date_difference_counts_the_boundaries_crossed_2024_03_04_to_2024_03_31() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-04_to_2024-03-31.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[years: x|dateDiff(%2024-03-04, %2024-03-31, DurationUnit.YEARS), months: x|dateDiff(%2024-03-04, %2024-03-31, DurationUnit.MONTHS), weeks: x|dateDiff(%2024-03-04, %2024-03-31, DurationUnit.WEEKS), days: x|dateDiff(%2024-03-04, %2024-03-31, DurationUnit.DAYS)])\n}\n", "companies/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-04_to_2024-03-31"), false);
    }

    @Test
    public void t_date_difference_counts_the_boundaries_crossed_2024_03_11_to_2024_03_10() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-11_to_2024-03-10.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[years: x|dateDiff(%2024-03-11, %2024-03-10, DurationUnit.YEARS), months: x|dateDiff(%2024-03-11, %2024-03-10, DurationUnit.MONTHS), weeks: x|dateDiff(%2024-03-11, %2024-03-10, DurationUnit.WEEKS), days: x|dateDiff(%2024-03-11, %2024-03-10, DurationUnit.DAYS)])\n}\n", "companies/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-11_to_2024-03-10"), false);
    }

    @Test
    public void t_date_difference_counts_the_boundaries_crossed_2024_03_31_to_2024_03_04() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-31_to_2024-03-04.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[years: x|dateDiff(%2024-03-31, %2024-03-04, DurationUnit.YEARS), months: x|dateDiff(%2024-03-31, %2024-03-04, DurationUnit.MONTHS), weeks: x|dateDiff(%2024-03-31, %2024-03-04, DurationUnit.WEEKS), days: x|dateDiff(%2024-03-31, %2024-03-04, DurationUnit.DAYS)])\n}\n", "companies/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-31_to_2024-03-04"), false);
    }

    @Test
    public void t_date_difference_counts_the_boundaries_crossed_2024_03_31_to_2024_04_01() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-31_to_2024-04-01.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[years: x|dateDiff(%2024-03-31, %2024-04-01, DurationUnit.YEARS), months: x|dateDiff(%2024-03-31, %2024-04-01, DurationUnit.MONTHS), weeks: x|dateDiff(%2024-03-31, %2024-04-01, DurationUnit.WEEKS), days: x|dateDiff(%2024-03-31, %2024-04-01, DurationUnit.DAYS)])\n}\n", "companies/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-31_to_2024-04-01"), false);
    }

    @Test
    public void t_date_difference_counts_the_boundaries_crossed_2024_06_15_to_2024_06_15() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_difference_counts_the_boundaries_crossed_2024-06-15_to_2024-06-15.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[years: x|dateDiff(%2024-06-15, %2024-06-15, DurationUnit.YEARS), months: x|dateDiff(%2024-06-15, %2024-06-15, DurationUnit.MONTHS), weeks: x|dateDiff(%2024-06-15, %2024-06-15, DurationUnit.WEEKS), days: x|dateDiff(%2024-06-15, %2024-06-15, DurationUnit.DAYS)])\n}\n", "companies/companies_constant/date_difference_counts_the_boundaries_crossed_2024-06-15_to_2024-06-15"), false);
    }

    @Test
    public void t_date_difference_counts_the_boundaries_crossed_2025_01_06_to_2025_01_05() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/date_difference_counts_the_boundaries_crossed_2025-01-06_to_2025-01-05.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[years: x|dateDiff(%2025-01-06, %2025-01-05, DurationUnit.YEARS), months: x|dateDiff(%2025-01-06, %2025-01-05, DurationUnit.MONTHS), weeks: x|dateDiff(%2025-01-06, %2025-01-05, DurationUnit.WEEKS), days: x|dateDiff(%2025-01-06, %2025-01-05, DurationUnit.DAYS)])\n}\n", "companies/companies_constant/date_difference_counts_the_boundaries_crossed_2025-01-06_to_2025-01-05"), false);
    }

    @Test
    public void t_datetime_constant_difference() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/datetime_constant_difference.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[hours: x|dateDiff(%2016-08-10T08:55:30, %2016-08-10T12:00:00, DurationUnit.HOURS), minutes: x|dateDiff(%2016-08-10T08:55:30, %2016-08-10T09:55:30, DurationUnit.MINUTES), seconds: x|dateDiff(%2016-08-10T08:55:30, %2016-08-10T08:56:00, DurationUnit.SECONDS), days: x|dateDiff(%2016-08-10T08:55:30, %2016-08-12T08:55:30, DurationUnit.DAYS)])\n}\n", "companies/companies_constant/datetime_constant_difference"), false);
    }

    @Test
    public void t_datetime_constant_moved() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/datetime_constant_moved.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[add_hours: x|%2016-08-10T08:55:30->adjust(2, DurationUnit.HOURS), add_minutes: x|%2016-08-10T08:55:30->adjust(5, DurationUnit.MINUTES), add_seconds: x|%2016-08-10T08:55:30->adjust(40, DurationUnit.SECONDS), add_days: x|%2016-08-10T08:55:30->adjust(1, DurationUnit.DAYS), subtract_hours: x|%2016-08-10T08:55:30->adjust(-1, DurationUnit.HOURS), subtract_minutes: x|%2016-08-10T08:55:30->adjust(-5, DurationUnit.MINUTES), plus: x|%2016-08-10T08:55:30->adjust(10800000000, DurationUnit.MICROSECONDS), minus: x|%2016-08-10T08:55:30->adjust((-1800000000), DurationUnit.MICROSECONDS)])\n}\n", "companies/companies_constant/datetime_constant_moved"), false);
    }

    @Test
    public void t_datetime_constant_parts() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/datetime_constant_parts.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[year: x|%2016-08-10T08:55:30->year(), month: x|%2016-08-10T08:55:30->month(), day: x|%2016-08-10T08:55:30->dayOfMonth(), hour: x|%2016-08-10T08:55:30->hour(), minute: x|%2016-08-10T08:55:30->minute(), second: x|%2016-08-10T08:55:30->second(), quarter: x|%2016-08-10T08:55:30->quarter(), week: x|%2016-08-10T08:55:30->weekOfYear(), day_of_week: x|%2016-08-10T08:55:30->dayOfWeekNumber()])\n}\n", "companies/companies_constant/datetime_constant_parts"), false);
    }

    @Test
    public void t_datetime_difference_counts_the_boundaries_crossed_080000_to_10_085959() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/datetime_difference_counts_the_boundaries_crossed_080000_to_10_085959.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[hours: x|dateDiff(%2024-03-10T08:00:00, %2024-03-10T08:59:59, DurationUnit.HOURS), minutes: x|dateDiff(%2024-03-10T08:00:00, %2024-03-10T08:59:59, DurationUnit.MINUTES), seconds: x|dateDiff(%2024-03-10T08:00:00, %2024-03-10T08:59:59, DurationUnit.SECONDS), days: x|dateDiff(%2024-03-10T08:00:00, %2024-03-10T08:59:59, DurationUnit.DAYS), weeks: x|dateDiff(%2024-03-10T08:00:00, %2024-03-10T08:59:59, DurationUnit.WEEKS)])\n}\n", "companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_080000_to_10_085959"), false);
    }

    @Test
    public void t_datetime_difference_counts_the_boundaries_crossed_085959_to_10_090000() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/datetime_difference_counts_the_boundaries_crossed_085959_to_10_090000.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[hours: x|dateDiff(%2024-03-10T08:59:59, %2024-03-10T09:00:00, DurationUnit.HOURS), minutes: x|dateDiff(%2024-03-10T08:59:59, %2024-03-10T09:00:00, DurationUnit.MINUTES), seconds: x|dateDiff(%2024-03-10T08:59:59, %2024-03-10T09:00:00, DurationUnit.SECONDS), days: x|dateDiff(%2024-03-10T08:59:59, %2024-03-10T09:00:00, DurationUnit.DAYS), weeks: x|dateDiff(%2024-03-10T08:59:59, %2024-03-10T09:00:00, DurationUnit.WEEKS)])\n}\n", "companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_085959_to_10_090000"), false);
    }

    @Test
    public void t_datetime_difference_counts_the_boundaries_crossed_090100_to_10_085900() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/datetime_difference_counts_the_boundaries_crossed_090100_to_10_085900.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[hours: x|dateDiff(%2024-03-10T09:01:00, %2024-03-10T08:59:00, DurationUnit.HOURS), minutes: x|dateDiff(%2024-03-10T09:01:00, %2024-03-10T08:59:00, DurationUnit.MINUTES), seconds: x|dateDiff(%2024-03-10T09:01:00, %2024-03-10T08:59:00, DurationUnit.SECONDS), days: x|dateDiff(%2024-03-10T09:01:00, %2024-03-10T08:59:00, DurationUnit.DAYS), weeks: x|dateDiff(%2024-03-10T09:01:00, %2024-03-10T08:59:00, DurationUnit.WEEKS)])\n}\n", "companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_090100_to_10_085900"), false);
    }

    @Test
    public void t_datetime_difference_counts_the_boundaries_crossed_235959_to_01_000000() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/datetime_difference_counts_the_boundaries_crossed_235959_to_01_000000.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[hours: x|dateDiff(%2023-12-31T23:59:59, %2024-01-01T00:00:00, DurationUnit.HOURS), minutes: x|dateDiff(%2023-12-31T23:59:59, %2024-01-01T00:00:00, DurationUnit.MINUTES), seconds: x|dateDiff(%2023-12-31T23:59:59, %2024-01-01T00:00:00, DurationUnit.SECONDS), days: x|dateDiff(%2023-12-31T23:59:59, %2024-01-01T00:00:00, DurationUnit.DAYS), weeks: x|dateDiff(%2023-12-31T23:59:59, %2024-01-01T00:00:00, DurationUnit.WEEKS)])\n}\n", "companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_235959_to_01_000000"), false);
    }

    @Test
    public void t_datetime_difference_counts_the_boundaries_crossed_235959_to_11_000000() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/datetime_difference_counts_the_boundaries_crossed_235959_to_11_000000.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[hours: x|dateDiff(%2024-03-10T23:59:59, %2024-03-11T00:00:00, DurationUnit.HOURS), minutes: x|dateDiff(%2024-03-10T23:59:59, %2024-03-11T00:00:00, DurationUnit.MINUTES), seconds: x|dateDiff(%2024-03-10T23:59:59, %2024-03-11T00:00:00, DurationUnit.SECONDS), days: x|dateDiff(%2024-03-10T23:59:59, %2024-03-11T00:00:00, DurationUnit.DAYS), weeks: x|dateDiff(%2024-03-10T23:59:59, %2024-03-11T00:00:00, DurationUnit.WEEKS)])\n}\n", "companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_235959_to_11_000000"), false);
    }

    @Test
    public void t_decimal_constant_functions() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/decimal_constant_functions.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[abs: x|(-1.5D)->abs(), round: x|1.2345D->round(2)])\n}\n", "companies/companies_constant/decimal_constant_functions"), false);
    }

    @Test
    public void t_float_constant_functions() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/float_constant_functions.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[ceil: x|1.2->ceiling(), floor: x|1.8->floor(), sqrt: x|2.25->sqrt(), abs: x|(-1.5)->abs()])\n}\n", "companies/companies_constant/float_constant_functions"), false);
    }

    @Test
    public void t_float_constant_trigonometry() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/float_constant_trigonometry.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[sin: x|0.5->sin(), cos: x|0.5->cos(), tan: x|0.5->tan(), asin: x|0.5->asin(), acos: x|0.5->acos(), atan: x|0.5->atan(), atan2: x|atan2(1.0, 2), exp: x|0.5->exp(), log: x|0.5->log()])\n}\n", "companies/companies_constant/float_constant_trigonometry"), false);
    }

    @Test
    public void t_functions_of_a_text_constant_chain() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/functions_of_a_text_constant_chain.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[two: x|' Hello '->trim()->toUpper(), then_length: x|'Hello'->toUpper()->length(), three: x|'Hello'->reverseString()->substring(0, 2)])\n}\n", "companies/companies_constant/functions_of_a_text_constant_chain"), false);
    }

    @Test
    public void t_integer_constant_function_is_an_integer_in_arithmetic() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/integer_constant_function_is_an_integer_in_arithmetic.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[sum: x|((-3)->abs() + $x.id), scaled: x|((2->pow(3)) * 2)])\n}\n", "companies/companies_constant/integer_constant_function_is_an_integer_in_arithmetic"), false);
    }

    @Test
    public void t_integer_constant_functions() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/integer_constant_functions.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[abs: x|(-3)->abs(), mod: x|7->mod(3), power: x|(2->pow(3)), round: x|7->round(), sqrt: x|16->sqrt(), exp: x|0->exp(), log: x|1->log()])\n}\n", "companies/companies_constant/integer_constant_functions"), false);
    }

    @Test
    public void t_not_over_a_pattern_with_a_percent_in_it() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/not_over_a_pattern_with_a_percent_in_it.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(!('100% sure'->startsWith('1%')) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/not_over_a_pattern_with_a_percent_in_it"), false);
    }

    @Test
    public void t_round_of_a_decimal_halfway_rounds_to_the_even_number() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/round_of_a_decimal_halfway_rounds_to_the_even_number.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[half: x|0.5D->round(), two_and_a_half: x|2.5D->round(), negative_two_and_a_half: x|(-2.5D)->round(), to_a_place: x|1.25D->round(1), to_a_place_up: x|1.35D->round(1)])\n}\n", "companies/companies_constant/round_of_a_decimal_halfway_rounds_to_the_even_number"), false);
    }

    @Test
    public void t_round_of_a_value_halfway_rounds_to_the_even_number() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/round_of_a_value_halfway_rounds_to_the_even_number.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[half: x|0.5->round(), one_and_a_half: x|1.5->round(), two_and_a_half: x|2.5->round(), negative_two_and_a_half: x|(-2.5)->round(), below_half: x|2.4->round(), above_half: x|2.6->round()])\n}\n", "companies/companies_constant/round_of_a_value_halfway_rounds_to_the_even_number"), false);
    }

    @Test
    public void t_text_constant_case_and_trimming() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/text_constant_case_and_trimming.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[upper: x|'Hello'->toUpper(), lower: x|'Hello'->toLower(), strip: x|'  hi  '->trim(), lstrip: x|'  hi  '->ltrim(), rstrip: x|'  hi  '->rtrim(), reverse: x|'abc'->reverseString()])\n}\n", "companies/companies_constant/text_constant_case_and_trimming"), false);
    }

    @Test
    public void t_text_constant_contains_and_matches() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/text_constant_contains_and_matches.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(('Hello'->contains('ell') && 'Hello'->matches('^H.*o$')) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/text_constant_contains_and_matches"), false);
    }

    @Test
    public void t_text_constant_default_column_name_is_the_function_and_the_value() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/text_constant_default_column_name_is_the_function_and_the_value.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~['Length Hello': x|'Hello'->length(), 'Upper Hello': x|'Hello'->toUpper()])\n}\n", "companies/companies_constant/text_constant_default_column_name_is_the_function_and_the_value"), false);
    }

    @Test
    public void t_text_constant_joins_with_text() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/text_constant_joins_with_text.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[after: x|('a' + 'b'), before: x|('z' + 'a'), column: x|('a' + $x.name)])\n}\n", "companies/companies_constant/text_constant_joins_with_text"), false);
    }

    @Test
    public void t_text_constant_length_and_pieces() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/text_constant_length_and_pieces.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[length: x|'Hello'->length(), left: x|'Hello'->substring(0, 2), right: x|'Hello'->substring('Hello'->length() - 2), repeat: x|'ab'->repeatString(2), times: x|('ab' * 3), replace: x|'Hello'->replace('l', 'L'), substring: x|'Hello'->substring(1, 3), slice: x|'Hello'->substring(1, 3), backwards: x|'Hello'->reverseString()])\n}\n", "companies/companies_constant/text_constant_length_and_pieces"), false);
    }

    @Test
    public void t_text_constant_pattern_test_that_fails_keeps_none() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/text_constant_pattern_test_that_fails_keeps_none.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|'Hello'->endsWith('x'))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/text_constant_pattern_test_that_fails_keeps_none"), false);
    }

    @Test
    public void t_text_constant_pattern_test_that_holds_keeps_the_rows() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/text_constant_pattern_test_that_holds_keeps_the_rows.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|('Hello'->startsWith('He') && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/text_constant_pattern_test_that_holds_keeps_the_rows"), false);
    }

    @Test
    public void t_the_escape_character_in_a_pattern_is_itself() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/the_escape_character_in_a_pattern_is_itself.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(('wow!'->endsWith('w!') && !('wow'->endsWith('w!'))) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/the_escape_character_in_a_pattern_is_itself"), false);
    }

    @Test
    public void t_the_microsecond_of_a_datetime_constant() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/the_microsecond_of_a_datetime_constant.csv", LegendHarness.run("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[some: x|%2024-02-29T10:00:00.123456->microsecond(), largest: x|%2024-12-31T23:59:59.999999->microsecond(), smallest: x|%2024-01-01T00:00:00.000001->microsecond(), leading_zeros: x|%2024-01-01T00:00:05.000020->microsecond(), before_1970: x|%1969-12-31T23:59:59.250000->microsecond()])\n}\n", "companies/companies_constant/the_microsecond_of_a_datetime_constant"), false);
    }
}
