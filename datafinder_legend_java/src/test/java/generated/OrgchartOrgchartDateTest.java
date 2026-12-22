package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/orgchart_date: do not edit.
public class OrgchartOrgchartDateTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    public void t_a_condition_that_is_a_column_of_a_result_is_a_boolean_that_can_be_tested_in_a_list() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_condition_that_is_a_column_of_a_result_is_a_boolean_that_can_be_tested_in_a_list.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[id: x|$x.id, late: x|($x.startDate > %2020-12-31)])->extend(~[listed: r|$r.late->in([true, false])])->extend(~[only_true: r|$r.late->in([true])])->sort([ascending(~id)])\n}\n", "orgchart/orgchart_date/a_condition_that_is_a_column_of_a_result_is_a_boolean_that_can_be_tested_in_a_list"), true, false);
    }

    @Test
    public void t_a_date_column_equals_a_date_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_date_column_equals_a_date_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate == '2020-02-29'))->project(~[Id: x|$x.id])\n}\n", "orgchart/orgchart_date/a_date_column_equals_a_date_written_as_text"), false, false);
    }

    @Test
    public void t_a_date_column_is_after_a_date_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_date_column_is_after_a_date_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate > '2020-02-29'))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/a_date_column_is_after_a_date_written_as_text"), true, false);
    }

    @Test
    public void t_a_date_column_is_at_or_before_the_last_day_of_a_year_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_date_column_is_at_or_before_the_last_day_of_a_year_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate <= '2019-12-31'))->project(~[Id: x|$x.id])\n}\n", "orgchart/orgchart_date/a_date_column_is_at_or_before_the_last_day_of_a_year_written_as_text"), false, false);
    }

    @Test
    public void t_a_date_column_is_in_dates_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_date_column_is_in_dates_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.startDate->in(['2019-12-31', '2023-07-14']))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/a_date_column_is_in_dates_written_as_text"), true, false);
    }

    @Test
    public void t_a_date_column_is_not_equal_to_a_date_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_date_column_is_not_equal_to_a_date_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate != '2020-02-29'))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/a_date_column_is_not_equal_to_a_date_written_as_text"), true, false);
    }

    @Test
    public void t_a_date_column_is_not_in_dates_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_date_column_is_not_in_dates_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|!($x.startDate->in(['2019-12-31', '2023-07-14'])))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/a_date_column_is_not_in_dates_written_as_text"), true, false);
    }

    @Test
    public void t_a_date_is_in_a_list_of_dates() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_date_is_in_a_list_of_dates.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.startDate->in([%2019-12-31, %2020-02-29]))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart_date/a_date_is_in_a_list_of_dates"), true, false);
    }

    @Test
    public void t_a_date_is_not_in_a_list_of_dates() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_date_is_not_in_a_list_of_dates.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|!($x.startDate->in([%2019-12-31, %2020-02-29])))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart_date/a_date_is_not_in_a_list_of_dates"), true, false);
    }

    @Test
    public void t_a_date_minus_a_day_is_after_a_date_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_date_minus_a_day_is_after_a_date_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate->adjust(-1, DurationUnit.DAYS) > '2021-02-28'))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/a_date_minus_a_day_is_after_a_date_written_as_text"), true, false);
    }

    @Test
    public void t_a_date_part_is_in_a_list() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_date_part_is_in_a_list.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.startDate->year()->in([2019, 2021]))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/a_date_part_is_in_a_list"), true, false);
    }

    @Test
    public void t_a_date_plus_a_day_equals_a_date_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_date_plus_a_day_equals_a_date_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate->adjust(1, DurationUnit.DAYS) == '2020-01-01'))->project(~[Id: x|$x.id])\n}\n", "orgchart/orgchart_date/a_date_plus_a_day_equals_a_date_written_as_text"), false, false);
    }

    @Test
    public void t_a_date_plus_a_day_is_in_dates_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_date_plus_a_day_is_in_dates_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.startDate->adjust(1, DurationUnit.DAYS)->in(['2020-01-01', '2023-07-15']))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/a_date_plus_a_day_is_in_dates_written_as_text"), true, false);
    }

    @Test
    public void t_a_filter_on_a_date_a_day_later() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_filter_on_a_date_a_day_later.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate == %2020-02-28->adjust(1, DurationUnit.DAYS)))->project(~[Id: x|$x.id])\n}\n", "orgchart/orgchart_date/a_filter_on_a_date_a_day_later"), false, false);
    }

    @Test
    public void t_a_filter_on_the_name_of_the_day() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_filter_on_the_name_of_the_day.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate->dayOfWeek()->toString() == 'Saturday'))->project(~[Id: x|$x.id])\n}\n", "orgchart/orgchart_date/a_filter_on_the_name_of_the_day"), false, false);
    }

    @Test
    public void t_a_leap_day_plus_a_day_equals_the_first_of_march_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_leap_day_plus_a_day_equals_the_first_of_march_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate->adjust(1, DurationUnit.DAYS) == '2020-03-01'))->project(~[Id: x|$x.id])\n}\n", "orgchart/orgchart_date/a_leap_day_plus_a_day_equals_the_first_of_march_written_as_text"), false, false);
    }

    @Test
    public void t_a_leap_day_plus_a_month_equals_a_date_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_leap_day_plus_a_month_equals_a_date_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate->adjust(1, DurationUnit.MONTHS) == '2020-03-29'))->project(~[Id: x|$x.id])\n}\n", "orgchart/orgchart_date/a_leap_day_plus_a_month_equals_a_date_written_as_text"), false, false);
    }

    @Test
    public void t_a_timedelta_with_microseconds_is_added_to_a_datetime() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/a_timedelta_with_microseconds_is_added_to_a_datetime.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['Add Microseconds 2014-12-04 15:22:23': x|%2014-12-04T15:22:23->adjust(1500000, DurationUnit.MICROSECONDS)])\n}\n", "orgchart/orgchart_date/a_timedelta_with_microseconds_is_added_to_a_datetime"), false, false);
    }

    @Test
    public void t_add_days_ten() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/add_days_ten.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['Add Days Start Date': x|$x.startDate->adjust(10, DurationUnit.DAYS)])\n}\n", "orgchart/orgchart_date/add_days_ten"), false, false);
    }

    @Test
    public void t_add_microseconds_to_a_datetime() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/add_microseconds_to_a_datetime.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['Add Microseconds 2014-12-04 15:22:23': x|%2014-12-04T15:22:23->adjust(123456, DurationUnit.MICROSECONDS)])\n}\n", "orgchart/orgchart_date/add_microseconds_to_a_datetime"), false, false);
    }

    @Test
    public void t_add_months_one() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/add_months_one.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['Add Months Start Date': x|$x.startDate->adjust(1, DurationUnit.MONTHS)])\n}\n", "orgchart/orgchart_date/add_months_one"), false, false);
    }

    @Test
    public void t_add_months_takes_the_last_day_of_a_short_month() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/add_months_takes_the_last_day_of_a_short_month.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['Add Months Start Date': x|$x.startDate->adjust(2, DurationUnit.MONTHS)])\n}\n", "orgchart/orgchart_date/add_months_takes_the_last_day_of_a_short_month"), false, false);
    }

    @Test
    public void t_add_months_to_the_last_day_of_a_month_keeps_the_day() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/add_months_to_the_last_day_of_a_month_keeps_the_day.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['Add Months 2021-04-30': x|%2021-04-30->adjust(1, DurationUnit.MONTHS)])\n}\n", "orgchart/orgchart_date/add_months_to_the_last_day_of_a_month_keeps_the_day"), false, false);
    }

    @Test
    public void t_add_timedelta_days() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/add_timedelta_days.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['Add Days Start Date': x|$x.startDate->adjust(432000000000, DurationUnit.MICROSECONDS)])\n}\n", "orgchart/orgchart_date/add_timedelta_days"), false, false);
    }

    @Test
    public void t_add_weeks() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/add_weeks.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['Add Weeks Start Date': x|$x.startDate->adjust(1, DurationUnit.WEEKS)])\n}\n", "orgchart/orgchart_date/add_weeks"), false, false);
    }

    @Test
    public void t_add_years_one() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/add_years_one.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['Add Years Start Date': x|$x.startDate->adjust(1, DurationUnit.YEARS)])\n}\n", "orgchart/orgchart_date/add_years_one"), false, false);
    }

    @Test
    public void t_add_years_to_the_last_day_of_february_keeps_the_day() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/add_years_to_the_last_day_of_february_keeps_the_day.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['Add Years 2019-02-28': x|%2019-02-28->adjust(1, DurationUnit.YEARS)])\n}\n", "orgchart/orgchart_date/add_years_to_the_last_day_of_february_keeps_the_day"), false, false);
    }

    @Test
    public void t_an_integer_is_not_in_a_list_of_integers() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/an_integer_is_not_in_a_list_of_integers.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|!($x.id->in([1, 2])))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart_date/an_integer_is_not_in_a_list_of_integers"), true, false);
    }

    @Test
    public void t_day_extract() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/day_extract.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['Day Start Date': x|$x.startDate->dayOfMonth()])\n}\n", "orgchart/orgchart_date/day_extract"), false, false);
    }

    @Test
    public void t_day_of_week() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/day_of_week.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['Day Of Week Start Date': x|$x.startDate->dayOfWeekNumber()])\n}\n", "orgchart/orgchart_date/day_of_week"), false, false);
    }

    @Test
    public void t_day_of_week_name() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/day_of_week_name.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['Day Of Week Name Start Date': x|$x.startDate->dayOfWeek()->toString()])\n}\n", "orgchart/orgchart_date/day_of_week_name"), false, false);
    }

    @Test
    public void t_day_of_year_extract() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/day_of_year_extract.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['Day Of Year Start Date': x|$x.startDate->dayOfYear()])\n}\n", "orgchart/orgchart_date/day_of_year_extract"), false, false);
    }

    @Test
    public void t_diff_days() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/diff_days.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['Diff Days Start Date': x|dateDiff($x.startDate, %2020-01-10, DurationUnit.DAYS)])\n}\n", "orgchart/orgchart_date/diff_days"), false, false);
    }

    @Test
    public void t_diff_months() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/diff_months.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['Diff Months Start Date': x|dateDiff($x.startDate, %2020-05-29, DurationUnit.MONTHS)])\n}\n", "orgchart/orgchart_date/diff_months"), false, false);
    }

    @Test
    public void t_diff_years() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/diff_years.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 3))->project(~['Diff Years Start Date': x|dateDiff($x.startDate, %2026-03-01, DurationUnit.YEARS)])\n}\n", "orgchart/orgchart_date/diff_years"), false, false);
    }

    @Test
    public void t_earliest_and_latest_date() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/earliest_and_latest_date.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[_0: x|$x.startDate, _1: x|$x.startDate])->aggregate(~['Min Start Date': x|$x._0 : y|$y->min(), 'Max Start Date': x|$x._1 : y|$y->max()])\n}\n", "orgchart/orgchart_date/earliest_and_latest_date"), false, false);
    }

    @Test
    public void t_filter_on_first_day_of_month() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/filter_on_first_day_of_month.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate->firstDayOfMonth() == %2020-02-01))->project(~[Id: x|$x.id])\n}\n", "orgchart/orgchart_date/filter_on_first_day_of_month"), false, false);
    }

    @Test
    public void t_first_day_of_month() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/first_day_of_month.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['First Day Of Month Start Date': x|$x.startDate->firstDayOfMonth()])\n}\n", "orgchart/orgchart_date/first_day_of_month"), false, false);
    }

    @Test
    public void t_first_day_of_quarter() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/first_day_of_quarter.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 3))->project(~['First Day Of Quarter Start Date': x|$x.startDate->firstDayOfQuarter()])\n}\n", "orgchart/orgchart_date/first_day_of_quarter"), false, false);
    }

    @Test
    public void t_first_day_of_week() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/first_day_of_week.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['First Day Of Week Start Date': x|$x.startDate->firstDayOfWeek()])\n}\n", "orgchart/orgchart_date/first_day_of_week"), false, false);
    }

    @Test
    public void t_first_day_of_year() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/first_day_of_year.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 4))->project(~['First Day Of Year Start Date': x|$x.startDate->firstDayOfYear()])\n}\n", "orgchart/orgchart_date/first_day_of_year"), false, false);
    }

    @Test
    public void t_id_eq_operator() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/id_eq_operator.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~[Id: x|$x.id])\n}\n", "orgchart/orgchart_date/id_eq_operator"), false, false);
    }

    @Test
    public void t_id_ge() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/id_ge.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id >= 2))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/id_ge"), true, false);
    }

    @Test
    public void t_id_gt() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/id_gt.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id > 1))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/id_gt"), true, false);
    }

    @Test
    public void t_id_le() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/id_le.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id <= 2))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/id_le"), true, false);
    }

    @Test
    public void t_id_lt() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/id_lt.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id < 3))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/id_lt"), true, false);
    }

    @Test
    public void t_month_extract() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/month_extract.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['Month Start Date': x|$x.startDate->monthNumber()])\n}\n", "orgchart/orgchart_date/month_extract"), false, false);
    }

    @Test
    public void t_most_recent_monday() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/most_recent_monday.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['Most Recent Day Of Week Start Date': x|$x.startDate->mostRecentDayOfWeek(DayOfWeek.Monday)])\n}\n", "orgchart/orgchart_date/most_recent_monday"), false, false);
    }

    @Test
    public void t_no_row_is_today() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/no_row_is_today.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate == today()))->project(~[Id: x|$x.id])\n}\n", "orgchart/orgchart_date/no_row_is_today"), false, false);
    }

    @Test
    public void t_quarter_extract() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/quarter_extract.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 4))->project(~['Quarter Start Date': x|$x.startDate->quarter()])\n}\n", "orgchart/orgchart_date/quarter_extract"), false, false);
    }

    @Test
    @Ignore("the function previous_day_of_week")
    public void t_rows_after_the_previous_monday() {}

    @Test
    public void t_rows_before_now() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/rows_before_now.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate < now()))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/rows_before_now"), true, false);
    }

    @Test
    public void t_rows_before_the_first_day_of_this_month_quarter_and_year() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/rows_before_the_first_day_of_this_month_quarter_and_year.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|((($x.startDate < firstDayOfThisMonth()) && ($x.startDate < firstDayOfThisQuarter())) && ($x.startDate < firstDayOfThisYear())))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/rows_before_the_first_day_of_this_month_quarter_and_year"), true, false);
    }

    @Test
    public void t_rows_before_today() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/rows_before_today.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate < today()))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/rows_before_today"), true, false);
    }

    @Test
    public void t_start_date_eq() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/start_date_eq.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate == %2020-02-29))->project(~[Id: x|$x.id])\n}\n", "orgchart/orgchart_date/start_date_eq"), false, false);
    }

    @Test
    public void t_start_date_ge() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/start_date_ge.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate >= %2021-03-01))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/start_date_ge"), true, false);
    }

    @Test
    public void t_start_date_gt() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/start_date_gt.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate > %2021-03-01))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/start_date_gt"), true, false);
    }

    @Test
    public void t_start_date_le() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/start_date_le.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate <= %2021-03-01))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/orgchart_date/start_date_le"), true, false);
    }

    @Test
    public void t_start_date_lt() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/start_date_lt.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate < %2020-02-29))->project(~[Id: x|$x.id])\n}\n", "orgchart/orgchart_date/start_date_lt"), false, false);
    }

    @Test
    public void t_sub_timedelta_days() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/sub_timedelta_days.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 3))->project(~['Subtract Days Start Date': x|$x.startDate->adjust((-432000000000), DurationUnit.MICROSECONDS)])\n}\n", "orgchart/orgchart_date/sub_timedelta_days"), false, false);
    }

    @Test
    public void t_subtract_days_five() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/subtract_days_five.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 3))->project(~['Subtract Days Start Date': x|$x.startDate->adjust(-5, DurationUnit.DAYS)])\n}\n", "orgchart/orgchart_date/subtract_days_five"), false, false);
    }

    @Test
    public void t_subtract_months_one() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/subtract_months_one.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['Subtract Months Start Date': x|$x.startDate->adjust(-1, DurationUnit.MONTHS)])\n}\n", "orgchart/orgchart_date/subtract_months_one"), false, false);
    }

    @Test
    public void t_subtract_months_takes_the_last_day_of_a_short_month() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/subtract_months_takes_the_last_day_of_a_short_month.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['Subtract Months 2020-03-31': x|%2020-03-31->adjust(-1, DurationUnit.MONTHS)])\n}\n", "orgchart/orgchart_date/subtract_months_takes_the_last_day_of_a_short_month"), false, false);
    }

    @Test
    public void t_subtract_weeks() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/subtract_weeks.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['Subtract Weeks Start Date': x|$x.startDate->adjust(-2, DurationUnit.WEEKS)])\n}\n", "orgchart/orgchart_date/subtract_weeks"), false, false);
    }

    @Test
    public void t_subtract_years_one() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/subtract_years_one.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['Subtract Years Start Date': x|$x.startDate->adjust(-1, DurationUnit.YEARS)])\n}\n", "orgchart/orgchart_date/subtract_years_one"), false, false);
    }

    @Test
    public void t_the_date_of_a_datetime() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/the_date_of_a_datetime.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['Date 2024-03-15 13:45:10': x|%2024-03-15T13:45:10->datePart()])\n}\n", "orgchart/orgchart_date/the_date_of_a_datetime"), false, false);
    }

    @Test
    public void t_the_first_day_of_the_month_equals_a_date_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/the_first_day_of_the_month_equals_a_date_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate->firstDayOfMonth() == '2021-03-01'))->project(~[Id: x|$x.id])\n}\n", "orgchart/orgchart_date/the_first_day_of_the_month_equals_a_date_written_as_text"), false, false);
    }

    @Test
    public void t_the_most_recent_friday_of_a_friday_is_that_day() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/the_most_recent_friday_of_a_friday_is_that_day.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 4))->project(~['Most Recent Day Of Week Start Date': x|$x.startDate->mostRecentDayOfWeek(DayOfWeek.Friday)])\n}\n", "orgchart/orgchart_date/the_most_recent_friday_of_a_friday_is_that_day"), false, false);
    }

    @Test
    public void t_the_name_of_each_day_of_the_week() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/the_name_of_each_day_of_the_week.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['2024-03-04': x|%2024-03-04->dayOfWeek()->toString(), '2024-03-05': x|%2024-03-05->dayOfWeek()->toString(), '2024-03-06': x|%2024-03-06->dayOfWeek()->toString(), '2024-03-07': x|%2024-03-07->dayOfWeek()->toString(), '2024-03-08': x|%2024-03-08->dayOfWeek()->toString(), '2024-03-09': x|%2024-03-09->dayOfWeek()->toString(), '2024-03-10': x|%2024-03-10->dayOfWeek()->toString()])\n}\n", "orgchart/orgchart_date/the_name_of_each_day_of_the_week"), false, false);
    }

    @Test
    public void t_the_number_of_each_day_of_the_week_is_the_iso_number() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/the_number_of_each_day_of_the_week_is_the_iso_number.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['2024-03-04': x|%2024-03-04->dayOfWeekNumber(), '2024-03-05': x|%2024-03-05->dayOfWeekNumber(), '2024-03-06': x|%2024-03-06->dayOfWeekNumber(), '2024-03-07': x|%2024-03-07->dayOfWeekNumber(), '2024-03-08': x|%2024-03-08->dayOfWeekNumber(), '2024-03-09': x|%2024-03-09->dayOfWeekNumber(), '2024-03-10': x|%2024-03-10->dayOfWeekNumber()])\n}\n", "orgchart/orgchart_date/the_number_of_each_day_of_the_week_is_the_iso_number"), false, false);
    }

    @Test
    public void t_the_previous_friday_of_a_friday_is_a_week_before() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/the_previous_friday_of_a_friday_is_a_week_before.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 4))->project(~['Previous Day Of Week Start Date': x|$x.startDate->previousDayOfWeek(DayOfWeek.Friday)])\n}\n", "orgchart/orgchart_date/the_previous_friday_of_a_friday_is_a_week_before"), false, false);
    }

    @Test
    public void t_the_previous_sunday() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/the_previous_sunday.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['Previous Day Of Week Start Date': x|$x.startDate->previousDayOfWeek(DayOfWeek.Sunday)])\n}\n", "orgchart/orgchart_date/the_previous_sunday"), false, false);
    }

    @Test
    public void t_week_extract() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/week_extract.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 1))->project(~['Week Of Year Start Date': x|$x.startDate->weekOfYear()])\n}\n", "orgchart/orgchart_date/week_extract"), false, false);
    }

    @Test
    public void t_year_extract() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_date/year_extract.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.id == 2))->project(~['Year Start Date': x|$x.startDate->year()])\n}\n", "orgchart/orgchart_date/year_extract"), false, false);
    }
}
