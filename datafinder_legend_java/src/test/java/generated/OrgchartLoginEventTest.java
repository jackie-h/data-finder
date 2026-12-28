package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/login_event: do not edit.
public class OrgchartLoginEventTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    public void t_a_datetime_column_at_midnight_is_equal_to_a_date() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_at_midnight_is_equal_to_a_date.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt >= %2025-01-01))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_column_at_midnight_is_equal_to_a_date"), true, false);
    }

    @Test
    public void t_a_datetime_column_equals_a_date_written_as_text_at_midnight() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_equals_a_date_written_as_text_at_midnight.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt == %2025-01-01T00:00:00))->project(~[Id: x|$x.id])\n}\n", "orgchart/login_event/a_datetime_column_equals_a_date_written_as_text_at_midnight"), false, false);
    }

    @Test
    public void t_a_datetime_column_equals_a_datetime_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_equals_a_datetime_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt == %2025-01-01T00:00:00))->project(~[Id: x|$x.id])\n}\n", "orgchart/login_event/a_datetime_column_equals_a_datetime_written_as_text"), false, false);
    }

    @Test
    public void t_a_datetime_column_equals_a_datetime_written_with_a_fraction() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_equals_a_datetime_written_with_a_fraction.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt == %2024-12-31T23:59:59.5))->project(~[Id: x|$x.id])\n}\n", "orgchart/login_event/a_datetime_column_equals_a_datetime_written_with_a_fraction"), false, false);
    }

    @Test
    public void t_a_datetime_column_equals_a_datetime_written_with_a_t() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_equals_a_datetime_written_with_a_t.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt == %2024-02-29T10:00:00))->project(~[Id: x|$x.id])\n}\n", "orgchart/login_event/a_datetime_column_equals_a_datetime_written_with_a_t"), false, false);
    }

    @Test
    public void t_a_datetime_column_is_after_a_date_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_is_after_a_date_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt > %2024-12-31T00:00:00))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_column_is_after_a_date_written_as_text"), true, false);
    }

    @Test
    public void t_a_datetime_column_is_before_a_datetime_written_with_a_fraction() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_is_before_a_datetime_written_with_a_fraction.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt < %2024-03-10T08:55:30.25))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_column_is_before_a_datetime_written_with_a_fraction"), true, false);
    }

    @Test
    public void t_a_datetime_column_is_compared_with_a_date() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_is_compared_with_a_date.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt <= %2024-12-31))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_column_is_compared_with_a_date"), true, false);
    }

    @Test
    public void t_a_datetime_column_is_compared_with_a_datetime() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_is_compared_with_a_datetime.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt > %2024-12-31T23:59:59))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_column_is_compared_with_a_datetime"), true, false);
    }

    @Test
    public void t_a_datetime_column_is_compared_with_a_datetime_that_has_microseconds() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_is_compared_with_a_datetime_that_has_microseconds.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, after_75: x|($x.loggedInAt > %2024-12-31T23:59:59.750000), after_25: x|($x.loggedInAt > %2024-12-31T23:59:59.250000), is_50: x|($x.loggedInAt == %2024-12-31T23:59:59.500000)])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_column_is_compared_with_a_datetime_that_has_microseconds"), true, false);
    }

    @Test
    public void t_a_datetime_column_is_in_a_list() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_is_in_a_list.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|$x.loggedInAt->in([%2024-12-31T23:59:59, %2025-01-01T00:00:00]))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_column_is_in_a_list"), true, false);
    }

    @Test
    public void t_a_datetime_column_is_in_a_list_of_a_date_and_a_datetime() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_is_in_a_list_of_a_date_and_a_datetime.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|$x.loggedInAt->in([%2025-01-01, %2024-02-29T10:00:00]))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_column_is_in_a_list_of_a_date_and_a_datetime"), true, false);
    }

    @Test
    public void t_a_datetime_column_is_in_a_list_of_dates() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_is_in_a_list_of_dates.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|$x.loggedInAt->in([%2025-01-01, %2024-12-31]))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_column_is_in_a_list_of_dates"), true, false);
    }

    @Test
    public void t_a_datetime_column_is_in_datetimes_and_dates_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_is_in_datetimes_and_dates_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|$x.loggedInAt->in([%2024-02-29T10:00:00, %2025-01-01T00:00:00]))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_column_is_in_datetimes_and_dates_written_as_text"), true, false);
    }

    @Test
    public void t_a_datetime_column_is_not_equal_to_a_datetime() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_is_not_equal_to_a_datetime.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedOutAt != %2025-01-01T00:00:01))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_column_is_not_equal_to_a_datetime"), true, false);
    }

    @Test
    public void t_a_datetime_column_is_not_in_a_list() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_column_is_not_in_a_list.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|!($x.loggedInAt->in([%2024-12-31T23:59:59, %2025-01-01T00:00:00])))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_column_is_not_in_a_list"), true, false);
    }

    @Test
    public void t_a_datetime_minus_a_second_equals_a_datetime_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_minus_a_second_equals_a_datetime_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt->adjust(-1, DurationUnit.SECONDS) == %2024-12-31T23:59:58))->project(~[Id: x|$x.id])\n}\n", "orgchart/login_event/a_datetime_minus_a_second_equals_a_datetime_written_as_text"), false, false);
    }

    @Test
    public void t_a_datetime_plus_a_day_is_after_a_date_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_plus_a_day_is_after_a_date_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt->adjust(1, DurationUnit.DAYS) > %2025-01-01T00:00:00))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_plus_a_day_is_after_a_date_written_as_text"), true, false);
    }

    @Test
    public void t_a_datetime_plus_an_hour_equals_a_datetime_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_plus_an_hour_equals_a_datetime_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt->adjust(1, DurationUnit.HOURS) == %2024-02-29T11:00:00))->project(~[Id: x|$x.id])\n}\n", "orgchart/login_event/a_datetime_plus_an_hour_equals_a_datetime_written_as_text"), false, false);
    }

    @Test
    public void t_a_datetime_plus_minutes_is_in_datetimes_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_datetime_plus_minutes_is_in_datetimes_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|$x.loggedInAt->adjust(30, DurationUnit.MINUTES)->in([%2024-02-29T10:30:00, %2024-06-10T11:00:15]))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_datetime_plus_minutes_is_in_datetimes_written_as_text"), true, false);
    }

    @Test
    public void t_a_negative_number_of_hours_minutes_and_seconds_goes_the_other_way() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/a_negative_number_of_hours_minutes_and_seconds_goes_the_other_way.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, plus_minus_3_hours: x|$x.loggedInAt->adjust((-3), DurationUnit.HOURS), minus_minus_30_seconds: x|$x.loggedInAt->adjust(-(-30), DurationUnit.SECONDS), plus_minus_90_minutes: x|$x.loggedInAt->adjust((-90), DurationUnit.MINUTES)])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/a_negative_number_of_hours_minutes_and_seconds_goes_the_other_way"), true, false);
    }

    @Test
    public void t_an_interval_in_a_when() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/an_interval_in_a_when.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, length: x|if((dateDiff($x.loggedInAt, $x.loggedOutAt, DurationUnit.MICROSECONDS) > 500000), |'long', |'short')])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/an_interval_in_a_when"), true, false);
    }

    @Test
    public void t_an_interval_is_compared_with_a_timedelta_of_microseconds() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/an_interval_is_compared_with_a_timedelta_of_microseconds.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|(dateDiff($x.loggedInAt, $x.loggedOutAt, DurationUnit.MICROSECONDS) > 500000))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/an_interval_is_compared_with_a_timedelta_of_microseconds"), true, false);
    }

    @Test
    public void t_an_interval_of_a_fraction_of_a_second_is_compared_with_a_timedelta() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/an_interval_of_a_fraction_of_a_second_is_compared_with_a_timedelta.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|(dateDiff($x.loggedInAt, $x.loggedOutAt, DurationUnit.MICROSECONDS) < 0))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/an_interval_of_a_fraction_of_a_second_is_compared_with_a_timedelta"), true, false);
    }

    @Test
    public void t_first_day_of_the_week_month_quarter_and_year_of_a_datetime_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/first_day_of_the_week_month_quarter_and_year_of_a_datetime_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, week: x|$x.loggedInAt->firstDayOfWeek(), month: x|$x.loggedInAt->firstDayOfMonth(), quarter: x|$x.loggedInAt->firstDayOfQuarter(), year: x|$x.loggedInAt->firstDayOfYear()])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/first_day_of_the_week_month_quarter_and_year_of_a_datetime_column"), true, false);
    }

    @Test
    public void t_hours_added_to_and_subtracted_from_a_datetime_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/hours_added_to_and_subtracted_from_a_datetime_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, plus_1: x|$x.loggedInAt->adjust(1, DurationUnit.HOURS), minus_1: x|$x.loggedInAt->adjust(-1, DurationUnit.HOURS), plus_24: x|$x.loggedInAt->adjust(24, DurationUnit.HOURS)])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/hours_added_to_and_subtracted_from_a_datetime_column"), true, false);
    }

    @Test
    public void t_microseconds_added_to_and_subtracted_from_a_datetime_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/microseconds_added_to_and_subtracted_from_a_datetime_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, plus: x|$x.loggedInAt->adjust(750000, DurationUnit.MICROSECONDS), minus_one: x|$x.loggedInAt->adjust(-1, DurationUnit.MICROSECONDS), minus_half_a_second: x|$x.loggedInAt->adjust(-500000, DurationUnit.MICROSECONDS)])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/microseconds_added_to_and_subtracted_from_a_datetime_column"), true, false);
    }

    @Test
    public void t_minutes_and_seconds_added_to_and_subtracted_from_a_datetime_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/minutes_and_seconds_added_to_and_subtracted_from_a_datetime_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, plus_minute: x|$x.loggedInAt->adjust(1, DurationUnit.MINUTES), minus_minute: x|$x.loggedInAt->adjust(-1, DurationUnit.MINUTES), plus_second: x|$x.loggedInAt->adjust(1, DurationUnit.SECONDS), minus_second: x|$x.loggedInAt->adjust(-1, DurationUnit.SECONDS)])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/minutes_and_seconds_added_to_and_subtracted_from_a_datetime_column"), true, false);
    }

    @Test
    public void t_sorted_by_an_interval() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/sorted_by_an_interval.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, _s0: x|($x.loggedOutAt - $x.loggedInAt)])->sort([ascending(~_s0), ascending(~Id)])->select(~[Id])\n}\n", "orgchart/login_event/sorted_by_an_interval"), true, false);
    }

    @Test
    public void t_the_day_of_the_year_the_day_of_the_week_and_its_name_of_a_datetime_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/the_day_of_the_year_the_day_of_the_week_and_its_name_of_a_datetime_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, day_of_year: x|$x.loggedInAt->dayOfYear(), day_of_week: x|$x.loggedInAt->dayOfWeekNumber(), name_of_the_day: x|$x.loggedInAt->dayOfWeek()->toString()])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/the_day_of_the_year_the_day_of_the_week_and_its_name_of_a_datetime_column"), true, false);
    }

    @Test
    public void t_the_difference_between_a_datetime_column_and_a_datetime() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/the_difference_between_a_datetime_column_and_a_datetime.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, hours: x|dateDiff($x.loggedInAt, %2025-01-01T00:00:00, DurationUnit.HOURS), days: x|dateDiff($x.loggedInAt, %2025-01-01T00:00:00, DurationUnit.DAYS), weeks: x|dateDiff($x.loggedInAt, %2025-01-01T00:00:00, DurationUnit.WEEKS), months: x|dateDiff($x.loggedInAt, %2025-01-01T00:00:00, DurationUnit.MONTHS), years: x|dateDiff($x.loggedInAt, %2025-01-01T00:00:00, DurationUnit.YEARS)])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/the_difference_between_a_datetime_column_and_a_datetime"), true, false);
    }

    @Test
    public void t_the_difference_between_two_datetime_columns() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/the_difference_between_two_datetime_columns.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, seconds: x|dateDiff($x.loggedInAt, $x.loggedOutAt, DurationUnit.SECONDS), minutes: x|dateDiff($x.loggedInAt, $x.loggedOutAt, DurationUnit.MINUTES), hours: x|dateDiff($x.loggedInAt, $x.loggedOutAt, DurationUnit.HOURS), days: x|dateDiff($x.loggedInAt, $x.loggedOutAt, DurationUnit.DAYS)])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/the_difference_between_two_datetime_columns"), true, false);
    }

    @Test
    public void t_the_difference_in_hours_of_two_datetime_columns_is_compared_with_a_number() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/the_difference_in_hours_of_two_datetime_columns_is_compared_with_a_number.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|(dateDiff($x.loggedInAt, $x.loggedOutAt, DurationUnit.HOURS) > 0))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/the_difference_in_hours_of_two_datetime_columns_is_compared_with_a_number"), true, false);
    }

    @Test
    public void t_the_earliest_and_latest_login() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/the_earliest_and_latest_login.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[_0: x|$x.loggedInAt, _1: x|$x.loggedInAt])->aggregate(~[first: x|$x._0 : y|$y->min(), last: x|$x._1 : y|$y->max()])\n}\n", "orgchart/login_event/the_earliest_and_latest_login"), false, false);
    }

    @Test
    public void t_the_earliest_login_of_each_employee_is_before_a_date_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/the_earliest_login_of_each_employee_is_before_a_date_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~['Employee Name': x|$x.employee.name, _1: x|$x.loggedInAt])->groupBy(~['Employee Name'], ~[first: x|$x._1 : y|$y->min()])->filter(x|($x.first < %2024-12-31T00:00:00))->sort([ascending(~'Employee Name')])\n}\n", "orgchart/login_event/the_earliest_login_of_each_employee_is_before_a_date_written_as_text"), true, false);
    }

    @Test
    public void t_the_employee_of_each_login() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/the_employee_of_each_login.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, 'Employee Name': x|$x.employee.name])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/the_employee_of_each_login"), true, false);
    }

    @Test
    public void t_the_hour_minute_and_second_of_a_datetime_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/the_hour_minute_and_second_of_a_datetime_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, hour: x|$x.loggedInAt->hour(), minute: x|$x.loggedInAt->minute(), second: x|$x.loggedInAt->second()])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/the_hour_minute_and_second_of_a_datetime_column"), true, false);
    }

    @Test
    public void t_the_hour_of_a_datetime_column_is_compared_with_a_number() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/the_hour_of_a_datetime_column_is_compared_with_a_number.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt->hour() >= 10))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/the_hour_of_a_datetime_column_is_compared_with_a_number"), true, false);
    }

    @Test
    public void t_the_hours_minutes_seconds_and_days_from_a_datetime_column_to_a_datetime() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/the_hours_minutes_seconds_and_days_from_a_datetime_column_to_a_datetime.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, hours: x|dateDiff($x.loggedInAt, %2025-01-01T00:00:00, DurationUnit.HOURS), minutes: x|dateDiff($x.loggedInAt, %2025-01-01T00:00:00, DurationUnit.MINUTES), seconds: x|dateDiff($x.loggedInAt, %2025-01-01T00:00:00, DurationUnit.SECONDS), days: x|dateDiff($x.loggedInAt, %2025-01-01T00:00:00, DurationUnit.DAYS)])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/the_hours_minutes_seconds_and_days_from_a_datetime_column_to_a_datetime"), true, false);
    }

    @Test
    public void t_the_latest_login_of_each_employee_is_at_or_after_a_datetime_written_as_text() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/the_latest_login_of_each_employee_is_at_or_after_a_datetime_written_as_text.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~['Employee Name': x|$x.employee.name, _1: x|$x.loggedInAt])->groupBy(~['Employee Name'], ~[last: x|$x._1 : y|$y->max()])->filter(x|($x.last >= %2025-01-01T00:00:00))->sort([ascending(~'Employee Name')])\n}\n", "orgchart/login_event/the_latest_login_of_each_employee_is_at_or_after_a_datetime_written_as_text"), true, false);
    }

    @Test
    public void t_the_microsecond_of_a_datetime_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/the_microsecond_of_a_datetime_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, second: x|$x.loggedInAt->second(), microsecond: x|$x.loggedInAt->microsecond()])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/the_microsecond_of_a_datetime_column"), true, false);
    }

    @Test
    public void t_the_most_recent_and_the_previous_day_of_the_week_of_a_datetime_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/the_most_recent_and_the_previous_day_of_the_week_of_a_datetime_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, recent_monday: x|$x.loggedInAt->mostRecentDayOfWeek(DayOfWeek.Monday), recent_sunday: x|$x.loggedInAt->mostRecentDayOfWeek(DayOfWeek.Sunday), previous_sunday: x|$x.loggedInAt->previousDayOfWeek(DayOfWeek.Sunday), previous_wednesday: x|$x.loggedInAt->previousDayOfWeek(DayOfWeek.Wednesday)])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/the_most_recent_and_the_previous_day_of_the_week_of_a_datetime_column"), true, false);
    }

    @Test
    public void t_two_datetime_columns_compared() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/two_datetime_columns_compared.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, lt: x|($x.loggedInAt < $x.loggedOutAt), lte: x|($x.loggedInAt <= $x.loggedOutAt), gt: x|($x.loggedInAt > $x.loggedOutAt), gte: x|($x.loggedInAt >= $x.loggedOutAt), eq: x|($x.loggedInAt == $x.loggedOutAt), ne: x|($x.loggedInAt != $x.loggedOutAt)])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/two_datetime_columns_compared"), true, false);
    }

    @Test
    public void t_weeks_added_to_and_subtracted_from_a_datetime_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/login_event/weeks_added_to_and_subtracted_from_a_datetime_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->project(~[Id: x|$x.id, next_week: x|$x.loggedInAt->adjust(1, DurationUnit.WEEKS), two_weeks_before: x|$x.loggedInAt->adjust(-2, DurationUnit.WEEKS)])->sort([ascending(~Id)])\n}\n", "orgchart/login_event/weeks_added_to_and_subtracted_from_a_datetime_column"), true, false);
    }
}
