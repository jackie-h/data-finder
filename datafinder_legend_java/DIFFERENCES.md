# Where the specs and Legend differ

Written by `tools/differences_report.py` from the last `mvn test`: each spec that is translated runs in Legend (on PostgreSQL in a container), and its columns and rows are compared with the CSV of the spec. A failure is a difference, left as it is: the generator does not work around what Legend refuses.

- passed: 376
- different: 512
- not translated (ignored): 282

## Another error from Legend (174)

### `orgchart/review/a_boolean_column_is_equal_to_a_comparison`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_()], (f.approved() == (f.rating() > 2.0))).order_by(f.id_().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: syntax error at or near ">"

### `table_milestoning/table_milestoning_fee/a_business_date_is_the_day_and_not_a_range`

    f.find_all("2024-06-02", "2024-06-02", [f.code(), f.amount()]).order_by(f.code().ascending())

Legend: Milestone column 'from_z' not found on table definition

### `table_milestoning/table_milestoning_fee/a_business_date_takes_the_place_of_a_business_range`

    f.find_all("2024-06-01", "2024-06-02", [f.code(), f.amount()]).order_by(f.code().ascending())

Legend: Milestone column 'from_z' not found on table definition

### `table_milestoning/table_milestoning_rate/a_business_infinity_of_the_table_ends_the_range_in_that_date`

    f.find_all("2024-06-01", "2024-06-02", [f.code(), f.rate()]).order_by(f.code().ascending())

Legend: Milestone column 'from_z' not found on table definition

### `finance/trade_navigation_date/a_call_with_a_time_does_not_change_the_plain_accessor`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.account().name()]).order_by(f.symbol().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by/a_column_beside_an_aggregate_of_aggregates_is_grouped`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), (f.price().sum() / f.price().count())]).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `joins_through_tables/joins_through_tables_employee/a_date_before_any_row_of_the_table_on_the_way_finds_no_country`

    f.find_all([f.name(), f.citizenship(business_date="1990-01-01").name()]).order_by(f.name().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `orgchart/orgchart_date/a_date_column_equals_a_date_written_as_text`

    f.find_all([f.id_()], f.start_date().eq("2020-02-29"))

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: date = text

### `orgchart/orgchart_date/a_date_column_is_in_dates_written_as_text`

    f.find_all([f.id_()], f.start_date().is_in(["2019-12-31", "2023-07-14"])).order_by(f.id_().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: date = text

### `orgchart/orgchart_date/a_date_column_is_not_equal_to_a_date_written_as_text`

    f.find_all([f.id_()], f.start_date().ne("2020-02-29")).order_by(f.id_().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: date = text

### `orgchart/orgchart_date/a_date_column_is_not_in_dates_written_as_text`

    f.find_all([f.id_()], f.start_date().is_not_in(["2019-12-31", "2023-07-14"])).order_by(f.id_().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: date <> text

### `joins_through_tables/joins_through_tables_employee/a_date_given_to_a_property_of_the_embedded_address_reaches_the_table_on_the_way`

    f.find_all([f.name(), f.home().country(business_date="2005-01-01").name()]).order_by(f.name().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `joins_through_tables/joins_through_tables_employee/a_date_given_to_the_property_reaches_the_table_on_the_way`

    f.find_all([f.name(), f.citizenship(business_date="2005-01-01").name()]).order_by(f.name().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `orgchart/orgchart_date/a_date_plus_a_day_equals_a_date_written_as_text`

    f.find_all([f.id_()], f.start_date().add_days(1).eq("2020-01-01"))

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/orgchart_date/a_date_plus_a_day_is_in_dates_written_as_text`

    f.find_all([f.id_()], f.start_date().add_days(1).is_in(["2020-01-01", "2023-07-15"])).order_by(f.id_().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/login_event/a_datetime_column_equals_a_date_written_as_text_at_midnight`

    f.find_all([f.id_()], f.logged_in_at().eq("2025-01-01"))

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/login_event/a_datetime_column_equals_a_datetime_written_as_text`

    f.find_all([f.id_()], f.logged_in_at().eq("2025-01-01 00:00:00"))

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/login_event/a_datetime_column_equals_a_datetime_written_with_a_fraction`

    f.find_all([f.id_()], f.logged_in_at().eq("2024-12-31 23:59:59.5"))

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/login_event/a_datetime_column_equals_a_datetime_written_with_a_t`

    f.find_all([f.id_()], f.logged_in_at().eq("2024-02-29T10:00:00"))

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/login_event/a_datetime_column_is_in_datetimes_and_dates_written_as_text`

    f.find_all([f.id_()], f.logged_in_at().is_in(["2024-02-29 10:00:00", "2025-01-01"])).order_by(f.id_().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/login_event/a_datetime_minus_a_second_equals_a_datetime_written_as_text`

    f.find_all([f.id_()], f.logged_in_at().subtract_seconds(1).eq("2024-12-31 23:59:58"))

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/login_event/a_datetime_plus_an_hour_equals_a_datetime_written_as_text`

    f.find_all([f.id_()], f.logged_in_at().add_hours(1).eq("2024-02-29 11:00:00"))

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/login_event/a_datetime_plus_minutes_is_in_datetimes_written_as_text`

    f.find_all([f.id_()], f.logged_in_at().add_minutes(30).is_in(["2024-02-29 10:30:00", "2024-06-10 11:00:15"])).order_by(f.id_().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `finance/trade_multi_hop/a_filter_on_a_milestoned_navigation_applies_at_the_query_time`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.account().filter(lambda each: each.name().eq("Acme Ltd")).branch().city()], f.symbol().eq("AAPL"))

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_multi_hop/a_filter_on_a_milestoned_navigation_that_no_live_version_holds_leaves_nothing_below_it`

    f.find_all(None, "2023-12-01 12:00:00", [f.symbol(), f.account().filter(lambda each: each.name().eq("Acme Ltd")).branch().city()], f.symbol().eq("AAPL"))

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `joins_through_tables/joins_through_tables_employee/a_filter_on_a_property_mapped_through_another_table`

    f.find_all([f.name()], f.citizenship(business_date="2024-01-01").name().eq("United Kingdom")).order_by(f.name().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `joins_through_tables/joins_through_tables_employee/a_filter_on_a_property_of_the_embedded_address_that_reaches_another_table`

    f.find_all([f.name()], f.home().country(business_date="2024-01-01").name().eq("United States"))

Legend: no viable alternative at input '[spec::DB],'

### `orgchart/orgchart_date/a_leap_day_plus_a_day_equals_the_first_of_march_written_as_text`

    f.find_all([f.id_()], f.start_date().add_days(1).eq("2020-03-01"))

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/orgchart_date/a_leap_day_plus_a_month_equals_a_date_written_as_text`

    f.find_all([f.id_()], f.start_date().add_months(1).eq("2020-03-29"))

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `processing_snapshot/processing_snapshot_position/a_navigation_given_another_time_reads_the_snapshot_of_that_time`

    f.find_all([f.id_(), f.quotes(processing_time=datetime('2024-01-02T09:00:00')).price()]).order_by(f.id_().ascending())

Legend: Can't find property 'processing_time' in class 'spec::Quote'

### `finance/account/a_navigation_is_filtered_by_a_boolean_false`

    f.find_all(None, "2021-06-01 12:00:00", [f.name(), f.trades(isSettled=False).symbol().alias("unsettled")])

Legend: org.postgresql.util.PSQLException: ERROR: column root.id does not exist

### `finance/account/a_navigation_is_filtered_by_a_boolean_true`

    f.find_all(None, "2021-06-01 12:00:00", [f.name(), f.trades(isSettled=True).symbol().alias("settled")])

Legend: org.postgresql.util.PSQLException: ERROR: column root.id does not exist

### `finance/account/a_navigation_is_filtered_by_a_decimal`

    f.find_all(None, "2024-09-01 12:00:00", [f.name()], f.measures(measureValue=decimal('0.10')).exists())

Legend: Assert failure at (resource:/platform/pure/essential/tests/assertFalse.pure line:29 column:5), "No-Arg milestoned property: 'measures(this: spec::Account[1], processingDate: Date[1], businessDate: Date[1]): spec::FinancialMeasure[*]' must either be supplied with dates or be called in a Milestoned Context"

### `finance/account/a_navigation_is_filtered_by_a_decimal_of_sixteen_digits`

    f.find_all(None, "2024-09-01 12:00:00", [f.name()], f.measures(measureValue=decimal('12345678901234.56')).exists())

Legend: Assert failure at (resource:/platform/pure/essential/tests/assertFalse.pure line:29 column:5), "No-Arg milestoned property: 'measures(this: spec::Account[1], processingDate: Date[1], businessDate: Date[1]): spec::FinancialMeasure[*]' must either be supplied with dates or be called in a Milestoned Context"

### `finance/account/a_navigation_is_filtered_by_a_decimal_that_no_measure_has`

    f.find_all(None, "2024-09-01 12:00:00", [f.name()], f.measures(measureValue=decimal('0.11')).exists())

Legend: Assert failure at (resource:/platform/pure/essential/tests/assertFalse.pure line:29 column:5), "No-Arg milestoned property: 'measures(this: spec::Account[1], processingDate: Date[1], businessDate: Date[1]): spec::FinancialMeasure[*]' must either be supplied with dates or be called in a Milestoned Context"

### `processing_snapshot/processing_snapshot_position/a_navigation_is_read_at_the_time_it_is_given`

    f.find_all([f.id_(), f.quotes(processing_time=datetime('2024-01-01T09:00:00')).price()]).order_by(f.id_().ascending())

Legend: Can't find property 'processing_time' in class 'spec::Quote'

### `orgchart/login_event/a_negative_number_of_hours_minutes_and_seconds_goes_the_other_way`

    f.find_all([f.id_(), f.logged_in_at().add_hours(-3).alias("plus_minus_3_hours"), f.logged_in_at().subtract_seconds(-30).alias("minus_minus_30_seconds"), f.logged_in_at().add_minutes(-90).alias("plus_minus_90_minutes")]).order_by(f.id_().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: syntax error at end of input

### `finance/trade_multi_hop/a_pattern_through_an_optional_navigation_of_a_milestoned_join_is_guarded_in_the_where_and_not_in_the_dates`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.account().branch().city()], f.account().branch().city().starts_with("Lon")).order_by(f.symbol().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `schema_milestoning/schema_milestoning_quote/a_processing_time_before_a_row_was_replaced_gets_the_earlier_version`

    f.find_all("2021-06-01", "2020-06-01 00:00:00", [f.code(), f.amount()]).order_by(f.code().ascending())

Legend: Milestone column 'recorded_from' not found on table definition

### `schema_milestoning/schema_milestoning_rate/a_processing_time_before_a_row_was_replaced_gets_the_earlier_version`

    f.find_all("2021-06-01", "2020-06-01 00:00:00", [f.code(), f.rate()]).order_by(f.code().ascending())

Legend: Milestone column 'recorded_from' not found on table definition

### `joins_through_tables/joins_through_tables_employee/a_property_mapped_through_another_table`

    f.find_all([f.name(), f.citizenship(business_date="2024-01-01").name()]).order_by(f.name().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `joins_through_tables/joins_through_tables_employee/a_property_of_an_embedded_address_that_reaches_another_table`

    f.find_all([f.name(), f.home().street(), f.home().country(business_date="2024-01-01").name()]).order_by(f.name().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `table_milestoning/table_milestoning_rate/a_rate_is_there_before_its_range_ends`

    f.find_all("2024-04-01", "2024-06-02", [f.code(), f.rate()]).order_by(f.code().ascending())

Legend: Milestone column 'from_z' not found on table definition

### `table_milestoning/table_milestoning_quote/a_row_that_is_not_yet_ended_or_replaced_is_there_at_an_earlier_date`

    f.find_all("2024-04-01", "2024-02-01", [f.code(), f.amount()]).order_by(f.code().ascending())

Legend: Milestone column 'from_z' not found on table definition

### `schema_milestoning/schema_milestoning_quote/a_row_whose_business_range_has_ended_is_left_out`

    f.find_all("2023-01-01", "2021-06-01 00:00:00", [f.code(), f.amount()]).order_by(f.code().ascending())

Legend: Milestone column 'recorded_from' not found on table definition

### `schema_milestoning/schema_milestoning_rate/a_row_whose_business_range_has_ended_is_left_out`

    f.find_all("2023-01-01", "2021-06-01 00:00:00", [f.code(), f.rate()]).order_by(f.code().ascending())

Legend: Milestone column 'recorded_from' not found on table definition

### `finance/account_position_exists/a_step_given_a_value_filters_inside_the_sub_select`

    f.find_all(None, "2024-09-01 12:00:00", [f.name()], f.positions(quantity=200.0).exists())

Legend: Assert failure at (resource:/platform/pure/essential/tests/assertFalse.pure line:29 column:5), "No-Arg milestoned property: 'positions(this: spec::Account[1], processingDate: Date[1], businessDate: Date[1]): spec::ContractualPosition[*]' must either be supplied with dates or be called in a Milestoned Context"

### `finance/desk_exists/a_step_given_a_value_filters_inside_the_sub_select`

    f.find_all([f.name()], f.accounts(name="Beta Inc", processing_time="2024-09-01 12:00:00").exists())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance/desk_exists/a_step_given_a_value_that_matches_no_current_row_is_no_row`

    f.find_all([f.name()], f.accounts(name="Acme Ltd", processing_time="2024-09-01 12:00:00").exists())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance/account_position_exists/a_step_given_a_value_that_matches_several_rows_counts_a_row_once`

    f.find_all(None, "2024-09-01 12:00:00", [count_all()], f.positions(quantity=100.0).exists())

Legend: Assert failure at (resource:/platform/pure/essential/tests/assertFalse.pure line:29 column:5), "No-Arg milestoned property: 'positions(this: spec::Account[1], processingDate: Date[1], businessDate: Date[1]): spec::ContractualPosition[*]' must either be supplied with dates or be called in a Milestoned Context"

### `finance/account_position_exists/a_step_given_a_value_that_matches_several_rows_is_one_row`

    f.find_all(None, "2024-09-01 12:00:00", [f.name()], f.positions(quantity=100.0).exists())

Legend: Assert failure at (resource:/platform/pure/essential/tests/assertFalse.pure line:29 column:5), "No-Arg milestoned property: 'positions(this: spec::Account[1], processingDate: Date[1], businessDate: Date[1]): spec::ContractualPosition[*]' must either be supplied with dates or be called in a Milestoned Context"

### `finance/account_position_exists/a_step_with_a_business_date_with_no_position_is_no_row`

    f.find_all(None, "2024-09-01 12:00:00", [f.name()], f.positions(business_date=date('2023-02-01')).exists())

Legend: Can't find property 'business_date' in class 'spec::ContractualPosition'

### `finance/account_position_exists/a_step_with_its_own_business_date_uses_it_inside_the_sub_select`

    f.find_all(None, "2024-09-01 12:00:00", [f.name()], f.positions(business_date=date('2023-01-16')).exists())

Legend: Can't find property 'business_date' in class 'spec::ContractualPosition'

### `finance/account_position_exists/a_step_with_its_own_processing_time_uses_it_inside_the_sub_select`

    f.find_all(None, "2024-09-01 12:00:00", [f.name()], f.positions(processing_time="2023-01-12 12:00:00").exists())

Legend: Can't find property 'processing_time' in class 'spec::ContractualPosition'

### `schema_milestoning/schema_milestoning_quote/a_table_of_a_schema_reads_the_columns_and_infinities_of_its_scheme`

    f.find_all("2021-06-01", "2021-06-01 00:00:00", [f.code(), f.amount()]).order_by(f.code().ascending())

Legend: Milestone column 'recorded_from' not found on table definition

### `schema_milestoning/schema_milestoning_rate/a_table_of_a_schema_with_no_scheme_reads_the_data_stores`

    f.find_all("2021-06-01", "2021-06-01 00:00:00", [f.code(), f.rate()]).order_by(f.code().ascending())

Legend: Milestone column 'recorded_from' not found on table definition

### `table_milestoning/table_milestoning_quote/a_table_that_names_its_scheme_and_no_more_has_the_scheme_as_it_is`

    f.find_all("2024-06-01", "2024-06-02", [f.code(), f.amount()]).order_by(f.code().ascending())

Legend: Milestone column 'from_z' not found on table definition

### `finance/financial_measure/a_value_with_16_digits_is_exact`

    f.find_all("2023-01-17", "2023-12-01 12:00:00", [f.measure_value()], (f.measure_value() > 1000000))

Legend: org.postgresql.util.PSQLException: ERROR: column root.measure_value does not exist

### `finance/trade/aapl_with_account`

    f.find_all(None, "2023-12-01 12:00:00", [f.account().name(), f.symbol(), f.price()], f.symbol().eq("AAPL"))

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/account/account_by_id`

    f.find_all(None, "2023-12-01 12:00:00", [f.id_(), f.name()], f.id_().eq(1))

Legend: org.postgresql.util.PSQLException: ERROR: column root.id does not exist

### `finance/trade_multi_hop/account_name_in_2021`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.account().name()]).order_by(f.symbol().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `companies_missing_category/companies_missing_category/all_and_any_leave_out_a_missing_value`

    f.find_all([f.category().is_in(["Technology", "Finance"]).all().alias("all_known"), f.category().eq("Nothing").any().alias("any_nothing"), f.category().eq("Finance").any().alias("any_finance"), f.category().eq("Technology").all().alias("all_technology")])

Legend: Execution error at ??, "The enum value 'forAll' can't be found in the enumeration meta::relational::functions::sqlQueryToString::DynaFunctionRegistry"

### `companies/company/all_and_any_of_a_condition_per_group`

    f.find_all([f.category(), (f.id_() > 0).all().alias("All"), (f.id_() > 3).any().alias("Any")]).group_by(f.category()).order_by(f.category().ascending())

Legend: Execution error at ??, "The enum value 'forAll' can't be found in the enumeration meta::relational::functions::sqlQueryToString::DynaFunctionRegistry"

### `companies_missing_category/companies_missing_category/all_and_any_of_a_group_of_only_missing_values_are_the_identity`

    f.find_all([f.category(), f.category().eq("Technology").all().alias("all_technology"), f.category().eq("Finance").any().alias("any_finance"), (f.id_() > 0).all().alias("all_ids")]).group_by(f.category()).order_by(f.category().ascending())

Legend: Execution error at ??, "The enum value 'forAll' can't be found in the enumeration meta::relational::functions::sqlQueryToString::DynaFunctionRegistry"

### `companies_missing_category/companies_missing_category/all_and_any_of_no_rows_are_the_identity`

    f.find_all([(f.id_() > 0).all().alias("all_ids"), (f.id_() > 0).any().alias("any_ids")], f.id_().eq(99))

Legend: Execution error at ??, "The enum value 'forAll' can't be found in the enumeration meta::relational::functions::sqlQueryToString::DynaFunctionRegistry"

### `orgchart/orgchart_keyless/an_aggregate_of_the_reports_of_a_table_with_no_key_alone_covers_every_employee`

    f.find_all([f.employees().id_().count().alias("reports")])

Legend: Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "There is no primary key defined on the table employees. A primary key must be defined in the table definition in PURE to use this feature"

### `orgchart/orgchart_keyless/an_aggregate_of_the_reports_of_a_table_with_no_key_is_grouped_by_the_plain_columns`

    f.find_all([f.name(), f.employees().id_().count().alias("reports")]).order_by(f.name().ascending())

Legend: Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "There is no primary key defined on the table employees. A primary key must be defined in the table definition in PURE to use this feature"

### `orgchart/login_event/an_interval_in_a_when`

    f.find_all([f.id_(), when(((f.logged_out_at() - f.logged_in_at()) > interval(500000))).then("long").otherwise("short").alias("length")]).order_by(f.id_().ascending())

Legend: Unexpected token

### `orgchart/login_event/an_interval_is_compared_with_a_timedelta_of_microseconds`

    f.find_all([f.id_()], ((f.logged_out_at() - f.logged_in_at()) > interval(500000))).order_by(f.id_().ascending())

Legend: Unexpected token

### `orgchart/login_event/an_interval_of_a_fraction_of_a_second_is_compared_with_a_timedelta`

    f.find_all([f.id_()], ((f.logged_out_at() - f.logged_in_at()) < interval(0))).order_by(f.id_().ascending())

Legend: Unexpected token

### `finance/trade_multi_hop/ancestor_join_filter_kwargs_apply_at_the_query_time`

    f.find_all(None, "2023-12-01 12:00:00", [f.symbol(), f.account(name="Acme Ltd").branch().city()], f.symbol().eq("AAPL"))

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_multi_hop/ancestor_join_follows_the_query_time`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.account().branch().city()]).order_by(f.symbol().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_multi_hop/ancestor_join_is_milestoned`

    f.find_all(None, "2023-12-01 12:00:00", [f.symbol(), f.account().branch().city()], f.symbol().eq("AAPL"))

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_multi_hop/ancestor_join_keeps_its_filter_kwargs`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.account(name="Acme Ltd").branch().city()], f.symbol().eq("AAPL"))

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by/average_price_per_account`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), f.price().average()]).group_by(f.account().name()).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by/average_price_per_account_grouped_by_the_plain_columns`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), f.price().average()]).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by/chain_filter_on_a_column`

    (v1 := f.find_all(None, "2030-01-01 00:00:00", [f.account().name().alias("account"), f.symbol().alias("sym"), f.price().alias("price")]).filter(lambda r: (r.price > 250.0))).order_by(v1["price"].ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by/chain_filter_the_groups`

    (v1 := f.find_all(None, "2030-01-01 00:00:00", [f.account().name().alias("account"), f.symbol().alias("sym"), f.price().alias("price")]).group_by(lambda r: r.account).aggregate(total=lambda r: r.price.sum()).filter(lambda r: (r.total > 400.0))).order_by(v1["total"].descending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by/chain_filter_the_groups_on_a_grouping_column`

    (v1 := f.find_all(None, "2030-01-01 00:00:00", [f.account().name().alias("account"), f.symbol().alias("sym"), f.price().alias("price")]).group_by(lambda r: r.account).aggregate(total=lambda r: r.price.sum()).filter(lambda r: (r.account != "Gamma Fund"))).order_by(v1["account"].ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by/chain_filter_the_groups_on_a_grouping_column_and_a_total`

    (v1 := f.find_all(None, "2030-01-01 00:00:00", [f.account().name().alias("account"), f.symbol().alias("sym"), f.price().alias("price")]).group_by(lambda r: r.account).aggregate(total=lambda r: r.price.sum()).filter(lambda r: (r.account != "Gamma Fund")).filter(lambda r: (r.total > 400.0))).order_by(v1["account"].ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by/chain_group_by_a_column_and_aggregate`

    (v1 := f.find_all(None, "2030-01-01 00:00:00", [f.account().name().alias("account"), f.symbol().alias("sym"), f.price().alias("price")]).group_by(lambda r: r.account).aggregate(total=lambda r: r.price.sum(), trades=lambda r: r.price.count())).order_by(v1["account"].ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by_expression_aggregate/count_of_an_expression`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), (f.price() * 2).count()]).group_by(f.account().name()).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `companies/companies_constant/date_constant_parts`

    f.find_all([constant(date('2024-01-31')).year().alias("year"), constant(date('2024-01-31')).month().alias("month"), constant(date('2024-01-31')).day().alias("day"), constant(date('2024-01-31')).quarter().alias("quarter"), constant(date('2024-01-31')).week_of_year().alias("week"), constant(date('2024-01-31')).day_of_week().alias("day_of_week")], f.id_().eq(1))

Legend: Assert failure at (resource:/core_relational/relational/pureToSQLQuery/pureToSQLQuery.pure line:4124 column:4), "->at(...) function is supported only after direct access of 1->MANY properties. Current expression: Enumeration Quarter -> enumValues() -> at([$number, 1] -> minus())"

### `companies/companies_constant/datetime_constant_parts`

    f.find_all([constant(datetime('2016-08-10T08:55:30')).year().alias("year"), constant(datetime('2016-08-10T08:55:30')).month().alias("month"), constant(datetime('2016-08-10T08:55:30')).day().alias("day"), constant(datetime('2016-08-10T08:55:30')).hour().alias("hour"), constant(datetime('2016-08-10T08:55:30')).minute().alias("minute"), constant(datetime('2016-08-10T08:55:30')).second().alias("second"), constant(datetime('2016-08-10T08:55:30')).quarter().alias("quarter"), constant(datetime('2016-08-10T08:55:30')).week_of_year().alias("week"), constant(datetime('2016-08-10T08:55:30')).day_of_week().alias("day_of_week")], f.id_().eq(1))

Legend: Assert failure at (resource:/core_relational/relational/pureToSQLQuery/pureToSQLQuery.pure line:4124 column:4), "->at(...) function is supported only after direct access of 1->MANY properties. Current expression: Enumeration Quarter -> enumValues() -> at([$number, 1] -> minus())"

### `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_080000_to_10_085959`

    f.find_all([constant(datetime('2024-03-10T08:00:00')).diff_hours(datetime('2024-03-10T08:59:59')).alias("hours"), constant(datetime('2024-03-10T08:00:00')).diff_minutes(datetime('2024-03-10T08:59:59')).alias("minutes"), constant(datetime('2024-03-10T08:00:00')).diff_seconds(datetime('2024-03-10T08:59:59')).alias("seconds"), constant(datetime('2024-03-10T08:00:00')).diff_days(datetime('2024-03-10T08:59:59')).alias("days"), constant(datetime('2024-03-10T08:00:00')).diff_weeks(datetime('2024-03-10T08:59:59')).alias("weeks")], f.id_().eq(1))

Legend: org.postgresql.util.PSQLException: ERROR: function trunc(interval) does not exist

### `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_085959_to_10_090000`

    f.find_all([constant(datetime('2024-03-10T08:59:59')).diff_hours(datetime('2024-03-10T09:00:00')).alias("hours"), constant(datetime('2024-03-10T08:59:59')).diff_minutes(datetime('2024-03-10T09:00:00')).alias("minutes"), constant(datetime('2024-03-10T08:59:59')).diff_seconds(datetime('2024-03-10T09:00:00')).alias("seconds"), constant(datetime('2024-03-10T08:59:59')).diff_days(datetime('2024-03-10T09:00:00')).alias("days"), constant(datetime('2024-03-10T08:59:59')).diff_weeks(datetime('2024-03-10T09:00:00')).alias("weeks")], f.id_().eq(1))

Legend: org.postgresql.util.PSQLException: ERROR: function trunc(interval) does not exist

### `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_090100_to_10_085900`

    f.find_all([constant(datetime('2024-03-10T09:01:00')).diff_hours(datetime('2024-03-10T08:59:00')).alias("hours"), constant(datetime('2024-03-10T09:01:00')).diff_minutes(datetime('2024-03-10T08:59:00')).alias("minutes"), constant(datetime('2024-03-10T09:01:00')).diff_seconds(datetime('2024-03-10T08:59:00')).alias("seconds"), constant(datetime('2024-03-10T09:01:00')).diff_days(datetime('2024-03-10T08:59:00')).alias("days"), constant(datetime('2024-03-10T09:01:00')).diff_weeks(datetime('2024-03-10T08:59:00')).alias("weeks")], f.id_().eq(1))

Legend: org.postgresql.util.PSQLException: ERROR: function trunc(interval) does not exist

### `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_235959_to_01_000000`

    f.find_all([constant(datetime('2023-12-31T23:59:59')).diff_hours(datetime('2024-01-01T00:00:00')).alias("hours"), constant(datetime('2023-12-31T23:59:59')).diff_minutes(datetime('2024-01-01T00:00:00')).alias("minutes"), constant(datetime('2023-12-31T23:59:59')).diff_seconds(datetime('2024-01-01T00:00:00')).alias("seconds"), constant(datetime('2023-12-31T23:59:59')).diff_days(datetime('2024-01-01T00:00:00')).alias("days"), constant(datetime('2023-12-31T23:59:59')).diff_weeks(datetime('2024-01-01T00:00:00')).alias("weeks")], f.id_().eq(1))

Legend: org.postgresql.util.PSQLException: ERROR: function trunc(interval) does not exist

### `companies/companies_constant/datetime_difference_counts_the_boundaries_crossed_235959_to_11_000000`

    f.find_all([constant(datetime('2024-03-10T23:59:59')).diff_hours(datetime('2024-03-11T00:00:00')).alias("hours"), constant(datetime('2024-03-10T23:59:59')).diff_minutes(datetime('2024-03-11T00:00:00')).alias("minutes"), constant(datetime('2024-03-10T23:59:59')).diff_seconds(datetime('2024-03-11T00:00:00')).alias("seconds"), constant(datetime('2024-03-10T23:59:59')).diff_days(datetime('2024-03-11T00:00:00')).alias("days"), constant(datetime('2024-03-10T23:59:59')).diff_weeks(datetime('2024-03-11T00:00:00')).alias("weeks")], f.id_().eq(1))

Legend: org.postgresql.util.PSQLException: ERROR: function trunc(interval) does not exist

### `finance_group_by/trade_group_by/discrete_percentile_price_is_a_value_that_is_there`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), f.price().percentile(0.5, continuous=False)]).group_by(f.account().name()).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/branch_exists/exists_and_not_exists_on_one_step_cover_every_row_once`

    f.find_all([f.city()], (v1 := f.accounts(processing_time="2024-09-01 12:00:00")).exists().or_(v1.not_exists())).order_by(f.city().ascending())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance/trade_exists/exists_combined_with_a_filter`

    f.find_all(None, "2024-03-01 12:00:00", [f.symbol()], f.account().exists().and_(f.symbol().eq("AAPL")))

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_exists/exists_excludes_trade_whose_account_is_not_yet_live`

    f.find_all(None, "2024-03-01 12:00:00", [f.symbol()], f.account().exists())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_exists/exists_once_the_account_is_live`

    f.find_all(None, "2024-09-01 12:00:00", [f.symbol()], f.account().exists()).order_by(f.symbol().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_or/exists_or_a_filter`

    f.find_all(None, "2024-03-01 12:00:00", [f.symbol()], f.account().exists().or_(f.symbol().eq("MSFT"))).order_by(f.symbol().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_exists/exists_returns_each_trade_once`

    f.find_all(None, "2023-12-01 12:00:00", [f.symbol()], f.account().exists())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_exists/exists_returns_each_trade_once_in_2021`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol()], f.account().exists()).order_by(f.symbol().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_exists/exists_through_a_milestoned_ancestor`

    f.find_all(None, "2024-03-01 12:00:00", [f.symbol()], f.account().branch().exists())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/account_position_exists/exists_to_many_counts_a_row_once`

    f.find_all(None, "2024-09-01 12:00:00", [count_all()], f.positions().exists())

Legend: Assert failure at (resource:/platform/pure/essential/tests/assertFalse.pure line:29 column:5), "No-Arg milestoned property: 'positions(this: spec::Account[1], processingDate: Date[1], businessDate: Date[1]): spec::ContractualPosition[*]' must either be supplied with dates or be called in a Milestoned Context"

### `finance/branch_exists/exists_to_many_counts_a_row_once`

    f.find_all([count_all()], f.accounts(processing_time="2024-09-01 12:00:00").exists())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance/account_position_exists/exists_to_many_is_one_row_however_many_rows_match`

    f.find_all(None, "2024-09-01 12:00:00", [f.name()], f.positions().exists())

Legend: Assert failure at (resource:/platform/pure/essential/tests/assertFalse.pure line:29 column:5), "No-Arg milestoned property: 'positions(this: spec::Account[1], processingDate: Date[1], businessDate: Date[1]): spec::ContractualPosition[*]' must either be supplied with dates or be called in a Milestoned Context"

### `finance/branch_exists/exists_to_many_is_one_row_however_many_rows_match`

    f.find_all([f.city()], f.accounts(processing_time="2024-09-01 12:00:00").exists())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance/desk_exists/exists_to_many_is_one_row_however_many_rows_match`

    f.find_all([f.name()], f.accounts(processing_time="2024-09-01 12:00:00").exists())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance/position_desk_exists/exists_to_many_through_to_one_steps_is_one_row_per_position`

    f.find_all(None, "2024-09-01 12:00:00", [f.quantity()], f.account().desk().accounts().exists()).order_by(f.quantity().ascending())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance/trade_to_many_exists/exists_to_many_through_to_one_steps_is_one_row_per_trade`

    f.find_all(None, "2024-09-01 12:00:00", [f.symbol()], f.account().branch().accounts().exists()).order_by(f.symbol().ascending())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `embedded/embedded_trade/filter_by_embedded_account_name_elides_join`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol()], f.account().name().eq("Acme Corp")).order_by(f.symbol().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `embedded/embedded_trade/filter_mixed_with_account_id_display_forces_real_join`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.account().id_()], f.account().name().eq("Acme Corp")).order_by(f.symbol().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `embedded/embedded_trade/filter_on_account_id_with_the_embedded_name_shown_forces_real_join`

    f.find_all(None, "2021-06-01 12:00:00", [f.account().name(), f.symbol()], f.account().id_().eq(1)).order_by(f.symbol().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `embedded/embedded_trade/group_by_embedded_account_name_elides_join`

    f.find_all(None, "2021-06-01 12:00:00", [f.account().name(), f.count()]).group_by(f.account().name())

Legend: no viable alternative at input '[spec::DB],'

### `embedded/embedded_trade/group_by_mixed_with_account_id_forces_real_join`

    f.find_all(None, "2021-06-01 12:00:00", [f.account().name(), f.account().id_(), f.count()]).group_by(f.account().name(), f.account().id_())

Legend: no viable alternative at input '[spec::DB],'

### `finance_group_by/trade_group_by/group_count_per_account`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), f.count()]).group_by(f.account().name()).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by/having_a_pattern_on_an_optional_property_is_not_guarded`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().branch().city(), f.price().sum().alias("total")]).group_by(f.account().branch().city()).having(f.account().branch().city().starts_with("Lon"))

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_is_none/is_none_combined_with_a_filter`

    f.find_all(None, "2024-03-01 12:00:00", [f.symbol()], f.account().name().is_none().and_(f.symbol().eq("MSFT")))

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_is_none/is_none_finds_trade_whose_account_is_not_yet_live`

    f.find_all(None, "2024-03-01 12:00:00", [f.symbol()], f.account().name().is_none())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_is_none/is_none_is_empty_once_the_account_is_live`

    f.find_all(None, "2024-09-01 12:00:00", [f.symbol()], f.account().name().is_none())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_is_none/is_none_through_a_milestoned_ancestor`

    f.find_all(None, "2024-03-01 12:00:00", [f.symbol()], f.account().branch().city().is_none())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_is_none/is_not_none_excludes_trade_whose_account_is_not_yet_live`

    f.find_all(None, "2024-03-01 12:00:00", [f.symbol()], f.account().name().is_not_none())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_is_none/is_not_none_once_the_account_is_live`

    f.find_all(None, "2024-09-01 12:00:00", [f.symbol()], f.account().name().is_not_none()).order_by(f.symbol().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_is_none/is_not_none_returns_each_trade_once`

    f.find_all(None, "2023-12-01 12:00:00", [f.symbol()], f.account().name().is_not_none())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_is_none/is_not_none_through_a_milestoned_ancestor`

    f.find_all(None, "2024-03-01 12:00:00", [f.symbol()], f.account().branch().city().is_not_none())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/financial_measure/measure_on_jan15_before_update`

    f.find_all("2023-01-15", "2023-01-12 12:00:00", [f.measure_value()])

Legend: org.postgresql.util.PSQLException: ERROR: column root.measure_value does not exist

### `finance/financial_measure/measure_on_jan15_current`

    f.find_all("2023-01-15", "2023-12-01 12:00:00", [f.measure_type(), f.measure_value()])

Legend: org.postgresql.util.PSQLException: ERROR: column root.measure_type does not exist

### `finance_group_by/trade_group_by/median_price_per_account`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), f.price().percentile(0.5)]).group_by(f.account().name()).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by_expression_aggregate/min_of_an_expression`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), (f.price() + 1).min()]).group_by(f.account().name()).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by_expression_aggregate/min_of_the_length_of_a_symbol`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), f.symbol().length().min()]).group_by(f.account().name()).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_navigation_date/navigation_given_its_own_processing_time_uses_it`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.account(processing_time="2023-12-01 12:00:00").name()]).order_by(f.symbol().ascending())

Legend: Can't find property 'processing_time' in class 'spec::Account'

### `finance/trade_navigation_date/navigation_time_given_as_a_datetime`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.account(processing_time=datetime('2023-12-01T12:00:00')).name()]).order_by(f.symbol().ascending())

Legend: Can't find property 'processing_time' in class 'spec::Account'

### `finance/trade_navigation_date/navigation_without_a_time_of_its_own_uses_the_querys`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.account().name()]).order_by(f.symbol().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/branch/non_milestoned_root_reads_a_milestoned_navigation_at_the_time_it_is_given`

    f.find_all([f.city(), f.accounts(processing_time="2023-12-01 12:00:00").name()]).order_by(f.city().ascending())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance/branch/non_milestoned_root_reads_the_earlier_version_at_an_earlier_time`

    f.find_all([f.city(), f.accounts(processing_time="2021-06-01 12:00:00").name()]).order_by(f.city().ascending())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance/trade_exists/not_exists_finds_trade_whose_account_is_not_yet_live`

    f.find_all(None, "2024-03-01 12:00:00", [f.symbol()], f.account().not_exists())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_exists/not_exists_is_empty_once_the_account_is_live`

    f.find_all(None, "2024-09-01 12:00:00", [f.symbol()], f.account().not_exists())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_or/not_exists_or_a_filter`

    f.find_all(None, "2024-03-01 12:00:00", [f.symbol()], f.account().not_exists().or_(f.symbol().eq("NOSUCH")))

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/account_position_exists/not_exists_to_many_is_a_row_with_no_match`

    f.find_all(None, "2024-09-01 12:00:00", [f.name()], f.positions().not_exists())

Legend: Assert failure at (resource:/platform/pure/essential/tests/assertFalse.pure line:29 column:5), "No-Arg milestoned property: 'positions(this: spec::Account[1], processingDate: Date[1], businessDate: Date[1]): spec::ContractualPosition[*]' must either be supplied with dates or be called in a Milestoned Context"

### `finance/branch_exists/not_exists_to_many_is_a_row_with_no_match`

    f.find_all([f.city()], f.accounts(processing_time="2024-09-01 12:00:00").not_exists())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance/desk_exists/not_exists_to_many_is_a_row_with_no_match`

    f.find_all([f.name()], f.accounts(processing_time="2024-09-01 12:00:00").not_exists()).order_by(f.name().ascending())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance/desk_exists/not_exists_with_a_step_given_a_value`

    f.find_all([f.name()], f.accounts(name="Beta Inc", processing_time="2024-09-01 12:00:00").not_exists()).order_by(f.name().ascending())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance_numeric/trade_arithmetic/one_column_times_another`

    f.find_all(None, "2030-01-01 00:00:00", [(f.price() * f.account().id_())], f.symbol().eq("GOOG"))

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `embedded/embedded_trade/one_hop_embedded_only_elides_join`

    f.find_all(None, "2023-12-01 12:00:00", [f.account().name(), f.symbol()], f.symbol().eq("AAPL"))

Legend: no viable alternative at input '[spec::DB],'

### `embedded/embedded_trade/one_hop_mixed_selection_forces_real_join`

    f.find_all(None, "2023-12-01 12:00:00", [f.account().name(), f.account().id_(), f.symbol()], f.symbol().eq("AAPL"))

Legend: no viable alternative at input '[spec::DB],'

### `finance/trade_one_way_association/one_way_association_can_be_filtered_on`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol()], (f.instrument().price() > 1000.0))

Legend: org.postgresql.util.PSQLException: ERROR: column price_0.sym does not exist

### `finance/trade_one_way_association/one_way_association_is_read_with_the_association`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.instrument().price(), f.account().name()]).order_by(f.symbol().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column price_0.sym does not exist

### `finance/trade_one_way_association/one_way_association_join_is_anchored_to_the_query_time`

    f.find_all(None, "2023-12-01 12:00:00", [f.symbol(), f.instrument().price()])

Legend: org.postgresql.util.PSQLException: ERROR: column price_0.sym does not exist

### `finance/trade_one_way_association/one_way_association_reads_through_to_the_instrument`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.instrument().price()]).order_by(f.symbol().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column price_0.sym does not exist

### `finance/trade_or/or_across_a_property_and_a_related_property`

    f.find_all(None, "2024-09-01 12:00:00", [f.symbol()], f.account().name().eq("Beta Inc").or_(f.symbol().eq("AAPL"))).order_by(f.symbol().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/trade_or/or_where_only_the_related_property_matches`

    f.find_all(None, "2024-09-01 12:00:00", [f.symbol()], f.account().name().eq("Beta Inc").or_(f.symbol().eq("NOSUCH")))

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `embedded/embedded_trade/order_by_embedded_account_name_elides_join`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol()]).order_by(f.symbol().ascending()).order_by(f.account().name().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `embedded/embedded_trade/partition_by_embedded_account_name_elides_join`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.price(), f.price().rank(method="min", partition_by=[f.account().name()], order_by=[f.price().ascending()])]).order_by(f.price().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `embedded/embedded_trade/partition_by_mixed_with_account_id_forces_real_join`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.account().id_(), f.price().rank(method="min", partition_by=[f.account().name()], order_by=[f.price().ascending()])]).order_by(f.price().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `embedded/embedded_trade/partition_by_two_hop_embedded_branch_city_elides_both_joins`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.price(), f.price().rank(method="min", partition_by=[f.account().branch().city()], order_by=[f.price().ascending()])]).order_by(f.price().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `finance_group_by/trade_group_by/percentile_price_from_the_largest_value`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), f.price().percentile(0.25, ascending=False)]).group_by(f.account().name()).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by/percentile_price_interpolates_between_the_values`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), f.price().percentile(0.25)]).group_by(f.account().name()).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance/contractual_position/position_jan15_before_update`

    f.find_all("2023-01-15", "2023-01-12 12:00:00", [f.quantity()])

Legend: org.postgresql.util.PSQLException: ERROR: column root.quantity does not exist

### `finance/contractual_position/position_jan15_current`

    f.find_all("2023-01-15", "2023-12-01 12:00:00", [f.quantity(), f.npv()])

Legend: org.postgresql.util.PSQLException: ERROR: column root.quantity does not exist

### `finance/contractual_position/position_jan16_current`

    f.find_all("2023-01-16", "2023-12-01 12:00:00", [f.quantity(), f.npv()])

Legend: org.postgresql.util.PSQLException: ERROR: column root.quantity does not exist

### `finance_group_by/trade_group_by/quantile_price_by_inverted_cdf_is_a_value_that_is_there`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), f.price().quantile(0.9, method="inverted_cdf")]).group_by(f.account().name()).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `finance_group_by/trade_group_by/quantile_price_is_the_percentile_as_numpy_names_it`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), f.price().quantile(0.9)]).group_by(f.account().name()).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `orgchart/orgchart_date/quarter_extract`

    f.find_all([f.start_date().quarter()], f.id_().eq(4))

Legend: Assert failure at (resource:/core_relational/relational/pureToSQLQuery/pureToSQLQuery.pure line:4124 column:4), "->at(...) function is supported only after direct access of 1->MANY properties. Current expression: Enumeration Quarter -> enumValues() -> at([$number, 1] -> minus())"

### `finance/account_position_exists/reading_a_value_through_the_step_keeps_a_row_for_each_match`

    f.find_all(None, "2024-09-01 12:00:00", [f.name(), f.positions().quantity()], f.positions().exists()).order_by(f.positions().quantity().ascending())

Legend: Assert failure at (resource:/platform/pure/essential/tests/assertFalse.pure line:29 column:5), "No-Arg milestoned property: 'positions(this: spec::Account[1], processingDate: Date[1], businessDate: Date[1]): spec::ContractualPosition[*]' must either be supplied with dates or be called in a Milestoned Context"

### `finance/branch_exists/reading_a_value_through_the_step_keeps_a_row_for_each_match`

    f.find_all([f.city(), (v1 := f.accounts(processing_time="2024-09-01 12:00:00")).name()], v1.exists()).order_by(v1.name().ascending())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance/trade_navigation_date/sibling_navigation_keeps_the_querys_time`

    f.find_all(None, "2021-06-01 12:00:00", [f.symbol(), f.account(processing_time="2023-12-01 12:00:00").name(), f.instrument().price()]).order_by(f.symbol().ascending())

Legend: Can't find property 'processing_time' in class 'spec::Account'

### `finance_group_by/trade_group_by_expression_aggregate/std_of_the_length_of_a_symbol`

    f.find_all(None, "2030-01-01 00:00:00", [f.account().name(), f.symbol().length().std()]).group_by(f.account().name()).order_by(f.account().name().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: column account_master_0.id does not exist

### `joins_through_tables/joins_through_tables_employee/the_country_of_the_home_and_of_citizenship_are_read_through_the_same_tables_separately`

    f.find_all([f.name(), f.home().country(business_date="2024-01-01").name(), f.citizenship(business_date="2024-01-01").name()]).order_by(f.name().ascending())

Legend: no viable alternative at input '[spec::DB],'

### `orgchart/login_event/the_difference_between_a_datetime_column_and_a_datetime`

    f.find_all([f.id_(), f.logged_in_at().diff_hours(datetime('2025-01-01T00:00:00')).alias("hours"), f.logged_in_at().diff_days(datetime('2025-01-01T00:00:00')).alias("days"), f.logged_in_at().diff_weeks(datetime('2025-01-01T00:00:00')).alias("weeks"), f.logged_in_at().diff_months(datetime('2025-01-01T00:00:00')).alias("months"), f.logged_in_at().diff_years(datetime('2025-01-01T00:00:00')).alias("years")]).order_by(f.id_().ascending())

Legend: org.postgresql.util.PSQLException: ERROR: function trunc(interval) does not exist

### `orgchart/orgchart_date/the_first_day_of_the_month_equals_a_date_written_as_text`

    f.find_all([f.id_()], f.start_date().first_day_of_month().eq("2021-03-01"))

Legend: org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp with time zone = text

### `finance/financial_measure/the_measure_of_each_account`

    f.find_all("2023-01-16", "2023-12-01 12:00:00", [f.account().name(), f.measure_value()], (f.measure_value() < 0))

Legend: org.postgresql.util.PSQLException: ERROR: column root.account_id does not exist

### `orgchart/login_event/the_microsecond_of_a_datetime_column`

    f.find_all([f.id_(), f.logged_in_at().second().alias("second"), f.logged_in_at().microsecond().alias("microsecond")]).order_by(f.id_().ascending())

Legend: Function does not exist 'microsecond(DateTime[1])'

### `companies/companies_constant/the_microsecond_of_a_datetime_constant`

    f.find_all([constant(datetime('2024-02-29T10:00:00.123456')).microsecond().alias("some"), constant(datetime('2024-12-31T23:59:59.999999')).microsecond().alias("largest"), constant(datetime('2024-01-01T00:00:00.000001')).microsecond().alias("smallest"), constant(datetime('2024-01-01T00:00:05.000020')).microsecond().alias("leading_zeros"), constant(datetime('1969-12-31T23:59:59.250000')).microsecond().alias("before_1970")], f.id_().eq(1))

Legend: Function does not exist 'microsecond(DateTime[1])'

### `finance/desk_exists/the_step_is_milestoned_inside_the_sub_select`

    f.find_all([f.name()], f.accounts(processing_time="2021-06-01 12:00:00").exists())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `finance/branch_exists/the_step_is_milestoned_inside_the_sub_select_with_the_time_it_is_given`

    f.find_all([f.city()], f.accounts(processing_time="2021-06-01 12:00:00").exists())

Legend: The property 'accounts' is milestoned with stereotypes: [ businesstemporal ] and requires date parameters: [ businessDate ]

### `embedded/embedded_trade/two_hop_embedded_only_elides_both_joins`

    f.find_all(None, "2023-12-01 12:00:00", [f.account().branch().city(), f.symbol()], f.symbol().eq("AAPL"))

Legend: no viable alternative at input '[spec::DB],'

### `embedded/embedded_trade/two_hop_mixed_selection_forces_both_real_joins`

    f.find_all(None, "2023-12-01 12:00:00", [f.account().branch().city(), f.account().branch().id_(), f.symbol()], f.symbol().eq("AAPL"))

Legend: no viable alternative at input '[spec::DB],'

### `finance/account_position_exists/two_to_many_steps_do_not_multiply_each_other`

    f.find_all(None, "2023-02-01 12:00:00", [f.name()], f.trades().exists().and_(f.positions().exists()))

Legend: Assert failure at (resource:/platform/pure/essential/tests/assertFalse.pure line:29 column:5), "No-Arg milestoned property: 'positions(this: spec::Account[1], processingDate: Date[1], businessDate: Date[1]): spec::ContractualPosition[*]' must either be supplied with dates or be called in a Milestoned Context"

### `joins_through_tables/joins_through_tables_employee/without_a_date_every_version_of_the_table_on_the_way_is_read`

    f.find_all([f.name(), f.citizenship().name()], f.name().eq("Linus")).order_by(f.citizenship().name().ascending())

Legend: no viable alternative at input '[spec::DB],'

## Legend gives other rows (85)

### `companies_scalar/companies_string_scalar/a_concatenation_with_a_quote_in_a_part`

    f.find_all([f.id_(), (f.name() + "it's").alias("with_a_quote")], (f.id_() > 1)).order_by(f.id_().ascending())

Legend: Rows: expected [[2, beta corpit's], [3, Hello Worldit's], [4, xit's], [5, ], [6, abit's], [7, au caféit's], [8, O'Brien Ltdit's], [9, 50% offit's], [10, 500 offit's], [11, a_bit's], [12, axbit's], [13, wow!it's], [14, wowit's], [15, plainit's], [16, back\slash%it's], [17, backslashit's], [18, trailing!it's]] but Legend gave [[2, beta corpit's], [3, Hello Worldit's], [4, xit's], [5, it's], [6, abit

### `join_conditions/join_conditions_person/a_condition_on_one_hop_of_a_property_mapped_through_another_table`

    f.find_all([f.id_(), f.active_firms().legal_name()]).order_by(f.id_().ascending(), f.active_firms().legal_name().ascending())

Legend: Rows: expected [[1, ], [1, Alpha], [2, ], [3, ], [4, Beta], [5, ], [6, ]] but Legend gave [[1, Alpha], [1, ], [2, ], [3, ], [4, Beta], [5, ], [6, ]]

### `orgchart/orgchart_aggregate/a_constant_beside_an_aggregate_is_not_grouped`

    f.find_all([f.manager().name(), constant(7).alias("seven"), f.id_().count().alias("employees")]).order_by(f.manager().name().ascending())

Legend: Rows: expected [[, 7, 1], [Alice, 7, 2], [Bob, 7, 1]] but Legend gave [[Alice, 7, 2], [Bob, 7, 1], [, 7, 1]]

### `companies/companies_constant/a_few_microseconds_added_to_and_taken_from_a_datetime_constant`

    f.find_all([(constant(datetime('2016-08-10T08:55:30')) + interval(5)).alias("plus"), (constant(datetime('2016-08-10T08:55:30')) - interval(1500000)).alias("minus"), (constant(datetime('2016-08-10T08:55:30')) + interval(1209600000000)).alias("two_weeks")], f.id_().eq(1))

Legend: Rows: expected [[2016-08-10T08:55:30.000005, 2016-08-10T08:55:28.500000, 2016-08-24T08:55:30]] but Legend gave [[2016-08-10 08:55:30.000005, 2016-08-10 08:55:28.5, 2016-08-24 08:55:30.0]]

### `business_range/business_range_rate/a_later_date_gets_the_later_version`

    f.find_all("2021-06-01", None, [f.code(), f.amount()]).order_by(f.code().ascending())

Legend: Rows: expected [[AAA, 1.7], [BBB, 2.0]] but Legend gave [[BBB, 2.0]]

### `companies/companies_constant/a_negative_interval_added_to_and_taken_from_a_datetime_constant`

    f.find_all([(constant(datetime('2016-08-10T08:55:30')) + interval(-1500000)).alias("plus"), (constant(datetime('2016-08-10T08:55:30')) - interval(-1500000)).alias("minus")], f.id_().eq(1))

Legend: Rows: expected [[2016-08-10T08:55:28.500000, 2016-08-10T08:55:31.500000]] but Legend gave [[2016-08-10 08:55:28.5, 2016-08-10 08:55:31.5]]

### `business_range/business_range_rate/a_null_end_is_open_ended`

    f.find_all("2099-01-01", None, [f.code(), f.amount()])

Legend: Rows: expected [[AAA, 1.7]] but Legend gave []

### `companies_missing_category/companies_missing_category/a_pattern_of_the_upper_case_of_a_name_does_not_match_a_missing_name`

    f.find_all([f.id_()], f.name().upper().matches("AC.*E")).order_by(f.id_().ascending())

Legend: Rows: expected [[1]] but Legend gave []

### `bitemporal_infinity/bitemporal_infinity_quote/a_processing_time_before_a_row_was_replaced_gets_the_earlier_version`

    f.find_all("2021-06-01", "2020-06-01 00:00:00", [f.code(), f.amount()]).order_by(f.code().ascending())

Legend: Rows: expected [[AAA, 1.0], [BBB, 2.0], [CCC, 3.0]] but Legend gave [[BBB, 2.0]]

### `companies/companies_constant/a_regular_expression_matches_anywhere_in_the_text`

    f.find_all([f.id_()], constant("Customer X Complaints").matches("X.*Compl").and_(f.id_().eq(1)))

Legend: Rows: expected [[1]] but Legend gave []

### `companies/companies_constant/a_regular_expression_that_is_anchored_matches_only_there`

    f.find_all([f.id_()], ~constant("abc").matches("^b").and_(constant("abc").matches("b")).and_(f.id_().eq(1)))

Legend: Rows: expected [[1]] but Legend gave []

### `companies_scalar/companies_string_scalar/a_result_of_no_characters_is_the_empty_string`

    f.find_all([f.id_(), f.name().right(0).alias("right_of_zero"), f.name().right(4).alias("right_of_a_short_name"), f.category().repeat(0).alias("repeat_zero_times"), f.category().repeat(-1).alias("repeat_a_negative_number_of_times"), f.name()[5].alias("slice_past_the_end")], f.id_().is_in([4, 6])).order_by(f.id_().ascending())

Legend: Rows: expected [[4, , x, , , ], [6, , ab, , , ]] but Legend gave [[4, x, x, , , ], [6, b, ab, , , ]]

### `bitemporal_infinity/bitemporal_infinity_quote/a_row_with_a_null_business_end_applies_to_any_later_date`

    f.find_all("2023-01-01", "2021-06-01 00:00:00", [f.code(), f.amount()]).order_by(f.code().ascending())

Legend: Rows: expected [[AAA, 1.1], [CCC, 3.0]] but Legend gave []

### `companies_missing_category/companies_missing_category/a_sort_by_something_that_is_not_a_column_says_where_a_missing_value_goes`

    f.find_all([f.id_(), f.category().alias("category")]).order_by(f.category().alias("category").ascending(), f.id_().ascending())

Legend: Rows: expected [[2, ], [4, ], [5, ], [3, Finance], [1, Technology]] but Legend gave [[3, Finance], [1, Technology], [2, ], [4, ], [5, ]]

### `null_end_milestoning/null_end_price/aapl_active_at_future_date`

    f.find_all(None, datetime('2099-01-01T00:00:00'), [f.symbol()], f.symbol().eq("AAPL"))

Legend: Rows: expected [[AAPL]] but Legend gave []

### `orgchart/orgchart_date/add_days_ten`

    f.find_all([f.start_date().add_days(10)], f.id_().eq(1))

Legend: Rows: expected [[2020-01-10]] but Legend gave [[2020-01-10 00:00:00.0]]

### `orgchart/orgchart_date/add_months_one`

    f.find_all([f.start_date().add_months(1)], f.id_().eq(1))

Legend: Rows: expected [[2020-01-31]] but Legend gave [[2020-01-31 00:00:00.0]]

### `orgchart/orgchart_date/add_months_takes_the_last_day_of_a_short_month`

    f.find_all([f.start_date().add_months(2)], f.id_().eq(1))

Legend: Rows: expected [[2020-02-29]] but Legend gave [[2020-02-29 00:00:00.0]]

### `orgchart/orgchart_date/add_weeks`

    f.find_all([f.start_date().add_weeks(1)], f.id_().eq(2))

Legend: Rows: expected [[2020-03-07]] but Legend gave [[2020-03-07 00:00:00.0]]

### `orgchart/orgchart_date/add_years_one`

    f.find_all([f.start_date().add_years(1)], f.id_().eq(2))

Legend: Rows: expected [[2021-02-28]] but Legend gave [[2021-02-28 00:00:00.0]]

### `null_end_milestoning/null_end_price/all_three_active_before_expiry`

    f.find_all(None, datetime('2021-06-01T12:00:00'), [f.symbol()]).order_by(f.symbol().ascending())

Legend: Rows: expected [[AAPL], [GOOG], [MSFT]] but Legend gave [[GOOG]]

### `companies_scalar/companies_string_scalar/an_argument_is_kept_at_each_step_of_a_chain`

    f.find_all([f.id_(), f.name().lower().left(4).alias("lower_then_left"), f.name().substring(1, 3).upper().alias("substring_then_upper")], f.id_().is_in([2, 3])).order_by(f.id_().ascending())

Legend: Rows: expected [[2, beta, ETA], [3, hell, ELL]] but Legend gave [[2, bet, BET], [3, hel, HEL]]

### `companies_missing_category/companies_missing_category/an_equality_and_an_inequality_of_a_missing_value_are_columns`

    f.find_all([f.id_(), (f.category() == "Finance").alias("finance"), (f.category() != "Finance").alias("not finance")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, false, true], [2, false, true], [3, true, false], [4, false, true], [5, false, true]] but Legend gave [[1, false, true], [2, , true], [3, true, false], [4, , true], [5, , true]]

### `orgchart/orgchart/average_deviation_and_variance_of_the_integer_ids`

    f.find_all([f.id_().average().alias("average"), f.id_().std().alias("std"), f.id_().var().alias("var"), f.id_().std(ddof=0).alias("std_population"), f.id_().var(ddof=0).alias("var_population")])

Legend: Rows: expected [[2.5, 1.2909944487358056, 1.6666666666666667, 1.118033988749895, 1.25]] but Legend gave [[2.5000000000000000, 1.2909944487358056, 1.6666666666666667, 1.1180339887498948, 1.2500000000000000]]

### `companies_scalar/companies_string_scalar/contains_a_backslash_matches_the_backslash`

    f.find_all([f.id_(), f.name()], f.name().contains("\\slash")).order_by(f.id_().ascending())

Legend: Rows: expected [[16, back\slash%]] but Legend gave [[16, back\slash%], [17, backslash]]

### `companies/companies_constant/date_constant_first_day_of_a_period`

    f.find_all([constant(date('2024-01-31')).first_day_of_week().alias("week"), constant(date('2024-01-31')).first_day_of_month().alias("month"), constant(date('2024-01-31')).first_day_of_quarter().alias("quarter"), constant(date('2024-01-31')).first_day_of_year().alias("year")], f.id_().eq(1))

Legend: Rows: expected [[2024-01-29, 2024-01-01, 2024-01-01, 2024-01-01]] but Legend gave [[2024-01-29 00:00:00.0, 2024-01-01 00:00:00.0, 2024-01-01 00:00:00.0, 2024-01-01 00:00:00.0]]

### `companies/companies_constant/date_constant_moved`

    f.find_all([constant(date('2024-01-31')).add_days(1).alias("add_days"), constant(date('2024-01-31')).add_months(1).alias("add_months"), constant(date('2024-01-31')).add_years(1).alias("add_years"), constant(date('2024-01-31')).subtract_days(31).alias("subtract_days"), constant(date('2024-01-31')).subtract_months(1).alias("subtract_months"), constant(date('2024-01-31')).subtract_years(1).alias("subtract_years"), (constant(date('2024-01-31')) + interval(172800000000)).alias("plus"), (constant(date('2024-01-31')) - interval(172800000000)).alias("minus")], f.id_().eq(1))

Legend: Rows: expected [[2024-02-01, 2024-02-29, 2025-01-31, 2023-12-31, 2023-12-31, 2023-01-31, 2024-02-02, 2024-01-29]] but Legend gave [[2024-02-01 00:00:00.0, 2024-02-29 00:00:00.0, 2025-01-31 00:00:00.0, 2023-12-31 00:00:00.0, 2023-12-31 00:00:00.0, 2023-01-31 00:00:00.0, 2024-02-02 00:00:00.0, 2024-01-29 00:00:00.0]]

### `companies/companies_constant/date_difference_counts_the_boundaries_crossed_2023-12-31_to_2024-01-01`

    f.find_all([constant(date('2023-12-31')).diff_years(date('2024-01-01')).alias("years"), constant(date('2023-12-31')).diff_months(date('2024-01-01')).alias("months"), constant(date('2023-12-31')).diff_weeks(date('2024-01-01')).alias("weeks"), constant(date('2023-12-31')).diff_days(date('2024-01-01')).alias("days")], f.id_().eq(1))

Legend: Rows: expected [[1, 1, 1, 1]] but Legend gave [[1.0, 1.0, 0.0, 1]]

### `companies/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-11_to_2024-03-10`

    f.find_all([constant(date('2024-03-11')).diff_years(date('2024-03-10')).alias("years"), constant(date('2024-03-11')).diff_months(date('2024-03-10')).alias("months"), constant(date('2024-03-11')).diff_weeks(date('2024-03-10')).alias("weeks"), constant(date('2024-03-11')).diff_days(date('2024-03-10')).alias("days")], f.id_().eq(1))

Legend: Rows: expected [[0, 0, -1, -1]] but Legend gave [[0.0, 0.0, 0.0, -1]]

### `companies/companies_constant/date_difference_counts_the_boundaries_crossed_2024-03-31_to_2024-04-01`

    f.find_all([constant(date('2024-03-31')).diff_years(date('2024-04-01')).alias("years"), constant(date('2024-03-31')).diff_months(date('2024-04-01')).alias("months"), constant(date('2024-03-31')).diff_weeks(date('2024-04-01')).alias("weeks"), constant(date('2024-03-31')).diff_days(date('2024-04-01')).alias("days")], f.id_().eq(1))

Legend: Rows: expected [[0, 1, 1, 1]] but Legend gave [[0.0, 1.0, 0.0, 1]]

### `companies/companies_constant/date_difference_counts_the_boundaries_crossed_2025-01-06_to_2025-01-05`

    f.find_all([constant(date('2025-01-06')).diff_years(date('2025-01-05')).alias("years"), constant(date('2025-01-06')).diff_months(date('2025-01-05')).alias("months"), constant(date('2025-01-06')).diff_weeks(date('2025-01-05')).alias("weeks"), constant(date('2025-01-06')).diff_days(date('2025-01-05')).alias("days")], f.id_().eq(1))

Legend: Rows: expected [[0, 0, -1, -1]] but Legend gave [[0.0, 0.0, 0.0, -1]]

### `companies/companies_constant/datetime_constant_difference`

    f.find_all([constant(datetime('2016-08-10T08:55:30')).diff_hours(datetime('2016-08-10T12:00:00')).alias("hours"), constant(datetime('2016-08-10T08:55:30')).diff_minutes(datetime('2016-08-10T09:55:30')).alias("minutes"), constant(datetime('2016-08-10T08:55:30')).diff_seconds(datetime('2016-08-10T08:56:00')).alias("seconds"), constant(datetime('2016-08-10T08:55:30')).diff_days(datetime('2016-08-12T08:55:30')).alias("days")], f.id_().eq(1))

Legend: Rows: expected [[4, 60, 30, 2]] but Legend gave [[3, 60, 30, 0 years 0 mons 2 days 0 hours 0 mins 0.0 secs]]

### `companies/companies_constant/datetime_constant_moved`

    f.find_all([constant(datetime('2016-08-10T08:55:30')).add_hours(2).alias("add_hours"), constant(datetime('2016-08-10T08:55:30')).add_minutes(5).alias("add_minutes"), constant(datetime('2016-08-10T08:55:30')).add_seconds(40).alias("add_seconds"), constant(datetime('2016-08-10T08:55:30')).add_days(1).alias("add_days"), constant(datetime('2016-08-10T08:55:30')).subtract_hours(1).alias("subtract_hours"), constant(datetime('2016-08-10T08:55:30')).subtract_minutes(5).alias("subtract_minutes"), (constant(datetime('2016-08-10T08:55:30')) + interval(10800000000)).alias("plus"), (constant(datetime('2016-08-10T08:55:30')) - interval(1800000000)).alias("minus")], f.id_().eq(1))

Legend: Rows: expected [[2016-08-10T10:55:30, 2016-08-10T09:00:30, 2016-08-10T08:56:10, 2016-08-11T08:55:30, 2016-08-10T07:55:30, 2016-08-10T08:50:30, 2016-08-10T11:55:30, 2016-08-10T08:25:30]] but Legend gave [[2016-08-10 10:55:30.0, 2016-08-10 09:00:30.0, 2016-08-10 08:56:10.0, 2016-08-11 08:55:30.0, 2016-08-10 07:55:30.0, 2016-08-10 08:50:30.0, 2016-08-10 11:55:30.0, 2016-08-10 08:25:30.0]]

### `orgchart/orgchart/division_of_an_integer_is_a_double`

    f.find_all([f.id_(), (f.id_() / 2).alias("half"), (7 / f.id_()).alias("seven_over")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, 0.5, 7.0], [2, 1.0, 3.5], [3, 1.5, 2.3333333333333335], [4, 2.0, 1.75]] but Legend gave [[1, 0.50000000000000000000, 7.0000000000000000], [2, 1.00000000000000000000, 3.5000000000000000], [3, 1.5000000000000000, 2.3333333333333333], [4, 2.0000000000000000, 1.7500000000000000]]

### `orgchart/orgchart_exists/exists_to_many_counts_a_row_once`

    f.find_all([count_all()], f.employees().exists())

Legend: Rows: expected [[2]] but Legend gave [[3]]

### `companies_scalar/companies_string_scalar/expression_is_in`

    f.find_all([f.id_()], f.name().substring(0, 4).is_in(["beta", "Hell"])).order_by(f.id_().ascending())

Legend: Rows: expected [[2], [3]] but Legend gave []

### `companies_scalar/companies_string_scalar/expression_is_not_in`

    f.find_all([f.id_()], f.name().substring(0, 4).is_not_in(["beta", "Hell"])).order_by(f.id_().ascending())

Legend: Rows: expected [[1], [4], [5], [6], [7], [8], [9], [10], [11], [12], [13], [14], [15], [16], [17], [18]] but Legend gave [[1], [2], [3], [4], [5], [6], [7], [8], [9], [10], [11], [12], [13], [14], [15], [16], [17], [18]]

### `orgchart/orgchart_date/first_day_of_month`

    f.find_all([f.start_date().first_day_of_month()], f.id_().eq(2))

Legend: Rows: expected [[2020-02-01]] but Legend gave [[2020-02-01 00:00:00.0]]

### `orgchart/orgchart_date/first_day_of_quarter`

    f.find_all([f.start_date().first_day_of_quarter()], f.id_().eq(3))

Legend: Rows: expected [[2021-01-01]] but Legend gave [[2021-01-01 00:00:00.0]]

### `orgchart/login_event/first_day_of_the_week_month_quarter_and_year_of_a_datetime_column`

    f.find_all([f.id_(), f.logged_in_at().first_day_of_week().alias("week"), f.logged_in_at().first_day_of_month().alias("month"), f.logged_in_at().first_day_of_quarter().alias("quarter"), f.logged_in_at().first_day_of_year().alias("year")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, 2024-12-30, 2024-12-01, 2024-10-01, 2024-01-01], [2, 2024-12-30, 2025-01-01, 2025-01-01, 2025-01-01], [3, 2024-03-04, 2024-03-01, 2024-01-01, 2024-01-01], [4, 2024-02-26, 2024-02-01, 2024-01-01, 2024-01-01], [5, 2024-12-30, 2024-12-01, 2024-10-01, 2024-01-01], [6, 2024-06-10, 2024-06-01, 2024-04-01, 2024-01-01]] but Legend gave [[1, 2024-12-30 00:00:00.0, 2024-12-01 00:00:00.0,

### `orgchart/orgchart_date/first_day_of_week`

    f.find_all([f.start_date().first_day_of_week()], f.id_().eq(1))

Legend: Rows: expected [[2019-12-30]] but Legend gave [[2019-12-30 00:00:00.0]]

### `orgchart/orgchart_date/first_day_of_year`

    f.find_all([f.start_date().first_day_of_year()], f.id_().eq(4))

Legend: Rows: expected [[2023-01-01]] but Legend gave [[2023-01-01 00:00:00.0]]

### `companies/companies_constant/float_constant_trigonometry`

    f.find_all([constant(0.5).sin().alias("sin"), constant(0.5).cos().alias("cos"), constant(0.5).tan().alias("tan"), constant(0.5).asin().alias("asin"), constant(0.5).acos().alias("acos"), constant(0.5).atan().alias("atan"), constant(1.0).atan2(2).alias("atan2"), constant(0.5).exp().alias("exp"), constant(0.5).log().alias("log")], f.id_().eq(1))

Legend: Rows: expected [[0.479425538604203, 0.8775825618903728, 0.5463024898437905, 0.5235987755982988, 1.0471975511965976, 0.46364760900080615, 0.4636476090008061, 1.6487212707001282, -0.6931471805599453]] but Legend gave [[0.479425538604203, 0.8775825618903728, 0.5463024898437905, 0.5235987755982989, 1.0471975511965979, 0.4636476090008061, 0.4636476090008061, 1.6487212707001281, -0.6931471805599453]]

### `companies/companies_constant/functions_of_a_text_constant_chain`

    f.find_all([constant(" Hello ").strip().upper().alias("two"), constant("Hello").upper().length().alias("then_length"), constant("Hello").reverse().left(2).alias("three")], f.id_().eq(1))

Legend: Rows: expected [[HELLO, 5, ol]] but Legend gave [[HELLO, 5, o]]

### `orgchart/login_event/hours_added_to_and_subtracted_from_a_datetime_column`

    f.find_all([f.id_(), f.logged_in_at().add_hours(1).alias("plus_1"), f.logged_in_at().subtract_hours(1).alias("minus_1"), f.logged_in_at().add_hours(24).alias("plus_24")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, 2025-01-01T00:59:59.500000, 2024-12-31T22:59:59.500000, 2025-01-01T23:59:59.500000], [2, 2025-01-01T01:00:00, 2024-12-31T23:00:00, 2025-01-02T00:00:00], [3, 2024-03-10T09:55:30.250000, 2024-03-10T07:55:30.250000, 2024-03-11T08:55:30.250000], [4, 2024-02-29T11:00:00, 2024-02-29T09:00:00, 2024-03-01T10:00:00], [5, 2025-01-01T00:59:59, 2024-12-31T22:59:59, 2025-01-01T23:59:59], [6

### `companies_scalar/companies_string_scalar/left_four`

    f.find_all([f.name().left(4)], f.id_().eq(2))

Legend: Rows: expected [[beta]] but Legend gave [[bet]]

### `orgchart/login_event/minutes_and_seconds_added_to_and_subtracted_from_a_datetime_column`

    f.find_all([f.id_(), f.logged_in_at().add_minutes(1).alias("plus_minute"), f.logged_in_at().subtract_minutes(1).alias("minus_minute"), f.logged_in_at().add_seconds(1).alias("plus_second"), f.logged_in_at().subtract_seconds(1).alias("minus_second")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, 2025-01-01T00:00:59.500000, 2024-12-31T23:58:59.500000, 2025-01-01T00:00:00.500000, 2024-12-31T23:59:58.500000], [2, 2025-01-01T00:01:00, 2024-12-31T23:59:00, 2025-01-01T00:00:01, 2024-12-31T23:59:59], [3, 2024-03-10T08:56:30.250000, 2024-03-10T08:54:30.250000, 2024-03-10T08:55:31.250000, 2024-03-10T08:55:29.250000], [4, 2024-02-29T10:01:00, 2024-02-29T09:59:00, 2024-02-29T10:0

### `orgchart/orgchart/mod_of_integers_of_each_sign_is_never_negative`

    f.find_all([constant(7).mod(3).alias("both_positive"), constant(-7).mod(3).alias("negative_dividend"), constant(7).mod(-3).alias("negative_divisor"), constant(-7).mod(-3).alias("both_negative")], f.id_().eq(1))

Legend: Rows: expected [[1, 2, 1, 2]] but Legend gave [[1, 2, -2, -1]]

### `orgchart/orgchart_date/month_extract`

    f.find_all([f.start_date().month()], f.id_().eq(2))

Legend: Rows: expected [[2]] but Legend gave [[February]]

### `companies/company/negate_a_regular_expression_match`

    f.find_all([f.name()], ~f.name().matches("Corp|Ltd")).order_by(f.name().ascending())

Legend: Rows: expected [[Acme Industries], [Gamma LLC]] but Legend gave [[Acme Corp], [Acme Industries], [Beta Corp], [Delta Ltd], [Gamma LLC]]

### `companies_missing_category/companies_missing_category/not_over_a_pattern_does_not_match_a_missing_name`

    f.find_all([f.id_()], ~f.name().matches("Corp")).order_by(f.id_().ascending())

Legend: Rows: expected [[3], [4]] but Legend gave [[1], [2], [3], [4]]

### `companies_missing_category/companies_missing_category/not_over_an_and_is_pushed_in_to_each_side`

    f.find_all([f.id_()], ~(f.category() == "Finance").and_((f.id_() < 5))).order_by(f.id_().ascending())

Legend: Rows: expected [[1], [2], [4], [5]] but Legend gave [[1], [5]]

### `companies_missing_category/companies_missing_category/not_over_like_does_not_match_a_missing_value`

    f.find_all([f.id_()], ~f.category().starts_with("Tech")).order_by(f.id_().ascending())

Legend: Rows: expected [[3]] but Legend gave [[2], [3], [4], [5]]

### `null_end_milestoning/null_end_price/null_end_rows_active_at_2024`

    f.find_all(None, datetime('2024-06-01T12:00:00'), [f.symbol()]).order_by(f.symbol().ascending())

Legend: Rows: expected [[AAPL], [MSFT]] but Legend gave []

### `bitemporal_infinity/bitemporal_infinity_quote/only_the_axis_with_no_infinity_accepts_a_null_end`

    f.find_all("2021-06-01", "2021-06-01 00:00:00", [f.code(), f.amount()]).order_by(f.code().ascending())

Legend: Rows: expected [[AAA, 1.1], [BBB, 2.0], [CCC, 3.0]] but Legend gave [[BBB, 2.0]]

### `companies_scalar/companies_string_scalar/right_four`

    f.find_all([f.name().right(4)], f.id_().eq(2))

Legend: Rows: expected [[corp]] but Legend gave [[ corp]]

### `companies_scalar/companies_string_scalar/right_of_a_long_a_short_a_missing_and_a_non_ascii_name`

    f.find_all([f.id_(), f.name().right(4)], f.id_().is_in([2, 3, 5, 6, 7])).order_by(f.id_().ascending())

Legend: Rows: expected [[2, corp], [3, orld], [5, ], [6, ab], [7, café]] but Legend gave [[2,  corp], [3, World], [5, ], [6, ab], [7,  café]]

### `companies/companies_constant/round_of_a_decimal_halfway_rounds_to_the_even_number`

    f.find_all([constant(decimal('0.5')).round().alias("half"), constant(decimal('2.5')).round().alias("two_and_a_half"), constant(decimal('-2.5')).round().alias("negative_two_and_a_half"), constant(decimal('1.25')).round(1).alias("to_a_place"), constant(decimal('1.35')).round(1).alias("to_a_place_up")], f.id_().eq(1))

Legend: Rows: expected [[0, 2, -2, 1.2, 1.4]] but Legend gave [[1, 3, -3, 1.3, 1.4]]

### `companies/companies_constant/round_of_a_value_halfway_rounds_to_the_even_number`

    f.find_all([constant(0.5).round().alias("half"), constant(1.5).round().alias("one_and_a_half"), constant(2.5).round().alias("two_and_a_half"), constant(-2.5).round().alias("negative_two_and_a_half"), constant(2.4).round().alias("below_half"), constant(2.6).round().alias("above_half")], f.id_().eq(1))

Legend: Rows: expected [[0.0, 2.0, 2.0, -2.0, 2.0, 3.0]] but Legend gave [[1, 2, 3, -3, 2, 3]]

### `companies_scalar/companies_string_scalar/starts_with_a_backslash_after_a_word`

    f.find_all([f.id_(), f.name()], f.name().starts_with("back\\")).order_by(f.id_().ascending())

Legend: Rows: expected [[16, back\slash%]] but Legend gave []

### `companies_scalar/companies_string_scalar/substring_from_six`

    f.find_all([f.name().substring(6)], f.id_().eq(3))

Legend: Rows: expected [[World]] but Legend gave [[ World]]

### `companies_scalar/companies_string_scalar/substring_zero_five`

    f.find_all([f.name().substring(0, 5)], f.id_().eq(3))

Legend: Rows: expected [[Hello]] but Legend gave [[Hell]]

### `orgchart/orgchart_date/subtract_days_five`

    f.find_all([f.start_date().subtract_days(5)], f.id_().eq(3))

Legend: Rows: expected [[2021-02-24]] but Legend gave [[2021-02-24 00:00:00.0]]

### `orgchart/orgchart_date/subtract_months_one`

    f.find_all([f.start_date().subtract_months(1)], f.id_().eq(2))

Legend: Rows: expected [[2020-01-29]] but Legend gave [[2020-01-29 00:00:00.0]]

### `orgchart/orgchart_date/subtract_weeks`

    f.find_all([f.start_date().subtract_weeks(2)], f.id_().eq(1))

Legend: Rows: expected [[2019-12-17]] but Legend gave [[2019-12-17 00:00:00.0]]

### `orgchart/orgchart_date/subtract_years_one`

    f.find_all([f.start_date().subtract_years(1)], f.id_().eq(2))

Legend: Rows: expected [[2019-02-28]] but Legend gave [[2019-02-28 00:00:00.0]]

### `orgchart/review/the_difference_between_two_date_columns`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_(), f.due_date().diff_days(f.reviewed_on()).alias("days"), f.due_date().diff_weeks(f.reviewed_on()).alias("weeks"), f.due_date().diff_months(f.reviewed_on()).alias("months"), f.due_date().diff_years(f.reviewed_on()).alias("years")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, 0, 0, 0, 0], [2, 1, 0, 1, 0], [3, -1, -1, -1, 0], [4, , , , ], [5, 1, 0, 1, 1], [6, 1, 0, 1, 0], [7, 2, 0, 0, 0]] but Legend gave [[1, 0, 0.0, 0.0, 0.0], [2, 1, 0.0, 1.0, 0.0], [3, -1, 0.0, -1.0, 0.0], [4, , , , ], [5, 1, 0.0, 1.0, 1.0], [6, 1, 0.0, 1.0, 0.0], [7, 2, 0.0, 0.0, 0.0]]

### `orgchart/login_event/the_difference_between_two_datetime_columns`

    f.find_all([f.id_(), f.logged_in_at().diff_seconds(f.logged_out_at()).alias("seconds"), f.logged_in_at().diff_minutes(f.logged_out_at()).alias("minutes"), f.logged_in_at().diff_hours(f.logged_out_at()).alias("hours"), f.logged_in_at().diff_days(f.logged_out_at()).alias("days")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, 0, 0, 0, 0], [2, 1, 0, 0, 0], [3, 0, 0, 0, 0], [4, , , , ], [5, 1, 1, 1, 1], [6, 30, 0, 0, 0]] but Legend gave [[1, 0, 0, 0, 0 years 0 mons 0 days 0 hours 0 mins 0.0 secs], [2, 1, 0, 0, 0 years 0 mons 0 days 0 hours 0 mins 1.0 secs], [3, 0, 0, 0, 0 years 0 mons 0 days 0 hours 0 mins -0.25 secs], [4, , , , ], [5, 1, 0, 0, 0 years 0 mons 0 days 0 hours 0 mins 1.0 secs], [6, 30, 0

### `orgchart/login_event/the_difference_in_hours_of_two_datetime_columns_is_compared_with_a_number`

    f.find_all([f.id_()], (f.logged_in_at().diff_hours(f.logged_out_at()) > 0)).order_by(f.id_().ascending())

Legend: Rows: expected [[5]] but Legend gave []

### `orgchart/login_event/the_earliest_and_latest_login`

    f.find_all([f.logged_in_at().min().alias("first"), f.logged_in_at().max().alias("last")])

Legend: Rows: expected [[2024-02-29T10:00:00, 2025-01-01T00:00:00]] but Legend gave [[2024-02-29 10:00:00.0, 2025-01-01 00:00:00.0]]

### `business_range/business_range_rate/the_end_date_is_not_in_the_range`

    f.find_all("2021-01-01", None, [f.code(), f.amount()], f.code().eq("AAA"))

Legend: Rows: expected [[AAA, 1.7]] but Legend gave []

### `companies_scalar/companies_string_scalar/the_first_characters_and_a_slice_of_a_long_a_short_a_missing_and_a_non_ascii_name`

    f.find_all([f.id_(), f.name().left(4).alias("left"), f.name()[1].alias("from_one"), f.name()[1:4].alias("one_to_four")], f.id_().is_in([2, 3, 5, 6, 7])).order_by(f.id_().ascending())

Legend: Rows: expected [[2, beta, eta corp, eta], [3, Hell, ello World, ell], [5, , , ], [6, ab, b, b], [7, au c, u café, u c]] but Legend gave [[2, bet, beta corp, beta], [3, Hel, Hello World, Hell], [5, , , ], [6, ab, ab, ab], [7, au , au café, au c]]

### `orgchart/login_event/the_hour_minute_and_second_of_a_datetime_column`

    f.find_all([f.id_(), f.logged_in_at().hour().alias("hour"), f.logged_in_at().minute().alias("minute"), f.logged_in_at().second().alias("second")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, 23, 59, 59], [2, 0, 0, 0], [3, 8, 55, 30], [4, 10, 0, 0], [5, 23, 59, 59], [6, 10, 30, 15]] but Legend gave [[1, 23.0, 59.0, 59.5], [2, 0.0, 0.0, 0.0], [3, 8.0, 55.0, 30.25], [4, 10.0, 0.0, 0.0], [5, 23.0, 59.0, 59.0], [6, 10.0, 30.0, 15.0]]

### `orgchart/login_event/the_hours_minutes_seconds_and_days_from_a_datetime_column_to_a_datetime`

    f.find_all([f.id_(), f.logged_in_at().diff_hours(datetime('2025-01-01T00:00:00')).alias("hours"), f.logged_in_at().diff_minutes(datetime('2025-01-01T00:00:00')).alias("minutes"), f.logged_in_at().diff_seconds(datetime('2025-01-01T00:00:00')).alias("seconds"), f.logged_in_at().diff_days(datetime('2025-01-01T00:00:00')).alias("days")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, 1, 1, 1, 1], [2, 0, 0, 0, 0], [3, 7120, 427145, 25628670, 297], [4, 7358, 441480, 26488800, 307], [5, 1, 1, 1, 1], [6, 4910, 294570, 17674185, 205]] but Legend gave [[1, 0, 0, 0, 0 years 0 mons 0 days 0 hours 0 mins 0.5 secs], [2, 0, 0, 0, 0 years 0 mons 0 days 0 hours 0 mins 0.0 secs], [3, 7119, 427144, 25628669, 0 years 0 mons 296 days 15 hours 4 mins 29.75 secs], [4, 7358, 4

### `join_conditions/join_conditions_employee/the_join_followed_from_the_other_end_swaps_the_sides`

    f.find_all([f.id_(), f.reports().name()]).order_by(f.id_().ascending(), f.reports().name().ascending())

Legend: Rows: expected [[1, Bob], [2, Flo], [3, ], [4, ], [5, ], [6, ]] but Legend gave [[1, ], [2, Ann], [3, ], [4, ], [5, ], [6, Bob]]

### `orgchart/orgchart_aggregate/the_key_of_the_root_beside_an_aggregate_of_the_reports_is_grouped_once`

    f.find_all([f.id_(), f.employees().id_().count().alias("reports")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, 2], [2, 1], [3, 0], [4, 0]] but Legend gave [[1, 0], [2, 1], [3, 1], [4, 1]]

### `orgchart/orgchart_date/the_number_of_each_day_of_the_week_is_the_iso_number`

    f.find_all([constant(date('2024-03-04')).day_of_week().alias("2024-03-04"), constant(date('2024-03-05')).day_of_week().alias("2024-03-05"), constant(date('2024-03-06')).day_of_week().alias("2024-03-06"), constant(date('2024-03-07')).day_of_week().alias("2024-03-07"), constant(date('2024-03-08')).day_of_week().alias("2024-03-08"), constant(date('2024-03-09')).day_of_week().alias("2024-03-09"), constant(date('2024-03-10')).day_of_week().alias("2024-03-10")], f.id_().eq(1))

Legend: Rows: expected [[1, 2, 3, 4, 5, 6, 7]] but Legend gave [[1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 0.0]]

### `orgchart/orgchart/trigonometric_functions_of_an_integer`

    f.find_all([f.id_(), f.id_().sin().alias("sin"), f.id_().cos().alias("cos"), f.id_().tan().alias("tan"), f.id_().atan().alias("atan"), f.id_().atan2(2).alias("atan2")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, 0.8414709848078965, 0.5403023058681398, 1.557407724654902, 0.7853981633974483, 0.4636476090008061], [2, 0.9092974268256817, -0.4161468365471424, -2.185039863261519, 1.1071487177940906, 0.7853981633974483], [3, 0.1411200080598672, -0.9899924966004454, -0.1425465430742778, 1.2490457723982544, 0.982793723247329], [4, -0.7568024953079283, -0.6536436208636119, 1.1578212823495775, 1.

### `orgchart/review/two_date_columns_compared`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_(), ((v1 := f.due_date()) < (v2 := f.reviewed_on())).alias("lt"), (v1 <= v2).alias("lte"), (v1 > v2).alias("gt"), (v1 >= v2).alias("gte"), v1.eq(v2).alias("eq"), v1.ne(v2).alias("ne")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, false, true, false, true, true, false], [2, true, true, false, false, false, true], [3, false, false, true, true, false, true], [4, false, false, false, false, false, true], [5, true, true, false, false, false, true], [6, true, true, false, false, false, true], [7, true, true, false, false, false, true]] but Legend gave [[1, false, true, false, true, true, false], [2, true, tru

### `orgchart/login_event/two_datetime_columns_compared`

    f.find_all([f.id_(), ((v1 := f.logged_in_at()) < (v2 := f.logged_out_at())).alias("lt"), (v1 <= v2).alias("lte"), (v1 > v2).alias("gt"), (v1 >= v2).alias("gte"), v1.eq(v2).alias("eq"), v1.ne(v2).alias("ne")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, false, true, false, true, true, false], [2, true, true, false, false, false, true], [3, false, false, true, true, false, true], [4, false, false, false, false, false, true], [5, true, true, false, false, false, true], [6, true, true, false, false, false, true]] but Legend gave [[1, false, true, false, true, true, false], [2, true, true, false, false, false, true], [3, false, fa

### `orgchart/salary/two_decimal_columns_compared`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_(), ((v1 := f.salary()) < (v2 := f.budget())).alias("lt"), (v1 <= v2).alias("lte"), (v1 > v2).alias("gt"), (v1 >= v2).alias("gte"), v1.eq(v2).alias("eq"), v1.ne(v2).alias("ne")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, false, true, false, true, true, false], [2, true, true, false, false, false, true], [3, false, false, true, true, false, true], [4, false, false, false, false, false, true]] but Legend gave [[1, false, true, false, true, true, false], [2, true, true, false, false, false, true], [3, false, false, true, true, false, true], [4, false, false, false, false, , true]]

### `orgchart/review/two_double_columns_compared`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_(), ((v1 := f.rating()) < (v2 := f.target_rating())).alias("lt"), (v1 <= v2).alias("lte"), (v1 > v2).alias("gt"), (v1 >= v2).alias("gte"), v1.eq(v2).alias("eq"), v1.ne(v2).alias("ne")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, false, true, false, true, true, false], [2, true, true, false, false, false, true], [3, false, false, true, true, false, true], [4, false, false, false, false, false, true], [5, false, true, false, true, true, false], [6, true, true, false, false, false, true], [7, false, false, true, true, false, true]] but Legend gave [[1, false, true, false, true, true, false], [2, true, tru

### `orgchart/level/two_integer_columns_compared`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_(), ((v1 := f.level()) < (v2 := f.band())).alias("lt"), (v1 <= v2).alias("lte"), (v1 > v2).alias("gt"), (v1 >= v2).alias("gte"), v1.eq(v2).alias("eq"), v1.ne(v2).alias("ne")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, false, true, false, true, true, false], [2, true, true, false, false, false, true], [3, false, false, true, true, false, true], [4, false, false, false, false, false, true]] but Legend gave [[1, false, true, false, true, true, false], [2, true, true, false, false, false, true], [3, false, false, true, true, false, true], [4, false, false, false, false, , true]]

### `orgchart/level/two_integer_columns_compared_as_they_were`

    f.find_all(None, "2023-06-01 00:00:00", [f.id_(), ((v1 := f.level()) < (v2 := f.band())).alias("lt"), (v1 <= v2).alias("lte"), (v1 > v2).alias("gt"), (v1 >= v2).alias("gte"), v1.eq(v2).alias("eq"), v1.ne(v2).alias("ne")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, false, false, true, true, false, true], [2, true, true, false, false, false, true], [3, false, false, true, true, false, true], [4, false, false, false, false, false, true]] but Legend gave [[1, false, false, true, true, false, true], [2, true, true, false, false, false, true], [3, false, false, true, true, false, true], [4, false, false, false, false, , true]]

### `orgchart/login_event/weeks_added_to_and_subtracted_from_a_datetime_column`

    f.find_all([f.id_(), f.logged_in_at().add_weeks(1).alias("next_week"), f.logged_in_at().subtract_weeks(2).alias("two_weeks_before")]).order_by(f.id_().ascending())

Legend: Rows: expected [[1, 2025-01-07T23:59:59.500000, 2024-12-17T23:59:59.500000], [2, 2025-01-08T00:00:00, 2024-12-18T00:00:00], [3, 2024-03-17T08:55:30.250000, 2024-02-25T08:55:30.250000], [4, 2024-03-07T10:00:00, 2024-02-15T10:00:00], [5, 2025-01-07T23:59:59, 2024-12-17T23:59:59], [6, 2024-06-17T10:30:15, 2024-05-27T10:30:15]] but Legend gave [[1, 2025-01-07 23:59:59.5, 2024-12-17 23:59:59.5], [2, 20

## Legend sorts by a column of the result only: the query sorts by a column that it does not give (82)

### `companies/company/a_comparison_as_a_column`

    f.find_all([f.name(), f.category().eq("Technology")]).order_by(f.id_().ascending()).limit(3)

Legend: The column 'Id' can't be found in the relation (Name:String[1], Expression:Boolean[1])

### `orgchart/orgchart/a_comparison_with_a_missing_value_is_false`

    f.find_all([f.name(), f.manager().name().eq("Alice")]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1], Expression:Boolean[1])

### `companies/company/a_condition_as_a_column_next_to_a_filter`

    f.find_all([f.name(), (f.id_() > 3)], f.category().eq("Finance")).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1], Expression:Boolean[1])

### `companies_missing_category/companies_missing_category/a_condition_is_a_column`

    f.find_all([(f.id_() > 3).alias("big")]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (big:Boolean[1])

### `orgchart/orgchart/a_condition_on_a_related_column_as_a_column`

    f.find_all([f.name(), f.manager().name().is_none()]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1], Expression:Boolean[1])

### `orgchart/orgchart_date/a_date_is_in_a_list_of_dates`

    f.find_all([f.name()], f.start_date().is_in([date('2019-12-31'), date('2020-02-29')])).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `orgchart/orgchart_date/a_date_is_not_in_a_list_of_dates`

    f.find_all([f.name()], f.start_date().is_not_in([date('2019-12-31'), date('2020-02-29')])).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `places/places_person/a_filter_reading_through_another_navigation_beside_a_filter_of_its_own`

    f.find_all([f.name(), (v1 := f.locations().filter(lambda each: each.region().name().eq("East"))).place().alias("east_place"), (v2 := f.locations().filter(lambda each: (each.visits() > 3))).place().alias("busy_place")]).order_by(f.name().ascending(), v1.place().ascending(), v2.place().ascending())

Legend: The column 'Locations Place' can't be found in the relation (Name:String[1], east_place:String, busy_place:String)

### `companies/company/a_limit_then_distinct_removes_repeats_from_the_rows_taken`

    (v1 := f.find_all([f.category()]).order_by(f.category().ascending()).limit(3).distinct()).order_by(v1["category"].ascending())

Legend: The column 'category' can't be found in the relation (Category:String)

### `companies/company/a_membership_test_as_a_column`

    f.find_all([f.id_().is_in([1, 3])]).order_by(f.id_().ascending()).limit(3)

Legend: The column 'Id' can't be found in the relation (Expression:Boolean[1])

### `companies_missing_category/companies_missing_category/a_missing_value_sorts_first_when_ascending`

    f.find_all([f.id_()]).order_by(f.category().ascending(), f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies_missing_category/companies_missing_category/a_missing_value_sorts_last_when_descending`

    f.find_all([f.id_()]).order_by(f.category().descending(), f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `orgchart/employee_login/a_navigation_is_filtered_by_a_date`

    f.find_all([f.name(), f.manager(startDate=date('2019-12-31')).name().alias("manager")]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1], manager:String)

### `orgchart/employee_login/a_navigation_is_filtered_by_a_datetime`

    f.find_all([f.name(), f.logins(loggedInAt=datetime('2024-02-29T10:00:00')).id_().alias("login")]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1], login:Integer)

### `companies/company/a_null_check_as_a_column`

    f.find_all([f.name().is_none()]).order_by(f.id_().ascending()).limit(2)

Legend: The column 'Id' can't be found in the relation (Expression:Boolean[1])

### `finance_group_by/trade_group_by_window/a_running_average_minimum_maximum_and_count_in_each_account`

    f.find_all(None, "2030-01-01 00:00:00", [f.symbol(), f.price().average().over(partition_by=[f.account().name()], order_by=[f.price().ascending()]).alias("average"), f.price().min().over(partition_by=[f.account().name()], order_by=[f.price().ascending()]).alias("smallest"), f.price().max().over(partition_by=[f.account().name()], order_by=[f.price().ascending()]).alias("largest"), f.price().count().over(partition_by=[f.account().name()], order_by=[f.price().ascending()]).alias("trades")]).order_by(f.price().ascending())

Legend: The column 'Account Name' can't be found in the relation (Symbol:String[1])

### `companies_missing_category/companies_missing_category_window/a_running_count_does_not_count_a_missing_value`

    f.find_all([f.id_(), f.name().count().over(partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("named")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies_missing_category/companies_missing_category_window/a_running_maximum_and_minimum_of_a_string_in_a_partition`

    f.find_all([f.id_(), f.name().max().over(partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("latest"), f.name().min().over(partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("earliest")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `finance_group_by/trade_group_by_window/a_running_sum_in_each_account_ordered_by_price`

    f.find_all(None, "2030-01-01 00:00:00", [f.symbol(), f.price().sum().over(partition_by=[f.account().name()], order_by=[f.price().ascending()]).alias("running")]).order_by(f.price().ascending())

Legend: The column 'Account Name' can't be found in the relation (Symbol:String[1])

### `finance_group_by/trade_group_by_window/a_running_sum_in_each_account_ordered_by_price_descending`

    f.find_all(None, "2030-01-01 00:00:00", [f.symbol(), f.price().sum().over(partition_by=[f.account().name()], order_by=[f.price().descending()]).alias("running")]).order_by(f.price().ascending())

Legend: The column 'Account Name' can't be found in the relation (Symbol:String[1])

### `companies/company/a_text_function_of_a_text_function`

    f.find_all([f.name().upper().replace("ACME", "X")]).order_by(f.name().ascending()).limit(1)

Legend: The column 'Name' can't be found in the relation (Replace Upper Name:String[1])

### `companies_missing_category/companies_missing_category_window/a_window_function_is_given_its_window_with_over`

    f.find_all([f.id_(), f.id_().rank().over(partition_by=[f.category()], order_by=[f.id_().descending()]).alias("rank_in_category"), f.id_().shift(1).over(partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("before_in_category")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies/company/aggregate_over_a_window_keeps_every_row`

    f.find_all([f.id_(), f.id_().max().over(partition_by=[f.category()])]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies/company/alias_names_a_function_of_a_column`

    f.find_all([f.name().upper().alias("Loud")]).order_by(f.name().ascending()).limit(1)

Legend: The column 'Name' can't be found in the relation (Loud:String[1])

### `orgchart/employee_login/an_employee_with_no_login_has_none_of_its_values`

    f.find_all([f.name(), f.logins().logged_in_at()]).order_by(f.id_().ascending(), f.logins().logged_in_at().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1], Logins Logged In At:DateTime)

### `orgchart/orgchart_date/an_integer_is_not_in_a_list_of_integers`

    f.find_all([f.name()], f.id_().is_not_in([1, 2])).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `companies/company/an_offset_then_distinct_removes_repeats_from_the_rows_left`

    (v1 := f.find_all([f.category()]).order_by(f.category().ascending()).offset(1).distinct()).order_by(v1["category"].ascending())

Legend: The column 'category' can't be found in the relation (Category:String)

### `orgchart/orgchart/an_ordering_of_an_optional_navigation_does_not_match_a_missing_value`

    f.find_all([f.name()], (f.manager().id_() > 1)).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `orgchart/orgchart/chained_order_by_a_column_and_the_same_column_of_a_joined_table_are_two_sorts`

    f.find_all([f.name()]).order_by(f.name().descending()).order_by(f.manager().name().ascending())

Legend: The column 'Manager Name' can't be found in the relation (Name:String[1])

### `companies/company/concat_text_before_a_column`

    f.find_all([("Company: " + f.name())]).order_by(f.name().ascending()).limit(1)

Legend: The column 'Name' can't be found in the relation (Expression:String[1])

### `companies/company/concatenate_a_result_with_its_own_order_and_limit`

    (v1 := f.find_all([f.id_()]).order_by(f.id_().descending()).limit(2).concatenate(f.find_all([f.id_()], f.id_().eq(1)), all=True)).order_by(v1["id"].ascending())

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_all_keeps_the_duplicate_rows`

    (v1 := f.find_all([f.category()], (f.id_() < 3)).concatenate(f.find_all([f.category()], (f.id_() > 2)), all=True)).order_by(v1["category"].ascending())

Legend: The column 'category' can't be found in the relation (Category:String)

### `companies/company/concatenate_all_then_concatenate_removes_the_repeats_of_both`

    (v1 := f.find_all([f.id_()], (f.id_() < 3)).concatenate(f.find_all([f.id_()], ((f.id_() > 1) & (f.id_() < 4))), all=True).concatenate(f.find_all([f.id_()], f.id_().eq(3)))).order_by(v1["id"].ascending())

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_more_than_two_results`

    (v1 := f.find_all([f.id_()], f.id_().eq(1)).concatenate(f.find_all([f.id_()], f.id_().eq(2)), all=True).concatenate(f.find_all([f.id_()], f.id_().eq(3)), all=True)).order_by(v1["id"].descending())

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_removes_the_duplicate_rows`

    (v1 := f.find_all([f.category()], (f.id_() < 3)).concatenate(f.find_all([f.category()], (f.id_() > 2)))).order_by(v1["category"].ascending())

Legend: The column 'category' can't be found in the relation (Category:String)

### `companies/company/concatenate_then_drop_then_take_and_drop_again`

    (v1 := f.find_all([f.id_()], (f.id_() < 3)).concatenate(f.find_all([f.id_()], (f.id_() >= 3)))).order_by(v1["id"].ascending()).offset(1).limit(3).offset(1)

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_then_offset_and_limit`

    (v1 := f.find_all([f.id_()], (f.id_() < 3)).concatenate(f.find_all([f.id_()], (f.id_() >= 3)))).order_by(v1["id"].ascending()).offset(1).limit(3)

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_then_take_then_drop`

    (v1 := f.find_all([f.id_()], (f.id_() < 3)).concatenate(f.find_all([f.id_()], (f.id_() >= 3)))).order_by(v1["id"].ascending()).limit(4).offset(1)

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_then_take_then_slice`

    (v1 := f.find_all([f.id_()], (f.id_() < 3)).concatenate(f.find_all([f.id_()], (f.id_() >= 3)))).order_by(v1["id"].ascending()).limit(4).slice(1, 3)

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `companies/company/concatenate_then_take_then_sort`

    (v1 := (v2 := f.find_all([f.id_()], (f.id_() < 3)).concatenate(f.find_all([f.id_()], (f.id_() >= 3)))).order_by(v2["id"].descending()).limit(3)).order_by(v1["id"].ascending())

Legend: The column 'id' can't be found in the relation (Id:Integer[1])

### `orgchart/orgchart_aggregate/count_of_reports_alone_is_still_for_each_employee`

    f.find_all([f.employees().id_().count()]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Count Employees Id:Integer[1])

### `orgchart/orgchart_exists/exists_and_not_exists_on_one_step_cover_every_row_once`

    f.find_all([f.name()], f.employees().exists().or_(f.employees().not_exists())).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `orgchart/orgchart_exists/exists_or_a_comparison_under_an_and`

    f.find_all([f.name()], ((f.manager().exists() | (f.id_() == 1)) & (f.id_() < 4))).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `orgchart/orgchart_exists/exists_to_many_is_one_row_however_many_rows_match`

    f.find_all([f.name()], f.employees().exists()).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `orgchart/orgchart_exists/exists_to_many_through_a_to_one_step_is_one_row`

    f.find_all([f.name()], f.manager().employees().exists()).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `orgchart/orgchart_exists/exists_to_one_is_a_row_with_a_manager`

    f.find_all([f.name()], f.manager().exists()).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `orgchart/orgchart/fill_null_replaces_a_missing_manager`

    f.find_all([f.name(), f.manager().name().fill_null("nobody")]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1], Fill Null Manager Name:String)

### `companies_missing_category/companies_missing_category_window/first_and_last_with_no_order_go_by_the_column`

    f.find_all([f.id_(), f.id_().first().alias("id_first"), f.id_().last().alias("id_last"), f.name().first().alias("name_first"), f.name().last().alias("name_last")]).order_by(f.id_().ascending())

Legend: The column 'Name' can't be found in the relation (Id:Integer[1], id_first:Integer, id_last:Integer)

### `companies_missing_category/companies_missing_category_window/first_and_last_with_no_order_in_a_partition`

    f.find_all([f.id_(), f.name().first(partition_by=[f.category()]).alias("name_first"), f.name().last(partition_by=[f.category()]).alias("name_last")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies/company/if_as_a_filter_keeps_the_rows_where_it_is_true`

    f.find_all([f.name()], when(f.category().eq("Technology")).then(True).otherwise(False)).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `companies/company/if_as_a_filter_on_a_condition_over_a_column_of_the_row`

    f.find_all([f.name()], when(f.name().starts_with("Acme")).then((f.id_() > 1)).otherwise((f.id_() > 3))).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `orgchart/orgchart/if_as_a_filter_on_a_related_column_keeps_the_rows_with_no_related_row_out`

    f.find_all([f.name()], when(f.manager().name().eq("Alice")).then(True).otherwise(False)).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `orgchart/orgchart/if_as_a_filter_on_a_related_column_with_a_missing_row_taking_otherwise`

    f.find_all([f.name()], when(f.manager().name().eq("Alice")).then(False).otherwise(True)).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `companies/company/if_as_a_filter_with_the_values_the_other_way_round`

    f.find_all([f.name()], when(f.category().eq("Technology")).then(False).otherwise(True)).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `companies/company/if_chooses_between_two_values`

    f.find_all([f.name(), when(f.category().eq("Technology")).then("tech").otherwise("other")]).order_by(f.id_().ascending()).limit(3)

Legend: The column 'Id' can't be found in the relation (Name:String[1], Expression:String[1])

### `companies/company/if_nests_for_several_cases`

    f.find_all([when((f.id_() < 2)).then("low").when((f.id_() < 4)).then("mid").otherwise("high")]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Expression:String[1])

### `orgchart/orgchart/if_on_a_related_column_with_a_fallback`

    f.find_all([f.name(), when(f.manager().name().is_none()).then("top").otherwise(f.manager().name())]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1], Expression:String)

### `orgchart/orgchart/if_whose_condition_is_missing_takes_otherwise`

    f.find_all([f.name(), when(f.manager().name().eq("Alice")).then("alice").otherwise("other")]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1], Expression:String[1])

### `companies/company/if_with_a_combined_condition`

    f.find_all([when(f.category().eq("Technology").or_(f.id_().eq(5))).then("yes").otherwise("no")]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Expression:String[1])

### `companies/company/if_with_columns_as_the_values`

    f.find_all([when((f.id_() > 3)).then(f.name()).otherwise(f.category())]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Expression:String)

### `companies/company/if_with_numbers_as_the_values`

    f.find_all([when(f.name().starts_with("Acme")).then(1).otherwise(0)]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Expression:Integer[1])

### `companies/company/if_without_otherwise_is_missing_where_the_condition_fails`

    f.find_all([when(f.category().eq("Finance")).then("F")]).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Expression:String)

### `orgchart/orgchart_exists/not_exists_or_a_comparison`

    f.find_all([f.name()], (f.manager().not_exists() | (f.id_() == 4))).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `orgchart/orgchart_exists/not_exists_to_many_is_a_row_with_no_match`

    f.find_all([f.name()], f.employees().not_exists()).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `orgchart/orgchart_exists/not_exists_to_one_includes_a_missing_key`

    f.find_all([f.name()], f.manager().not_exists()).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `orgchart/orgchart/not_over_an_ordering_of_an_optional_navigation_does_not_match_a_missing_value`

    f.find_all([f.name()], ~(f.manager().id_() > 1)).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `companies_missing_category/companies_missing_category_window/qcut_two_buckets_in_each_partition`

    f.find_all([f.id_(), f.id_().qcut(2, partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("half")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies_missing_category/companies_missing_category_window/qcut_with_more_buckets_than_rows_gives_each_row_its_own_bucket`

    f.find_all([f.id_(), f.id_().qcut(4, partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("quarter")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies/company/rank_dense_with_partition_by_category`

    f.find_all([f.id_(), f.id_().rank(method="dense", partition_by=[f.category()], order_by=[f.id_().ascending()])]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies_missing_category/companies_missing_category_window/rank_with_no_order_ranks_by_the_column_and_ascending_false_ranks_from_the_largest`

    f.find_all([f.id_(), f.id_().rank().alias("id_up"), f.id_().rank(ascending=False).alias("id_down"), f.category().rank().alias("category_up"), f.category().rank(ascending=False).alias("category_down")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1], id_up:Integer[1], id_down:Integer[1])

### `orgchart/orgchart_exists/reading_a_value_through_the_step_keeps_a_row_for_each_match`

    f.find_all([f.name(), f.employees().name()], f.employees().exists()).order_by(f.id_().ascending(), f.employees().name().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1], Employees Name:String)

### `finance_group_by/trade_group_by_window/rows_that_tie_in_the_ordering_have_the_same_running_sum`

    f.find_all(None, "2030-01-01 00:00:00", [f.symbol(), f.price().sum().over(order_by=[f.account().name().ascending()]).alias("running")]).order_by(f.price().ascending())

Legend: The column 'Account Name' can't be found in the relation (Symbol:String[1])

### `companies_missing_category/companies_missing_category_window/shift_by_nothing_is_the_row_itself`

    f.find_all([f.id_(), f.name().shift(0, order_by=[f.id_().ascending()]).alias("same")]).order_by(f.id_().ascending())

Legend: The column 'Name' can't be found in the relation (Id:Integer[1])

### `companies_missing_category/companies_missing_category_window/shift_takes_the_previous_row_of_the_partition_and_is_missing_at_its_start`

    f.find_all([f.id_(), f.id_().shift(1, partition_by=[f.category()], order_by=[f.id_().ascending()]).alias("before")]).order_by(f.id_().ascending())

Legend: The column 'Category' can't be found in the relation (Id:Integer[1])

### `companies/company/slice_the_result_of_a_function`

    f.find_all([f.name().lower()[:4]]).order_by(f.name().ascending()).limit(1)

Legend: The column 'Name' can't be found in the relation (Substring Lower Name:String[1])

### `companies/company/sort_by_a_concat_descending`

    f.find_all([f.id_()]).order_by(((f.name() + "/") + f.category()).descending())

Legend: The column 'Expression' can't be found in the relation (Id:Integer[1])

### `companies/company/sort_by_a_function_of_a_column_descending`

    f.find_all([f.id_()]).order_by(f.name().upper().descending())

Legend: The column 'Upper Name' can't be found in the relation (Id:Integer[1])

### `orgchart/level/sorted_by_an_arithmetic_expression`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_()]).order_by((f.band() - f.level()).ascending(), f.id_().ascending())

Legend: The column 'Expression' can't be found in the relation (Id:Integer[1])

### `orgchart/login_event/sorted_by_an_interval`

    f.find_all([f.id_()]).order_by((f.logged_out_at() - f.logged_in_at()).ascending(), f.id_().ascending())

Legend: The column 'Expression' can't be found in the relation (Id:Integer[1])

### `companies/company/text_functions_chain`

    f.find_all([f.name().upper().length()]).order_by(f.name().ascending()).limit(2)

Legend: The column 'Name' can't be found in the relation (Length Upper Name:Integer[1])

### `orgchart/employee_login/the_employees_who_have_logged_in`

    f.find_all([f.name()], f.logins().exists()).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

### `orgchart/employee_login/the_employees_who_have_never_logged_in`

    f.find_all([f.name()], f.logins().not_exists()).order_by(f.id_().ascending())

Legend: The column 'Id' can't be found in the relation (Name:String[1])

## The spec expects an error: Legend refuses the query in other words (66)

### `business_range/business_range_error/a_business_date_that_is_a_number`

    f.find_all(20240601, None, [f.code()])

Legend: Error message: the spec expects the type error "A business date must be text or a date" but Legend refuses the query with "Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "Ensure the target system understands Year or Year-month semantic.""

### `business_range/business_range_error/a_business_date_written_in_another_format`

    f.find_all("01/06/2024", None, [f.code()])

Legend: Error message: the spec expects the value error "A business date written as text must be 'YYYY-MM-DD'" but Legend refuses the query with "Can't find a match for function 'divide(DateTime[1],Integer[1])'.

### `companies/company_error/a_column_of_a_result_that_is_not_there`

    f.find_all([f.name()])["nope"]

Legend: Error message: the spec expects the value error "No column "nope" in this result: its columns are "name"" but Legend refuses the query with "The column 'nope' can't be found in the relation (Name:String[1])"

### `orgchart/orgchart_error/a_date_column_compared_with_a_datetime_written_as_text`

    f.find_all([f.id_()], f.start_date().eq("2024-01-15 10:30:00"))

Legend: Error message: the spec expects the value error "A date has no time: give a date as YYYY-MM-DD, but '2024-01-15 10:30:00' has one" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: date = text

### `orgchart/orgchart_error/a_date_column_compared_with_text_that_is_not_a_date`

    f.find_all([f.id_()], f.start_date().ne("yesterday"))

Legend: Error message: the spec expects the value error "A date written as text must be YYYY-MM-DD, such as 2024-01-15, but 'yesterday' is not" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: date = text

### `orgchart/orgchart_error/a_date_in_a_list_written_day_first`

    f.find_all([f.id_()], f.start_date().is_in(["2024-01-15", "15/01/2024"]))

Legend: Error message: the spec expects the value error "A date written as text must be YYYY-MM-DD, such as 2024-01-15, but '15/01/2024' is not" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: date = text

### `orgchart/orgchart_error/a_date_plus_a_day_compared_with_a_datetime_written_as_text`

    f.find_all([f.id_()], f.start_date().add_days(1).eq("2020-01-01 10:00:00"))

Legend: Error message: the spec expects the value error "A date has no time: give a date as YYYY-MM-DD, but '2020-01-01 10:00:00' has one" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/orgchart_error/a_date_without_dashes`

    f.find_all([f.id_()], (f.start_date() > "20240115"))

Legend: Error message: the spec expects the value error "A date written as text must be YYYY-MM-DD, such as 2024-01-15, but '20240115' is not" but Legend refuses the query with "Can't find a match for function 'greaterThan(StrictDate[1],String[1])'.

### `orgchart/orgchart_error/a_date_without_zero_padding`

    f.find_all([f.id_()], f.start_date().eq("2024-1-5"))

Legend: Error message: the spec expects the value error "A date written as text must be YYYY-MM-DD, such as 2024-01-15, but '2024-1-5' is not" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: date = text

### `orgchart/orgchart_error/a_date_written_day_first`

    f.find_all([f.id_()], f.start_date().eq("15/01/2024"))

Legend: Error message: the spec expects the value error "A date written as text must be YYYY-MM-DD, such as 2024-01-15, but '15/01/2024' is not" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: date = text

### `orgchart/login_event_error/a_datetime_in_a_list_that_is_not_a_datetime`

    f.find_all([f.id_()], f.logged_in_at().is_not_in(["2024-01-15", "tomorrow"]))

Legend: Error message: the spec expects the value error "A datetime written as text must be YYYY-MM-DD HH:MM:SS, such as 2024-01-15 10:30:00 (or just YYYY-MM-DD), but 'tomorrow' is not" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone <> text

### `orgchart/login_event_error/a_datetime_plus_an_hour_compared_with_text_that_is_not_a_datetime`

    f.find_all([f.id_()], f.logged_in_at().add_hours(1).eq("tomorrow"))

Legend: Error message: the spec expects the value error "A datetime written as text must be YYYY-MM-DD HH:MM:SS, such as 2024-01-15 10:30:00 (or just YYYY-MM-DD), but 'tomorrow' is not" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/login_event_error/a_datetime_with_an_hour_that_does_not_exist`

    f.find_all([f.id_()], f.logged_in_at().eq("2024-01-15 24:00:00"))

Legend: Error message: the spec expects the value error "A datetime written as text must be a day and a time that exist, but '2024-01-15 24:00:00' is not" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/login_event_error/a_datetime_with_seven_digits_of_fraction`

    f.find_all([f.id_()], f.logged_in_at().eq("2024-01-15 10:30:00.1234567"))

Legend: Error message: the spec expects the value error "A datetime written as text must be YYYY-MM-DD HH:MM:SS, such as 2024-01-15 10:30:00 (or just YYYY-MM-DD), but '2024-01-15 10:30:00.1234567' is not" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/login_event_error/a_datetime_without_seconds`

    f.find_all([f.id_()], f.logged_in_at().eq("2024-01-15 10:30"))

Legend: Error message: the spec expects the value error "A datetime written as text must be YYYY-MM-DD HH:MM:SS, such as 2024-01-15 10:30:00 (or just YYYY-MM-DD), but '2024-01-15 10:30' is not" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/login_event_error/a_datetime_written_with_a_time_zone`

    f.find_all([f.id_()], f.logged_in_at().eq("2024-01-15 10:30:00Z"))

Legend: Error message: the spec expects the value error "A datetime written as text has no time zone, but '2024-01-15 10:30:00Z' has one" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp without time zone = text

### `orgchart/login_event_error/a_datetime_written_with_an_offset`

    f.find_all([f.id_()], (f.logged_in_at() > "2024-01-15T10:30:00+01:00"))

Legend: Error message: the spec expects the value error "A datetime written as text has no time zone, but '2024-01-15T10:30:00+01:00' has one" but Legend refuses the query with "Can't find a match for function 'greaterThan(DateTime[1],String[1])'.

### `orgchart/orgchart_error/a_day_that_does_not_exist`

    f.find_all([f.id_()], f.start_date().eq("2023-02-29"))

Legend: Error message: the spec expects the value error "A date written as text must be a day that exists, but '2023-02-29' is not" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: date = text

### `companies/company_error/a_default_for_a_missing_value_that_is_a_date`

    f.find_all([f.name().fill_null(date('2020-01-01'))])

Legend: Error message: the spec expects the type error "A default for a missing value must be text, a number or a boolean" but Legend refuses the query with "Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "All the paths provided to project need to end with a DataType, problems: Fill Null Name (Any)""

### `companies/company_error/a_function_of_text_joined_with_a_number`

    f.find_all([(f.name().upper() + 1)])

Legend: Error message: the spec expects the type error "Joining needs text on each side, but one side is of type whole number" but Legend refuses the query with "Can't find a match for function 'plus(Any[2])'.

### `companies/company_error/a_group_by_of_functions_and_attributes`

    f.find_all([f.id_(), f.name()]).group_by(lambda r: r.id, f.name())

Legend: Error message: the spec expects the type error "group_by takes finder attributes, or functions of a row, not both" but Legend refuses the query with "The column 'id' can't be found in the relation (Id:Integer[1], Name:String[1])"

### `companies/company_error/a_join_condition_that_is_not_a_comparison`

    f.find_all([f.id_()]).join(f.find_all([f.id_().alias("other")]), lambda a, b: 5, how="inner")

Legend: Error message: the spec expects the type error "A join condition gives a comparison, such as a.key == b.key (combine comparisons with & and |, each in brackets)" but Legend refuses the query with "Execution error at (resource:/core_relational/relational/pureToSQLQuery/pureToSQLQuery_deprecated.pure line:646 column:44), "Cast exception: Integer cannot be cast to Boolean""

### `companies/company_error/a_join_condition_that_is_not_a_function`

    f.find_all([f.id_()]).join(f.find_all([f.id_().alias("other")]), 5, how="inner")

Legend: Error message: the spec expects the type error "A join condition is a function of a row of each result, which gives a comparison of their columns" but Legend refuses the query with "Execution error at (resource:/core_relational/relational/pureToSQLQuery/pureToSQLQuery_deprecated.pure line:646 column:44), "Cast exception: Integer cannot be cast to Boolean""

### `companies/company_error/a_join_of_results_with_a_column_of_the_same_name`

    f.find_all([f.id_(), f.name()]).join(f.find_all([f.id_(), f.category()]), lambda a, b: (a.id == b.id), how="inner")

Legend: Error message: the spec expects the value error "A join needs the columns of its two sides named differently, but ['id'] are on both: name them with alias(), or extend() then select()" but Legend refuses the query with "The column 'id' can't be found in the relation (Id:Integer[1], Name:String[1])"

### `companies/company_error/a_join_that_is_not_one_of_the_kinds`

    f.find_all([f.id_()]).join(f.find_all([f.id_().alias("other")]), lambda a, b: (a.id == b.other), how="cross")

Legend: Error message: the spec expects the value error "A join is one of ['inner', 'left', 'right', 'full'], not 'cross'" but Legend refuses the query with "Can't find enum value 'CROSS' in enumeration 'JoinKind'"

### `companies/company_error/a_negative_limit`

    f.find_all([f.name()]).limit(-1)

Legend: Error message: the spec expects the value error "A limit cannot be negative" but Legend refuses the query with "Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "Invalid type for parameter inside the take/limit function. Expected a value, found operation/function""

### `companies/company_error/a_negative_offset`

    f.find_all([f.name()]).order_by(f.id_().ascending()).offset(-1)

Legend: Error message: the spec expects the value error "An offset cannot be negative" but Legend refuses the query with "The column 'Id' can't be found in the relation (Name:String[1])"

### `companies/company_error/a_number_column_compared_with_a_text_column`

    f.find_all([f.id_()], f.id_().eq(f.name()))

Legend: Error message: the spec expects the type error "A comparison needs the same type on each side, but one side is number and the other is text" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: integer = character varying

### `companies/company_error/a_number_compared_with_text`

    f.find_all([f.id_()], f.id_().eq("x"))

Legend: Error message: the spec expects the type error "A comparison needs the same type on each side, but one side is number and the other is text" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: integer = text

### `companies/company_error/a_number_ordered_against_a_text_column`

    f.find_all([f.id_()], (f.id_() < f.name()))

Legend: Error message: the spec expects the type error "A comparison needs the same type on each side, but one side is number and the other is text" but Legend refuses the query with "Can't find a match for function 'lessThan(Integer[1],String[1])'.

### `companies/company_error/a_number_plus_a_boolean`

    f.find_all([(f.id_() + True)])

Legend: Error message: the spec expects the type error "Arithmetic needs a number on each side, but one side is of type boolean" but Legend refuses the query with "Can't find a match for function 'plus(Any[2])'.

### `companies/company_error/a_number_plus_text`

    f.find_all([(f.id_() + "x")])

Legend: Error message: the spec expects the type error "Arithmetic needs a number on each side, but one side is of type text" but Legend refuses the query with "Can't find a match for function 'plus(Any[2])'.

### `companies/company_error/a_percentile_above_1`

    f.find_all([f.id_().percentile(1.5)])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but 1.5 was given" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: percentile value 1.5 is not between 0 and 1"

### `companies/company_error/a_percentile_below_0`

    f.find_all([f.id_().percentile(-0.1)])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but -0.1 was given" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: percentile value -0.1 is not between 0 and 1"

### `companies/company_error/a_percentile_in_a_window`

    f.find_all([f.id_().percentile(0.5).over()])

Legend: Error message: the spec expects the value error "A percentile is worked out over a group of rows, so it cannot be given a window" but Legend refuses the query with "A column specification list (~[...]) must contain at least one column"

### `companies/company_error/a_percentile_of_95`

    f.find_all([f.id_().percentile(95)])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but 95 was given" but Legend refuses the query with "Can't find a match for function 'percentile(Integer[*],Integer[1],Boolean[1],Boolean[1])'.

### `companies/company_error/a_percentile_of_a_boolean`

    f.find_all([f.id_().percentile(True)])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but a value of type boolean was given" but Legend refuses the query with "Can't find a match for function 'percentile(Integer[*],Boolean[1],Boolean[1],Boolean[1])'.

### `companies/company_error/a_percentile_of_nan`

    f.find_all([f.id_().percentile(float('nan'))])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but nan was given" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: percentile value NaN is not between 0 and 1"

### `companies/company_error/a_percentile_of_text`

    f.find_all([f.id_().percentile("0.5")])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but a value of type text was given" but Legend refuses the query with "Can't find a match for function 'percentile(Integer[*],String[1],Boolean[1],Boolean[1])'.

### `finance/trade_error/a_processing_time_that_is_a_number`

    f.find_all(None, 20240601, [f.symbol()])

Legend: Error message: the spec expects the type error "A processing time must be text, a datetime or a date" but Legend refuses the query with "Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "Ensure the target system understands Year or Year-month semantic.""

### `finance/trade_error/a_processing_time_written_in_another_format`

    f.find_all(None, "01/06/2024", [f.symbol()])

Legend: Error message: the spec expects the value error "A processing time written as text must be 'YYYY-MM-DD HH:MM:SS' or 'YYYY-MM-DD'" but Legend refuses the query with "Can't find a match for function 'divide(DateTime[1],Integer[1])'.

### `companies/company_error/a_quantile_of_50`

    f.find_all([f.id_().quantile(50)])

Legend: Error message: the spec expects the value error "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but 50 was given" but Legend refuses the query with "Can't find a match for function 'percentile(Integer[*],Integer[1],Boolean[1],Boolean[1])'.

### `companies/company_error/a_query_that_selects_nothing`

    f.find_all([])

Legend: Error message: the spec expects the value error "A query must select at least one column" but Legend refuses the query with "A column specification list (~[...]) must contain at least one column"

### `companies/company_error/a_slice_that_ends_before_it_starts`

    f.find_all([f.name()]).slice(5, 2)

Legend: Error message: the spec expects the value error "A slice must start at 0 or later and stop at or after its start" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: LIMIT must not be negative"

### `companies/company_error/a_value_to_compare_with_that_is_a_list`

    f.find_all([f.id_()], f.name().upper().eq([1]))

Legend: Error message: the spec expects the type error "A value to compare with must be a boolean, number, text, date, datetime or interval" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: text = integer

### `companies/company_error/an_aggregate_column_named_as_its_key`

    f.find_all([f.id_(), f.name()]).group_by(lambda r: r.id).aggregate(id=lambda r: r.name.count())

Legend: Error message: the spec expects the value error "The column 'id' is named twice in this aggregate" but Legend refuses the query with "The column 'id' can't be found in the relation (Id:Integer[1], Name:String[1])"

### `companies/company_error/an_aggregate_column_that_is_not_an_aggregate`

    f.find_all([f.id_()]).aggregate(total=lambda r: r.id)

Legend: Error message: the spec expects the type error "The column 'total' is not an aggregate of the rows of a group (sum, count, average, min, max, ...), so it has no one value for the group" but Legend refuses the query with "The column 'id' can't be found in the relation (Id:Integer[1])"

### `companies/company_error/an_aggregate_of_no_columns`

    f.find_all([f.id_()]).aggregate()

Legend: Error message: the spec expects the value error "An aggregate needs at least one column, each an aggregate of the rows of a group (sum, count, average, min, max, ...)" but Legend refuses the query with "A column specification list (~[...]) must contain at least one column"

### `companies/company_error/an_exists_of_a_condition_that_is_not_a_comparison`

    f.find_all([f.id_()]).filter(lambda r: exists(f.find_all([f.id_().alias("other")]), lambda s: 5))

Legend: Error message: the spec expects the type error "The condition of an exists gives a comparison, such as o.key == r.key (combine comparisons with & and |, each in brackets)" but Legend refuses the query with "Can't find a match for function 'exists(Relation<(other:Integer[1])>[1],LambdaFunction<{(other:Integer[1])[1]->Integer[1]}>[1])'.

### `companies/company_error/an_exists_of_a_condition_that_is_not_a_function`

    f.find_all([f.id_()]).filter(lambda r: exists(f.find_all([f.id_().alias("other")]), 5))

Legend: Error message: the spec expects the type error "The condition of an exists is a function of a row of the other result, which gives a comparison with a column of the row being filtered" but Legend refuses the query with "Can't find a match for function 'exists(Relation<(other:Integer[1])>[1],Integer[1])'.

### `companies/company_error/an_order_by_a_column_the_result_does_not_show_after_a_limit`

    f.find_all([f.id_()]).limit(3).order_by(f.name().ascending())

Legend: Error message: the spec expects the value error "The rows after a limit or an offset are ordered by the columns of the result: ['id'] (result["name"].ascending())" but Legend refuses the query with "The column 'Name' can't be found in the relation (Id:Integer[1])"

### `companies/company_error/concatenate_of_results_with_different_columns`

    f.find_all([f.name()]).concatenate(f.find_all([f.id_()]))

Legend: Error message: the spec expects the value error "The results being concatenated need the same columns, but one has "name" and the other has "id"" but Legend refuses the query with "The two relations are incompatible and can't be concatenated (Name:String[1]) and (Id:Integer[1])"

### `companies/company_error/group_by_after_distinct`

    f.find_all([f.category()]).distinct().group_by(f.category())

Legend: Error message: the spec expects the value error "A group by applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the group by first, or group the rows after them in a separate step" but Legend refuses the query with "A column specification list (~[...]) must contain at least one column"

### `companies/company_error/is_in_of_a_number_and_text`

    f.find_all([f.id_()], f.id_().is_in([1, "a"]))

Legend: Error message: the spec expects the type error "A list of values to test against must be of the type tested, but the value is number and one in the list is text" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: integer = text

### `companies/company_error/is_in_with_a_missing_value`

    f.find_all([f.id_()], f.id_().is_in([1, None]))

Legend: Error message: the spec expects the type error "A list of values to test against cannot contain a missing value, because a comparison with a missing value is never true: test for a missing value with a null check instead" but Legend refuses the query with "Collection element must have a multiplicity [1]"

### `companies/company_error/is_not_in_with_a_missing_value`

    f.find_all([f.id_()], f.id_().is_not_in([None, 2]))

Legend: Error message: the spec expects the type error "A list of values to test against cannot contain a missing value, because a comparison with a missing value is never true: test for a missing value with a null check instead" but Legend refuses the query with "Collection element must have a multiplicity [1]"

### `companies/company_error/select_of_a_column_named_twice`

    f.find_all([f.name(), f.name()]).select("name")

Legend: Error message: the spec expects the value error "Each column of a result needs its own name, but "name" is used more than once: rename them with an alias" but Legend refuses the query with "The column 'name' can't be found in the relation (Name:String[1], Name_2:String[1])"

### `companies/company_error/select_of_a_column_that_is_not_there`

    f.find_all([f.name()]).select("nope")

Legend: Error message: the spec expects the value error "No column "nope" in this result: its columns are "name"" but Legend refuses the query with "The column 'nope' can't be found in the relation (Name:String[1])"

### `companies/company_error/text_compared_with_a_number`

    f.find_all([f.id_()], f.name().eq(1))

Legend: Error message: the spec expects the type error "A comparison needs the same type on each side, but one side is text and the other is number" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: character varying = integer

### `companies/company_error/text_cut_to_a_negative_stop`

    f.find_all([f.name()[:-1]])

Legend: Error message: the spec expects the value error "Text cannot be cut from the start to -1: a range needs a start of 0 or more with a stop after it, a start with no stop, a stop of 0 or more with no start, or a negative start with no stop" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: negative substring length not allowed"

### `companies/company_error/text_joined_with_a_number`

    f.find_all([(f.name() + 1)])

Legend: Error message: the spec expects the type error "Joining needs text on each side, but one side is of type whole number" but Legend refuses the query with "Can't find a match for function 'plus(Any[2])'.

### `orgchart/orgchart_error/the_first_day_of_the_month_compared_with_a_date_written_day_first`

    f.find_all([f.id_()], f.start_date().first_day_of_month().eq("01/03/2021"))

Legend: Error message: the spec expects the value error "A date written as text must be YYYY-MM-DD, such as 2024-01-15, but '01/03/2021' is not" but Legend refuses the query with "org.postgresql.util.PSQLException: ERROR: operator does not exist: timestamp with time zone = text

### `companies/company_error/when_of_a_column_that_is_not_a_condition`

    f.find_all([when(f.id_()).then(1).otherwise(2)])

Legend: Error message: the spec expects the type error "A condition must be a comparison, a null check, a membership test, an exists test, a boolean column, or an and/or combination of those" but Legend refuses the query with "Can't find a match for function 'if(Integer[1],LambdaFunction<{->Integer[1]}>[1],LambdaFunction<{->Integer[1]}>[1])'.

### `companies/company_error/when_with_a_date_and_a_number`

    f.find_all([when((f.id_() > 1)).then(date('2020-01-01')).otherwise(1)])

Legend: Error message: the spec expects the type error "The branches of a conditional must all give the same type, but they give date or datetime and number" but Legend refuses the query with "Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "All the paths provided to project need to end with a DataType, problems: Expression (Any)""

### `companies/company_error/when_with_a_later_branch_of_another_type`

    f.find_all([when((f.id_() > 1)).then(1).when((f.id_() > 3)).then("a").otherwise(2)])

Legend: Error message: the spec expects the type error "The branches of a conditional must all give the same type, but they give number and text" but Legend refuses the query with "Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "All the paths provided to project need to end with a DataType, problems: Expression (Any)""

### `companies/company_error/when_with_branches_of_a_number_and_text`

    f.find_all([when((f.id_() > 1)).then(1).otherwise("a")])

Legend: Error message: the spec expects the type error "The branches of a conditional must all give the same type, but they give number and text" but Legend refuses the query with "Assert failure at (resource:/platform/pure/essential/tests/assert.pure line:26 column:5), "All the paths provided to project need to end with a DataType, problems: Expression (Any)""

## Legend refuses a function of a property that can be missing, which the finder accepts (51)

### `companies_scalar/companies_string_scalar/a_concatenation_of_two_concatenations_is_flat_and_missing_if_a_part_is`

    f.find_all([f.id_(), ((f.name() + "-") + (f.category() + "-")).alias("nested")], (f.id_() > 1)).order_by(f.id_().ascending())

Legend: Collection element must have a multiplicity [1]

### `orgchart/orgchart_date/a_date_column_is_after_a_date_written_as_text`

    f.find_all([f.id_()], (f.start_date() > "2020-02-29")).order_by(f.id_().ascending())

Legend: Can't find a match for function 'greaterThan(StrictDate[1],String[1])'.

### `orgchart/orgchart_date/a_date_column_is_at_or_before_the_last_day_of_a_year_written_as_text`

    f.find_all([f.id_()], (f.start_date() <= "2019-12-31"))

Legend: Can't find a match for function 'lessThanEqual(StrictDate[1],String[1])'.

### `orgchart/orgchart_date/a_date_minus_a_day_is_after_a_date_written_as_text`

    f.find_all([f.id_()], (f.start_date().subtract_days(1) > "2021-02-28")).order_by(f.id_().ascending())

Legend: Can't find a match for function 'greaterThan(Date[1],String[1])'.

### `orgchart/login_event/a_datetime_column_is_after_a_date_written_as_text`

    f.find_all([f.id_()], (f.logged_in_at() > "2024-12-31")).order_by(f.id_().ascending())

Legend: Can't find a match for function 'greaterThan(DateTime[1],String[1])'.

### `orgchart/login_event/a_datetime_column_is_before_a_datetime_written_with_a_fraction`

    f.find_all([f.id_()], (f.logged_in_at() < "2024-03-10 08:55:30.25")).order_by(f.id_().ascending())

Legend: Can't find a match for function 'lessThan(DateTime[1],String[1])'.

### `orgchart/login_event/a_datetime_plus_a_day_is_after_a_date_written_as_text`

    f.find_all([f.id_()], (f.logged_in_at().add_days(1) > "2025-01-01")).order_by(f.id_().ascending())

Legend: Can't find a match for function 'greaterThan(Date[1],String[1])'.

### `orgchart/salary/a_decimal_column_is_greater_than_an_expression_of_another`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_()], (f.salary() > (f.budget() + 1000))).order_by(f.id_().ascending())

Legend: Collection element must have a multiplicity [1]

### `orgchart/level/a_difference_of_a_difference_takes_its_brackets_where_they_are`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_(), ((f.level() - f.band()) - 1).alias("left"), (f.level() - (f.band() - 1)).alias("right")]).order_by(f.id_().ascending())

Legend: Collection element must have a multiplicity [1]

### `orgchart/review/a_double_column_is_greater_than_an_expression_of_another`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_()], (f.rating() > (f.target_rating() * 1.5))).order_by(f.id_().ascending())

Legend: Collection element must have a multiplicity [1]

### `orgchart/level/a_product_inside_a_sum_needs_no_brackets`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_(), (f.level() + (f.band() * 2)).alias("sum")]).order_by(f.id_().ascending())

Legend: Collection element must have a multiplicity [1]

### `orgchart/level/a_sum_inside_a_product_needs_brackets`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_(), (f.level() * (f.band() + 1)).alias("product")]).order_by(f.id_().ascending())

Legend: Collection element must have a multiplicity [1]

### `orgchart/orgchart_aggregate/an_expression_of_a_column_beside_an_aggregate_is_grouped_as_the_expression`

    f.find_all([f.manager().name().upper().alias("manager"), f.id_().average().alias("average_id")]).order_by(f.manager().name().upper().ascending())

Legend: Can't find a match for function 'toUpper(String[0..1])'.

### `orgchart/salary/an_expression_of_a_decimal_column_is_less_than_another_column`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_()], ((f.budget() - 1000) < f.salary())).order_by(f.id_().ascending())

Legend: Collection element must have a multiplicity [1]

### `orgchart/orgchart/an_integer_that_is_missing_is_filled_and_a_function_of_it_is_missing`

    f.find_all([f.name(), f.manager().id_().alias("manager"), f.manager().id_().fill_null(0).alias("filled"), (f.manager().id_() + 1).alias("next"), f.manager().id_().abs().alias("abs")]).order_by(f.id_().ascending())

Legend: Collection element must have a multiplicity [1]

### `companies/company/concat_a_function_of_a_column`

    f.find_all([((f.name().upper() + "/") + f.category().lower())]).order_by(f.name().ascending()).limit(1)

Legend: Can't find a match for function 'toLower(String[0..1])'.

### `companies/company/concat_columns_and_text`

    f.find_all([(((f.name() + " (") + f.category()) + ")")]).order_by(f.name().ascending()).limit(2)

Legend: Collection element must have a multiplicity [1]

### `companies/company/concat_two_columns_with_nothing_between`

    f.find_all([f.id_(), (f.name() + f.category())]).order_by(f.id_().ascending())

Legend: Collection element must have a multiplicity [1]

### `orgchart/orgchart/concat_with_a_missing_part_is_missing`

    f.find_all([((f.name() + " reports to ") + f.manager().name())]).order_by(f.id_().ascending())

Legend: Collection element must have a multiplicity [1]

### `orgchart/review/either_of_two_boolean_columns_is_true`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_()], (f.approved() | f.signed_off())).order_by(f.id_().ascending())

Legend: Can't find a match for function 'or(Boolean[0..1],Boolean[0..1])'.

### `companies_missing_category/companies_missing_category/every_kind_of_condition_on_a_missing_value_is_false_as_a_column`

    f.find_all([f.id_(), (f.category().length() > 7).alias("longer"), (f.category().upper() == "FINANCE").alias("function"), f.category().is_in(["Finance"]).alias("in"), f.category().contains("Tech").alias("like"), ~(f.category() == "Finance").alias("not")]).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies/company/filter_comparing_two_expressions`

    f.find_all([f.id_()], (f.name().length() > (f.category().length() + 1))).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `orgchart/orgchart/filter_on_a_function_of_a_related_column`

    f.find_all([f.name()], f.manager().name().upper().eq("ALICE")).order_by(f.id_().ascending())

Legend: Can't find a match for function 'toUpper(String[0..1])'.

### `people_denormalised/person_denormalised/filter_on_a_nested_embedded_property`

    f.find_all([f.first_name()], f.firm().address().name().ends_with("west"))

Legend: Can't find a match for function 'endsWith(String[*],String[1])'.

### `companies/company/filter_on_joined_text`

    f.find_all([f.id_()], (((f.name() + "/") + f.category()) == "Beta Corp/Technology"))

Legend: Collection element must have a multiplicity [1]

### `companies_missing_category/companies_missing_category/greater_than_does_not_match_a_missing_value`

    f.find_all([f.id_()], (f.category().length() > 7)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies_missing_category/companies_missing_category/greater_than_or_equal_does_not_match_a_missing_value`

    f.find_all([f.id_()], (f.category().length() >= 7)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `people_denormalised/person_denormalised/group_by_an_embedded_property`

    f.find_all([f.firm().legal_name(), when(f.address().name().starts_with("1")).then(1).otherwise(0).sum()]).group_by(f.firm().legal_name()).order_by(f.firm().legal_name().ascending())

Legend: Can't find a match for function 'startsWith(String[*],String[1])'.

### `companies/company/if_as_a_filter_without_otherwise_drops_the_rows_where_the_condition_fails`

    f.find_all([f.name()], when(f.category().eq("Finance")).then(True)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'filter(Company[*],LambdaFunction<{Company[1]->Boolean[0..1]}>[1])'.

### `companies_missing_category/companies_missing_category/is_not_in_on_a_function_matches_a_missing_value`

    f.find_all([f.id_()], f.category().upper().is_not_in(["FINANCE"])).order_by(f.id_().ascending())

Legend: Can't find a match for function 'toUpper(String[0..1])'.

### `companies_missing_category/companies_missing_category/less_than_does_not_match_a_missing_value`

    f.find_all([f.id_()], (f.category().length() < 8)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies_missing_category/companies_missing_category/less_than_or_equal_does_not_match_a_missing_value`

    f.find_all([f.id_()], (f.category().length() <= 10)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `finance_numeric/trade_numeric/mod_price_by_10`

    f.find_all(None, "2030-01-01 00:00:00", [f.symbol(), f.price().mod(10)], f.symbol().eq("GOOG"))

Legend: Can't find a match for function 'mod(Float[1],Integer[1])'.

### `companies_scalar/companies_string_scalar/mul_operator`

    f.find_all([(f.name() * 2)], f.id_().eq(2))

Legend: Can't find a match for function 'times(Any[2])'.

### `companies_missing_category/companies_missing_category/not_equal_on_a_function_matches_a_missing_value`

    f.find_all([f.id_()], (f.category().upper() != "FINANCE")).order_by(f.id_().ascending())

Legend: Can't find a match for function 'toUpper(String[0..1])'.

### `companies_missing_category/companies_missing_category/not_equal_on_an_expression_matches_a_missing_value`

    f.find_all([f.id_()], (f.category().length() != 7)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies_missing_category/companies_missing_category/not_over_an_ordering_does_not_match_a_missing_value`

    f.find_all([f.id_()], ~(f.category().length() < 8)).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies_missing_category/companies_missing_category/not_over_an_ordering_of_two_expressions_does_not_match_a_missing_value`

    f.find_all([f.id_()], ~(f.category().length() > f.name().length())).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies_missing_category/companies_missing_category/ordering_two_expressions_does_not_match_a_missing_value`

    f.find_all([f.id_()], (f.category().length() < f.name().length())).order_by(f.id_().ascending())

Legend: Can't find a match for function 'length(String[0..1])'.

### `companies_missing_category/companies_missing_category_window/qcut_and_shift_with_no_order_go_by_the_column`

    f.find_all([f.id_(), f.id_().qcut(2).alias("half"), f.id_().shift(1).alias("id_before"), f.name().shift(1).alias("name_before")]).order_by(f.id_().ascending())

Legend: Can't find a match for function 'over()'.

### `orgchart/orgchart/round_of_an_integer_to_the_tens`

    f.find_all([constant(5).round(-1).alias("five"), constant(15).round(-1).alias("fifteen"), constant(14).round(-1).alias("fourteen"), constant(-5).round(-1).alias("minus_five"), constant(-15).round(-1).alias("minus_fifteen")], f.id_().eq(1))

Legend: Can't find a match for function 'round(Integer[1],Integer[1])'.

### `companies/companies_constant/text_constant_length_and_pieces`

    f.find_all([constant("Hello").length().alias("length"), constant("Hello").left(2).alias("left"), constant("Hello").right(2).alias("right"), constant("ab").repeat(2).alias("repeat"), (constant("ab") * 3).alias("times"), constant("Hello").replace("l", "L").alias("replace"), constant("Hello").substring(1, 3).alias("substring"), constant("Hello")[1:3].alias("slice"), constant("Hello")[::-1].alias("backwards")], f.id_().eq(1))

Legend: Can't find a match for function 'times(Any[2])'.

### `orgchart/orgchart_aggregate/the_earliest_date_of_each_manager_is_after_a_date_written_as_text`

    f.find_all([f.manager().name(), f.start_date().min().alias("first")]).group_by(f.manager().name()).having((f.start_date().min() > "2020-01-01")).order_by(f.manager().name().ascending())

Legend: Can't find a match for function 'greaterThan(StrictDate[0..1],String[1])'.

### `orgchart/login_event/the_earliest_login_of_each_employee_is_before_a_date_written_as_text`

    f.find_all([f.employee().name(), f.logged_in_at().min().alias("first")]).group_by(f.employee().name()).having((f.logged_in_at().min() < "2024-12-31")).order_by(f.employee().name().ascending())

Legend: Can't find a match for function 'lessThan(DateTime[0..1],String[1])'.

### `orgchart/employee_login/the_employees_who_logged_in_during_february_2024`

    f.find_all([f.name()], f.logins().logged_in_at().first_day_of_month().eq(date('2024-02-01'))).order_by(f.id_().ascending())

Legend: Can't find a match for function 'firstDayOfMonth(DateTime[*])'.

### `orgchart/orgchart_aggregate/the_latest_date_of_each_manager_is_at_or_before_a_date_written_as_text`

    f.find_all([f.manager().name(), f.start_date().max().alias("last")]).group_by(f.manager().name()).having((f.start_date().max() <= "2021-03-01")).order_by(f.manager().name().ascending())

Legend: Can't find a match for function 'lessThanEqual(StrictDate[0..1],String[1])'.

### `orgchart/login_event/the_latest_login_of_each_employee_is_at_or_after_a_datetime_written_as_text`

    f.find_all([f.employee().name(), f.logged_in_at().max().alias("last")]).group_by(f.employee().name()).having((f.logged_in_at().max() >= "2025-01-01 00:00:00")).order_by(f.employee().name().ascending())

Legend: Can't find a match for function 'greaterThanEqual(DateTime[0..1],String[1])'.

### `places/places_person/the_same_condition_in_the_query_drops_the_person_with_no_location`

    f.find_all([f.name(), f.locations().place()], f.locations().place().is_in(["Hoboken", "New York"])).order_by(f.name().ascending(), f.locations().place().ascending())

Legend: Can't find a match for function 'in(String[*],String[2])'.

### `finance_numeric/trade_numeric/trigonometric_and_exponential_functions`

    f.find_all(None, "2030-01-01 00:00:00", [f.price().sin(), f.price().cos(), f.price().tan(), f.price().mod(1).asin(), f.price().mod(1).acos(), f.price().atan(), f.price().atan2(2), f.price().exp(), f.price().log()], f.symbol().eq("TSLA"))

Legend: Can't find a match for function 'mod(Float[1],Integer[1])'.

### `orgchart/review/two_boolean_columns_are_both_true`

    f.find_all(None, "2024-06-01 00:00:00", [f.id_()], (f.approved() & f.signed_off())).order_by(f.id_().ascending())

Legend: Can't find a match for function 'and(Boolean[0..1],Boolean[0..1])'.

### `companies_scalar/companies_string_scalar/upper_and_lower_of_non_ascii_letters`

    f.find_all([f.id_(), f.name().upper().alias("upper_name"), f.category().upper().alias("upper_category"), constant("ÀÉÎ Ñ").lower().alias("lower")], f.id_().eq(7))

Legend: Can't find a match for function 'toUpper(String[0..1])'.

## The result has other column names (and its rows, where they can be, are compared too) (28)

### `companies/company/a_limit_then_an_offset_drops_from_the_rows_taken`

    f.find_all([f.id_()]).order_by(f.id_().ascending()).limit(3).offset(1)

Legend: Columns: expected id but Legend gave Id

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/a_limit_then_an_order_by_another_column_orders_the_rows_taken`

    f.find_all([f.id_(), f.name()]).order_by(f.id_().ascending()).limit(3).order_by(f.name().descending())

Legend: Columns: expected id,name but Legend gave Id,Name

Legend: the rows are the rows of the spec (compared by position)

### `orgchart/orgchart_date/a_timedelta_with_microseconds_is_added_to_a_datetime`

    f.find_all([(constant(datetime('2014-12-04T15:22:23')) + interval(1500000))], f.id_().eq(1))

Legend: Columns: expected Add Microseconds 2014-12-04 15:22:23 but Legend gave Expression

Legend: Rows: expected [[2014-12-04T15:22:24.500000]] but Legend gave [[2014-12-04 15:22:24.5]]

### `orgchart/orgchart_date/add_months_to_the_last_day_of_a_month_keeps_the_day`

    f.find_all([constant(date('2021-04-30')).add_months(1)], f.id_().eq(1))

Legend: Columns: expected Add Months 2021-04-30 but Legend gave Add Months Literal(kind='date', value='2021-04-30')

Legend: Rows: expected [[2021-05-30]] but Legend gave [[2021-05-30 00:00:00.0]]

### `orgchart/orgchart_date/add_timedelta_days`

    f.find_all([(f.start_date() + interval(432000000000))], f.id_().eq(1))

Legend: Columns: expected Add Days Start Date but Legend gave Expression

Legend: Rows: expected [[2020-01-05]] but Legend gave [[2020-01-05 00:00:00.0]]

### `orgchart/orgchart_date/add_years_to_the_last_day_of_february_keeps_the_day`

    f.find_all([constant(date('2019-02-28')).add_years(1)], f.id_().eq(1))

Legend: Columns: expected Add Years 2019-02-28 but Legend gave Add Years Literal(kind='date', value='2019-02-28')

Legend: Rows: expected [[2020-02-28]] but Legend gave [[2020-02-28 00:00:00.0]]

### `orgchart/orgchart_aggregate/aggregate_over_a_to_one_association_groups_by_the_plain_columns`

    f.find_all([f.manager().name(), f.id_().count()]).order_by(f.manager().name().ascending())

Legend: Columns: expected Manager Name,Id Count but Legend gave Manager Name,Count Id

Legend: Rows: expected [[, 1], [Alice, 2], [Bob, 1]] but Legend gave [[Alice, 2], [Bob, 1], [, 1]]

### `companies/company/an_offset_then_an_order_by_another_column_orders_the_rows_left`

    f.find_all([f.id_(), f.name()]).order_by(f.id_().ascending()).offset(1).order_by(f.name().descending())

Legend: Columns: expected id,name but Legend gave Id,Name

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_distinct_is_less_than_count_where_values_repeat`

    f.find_all([f.category().count(), f.category().count_distinct()])

Legend: Columns: expected Category Count,Category Count Distinct but Legend gave Count Category,Count Distinct Category

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_distinct_of_the_whole_result`

    f.find_all([f.category().count_distinct()])

Legend: Columns: expected Category Count Distinct but Legend gave Count Distinct Category

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_distinct_per_group`

    f.find_all([f.category(), f.name().count_distinct()]).group_by(f.category()).order_by(f.category().ascending())

Legend: Columns: expected Category,Name Count Distinct but Legend gave Category,Count Distinct Name

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_distinct_with_a_filter`

    f.find_all([f.category().count_distinct()], f.name().starts_with("Acme"))

Legend: Columns: expected Category Count Distinct but Legend gave Count Distinct Category

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_id_attribute`

    f.find_all([f.id_().count()])

Legend: Columns: expected Id Count but Legend gave Count Id

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_name_attribute`

    f.find_all([f.name().count()])

Legend: Columns: expected Name Count but Legend gave Count Name

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_name_ne_technology`

    f.find_all([f.name().count()], f.category().ne("Technology"))

Legend: Columns: expected Name Count but Legend gave Count Name

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/count_name_technology_filter`

    f.find_all([f.name().count()], f.category().eq("Technology"))

Legend: Columns: expected Name Count but Legend gave Count Name

Legend: the rows are the rows of the spec (compared by position)

### `orgchart/orgchart_aggregate/count_of_reports_for_each_employee`

    f.find_all([f.name(), f.employees().id_().count()]).order_by(f.name().ascending())

Legend: Columns: expected Name,Employees Id Count but Legend gave Name,Count Employees Id

Legend: Rows: expected [[Alice, 2], [Bob, 1], [Carol, 0], [Dave, 0]] but Legend gave [[Alice, 0], [Bob, 1], [Carol, 1], [Dave, 1]]

### `orgchart/orgchart_aggregate/explicit_group_by_is_used_as_given`

    f.find_all([f.manager().name(), f.id_().count()]).group_by(f.manager().name()).order_by(f.manager().name().ascending())

Legend: Columns: expected Manager Name,Id Count but Legend gave Manager Name,Count Id

Legend: Rows: expected [[, 1], [Alice, 2], [Bob, 1]] but Legend gave [[Alice, 2], [Bob, 1], [, 1]]

### `finance_numeric/trade_numeric/pow_operator`

    f.find_all(None, "2030-01-01 00:00:00", [f.symbol(), (f.price() ** 2)], f.symbol().eq("TSLA"))

Legend: Columns: expected Symbol,Power Price but Legend gave Symbol,Expression

Legend: the rows are the rows of the spec (compared by position)

### `companies_scalar/companies_string_scalar/slice_negative_start`

    f.find_all([f.name()[-4]], f.id_().eq(2))

Legend: Columns: expected Right Name but Legend gave Substring Name

Legend: Rows: expected [[corp]] but Legend gave [[beta]]

### `companies_scalar/companies_string_scalar/slice_reverse`

    f.find_all([f.name()[::-1]], f.id_().eq(2))

Legend: Columns: expected Reverse Name but Legend gave Substring Name

Legend: the rows are the rows of the spec (compared by position)

### `companies_scalar/companies_string_scalar/slice_stop_only`

    f.find_all([f.name()[:4]], f.id_().eq(2))

Legend: Columns: expected Left Name but Legend gave Substring Name

Legend: Rows: expected [[beta]] but Legend gave [[bet]]

### `companies/company/sort_by_an_aggregate_ascending`

    f.find_all([f.category(), f.id_().count()]).group_by(f.category()).order_by(f.id_().count().ascending(), f.category().descending())

Legend: Columns: expected Category,Id Count but Legend gave Category,Count Id

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/sort_by_an_aggregate_descending_then_a_column`

    f.find_all([f.category(), f.id_().count()]).group_by(f.category()).order_by(f.id_().count().descending(), f.category().ascending())

Legend: Columns: expected Category,Id Count but Legend gave Category,Count Id

Legend: the rows are the rows of the spec (compared by position)

### `orgchart/orgchart_date/sub_timedelta_days`

    f.find_all([(f.start_date() - interval(432000000000))], f.id_().eq(3))

Legend: Columns: expected Subtract Days Start Date but Legend gave Expression

Legend: Rows: expected [[2021-02-24]] but Legend gave [[2021-02-24 00:00:00.0]]

### `orgchart/orgchart_date/subtract_months_takes_the_last_day_of_a_short_month`

    f.find_all([constant(date('2020-03-31')).subtract_months(1)], f.id_().eq(1))

Legend: Columns: expected Subtract Months 2020-03-31 but Legend gave Subtract Months Literal(kind='date', value='2020-03-31')

Legend: Rows: expected [[2020-02-29]] but Legend gave [[2020-02-29 00:00:00.0]]

### `companies/company/sum_of_a_constant_counts_the_rows`

    f.find_all([constant(1).sum()])

Legend: Columns: expected Sum Expression but Legend gave Sum 1

Legend: the rows are the rows of the spec (compared by position)

### `companies/company/the_lowest_three_in_a_descending_order`

    f.find_all([f.id_()]).order_by(f.id_().ascending()).limit(3).order_by(f.id_().descending())

Legend: Columns: expected id but Legend gave Id

Legend: the rows are the rows of the spec (compared by position)

## The spec expects an error: Legend runs the query and gives rows (26)

### `companies/company_error/a_constant_that_is_a_list`

    f.find_all([constant([1]).alias("x")])

Legend: Error: the spec expects the type error "A constant column holds a boolean, number, text, date, datetime or interval" but Legend runs the query and gives 5 rows

### `companies/company_error/a_constant_that_is_infinite_is_refused`

    f.find_all([f.id_(), constant(float('-inf')).alias("x")])

Legend: Error: the spec expects the value error "A number in a query must be finite, not NaN or infinity" but Legend runs the query and gives 5 rows

### `companies/company_error/a_date_given_to_a_class_with_no_milestoning`

    f.find_all("2024-01-02", [f.id_()])

Legend: Error: the spec expects the type error "The columns of a query must be given as a list: dates come first only for a class with milestoning" but Legend runs the query and gives 5 rows

### `places/places_person/a_filter_reading_through_another_navigation_and_a_column_of_the_person_is_refused`

    f.find_all([f.name(), f.locations().filter(lambda each: (each.region().name().eq("East") & (each.visits() > f.id_()))).place()])

Legend: Error: the spec expects the unsupported error "A filter of a step that reads through another step reads only that step and the steps below it, not id" but Legend runs the query and gives 5 rows

### `companies/company_error/a_having_after_a_limit`

    f.find_all([f.category(), f.id_().sum()]).group_by(f.category()).limit(1).having((f.id_().sum() > 1))

Legend: Error: the spec expects the value error "A having applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the having first, or group the rows after them in a separate step" but Legend runs the query and gives 1 rows

### `companies/company_error/a_having_after_an_offset`

    f.find_all([f.category(), f.id_().sum()]).group_by(f.category()).offset(1).having((f.id_().sum() > 1))

Legend: Error: the spec expects the value error "A having applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the having first, or group the rows after them in a separate step" but Legend runs the query and gives 2 rows

### `companies/company_error/a_having_after_an_order`

    f.find_all([f.category(), f.id_().sum()]).group_by(f.category()).order_by(f.category().ascending()).having((f.id_().sum() > 1))

Legend: Error: the spec expects the value error "A having applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the having first, or group the rows after them in a separate step" but Legend runs the query and gives 3 rows

### `companies/company_error/a_having_after_distinct`

    f.find_all([f.category(), f.id_().sum()]).group_by(f.category()).distinct().having((f.id_().sum() > 1))

Legend: Error: the spec expects the value error "A having applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the having first, or group the rows after them in a separate step" but Legend runs the query and gives 3 rows

### `companies/company_error/a_number_that_is_infinite_is_refused`

    f.find_all([(f.id_() + float('inf'))])

Legend: Error: the spec expects the value error "A number in a query must be finite, not NaN or infinity" but Legend runs the query and gives 5 rows

### `companies/company_error/a_number_that_is_not_a_number_is_refused`

    f.find_all([(f.id_() + float('nan'))])

Legend: Error: the spec expects the value error "A number in a query must be finite, not NaN or infinity" but Legend runs the query and gives 5 rows

### `companies/company_error/a_quantile_method_hazen`

    f.find_all([f.id_().quantile(0.5, method="hazen")])

Legend: Error: the spec expects the value error "A quantile method must be "linear" (interpolates between the two values either side) or "inverted_cdf" (a value that is in the data), but "hazen" was given: other methods cannot be written in SQL" but Legend runs the query and gives 1 rows

### `companies/company_error/a_quantile_method_higher`

    f.find_all([f.id_().quantile(0.5, method="higher")])

Legend: Error: the spec expects the value error "A quantile method must be "linear" (interpolates between the two values either side) or "inverted_cdf" (a value that is in the data), but "higher" was given: other methods cannot be written in SQL" but Legend runs the query and gives 1 rows

### `companies/company_error/a_quantile_method_lower`

    f.find_all([f.id_().quantile(0.5, method="lower")])

Legend: Error: the spec expects the value error "A quantile method must be "linear" (interpolates between the two values either side) or "inverted_cdf" (a value that is in the data), but "lower" was given: other methods cannot be written in SQL" but Legend runs the query and gives 1 rows

### `companies/company_error/a_quantile_method_median_unbiased`

    f.find_all([f.id_().quantile(0.5, method="median_unbiased")])

Legend: Error: the spec expects the value error "A quantile method must be "linear" (interpolates between the two values either side) or "inverted_cdf" (a value that is in the data), but "median_unbiased" was given: other methods cannot be written in SQL" but Legend runs the query and gives 1 rows

### `companies/company_error/a_quantile_method_midpoint`

    f.find_all([f.id_().quantile(0.5, method="midpoint")])

Legend: Error: the spec expects the value error "A quantile method must be "linear" (interpolates between the two values either side) or "inverted_cdf" (a value that is in the data), but "midpoint" was given: other methods cannot be written in SQL" but Legend runs the query and gives 1 rows

### `companies/company_error/a_quantile_method_that_is_not_linear_or_inverted_cdf`

    f.find_all([f.id_().quantile(0.5, method="nearest")])

Legend: Error: the spec expects the value error "A quantile method must be "linear" (interpolates between the two values either side) or "inverted_cdf" (a value that is in the data), but "nearest" was given: other methods cannot be written in SQL" but Legend runs the query and gives 1 rows

### `companies/company_error/a_standard_deviation_with_ddof_2`

    f.find_all([f.id_().std(ddof=2)])

Legend: Error: the spec expects the value error "The degrees of freedom adjustment (ddof) must be 0 for a population or 1 for a sample, but 2 was given" but Legend runs the query and gives 1 rows

### `companies/company_error/a_variance_with_ddof_below_0`

    f.find_all([f.id_().var(ddof=-1)])

Legend: Error: the spec expects the value error "The degrees of freedom adjustment (ddof) must be 0 for a population or 1 for a sample, but -1 was given" but Legend runs the query and gives 1 rows

### `companies/company_error/an_aggregate_in_a_group_by`

    f.find_all([f.id_().sum()]).group_by(f.id_().sum())

Legend: Error: the spec expects the value error "A group by must be of columns, not of an aggregate: group by the column, and filter by the aggregate with a having condition" but Legend runs the query and gives 1 rows

### `companies/company_error/is_in_of_no_values`

    f.find_all([f.id_()], f.id_().is_in([]))

Legend: Error: the spec expects the value error "A list of values to test against must have at least one value" but Legend runs the query and gives 0 rows

### `companies/company_error/is_not_in_of_no_values`

    f.find_all([f.id_()], f.id_().is_not_in([]))

Legend: Error: the spec expects the value error "A list of values to test against must have at least one value" but Legend runs the query and gives 5 rows

### `companies/company_error/text_cut_at_a_single_position`

    f.find_all([f.name()[1]])

Legend: Error: the spec expects the type error "Text can be cut only with a range of characters, not a single position" but Legend runs the query and gives 5 rows

### `companies/company_error/text_cut_from_a_negative_start_to_a_stop`

    f.find_all([f.name()[-3:5]])

Legend: Error: the spec expects the value error "Text cannot be cut from -3 to 5: a range needs a start of 0 or more with a stop after it, a start with no stop, a stop of 0 or more with no start, or a negative start with no stop" but Legend runs the query and gives 5 rows

### `companies/company_error/text_cut_to_a_stop_before_the_start`

    f.find_all([f.name()[3:1]])

Legend: Error: the spec expects the value error "Text cannot be cut from 3 to 1: a range needs a start of 0 or more with a stop after it, a start with no stop, a stop of 0 or more with no start, or a negative start with no stop" but Legend runs the query and gives 5 rows

### `companies/company_error/text_cut_to_the_position_it_starts_at`

    f.find_all([f.name()[3:3]])

Legend: Error: the spec expects the value error "Text cannot be cut from 3 to 3: a range needs a start of 0 or more with a stop after it, a start with no stop, a stop of 0 or more with no start, or a negative start with no stop" but Legend runs the query and gives 5 rows

### `companies/company_error/when_with_a_branch_that_is_a_list`

    f.find_all([when((f.id_() > 1)).then([1]).otherwise(2)])

Legend: Error: the spec expects the type error "A branch of a conditional must be a column, an expression or a value, not a list" but Legend runs the query and gives 5 rows

## Not translated

These specs are not run in Legend yet: the query has no Pure spelling in the generator.

- 43: the mapping puts the queries of a class together as sets of a union
- 38: the finder method valid_from
- 33: the query function extend
- 29: the finder method find_for_date_range
- 23: Legend has no equivalent of to_view: it has no views to create and read back
- 16: the finder method embedding
- 14: an aggregate inside an expression that no reduce can say
- 11: the finder method valid_to
- 6: Pure's lag and lead have no fill value for the rows that have no row to read
- 6: a enum node
- 5: Pure's sort has no placement of the missing values (nulls first or last)
- 5: the column function std
- 4: the finder method business_date
- 4: the column function day_of_week_name
- 3: a group_by key that is not a column of the result
- 3: the column function quantile
- 3: the column function percentile
- 3: the column function is_true
- 3: windows beside aggregates
- 2: a cut of text with a step: Pure's substring has none
- 2: the column function add_microseconds
- 2: the function today
- 2: the finder method find_for_processing_range
- 1: the finder method business_from
- 1: the finder method business_thru
- 1: vector search (nearest): Legend has no vector type or distance functions, so it is left with the embedding specs
- 1: a rank with a direction of its own: Legend's window is ordered by its order
- 1: a having on an aggregate that the result does not give
- 1: the property business_date of FinancialMeasure
- 1: min on a when
- 1: std on a when
- 1: the column function var
- 1: count on a when
- 1: the keywords of quantile
- 1: the keywords of std
- 1: the keywords of var
- 1: the keywords of percentile
- 1: the keywords of join
- 1: the query function filter
- 1: the literal Agg(var='r', mapped='$r.price', fn='sum')
- 1: the operator %
- 1: the column function is_false
- 1: the function first_day_of_this_month
- 1: the function now
- 1: the column function date
