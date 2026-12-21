# Where the specs and Legend differ

Written by `tools/differences_report.py` from the last `mvn test`: each spec that is translated runs in Legend (on PostgreSQL in a container), and its columns and rows are compared with the CSV of the spec. A failure is a difference, left as it is: the generator does not work around what Legend refuses.

- passed: 4
- different: 21
- not translated (ignored): 0

## Another error from Legend (21)

### `finance/financial_measure/a_decimal_is_equal_to_a_decimal`

    f.find_for_date_range("2023-01-15", "2023-01-17", "2023-12-01 12:00:00", [f.measure_value()], f.measure_value().eq(decimal('0.10')))

Legend: .allVersionsInRange(%2023-01-15,%2023-01-17) is not supported

### `finance/financial_measure/a_decimal_is_in_a_list_of_decimals`

    f.find_for_date_range("2023-01-15", "2023-01-17", "2023-12-01 12:00:00", [f.measure_value()], f.measure_value().is_in([decimal('0.10'), decimal('0.20')])).order_by(f.measure_value().ascending())

Legend: .allVersionsInRange(%2023-01-15,%2023-01-17) is not supported

### `finance/financial_measure/a_decimal_is_in_a_list_with_a_missing_value_in_the_data`

    f.find_for_date_range("2023-01-18", "2023-01-19", "2023-12-01 12:00:00", [f.measure_value()], f.measure_value().is_in([decimal('2.50'), decimal('-2.50')])).order_by(f.measure_value().ascending())

Legend: .allVersionsInRange(%2023-01-18,%2023-01-19) is not supported

### `finance/financial_measure/a_decimal_is_not_in_a_list_and_matches_a_missing_value`

    f.find_for_date_range("2023-01-18", "2023-01-19", "2023-12-01 12:00:00", [f.measure_value()], f.measure_value().is_not_in([decimal('2.50')])).order_by(f.measure_value().ascending())

Legend: .allVersionsInRange(%2023-01-18,%2023-01-19) is not supported

### `finance/financial_measure/a_missing_decimal_is_filled_and_a_function_of_it_is_missing`

    f.find_for_date_range("2023-01-15", "2023-01-19", "2023-12-01 12:00:00", [f.business_date(), f.measure_value(), f.measure_value().fill_null(0).alias("filled"), f.measure_value().abs().alias("abs")]).order_by(f.business_date().ascending(), f.measure_value().ascending())

Legend: .allVersionsInRange(%2023-01-15,%2023-01-19) is not supported

### `finance/financial_measure_window/a_running_minimum_and_maximum_of_decimals`

    f.find_for_date_range("2023-01-15", "2023-01-17", "2023-12-01 12:00:00", [f.business_date(), f.measure_value(), f.measure_value().min().over(order_by=[f.business_date().ascending()]).alias("smallest"), f.measure_value().max().over(order_by=[f.business_date().ascending()]).alias("largest")]).order_by(f.business_date().ascending(), f.measure_value().ascending())

Legend: .allVersionsInRange(%2023-01-15,%2023-01-17) is not supported

### `finance/financial_measure_window/a_running_sum_of_decimals_gives_rows_that_tie_the_same_sum`

    f.find_for_date_range("2023-01-15", "2023-01-17", "2023-12-01 12:00:00", [f.business_date(), f.measure_value(), f.measure_value().sum().over(order_by=[f.business_date().ascending()]).alias("running")]).order_by(f.business_date().ascending(), f.measure_value().ascending())

Legend: .allVersionsInRange(%2023-01-15,%2023-01-17) is not supported

### `finance/financial_measure_window/a_running_sum_of_decimals_in_each_account_has_no_rounding_error`

    f.find_for_date_range("2023-01-15", "2023-01-17", "2023-12-01 12:00:00", [f.business_date(), f.measure_value(), f.measure_value().sum().over(partition_by=[f.account().name()], order_by=[f.business_date().ascending()]).alias("running")]).order_by(f.business_date().ascending(), f.measure_value().ascending())

Legend: .allVersionsInRange(%2023-01-15,%2023-01-17) is not supported

### `finance/financial_measure/a_sum_of_decimals_has_no_rounding_error`

    f.find_for_date_range("2023-01-16", "2023-01-17", "2023-12-01 12:00:00", [f.measure_value().sum()], (f.measure_value() < decimal('1')))

Legend: .allVersionsInRange(%2023-01-16,%2023-01-17) is not supported

### `finance/financial_measure/abs_ceil_and_floor_of_a_decimal`

    f.find_for_date_range("2023-01-15", "2023-01-19", "2023-12-01 12:00:00", [f.measure_value(), f.measure_value().abs().alias("abs"), f.measure_value().ceil().alias("ceil"), f.measure_value().floor().alias("floor")], (f.measure_value() < 1000)).order_by(f.measure_value().ascending())

Legend: .allVersionsInRange(%2023-01-15,%2023-01-19) is not supported

### `finance/financial_measure/arithmetic_of_a_decimal_with_a_decimal_and_an_integer_is_exact`

    f.find_for_date_range("2023-01-15", "2023-01-19", "2023-12-01 12:00:00", [f.measure_value(), (f.measure_value() + decimal('0.05')).alias("plus"), (f.measure_value() - 1).alias("minus"), (f.measure_value() * decimal('1.1')).alias("times"), (f.measure_value() + f.measure_value()).alias("twice")], f.measure_value().is_not_none()).order_by(f.measure_value().ascending())

Legend: .allVersionsInRange(%2023-01-15,%2023-01-19) is not supported

### `finance/financial_measure/average_of_every_measure`

    f.find_for_date_range("2023-01-15", "2023-01-17", "2023-12-01 12:00:00", [f.measure_value().average()])

Legend: .allVersionsInRange(%2023-01-15,%2023-01-17) is not supported

### `finance/financial_measure/division_of_a_decimal_by_an_integer_and_by_a_decimal`

    f.find_for_date_range("2023-01-15", "2023-01-19", "2023-12-01 12:00:00", [f.measure_value(), (f.measure_value() / 4).alias("quarter"), (f.measure_value() / decimal('0.3')).alias("over_three_tenths")], f.measure_value().is_not_none()).order_by(f.measure_value().ascending())

Legend: .allVersionsInRange(%2023-01-15,%2023-01-19) is not supported

### `finance/financial_measure/measures_largest_first`

    f.find_for_date_range("2023-01-15", "2023-01-17", "2023-12-01 12:00:00", [f.measure_value()]).order_by(f.measure_value().descending())

Legend: .allVersionsInRange(%2023-01-15,%2023-01-17) is not supported

### `finance/financial_measure/mod_of_a_decimal_is_never_negative`

    f.find_for_date_range("2023-01-15", "2023-01-19", "2023-12-01 12:00:00", [f.measure_value(), f.measure_value().mod(2).alias("rest")], f.measure_value().is_not_none()).order_by(f.measure_value().ascending())

Legend: .allVersionsInRange(%2023-01-15,%2023-01-19) is not supported

### `finance/financial_measure/power_square_root_exponential_and_logarithm_of_a_positive_decimal`

    f.find_for_date_range("2023-01-15", "2023-01-19", "2023-12-01 12:00:00", [f.measure_value(), f.measure_value().power(2).alias("squared"), f.measure_value().sqrt().alias("root"), f.measure_value().exp().alias("exp"), f.measure_value().log().alias("log")], (f.measure_value() > 0).and_((f.measure_value() < 1000))).order_by(f.measure_value().ascending())

Legend: .allVersionsInRange(%2023-01-15,%2023-01-19) is not supported

### `finance/financial_measure/quantiles_of_decimals_interpolated_and_nearest`

    f.find_for_date_range("2023-01-15", "2023-01-19", "2023-12-01 12:00:00", [f.measure_value().quantile(0.5).alias("median"), f.measure_value().quantile(0.25).alias("lower_quartile"), f.measure_value().percentile(0.9).alias("p90"), f.measure_value().quantile(0.5, method="inverted_cdf").alias("nearest_median")], (f.measure_value() < 5000))

Legend: .allVersionsInRange(%2023-01-15,%2023-01-19) is not supported

### `finance/financial_measure/round_of_a_decimal_to_places_that_include_ties_and_tens`

    f.find_for_date_range("2023-01-15", "2023-01-19", "2023-12-01 12:00:00", [f.measure_value(), f.measure_value().round().alias("whole"), f.measure_value().round(1).alias("tenths"), f.measure_value().round(-1).alias("tens")], f.measure_value().is_not_none()).order_by(f.measure_value().ascending())

Legend: .allVersionsInRange(%2023-01-15,%2023-01-19) is not supported

### `finance/financial_measure/smallest_and_largest_measure`

    f.find_for_date_range("2023-01-15", "2023-01-17", "2023-12-01 12:00:00", [f.measure_value().min(), f.measure_value().max()])

Legend: .allVersionsInRange(%2023-01-15,%2023-01-17) is not supported

### `finance/financial_measure/standard_deviation_and_variance_of_decimals`

    f.find_for_date_range("2023-01-15", "2023-01-19", "2023-12-01 12:00:00", [f.measure_value().std().alias("std"), f.measure_value().var().alias("var"), f.measure_value().std(ddof=0).alias("std_population"), f.measure_value().var(ddof=0).alias("var_population")], (f.measure_value() < 5000))

Legend: .allVersionsInRange(%2023-01-15,%2023-01-19) is not supported

### `finance/financial_measure/sum_of_every_measure`

    f.find_for_date_range("2023-01-15", "2023-01-17", "2023-12-01 12:00:00", [f.measure_value().sum()])

Legend: .allVersionsInRange(%2023-01-15,%2023-01-17) is not supported

## Not translated

These specs are not run in Legend yet: the query has no Pure spelling in the generator.

