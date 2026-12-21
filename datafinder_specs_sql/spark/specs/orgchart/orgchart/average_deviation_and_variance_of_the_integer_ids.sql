SELECT AVG(t0.id) AS `average`, STDDEV_SAMP(t0.id) AS `std`, VARIANCE(t0.id) AS `var`, STDDEV_POP(t0.id) AS `std_population`, VAR_POP(t0.id) AS `var_population` FROM hr.employees AS t0
