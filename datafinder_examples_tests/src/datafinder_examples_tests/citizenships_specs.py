"""
Test specifications for a milestoned class that an association reaches (citizenships_mapping.md).

An employee holds a citizenship for a range of dates, and each citizenship is a row of a table of its own, so the class is milestoned
and a date given to ``citizenships`` selects the ones held on it:

    hr.employees    — id INT, name VARCHAR
    hr.citizenships — id INT, employee_id INT, country_code VARCHAR, valid_from DATE, valid_to DATE (a row holds from ``valid_from`` up to,
                      but not including, ``valid_to``; 9999-12-31 is the infinity)
    hr.countries    — code VARCHAR, name VARCHAR

Ada, Grace: one citizenship, held since 2000. Linus: Finland until 2010-01-01, Sweden from it. Marie: Poland since 1990 and, from 2015-01-01, France as
well. Ken: Canada from 2005-01-01 to 2008-01-01 only. Tim: none.

The employees have no milestoning, so a query of them has no dates: a date is given to the property that reaches the citizenships.
"""
from datafinder_examples_tests.spec import FinderSpec, TestExpectation

CITIZENSHIPS_MAPPING = "citizenships_mapping.md"

_NOW = "2024-01-01"
_THEN = "2005-06-01"

def _countries_on(f, date, *where):
    """The names of the employees with the countries of the citizenships held on a date, sorted by both (one navigation, so each citizenship is joined once)."""
    country = f.citizenships(business_date=date).country().name()
    return f.find_all([f.name(), country], *where).order_by(f.name().ascending(), country.ascending())


CITIZENSHIPS_EMPLOYEE_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=CITIZENSHIPS_MAPPING,
    expectations=[
        TestExpectation(
            name="the_countries_of_the_citizenships_held_on_a_date",
            query=lambda f: _countries_on(f, _NOW),
        ),
        TestExpectation(
            name="an_earlier_date_reads_the_earlier_citizenships",
            query=lambda f: _countries_on(f, _THEN),
        ),
        TestExpectation(
            name="the_end_date_of_a_citizenship_is_not_in_its_range",
            query=lambda f: _countries_on(f, "2010-01-01", f.name().eq("Linus")),
        ),
        TestExpectation(
            name="the_start_date_of_a_citizenship_is_in_its_range",
            query=lambda f: _countries_on(f, "2015-01-01", f.name().eq("Marie")),
        ),
        TestExpectation(
            name="a_date_before_every_citizenship_reads_no_country",
            query=lambda f: _countries_on(f, "1980-01-01"),
        ),
        TestExpectation(
            name="a_filter_on_the_country_of_a_citizenship_held_on_a_date",
            query=lambda f: f.find_all([f.name()], f.citizenships(business_date=_NOW).country().name().eq("Sweden")),
        ),
        TestExpectation(
            name="a_filter_on_the_country_of_a_citizenship_held_on_an_earlier_date",
            query=lambda f: f.find_all([f.name()], f.citizenships(business_date=_THEN).country().name().eq("Finland")),
        ),
        TestExpectation(
            name="without_a_date_every_citizenship_is_read",
            query=lambda f: _countries_on(f, None, f.name().eq("Linus")),
        ),
    ],
)
