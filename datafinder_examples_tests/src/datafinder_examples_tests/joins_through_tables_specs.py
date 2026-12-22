"""
Test specifications for joins that pass through other tables (joins_through_tables_mapping.md).

A property that is more than one join away from the table of its class is read through the tables on the way, which have no class:

    hr.employees      — id INT, name VARCHAR, street VARCHAR, postcode VARCHAR, department_code VARCHAR
    hr.postcode_areas — postcode VARCHAR, country_code VARCHAR (the country of a postcode; no class)
    hr.countries      — code VARCHAR, name VARCHAR
    hr.assignments    — employee_id INT, project_id INT (links employees to projects, many to many; no class)
    hr.projects       — id INT, name VARCHAR
    hr.departments    — code VARCHAR, cost_centre_code VARCHAR (no class)
    hr.cost_centres   — code VARCHAR, site_code VARCHAR (no class)
    hr.sites          — code VARCHAR, name VARCHAR
    hr.citizenships   — id INT, employee_id INT, country_code VARCHAR, valid_from DATE, valid_to DATE (a row holds from ``valid_from`` up to, but not
                        including, ``valid_to``; 9999-12-31 is the infinity)

The country of an employee's home is two tables away (an embedded address), the projects are two tables away and many (a link table), and the site is
three tables away. Ada, Grace: engineering, in London, assigned to Atlas. Linus: operations, in Helsinki; Beacon. Marie: a postcode with no area, no
department, no project. Ken: no postcode, operations, Atlas. Tim: a postcode in the United Kingdom, a department whose cost centre has no site, no project.
Ada is on Beacon too.

The citizenships are of a milestoned class, so a date given to ``citizenships`` selects the ones held on it (the employees have no dates of their own).
Ada, Grace: one citizenship, held since 2000. Linus: Finland until 2010-01-01, Sweden from it. Marie: Poland since 1990 and, from 2015-01-01, France as
well. Ken: Canada from 2005-01-01 to 2008-01-01 only. Tim: none.
"""
from datafinder_examples_tests.spec import FinderSpec, TestExpectation

JOINS_THROUGH_TABLES_MAPPING = "joins_through_tables_mapping.md"

_NOW = "2024-01-01"
_THEN = "2005-06-01"

def _countries_on(f, date, *where):
    """The names of the employees with the countries of the citizenships held on a date, sorted by both (one navigation, so each citizenship is joined once)."""
    country = f.citizenships(business_date=date).country().name()
    return f.find_all([f.name(), country], *where).order_by(f.name().ascending(), country.ascending())


JOINS_THROUGH_TABLES_EMPLOYEE_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=JOINS_THROUGH_TABLES_MAPPING,
    expectations=[
        TestExpectation(
            name="a_property_of_an_embedded_address_that_reaches_another_table",
            query=lambda f: f.find_all([f.name(), f.home().street(), f.home().country().name()]).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="a_filter_on_a_property_of_the_embedded_address_that_reaches_another_table",
            query=lambda f: f.find_all([f.name()], f.home().country().name().eq("United States")),
        ),
        TestExpectation(
            name="a_filter_on_the_country_of_the_embedded_address_matches_each_employee_with_it",
            query=lambda f: f.find_all([f.name()], f.home().country().name().eq("United Kingdom")).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="a_property_mapped_through_a_link_table",
            query=lambda f: f.find_all([f.name(), f.projects().name()]).order_by(f.name().ascending(), f.projects().name().ascending()),
        ),
        TestExpectation(
            name="a_filter_on_a_property_mapped_through_a_link_table",
            query=lambda f: f.find_all([f.name()], f.projects().name().eq("Atlas")).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="an_employee_with_a_project_exists_once_however_many_projects",
            query=lambda f: f.find_all([f.name()], f.projects().exists()).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="an_employee_with_a_project_of_a_name_exists",
            query=lambda f: f.find_all([f.name()], f.projects(name="Atlas").exists()).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="an_employee_with_no_project_does_not_exist",
            query=lambda f: f.find_all([f.name()], f.projects().not_exists()).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="a_property_mapped_through_three_tables",
            query=lambda f: f.find_all([f.name(), f.site().name()]).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="a_filter_on_a_property_mapped_through_three_tables",
            query=lambda f: f.find_all([f.name()], f.site().name().eq("London")).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="the_paths_of_each_kind_are_read_together",
            query=lambda f: f.find_all([f.name(), f.home().country().name(), f.projects().name(), f.site().name()])
                             .order_by(f.name().ascending(), f.projects().name().ascending()),
        ),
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
