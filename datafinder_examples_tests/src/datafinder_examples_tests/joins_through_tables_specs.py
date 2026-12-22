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

The country of an employee's home is two tables away (an embedded address), the projects are two tables away and many (a link table), and the site is
three tables away. Ada, Grace: engineering, in London, assigned to Atlas. Linus: operations, in Helsinki; Beacon. Marie: a postcode with no area, no
department, no project. Ken: no postcode, operations, Atlas. Tim: a postcode in the United Kingdom, a department whose cost centre has no site, no project.
Ada is on Beacon too.
"""
from datafinder_examples_tests.spec import FinderSpec, TestExpectation

JOINS_THROUGH_TABLES_MAPPING = "joins_through_tables_mapping.md"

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
    ],
)
