package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/places/places_person: do not edit.
public class PlacesPlacesPersonTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("places");
    }

    @Test
    public void t_a_filter_of_a_column_or_a_column_of_another_navigation() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/a_filter_of_a_column_or_a_column_of_another_navigation.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations->filter(each|(($each.region.name == 'West') || ($each.visits > 3))).place])->sort([ascending(~Name)])\n}\n", "places/places_person/a_filter_of_a_column_or_a_column_of_another_navigation"), true, false);
    }

    @Test
    public void t_a_filter_of_a_filtered_navigation_holds_both_conditions() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/a_filter_of_a_filtered_navigation_holds_both_conditions.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations->filter(each|$each.place->in(['Hoboken', 'New York']))->filter(each|($each.visits > 3)).place, 'Locations Visits': x|$x.locations->filter(each|$each.place->in(['Hoboken', 'New York']))->filter(each|($each.visits > 3)).visits])->sort([ascending(~Name)])\n}\n", "places/places_person/a_filter_of_a_filtered_navigation_holds_both_conditions"), true, false);
    }

    @Test
    public void t_a_filter_on_a_navigation_below_another() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/a_filter_on_a_navigation_below_another.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations.place, 'Locations Region Name': x|$x.locations.region->filter(each|($each.name == 'East')).name])->sort([ascending(~Name), ascending(~'Locations Place')])\n}\n", "places/places_person/a_filter_on_a_navigation_below_another"), true, false);
    }

    @Test
    public void t_a_filter_on_a_navigation_keeps_every_person() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/a_filter_on_a_navigation_keeps_every_person.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations->filter(each|$each.place->in(['Hoboken', 'New York'])).place, _s0: x|$x.locations->filter(each|$each.place->in(['Hoboken', 'New York'])).place])->sort([ascending(~Name), ascending(~_s0)])->select(~[Name, 'Locations Place'])\n}\n", "places/places_person/a_filter_on_a_navigation_keeps_every_person"), true, false);
    }

    @Test
    public void t_a_filter_reading_through_another_navigation_and_a_column_of_the_person_is_refused() throws Exception {
        LegendHarness.assertError("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations->filter(each|(($each.region.name == 'East') && ($each.visits > $x.id))).place])\n}\n", "unsupported", "A filter of a step that reads through another step reads only that step and the steps below it, not id");
    }

    @Test
    public void t_a_filter_reading_through_another_navigation_beside_a_filter_of_its_own() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/a_filter_reading_through_another_navigation_beside_a_filter_of_its_own.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, east_place: x|$x.locations->filter(each|($each.region.name == 'East')).place, busy_place: x|$x.locations->filter(each|($each.visits > 3)).place, _s0: x|$x.locations->filter(each|($each.region.name == 'East')).place, _s1: x|$x.locations->filter(each|($each.visits > 3)).place])->sort([ascending(~Name), ascending(~_s0), ascending(~_s1)])->select(~[Name, east_place, busy_place])\n}\n", "places/places_person/a_filter_reading_through_another_navigation_beside_a_filter_of_its_own"), true, false);
    }

    @Test
    public void t_a_filter_reading_through_another_navigation_of_given_values() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/a_filter_reading_through_another_navigation_of_given_values.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Visits': x|$x.locations->filter(e|$e.place == 'Boston')->filter(each|($each.region.name == 'East')).visits])->sort([ascending(~Name)])\n}\n", "places/places_person/a_filter_reading_through_another_navigation_of_given_values"), true, false);
    }

    @Test
    public void t_a_filter_whose_condition_reads_through_another_navigation() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/a_filter_whose_condition_reads_through_another_navigation.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations->filter(each|($each.region.name == 'East')).place, _s0: x|$x.locations->filter(each|($each.region.name == 'East')).place])->sort([ascending(~Name), ascending(~_s0)])->select(~[Name, 'Locations Place'])\n}\n", "places/places_person/a_filter_whose_condition_reads_through_another_navigation"), true, false);
    }

    @Test
    public void t_a_filtered_navigation_that_two_columns_read_is_one_join() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/a_filtered_navigation_that_two_columns_read_is_one_join.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations->filter(each|$each.place->in(['Hoboken', 'New York'])).place, 'Locations Visits': x|$x.locations->filter(each|$each.place->in(['Hoboken', 'New York'])).visits, _s0: x|$x.locations->filter(each|$each.place->in(['Hoboken', 'New York'])).place])->sort([ascending(~Name), ascending(~_s0)])->select(~[Name, 'Locations Place', 'Locations Visits'])\n}\n", "places/places_person/a_filtered_navigation_that_two_columns_read_is_one_join"), true, false);
    }

    @Test
    public void t_a_navigation_given_a_number_joins_the_rows_that_have_it() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/a_navigation_given_a_number_joins_the_rows_that_have_it.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations->filter(e|$e.visits == 5).place])->sort([ascending(~Name)])\n}\n", "places/places_person/a_navigation_given_a_number_joins_the_rows_that_have_it"), true, false);
    }

    @Test
    public void t_exists_of_a_filter_reading_through_another_navigation_is_a_person_once() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/exists_of_a_filter_reading_through_another_navigation_is_a_person_once.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->filter(x|$x.locations->filter(each|($each.region.name == 'East'))->isNotEmpty())->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "places/places_person/exists_of_a_filter_reading_through_another_navigation_is_a_person_once"), true, false);
    }

    @Test
    public void t_filters_with_different_conditions_are_different_joins_even_for_the_same_values() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/filters_with_different_conditions_are_different_joins_even_for_the_same_values.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations->filter(each|$each.place->in(['Hoboken', 'New York'])).place, 'Locations Visits': x|$x.locations->filter(each|$each.place->in(['New York', 'Hoboken'])).visits, _s0: x|$x.locations->filter(each|$each.place->in(['Hoboken', 'New York'])).place, _s1: x|$x.locations->filter(each|$each.place->in(['New York', 'Hoboken'])).visits])->sort([ascending(~Name), ascending(~_s0), ascending(~_s1)])->select(~[Name, 'Locations Place', 'Locations Visits'])\n}\n", "places/places_person/filters_with_different_conditions_are_different_joins_even_for_the_same_values"), true, false);
    }

    @Test
    public void t_filters_with_equal_conditions_are_one_join_when_each_is_written_out() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/filters_with_equal_conditions_are_one_join_when_each_is_written_out.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations->filter(each|$each.place->in(['Hoboken', 'New York'])).place, 'Locations Visits': x|$x.locations->filter(each|$each.place->in(['Hoboken', 'New York'])).visits, _s0: x|$x.locations->filter(each|$each.place->in(['Hoboken', 'New York'])).place])->sort([ascending(~Name), ascending(~_s0)])->select(~[Name, 'Locations Place', 'Locations Visits'])\n}\n", "places/places_person/filters_with_equal_conditions_are_one_join_when_each_is_written_out"), true, false);
    }

    @Test
    public void t_the_count_of_a_filter_reading_through_another_navigation_has_a_condition_of_the_groups() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/the_count_of_a_filter_reading_through_another_navigation_has_a_condition_of_the_groups.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, _1: x|$x.locations->filter(each|($each.region.name == 'East')).place])->groupBy(~[Name], ~[in_the_east: x|$x._1 : y|$y->count()])->filter(x|($x.in_the_east > 0))->sort([ascending(~Name)])\n}\n", "places/places_person/the_count_of_a_filter_reading_through_another_navigation_has_a_condition_of_the_groups"), true, false);
    }

    @Test
    public void t_the_navigation_that_a_filter_reads_through_can_be_read_too() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/the_navigation_that_a_filter_reads_through_can_be_read_too.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations->filter(each|($each.region.name == 'East')).place, region: x|$x.locations->filter(each|($each.region.name == 'East')).region.name, _s0: x|$x.locations->filter(each|($each.region.name == 'East')).place])->sort([ascending(~Name), ascending(~_s0)])->select(~[Name, 'Locations Place', region])\n}\n", "places/places_person/the_navigation_that_a_filter_reads_through_can_be_read_too"), true, false);
    }

    @Test
    public void t_the_same_condition_in_the_query_drops_the_person_with_no_location() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/the_same_condition_in_the_query_drops_the_person_with_no_location.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->filter(x|$x.locations.place->in(['Hoboken', 'New York']))->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations.place])->sort([ascending(~Name), ascending(~'Locations Place')])\n}\n", "places/places_person/the_same_condition_in_the_query_drops_the_person_with_no_location"), true, false);
    }

    @Test
    public void t_the_same_condition_with_another_value_is_a_join_of_its_own() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/the_same_condition_with_another_value_is_a_join_of_its_own.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations->filter(each|($each.place == 'New York')).place, 'Locations Visits': x|$x.locations->filter(each|($each.place == 'Boston')).visits])->sort([ascending(~Name)])\n}\n", "places/places_person/the_same_condition_with_another_value_is_a_join_of_its_own"), true, false);
    }

    @Test
    public void t_two_filters_on_one_navigation_are_two_joins() throws Exception {
        LegendHarness.assertRows("places/expected/places_person/two_filters_on_one_navigation_are_two_joins.csv", LegendHarness.run("places/models/places_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Name: x|$x.name, 'Locations Place': x|$x.locations->filter(each|($each.place == 'New York')).place, 'Locations Visits': x|$x.locations->filter(each|$each.place->in(['New York', 'Hoboken'])).visits, _s0: x|$x.locations->filter(each|$each.place->in(['New York', 'Hoboken'])).visits])->sort([ascending(~Name), ascending(~_s0)])->select(~[Name, 'Locations Place', 'Locations Visits'])\n}\n", "places/places_person/two_filters_on_one_navigation_are_two_joins"), true, false);
    }
}
