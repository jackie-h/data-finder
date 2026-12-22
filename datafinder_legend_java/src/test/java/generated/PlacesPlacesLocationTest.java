package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/places/places_location: do not edit.
public class PlacesPlacesLocationTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("places");
    }

    @Test
    public void t_a_filter_on_a_navigation_to_one_leaves_the_others_without_it() throws Exception {
        LegendHarness.assertRows("places/expected/places_location/a_filter_on_a_navigation_to_one_leaves_the_others_without_it.csv", LegendHarness.run("places/models/places_mapping_Location.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Location.all()->project(~[Id: x|$x.id, 'Person Name': x|$x.person->filter(each|($each.name == 'Ann')).name])->sort([ascending(~Id)])\n}\n", "places/places_location/a_filter_on_a_navigation_to_one_leaves_the_others_without_it"), true, false);
    }
}
