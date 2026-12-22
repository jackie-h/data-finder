package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/embedded/embedded_trade: do not edit.
public class EmbeddedEmbeddedTradeTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("embedded");
    }

    @Test
    public void t_filter_by_embedded_account_name_elides_join() throws Exception {
        LegendHarness.assertRows("embedded/expected/embedded_trade/filter_by_embedded_account_name_elides_join.csv", LegendHarness.run("embedded/models/finance_mapping_embedded_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.account.name == 'Acme Corp'))->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "embedded/embedded_trade/filter_by_embedded_account_name_elides_join"), true, false);
    }

    @Test
    public void t_filter_mixed_with_account_id_display_forces_real_join() throws Exception {
        LegendHarness.assertRows("embedded/expected/embedded_trade/filter_mixed_with_account_id_display_forces_real_join.csv", LegendHarness.run("embedded/models/finance_mapping_embedded_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.account.name == 'Acme Corp'))->project(~[Symbol: x|$x.symbol, 'Account Id': x|$x.account.id])->sort([ascending(~Symbol)])\n}\n", "embedded/embedded_trade/filter_mixed_with_account_id_display_forces_real_join"), true, false);
    }

    @Test
    public void t_filter_on_account_id_with_the_embedded_name_shown_forces_real_join() throws Exception {
        LegendHarness.assertRows("embedded/expected/embedded_trade/filter_on_account_id_with_the_embedded_name_shown_forces_real_join.csv", LegendHarness.run("embedded/models/finance_mapping_embedded_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.account.id == 1))->project(~['Account Name': x|$x.account.name, Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "embedded/embedded_trade/filter_on_account_id_with_the_embedded_name_shown_forces_real_join"), true, false);
    }

    @Test
    public void t_group_by_embedded_account_name_elides_join() throws Exception {
        LegendHarness.assertRows("embedded/expected/embedded_trade/group_by_embedded_account_name_elides_join.csv", LegendHarness.run("embedded/models/finance_mapping_embedded_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~['Account Name': x|$x.account.name, _1: x|1])->groupBy(~['Account Name'], ~[Count: x|$x._1 : y|$y->count()])\n}\n", "embedded/embedded_trade/group_by_embedded_account_name_elides_join"), false, false);
    }

    @Test
    public void t_group_by_mixed_with_account_id_forces_real_join() throws Exception {
        LegendHarness.assertRows("embedded/expected/embedded_trade/group_by_mixed_with_account_id_forces_real_join.csv", LegendHarness.run("embedded/models/finance_mapping_embedded_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~['Account Name': x|$x.account.name, 'Account Id': x|$x.account.id, _2: x|1])->groupBy(~['Account Name', 'Account Id'], ~[Count: x|$x._2 : y|$y->count()])\n}\n", "embedded/embedded_trade/group_by_mixed_with_account_id_forces_real_join"), false, false);
    }

    @Test
    public void t_one_hop_embedded_only_elides_join() throws Exception {
        LegendHarness.assertRows("embedded/expected/embedded_trade/one_hop_embedded_only_elides_join.csv", LegendHarness.run("embedded/models/finance_mapping_embedded_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~['Account Name': x|$x.account.name, Symbol: x|$x.symbol])\n}\n", "embedded/embedded_trade/one_hop_embedded_only_elides_join"), false, false);
    }

    @Test
    public void t_one_hop_mixed_selection_forces_real_join() throws Exception {
        LegendHarness.assertRows("embedded/expected/embedded_trade/one_hop_mixed_selection_forces_real_join.csv", LegendHarness.run("embedded/models/finance_mapping_embedded_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~['Account Name': x|$x.account.name, 'Account Id': x|$x.account.id, Symbol: x|$x.symbol])\n}\n", "embedded/embedded_trade/one_hop_mixed_selection_forces_real_join"), false, false);
    }

    @Test
    public void t_order_by_embedded_account_name_elides_join() throws Exception {
        LegendHarness.assertRows("embedded/expected/embedded_trade/order_by_embedded_account_name_elides_join.csv", LegendHarness.run("embedded/models/finance_mapping_embedded_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])->sort([ascending(~'Account Name')])\n}\n", "embedded/embedded_trade/order_by_embedded_account_name_elides_join"), true, false);
    }

    @Test
    public void t_partition_by_embedded_account_name_elides_join() throws Exception {
        LegendHarness.assertRows("embedded/expected/embedded_trade/partition_by_embedded_account_name_elides_join.csv", LegendHarness.run("embedded/models/finance_mapping_embedded_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol, Price: x|$x.price])->extend(over(~['Account Name'], [ascending(~Price)]), ~Rank: {p, w, r|$p->rank($w, $r)})->sort([ascending(~Price)])\n}\n", "embedded/embedded_trade/partition_by_embedded_account_name_elides_join"), true, false);
    }

    @Test
    public void t_partition_by_mixed_with_account_id_forces_real_join() throws Exception {
        LegendHarness.assertRows("embedded/expected/embedded_trade/partition_by_mixed_with_account_id_forces_real_join.csv", LegendHarness.run("embedded/models/finance_mapping_embedded_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol, 'Account Id': x|$x.account.id])->extend(over(~['Account Name'], [ascending(~Price)]), ~Rank: {p, w, r|$p->rank($w, $r)})->sort([ascending(~Price)])\n}\n", "embedded/embedded_trade/partition_by_mixed_with_account_id_forces_real_join"), true, false);
    }

    @Test
    public void t_partition_by_two_hop_embedded_branch_city_elides_both_joins() throws Exception {
        LegendHarness.assertRows("embedded/expected/embedded_trade/partition_by_two_hop_embedded_branch_city_elides_both_joins.csv", LegendHarness.run("embedded/models/finance_mapping_embedded_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol, Price: x|$x.price])->extend(over(~['Account Branch City'], [ascending(~Price)]), ~Rank: {p, w, r|$p->rank($w, $r)})->sort([ascending(~Price)])\n}\n", "embedded/embedded_trade/partition_by_two_hop_embedded_branch_city_elides_both_joins"), true, false);
    }

    @Test
    public void t_two_hop_embedded_only_elides_both_joins() throws Exception {
        LegendHarness.assertRows("embedded/expected/embedded_trade/two_hop_embedded_only_elides_both_joins.csv", LegendHarness.run("embedded/models/finance_mapping_embedded_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~['Account Branch City': x|$x.account.branch.city, Symbol: x|$x.symbol])\n}\n", "embedded/embedded_trade/two_hop_embedded_only_elides_both_joins"), false, false);
    }

    @Test
    public void t_two_hop_mixed_selection_forces_both_real_joins() throws Exception {
        LegendHarness.assertRows("embedded/expected/embedded_trade/two_hop_mixed_selection_forces_both_real_joins.csv", LegendHarness.run("embedded/models/finance_mapping_embedded_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~['Account Branch City': x|$x.account.branch.city, 'Account Branch Id': x|$x.account.branch.id, Symbol: x|$x.symbol])\n}\n", "embedded/embedded_trade/two_hop_mixed_selection_forces_both_real_joins"), false, false);
    }
}
