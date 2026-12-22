package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/tpch_bih/tpch_bih_order: do not edit.
public class TpchBihTpchBihOrderTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("tpch_bih");
    }

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_K1_app() {}

    @Test
    public void t_K1_sys() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_order/K1_sys.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all(%2002-01-01)->filter(x|($x.orderKey == 6052))->project(~['Order Key': x|$x.orderKey, 'Order Status': x|$x.orderStatus, 'Total Price': x|$x.totalPrice, 'Order Date': x|$x.orderDate, 'Order Priority': x|$x.orderPriority, 'Ship Priority': x|$x.shipPriority, 'Sys Time Begin': x|$x.sysTimeBegin])->sort([ascending(~'Sys Time Begin')])\n}\n", "tpch_bih/tpch_bih_order/K1_sys"), true, true);
    }

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_R2_app() {}

    @Test
    public void t_R2_sys() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_order/R2_sys.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->filter(x|($x.orderStatus == 'O'))->project(~[o_orderkey: x|$x.orderKey, _1: x|$x.sysTimeBegin])->groupBy(~[o_orderkey], ~[order_time: x|$x._1 : y|$y->min()])->join(spec::Order.all()->filter(x|($x.orderStatus == 'F'))->project(~[shipped_orderkey: x|$x.orderKey, _1: x|$x.sysTimeBegin])->groupBy(~[shipped_orderkey], ~[ship_time: x|$x._1 : y|$y->min()]), JoinKind.INNER, {a, b|($a.o_orderkey == $b.shipped_orderkey)})->extend(~[duration: r|dateDiff($r.order_time, $r.ship_time, DurationUnit.SECONDS)])->aggregate(~[avg_seconds: r|$r.duration : y|$y->average()])\n}\n", "tpch_bih/tpch_bih_order/R2_sys"), false, true);
    }

    @Test
    public void t_R3a() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_order/R3a.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->filter(x|(($x.sysTimeBegin < %2006-01-01T00:00:00) && ($x.sysTimeEnd > %2003-01-01T00:00:00)))->project(~[o_begin: x|$x.sysTimeBegin, o_end: x|$x.sysTimeEnd, price: x|$x.totalPrice])->join(spec::Order.all()->filter(x|(($x.sysTimeBegin < %2006-01-01T00:00:00) && ($x.sysTimeEnd > %2003-01-01T00:00:00)))->project(~[max_total: x|$x.sysTimeBegin])->concatenate(spec::Order.all()->filter(x|(($x.sysTimeBegin < %2006-01-01T00:00:00) && ($x.sysTimeEnd > %2003-01-01T00:00:00)))->project(~[max_total: x|$x.sysTimeEnd]))->distinct(), JoinKind.INNER, {o, t|(($o.o_begin <= $t.event_time) && ($t.event_time < $o.o_end))})->groupBy(~[event_time], ~[total: r|$r.o_begin : y|$y->count()])->aggregate(~[max_total: r|$r.total : y|$y->max()])\n}\n", "tpch_bih/tpch_bih_order/R3a"), false, false);
    }

    @Test
    public void t_R3b() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_order/R3b.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->filter(x|((($x.sysTimeBegin < %2006-01-01T00:00:00) && ($x.sysTimeEnd > %2003-01-01T00:00:00)) && ($x.orderStatus == 'O')))->project(~[o_begin: x|$x.sysTimeBegin, o_end: x|$x.sysTimeEnd, price: x|$x.totalPrice])->join(spec::Order.all()->filter(x|(($x.sysTimeBegin < %2006-01-01T00:00:00) && ($x.sysTimeEnd > %2003-01-01T00:00:00)))->project(~[max_total: x|$x.sysTimeBegin])->concatenate(spec::Order.all()->filter(x|(($x.sysTimeBegin < %2006-01-01T00:00:00) && ($x.sysTimeEnd > %2003-01-01T00:00:00)))->project(~[max_total: x|$x.sysTimeEnd]))->distinct(), JoinKind.INNER, {o, t|(($o.o_begin <= $t.event_time) && ($t.event_time < $o.o_end))})->groupBy(~[event_time], ~[total: r|$r.price : y|$y->sum()])->aggregate(~[max_total: r|$r.total : y|$y->max()])\n}\n", "tpch_bih/tpch_bih_order/R3b"), false, true);
    }

    @Test
    public void t_R5() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_order/R5.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->filter(x|((((((($x.sysTimeBegin < %2006-01-01T00:00:00) && ($x.sysTimeEnd > %2003-01-01T00:00:00)) && ($x.orderStatus == 'O')) && ($x.totalPrice > 10)) && ($x.customerVersions.acctBal < 5000)) && ($x.customerVersions.sysTimeBegin < %2006-01-01T00:00:00)) && ($x.customerVersions.sysTimeEnd > %2003-01-01T00:00:00)))->project(~[_0: x|$x.orderKey])->aggregate(~[orders: x|$x._0 : y|$y->distinct()->count()])\n}\n", "tpch_bih/tpch_bih_order/R5"), false, false);
    }

    @Test
    public void t_T2() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_order/T2.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all(%2005-06-01T00:00:00, %1996-06-01)->filter(x|($x.orderStatus == 'O'))->project(~[_0: x|$x.totalPrice, _1: x|1])->aggregate(~[revenue: x|$x._0 : y|$y->sum(), count: x|$x._1 : y|$y->count()])\n}\n", "tpch_bih/tpch_bih_order/T2"), false, true);
    }

    @Test
    public void t_T4_app() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_order/T4_app.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all(%2010-01-01T00:00:00, %1995-06-01)->filter(x|($x.orderStatus == 'O'))->project(~[inc_revenue: x|$x.customer.customerKey, _1: x|$x.totalPrice])->groupBy(~[inc_revenue], ~[o_custkey: x|$x._1 : y|$y->sum()])->join(spec::Order.all(%2010-01-01T00:00:00, %1997-06-01)->filter(x|($x.orderStatus == 'O'))->project(~[inc_revenue: x|$x.customer.customerKey, _1: x|$x.totalPrice])->groupBy(~[inc_revenue], ~[o_custkey: x|$x._1 : y|$y->sum()]), JoinKind.INNER, {a, b|($a.o_custkey == $b.o_custkey2)})->extend(~[inc_revenue: r|($r.revenue2 - $r.revenue1)])->select(~[inc_revenue, o_custkey])->sort([descending(~inc_revenue)])->limit(10)\n}\n", "tpch_bih/tpch_bih_order/T4_app"), true, true);
    }

    @Test
    public void t_T4_sys() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_order/T4_sys.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all(%2006-01-01T00:00:00, %2007-10-01)->filter(x|($x.orderStatus == 'O'))->project(~[inc_revenue: x|$x.customer.customerKey, _1: x|$x.totalPrice])->groupBy(~[inc_revenue], ~[o_custkey: x|$x._1 : y|$y->sum()])->join(spec::Order.all(%2009-01-01T00:00:00, %2007-10-01)->filter(x|($x.orderStatus == 'F'))->project(~[inc_revenue: x|$x.customer.customerKey, _1: x|$x.totalPrice])->groupBy(~[inc_revenue], ~[o_custkey: x|$x._1 : y|$y->sum()]), JoinKind.INNER, {a, b|($a.o_custkey == $b.o_custkey2)})->extend(~[inc_revenue: r|($r.revenue2 - $r.revenue1)])->select(~[inc_revenue, o_custkey])->sort([descending(~inc_revenue)])->limit(10)\n}\n", "tpch_bih/tpch_bih_order/T4_sys"), true, true);
    }

    @Test
    public void t_T6_app() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_order/T6_app.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all(%1996-06-01)->filter(x|($x.orderStatus == 'O'))->project(~['Customer Customer Key': x|$x.customer.customerKey, _1: x|$x.totalPrice])->groupBy(~['Customer Customer Key'], ~[supp_revenue: x|$x._1 : y|$y->average()])->sort([ascending(~'Customer Customer Key')])\n}\n", "tpch_bih/tpch_bih_order/T6_app"), true, true);
    }

    @Test
    public void t_T6_sys() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_order/T6_sys.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all(%2005-06-01T00:00:00)->filter(x|($x.orderStatus == 'O'))->project(~['Customer Customer Key': x|$x.customer.customerKey, _1: x|$x.totalPrice])->groupBy(~['Customer Customer Key'], ~[supp_revenue: x|$x._1 : y|$y->average()])->sort([ascending(~'Customer Customer Key')])\n}\n", "tpch_bih/tpch_bih_order/T6_sys"), true, true);
    }

    @Test
    public void t_T8() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_order/T8.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all(%2005-06-01T00:00:00, %1996-06-01)->filter(x|(($x.receivableTimeBegin <= %1996-06-01) && ($x.receivableTimeEnd >= %1996-06-01)))->project(~[_0: x|1])->aggregate(~[count: x|$x._0 : y|$y->count()])\n}\n", "tpch_bih/tpch_bih_order/T8"), false, false);
    }

    @Test
    public void t_T9() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_order/T9.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all(%2005-06-01T00:00:00)->filter(x|(($x.receivableTimeBegin <= %1996-06-01) && ($x.receivableTimeEnd >= %1996-06-01)))->project(~[_0: x|1])->aggregate(~[count: x|$x._0 : y|$y->count()])\n}\n", "tpch_bih/tpch_bih_order/T9"), false, false);
    }
}
