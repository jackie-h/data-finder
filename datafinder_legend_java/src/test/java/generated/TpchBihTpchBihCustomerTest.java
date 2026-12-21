package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/tpch_bih/tpch_bih_customer: do not edit.
public class TpchBihTpchBihCustomerTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("tpch_bih");
    }

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_K2_app() {}

    @Test
    public void t_K2_sys() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_customer/K2_sys.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Customer.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Customer.all(%2003-01-01)->filter(x|((($x.customerKey == 136) && ($x.sysTimeBegin < %2008-01-01T00:00:00)) && ($x.sysTimeEnd > %2003-01-01T00:00:00)))->project(~['Customer Key': x|$x.customerKey, Name: x|$x.name, Address: x|$x.address, Phone: x|$x.phone, 'Acct Bal': x|$x.acctBal, 'Sys Time Begin': x|$x.sysTimeBegin])->sort([ascending(~'Sys Time Begin')])\n}\n", "tpch_bih/tpch_bih_customer/K2_sys"), true);
    }

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_K3_app() {}

    @Test
    public void t_K3_sys() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_customer/K3_sys.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Customer.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Customer.all(%2003-01-01)->filter(x|((($x.customerKey == 136) && ($x.sysTimeBegin < %2008-01-01T00:00:00)) && ($x.sysTimeEnd > %2003-01-01T00:00:00)))->project(~[_0: x|$x.acctBal])->aggregate(~[min_balance: x|$x._0 : y|$y->min()])\n}\n", "tpch_bih/tpch_bih_customer/K3_sys"), false);
    }

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_K4_app() {}

    @Test
    public void t_K4_sys() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_customer/K4_sys.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Customer.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Customer.all(%2003-01-01)->filter(x|($x.customerKey == 136))->project(~['Customer Key': x|$x.customerKey, Name: x|$x.name, Address: x|$x.address, Phone: x|$x.phone, 'Acct Bal': x|$x.acctBal, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->sort([ascending(~'Sys Time Begin')])->limit(10)\n}\n", "tpch_bih/tpch_bih_customer/K4_sys"), true);
    }

    @Test
    public void t_K5_app() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_customer/K5_app.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Customer.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Customer.all(%2010-01-01T00:00:00)->filter(x|(($x.customerKey == 136) && ($x.visibleTimeEnd <= %2002-07-07)))->project(~[c_custkey: x|$x.customerKey, c_acctbal: x|$x.acctBal, visible_time_begin: x|$x.visibleTimeBegin, end: x|$x.visibleTimeEnd])->extend(~latest: {p, w, r|$r.end} : y|$y->max())->filter(r|($r.end == $r.latest))->select(~[c_custkey, c_acctbal, visible_time_begin])\n}\n", "tpch_bih/tpch_bih_customer/K5_app"), false);
    }

    @Test
    public void t_K5_sys() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_customer/K5_sys.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Customer.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Customer.all(%2003-01-01)->filter(x|(($x.customerKey == 136) && ($x.sysTimeEnd <= %2006-01-01T00:00:00)))->project(~[c_custkey: x|$x.customerKey, c_acctbal: x|$x.acctBal, sys_time_begin: x|$x.sysTimeBegin, end: x|$x.sysTimeEnd])->extend(~latest: {p, w, r|$r.end} : y|$y->max())->filter(r|($r.end == $r.latest))->select(~[c_custkey, c_acctbal, sys_time_begin])\n}\n", "tpch_bih/tpch_bih_customer/K5_sys"), false);
    }

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_K6_app() {}

    @Test
    public void t_K6_sys() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_customer/K6_sys.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Customer.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Customer.all(%2003-01-01)->filter(x|($x.acctBal > 9990))->project(~['Customer Key': x|$x.customerKey, 'Acct Bal': x|$x.acctBal, 'Sys Time Begin': x|$x.sysTimeBegin])->sort([ascending(~'Customer Key'), ascending(~'Acct Bal'), ascending(~'Sys Time Begin')])\n}\n", "tpch_bih/tpch_bih_customer/K6_sys"), true);
    }

    @Test
    public void t_Q10() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_customer/Q10.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Customer.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Customer.all(%2010-01-01T00:00:00, %1994-01-01)->filter(x|((($x.orders.orderDate >= %1993-10-01) && ($x.orders.orderDate < %1994-01-01)) && ($x.orders.lineItems.returnFlag == 'R')))->project(~[c_custkey: x|$x.customerKey, c_name: x|$x.name, _2: x|($x.orders.lineItems.extendedPrice * (1 - $x.orders.lineItems.discount)), c_acctbal: x|$x.acctBal, n_name: x|$x.nation.name, c_address: x|$x.address, c_phone: x|$x.phone, c_comment: x|$x.comment])->groupBy(~[c_custkey, c_name, c_acctbal, n_name, c_address, c_phone, c_comment], ~[revenue: x|$x._2 : y|$y->sum()])->sort([descending(~revenue)])->limit(20)\n}\n", "tpch_bih/tpch_bih_customer/Q10"), true);
    }

    @Test
    public void t_Q13() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_customer/Q13.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Customer.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Customer.all(%2010-01-01T00:00:00, %1995-07-01)->project(~[c_custkey: x|$x.customerKey, _1: x|$x.orders->filter(o|!($o.comment->matches('special.*requests'))).orderKey])->groupBy(~[c_custkey], ~[c_count: x|$x._1 : y|$y->count()])->groupBy(~[c_count], ~[custdist: r|$r.c_custkey : y|$y->count()])->sort([descending(~custdist), descending(~c_count)])\n}\n", "tpch_bih/tpch_bih_customer/Q13"), true);
    }

    @Test
    public void t_Q22() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_customer/Q22.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Customer.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Customer.all(%2010-01-01T00:00:00, %1994-07-01)->filter(x|$x.phone->substring(0, 2)->in(['13', '31', '23', '29', '30', '18', '17']))->project(~[cntrycode: x|$x.phone->substring(0, 2), c_custkey: x|$x.customerKey, c_acctbal: x|$x.acctBal, no_orders: x|$x.orders->isEmpty()])->extend(~[positive_sum: r|if(($r.c_acctbal > 0.0), |$r.c_acctbal, |0.0)])->extend(~[positive_count: r|if(($r.c_acctbal > 0.0), |1, |0)])->extend(~[average: r|($r.positive_sum / $r.positive_count)])->filter(r|(($r.c_acctbal > $r.average) && $r.no_orders))->groupBy(~[cntrycode], ~[numcust: r|$r.c_custkey : y|$y->count(), totacctbal: r|$r.c_acctbal : y|$y->sum()])->sort([ascending(~cntrycode)])\n}\n", "tpch_bih/tpch_bih_customer/Q22"), true);
    }

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_R1_app() {}

    @Test
    public void t_R1_sys() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_customer/R1_sys.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Customer.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Customer.all()->filter(x|($x.nation.name != 'UNITED STATES'))->project(~[prv_custkey: x|$x.customerKey, _1: x|$x.sysTimeEnd])->groupBy(~[prv_custkey], ~[time_until: x|$x._1 : y|$y->max()])->join(spec::Customer.all()->filter(x|($x.nation.name == 'UNITED STATES'))->project(~[now_custkey: x|$x.customerKey, c_name: x|$x.name, _2: x|$x.sysTimeBegin])->groupBy(~[now_custkey, c_name], ~[time_from: x|$x._2 : y|$y->min()]), JoinKind.INNER, {a, b|($a.prv_custkey == $b.now_custkey)})->filter(r|((($r.time_until < %2003-01-01T00:00:00) && ($r.time_from >= %2003-01-01T00:00:00)) && ($r.time_from <= %2006-01-01T00:00:00)))->select(~[c_name])\n}\n", "tpch_bih/tpch_bih_customer/R1_sys"), false);
    }
}
