package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/tpch_bih/tpch_bih_lineitem: do not edit.
public class TpchBihTpchBihLineitemTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("tpch_bih");
    }

    @Test
    public void t_H1() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_lineitem/H1.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_LineItem.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LineItem.all(%2010-01-01T00:00:00, %1998-01-01)->filter(x|($x.shipDate <= %1998-11-01))->project(~[l_returnflag: x|$x.returnFlag, l_linestatus: x|$x.lineStatus, _2: x|$x.quantity, _3: x|$x.extendedPrice, _4: x|($x.extendedPrice * (1 - $x.discount)), _5: x|(($x.extendedPrice * (1 - $x.discount)) * (1 + $x.tax)), _6: x|$x.quantity, _7: x|$x.extendedPrice, _8: x|$x.discount, _9: x|1])->groupBy(~[l_returnflag, l_linestatus], ~[sum_qty: x|$x._2 : y|$y->sum(), sum_base_price: x|$x._3 : y|$y->sum(), sum_disc_price: x|$x._4 : y|$y->sum(), sum_charge: x|$x._5 : y|$y->sum(), avg_qty: x|$x._6 : y|$y->average(), avg_price: x|$x._7 : y|$y->average(), avg_disc: x|$x._8 : y|$y->average(), count_order: x|$x._9 : y|$y->count()])->sort([ascending(~l_returnflag), ascending(~l_linestatus)])\n}\n", "tpch_bih/tpch_bih_lineitem/H1"), true, true);
    }

    @Test
    public void t_Q12() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_lineitem/Q12.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_LineItem.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LineItem.all(%2010-01-01T00:00:00, %1994-04-01)->filter(x|((((($x.shipMode->in(['MAIL', 'SHIP']) && ($x.commitDate < $x.receiptDate)) && ($x.shipDate < $x.commitDate)) && ($x.receiptDate >= %1994-01-01)) && ($x.receiptDate < %1995-01-01)) && $x.order->isNotEmpty()))->project(~[l_shipmode: x|$x.shipMode, _1: x|if((($x.order.orderPriority == '1-URGENT') || ($x.order.orderPriority == '2-HIGH')), |1, |0), _2: x|if((($x.order.orderPriority != '1-URGENT') && ($x.order.orderPriority != '2-HIGH')), |1, |0)])->groupBy(~[l_shipmode], ~[high_line_count: x|$x._1 : y|$y->sum(), low_line_count: x|$x._2 : y|$y->sum()])->sort([ascending(~l_shipmode)])\n}\n", "tpch_bih/tpch_bih_lineitem/Q12"), true, false);
    }

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_Q14() {}

    @Test
    public void t_Q17() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_lineitem/Q17.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_LineItem.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LineItem.all(%2010-01-01T00:00:00, %2009-01-01)->filter(x|(($x.part.brand == 'Brand#32') && ($x.part.container == 'MED PACK')))->project(~[partkey: x|$x.part.partKey, quantity: x|$x.quantity, price: x|$x.extendedPrice])->extend(over(~[partkey]), ~average: {p, w, r|$r.quantity} : y|$y->average())->filter(r|($r.quantity < ($r.average * 0.2)))->aggregate(~[avg_yearly: r|$r.price : y|($y->sum() / 7.0)])\n}\n", "tpch_bih/tpch_bih_lineitem/Q17"), false, false);
    }

    @Test
    public void t_Q18() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_lineitem/Q18.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_LineItem.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LineItem.all(%2010-01-01T00:00:00, %2009-01-01)->project(~[c_name: x|$x.order.customer.name, c_custkey: x|$x.order.customer.customerKey, o_orderkey: x|$x.order.orderKey, o_orderdate: x|$x.order.orderDate, o_totalprice: x|$x.order.totalPrice, _5: x|$x.quantity])->groupBy(~[c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice], ~[sum_quantity: x|$x._5 : y|$y->sum()])->join(spec::LineItem.all(%2010-01-01T00:00:00, %2009-01-01)->project(~[l_orderkey: x|$x.order.orderKey, _1: x|$x.quantity])->groupBy(~[l_orderkey], ~[quantity: x|$x._1 : y|$y->sum()])->filter(r|($r.quantity > 250)), JoinKind.INNER, {r, l|($r.o_orderkey == $l.l_orderkey)})->select(~[c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, sum_quantity])->sort([descending(~o_totalprice), ascending(~o_orderdate)])->limit(100)\n}\n", "tpch_bih/tpch_bih_lineitem/Q18"), true, true);
    }

    @Test
    public void t_Q19() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_lineitem/Q19.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_LineItem.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LineItem.all(%2010-01-01T00:00:00, %1995-09-01)->filter(x|(((((((((($x.part.brand == 'Brand#12') && $x.part.container->in(['SM CASE', 'SM BOX', 'SM PACK', 'SM PKG'])) && ($x.quantity >= 1.0)) && ($x.quantity <= 11.0)) && ($x.part.size >= 1)) && ($x.part.size <= 5)) && $x.shipMode->in(['AIR', 'AIR REG'])) && ($x.shipInstruct == 'DELIVER IN PERSON')) || (((((((($x.part.brand == 'Brand#23') && $x.part.container->in(['MED BAG', 'MED BOX', 'MED PKG', 'MED PACK'])) && ($x.quantity >= 10.0)) && ($x.quantity <= 20.0)) && ($x.part.size >= 1)) && ($x.part.size <= 10)) && $x.shipMode->in(['AIR', 'AIR REG'])) && ($x.shipInstruct == 'DELIVER IN PERSON'))) || (((((((($x.part.brand == 'Brand#34') && $x.part.container->in(['LG CASE', 'LG BOX', 'LG PACK', 'LG PKG'])) && ($x.quantity >= 20.0)) && ($x.quantity <= 30.0)) && ($x.part.size >= 1)) && ($x.part.size <= 15)) && $x.shipMode->in(['AIR', 'AIR REG'])) && ($x.shipInstruct == 'DELIVER IN PERSON'))))->project(~[_0: x|($x.extendedPrice * (1 - $x.discount))])->aggregate(~[revenue: x|$x._0 : y|$y->sum()])\n}\n", "tpch_bih/tpch_bih_lineitem/Q19"), false, false);
    }

    @Test
    public void t_Q21() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_lineitem/Q21.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_LineItem.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LineItem.all(%2010-01-01T00:00:00, %1992-07-01)->filter(x|((($x.order.orderStatus == 'F') && ($x.receiptDate > $x.commitDate)) && ($x.supplier.nation.name == 'PERU')))->project(~[s_name: x|$x.supplier.name, l_orderkey: x|$x.order.orderKey, l_suppkey: x|$x.supplier.supplierKey])->filter(r|(spec::LineItem.all(%2010-01-01T00:00:00, %1992-07-01)->project(~[s_name: x|$x.order.orderKey, numwait: x|$x.supplier.supplierKey])->exists(o|(($o.o_orderkey == $r.l_orderkey) && ($o.o_suppkey != $r.l_suppkey))) && !(spec::LineItem.all(%2010-01-01T00:00:00, %1992-07-01)->filter(x|($x.receiptDate > $x.commitDate))->project(~[s_name: x|$x.order.orderKey, numwait: x|$x.supplier.supplierKey])->exists(o|(($o.o_orderkey == $r.l_orderkey) && ($o.o_suppkey != $r.l_suppkey))))))->groupBy(~[s_name], ~[numwait: r|$r.l_orderkey : y|$y->count()])->sort([descending(~numwait), ascending(~s_name)])->limit(100)\n}\n", "tpch_bih/tpch_bih_lineitem/Q21"), true, false);
    }

    @Test
    public void t_Q3() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_lineitem/Q3.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_LineItem.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LineItem.all(%2010-01-01T00:00:00, %1995-04-01)->filter(x|((($x.order.customer.mktSegment == 'BUILDING') && ($x.order.orderDate < %1995-03-15)) && ($x.shipDate > %1995-03-15)))->project(~[l_orderkey: x|$x.order.orderKey, _1: x|($x.extendedPrice * (1 - $x.discount)), o_orderdate: x|$x.order.orderDate, o_shippriority: x|$x.order.shipPriority])->groupBy(~[l_orderkey, o_orderdate, o_shippriority], ~[revenue: x|$x._1 : y|$y->sum()])->sort([descending(~revenue), ascending(~o_orderdate)])->limit(10)\n}\n", "tpch_bih/tpch_bih_lineitem/Q3"), true, true);
    }

    @Test
    public void t_Q4() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_lineitem/Q4.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_LineItem.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LineItem.all(%2010-01-01T00:00:00, %1993-10-01)->filter(x|((($x.commitDate < $x.receiptDate) && ($x.order.orderDate >= %1993-07-01)) && ($x.order.orderDate < %1993-10-01)))->project(~[o_orderpriority: x|$x.order.orderPriority, _1: x|$x.order.orderKey])->groupBy(~[o_orderpriority], ~[order_count: x|$x._1 : y|$y->distinct()->count()])->sort([ascending(~o_orderpriority)])\n}\n", "tpch_bih/tpch_bih_lineitem/Q4"), true, false);
    }

    @Test
    public void t_Q5() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_lineitem/Q5.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_LineItem.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LineItem.all(%2010-01-01T00:00:00, %1994-07-01)->filter(x|(((($x.order.customer.nation.region.name == 'AMERICA') && ($x.order.orderDate >= %1994-01-01)) && ($x.order.orderDate < %1995-01-01)) && ($x.order.customer.nation.name == $x.supplier.nation.name)))->project(~[n_name: x|$x.order.customer.nation.name, _1: x|($x.extendedPrice * (1 - $x.discount))])->groupBy(~[n_name], ~[revenue: x|$x._1 : y|$y->sum()])->sort([descending(~revenue)])\n}\n", "tpch_bih/tpch_bih_lineitem/Q5"), true, true);
    }

    @Test
    public void t_Q6() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_lineitem/Q6.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_LineItem.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LineItem.all(%2010-01-01T00:00:00, %1994-01-01)->filter(x|((((($x.shipDate >= %1994-01-01) && ($x.shipDate < %1995-01-01)) && ($x.discount >= 0.05)) && ($x.discount <= 0.07)) && ($x.quantity < 24)))->project(~[_0: x|($x.extendedPrice * $x.discount)])->aggregate(~[revenue: x|$x._0 : y|$y->sum()])\n}\n", "tpch_bih/tpch_bih_lineitem/Q6"), false, true);
    }

    @Test
    public void t_Q7() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_lineitem/Q7.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_LineItem.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LineItem.all(%2010-01-01T00:00:00, %1995-10-01)->filter(x|((((($x.supplier.nation.name == 'ARGENTINA') && ($x.order.customer.nation.name == 'PERU')) || (($x.supplier.nation.name == 'PERU') && ($x.order.customer.nation.name == 'ARGENTINA'))) && ($x.shipDate >= %1995-01-01)) && ($x.shipDate <= %1996-12-31)))->project(~[supp_nation: x|$x.supplier.nation.name, cust_nation: x|$x.order.customer.nation.name, l_year: x|$x.shipDate->year(), _3: x|($x.extendedPrice * (1 - $x.discount))])->groupBy(~[supp_nation, cust_nation, l_year], ~[revenue: x|$x._3 : y|$y->sum()])->sort([ascending(~supp_nation), ascending(~cust_nation), ascending(~'Year Ship Date')])\n}\n", "tpch_bih/tpch_bih_lineitem/Q7"), true, true);
    }

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_Q8() {}

    @Test
    public void t_Q9() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_lineitem/Q9.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_LineItem.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LineItem.all(%2010-01-01T00:00:00, %2009-07-01)->filter(x|($x.part.name->contains('green') && $x.partSupp(%2009-07-01)->filter(e|$e.processing_time == %2010-01-01T00:00:00).supplyCost->isNotEmpty()))->project(~[nation: x|$x.supplier.nation.name, o_year: x|$x.order.orderDate->year(), _2: x|(($x.extendedPrice * (1 - $x.discount)) - ($x.partSupp(%2009-07-01)->filter(e|$e.processing_time == %2010-01-01T00:00:00).supplyCost * $x.quantity))])->groupBy(~[nation, o_year], ~[sum_profit: x|$x._2 : y|$y->sum()])->sort([ascending(~nation), descending(~'Year Order Order Date')])\n}\n", "tpch_bih/tpch_bih_lineitem/Q9"), true, true);
    }
}
