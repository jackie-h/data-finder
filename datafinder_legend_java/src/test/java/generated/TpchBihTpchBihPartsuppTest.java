package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/tpch_bih/tpch_bih_partsupp: do not edit.
public class TpchBihTpchBihPartsuppTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("tpch_bih");
    }

    @Test
    public void t_B5_1() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/B5_1.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2010-01-01T00:00:00, %1997-06-01)->filter(x|(($x.supplier.partSupps(%1997-06-01)->filter(e|$e.processing_time == %2010-01-01T00:00:00).part.partKey == 85) && ($x.part.partKey != 85)))->project(~['Part Part Key': x|$x.part.partKey, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->distinct()->sort([ascending(~'Part Part Key'), ascending(~'Validity Time Begin'), ascending(~'Validity Time End'), ascending(~'Sys Time Begin'), ascending(~'Sys Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/B5_1"), true);
    }

    @Test
    public void t_B5_10() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/B5_10.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all()->filter(x|(((((($x.supplier.partSupps.part.partKey == 85) && ($x.part.partKey != 85)) && ($x.supplier.partSupps.validityTimeBegin <= $x.validityTimeEnd)) && ($x.supplier.partSupps.validityTimeEnd >= $x.validityTimeBegin)) && ($x.supplier.partSupps.sysTimeBegin <= $x.sysTimeBegin)) && ($x.sysTimeBegin < $x.supplier.partSupps.sysTimeEnd)))->project(~['Part Part Key': x|$x.part.partKey, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->distinct()->sort([ascending(~'Part Part Key'), ascending(~'Validity Time Begin'), ascending(~'Validity Time End'), ascending(~'Sys Time Begin'), ascending(~'Sys Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/B5_10"), true);
    }

    @Test
    public void t_B5_11() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/B5_11.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all()->filter(x|(((($x.supplier.partSupps.part.partKey == 85) && ($x.part.partKey != 85)) && ($x.supplier.partSupps.sysTimeBegin <= $x.sysTimeBegin)) && ($x.sysTimeBegin < $x.supplier.partSupps.sysTimeEnd)))->project(~['Part Part Key': x|$x.part.partKey, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->distinct()->sort([ascending(~'Part Part Key'), ascending(~'Validity Time Begin'), ascending(~'Validity Time End'), ascending(~'Sys Time Begin'), ascending(~'Sys Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/B5_11"), true);
    }

    @Test
    public void t_B5_2() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/B5_2.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2005-06-01T00:00:00, %1997-06-01)->filter(x|(($x.supplier.partSupps(%1995-06-01)->filter(e|$e.processing_time == %2005-06-01T00:00:00).part.partKey == 85) && ($x.part.partKey != 85)))->project(~['Part Part Key': x|$x.part.partKey, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->distinct()->sort([ascending(~'Part Part Key'), ascending(~'Validity Time Begin'), ascending(~'Validity Time End'), ascending(~'Sys Time Begin'), ascending(~'Sys Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/B5_2"), true);
    }

    @Test
    public void t_B5_3() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/B5_3.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2010-01-01T00:00:00)->filter(x|(((($x.supplier.partSupps.part.partKey == 85) && ($x.part.partKey != 85)) && ($x.supplier.partSupps.validityTimeBegin <= $x.validityTimeEnd)) && ($x.supplier.partSupps.validityTimeEnd >= $x.validityTimeBegin)))->project(~['Part Part Key': x|$x.part.partKey, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->distinct()->sort([ascending(~'Part Part Key'), ascending(~'Validity Time Begin'), ascending(~'Validity Time End'), ascending(~'Sys Time Begin'), ascending(~'Sys Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/B5_3"), true);
    }

    @Test
    public void t_B5_4() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/B5_4.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%1997-06-01)->filter(x|(((($x.supplier.partSupps.part.partKey == 85) && ($x.part.partKey != 85)) && ($x.supplier.partSupps.sysTimeBegin < $x.sysTimeEnd)) && ($x.sysTimeBegin < $x.supplier.partSupps.sysTimeEnd)))->project(~['Part Part Key': x|$x.part.partKey, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->distinct()->sort([ascending(~'Part Part Key'), ascending(~'Validity Time Begin'), ascending(~'Validity Time End'), ascending(~'Sys Time Begin'), ascending(~'Sys Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/B5_4"), true);
    }

    @Test
    public void t_B5_5() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/B5_5.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all()->filter(x|(((((($x.supplier.partSupps.part.partKey == 85) && ($x.part.partKey != 85)) && ($x.supplier.partSupps.validityTimeBegin <= $x.validityTimeEnd)) && ($x.supplier.partSupps.validityTimeEnd >= $x.validityTimeBegin)) && ($x.supplier.partSupps.sysTimeBegin < $x.sysTimeEnd)) && ($x.sysTimeBegin < $x.supplier.partSupps.sysTimeEnd)))->project(~['Part Part Key': x|$x.part.partKey, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->distinct()->sort([ascending(~'Part Part Key'), ascending(~'Validity Time Begin'), ascending(~'Validity Time End'), ascending(~'Sys Time Begin'), ascending(~'Sys Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/B5_5"), true);
    }

    @Test
    public void t_B5_6() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/B5_6.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2010-01-01T00:00:00)->filter(x|(($x.supplier.partSupps.part.partKey == 85) && ($x.part.partKey != 85)))->project(~['Part Part Key': x|$x.part.partKey, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->distinct()->sort([ascending(~'Part Part Key'), ascending(~'Validity Time Begin'), ascending(~'Validity Time End'), ascending(~'Sys Time Begin'), ascending(~'Sys Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/B5_6"), true);
    }

    @Test
    public void t_B5_7() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/B5_7.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2002-06-01T00:00:00)->filter(x|(($x.supplier.partSupps.part.partKey == 85) && ($x.part.partKey != 85)))->project(~['Part Part Key': x|$x.part.partKey, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->distinct()->sort([ascending(~'Part Part Key'), ascending(~'Validity Time Begin'), ascending(~'Validity Time End'), ascending(~'Sys Time Begin'), ascending(~'Sys Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/B5_7"), true);
    }

    @Test
    public void t_B5_8() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/B5_8.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all()->filter(x|(((($x.supplier.partSupps.part.partKey == 85) && ($x.part.partKey != 85)) && ($x.supplier.partSupps.sysTimeBegin < $x.sysTimeEnd)) && ($x.sysTimeBegin < $x.supplier.partSupps.sysTimeEnd)))->project(~['Part Part Key': x|$x.part.partKey, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->distinct()->sort([ascending(~'Part Part Key'), ascending(~'Validity Time Begin'), ascending(~'Validity Time End'), ascending(~'Sys Time Begin'), ascending(~'Sys Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/B5_8"), true);
    }

    @Test
    public void t_B5_9() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/B5_9.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%1997-06-01)->filter(x|(((($x.supplier.partSupps.part.partKey == 85) && ($x.part.partKey != 85)) && ($x.supplier.partSupps.sysTimeBegin <= $x.sysTimeBegin)) && ($x.sysTimeBegin < $x.supplier.partSupps.sysTimeEnd)))->project(~['Part Part Key': x|$x.part.partKey, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->distinct()->sort([ascending(~'Part Part Key'), ascending(~'Validity Time Begin'), ascending(~'Validity Time End'), ascending(~'Sys Time Begin'), ascending(~'Sys Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/B5_9"), true);
    }

    @Test
    public void t_Q11() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/Q11.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2010-01-01T00:00:00, %1992-04-01)->filter(x|($x.supplier.nation.name == 'IRAN'))->project(~[ps_partkey: x|$x.part.partKey, _1: x|($x.supplyCost * $x.availQty)])->groupBy(~[ps_partkey], ~[value: x|$x._1 : y|$y->sum()])->extend(~total: {p, w, r|$r.value} : y|$y->sum())->filter(r|($r.value > ($r.total * 0.1)))->select(~[ps_partkey, value])->sort([descending(~value)])\n}\n", "tpch_bih/tpch_bih_partsupp/Q11"), true);
    }

    @Test
    public void t_Q16() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/Q16.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2010-01-01T00:00:00, %2007-07-01)->filter(x|(((($x.part.brand != 'Brand#45') && !($x.part.type->startsWith('MEDIUM POLISHED'))) && $x.part.size->in([49, 14, 23, 45, 19, 3, 36, 9])) && !($x.supplier.comment->matches('Customer.*Complaints'))))->project(~[p_brand: x|$x.part.brand, p_type: x|$x.part.type, p_size: x|$x.part.size, _3: x|$x.supplier.supplierKey])->groupBy(~[p_brand, p_type, p_size], ~[supplier_cnt: x|$x._3 : y|$y->distinct()->count()])->sort([descending(~supplier_cnt), ascending(~p_brand), ascending(~p_type), ascending(~p_size)])\n}\n", "tpch_bih/tpch_bih_partsupp/Q16"), true);
    }

    @Test
    public void t_Q2() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/Q2.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2010-01-01T00:00:00, %2005-01-01)->filter(x|((($x.part.size == 31) && $x.part.type->endsWith('TIN')) && ($x.supplier.nation.region.name == 'AFRICA')))->project(~[s_acctbal: x|$x.supplier.acctBal, s_name: x|$x.supplier.name, n_name: x|$x.supplier.nation.name, p_partkey: x|$x.part.partKey, p_mfgr: x|$x.part.mfgr, s_address: x|$x.supplier.address, s_phone: x|$x.supplier.phone, s_comment: x|$x.supplier.comment, cost: x|$x.supplyCost])->extend(over(~[p_partkey]), ~cheapest: {p, w, r|$r.cost} : y|$y->min())->filter(r|($r.cost == $r.cheapest))->select(~[s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment])->sort([descending(~s_acctbal), ascending(~n_name), ascending(~s_name), ascending(~p_partkey)])->limit(100)\n}\n", "tpch_bih/tpch_bih_partsupp/Q2"), true);
    }

    @Test
    public void t_Q20() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/Q20.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2010-01-01T00:00:00, %1994-07-01)->filter(x|(($x.part.name->startsWith('forest') && ($x.supplier.nation.name == 'ETHIOPIA')) && ($x.availQty > ($x.lineItems->filter(l|(($l.shipDate >= %1994-01-01) && ($l.shipDate < %1995-01-01))).quantity->sum() * 0.5))))->project(~[s_name: x|$x.supplier.name, s_address: x|$x.supplier.address])->distinct()->sort([ascending(~s_name)])\n}\n", "tpch_bih/tpch_bih_partsupp/Q20"), true);
    }

    @Test
    public void t_R4() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/R4.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all()->project(~[ps_partkey: x|$x.part.partKey, ps_suppkey: x|$x.supplier.supplierKey, _2: x|$x.availQty, _3: x|$x.availQty])->groupBy(~[ps_partkey, ps_suppkey], ~[gmin: x|$x._2 : y|$y->min(), gmax: x|$x._3 : y|$y->max()])->filter(g|($g.gmax != $g.gmin))->join(spec::PartSupp.all()->project(~[min_partkey: x|$x.part.partKey, min_suppkey: x|$x.supplier.supplierKey, min_qty: x|$x.availQty, min_from: x|$x.sysTimeBegin, min_to: x|$x.sysTimeEnd]), JoinKind.INNER, {g, v|((($g.ps_partkey == $v.min_partkey) && ($g.ps_suppkey == $v.min_suppkey)) && ($v.min_qty == $g.gmin))})->join(spec::PartSupp.all()->project(~[max_partkey: x|$x.part.partKey, max_suppkey: x|$x.supplier.supplierKey, max_qty: x|$x.availQty, max_from: x|$x.sysTimeBegin, max_to: x|$x.sysTimeEnd]), JoinKind.INNER, {g, v|((($g.ps_partkey == $v.max_partkey) && ($g.ps_suppkey == $v.max_suppkey)) && ($v.max_qty == $g.gmax))})->extend(~[diff1: r|($r.max_from - $r.min_to)])->extend(~[diff2: r|($r.min_from - $r.max_to)])->extend(~[diff: r|if(($r.diff1 > $r.diff2), |$r.diff1, |$r.diff2)])->groupBy(~[ps_partkey, ps_suppkey], ~[min_diff: r|$r.diff : y|$y->min()])->select(~[min_diff, ps_partkey, ps_suppkey])->sort([ascending(~min_diff), ascending(~ps_partkey), ascending(~ps_suppkey)])->limit(10)\n}\n", "tpch_bih/tpch_bih_partsupp/R4"), true);
    }

    @Test
    public void t_R7() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/R7.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2010-01-01T00:00:00)->filter(x|((($x.supplier.supplierKey == $x.samePart.supplier.supplierKey) && ($x.samePart.validityTimeEnd == $x.validityTimeBegin)) && ($x.supplyCost > ($x.samePart.supplyCost * 1.075))))->project(~['Part Part Key': x|$x.part.partKey, 'Supplier Supplier Key': x|$x.supplier.supplierKey, 'Supply Cost': x|$x.supplyCost, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Samepart Validity Time Begin': x|$x.samePart.validityTimeBegin, 'Samepart Validity Time End': x|$x.samePart.validityTimeEnd, 'Samepart Supply Cost': x|$x.samePart.supplyCost])->sort([ascending(~'Validity Time End'), descending(~'Samepart Validity Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/R7"), true);
    }

    @Test
    public void t_T1() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/T1.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2005-06-01T00:00:00, %1996-06-01)->project(~[_0: x|$x.supplyCost, _1: x|1])->aggregate(~[avg_supplycost: x|$x._0 : y|$y->average(), count: x|$x._1 : y|$y->count()])\n}\n", "tpch_bih/tpch_bih_partsupp/T1"), false);
    }
}
