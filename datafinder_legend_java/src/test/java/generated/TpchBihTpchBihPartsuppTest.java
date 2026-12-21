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
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/B5_1.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2010-01-01T00:00:00, %1997-06-01)->filter(x|(($x.supplier.partSupps->filter(e|$e.business_date == %1997-06-01 && $e.processing_time == %2010-01-01T00:00:00).part.partKey == 85) && ($x.part.partKey != 85)))->project(~['Part Part Key': x|$x.part.partKey, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->distinct()->sort([ascending(~'Part Part Key'), ascending(~'Validity Time Begin'), ascending(~'Validity Time End'), ascending(~'Sys Time Begin'), ascending(~'Sys Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/B5_1"), true);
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
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/B5_2.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2005-06-01T00:00:00, %1997-06-01)->filter(x|(($x.supplier.partSupps->filter(e|$e.business_date == %1995-06-01 && $e.processing_time == %2005-06-01T00:00:00).part.partKey == 85) && ($x.part.partKey != 85)))->project(~['Part Part Key': x|$x.part.partKey, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Sys Time Begin': x|$x.sysTimeBegin, 'Sys Time End': x|$x.sysTimeEnd])->distinct()->sort([ascending(~'Part Part Key'), ascending(~'Validity Time Begin'), ascending(~'Validity Time End'), ascending(~'Sys Time Begin'), ascending(~'Sys Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/B5_2"), true);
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
    @Ignore("over on Agg")
    public void t_Q11() {}

    @Test
    public void t_Q16() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/Q16.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2010-01-01T00:00:00, %2007-07-01)->filter(x|(((($x.part.brand != 'Brand#45') && !($x.part.type->startsWith('MEDIUM POLISHED'))) && $x.part.size->in([49, 14, 23, 45, 19, 3, 36, 9])) && !($x.supplier.comment->matches('Customer.*Complaints'))))->project(~[p_brand: x|$x.part.brand, p_type: x|$x.part.type, p_size: x|$x.part.size, _3: x|$x.supplier.supplierKey])->groupBy(~[p_brand, p_type, p_size], ~[supplier_cnt: x|$x._3 : y|$y->distinct()->count()])->sort([descending(~supplier_cnt), ascending(~p_brand), ascending(~p_type), ascending(~p_size)])\n}\n", "tpch_bih/tpch_bih_partsupp/Q16"), true);
    }

    @Test
    @Ignore("the keywords of over")
    public void t_Q2() {}

    @Test
    public void t_Q20() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/Q20.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2010-01-01T00:00:00, %1994-07-01)->filter(x|(($x.part.name->startsWith('forest') && ($x.supplier.nation.name == 'ETHIOPIA')) && ($x.availQty > ($x.lineItems->filter(l|(($l.shipDate >= %1994-01-01) && ($l.shipDate < %1995-01-01))).quantity->sum() * 0.5))))->project(~[s_name: x|$x.supplier.name, s_address: x|$x.supplier.address])->distinct()->sort([ascending(~s_name)])\n}\n", "tpch_bih/tpch_bih_partsupp/Q20"), true);
    }

    @Test
    @Ignore("a group_by key that is not a column of the result")
    public void t_R4() {}

    @Test
    public void t_R7() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/R7.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2010-01-01T00:00:00)->filter(x|((($x.supplier.supplierKey == $x.samePart.supplier.supplierKey) && ($x.samePart.validityTimeEnd == $x.validityTimeBegin)) && ($x.supplyCost > ($x.samePart.supplyCost * 1.075))))->project(~['Part Part Key': x|$x.part.partKey, 'Supplier Supplier Key': x|$x.supplier.supplierKey, 'Supply Cost': x|$x.supplyCost, 'Validity Time Begin': x|$x.validityTimeBegin, 'Validity Time End': x|$x.validityTimeEnd, 'Samepart Validity Time Begin': x|$x.samePart.validityTimeBegin, 'Samepart Validity Time End': x|$x.samePart.validityTimeEnd, 'Samepart Supply Cost': x|$x.samePart.supplyCost])->sort([ascending(~'Validity Time End'), descending(~'Samepart Validity Time End')])\n}\n", "tpch_bih/tpch_bih_partsupp/R7"), true);
    }

    @Test
    public void t_T1() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_partsupp/T1.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_PartSupp.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::PartSupp.all(%2005-06-01T00:00:00, %1996-06-01)->project(~[_0: x|$x.supplyCost, _1: x|1])->aggregate(~[avg_supplycost: x|$x._0 : y|$y->average(), count: x|$x._1 : y|$y->count()])\n}\n", "tpch_bih/tpch_bih_partsupp/T1"), false);
    }
}
