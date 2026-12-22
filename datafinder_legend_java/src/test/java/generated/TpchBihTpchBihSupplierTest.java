package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/tpch_bih/tpch_bih_supplier: do not edit.
public class TpchBihTpchBihSupplierTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("tpch_bih");
    }

    @Test
    public void t_Q15() throws Exception {
        LegendHarness.assertRows("tpch_bih/expected/tpch_bih_supplier/Q15.csv", LegendHarness.run("tpch_bih/models/tpch_bih_mapping_Supplier.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Supplier.all(%2010-01-01T00:00:00)->project(~[s_suppkey: x|$x.supplierKey, s_name: x|$x.name, s_address: x|$x.address, s_phone: x|$x.phone, _4: x|($x.lineItems(%1996-01-01)->filter(e|$e.processing_time == %2010-01-01T00:00:00)->filter(l|(($l.shipDate >= %1996-01-01) && ($l.shipDate < %1996-04-01))).extendedPrice * (1 - $x.lineItems(%1996-01-01)->filter(e|$e.processing_time == %2010-01-01T00:00:00)->filter(l|(($l.shipDate >= %1996-01-01) && ($l.shipDate < %1996-04-01))).discount))])->groupBy(~[s_suppkey, s_name, s_address, s_phone], ~[total_revenue: x|$x._4 : y|$y->sum()])->extend(~highest: {p, w, r|$r.total_revenue} : y|$y->max())->filter(r|($r.total_revenue == $r.highest))->select(~[s_suppkey, s_name, s_address, s_phone, total_revenue])->sort([ascending(~s_suppkey)])\n}\n", "tpch_bih/tpch_bih_supplier/Q15"), true, true);
    }
}
