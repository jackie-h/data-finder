package datafinder;

import org.junit.Test;

public class ProbeTest
{
    @Test
    public void probe() throws Exception
    {
        LegendHarness.loadSuite("companies");
        String model = new String(ProbeTest.class.getResourceAsStream("/companies/model.pure").readAllBytes());
        String out = LegendHarness.run(model + "\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Name: x|$x.name])->sort(~Id->ascending())\n}\n");
        System.out.println("LEGEND RESULT:\n" + out);
    }
}
