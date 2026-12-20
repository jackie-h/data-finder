import datetime
import numpy

from calc.calc_protocol import CalcEngineRegistry
from numpy.testing import assert_array_almost_equal

from datafinder import MappingRuntime, Session
from datafinder_duckdb.duckdb_engine import DuckDbEngine
from mappings import generate_mappings
from setup_test_data import setup_duckdb


class TestCalc:

    def setup(self):
        # Run the queries on DuckDB, in the file the test data is made in
        self.session = Session(MappingRuntime("duckdb", "Test Mapping 1", DuckDbEngine("test.db")))

        generate_mappings()
        setup_duckdb()

    def teardown_method(self):
        self.session.close()

    def test_price(self):
        self.setup()
        # TODO - we have to import this first for it to register due to Python's dynamic nature
        # need to do imports to force the load = https://stackoverflow.com/questions/73829483/register-classes-in-different-files-to-a-class-factory
        from calc.simple_price import PositionNPVCalc
        calc = PositionNPVCalc()
        assert len(CalcEngineRegistry.calcs) == 1

        inputs = calc.inputs_spec()

        #Calc run
        from contractualposition_finder import ContractualPositionFinder
        cpf = ContractualPositionFinder()
        input_data = cpf.find_all(datetime.date(2024,1,10),
                                  datetime.datetime.strptime('2020-01-01 09:00:00', '%Y-%m-%d %H:%M:%S'),
                                  inputs).to_numpy()

        output = calc.calculate(input_data)

        assert_array_almost_equal(output, numpy.array([240700.0]), decimal=2)




