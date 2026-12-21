"""ClickHouse as sqlglot writes it, with what ClickHouse does another way: a TIMESTAMP is a DateTime64(6) and a DATE a Date32 (sqlglot's DateTime and Date have
no fraction of a second and no dates before 1970), a difference of timestamps is counted in microseconds, an ordered STRING_AGG and a percentile are array
functions, the first and last value of a window are of the first and last row, whether missing or not, and a VECTOR(n) is an Array(Float32)."""
from sqlglot import exp
from sqlglot.dialects.clickhouse import ClickHouse
from sqlglot.generators.clickhouse import ClickHouseGenerator

from datafinder.view_ddl import ViewDdl


_MICROS = {"DAY": 86_400_000_000, "HOUR": 3_600_000_000, "MINUTE": 60_000_000, "SECOND": 1_000_000}
_SECONDS = {"DAY": 86_400, "HOUR": 3_600, "MINUTE": 60, "SECOND": 1}


def _micros(value: exp.Expr) -> exp.Expr:
    """The microseconds since 1970 of a timestamp."""
    return exp.func("toUnixTimestamp64Micro", exp.cast(value.copy(), "timestamp"))


def _difference(expression: exp.Expr) -> exp.Expr | None:
    """The microseconds from b to a, for ``(a - b)`` (ClickHouse has no interval between two timestamps to take the parts of)."""
    inner = expression.this if isinstance(expression, exp.Paren) else expression
    if isinstance(inner, exp.Sub):
        return exp.Paren(this=exp.Sub(this=_micros(inner.this), expression=_micros(inner.expression)))
    return None


def _is_difference(node: exp.Expr) -> bool:
    return isinstance(node.this if isinstance(node, exp.Paren) else node, exp.Sub)


def _distance(generator: ClickHouseGenerator, function: str, e: exp.Func) -> str:
    """The distance as a double, and missing for a missing vector: an Array cannot be NULL in ClickHouse, so a missing vector is the empty array. Both are
    resized to the longer, as ClickHouse does not take the distance of arrays of two sizes and may work out the distance before it knows it is not needed."""
    a, b = generator.sql(e.this), generator.sql(e.expression)
    size = f"greatest(length({a}), length({b}))"
    return f"if(empty({a}) OR empty({b}), NULL, CAST({function}(arrayResize({a}, {size}), arrayResize({b}, {size})) AS Nullable(Float64)))"


def _sample(generator, function: str, expression: exp.Expr) -> str:
    """The deviation or variance of a sample of fewer than two values is missing in SQL, and ClickHouse gives NaN."""
    value = f"{function}({generator.sql(expression, 'this')})"
    return f"if(isNaN({value}), NULL, {value})"


class ClickHouseViewDdl(ViewDdl):
    def quote(self, identifier):
        return "`" + identifier.replace("`", "\\`") + "`"

    def literal(self, text):
        return super().literal(text.replace("\\", "\\\\"))  # a backslash escapes in a ClickHouse string

    def schema(self, schema):
        return [f"CREATE DATABASE IF NOT EXISTS {self.quote(schema)}"]

    def comments(self, name, comments):
        # ClickHouse comments a view's column with ALTER, there is no COMMENT ON
        return [f"ALTER TABLE {name} MODIFY COLUMN {self.quote(column)} COMMENT {self.literal(text)}" for column, text in comments.items()]


class ClickHouseDialect(ClickHouse):
    VIEW_DDL = ClickHouseViewDdl

    class Generator(ClickHouseGenerator):
        TYPE_MAPPING = {**ClickHouseGenerator.TYPE_MAPPING, exp.DType.TIMESTAMP: "DateTime64(6)", exp.DType.DATE: "Date32", exp.DType.VECTOR: "Array(Float32)"}
        TRANSFORMS = {**ClickHouseGenerator.TRANSFORMS, exp.DotProduct: lambda self, e: _distance(self, "dotProduct", e),
                      exp.CosineDistance: lambda self, e: _distance(self, "cosineDistance", e),
                      exp.EuclideanDistance: lambda self, e: _distance(self, "L2Distance", e),
                      # ClickHouse's first_value and last_value skip a missing value, where every other database takes the value of the first or last row, missing or not
                      exp.FirstValue: lambda self, e: f"first_value({self.sql(e, 'this')}) RESPECT NULLS",
                      exp.LastValue: lambda self, e: f"last_value({self.sql(e, 'this')}) RESPECT NULLS",
                      exp.StddevSamp: lambda self, e: _sample(self, "stddevSamp", e), exp.Variance: lambda self, e: _sample(self, "varSamp", e),
                      # ClickHouse reads a string as bytes: these have a UTF8 form that reads it as characters, so that a character of more than one byte
                      # (é, ñ) is one, as it is in the other databases and in Python. (Its upper and lower change the letters of ASCII only, and have no UTF8 form.)
                      exp.Reverse: lambda self, e: self.func("reverseUTF8", e.this),
                      exp.Left: lambda self, e: self.func("leftUTF8", e.this, e.expression), exp.Right: lambda self, e: self.func("rightUTF8", e.this, e.expression),
                      exp.Substring: lambda self, e: self.func("substringUTF8", e.this, e.args.get("start"), e.args.get("length"))}

        def datatype_sql(self, expression: exp.DataType) -> str:
            if expression.is_type(exp.DType.VECTOR):  # a ``VECTOR(n)`` is an array of floats: the size is not a type argument
                return "Array(Float32)"
            return super().datatype_sql(expression)

        def extract_sql(self, expression: exp.Extract) -> str:
            field, difference = expression.name.upper(), _difference(expression.expression)
            if difference is not None and field == "DAY":  # the whole days of the interval, which count toward zero
                return self.sql(exp.func("toInt64", exp.func("trunc", exp.Div(this=difference, expression=exp.Literal.number(_MICROS["DAY"]), typed=False))))
            if difference is not None and field == "EPOCH":
                return self.sql(exp.Paren(this=exp.Div(this=difference, expression=exp.Literal.number(1_000_000), typed=False)))
            return super().extract_sql(expression)

        def interval_sql(self, expression: exp.Interval) -> str:
            unit = expression.text("unit").upper()
            number = expression.this
            if isinstance(number, exp.Literal) and number.is_string and unit == "SECOND" and "." in number.name:  # a fraction of a second, in microseconds
                return f"INTERVAL {round(float(number.name) * 1_000_000)} MICROSECOND"
            return super().interval_sql(expression)

        def _compared_difference(self, expression: exp.Binary, op: str) -> str:
            # a difference of timestamps is a number of seconds in ClickHouse, which a number is compared with: an interval literal is the seconds it is
            left, right = expression.this, expression.expression
            for node in (left, right):
                if isinstance(node, exp.Interval) and isinstance(node.this, exp.Literal) and node.text("unit").upper() in _SECONDS \
                        and _is_difference(right if node is left else left):
                    seconds = float(node.this.name) * _SECONDS[node.text("unit").upper()]
                    literal = exp.Literal.number(int(seconds) if seconds == int(seconds) else seconds)
                    return self.binary(type(expression)(this=literal if node is left else left.copy(), expression=literal if node is right else right.copy()), op)
            return self.binary(expression, op)

        def gt_sql(self, expression: exp.GT) -> str:
            return self._compared_difference(expression, ">")

        def gte_sql(self, expression: exp.GTE) -> str:
            return self._compared_difference(expression, ">=")

        def lt_sql(self, expression: exp.LT) -> str:
            return self._compared_difference(expression, "<")

        def lte_sql(self, expression: exp.LTE) -> str:
            return self._compared_difference(expression, "<=")

        def groupconcat_sql(self, expression: exp.GroupConcat) -> str:
            order = expression.this
            if not isinstance(order, exp.Order):
                return super().groupconcat_sql(expression)
            # ClickHouse has no ORDER BY in an aggregate: the (value, keys) are gathered, sorted by the keys and joined
            keys = [ordered.this for ordered in order.expressions]
            descending = {bool(ordered.args.get("desc")) for ordered in order.expressions}
            if len(descending) > 1:
                raise ValueError("ClickHouse sorts an aggregate in one direction: a STRING_AGG ordered both ascending and descending cannot be written")
            pairs = exp.func("groupArray", exp.Tuple(expressions=[order.this.copy(), *[key.copy() for key in keys]]))
            sorter = "arrayReverseSort" if descending == {True} else "arraySort"
            lambda_ = exp.Lambda(this=exp.Tuple(expressions=[exp.Dot(this=exp.to_identifier("t"), expression=exp.Literal.number(i + 2)) for i in range(len(keys))])
                                 if len(keys) > 1 else exp.Dot(this=exp.to_identifier("t"), expression=exp.Literal.number(2)), expressions=[exp.to_identifier("t")])
            sorted_ = exp.Anonymous(this=sorter, expressions=[lambda_, pairs])
            values = exp.func("arrayMap", exp.Lambda(this=exp.Dot(this=exp.to_identifier("t"), expression=exp.Literal.number(1)), expressions=[exp.to_identifier("t")]), sorted_)
            return self.func("arrayStringConcat", values, expression.args.get("separator") or exp.Literal.string(""))

        def withingroup_sql(self, expression: exp.WithinGroup) -> str:
            function, order = expression.this, expression.expression
            if isinstance(function, (exp.PercentileCont, exp.PercentileDisc)) and isinstance(order, exp.Order):
                value = order.expressions[0].this
                if isinstance(function, exp.PercentileCont):  # interpolates between the values: ClickHouse's inclusive quantile
                    level = f"1 - {self.sql(function.this)}" if order.expressions[0].args.get("desc") else self.sql(function.this)  # from the largest: the level from the other end
                    return f"quantileExactInclusive({level})({self.sql(value)})"
                # a value that is there: the first whose share of the values reaches the level
                sort = "arrayReverseSort" if order.expressions[0].args.get("desc") else "arraySort"
                values = f"{sort}(groupArray({self.sql(value)}))"
                return f"arrayElement({values}, toUInt64(greatest(ceil({self.sql(function.this)} * length({values})), 1)))"
            return super().withingroup_sql(expression)

        def cumedist_sql(self, expression: exp.CumeDist) -> str:
            return "cume_dist()"


