from __future__ import absolute_import
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

from .utils import add_pyspark_path_if_needed, quiet_py4j
from .pathmagic import *
from .testcase import SparkTestingBaseReuse
from . import comparison

import os
import sys
from itertools import chain
import operator
import tempfile
import random
from functools import reduce

from pyspark.context import SparkConf, SparkContext, RDD
from pyspark.sql import SQLContext


class SQLTestCase(SparkTestingBaseReuse):

    """Basic common test case for Spark SQL tests. Provides a
    Spark SQL context as well as some helper methods for comparing
    results."""

    @classmethod
    def setUpClass(cls):
        super(SQLTestCase, cls).setUpClass()

    @classmethod
    def tearDownClass(cls):
        super(SQLTestCase, cls).tearDownClass()

    def getConf(self):
        """Override this to specify any custom configuration."""
        return {"spark.not.real": "42"}

    def setUp(self):
        from pyspark.sql.session import SparkSession
        self.session = SparkSession.builder.config(map=self.getConf()).getOrCreate()
        self.sqlCtx = SQLContext(self.sc, sparkSession=self.session)

    def assertSchemaEqual(self, expected, result, ignoreNullable=False,
                          ignoreColumnOrder=False, ignoreColumnName=False):
        """Assert that two schemas (StructTypes) are equal.

        :param ignoreNullable: ignore nullability, including nested
            containsNull / valueContainsNull.
        :param ignoreColumnOrder: compare top level fields sorted by name.
        :param ignoreColumnName: compare top level fields by position.
        """
        expected_fields = comparison.normalize_schema(
            expected, ignoreNullable, ignoreColumnOrder, ignoreColumnName)
        result_fields = comparison.normalize_schema(
            result, ignoreNullable, ignoreColumnOrder, ignoreColumnName)
        if expected_fields != result_fields:
            self.fail(comparison.describe_schema_differences(
                expected_fields, result_fields))

    @staticmethod
    def _prepareForComparison(df, ignoreColumnOrder, ignoreColumnName):
        from pyspark.sql.functions import col
        quote = comparison.quote
        if ignoreColumnOrder and not ignoreColumnName:
            df = df.select(*[col(quote(c)) for c in sorted(df.columns)])
        if ignoreColumnName:
            df = df.toDF(*[str(i) for i in range(len(df.columns))])
        return df

    @staticmethod
    def _alignColumnTypes(expected, result):
        """Give each pair of columns (by position) a common type.

        Columns that are numeric on both sides are compared as doubles, so
        tolerances still apply and 1 (int), 1.0 (double) and 1.50 (decimal)
        vs 1.5 match. Columns with the same type on both sides are left as
        they are, so tolerances inside arrays, structs and maps still apply.
        Other columns are compared by their string form.
        """
        from pyspark.sql.functions import col, regexp_replace
        from pyspark.sql.types import DecimalType, DoubleType, FloatType, NumericType
        e_fields = expected.schema.fields
        r_fields = result.schema.fields

        def same_type(i):
            return (i < len(e_fields) and i < len(r_fields)
                    and comparison._normalize_type(e_fields[i].dataType, True)
                    == comparison._normalize_type(r_fields[i].dataType, True))

        def both_numeric(i):
            return (i < len(e_fields) and i < len(r_fields)
                    and isinstance(e_fields[i].dataType, NumericType)
                    and isinstance(r_fields[i].dataType, NumericType))

        def strip_zeros(i):
            # When either side of a pair is fractional, drop trailing zeros on
            # both sides so 1.0 (double) and "1.0" or "1" (string) are equal.
            return any(i < len(fields)
                       and isinstance(fields[i].dataType, (FloatType, DoubleType, DecimalType))
                       for fields in (e_fields, r_fields))

        def align(df):
            # Work on positional names, so duplicate column names still resolve.
            fields = df.schema.fields
            df = df.toDF(*["_c%d" % i for i in range(len(fields))])
            columns = []
            for i, field in enumerate(fields):
                c = col("_c%d" % i)
                if same_type(i):
                    pass
                elif both_numeric(i):
                    c = c.cast("double")
                else:
                    c = c.cast("string")
                    if strip_zeros(i):
                        # 1.50 -> 1.5 and 1.0 -> 1, so a decimal and its string
                        # form match.
                        c = regexp_replace(
                            regexp_replace(c, r"(\.[0-9]*[1-9])0+$", "$1"), r"\.0+$", "")
                # Keep the metadata, only the types should be ignored.
                columns.append(c.alias(field.name, metadata=field.metadata))
            return df.select(*columns)

        return align(expected), align(result)

    def assertDataFrameEqual(self, expected, result, tol=0, checkRowOrder=True,
                             rtol=0.0, atol=None, ignoreNullable=False,
                             ignoreColumnOrder=False, ignoreColumnName=False,
                             ignoreColumnType=False, maxErrors=None,
                             showOnlyDiff=False):
        """Assert that two DataFrames contain the same data.

        ``expected`` and ``result`` may be DataFrames or lists of Rows. The
        schemas are only compared when both are DataFrames, and the column
        options only apply to DataFrames. Rows are collected rather than
        compared through ``.rdd``, so DataFrames from a Spark Connect session
        work too (``SQLTestCase`` itself still starts a classic SparkContext).

        :param tol: absolute tolerance for float and Decimal values (alias
            for ``atol``, kept for backwards compatibility).
        :param checkRowOrder: when False rows are compared ignoring order.
        :param rtol: relative tolerance, relative to the expected value. Two
            finite values are equal when
            ``abs(expected - result) <= atol + rtol * abs(expected)``.
            NaN is only equal to NaN, an infinity only to the same infinity.
        :param atol: absolute tolerance, defaults to ``tol``.
        :param ignoreNullable: ignore nullability when comparing schemas.
        :param ignoreColumnOrder: match columns by name instead of position.
        :param ignoreColumnName: match columns by position, ignoring names.
        :param ignoreColumnType: compare columns that are numeric on both
            sides as doubles, and other columns by their string form.
        :param maxErrors: maximum number of differing rows to report
            (defaults to 10).
        :param showOnlyDiff: only show the differing fields of each row.
        """
        if atol is None:
            atol = tol
        if maxErrors is None:
            maxErrors = 10
        if maxErrors < 1:
            raise ValueError("maxErrors must be at least 1, got %r" % (maxErrors,))

        has_list = isinstance(expected, list) or isinstance(result, list)
        if has_list and (ignoreColumnOrder or ignoreColumnName or ignoreColumnType):
            raise ValueError(
                "ignoreColumnOrder, ignoreColumnName and ignoreColumnType need "
                "DataFrames on both sides, not lists of Rows")
        if not has_list:
            expected = self._prepareForComparison(
                expected, ignoreColumnOrder, ignoreColumnName)
            result = self._prepareForComparison(
                result, ignoreColumnOrder, ignoreColumnName)
            if ignoreColumnType:
                expected, result = self._alignColumnTypes(expected, result)
            self.assertSchemaEqual(expected.schema, result.schema,
                                   ignoreNullable=ignoreNullable)

        expected_rows = expected if isinstance(expected, list) else expected.collect()
        result_rows = result if isinstance(result, list) else result.collect()

        if checkRowOrder and len(expected_rows) != len(result_rows):
            self.fail("Length not Equal: expected %d rows, result has %d rows"
                      % (len(expected_rows), len(result_rows)))

        num_unequal, total, diffs = comparison.compare_row_lists(
            expected_rows, result_rows, check_row_order=checkRowOrder,
            rtol=rtol, atol=atol, max_errors=maxErrors)
        if num_unequal:
            unmatched = not checkRowOrder and len(expected_rows) != len(result_rows)
            self.fail("There are some unequal rows\n" + comparison.format_diff(
                diffs, num_unequal, total, show_only_diff=showOnlyDiff,
                rtol=rtol, atol=atol, unmatched=unmatched))
