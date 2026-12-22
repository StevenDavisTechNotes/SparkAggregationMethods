"""
The odd/even strategy cuts the rows into fixed-size segments, so a segment boundary can land anywhere in a
student. A student whose rows were cut before the first trimester footer has no major yet and cannot be
summarized; the other (odd or even) segmentation holds that student whole, so the partial one must be dropped.
Each test below places the boundary so that one `student.LastMajor is not None` guard in `aggregate` is what
prevents a crash.
"""

from spark_agg_methods_common_python.challenges.sectional.sectional_test_data_types import (
    ClassLine, LabeledTypedRow, StudentHeader, TrimesterFooter, TrimesterHeader,
)
from src.challenges.sectional.strategies.using_pyspark.sectional_pyspark_rdd_mappart_odd_even import aggregate

# cSpell:ignore footerless


def complete_student_rows(first_index: int, student_id: int) -> list[LabeledTypedRow]:
    return [
        LabeledTypedRow(first_index, StudentHeader(student_id, f"John{student_id}")),
        LabeledTypedRow(first_index + 1, TrimesterHeader("2017-02-01", False)),
        LabeledTypedRow(first_index + 2, ClassLine(0, 3, 4)),
        LabeledTypedRow(first_index + 3, TrimesterFooter(0, 4.0, 3)),
    ]


def footerless_student_rows(first_index: int, student_id: int) -> list[LabeledTypedRow]:
    """A student whose segment ends before the first trimester footer."""
    return complete_student_rows(first_index, student_id)[:3]


class test_boundary_before_first_footer_at_index_gap:
    """Guard in the loop: the next row's index is not contiguous, so the pending student is closed."""

    def test_partial_student_is_dropped_and_next_is_kept(self):
        rows = footerless_student_rows(0, 1) + complete_student_rows(10, 2)
        result = list(aggregate(rows))
        assert [s.StudentId for s in result] == [2]
        assert result[0].SourceLines == 4


class test_boundary_before_first_footer_at_end_of_partition:
    """Guard after the loop: the partition ends while the last student has no footer yet."""

    def test_partial_last_student_is_dropped(self):
        rows = complete_student_rows(0, 1) + footerless_student_rows(4, 2)
        result = list(aggregate(rows))
        assert [s.StudentId for s in result] == [1]

    def test_only_a_partial_student_yields_nothing(self):
        assert list(aggregate(footerless_student_rows(0, 1))) == []

    def test_header_only_student_yields_nothing(self):
        assert list(aggregate([LabeledTypedRow(0, StudentHeader(1, "John1"))])) == []
