"""Tests of iso_dates.py: what is read as a date or a datetime. Its use in a comparison is specced (orgchart_date, login_event and the error specs)."""
import datetime

import pytest

from model.iso_dates import parse_date, parse_datetime


def test_a_date_is_year_month_day():
    assert parse_date("2024-02-29") == datetime.date(2024, 2, 29)


def test_a_datetime_has_a_space_or_a_t_and_a_fraction_of_up_to_six_digits():
    assert parse_datetime("2024-01-15 10:30:00") == datetime.datetime(2024, 1, 15, 10, 30)
    assert parse_datetime("2024-01-15T10:30:00") == datetime.datetime(2024, 1, 15, 10, 30)
    assert parse_datetime("2024-01-15 10:30:00.5") == datetime.datetime(2024, 1, 15, 10, 30, 0, 500000)
    assert parse_datetime("2024-01-15 10:30:00.000005") == datetime.datetime(2024, 1, 15, 10, 30, 0, 5)


def test_a_date_as_a_datetime_is_midnight():
    assert parse_datetime("2024-01-15") == datetime.datetime(2024, 1, 15)


@pytest.mark.parametrize("text", ["2024-1-5", "20240115", "2024-W03-1", "15/01/2024", " 2024-01-15", "2024-01-15\n", "２０２４-01-15"])
def test_a_date_that_is_not_iso_is_refused(text):
    with pytest.raises(ValueError):
        parse_date(text)
