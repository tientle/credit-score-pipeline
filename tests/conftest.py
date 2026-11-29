"""Shared fixtures: every test works in its own temp folder, never in data/."""

from __future__ import annotations

from pathlib import Path

import pytest

LC_HEADER = "id,loan_amnt,term,int_rate,grade,annual_inc,dti,issue_d,loan_status,fico_range_low"
LC_ROWS = [
    "1,10000, 36 months,13.56%,C,55000,18.2,Dec-2015,Fully Paid,690",
    "2,24000, 60 months,7.89%,A,120000,9.1,Jan-2016,Charged Off,760",
    "3,5000, 36 months,22.35%,E,,31.0,Feb-2016,Current,660",
]
REQUIRED = ["loan_amnt", "term", "int_rate", "grade", "annual_inc", "dti", "issue_d", "loan_status"]


@pytest.fixture
def dirs(tmp_path: Path) -> dict[str, Path]:
    d = {
        "landing": tmp_path / "landing",
        "raw": tmp_path / "raw",
        "metadata": tmp_path / "metadata",
    }
    for p in d.values():
        p.mkdir()
    return d


@pytest.fixture
def lc_csv(dirs) -> Path:
    path = dirs["landing"] / "loans.csv"
    path.write_text("\n".join([LC_HEADER, *LC_ROWS]) + "\n", encoding="utf-8")
    return path


def fred_csv(series_id: str = "UNRATE", date_header: str = "observation_date") -> str:
    return (
        f"{date_header},{series_id}\n"
        "2015-01-01,5.7\n"
        "2015-02-01,5.5\n"
        "2015-03-01,.\n"
        "2015-04-01,5.4\n"
    )