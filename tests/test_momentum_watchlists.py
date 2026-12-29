from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

from ai_trading_system.domains.publish.channels import momentum_watchlists as mw


def test_lists_select_and_order_by_their_rules() -> None:
    days = pd.bdate_range("2025-01-01", periods=260)
    # 40 steady risers, plus one flat base near its high and one stock far below its high.
    close = pd.DataFrame({f"S{i:02d}": np.linspace(100, 101 + 5 * i, 260) for i in range(40)}, index=days)
    close["BASE"] = 100.0
    close["FALLEN"] = np.r_[np.linspace(100, 300, 200), np.linspace(300, 150, 60)]
    traded = pd.DataFrame(2e7, index=days, columns=close.columns)
    traded["S39"] = 1e5  # illiquid

    lists = mw.build_lists(close, traded, pd.Series({"BASE": "stage_1_basing", "FALLEN": "stage_1_basing"}))

    assert list(lists["buy"]["Symbol"][:3]) == ["S38", "S37", "S36"]
    assert len(lists["buy"]) == mw.BUY_ROWS
    assert not {"S39", "FALLEN"} & set(lists["buy"]["Symbol"])
    assert list(lists["turnaround"]["Symbol"]) == ["BASE"]


def test_run_without_price_data_skips_the_tab(tmp_path: Path) -> None:
    assert mw.run(as_of="2026-01-05", project_root=tmp_path)["skipped"] == "no price data"
