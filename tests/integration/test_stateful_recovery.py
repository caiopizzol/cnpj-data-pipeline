"""Check committed rows and completion tracking after generated runs and retries."""

from pathlib import Path
from threading import Event

import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, rule, run_state_machine_as_test

from config import Config
from database import Database
from main import main


def test_generated_postgres_recovery(
    empty_db: Database,
    source_server: tuple[str, Event, list[str]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url, offline, downloads = source_server
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    cfg = Config(
        database_url=empty_db.database_url,
        base_url=url,
        share_token="test",
        temp_dir=str(tmp_path / "downloads"),
        download_workers=1,
        retry_attempts=1,
        retry_delay=0,
    )
    archives = ["Cnaes.zip", "Empresas0.zip", "Empresas1.zip"]

    class Recovery(RuleBasedStateMachine):
        def __init__(self) -> None:
            super().__init__()
            self.completed: set[str] = set()
            self.companies: set[str] = set()
            with empty_db.connect().cursor() as cur:
                cur.execute("TRUNCATE processed_files, empresas, cnaes")
            empty_db.connect().commit()

        @rule(force=st.booleans(), fail=st.booleans())
        def load(self, force: bool, fail: bool) -> None:
            downloads.clear()
            args = ["cnpj-pipeline", "--month", "2024-01"]
            if force:
                self.completed.clear()
                args.append("--force")
            monkeypatch.setattr("sys.argv", args)
            pending = [name for name in archives if name not in self.completed]
            interrupted = fail and archives[-1] in pending
            if interrupted:
                offline.set()
                with pytest.raises(SystemExit) as error:
                    main(cfg)
                assert error.value.code == 1
            else:
                offline.clear()
                main(cfg)
            assert downloads == [f"/2024-01/{name}" for name in pending]
            self.completed.update(pending[:-1] if interrupted else pending)
            self.companies.add("00000001")
            if not interrupted:
                self.companies.add("00000002")
            assert empty_db.get_processed_files("2024-01") == self.completed
            with empty_db.connect().cursor() as cur:
                cur.execute("SELECT cnpj_basico FROM empresas ORDER BY cnpj_basico")
                assert cur.fetchall() == [(key,) for key in sorted(self.companies)]
            empty_db.connect().commit()

    run_state_machine_as_test(Recovery, settings=settings(max_examples=8, stateful_step_count=4, deadline=None))
