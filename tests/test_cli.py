"""The `odbms` console."""
import subprocess
import sys

import pytest

from odbms import __version__
from odbms.cli import build_parser


def run_cli(*args, stdin=''):
    return subprocess.run([sys.executable, '-m', 'odbms.cli', *args], input=stdin, capture_output=True, text=True,
                          timeout=60)


def test_parser():
    args = build_parser().parse_args(['postgresql', '--host', 'db', '--port', '5433', '--username', 'u'])
    assert (args.dbms, args.host, args.port, args.username, args.database) == ('postgresql', 'db', 5433, 'u', 'runit')
    with pytest.raises(SystemExit):
        build_parser().parse_args(['oracle'])


def test_version():
    result = run_cli('--version')
    assert result.returncode == 0 and __version__ in result.stdout


def test_console_runs_queries_on_sqlite(tmp_path):
    db_path = tmp_path / 'cli.db'
    script = "run(db.query('CREATE TABLE t (x INTEGER)'))\nrun(db.insert_one('t', {'x': 41}))\nprint('ROWS', run(db.find('t')))\n"
    result = run_cli('sqlite', '--database', str(db_path), stdin=script)
    assert result.returncode == 0, result.stderr
    assert "ROWS [{'x': 41}]" in result.stdout
    assert 'connected to sqlite' in result.stderr  # code.interact writes its banner to stderr


def test_console_reports_connection_errors():
    result = run_cli('postgresql', '--host', '127.0.0.1', '--port', '1', '--username', 'u', '--password', 'p')
    assert result.returncode != 0 and 'Could not connect to postgresql' in result.stderr
