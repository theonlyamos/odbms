"""`odbms` console: connect to a database and explore it interactively."""
import argparse
import asyncio
import code
from typing import Any, Dict, List, Optional

from . import __version__
from .dbms import DBMS, SUPPORTED
from .model import Model


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog='odbms', description="Interactive console for odbms databases")
    parser.add_argument('dbms', choices=SUPPORTED, help='Database management system to use')
    parser.add_argument('--host', default='localhost', help='Database host')
    parser.add_argument('--port', type=int, help='Database port')
    parser.add_argument('--username', help='Database username')
    parser.add_argument('--password', help='Database password')
    parser.add_argument('--database', help="Database name (file path for sqlite). Default: the MongoDB "
                        "connection string's database, else 'runit'")
    parser.add_argument('-v', '--version', action='version', version=f'%(prog)s {__version__}')
    return parser


def make_namespace(loop: asyncio.AbstractEventLoop) -> Dict[str, Any]:
    """Names available in the console. Coroutines are run with run(...)."""
    return {'DBMS': DBMS, 'db': DBMS.Database, 'Model': Model, 'run': loop.run_until_complete, 'asyncio': asyncio}


def main(argv: Optional[List[str]] = None) -> None:
    args = build_parser().parse_args(argv)
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(DBMS.initialize_async(
            args.dbms, host=args.host, port=args.port, username=args.username,
            password=args.password, database=args.database))
    except Exception as exc:
        loop.close()
        raise SystemExit(f"Could not connect to {args.dbms}: {exc}")
    try:
        import readline  # noqa: F401  (line editing where available)
    except ImportError:
        pass
    where = f"database {args.database!r}" if args.database else "its default database"
    banner = (f"ODBMS console v{__version__} - connected to {args.dbms} {where}\n"
              "`db` is the connection; run coroutines with run(...), e.g. run(db.find('users')).\n"
              "Type exit() or press Ctrl-D to quit.")
    try:
        code.interact(banner=banner, local=make_namespace(loop), exitmsg='Bye.')
    finally:
        loop.run_until_complete(DBMS.disconnect_async())
        loop.close()


if __name__ == '__main__':
    main()
