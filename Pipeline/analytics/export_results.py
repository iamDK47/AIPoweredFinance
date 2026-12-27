"""Export only analytics tables as a compressed, psql-compatible Neon import."""
import gzip
import argparse
from pathlib import Path

from hourly_backfill import connect, RESULTS


def export(path):
    conn = connect(RESULTS)
    try:
        conn.set_session(readonly=True, isolation_level='REPEATABLE READ')
        with conn.cursor() as cur, gzip.open(path, 'wt', encoding='utf-8', newline='\n') as out:
            out.write('BEGIN;\nSET client_encoding = \'UTF8\';\n')
            for table in ('asset_metrics', 'pair_metrics'):
                cur.execute("""SELECT a.attname, format_type(a.atttypid,a.atttypmod), a.attnotnull
                    FROM pg_attribute a WHERE a.attrelid=%s::regclass
                    AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum""", (table,))
                columns = cur.fetchall()
                cur.execute("""SELECT pg_get_constraintdef(oid) FROM pg_constraint
                    WHERE conrelid=%s::regclass AND contype IN ('p','u','c','f') ORDER BY contype""", (table,))
                constraints = [r[0] for r in cur.fetchall()]
                definitions = [f'"{name}" {kind}' + (' NOT NULL' if required else '')
                               for name, kind, required in columns]
                definitions.extend(constraints)
                out.write(f'CREATE TABLE public.{table} (\n  ' + ',\n  '.join(definitions) + '\n);\n')
                names = ', '.join(f'"{name}"' for name, _, _ in columns)
                out.write(f'COPY public.{table} ({names}) FROM stdin;\n')
                cur.copy_expert(f'COPY public.{table} ({names}) TO STDOUT', out)
                out.write('\\.\n')
            out.write('COMMIT;\n')
    finally:
        conn.close()
    print(f'Exported {path} ({path.stat().st_size:,} bytes)')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=Path(__file__).resolve().parent / "crypto_results_latest_2026.sql.gz")
    export(parser.parse_args().output)
