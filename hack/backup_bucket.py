#!/usr/bin/env python3
"""Which bucket hack/db-backups.sh has to look into (envs/prod/storage/values.yaml `backups`):

  backup_bucket.py database <landing|catalog>   where it writes now
  backup_bucket.py directory <name>             where that directory lies, closed or not
  backup_bucket.py all                          every bucket a database writes to now
"""

from __future__ import annotations

import sys

from recover_database import VALUES, Text, bucket_of_database, bucket_of_directory


def main(argv: list[str]) -> int:
    text = Text(VALUES["storage"])
    if len(argv) == 2 and argv[0] == "database":
        print(bucket_of_database(text, argv[1]))
    elif len(argv) == 2 and argv[0] == "directory":
        print(bucket_of_directory(text, argv[1]))
    elif argv == ["all"]:
        print("\n".join(sorted({bucket_of_database(text, database) for database in ("landing", "catalog")})))
    else:
        print(__doc__, file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
