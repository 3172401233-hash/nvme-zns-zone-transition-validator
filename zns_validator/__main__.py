"""Allow ``python3 -m zns_validator``."""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
