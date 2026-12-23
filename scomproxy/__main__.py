import asyncio
import logging

from .config import Config
from .manager import ConnectionManager


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    logging.getLogger("scomproxy").setLevel(logging.INFO)
    asyncio.run(ConnectionManager(Config.from_env()).run())


if __name__ == "__main__":
    main()
