import asyncio
import logging
import sys

from .app import Gateway, load_config


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, stream=sys.stdout,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        asyncio.run(Gateway(load_config()).run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
