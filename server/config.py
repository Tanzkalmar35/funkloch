from dataclasses import dataclass, fields
import argparse


@dataclass
class SysConfig:
    port: int = 5000
    lat: float = 0.0
    long: float = 0.0


def parse_sysconfig() -> SysConfig:
    parser = argparse.ArgumentParser()

    for field in fields(SysConfig):
        if field.type is bool:
            parser.add_argument(
                f"--{field.name}", action="store_true", defaults=field.default)
        else:
            parser.add_argument(
                f"--{field.name}",
                type=field.type,
                default=field.default
            )

    return SysConfig(**vars(parser.parse_args()))
