from dataclasses import dataclass, fields
import argparse

from multicast.transport import DEFAULT_MULTICAST_GROUP, DEFAULT_MULTICAST_PORT


@dataclass
class SysConfig:
    port: int = 5000
    lat: float = 0.0
    long: float = 0.0
    multicast_group: str = DEFAULT_MULTICAST_GROUP
    multicast_port: int = DEFAULT_MULTICAST_PORT
    multicast_interface: str = "0.0.0.0"
    sync_replication: bool = True


def parse_sysconfig() -> SysConfig:
    parser = argparse.ArgumentParser()

    for field in fields(SysConfig):
        if field.type is bool:
            parser.add_argument(
                f"--{field.name}",
                action=argparse.BooleanOptionalAction,
                default=field.default,
            )
        else:
            parser.add_argument(
                f"--{field.name}",
                type=field.type,
                default=field.default
            )

    return SysConfig(**vars(parser.parse_args()))
