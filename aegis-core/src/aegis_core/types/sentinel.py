from enum import Enum, auto
from typing import Final, Literal


class _Sentinel(Enum):
    MISSING = auto()
    DEFAULT = auto()
    UNSET = auto()


type Missing = Literal[_Sentinel.MISSING]
MISSING: Final[Missing] = _Sentinel.MISSING
type MaybeMissing[T] = T | Missing

type Default = Literal[_Sentinel.DEFAULT]
DEFAULT: Final[Default] = _Sentinel.DEFAULT
type MaybeDefault[T] = T | Default

type Unset = Literal[_Sentinel.UNSET]
UNSET: Final[Unset] = _Sentinel.UNSET
type MaybeUnset[T] = T | Unset
