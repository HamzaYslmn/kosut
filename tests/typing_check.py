"""Static check, not run: `uvx pyrefly check tests/typing_check.py --search-path src --preset strict` passes."""
import functools
from typing import assert_type

import kosut


def square(x: int, times: int = 1) -> int:
    return x * x * times


def scale(x: float, by: float = 2.0) -> float:
    return x * by


async def main() -> None:
    assert_type(await kosut.pool(square, 3), int)
    assert_type(await kosut.pool(square, 3, times=2), int)
    assert_type(await kosut.process(square, 3), int)
    assert_type(await kosut.Kosut(priority="low").process(square, 3), int)
    assert_type(await kosut.map(square, range(3)), list[int])
    async for result in kosut.stream(square, range(3)):
        assert_type(result, int)
    assert_type(kosut.threads(square, range(3)), list[int])
    assert_type(await kosut.thread(square, 3, times=2), int)
    assert_type(await kosut.pool(functools.partial(scale, by=3.0), 1.0), float)
    await kosut.pool(square, "3")  # pyrefly: ignore[bad-argument-type]  a wrong argument is caught
    await kosut.pool(square)  # pyrefly: ignore[missing-argument]  so is a missing one
    await kosut.pool(square, 3, tims=2)  # pyrefly: ignore[unexpected-keyword]  and a misspelled keyword
