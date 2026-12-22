from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

from aeroflow.gold.prepare import Source, prepare_gold
from aeroflow.infrastructure.catalog import Catalog
from aeroflow.ingestion.local import ingest_local
from aeroflow.validation.silver import build_silver


@dataclass(frozen=True)
class PipelineInput:
    source: Path
    description: str


@dataclass(frozen=True)
class PipelineResult:
    bronze: Path
    silver: Path
    gold: Path


@dataclass(frozen=True)
class BatchResult:
    sources: tuple[Source, ...]
    gold: Path


def run_pipeline_many(sources: Sequence[PipelineInput], data_root: Path) -> BatchResult:
    """Publish one Gold selection. A failed run leaves verified earlier stages reusable."""
    inputs = tuple(sources)

    if not inputs:
        raise ValueError("At least one CSV is required")

    if any(not item.description.strip() for item in inputs):
        raise ValueError("Each source needs a description")

    catalog = Catalog(data_root)

    def ingest() -> Iterator[Path]:
        for item in inputs:
            bronze = ingest_local(item.source, data_root / "bronze", item.description)
            catalog.register_file(bronze)
            yield bronze

    result = process_bronze(ingest(), data_root)
    catalog.register_batch(result.gold)
    return result


def process_bronze(
    files: Iterable[Path],
    data_root: Path,
    *,
    starting_gold: Callable[[], None] | None = None,
) -> BatchResult:
    """Continue from published Bronze objects, preserving order and repeated selections."""
    pairs = []
    for bronze in files:
        silver = build_silver(bronze, data_root / "silver")
        pairs.append(Source(bronze, silver))

    if starting_gold:
        starting_gold()
    gold = prepare_gold(pairs, data_root / "gold")

    return BatchResult(tuple(pairs), gold)


def run_pipeline(source: Path, data_root: Path, description: str) -> PipelineResult:
    """Run a single CSV through Bronze, Silver and Gold."""
    result = run_pipeline_many([PipelineInput(source, description)], data_root)
    pair = result.sources[0]

    return PipelineResult(pair.bronze, pair.silver, result.gold)
