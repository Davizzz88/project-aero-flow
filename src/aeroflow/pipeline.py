from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

from aeroflow.gold.prepare import Source, prepare_gold
from aeroflow.infrastructure.catalog import DIGEST, Catalog
from aeroflow.infrastructure.observability import bind, event, operation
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

    @property
    def batch_id(self) -> str:
        return self.gold.name.partition("-")[0]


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

    with catalog.operations.track("pipeline", len(inputs)) as recording:
        result = process_bronze(ingest(), data_root)
        catalog.register_batch(result.gold, recording=recording)
        return result


@operation("pipeline")
def process_bronze(
    files: Iterable[Path],
    data_root: Path,
    *,
    starting_gold: Callable[[], None] | None = None,
) -> BatchResult:
    """Continue from published Bronze objects, preserving order and repeated selections."""
    pairs = []
    for position, bronze in enumerate(files, 1):
        if DIGEST.fullmatch(bronze.stem):
            event("source.selected", file_id=bronze.stem, position=position)
        silver = build_silver(bronze, data_root / "silver")
        pairs.append(Source(bronze, silver))

    if starting_gold:
        starting_gold()
    gold = prepare_gold(pairs, data_root / "gold")
    result = BatchResult(tuple(pairs), gold)
    bind(batch_id=result.batch_id, sources=len(pairs))
    return result


def run_pipeline(source: Path, data_root: Path, description: str) -> PipelineResult:
    """Run a single CSV through Bronze, Silver and Gold."""
    result = run_pipeline_many([PipelineInput(source, description)], data_root)
    pair = result.sources[0]

    return PipelineResult(pair.bronze, pair.silver, result.gold)
